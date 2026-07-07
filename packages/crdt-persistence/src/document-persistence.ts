/**
 * DocumentPersistence — the main orchestrator that ties together the
 * append writer, snapshot hydrator, and compactor into the DocumentService
 * interface expected by the sync server.
 *
 * Lifecycle:
 *   - load()    → hydrate from PG (snapshot + log tail)
 *   - append()  → enqueue into micro-batched writer
 *   - flush()   → force-flush pending updates for a doc or all docs
 *   - compact() → check triggers and run compaction if needed
 *   - shutdown() → drain all pending writes within the deadline
 *
 * This class does NOT own Y.Doc instances — the DocumentRegistry in the
 * sync-server does. This class only handles the PG <→ byte[] pipeline.
 */

import type { Pool } from 'pg';
import * as Y from 'yjs';
import pino from 'pino';
import { DRAIN_DEADLINE_MS } from '@collab/protocol';
import { AppendWriter, type DegradedCallback } from './append-writer.js';
import { hydrateDoc, hasPersistedState, type HydrationResult } from './snapshot-hydrator.js';
import {
  compact,
  checkCompactionNeeded,
  type CompactionStats,
  type CompactionCheck,
} from './snapshot-compactor.js';
import { DocNotFoundError, StorageUnavailableError } from './errors.js';

const logger = pino({ name: 'doc-persistence' });

export interface LoadResult {
  kind: 'ok';
  /** The full encoded state to apply to the in-memory Y.Doc. */
  stateUpdate: Uint8Array;
  /** Seq up to which the doc is hydrated. */
  snapshotSeq: bigint;
  /** Whether full log replay was used (snapshot was corrupt). */
  usedFullReplay: boolean;
}

export interface PersistenceConfig {
  pool: Pool;
}

export class DocumentPersistence {
  private pool: Pool;
  private writer: AppendWriter;
  private started = false;

  constructor(config: PersistenceConfig) {
    this.pool = config.pool;
    this.writer = new AppendWriter(config.pool);
  }

  /**
   * Start the background append writer flush timer.
   */
  start(): void {
    if (this.started) return;
    this.writer.start();
    this.started = true;
    logger.info('document persistence started');
  }

  /**
   * Register a callback for when docs enter/exit degraded mode.
   */
  onDegraded(callback: DegradedCallback): void {
    this.writer.onDegraded(callback);
  }

  /**
   * Load a document's persisted state.
   *
   * Returns a single merged update blob that can be applied to an empty Y.Doc.
   * Returns null if the document has no persisted data (brand new doc).
   *
   * @throws DocNotFoundError if the doc doesn't exist in the documents table
   * @throws StorageUnavailableError on PG connection failure
   */
  async load(docId: string): Promise<LoadResult | null> {
    try {
      // Check if there's any persisted state at all
      const hasState = await hasPersistedState(this.pool, docId);
      if (!hasState) {
        // No persisted data — this is a brand-new doc or one created during
        // the in-memory-only era (chunk 1). The doc starts empty.
        return null;
      }

      const result = await hydrateDoc(this.pool, docId);

      // Encode the hydrated doc as a single merged update
      const stateUpdate = Y.encodeStateAsUpdate(result.doc);
      result.doc.destroy();

      return {
        kind: 'ok',
        stateUpdate,
        snapshotSeq: result.hydratedUpToSeq,
        usedFullReplay: result.usedFullReplay,
      };
    } catch (err) {
      if (err instanceof DocNotFoundError) throw err;

      throw new StorageUnavailableError(
        `Failed to load doc ${docId}`,
        err,
      );
    }
  }

  /**
   * Append an update to the persistence queue.
   * The update is buffered in memory and flushed in micro-batches.
   *
   * @returns false if the doc is in degraded mode (read-only)
   */
  appendUpdate(docId: string, update: Uint8Array, originUid: string): boolean {
    try {
      this.writer.enqueue(docId, update, originUid);
      return true;
    } catch {
      // BufferOverflowError — doc is degraded
      return false;
    }
  }

  /**
   * Is the given doc in degraded (read-only) mode?
   */
  isDegraded(docId: string): boolean {
    return this.writer.isDegraded(docId);
  }

  /**
   * Force-flush all pending updates for a specific doc.
   */
  async flushDoc(docId: string): Promise<void> {
    await this.writer.flushDoc(docId);
  }

  /**
   * Force-flush all pending updates across all docs.
   */
  async flushAll(): Promise<void> {
    await this.writer.flushAll();
  }

  /**
   * Check if compaction is needed and run it if so.
   *
   * Safe to call frequently — the check is cheap (two COUNT queries).
   */
  async compactIfNeeded(docId: string): Promise<CompactionStats | null> {
    try {
      const check = await checkCompactionNeeded(this.pool, docId);
      if (!check.shouldCompact) return null;

      logger.info({
        docId,
        reason: check.reason,
        logRows: check.logRowCount,
        logBytes: check.logBytes,
        lastSnapshotBytes: check.lastSnapshotBytes,
      }, 'compaction triggered');

      return await compact(this.pool, docId);
    } catch (err) {
      logger.error({ docId, err }, 'compaction failed');
      return null;
    }
  }

  /**
   * Force compaction regardless of triggers.
   */
  async forceCompact(docId: string): Promise<CompactionStats> {
    return compact(this.pool, docId);
  }

  /**
   * Get compaction check info without running compaction.
   */
  async getCompactionStatus(docId: string): Promise<CompactionCheck> {
    return checkCompactionNeeded(this.pool, docId);
  }

  /**
   * Remove writer buffers for a doc (call when doc is evicted from memory).
   */
  removeDoc(docId: string): void {
    this.writer.removeDoc(docId);
  }

  /**
   * Whether there are pending unflushed updates for a doc.
   */
  hasPendingWrites(docId: string): boolean {
    return this.writer.hasPending(docId);
  }

  /**
   * Graceful shutdown — flush all pending writes with a deadline.
   *
   * 1. Stop the periodic flush timer
   * 2. Attempt to flush all pending writes
   * 3. If the flush takes longer than DRAIN_DEADLINE_MS, give up
   *    (the batch-window loss guarantee means at most 50ms of data is lost)
   */
  async shutdown(): Promise<void> {
    logger.info('initiating persistence shutdown');

    this.writer.stop();

    // Race the flush against the drain deadline
    const drainPromise = this.writer.flushAll();
    const timeoutPromise = new Promise<'timeout'>((resolve) => {
      setTimeout(() => resolve('timeout'), DRAIN_DEADLINE_MS);
    });

    const result = await Promise.race([drainPromise.then(() => 'ok' as const), timeoutPromise]);

    if (result === 'timeout') {
      logger.warn(
        { deadlineMs: DRAIN_DEADLINE_MS },
        'drain deadline exceeded — some updates may be lost',
      );
    } else {
      logger.info('all pending writes flushed successfully');
    }

    // Close the PG pool
    try {
      await this.pool.end();
    } catch (err) {
      logger.error({ err }, 'error closing PG pool');
    }

    logger.info('persistence shutdown complete');
  }
}
