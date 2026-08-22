/**
 * Persistence bridge — wires DocumentPersistence into the sync server's
 * DocumentRegistry, replacing the in-memory-only hydration from Chunk 1.
 *
 * Responsibilities:
 * - Provides the hydration provider to DocumentRegistry
 * - Hooks into Y.Doc 'update' events to persist updates via append writer
 * - Manages lifecycle flushes (idle disconnect, LRU eviction, shutdown)
 * - Triggers background compaction after flush
 * - Broadcasts SYNC_DEGRADED awareness flag when persistence is unavailable
 * - Reports flush failures to Prometheus counter                ← Chunk 5
 */

import { Pool } from 'pg';
import * as Y from 'yjs';
import pino from 'pino';
import { DocumentPersistence } from '@collab/crdt-persistence';
import type { DocumentRegistry, DocEntry } from '../doc/registry.js';
import { flushFailures, flushDuration } from '../telemetry/metrics.js';

const logger = pino({ name: 'persistence-bridge' });

export interface PersistenceBridgeConfig {
  /** PostgreSQL connection string. */
  databaseUrl: string;
  /** Max pool size (default 20). */
  poolSize?: number;
}

/**
 * Per-doc state tracked by the bridge for persistence hooks.
 */
interface DocPersistenceState {
  /** The Y.Doc update listener function (for removal on destroy). */
  updateHandler: (update: Uint8Array, origin: unknown) => void;
  /** The seq at which this doc was hydrated. */
  hydratedSeq: bigint;
  /** Timer for post-flush compaction check. */
  compactionTimer: ReturnType<typeof setTimeout> | null;
}

export class PersistenceBridge {
  private persistence: DocumentPersistence;
  private pool: Pool;
  private registry: DocumentRegistry | null = null;
  private docStates = new Map<string, DocPersistenceState>();
  /**
   * Optional callback to trigger compaction via Redis Streams (Chunk 3).
   * When set, compaction is delegated to the compactor worker via XADD
   * instead of running in-process.
   */
  private compactionTrigger: ((docId: string) => Promise<void>) | null = null;

  constructor(config: PersistenceBridgeConfig) {
    this.pool = new Pool({
      connectionString: config.databaseUrl,
      max: config.poolSize ?? 20,
      // Statement timeout to prevent hung queries from blocking the hot path
      statement_timeout: 10_000,
      idleTimeoutMillis: 30_000,
    });

    this.persistence = new DocumentPersistence({ pool: this.pool });

    // Log degraded mode transitions
    this.persistence.onDegraded((docId, degraded) => {
      if (degraded) {
        logger.warn({ docId, event: 'doc_degraded' }, 'doc entered degraded mode — persistence unavailable');
      } else {
        logger.info({ docId, event: 'doc_recovered' }, 'doc recovered from degraded mode');
      }
    });
  }

  /**
   * Wire the persistence layer into the document registry.
   *
   * Sets the hydration provider and hooks into doc lifecycle events.
   * Must be called once during server startup, after the registry is created.
   */
  attach(registry: DocumentRegistry): void {
    this.registry = registry;

    // Replace the in-memory-only hydration with PG-backed hydration
    registry.setHydrationProvider(async (docId: string) => {
      try {
        const result = await this.persistence.load(docId);
        if (!result) {
          // No persisted state — doc starts empty (same as chunk 1 behavior)
          logger.debug({ docId, event: 'hydration_empty' }, 'no persisted state — doc starts empty');
          return null;
        }

        logger.info({
          docId,
          event: 'hydration_complete',
          snapshotSeq: result.snapshotSeq.toString(),
          usedFullReplay: result.usedFullReplay,
          stateBytes: result.stateUpdate.length,
        }, 'hydrated from persistence');

        return result.stateUpdate;
      } catch (err) {
        logger.error({ docId, event: 'hydration_failed', err }, 'persistence hydration failed — doc starts empty');
        return null;
      }
    });

    logger.info({ event: 'bridge_attached' }, 'persistence bridge attached to document registry');
  }

  /**
   * Set a callback that triggers compaction via Redis Streams XADD.
   * When the Redis broker is available, this replaces the in-process
   * compaction with an async job dispatched to the compactor worker.
   */
  setCompactionTrigger(trigger: (docId: string) => Promise<void>): void {
    this.compactionTrigger = trigger;
  }

  /**
   * Set up persistence hooks for a specific doc after it's been hydrated.
   *
   * Called by the server's open handler after acquire() completes.
   * Installs a Y.Doc 'update' listener that feeds updates into the append writer.
   */
  setupDocPersistence(docId: string, doc: Y.Doc): void {
    if (this.docStates.has(docId)) return; // already set up

    const updateHandler = (update: Uint8Array, origin: unknown) => {
      // origin is the transaction origin — could be a socketId string or null.
      // We use 'server' as the origin UID for server-initiated updates.
      const originUid = typeof origin === 'string' ? origin : 'server';

      const accepted = this.persistence.appendUpdate(docId, update, originUid);
      if (!accepted) {
        logger.warn({ docId, event: 'update_rejected_degraded' }, 'update rejected — doc is in degraded mode');
      }
    };

    doc.on('update', updateHandler);

    this.docStates.set(docId, {
      updateHandler,
      hydratedSeq: 0n,
      compactionTimer: null,
    });

    logger.debug({ docId, event: 'persistence_hooks_installed' }, 'doc persistence hooks installed');
  }

  /**
   * Flush and clean up persistence state for a doc that is being destroyed.
   *
   * Called during idle disconnect (after grace period), LRU eviction,
   * or shutdown. Flushes pending writes, triggers compaction check,
   * and removes the update listener.
   */
  async teardownDocPersistence(docId: string, doc: Y.Doc, reason: string): Promise<void> {
    const state = this.docStates.get(docId);
    if (!state) return;

    // Remove the update listener
    doc.off('update', state.updateHandler);

    // Cancel any pending compaction timer
    if (state.compactionTimer) {
      clearTimeout(state.compactionTimer);
    }

    // Flush pending writes — instrument with metrics
    if (this.persistence.hasPendingWrites(docId)) {
      const flushEnd = flushDuration.startTimer({ reason });
      try {
        await this.persistence.flushDoc(docId);
        flushEnd();
        logger.info({ docId, event: 'lifecycle_flush_complete', reason }, 'lifecycle flush completed');
      } catch (err) {
        flushEnd();
        flushFailures.inc();
        logger.error({ docId, event: 'lifecycle_flush_failed', reason, err }, 'lifecycle flush failed');
      }
    }

    // Trigger compaction: prefer Redis-based trigger (Chunk 3) if available,
    // otherwise fall back to in-process compaction.
    if (this.compactionTrigger) {
      this.compactionTrigger(docId).catch((err) => {
        logger.error({ docId, event: 'compaction_trigger_failed', err }, 'redis compaction trigger failed');
      });
    } else {
      this.persistence.compactIfNeeded(docId).catch((err) => {
        logger.error({ docId, event: 'compaction_failed', err }, 'post-teardown compaction failed');
      });
    }

    // Clean up writer buffers
    this.persistence.removeDoc(docId);
    this.docStates.delete(docId);

    logger.debug({ docId, event: 'persistence_teardown_complete', reason }, 'doc persistence teardown complete');
  }

  /**
   * Is the given doc in degraded (read-only) mode?
   */
  isDegraded(docId: string): boolean {
    return this.persistence.isDegraded(docId);
  }

  /**
   * Start the persistence layer (append writer timer).
   */
  start(): void {
    this.persistence.start();
    logger.info({ event: 'bridge_started' }, 'persistence bridge started');
  }

  /**
   * Graceful shutdown:
   * 1. Flush all docs that have persistence hooks
   * 2. Shut down the persistence layer (flushes + closes pool)
   */
  async shutdown(): Promise<void> {
    logger.info({ event: 'bridge_shutdown_start' }, 'persistence bridge shutting down');

    // Tear down all doc persistence states (without flushing individually
    // since the persistence.shutdown() does a flushAll with deadline)
    for (const [docId, state] of this.docStates) {
      if (state.compactionTimer) {
        clearTimeout(state.compactionTimer);
      }
    }
    this.docStates.clear();

    // This will flush all pending writes with a drain deadline
    await this.persistence.shutdown();

    logger.info({ event: 'bridge_shutdown_complete' }, 'persistence bridge shutdown complete');
  }

  /**
   * Get the underlying pool for migrations and direct queries (e.g., tests).
   */
  getPool(): Pool {
    return this.pool;
  }

  /**
   * Get the underlying DocumentPersistence instance (for compaction worker).
   */
  getPersistence(): DocumentPersistence {
    return this.persistence;
  }
}
