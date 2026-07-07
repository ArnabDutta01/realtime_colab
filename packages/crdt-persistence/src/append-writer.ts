/**
 * Micro-batched append writer — buffers incoming CRDT updates and flushes
 * them to PostgreSQL in efficient batch INSERTs.
 *
 * Batching strategy:
 * - Flush every UPDATE_BATCH_INTERVAL_MS (50ms) under load, OR
 * - Flush when UPDATE_BATCH_MAX_OPS (64) ops accumulate, whichever comes first.
 *
 * Each doc has its own pending buffer. Flushes happen per-doc to maintain
 * the advisory lock isolation.
 *
 * On PG failure, updates are retained in a bounded retry queue
 * (UPDATE_BUFFER_CAP_BYTES per doc). When the cap is hit, the doc transitions
 * to read-only mode and the caller is notified via the SYNC_DEGRADED flag.
 */

import type { Pool, PoolClient } from 'pg';
import pino from 'pino';
import {
  UPDATE_BATCH_INTERVAL_MS,
  UPDATE_BATCH_MAX_OPS,
  UPDATE_BUFFER_CAP_BYTES,
} from '@collab/protocol';
import { allocateSeqBatch } from './seq-allocator.js';
import { StorageUnavailableError, BufferOverflowError } from './errors.js';

const logger = pino({ name: 'append-writer' });

export interface PendingUpdate {
  update: Uint8Array;
  originUid: string;
}

interface DocBuffer {
  pending: PendingUpdate[];
  /** Total bytes of pending updates (for cap enforcement). */
  pendingBytes: number;
  /** True when a flush is actively running for this doc. */
  flushing: boolean;
  /** True when the buffer has exceeded cap and the doc is read-only. */
  degraded: boolean;
  /** Highest seq successfully written for this doc (for compaction queries). */
  lastFlushedSeq: bigint;
}

export type DegradedCallback = (docId: string, degraded: boolean) => void;

export class AppendWriter {
  private pool: Pool;
  private buffers = new Map<string, DocBuffer>();
  private flushTimer: ReturnType<typeof setInterval> | null = null;
  private degradedCallback: DegradedCallback | null = null;
  private stopped = false;

  constructor(pool: Pool) {
    this.pool = pool;
  }

  /**
   * Register a callback fired when a doc transitions to/from degraded (read-only) mode.
   */
  onDegraded(callback: DegradedCallback): void {
    this.degradedCallback = callback;
  }

  /**
   * Start the periodic flush timer.
   */
  start(): void {
    if (this.flushTimer) return;

    this.flushTimer = setInterval(() => {
      this.flushAll().catch((err) => {
        logger.error({ err }, 'periodic flush failed');
      });
    }, UPDATE_BATCH_INTERVAL_MS);

    // Don't prevent process exit
    if (this.flushTimer.unref) {
      this.flushTimer.unref();
    }

    logger.info({ intervalMs: UPDATE_BATCH_INTERVAL_MS }, 'append writer started');
  }

  /**
   * Stop the flush timer. Does NOT flush — call flushAll() before stop()
   * during graceful shutdown.
   */
  stop(): void {
    this.stopped = true;
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    logger.info('append writer stopped');
  }

  /**
   * Enqueue an update for a document.
   *
   * If the doc buffer exceeds the cap, throws BufferOverflowError and
   * sets the degraded flag.
   *
   * If the batch is full (>= UPDATE_BATCH_MAX_OPS), triggers an immediate flush.
   */
  enqueue(docId: string, update: Uint8Array, originUid: string): void {
    let buf = this.buffers.get(docId);
    if (!buf) {
      buf = {
        pending: [],
        pendingBytes: 0,
        flushing: false,
        degraded: false,
        lastFlushedSeq: 0n,
      };
      this.buffers.set(docId, buf);
    }

    if (buf.degraded) {
      throw new BufferOverflowError(docId, buf.pendingBytes, UPDATE_BUFFER_CAP_BYTES);
    }

    const updateBytes = update.byteLength;

    // Check cap BEFORE adding
    if (buf.pendingBytes + updateBytes > UPDATE_BUFFER_CAP_BYTES) {
      buf.degraded = true;
      if (this.degradedCallback) {
        this.degradedCallback(docId, true);
      }
      logger.error({
        docId,
        pendingBytes: buf.pendingBytes,
        newUpdateBytes: updateBytes,
        cap: UPDATE_BUFFER_CAP_BYTES,
      }, 'buffer cap exceeded — doc entering read-only mode');
      throw new BufferOverflowError(docId, buf.pendingBytes + updateBytes, UPDATE_BUFFER_CAP_BYTES);
    }

    buf.pending.push({ update, originUid });
    buf.pendingBytes += updateBytes;

    // Trigger immediate flush if batch is full
    if (buf.pending.length >= UPDATE_BATCH_MAX_OPS && !buf.flushing) {
      this.flushDoc(docId).catch((err) => {
        logger.error({ docId, err }, 'immediate batch flush failed');
      });
    }
  }

  /**
   * Returns true if the given doc is in degraded (read-only) mode.
   */
  isDegraded(docId: string): boolean {
    return this.buffers.get(docId)?.degraded ?? false;
  }

  /**
   * Get the last flushed seq for a doc (useful for compaction checks).
   */
  getLastFlushedSeq(docId: string): bigint {
    return this.buffers.get(docId)?.lastFlushedSeq ?? 0n;
  }

  /**
   * Check if there are pending (unflushed) updates for a doc.
   */
  hasPending(docId: string): boolean {
    const buf = this.buffers.get(docId);
    return buf !== undefined && buf.pending.length > 0;
  }

  /**
   * Remove all buffers for a doc (call when the doc is destroyed/evicted).
   */
  removeDoc(docId: string): void {
    this.buffers.delete(docId);
  }

  /**
   * Flush all docs that have pending updates.
   * Used during periodic ticks and shutdown drain.
   */
  async flushAll(): Promise<void> {
    const docIds = [...this.buffers.keys()].filter((docId) => {
      const buf = this.buffers.get(docId)!;
      return buf.pending.length > 0 && !buf.flushing;
    });

    await Promise.allSettled(
      docIds.map((docId) => this.flushDoc(docId)),
    );
  }

  /**
   * Flush pending updates for a single doc to PostgreSQL.
   *
   * The flush is a single transaction:
   * 1. Acquire advisory lock + allocate seq batch
   * 2. Multi-row INSERT
   * 3. Commit
   *
   * On failure, the updates stay in the buffer for retry on the next tick.
   */
  async flushDoc(docId: string): Promise<void> {
    const buf = this.buffers.get(docId);
    if (!buf || buf.pending.length === 0 || buf.flushing) return;

    // Snapshot the current pending batch and clear the buffer atomically,
    // so new updates arriving during flush go into a fresh batch.
    const batch = buf.pending;
    const batchBytes = buf.pendingBytes;
    buf.pending = [];
    buf.pendingBytes = 0;
    buf.flushing = true;

    let client: PoolClient | null = null;
    try {
      client = await this.pool.connect();
      await client.query('BEGIN');

      // Allocate a contiguous seq range
      const firstSeq = await allocateSeqBatch(client, docId, batch.length);

      // Build multi-row INSERT
      const values: unknown[] = [];
      const placeholders: string[] = [];
      for (let i = 0; i < batch.length; i++) {
        const seq = firstSeq + BigInt(i);
        const offset = i * 4;
        placeholders.push(
          `($${offset + 1}, $${offset + 2}, $${offset + 3}, $${offset + 4})`,
        );
        values.push(docId, seq.toString(), batch[i].update, batch[i].originUid);
      }

      await client.query(
        `INSERT INTO document_updates (doc_id, seq, update, origin_uid)
         VALUES ${placeholders.join(', ')}`,
        values,
      );

      await client.query('COMMIT');

      const lastSeq = firstSeq + BigInt(batch.length - 1);
      buf.lastFlushedSeq = lastSeq;

      // If we were degraded and the flush succeeded, recover
      if (buf.degraded) {
        buf.degraded = false;
        if (this.degradedCallback) {
          this.degradedCallback(docId, false);
        }
        logger.info({ docId }, 'doc recovered from degraded mode after successful flush');
      }

      logger.debug({
        docId,
        count: batch.length,
        firstSeq: firstSeq.toString(),
        lastSeq: lastSeq.toString(),
        bytes: batchBytes,
      }, 'batch flushed');
    } catch (err) {
      // Rollback and put the batch back at the front of the queue
      if (client) {
        try { await client.query('ROLLBACK'); } catch { /* swallow */ }
      }

      // Prepend failed batch back so we retry in order
      buf.pending = [...batch, ...buf.pending];
      buf.pendingBytes += batchBytes;

      logger.error({ docId, batchSize: batch.length, err }, 'flush failed — will retry');

      // Re-check cap after prepend
      if (buf.pendingBytes > UPDATE_BUFFER_CAP_BYTES && !buf.degraded) {
        buf.degraded = true;
        if (this.degradedCallback) {
          this.degradedCallback(docId, true);
        }
      }
    } finally {
      buf.flushing = false;
      if (client) {
        client.release();
      }
    }
  }
}
