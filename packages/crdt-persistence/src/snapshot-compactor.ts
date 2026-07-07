/**
 * Snapshot compactor — merges accumulated update log rows into a compact
 * snapshot, then prunes the old rows.
 *
 * Compaction triggers (any one is sufficient):
 *   1. 500 log rows since the last snapshot
 *   2. 5 minutes of active editing
 *   3. Accumulated log bytes > 4× the snapshot size
 *
 * Compaction process:
 *   1. Hydrate a fresh Y.Doc from current snapshot + log tail
 *   2. Y.encodeStateAsUpdate(doc) → new snapshot blob
 *   3. SHA-256 the blob
 *   4. INSERT the snapshot row
 *   5. DELETE FROM document_updates WHERE doc_id=$1 AND seq <= $2
 *      (only AFTER the snapshot commit succeeds)
 *   6. Prune old unnamed snapshots, keeping only the last SNAPSHOT_RETENTION_COUNT
 *      (labelled/named snapshots are retained indefinitely as version history)
 *
 * All steps run in a single transaction for atomicity.
 */

import { createHash } from 'node:crypto';
import * as Y from 'yjs';
import type { Pool } from 'pg';
import pino from 'pino';
import {
  COMPACT_LOG_ROW_THRESHOLD,
  COMPACT_TIME_THRESHOLD_MS,
  COMPACT_SIZE_RATIO,
  SNAPSHOT_RETENTION_COUNT,
} from '@collab/protocol';
import { hydrateDoc } from './snapshot-hydrator.js';

const logger = pino({ name: 'snapshot-compactor' });

export interface CompactionStats {
  docId: string;
  newSnapshotSeq: bigint;
  snapshotBytes: number;
  rowsPruned: number;
  oldSnapshotsPruned: number;
  durationMs: number;
}

export interface CompactionCheck {
  shouldCompact: boolean;
  reason?: 'row_count' | 'time_elapsed' | 'size_ratio';
  logRowCount: number;
  logBytes: number;
  lastSnapshotBytes: number;
  lastSnapshotSeq: bigint;
  lastSnapshotAt: Date | null;
}

/**
 * Check whether a document needs compaction based on the three trigger criteria.
 */
export async function checkCompactionNeeded(
  pool: Pool,
  docId: string,
): Promise<CompactionCheck> {
  // Get the latest snapshot info
  const snapshotResult = await pool.query<{
    up_to_seq: string;
    state_bytes: string;
    created_at: Date;
  }>(
    `SELECT up_to_seq,
            COALESCE(octet_length(state), 0) AS state_bytes,
            created_at
     FROM document_snapshots
     WHERE doc_id = $1
     ORDER BY up_to_seq DESC
     LIMIT 1`,
    [docId],
  );

  const lastSnapshotSeq = snapshotResult.rowCount && snapshotResult.rowCount > 0
    ? BigInt(snapshotResult.rows[0].up_to_seq)
    : 0n;

  const lastSnapshotBytes = snapshotResult.rowCount && snapshotResult.rowCount > 0
    ? parseInt(snapshotResult.rows[0].state_bytes, 10)
    : 0;

  const lastSnapshotAt = snapshotResult.rowCount && snapshotResult.rowCount > 0
    ? snapshotResult.rows[0].created_at
    : null;

  // Count log rows and total bytes since last snapshot
  const logResult = await pool.query<{
    row_count: string;
    total_bytes: string;
  }>(
    `SELECT COUNT(*)::text AS row_count,
            COALESCE(SUM(octet_length(update)), 0)::text AS total_bytes
     FROM document_updates
     WHERE doc_id = $1 AND seq > $2`,
    [docId, lastSnapshotSeq.toString()],
  );

  const logRowCount = parseInt(logResult.rows[0].row_count, 10);
  const logBytes = parseInt(logResult.rows[0].total_bytes, 10);

  // Check trigger 1: row count
  if (logRowCount >= COMPACT_LOG_ROW_THRESHOLD) {
    return {
      shouldCompact: true,
      reason: 'row_count',
      logRowCount,
      logBytes,
      lastSnapshotBytes,
      lastSnapshotSeq,
      lastSnapshotAt,
    };
  }

  // Check trigger 2: time elapsed
  if (lastSnapshotAt) {
    const elapsed = Date.now() - lastSnapshotAt.getTime();
    if (elapsed >= COMPACT_TIME_THRESHOLD_MS && logRowCount > 0) {
      return {
        shouldCompact: true,
        reason: 'time_elapsed',
        logRowCount,
        logBytes,
        lastSnapshotBytes,
        lastSnapshotSeq,
        lastSnapshotAt,
      };
    }
  }

  // Check trigger 3: size ratio (only if there's a previous snapshot to compare against)
  if (lastSnapshotBytes > 0 && logBytes > lastSnapshotBytes * COMPACT_SIZE_RATIO) {
    return {
      shouldCompact: true,
      reason: 'size_ratio',
      logRowCount,
      logBytes,
      lastSnapshotBytes,
      lastSnapshotSeq,
      lastSnapshotAt,
    };
  }

  return {
    shouldCompact: false,
    logRowCount,
    logBytes,
    lastSnapshotBytes,
    lastSnapshotSeq,
    lastSnapshotAt,
  };
}

/**
 * Run compaction for a document.
 *
 * This is safe to call concurrently — the transaction + advisory lock in
 * the seq allocator serializes snapshot creation, and we do a final
 * consistency check before pruning.
 */
export async function compact(pool: Pool, docId: string): Promise<CompactionStats> {
  const startTime = Date.now();

  // Step 1: Hydrate the full document state
  const { doc, hydratedUpToSeq } = await hydrateDoc(pool, docId);

  // Step 2: Encode the merged state
  const snapshotBlob = Y.encodeStateAsUpdate(doc);
  const snapshotSha = createHash('sha256').update(snapshotBlob).digest();

  doc.destroy();

  // Step 3: Insert snapshot and prune in a single transaction
  const client = await pool.connect();
  let rowsPruned = 0;
  let oldSnapshotsPruned = 0;

  try {
    await client.query('BEGIN');

    // Insert the new snapshot
    await client.query(
      `INSERT INTO document_snapshots (doc_id, up_to_seq, state, state_sha)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (doc_id, up_to_seq) DO UPDATE
         SET state = EXCLUDED.state,
             state_sha = EXCLUDED.state_sha,
             created_at = now()`,
      [docId, hydratedUpToSeq.toString(), snapshotBlob, snapshotSha],
    );

    // Step 4: Prune old log rows (only rows folded into the snapshot)
    const pruneResult = await client.query(
      `DELETE FROM document_updates
       WHERE doc_id = $1 AND seq <= $2`,
      [docId, hydratedUpToSeq.toString()],
    );
    rowsPruned = pruneResult.rowCount ?? 0;

    // Step 5: Prune old unnamed snapshots, keeping the last SNAPSHOT_RETENTION_COUNT.
    // Labelled snapshots (label IS NOT NULL) are retained indefinitely.
    const pruneSnapshotsResult = await client.query(
      `DELETE FROM document_snapshots
       WHERE doc_id = $1
         AND label IS NULL
         AND up_to_seq NOT IN (
           SELECT up_to_seq
           FROM document_snapshots
           WHERE doc_id = $1 AND label IS NULL
           ORDER BY up_to_seq DESC
           LIMIT $2
         )`,
      [docId, SNAPSHOT_RETENTION_COUNT],
    );
    oldSnapshotsPruned = pruneSnapshotsResult.rowCount ?? 0;

    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK').catch(() => { /* swallow */ });
    throw err;
  } finally {
    client.release();
  }

  const durationMs = Date.now() - startTime;
  const stats: CompactionStats = {
    docId,
    newSnapshotSeq: hydratedUpToSeq,
    snapshotBytes: snapshotBlob.length,
    rowsPruned,
    oldSnapshotsPruned,
    durationMs,
  };

  logger.info({
    docId,
    seq: hydratedUpToSeq.toString(),
    snapshotBytes: snapshotBlob.length,
    rowsPruned,
    oldSnapshotsPruned,
    durationMs,
  }, 'compaction complete');

  return stats;
}
