/**
 * Snapshot hydration — loads a document's state from the database by:
 *
 * 1. Fetching the latest snapshot (if any)
 * 2. Verifying SHA-256 integrity
 * 3. Applying the snapshot to a fresh Y.Doc
 * 4. Fetching update log rows where seq > snapshot.upToSeq
 * 5. Applying log rows in any order (Yjs updates are commutative)
 *
 * If the snapshot fails SHA verification, falls back to full log replay
 * from seq=0 (the SnapshotCorruptError is logged but recovery proceeds).
 */

import { createHash } from 'node:crypto';
import * as Y from 'yjs';
import type { Pool } from 'pg';
import pino from 'pino';
import { SnapshotCorruptError, DocNotFoundError } from './errors.js';

const logger = pino({ name: 'snapshot-hydrator' });

export interface SnapshotRow {
  doc_id: string;
  up_to_seq: string;      // bigint comes as string from pg
  state: Buffer | null;
  state_url: string | null;
  state_sha: Buffer;
  label: string | null;
}

export interface UpdateRow {
  doc_id: string;
  seq: string;             // bigint comes as string from pg
  update: Buffer;
  origin_uid: string;
}

export interface HydrationResult {
  doc: Y.Doc;
  /** The seq up to which the doc is hydrated (max of snapshot + applied log rows). */
  hydratedUpToSeq: bigint;
  /** Number of log rows applied after the snapshot. */
  logRowsApplied: number;
  /** True if the snapshot was corrupt and we fell back to full replay. */
  usedFullReplay: boolean;
}

/**
 * Compute SHA-256 hash of a Uint8Array/Buffer.
 */
function sha256(data: Uint8Array | Buffer): Buffer {
  return createHash('sha256').update(data).digest();
}

/**
 * Hydrate a Y.Doc from the database.
 *
 * @param pool  - PostgreSQL connection pool
 * @param docId - Document UUID
 * @returns HydrationResult with the hydrated doc and metadata
 * @throws DocNotFoundError if the document doesn't exist in the documents table
 */
export async function hydrateDoc(pool: Pool, docId: string): Promise<HydrationResult> {
  const startTime = Date.now();

  // Verify the document exists
  const docCheck = await pool.query(
    'SELECT id FROM documents WHERE id = $1 AND NOT is_deleted',
    [docId],
  );
  if (docCheck.rowCount === 0) {
    throw new DocNotFoundError(docId);
  }

  const doc = new Y.Doc({ gc: true });
  let hydratedUpToSeq = 0n;
  let logRowsApplied = 0;
  let usedFullReplay = false;

  // Step 1: Try to load the latest snapshot
  const snapshotResult = await pool.query<SnapshotRow>(
    `SELECT doc_id, up_to_seq, state, state_url, state_sha, label
     FROM document_snapshots
     WHERE doc_id = $1
     ORDER BY up_to_seq DESC
     LIMIT 1`,
    [docId],
  );

  let snapshotApplied = false;

  if (snapshotResult.rowCount !== null && snapshotResult.rowCount > 0) {
    const snapshot = snapshotResult.rows[0];

    if (snapshot.state) {
      // Verify SHA integrity
      const actualSha = sha256(snapshot.state);
      const expectedSha = snapshot.state_sha;

      if (actualSha.equals(expectedSha)) {
        try {
          Y.applyUpdate(doc, snapshot.state);
          hydratedUpToSeq = BigInt(snapshot.up_to_seq);
          snapshotApplied = true;

          logger.info({
            docId,
            upToSeq: snapshot.up_to_seq,
            snapshotBytes: snapshot.state.length,
          }, 'snapshot applied');
        } catch (err) {
          logger.error({ docId, err }, 'snapshot apply failed — falling back to full replay');
          // Reset the doc and fall through to full replay
          doc.destroy();
          const freshDoc = new Y.Doc({ gc: true });
          Object.assign(doc, freshDoc);
          usedFullReplay = true;
        }
      } else {
        // SHA mismatch — log corruption and fall back to full replay
        const corrupt = new SnapshotCorruptError(
          docId,
          BigInt(snapshot.up_to_seq),
          expectedSha.toString('hex'),
          actualSha.toString('hex'),
        );
        logger.error({ docId, err: corrupt.message }, 'snapshot SHA mismatch — full log replay');
        usedFullReplay = true;
      }
    } else if (snapshot.state_url) {
      // S3-offloaded snapshots — not implemented in this chunk
      logger.warn({ docId, stateUrl: snapshot.state_url }, 'S3 snapshot not yet supported — full replay');
      usedFullReplay = true;
    }
  }

  // Step 2: Fetch and apply log rows
  let logQuery: string;
  let logParams: unknown[];

  if (snapshotApplied && !usedFullReplay) {
    // Only rows after the snapshot
    logQuery = `SELECT doc_id, seq, update, origin_uid
                FROM document_updates
                WHERE doc_id = $1 AND seq > $2
                ORDER BY seq ASC`;
    logParams = [docId, hydratedUpToSeq.toString()];
  } else {
    // Full replay from the beginning
    logQuery = `SELECT doc_id, seq, update, origin_uid
                FROM document_updates
                WHERE doc_id = $1
                ORDER BY seq ASC`;
    logParams = [docId];
    hydratedUpToSeq = 0n;
  }

  const logResult = await pool.query<UpdateRow>(logQuery, logParams);

  if (logResult.rowCount !== null && logResult.rowCount > 0) {
    for (const row of logResult.rows) {
      try {
        Y.applyUpdate(doc, row.update);
        logRowsApplied++;
        const rowSeq = BigInt(row.seq);
        if (rowSeq > hydratedUpToSeq) {
          hydratedUpToSeq = rowSeq;
        }
      } catch (err) {
        // Individual update corruption — log and skip.
        // Yjs updates are commutative, so skipping one may cause
        // minor data loss but won't break the document structure.
        logger.error({
          docId,
          seq: row.seq,
          err,
        }, 'failed to apply update row — skipping');
      }
    }
  }

  const durationMs = Date.now() - startTime;
  logger.info({
    docId,
    hydratedUpToSeq: hydratedUpToSeq.toString(),
    logRowsApplied,
    usedFullReplay,
    durationMs,
  }, 'hydration complete');

  return { doc, hydratedUpToSeq, logRowsApplied, usedFullReplay };
}

/**
 * Lightweight check: does any data (snapshots or updates) exist for this doc?
 * Used to distinguish "new doc" from "empty doc with history".
 */
export async function hasPersistedState(pool: Pool, docId: string): Promise<boolean> {
  const result = await pool.query<{ has_data: boolean }>(
    `SELECT EXISTS(
       SELECT 1 FROM document_updates WHERE doc_id = $1 LIMIT 1
     ) OR EXISTS(
       SELECT 1 FROM document_snapshots WHERE doc_id = $1 LIMIT 1
     ) AS has_data`,
    [docId],
  );
  return result.rows[0].has_data;
}
