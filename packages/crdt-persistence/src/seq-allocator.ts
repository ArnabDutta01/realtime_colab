/**
 * Sequence allocator — guarantees monotonically increasing, gap-free per-doc
 * sequence numbers for the append-only update log.
 *
 * Uses pg_advisory_xact_lock to serialize allocation within a transaction,
 * then reads max(seq)+1. The advisory lock is scoped to the doc's UUID
 * hashed to a bigint, so different docs never contend.
 *
 * The lock is automatically released when the transaction commits or aborts,
 * so there's no risk of dangling locks on crash.
 */

import type { PoolClient } from 'pg';
import pino from 'pino';

const logger = pino({ name: 'seq-allocator' });

/**
 * Hash a UUID string to a 64-bit signed integer for use as an advisory lock key.
 * We use a simple FNV-1a-inspired hash over the UUID bytes.
 */
function uuidToLockKey(uuid: string): bigint {
  const clean = uuid.replace(/-/g, '');
  let hash = 0xcbf29ce484222325n;
  for (let i = 0; i < clean.length; i += 2) {
    const byte = BigInt(parseInt(clean.slice(i, i + 2), 16));
    hash ^= byte;
    hash = BigInt.asIntN(64, hash * 0x100000001b3n);
  }
  return hash;
}

/**
 * Allocate the next sequence number for a document within the given transaction.
 *
 * MUST be called inside an active transaction (BEGIN has been issued on the client).
 * The advisory lock ensures no two concurrent callers can allocate the same seq.
 *
 * @param client - A PoolClient with an active transaction
 * @param docId  - The document UUID
 * @returns The allocated sequence number (starts at 1 for the first update)
 */
export async function allocateSeq(client: PoolClient, docId: string): Promise<bigint> {
  const lockKey = uuidToLockKey(docId);

  // Acquire transaction-scoped advisory lock — blocks concurrent allocators
  // for the same doc, releases automatically on COMMIT/ROLLBACK.
  await client.query('SELECT pg_advisory_xact_lock($1)', [lockKey]);

  const result = await client.query<{ next_seq: string }>(
    `SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq
     FROM document_updates
     WHERE doc_id = $1`,
    [docId],
  );

  const nextSeq = BigInt(result.rows[0].next_seq);

  logger.debug({ docId, seq: nextSeq.toString() }, 'allocated seq');
  return nextSeq;
}

/**
 * Allocate a batch of consecutive sequence numbers.
 * Returns the first seq; the batch covers [firstSeq, firstSeq + count - 1].
 */
export async function allocateSeqBatch(
  client: PoolClient,
  docId: string,
  count: number,
): Promise<bigint> {
  if (count <= 0) throw new Error('allocateSeqBatch: count must be > 0');

  const lockKey = uuidToLockKey(docId);
  await client.query('SELECT pg_advisory_xact_lock($1)', [lockKey]);

  const result = await client.query<{ next_seq: string }>(
    `SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq
     FROM document_updates
     WHERE doc_id = $1`,
    [docId],
  );

  const firstSeq = BigInt(result.rows[0].next_seq);

  logger.debug({
    docId,
    firstSeq: firstSeq.toString(),
    count,
  }, 'allocated seq batch');

  return firstSeq;
}
