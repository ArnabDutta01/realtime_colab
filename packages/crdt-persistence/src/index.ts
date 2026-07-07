/**
 * @collab/crdt-persistence — CRDT persistence layer for PostgreSQL.
 *
 * Provides the full persistence pipeline:
 * - Seq allocation (advisory lock + max(seq)+1)
 * - Micro-batched append writer (50ms / 64-op window)
 * - Snapshot hydration with SHA verification
 * - Snapshot compaction with log pruning
 * - Lifecycle flush management
 */

// Main orchestrator
export { DocumentPersistence, type LoadResult, type PersistenceConfig } from './document-persistence.js';

// Append writer
export { AppendWriter, type PendingUpdate, type DegradedCallback } from './append-writer.js';

// Snapshot hydration
export { hydrateDoc, hasPersistedState, type HydrationResult, type SnapshotRow, type UpdateRow } from './snapshot-hydrator.js';

// Snapshot compaction
export { compact, checkCompactionNeeded, type CompactionStats, type CompactionCheck } from './snapshot-compactor.js';

// Seq allocation
export { allocateSeq, allocateSeqBatch } from './seq-allocator.js';

// Error types
export {
  DocNotFoundError,
  AclDeniedError,
  SnapshotCorruptError,
  StorageUnavailableError,
  BufferOverflowError,
} from './errors.js';
