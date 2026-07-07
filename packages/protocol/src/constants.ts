/**
 * Protocol constants referenced across the system.
 * Centralised here to avoid magic numbers scattered through the codebase.
 */

// ---------------------------------------------------------------------------
// Heartbeat
// ---------------------------------------------------------------------------

/** Server sends PING at this interval (ms). */
export const HEARTBEAT_INTERVAL_MS = 25_000;

/** Client must reply with PONG within this window or the socket is terminated. */
export const HEARTBEAT_TIMEOUT_MS = 10_000;

/** Client triggers reconnect if no data received for this long (ms). */
export const CLIENT_SILENCE_THRESHOLD_MS = 45_000;

// ---------------------------------------------------------------------------
// Reconnection backoff (full jitter exponential)
// ---------------------------------------------------------------------------

/** Base delay for exponential backoff (ms). */
export const BACKOFF_BASE_MS = 500;

/** Maximum backoff delay cap (ms). */
export const BACKOFF_MAX_MS = 30_000;

/** Duration of stable connection before resetting backoff attempt counter (ms). */
export const BACKOFF_RESET_AFTER_MS = 60_000;

// ---------------------------------------------------------------------------
// Backpressure
// ---------------------------------------------------------------------------

/** Outbound buffer threshold (bytes) above which the slow-consumer timer starts. */
export const BACKPRESSURE_THRESHOLD_BYTES = 1 * 1024 * 1024; // 1 MB

/** Duration buffer must stay above threshold before dropping the client (ms). */
export const BACKPRESSURE_DURATION_MS = 10_000;

/** Maximum inbound WebSocket frame size (bytes). Larger frames are rejected. */
export const MAX_INBOUND_FRAME_BYTES = 1 * 1024 * 1024; // 1 MB

// ---------------------------------------------------------------------------
// Document lifecycle
// ---------------------------------------------------------------------------

/** Grace period before destroying a doc after the last client disconnects (ms). */
export const DOC_IDLE_DESTROY_MS = 60_000;

/** Maximum number of resident Y.Docs per server instance. */
export const MAX_RESIDENT_DOCS = 5_000;

/** Awareness entry TTL before pruning stale entries (ms). */
export const AWARENESS_TTL_MS = 30_000;

// ---------------------------------------------------------------------------
// Persistence
// ---------------------------------------------------------------------------

/** Micro-batch flush interval for update log writes (ms). */
export const UPDATE_BATCH_INTERVAL_MS = 50;

/** Maximum operations in a single micro-batch. */
export const UPDATE_BATCH_MAX_OPS = 64;

/** Per-doc in-memory buffer cap when persistence is unavailable (bytes). */
export const UPDATE_BUFFER_CAP_BYTES = 10 * 1024 * 1024; // 10 MB

// ---------------------------------------------------------------------------
// Compaction triggers
// ---------------------------------------------------------------------------

/** Number of log rows since last snapshot that triggers compaction. */
export const COMPACT_LOG_ROW_THRESHOLD = 500;

/** Duration of active editing that triggers compaction (ms). */
export const COMPACT_TIME_THRESHOLD_MS = 5 * 60 * 1000; // 5 minutes

/** Log-to-snapshot size ratio that triggers compaction. */
export const COMPACT_SIZE_RATIO = 4;

/** Number of unnamed snapshots to retain (older ones pruned). */
export const SNAPSHOT_RETENTION_COUNT = 3;

// ---------------------------------------------------------------------------
// Anti-entropy
// ---------------------------------------------------------------------------

/** Interval for cross-instance state vector exchange (ms). */
export const ANTI_ENTROPY_INTERVAL_MS = 120_000;

// ---------------------------------------------------------------------------
// Rate limiting
// ---------------------------------------------------------------------------

/** Maximum WebSocket upgrade attempts per IP within the rate window. */
export const RATE_LIMIT_UPGRADES = 5;

/** Rate limit window for upgrade attempts (ms). */
export const RATE_LIMIT_WINDOW_MS = 10_000;

/** Per-message role violation count before dropping the client. */
export const ROLE_VIOLATION_LIMIT = 3;

// ---------------------------------------------------------------------------
// Graceful shutdown
// ---------------------------------------------------------------------------

/** Maximum time to flush all docs during graceful shutdown (ms). */
export const DRAIN_DEADLINE_MS = 20_000;
