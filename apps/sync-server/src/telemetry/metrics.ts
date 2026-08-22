/**
 * Prometheus metrics registry for the sync server.
 *
 * Exposes four key production signals:
 * - hydration_duration_seconds: histogram of doc hydration time (the key capacity signal)
 * - resident_docs_total: gauge of in-memory Y.Doc count
 * - ws_buffered_bytes: gauge of total outbound WS buffer pressure
 * - flush_failures_total: counter of persistence flush failures
 *
 * Additional operational metrics:
 * - ws_connections_total: gauge of active WebSocket sessions
 * - ws_messages_total: counter of processed messages by type
 * - rate_limit_rejections_total: counter of upgrade rejections by rate limiter
 * - role_violations_total: counter of per-message authorization violations
 *
 * The `/metrics` endpoint is exposed on the uWS HTTP server at the same port
 * as the WebSocket handler — no separate Prometheus exporter process needed.
 */

import {
  Registry,
  Histogram,
  Gauge,
  Counter,
  collectDefaultMetrics,
} from 'prom-client';

export const metricsRegistry = new Registry();

// Collect default Node.js runtime metrics (GC, event loop, memory, etc.)
collectDefaultMetrics({ register: metricsRegistry });

// ---------------------------------------------------------------------------
// Core production signals (from the plan §3.3)
// ---------------------------------------------------------------------------

/**
 * Time taken to hydrate a document from storage.
 * p99 is the key capacity signal — if this drifts, the instance is overloaded.
 */
export const hydrationDuration = new Histogram({
  name: 'hydration_duration_seconds',
  help: 'Duration of document hydration from persistence (seconds)',
  labelNames: ['status'] as const, // 'ok' | 'error' | 'empty'
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
  registers: [metricsRegistry],
});

/**
 * Number of Y.Doc instances currently resident in server memory.
 */
export const residentDocs = new Gauge({
  name: 'resident_docs_total',
  help: 'Number of Y.Doc instances resident in memory',
  registers: [metricsRegistry],
});

/**
 * Total bytes buffered in outbound WebSocket queues across all sessions.
 * A sustained high value indicates slow consumers or fan-out pressure.
 */
export const wsBufferedBytes = new Gauge({
  name: 'ws_buffered_bytes',
  help: 'Total bytes buffered in outbound WebSocket queues',
  registers: [metricsRegistry],
});

/**
 * Number of persistence flush failures (retry or permanent).
 * A non-zero rate signals PG connectivity issues.
 */
export const flushFailures = new Counter({
  name: 'flush_failures_total',
  help: 'Total number of persistence flush failures',
  registers: [metricsRegistry],
});

// ---------------------------------------------------------------------------
// Operational metrics
// ---------------------------------------------------------------------------

export const wsConnections = new Gauge({
  name: 'ws_connections_total',
  help: 'Number of active WebSocket connections',
  registers: [metricsRegistry],
});

export const wsMessages = new Counter({
  name: 'ws_messages_total',
  help: 'Total WebSocket messages processed',
  labelNames: ['type'] as const, // 'sync' | 'awareness' | 'auth' | 'ping_pong'
  registers: [metricsRegistry],
});

export const rateLimitRejections = new Counter({
  name: 'rate_limit_rejections_total',
  help: 'Total WebSocket upgrade attempts rejected by rate limiter',
  registers: [metricsRegistry],
});

export const roleViolations = new Counter({
  name: 'role_violations_total',
  help: 'Total per-message role authorization violations',
  registers: [metricsRegistry],
});

export const flushDuration = new Histogram({
  name: 'flush_duration_seconds',
  help: 'Duration of persistence flush operations (seconds)',
  labelNames: ['reason'] as const, // 'periodic' | 'idle' | 'shutdown' | 'eviction'
  buckets: [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5],
  registers: [metricsRegistry],
});

export const shutdownDuration = new Histogram({
  name: 'shutdown_duration_seconds',
  help: 'Duration of graceful shutdown (seconds)',
  buckets: [1, 5, 10, 15, 20, 25, 30],
  registers: [metricsRegistry],
});
