/**
 * Environment configuration for the API server.
 * All values read from environment variables with sensible defaults.
 */

export interface Config {
  port: number;
  host: string;
  databaseUrl: string;
  /** HMAC secret for session JWTs. */
  sessionSecret: string;
  /** HMAC secret for WebSocket ticket JWTs (separate from session). */
  ticketSecret: string;
  /** Session JWT TTL in seconds. */
  sessionTtlSeconds: number;
  /** Ticket JWT TTL in seconds (per spec: 60s). */
  ticketTtlSeconds: number;
  /** CORS allowed origins. */
  corsOrigin: string | string[];
  /** Sync server WebSocket URL template for clients. */
  syncServerUrl: string;
}

export function loadConfig(): Config {
  return {
    port: parseInt(process.env.API_PORT ?? '3001', 10),
    host: process.env.API_HOST ?? '0.0.0.0',
    databaseUrl: process.env.DATABASE_URL ?? 'postgresql://collab:collab_dev_password@localhost:5432/collab',
    sessionSecret: process.env.SESSION_SECRET ?? 'dev-session-secret-change-in-production',
    ticketSecret: process.env.TICKET_SECRET ?? 'dev-ticket-secret-change-in-production',
    sessionTtlSeconds: parseInt(process.env.SESSION_TTL_SECONDS ?? '86400', 10), // 24h
    ticketTtlSeconds: parseInt(process.env.TICKET_TTL_SECONDS ?? '60', 10),
    corsOrigin: process.env.CORS_ORIGIN ?? 'http://localhost:5173',
    syncServerUrl: process.env.SYNC_SERVER_URL ?? 'ws://localhost:9001',
  };
}
