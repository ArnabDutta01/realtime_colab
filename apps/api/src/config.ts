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
  /**
   * Public sync server WebSocket base URL handed to clients. Empty means
   * "same origin as the API request" (single-service deploy).
   */
  syncServerUrl: string;
  /** Directory of the built web app to serve; empty disables static hosting. */
  webDistDir: string;
  /** Internal sync server port that /d/* WebSocket upgrades are forwarded to; 0 disables. */
  syncProxyPort: number;
}

const DEV_SESSION_SECRET = 'dev-session-secret-change-in-production';
const DEV_TICKET_SECRET = 'dev-ticket-secret-change-in-production';

/** Trim whitespace and one pair of wrapping quotes (common when pasting from a .env file). */
export function cleanEnv(value: string | undefined): string | undefined {
  const v = value?.trim().replace(/^(['"])(.*)\1$/, '$2');
  return v || undefined;
}

export function loadConfig(): Config {
  const isProd = process.env.NODE_ENV === 'production';
  const config: Config = {
    port: parseInt(process.env.API_PORT ?? process.env.PORT ?? '3001', 10),
    host: process.env.API_HOST ?? '0.0.0.0',
    databaseUrl: cleanEnv(process.env.DATABASE_URL) ?? 'postgresql://collab:collab_dev_password@localhost:5432/collab',
    sessionSecret: process.env.SESSION_SECRET ?? DEV_SESSION_SECRET,
    ticketSecret: process.env.TICKET_SECRET ?? DEV_TICKET_SECRET,
    sessionTtlSeconds: parseInt(process.env.SESSION_TTL_SECONDS ?? '86400', 10), // 24h
    ticketTtlSeconds: parseInt(process.env.TICKET_TTL_SECONDS ?? '60', 10),
    corsOrigin: process.env.CORS_ORIGIN ?? 'http://localhost:5173',
    syncServerUrl: process.env.SYNC_SERVER_URL ?? (isProd ? '' : 'ws://localhost:9001'),
    webDistDir: process.env.WEB_DIST_DIR ?? '',
    syncProxyPort: parseInt(process.env.SYNC_PROXY_PORT ?? '0', 10),
  };

  if (isProd) {
    // Forgeable sessions/tickets if the well-known dev defaults leak into prod.
    if (config.sessionSecret === DEV_SESSION_SECRET || config.sessionSecret.length < 32) {
      throw new Error('SESSION_SECRET must be set to a random value of at least 32 chars in production');
    }
    if (config.ticketSecret === DEV_TICKET_SECRET || config.ticketSecret.length < 32) {
      throw new Error('TICKET_SECRET must be set to a random value of at least 32 chars in production');
    }
    if (!process.env.DATABASE_URL) {
      throw new Error('DATABASE_URL must be set in production');
    }
  }

  return config;
}
