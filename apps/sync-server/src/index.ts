/**
 * Sync Server entry point.
 *
 * Starts the uWebSockets.js server and wires up SIGTERM/SIGINT
 * for graceful shutdown.
 *
 * Environment variables:
 *   SYNC_PORT     - WebSocket server port (default: 9001)
 *   SYNC_HOST     - Bind address (default: 0.0.0.0)
 *   DATABASE_URL  - PostgreSQL connection string (optional; enables persistence)
 *   PG_POOL_SIZE  - PG connection pool size (default: 20)
 *   REDIS_URL     - Redis connection URL (optional; enables cross-instance sync)
 *   LOG_LEVEL     - Pino log level (default: info)
 */

import pino from 'pino';
import { SyncServer } from './ws/server.js';

const logger = pino({
  name: 'sync-main',
  level: process.env.LOG_LEVEL ?? 'info',
});

const PORT = parseInt(process.env.SYNC_PORT ?? process.env.PORT ?? '9001', 10);
const HOST = process.env.SYNC_HOST ?? '0.0.0.0';
// Trim whitespace and one pair of wrapping quotes (common when pasting from a .env file).
const DATABASE_URL = process.env.DATABASE_URL?.trim().replace(/^(['"])(.*)\1$/, '$2') || undefined;
const PG_POOL_SIZE = parseInt(process.env.PG_POOL_SIZE ?? '20', 10);
const REDIS_URL = process.env.REDIS_URL;

async function main() {
  if (process.env.NODE_ENV === 'production' && !process.env.TICKET_SECRET) {
    throw new Error('TICKET_SECRET must be set in production (otherwise connections are unauthenticated)');
  }

  const server = new SyncServer({
    databaseUrl: DATABASE_URL,
    poolSize: PG_POOL_SIZE,
    redisUrl: REDIS_URL,
  });

  // Graceful shutdown on SIGTERM (container orchestrator) and SIGINT (Ctrl+C)
  let shutdownInProgress = false;
  const shutdown = async (signal: string) => {
    if (shutdownInProgress) return;
    shutdownInProgress = true;

    logger.info({ event: 'shutdown_signal', signal }, `received ${signal} — draining`);
    await server.shutdown();
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));

  await server.listen({ port: PORT, host: HOST });
}

main().catch((err) => {
  logger.fatal({ event: 'startup_fatal', err }, 'fatal error starting sync server');
  process.exit(1);
});
