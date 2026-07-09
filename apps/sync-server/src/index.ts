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
 */

import { SyncServer } from './ws/server.js';

const PORT = parseInt(process.env.SYNC_PORT ?? '9001', 10);
const HOST = process.env.SYNC_HOST ?? '0.0.0.0';
const DATABASE_URL = process.env.DATABASE_URL;
const PG_POOL_SIZE = parseInt(process.env.PG_POOL_SIZE ?? '20', 10);
const REDIS_URL = process.env.REDIS_URL;

async function main() {
  const server = new SyncServer({
    databaseUrl: DATABASE_URL,
    poolSize: PG_POOL_SIZE,
    redisUrl: REDIS_URL,
  });

  // Graceful shutdown on SIGTERM (container orchestrator) and SIGINT (Ctrl+C)
  const shutdown = async () => {
    await server.shutdown();
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  await server.listen({ port: PORT, host: HOST });
}

main().catch((err) => {
  console.error('Fatal error starting sync server:', err);
  process.exit(1);
});
