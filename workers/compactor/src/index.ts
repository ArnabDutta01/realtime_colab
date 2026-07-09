/**
 * Compactor worker entry point.
 *
 * Starts the Redis Streams consumer that processes background
 * compaction jobs triggered by sync-server instances.
 *
 * Environment variables:
 *   REDIS_URL     - Redis connection URL (required)
 *   DATABASE_URL  - PostgreSQL connection string (required)
 *   PG_POOL_SIZE  - PG pool size for compaction queries (default: 5)
 *   WORKER_NAME   - Unique consumer name (default: worker-{pid})
 */

import { CompactionWorker } from './compaction-worker.js';

const REDIS_URL = process.env.REDIS_URL;
const DATABASE_URL = process.env.DATABASE_URL;
const PG_POOL_SIZE = parseInt(process.env.PG_POOL_SIZE ?? '5', 10);
const WORKER_NAME = process.env.WORKER_NAME;

if (!REDIS_URL) {
  console.error('REDIS_URL is required');
  process.exit(1);
}

if (!DATABASE_URL) {
  console.error('DATABASE_URL is required');
  process.exit(1);
}

async function main() {
  const worker = new CompactionWorker({
    redisUrl: REDIS_URL!,
    databaseUrl: DATABASE_URL!,
    pgPoolSize: PG_POOL_SIZE,
    consumerName: WORKER_NAME,
  });

  const shutdown = async () => {
    await worker.shutdown();
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  await worker.start();
}

main().catch((err) => {
  console.error('Fatal error starting compaction worker:', err);
  process.exit(1);
});
