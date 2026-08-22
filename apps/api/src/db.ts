/**
 * PostgreSQL connection pool singleton.
 * 
 * Uses node-postgres (pg) with a pool sized for the control plane's
 * workload — mostly short-lived CRUD queries, not the high-throughput
 * append-only writes handled by the sync server's persistence bridge.
 */

import pg from 'pg';
import pino from 'pino';

const logger = pino({ name: 'db' });

let pool: pg.Pool | null = null;

export function getPool(): pg.Pool {
  if (!pool) {
    throw new Error('Database pool not initialized — call initPool() first');
  }
  return pool;
}

export function initPool(connectionString: string): pg.Pool {
  pool = new pg.Pool({
    connectionString,
    max: 10,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });

  pool.on('error', (err) => {
    logger.error({ err }, 'unexpected pool error');
  });

  logger.info('database pool initialized');
  return pool;
}

export async function closePool(): Promise<void> {
  if (pool) {
    await pool.end();
    pool = null;
    logger.info('database pool closed');
  }
}
