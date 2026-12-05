/**
 * Minimal forward-only migration runner.
 *
 * Applies every infra/migrations/*.sql file (in filename order) that has not
 * yet been recorded in `schema_migrations`. Each file manages its own
 * transaction (they contain BEGIN/COMMIT). Safe to run on every boot.
 */

import { readdir, readFile } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import type pg from 'pg';
import pino from 'pino';

const logger = pino({ name: 'migrate' });

const DEFAULT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '../../../infra/migrations');

export async function runMigrations(pool: pg.Pool, dir = process.env.MIGRATIONS_DIR ?? DEFAULT_DIR): Promise<void> {
  const client = await pool.connect();
  try {
    // Serialize concurrent boots (e.g. two instances starting together).
    await client.query('SELECT pg_advisory_lock(727_001)');
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        name       TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
      )`);

    const { rows } = await client.query<{ name: string }>('SELECT name FROM schema_migrations');
    const applied = new Set(rows.map((r) => r.name));
    const files = (await readdir(dir)).filter((f) => f.endsWith('.sql')).sort();

    for (const file of files) {
      if (applied.has(file)) continue;
      logger.info({ file }, 'applying migration');
      await client.query(await readFile(join(dir, file), 'utf8'));
      await client.query('INSERT INTO schema_migrations (name) VALUES ($1)', [file]);
    }
    logger.info({ total: files.length }, 'migrations up to date');
  } finally {
    await client.query('SELECT pg_advisory_unlock(727_001)').catch(() => {});
    client.release();
  }
}
