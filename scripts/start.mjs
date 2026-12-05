#!/usr/bin/env node
/**
 * Single-service production launcher.
 *
 * Runs the sync server on an internal port and the API (which also serves the
 * web app and forwards /d/* WebSocket upgrades to the sync server) on the
 * public $PORT. If either process exits, the other is stopped and this
 * process exits non-zero so the host restarts the whole service.
 */
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const SYNC_PORT = process.env.SYNC_INTERNAL_PORT ?? '9001';

const children = [
  spawn(process.execPath, [join(root, 'apps/sync-server/dist/index.js')], {
    stdio: 'inherit',
    env: { ...process.env, SYNC_HOST: '127.0.0.1', SYNC_PORT, TRUST_PROXY: 'true', PG_POOL_SIZE: process.env.PG_POOL_SIZE ?? '5' },
  }),
  spawn(process.execPath, [join(root, 'apps/api/dist/index.js')], {
    stdio: 'inherit',
    env: {
      ...process.env,
      SYNC_PROXY_PORT: SYNC_PORT,
      WEB_DIST_DIR: process.env.WEB_DIST_DIR ?? join(root, 'apps/web/dist'),
    },
  }),
];

let stopping = false;
function stopAll(code) {
  if (stopping) return;
  stopping = true;
  for (const c of children) if (c.exitCode === null) c.kill('SIGTERM');
  // Give children time to drain, then force exit.
  setTimeout(() => process.exit(code), 10_000).unref();
  Promise.all(children.map((c) => (c.exitCode !== null ? null : new Promise((r) => c.once('exit', r)))))
    .then(() => process.exit(code));
}

for (const c of children) {
  c.on('exit', (code, signal) => {
    if (!stopping) {
      console.error(`[start] child ${c.spawnargs[1]} exited (code=${code}, signal=${signal}) — stopping service`);
      stopAll(code || 1);
    }
  });
}
process.on('SIGTERM', () => stopAll(0));
process.on('SIGINT', () => stopAll(0));
