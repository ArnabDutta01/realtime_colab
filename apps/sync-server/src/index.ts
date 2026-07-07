/**
 * Sync Server entry point.
 *
 * Starts the uWebSockets.js server and wires up SIGTERM/SIGINT
 * for graceful shutdown.
 */

import { SyncServer } from './ws/server.js';

const PORT = parseInt(process.env.SYNC_PORT ?? '9001', 10);
const HOST = process.env.SYNC_HOST ?? '0.0.0.0';

async function main() {
  const server = new SyncServer();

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
