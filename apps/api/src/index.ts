/**
 * API Server entry point.
 * 
 * Fastify-based control plane server handling:
 * - Authentication (signup, login, session)
 * - Document CRUD (create, list, rename, soft-delete)
 * - Ticket minting for WebSocket upgrade
 * - ACL management (share, list, revoke)
 */

import Fastify from 'fastify';
import cookie from '@fastify/cookie';
import cors from '@fastify/cors';
import pino from 'pino';
import { loadConfig } from './config.js';
import { initPool, closePool } from './db.js';
import { authRoutes } from './routes/auth.js';
import { documentRoutes } from './routes/documents.js';
import { ticketRoutes } from './routes/tickets.js';
import { aclRoutes } from './routes/acl.js';

const config = loadConfig();
const logger = pino({ name: 'api-server' });

async function main() {
  // Initialize database pool
  initPool(config.databaseUrl);

  const app = Fastify({
    logger: {
      level: 'info',
      transport: {
        target: 'pino-pretty',
      },
    },
  });

  // Register plugins
  await app.register(cors, {
    origin: config.corsOrigin,
    credentials: true,
  });
  await app.register(cookie);

  // Register route groups
  await app.register((instance) => authRoutes(instance, config), { prefix: '/auth' });
  await app.register((instance) => documentRoutes(instance, config), { prefix: '/docs' });
  await app.register((instance) => ticketRoutes(instance, config), { prefix: '/' });
  await app.register((instance) => aclRoutes(instance, config), { prefix: '/' });

  // Health check
  app.get('/health', async () => ({ status: 'ok' }));

  // Graceful shutdown
  const shutdown = async () => {
    logger.info('shutting down API server');
    await app.close();
    await closePool();
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  // Start
  await app.listen({ port: config.port, host: config.host });
  logger.info({ port: config.port, host: config.host }, 'API server listening');
}

main().catch((err) => {
  logger.error({ err }, 'Fatal error starting API server');
  process.exit(1);
});
