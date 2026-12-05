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
import fastifyStatic from '@fastify/static';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { initPool, closePool } from './db.js';
import { runMigrations } from './migrate.js';
import { attachSyncProxy } from './ws-proxy.js';
import { authRoutes } from './routes/auth.js';
import { documentRoutes } from './routes/documents.js';
import { ticketRoutes } from './routes/tickets.js';
import { aclRoutes } from './routes/acl.js';

const config = loadConfig();
const logger = pino({ name: 'api-server' });

async function main() {
  // Initialize database pool
  const pool = initPool(config.databaseUrl);
  if (process.env.RUN_MIGRATIONS !== 'false') {
    await runMigrations(pool);
  }

  const app = Fastify({
    // Behind a PaaS load balancer: honor X-Forwarded-* for proto/host/ip.
    trustProxy: true,
    logger: {
      level: 'info',
      // pino-pretty is for humans in dev; plain JSON logs in production.
      ...(process.env.NODE_ENV === 'production' ? {} : { transport: { target: 'pino-pretty' } }),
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

  // Serve the built web app (single-origin deploy). Unknown GETs fall back to
  // index.html so client-side navigation and refreshes work.
  if (config.webDistDir) {
    const root = resolve(config.webDistDir);
    if (!existsSync(root)) {
      throw new Error(`WEB_DIST_DIR not found: ${root} (did the web build run?)`);
    }
    await app.register(fastifyStatic, { root, wildcard: false });
    app.setNotFoundHandler((request, reply) => {
      if (request.method === 'GET' && request.headers.accept?.includes('text/html')) {
        return reply.sendFile('index.html');
      }
      return reply.code(404).send({ error: 'Not found' });
    });
  }

  if (config.syncProxyPort > 0) {
    attachSyncProxy(app.server, config.syncProxyPort);
  }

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
