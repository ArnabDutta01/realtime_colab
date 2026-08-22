/**
 * Document routes — CRUD operations for document management.
 * All routes require authentication.
 */

import type { FastifyInstance } from 'fastify';
import { DocService } from '../services/doc-service.js';
import { createAuthGuard } from '../middleware/auth-guard.js';
import type { Config } from '../config.js';

const docService = new DocService();

export async function documentRoutes(app: FastifyInstance, config: Config): Promise<void> {
  const authGuard = createAuthGuard(config.sessionSecret);

  // All doc routes require auth
  app.addHook('preHandler', authGuard);

  /**
   * POST /docs
   * Create a new document.
   */
  app.post('/', async (request, reply) => {
    const user = request.user!;
    const { title } = (request.body as { title?: string }) ?? {};

    const doc = await docService.create(user.sub, title || 'Untitled');
    reply.code(201).send({ doc });
  });

  /**
   * GET /docs
   * List all documents accessible to the authenticated user.
   */
  app.get('/', async (request, reply) => {
    const user = request.user!;
    const docs = await docService.listForUser(user.sub);
    reply.send({ docs });
  });

  /**
   * PATCH /docs/:id
   * Rename a document (owner only).
   */
  app.patch('/:id', async (request, reply) => {
    const user = request.user!;
    const { id } = request.params as { id: string };
    const { title } = request.body as { title?: string };

    if (!title) {
      return reply.code(400).send({ error: 'title is required' });
    }

    const doc = await docService.rename(id, user.sub, title);
    if (!doc) {
      return reply.code(404).send({ error: 'Document not found or not owned by you' });
    }

    reply.send({ doc });
  });

  /**
   * DELETE /docs/:id
   * Soft-delete a document (owner only).
   */
  app.delete('/:id', async (request, reply) => {
    const user = request.user!;
    const { id } = request.params as { id: string };

    const deleted = await docService.softDelete(id, user.sub);
    if (!deleted) {
      return reply.code(404).send({ error: 'Document not found or not owned by you' });
    }

    reply.send({ ok: true });
  });
}
