/**
 * ACL routes — share documents, manage access roles.
 * Only document owners can modify ACL entries.
 */

import type { FastifyInstance } from 'fastify';
import { AclService } from '../services/acl-service.js';
import { DocService } from '../services/doc-service.js';
import { createAuthGuard } from '../middleware/auth-guard.js';
import type { Config } from '../config.js';

const aclService = new AclService();
const docService = new DocService();

export async function aclRoutes(app: FastifyInstance, config: Config): Promise<void> {
  const authGuard = createAuthGuard(config.sessionSecret);

  // All ACL routes require auth
  app.addHook('preHandler', authGuard);

  /**
   * POST /docs/:docId/acl
   * Share a document with a user by email.
   */
  app.post('/docs/:docId/acl', async (request, reply) => {
    const user = request.user!;
    const { docId } = request.params as { docId: string };
    const { email, role } = request.body as { email?: string; role?: string };

    if (!email || !role) {
      return reply.code(400).send({ error: 'email and role are required' });
    }

    if (!['viewer', 'commenter', 'editor'].includes(role)) {
      return reply.code(400).send({ error: 'role must be viewer, commenter, or editor' });
    }

    // Only owners can share
    const doc = await docService.getForUser(docId, user.sub);
    if (!doc) {
      return reply.code(404).send({ error: 'Document not found' });
    }
    if (doc.ownerId !== user.sub) {
      return reply.code(403).send({ error: 'Only the document owner can manage sharing' });
    }

    const entry = await aclService.share(docId, email, role as 'viewer' | 'commenter' | 'editor', user.sub);
    if (!entry) {
      return reply.code(404).send({ error: 'User not found or cannot share with the owner' });
    }

    reply.code(201).send({ acl: entry });
  });

  /**
   * GET /docs/:docId/acl
   * List all users with access to a document.
   */
  app.get('/docs/:docId/acl', async (request, reply) => {
    const user = request.user!;
    const { docId } = request.params as { docId: string };

    // Must have access to view ACL
    const doc = await docService.getForUser(docId, user.sub);
    if (!doc) {
      return reply.code(404).send({ error: 'Document not found' });
    }

    const entries = await aclService.listForDoc(docId);
    reply.send({ acl: entries, isOwner: doc.ownerId === user.sub });
  });

  /**
   * DELETE /docs/:docId/acl/:userId
   * Remove a user's access to a document.
   */
  app.delete('/docs/:docId/acl/:userId', async (request, reply) => {
    const user = request.user!;
    const { docId, userId } = request.params as { docId: string; userId: string };

    // Only owners can revoke
    const doc = await docService.getForUser(docId, user.sub);
    if (!doc) {
      return reply.code(404).send({ error: 'Document not found' });
    }
    if (doc.ownerId !== user.sub) {
      return reply.code(403).send({ error: 'Only the document owner can manage sharing' });
    }

    const revoked = await aclService.revoke(docId, userId);
    if (!revoked) {
      return reply.code(404).send({ error: 'ACL entry not found' });
    }

    reply.send({ ok: true });
  });
}
