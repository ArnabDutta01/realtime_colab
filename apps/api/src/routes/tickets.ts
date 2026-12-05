/**
 * Ticket routes — mint short-lived JWTs for WebSocket upgrade.
 * 
 * Flow:
 *   1. Client authenticates (has a session)
 *   2. Client requests POST /docs/:docId/ticket
 *   3. Server resolves ACL, mints a 60s single-use ticket
 *   4. Client connects to sync server: wss://sync/d/{docId}?t={ticket}
 */

import type { FastifyInstance } from 'fastify';
import { TicketService } from '../services/ticket-service.js';
import { DocService } from '../services/doc-service.js';
import { createAuthGuard } from '../middleware/auth-guard.js';
import type { Config } from '../config.js';

const docService = new DocService();

export async function ticketRoutes(app: FastifyInstance, config: Config): Promise<void> {
  const authGuard = createAuthGuard(config.sessionSecret);
  const ticketService = new TicketService({
    secret: config.ticketSecret,
    issuer: 'collab-api',
    ttlSeconds: config.ticketTtlSeconds,
  });

  /**
   * POST /docs/:docId/ticket
   * Mint a WebSocket upgrade ticket for the given document.
   */
  app.post(
    '/docs/:docId/ticket',
    { preHandler: authGuard },
    async (request, reply) => {
      const user = request.user!;
      const { docId } = request.params as { docId: string };

      // Resolve the user's role on this document
      const role = await docService.resolveRole(docId, user.sub);
      if (!role) {
        return reply.code(403).send({ error: 'No access to this document' });
      }

      const ticket = ticketService.mint({
        userId: user.sub,
        docId,
        role,
        displayName: user.displayName,
        avatarColor: user.avatarColor,
      });

      // No explicit sync URL → same origin as this request (the API forwards
      // /d/* upgrades to the sync server). request.protocol honors trustProxy.
      const base = config.syncServerUrl
        || `${request.protocol === 'https' ? 'wss' : 'ws'}://${request.host}`;

      reply.send({
        ticket,
        syncUrl: `${base}/d/${encodeURIComponent(docId)}`,
      });
    },
  );
}
