/**
 * Auth guard — Fastify preHandler hook that validates session JWTs.
 * 
 * Reads the JWT from the Authorization header (Bearer scheme) or
 * from a `session` cookie. Attaches the decoded user info to the
 * request for downstream route handlers.
 */

import type { FastifyRequest, FastifyReply } from 'fastify';
import jwt from 'jsonwebtoken';

export interface SessionPayload {
  sub: string;       // user ID
  email: string;
  displayName: string;
  avatarColor: string;
}

// Augment FastifyRequest to include the authenticated user
declare module 'fastify' {
  interface FastifyRequest {
    user?: SessionPayload;
  }
}

export function createAuthGuard(sessionSecret: string) {
  return async function authGuard(request: FastifyRequest, reply: FastifyReply): Promise<void> {
    let token: string | undefined;

    // Try Authorization header first
    const authHeader = request.headers.authorization;
    if (authHeader?.startsWith('Bearer ')) {
      token = authHeader.slice(7);
    }

    // Fall back to cookie
    if (!token) {
      token = (request.cookies as Record<string, string | undefined>)?.session;
    }

    if (!token) {
      reply.code(401).send({ error: 'Authentication required' });
      return;
    }

    try {
      const decoded = jwt.verify(token, sessionSecret) as SessionPayload;
      request.user = decoded;
    } catch {
      reply.code(401).send({ error: 'Invalid or expired session' });
    }
  };
}
