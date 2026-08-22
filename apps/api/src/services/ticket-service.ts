/**
 * Ticket service — mints short-lived, single-use JWTs for WebSocket upgrade.
 * 
 * Per the spec: tickets are 60s, single-use, contain user/doc/role claims.
 * Single-use enforcement: track consumed ticket IDs in a Set with TTL cleanup.
 * In production, this would use Redis SET NX EX for distributed single-use.
 */

import jwt from 'jsonwebtoken';
import { randomUUID } from 'node:crypto';
import type { TicketClaims, TicketConfig } from '@collab/protocol';
import { DEFAULT_TICKET_TTL_SECONDS } from '@collab/protocol';

/** In-memory consumed ticket tracking. Uses a Map<jti, expiresAt> for TTL cleanup. */
const consumedTickets = new Map<string, number>();

// Periodic cleanup of expired consumed ticket entries (every 5 minutes)
setInterval(() => {
  const now = Math.floor(Date.now() / 1000);
  for (const [jti, expiresAt] of consumedTickets) {
    if (expiresAt < now) {
      consumedTickets.delete(jti);
    }
  }
}, 5 * 60 * 1000).unref();

export interface MintTicketInput {
  userId: string;
  docId: string;
  role: 'viewer' | 'commenter' | 'editor';
  displayName: string;
  avatarColor: string;
}

export class TicketService {
  private secret: string;
  private issuer: string;
  private ttlSeconds: number;

  constructor(config: TicketConfig) {
    this.secret = config.secret;
    this.issuer = config.issuer;
    this.ttlSeconds = config.ttlSeconds ?? DEFAULT_TICKET_TTL_SECONDS;
  }

  /**
   * Mint a new ticket JWT for WebSocket upgrade.
   */
  mint(input: MintTicketInput): string {
    const jti = randomUUID();
    const payload: TicketClaims & { jti: string } = {
      sub: input.userId,
      docId: input.docId,
      role: input.role,
      displayName: input.displayName,
      avatarColor: input.avatarColor,
      jti,
    };

    return jwt.sign(payload, this.secret, {
      issuer: this.issuer,
      expiresIn: this.ttlSeconds,
    });
  }

  /**
   * Verify and consume a ticket JWT. Returns claims if valid and not yet used.
   * Returns null if invalid, expired, or already consumed.
   */
  verifyAndConsume(token: string): TicketClaims | null {
    try {
      const decoded = jwt.verify(token, this.secret, {
        issuer: this.issuer,
      }) as TicketClaims & { jti: string; exp: number };

      // Single-use check
      if (consumedTickets.has(decoded.jti)) {
        return null;
      }

      // Mark as consumed
      consumedTickets.set(decoded.jti, decoded.exp);

      return {
        sub: decoded.sub,
        docId: decoded.docId,
        role: decoded.role,
        displayName: decoded.displayName,
        avatarColor: decoded.avatarColor,
      };
    } catch {
      return null;
    }
  }
}
