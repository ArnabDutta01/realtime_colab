/**
 * Ticket JWT types for WebSocket upgrade authentication.
 *
 * The control plane mints a short-lived (60s), single-use JWT ticket
 * that the client presents as a query parameter on the WS upgrade URL.
 * This avoids sending session cookies over WebSocket (CSWSH mitigation).
 *
 * Flow:
 *   1. Client authenticates with the control plane (session cookie / bearer token)
 *   2. Client requests a ticket: POST /api/docs/:docId/ticket
 *   3. Control plane returns { ticket: "<JWT>" }
 *   4. Client connects: wss://sync.example.com/d/{docId}?t={ticket}
 *   5. Sync server validates ticket, extracts claims, upgrades connection
 */

/** The role a user has on a specific document. */
export type DocumentRole = 'viewer' | 'commenter' | 'editor';

/**
 * JWT payload claims for a WebSocket upgrade ticket.
 * Standard JWT claims (iss, iat, exp, jti) are also present but handled
 * by the JWT library; these are the application-specific claims.
 */
export interface TicketClaims {
  /** Subject — the authenticated user's ID (UUID). */
  sub: string;

  /** Document ID this ticket grants access to (UUID). */
  docId: string;

  /** The user's role on this document at ticket mint time. */
  role: DocumentRole;

  /** User display name for awareness state. */
  displayName: string;

  /** User's avatar color (hex like '#5b8def'). */
  avatarColor: string;
}

/**
 * Validated ticket data after JWT verification.
 * Includes both the decoded claims and metadata from the verification step.
 */
export interface ValidatedTicket {
  claims: TicketClaims;

  /** Unique ticket ID (jti claim) — used for single-use enforcement. */
  ticketId: string;

  /** Epoch seconds when the ticket expires. */
  expiresAt: number;
}

/**
 * Configuration for ticket JWT operations.
 */
export interface TicketConfig {
  /** HMAC secret or RSA/EC key for signing/verification. */
  secret: string;

  /** Issuer claim value. */
  issuer: string;

  /** TTL in seconds. Default: 60 (per spec). */
  ttlSeconds?: number;
}

/** Default ticket TTL — 60 seconds, single-use. */
export const DEFAULT_TICKET_TTL_SECONDS = 60;
