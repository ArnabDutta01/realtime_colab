/**
 * Connection Manager — per-instance registry of active WebSocket sessions.
 *
 * Responsibilities:
 * - Track all active sessions grouped by docId
 * - Broadcast messages to all subscribers of a doc (with sender exclusion)
 * - Monitor backpressure per socket and drop slow consumers
 * - Enforce per-message role authorization (3 violations → 4403 drop)
 */

import pino from 'pino';
import {
  CloseCode,
  BACKPRESSURE_THRESHOLD_BYTES,
  BACKPRESSURE_DURATION_MS,
  ROLE_VIOLATION_LIMIT,
} from '@collab/protocol';
import type { DocumentRole } from '@collab/protocol';

const logger = pino({ name: 'connection-manager' });

export interface ClientSession {
  socketId: string;
  userId: string;
  docId: string;
  role: DocumentRole;
  displayName: string;
  avatarColor: string;
  awarenessClientId: number;
  lastPongAt: number;
  /** Bytes buffered in the outbound queue (from uWS getBufferedAmount). */
  backpressureBytes: number;
  /** Epoch ms when backpressure first exceeded the threshold (0 if under). */
  backpressureSince: number;
  /** Count of unauthorized message attempts (e.g. viewer sending updates). */
  roleViolations: number;
  /** The raw uWS WebSocket handle for sending and closing. */
  ws: WebSocketHandle;
}

/**
 * Minimal WebSocket handle interface — abstracts uWS.WebSocket so the
 * connection manager doesn't import uWS directly (aids testing).
 */
export interface WebSocketHandle {
  send(message: Uint8Array | ArrayBuffer, isBinary: boolean): number;
  close(code?: number, reason?: string): void;
  getBufferedAmount(): number;
}

/**
 * Callback signature for when a session is forcibly dropped.
 */
export type DropCallback = (session: ClientSession, code: CloseCode, reason: string) => void;

export class ConnectionManager {
  /** docId → set of sessions */
  private docSessions = new Map<string, Map<string, ClientSession>>();
  /** socketId → session (for fast lookup on message/close) */
  private sessionIndex = new Map<string, ClientSession>();

  private dropCallback: DropCallback | null = null;

  /**
   * Register a callback invoked when a session is forcibly dropped
   * (backpressure, role violations, etc.). The caller should handle
   * awareness cleanup and doc registry release.
   */
  onDrop(callback: DropCallback): void {
    this.dropCallback = callback;
  }

  /**
   * Register a new client session.
   */
  register(session: ClientSession): void {
    this.sessionIndex.set(session.socketId, session);

    let docMap = this.docSessions.get(session.docId);
    if (!docMap) {
      docMap = new Map();
      this.docSessions.set(session.docId, docMap);
    }
    docMap.set(session.socketId, session);

    logger.info({
      event: 'session_registered',
      socketId: session.socketId,
      userId: session.userId,
      docId: session.docId,
      role: session.role,
    }, 'session registered');
  }

  /**
   * Remove a session from the registry.
   */
  unregister(socketId: string): ClientSession | null {
    const session = this.sessionIndex.get(socketId);
    if (!session) return null;

    this.sessionIndex.delete(socketId);

    const docMap = this.docSessions.get(session.docId);
    if (docMap) {
      docMap.delete(socketId);
      if (docMap.size === 0) {
        this.docSessions.delete(session.docId);
      }
    }

    logger.info({
      event: 'session_unregistered',
      socketId: session.socketId,
      docId: session.docId,
      userId: session.userId,
    }, 'session unregistered');

    return session;
  }

  /**
   * Get a session by socket ID.
   */
  getSession(socketId: string): ClientSession | null {
    return this.sessionIndex.get(socketId) ?? null;
  }

  /**
   * Get all sessions for a document.
   */
  sessionsForDoc(docId: string): ReadonlyMap<string, ClientSession> {
    return this.docSessions.get(docId) ?? new Map();
  }

  /**
   * Number of connected clients for a document.
   */
  subscriberCount(docId: string): number {
    return this.docSessions.get(docId)?.size ?? 0;
  }

  /**
   * Broadcast a binary message to all subscribers of a document,
   * optionally excluding the sender.
   */
  broadcast(docId: string, payload: Uint8Array, exceptSocketId?: string): void {
    const docMap = this.docSessions.get(docId);
    if (!docMap) return;

    for (const [socketId, session] of docMap) {
      if (socketId === exceptSocketId) continue;

      try {
        session.ws.send(payload, true);
      } catch (err) {
        logger.warn({
          event: 'broadcast_send_failed',
          socketId,
          docId,
          userId: session.userId,
          err,
        }, 'send failed during broadcast');
      }
    }
  }

  /**
   * Send a message to a specific session.
   */
  sendTo(socketId: string, payload: Uint8Array): boolean {
    const session = this.sessionIndex.get(socketId);
    if (!session) return false;

    try {
      session.ws.send(payload, true);
      return true;
    } catch {
      return false;
    }
  }

  /**
   * Check backpressure on all active sessions and drop slow consumers.
   * Called periodically (e.g. every 5s) by the server's tick loop.
   */
  checkBackpressure(): void {
    const now = Date.now();

    for (const session of this.sessionIndex.values()) {
      const buffered = session.ws.getBufferedAmount();
      session.backpressureBytes = buffered;

      if (buffered > BACKPRESSURE_THRESHOLD_BYTES) {
        if (session.backpressureSince === 0) {
          session.backpressureSince = now;
          logger.warn({
            event: 'backpressure_exceeded',
            socketId: session.socketId,
            docId: session.docId,
            userId: session.userId,
            bufferedBytes: buffered,
          }, 'backpressure threshold exceeded — monitoring');
        } else if (now - session.backpressureSince > BACKPRESSURE_DURATION_MS) {
          this.drop(session.socketId, CloseCode.SLOW_CONSUMER, 'outbound buffer overflow');
        }
      } else {
        session.backpressureSince = 0;
      }
    }
  }

  /**
   * Record a role violation (e.g. viewer sending SYNC updates).
   * Discards the update, flags the session, and drops after 3 violations.
   *
   * Returns true if the session was dropped.
   */
  recordRoleViolation(socketId: string): boolean {
    const session = this.sessionIndex.get(socketId);
    if (!session) return false;

    session.roleViolations++;
    logger.warn({
      event: 'role_violation',
      socketId,
      docId: session.docId,
      userId: session.userId,
      violations: session.roleViolations,
      limit: ROLE_VIOLATION_LIMIT,
    }, 'role violation — unauthorized message discarded');

    if (session.roleViolations >= ROLE_VIOLATION_LIMIT) {
      logger.warn({
        event: 'role_violation_drop',
        socketId,
        docId: session.docId,
        userId: session.userId,
        violations: session.roleViolations,
      }, 'dropping session — role violation limit exceeded');
      this.drop(socketId, CloseCode.PERMISSION_DENIED, 'repeated unauthorized messages');
      return true;
    }
    return false;
  }

  /**
   * Forcibly drop a session with a close code and reason.
   */
  drop(socketId: string, code: CloseCode, reason: string): void {
    const session = this.sessionIndex.get(socketId);
    if (!session) return;

    logger.warn({
      event: 'session_dropped',
      socketId,
      docId: session.docId,
      userId: session.userId,
      code,
      reason,
    }, 'dropping session');

    if (this.dropCallback) {
      this.dropCallback(session, code, reason);
    }

    try {
      session.ws.close(code, reason);
    } catch {
      // Socket may already be closed
    }

    this.unregister(socketId);
  }

  /**
   * Drop all sessions — used during graceful shutdown.
   */
  dropAll(code: CloseCode, reason: string): void {
    for (const socketId of [...this.sessionIndex.keys()]) {
      this.drop(socketId, code, reason);
    }
  }

  /**
   * Iterate over all active sessions (across all docs).
   * Used by heartbeat and metrics.
   */
  allSessions(): IterableIterator<ClientSession> {
    return this.sessionIndex.values();
  }

  /** Total number of active sessions across all docs. */
  get totalSessions(): number {
    return this.sessionIndex.size;
  }

  /** Total number of docs with at least one subscriber. */
  get activeDocs(): number {
    return this.docSessions.size;
  }
}
