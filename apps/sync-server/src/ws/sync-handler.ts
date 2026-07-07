/**
 * Sync Handler — processes Yjs sync protocol messages.
 *
 * Implements the y-protocols sync handshake:
 *   1. Client → Server: SyncStep1(stateVector) — "here's what I have"
 *   2. Server → Client: SyncStep2(diffUpdate) — "here's what you're missing"
 *   3. Bidirectional: Server also sends its own SyncStep1 to learn what IT is missing
 *   4. Thereafter: incremental Update messages, applied commutatively
 *
 * Updates are idempotent and merge without conflict by Yjs construction.
 * Order and duplication don't matter.
 */

import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import pino from 'pino';
import { encodeSyncMessage } from '@collab/protocol';
import type { DocumentRegistry } from '../doc/registry.js';
import type { ConnectionManager, ClientSession } from '../ws/connection-manager.js';

const logger = pino({ name: 'sync-handler' });

export class SyncHandler {
  constructor(
    private docRegistry: DocumentRegistry,
    private connectionManager: ConnectionManager,
  ) {}

  /**
   * Initiate the sync handshake for a newly connected client.
   * Sends SyncStep1 from the server to request the client's missing updates.
   */
  async initSync(session: ClientSession, docId: string): Promise<void> {
    const doc = this.docRegistry.get(docId);
    if (!doc) {
      logger.error({ docId, socketId: session.socketId }, 'initSync called but doc not loaded');
      return;
    }

    // Send server's SyncStep1 to the client
    const encoder = encoding.createEncoder();
    syncProtocol.writeSyncStep1(encoder, doc);
    const syncStep1 = encoding.toUint8Array(encoder);
    const message = encodeSyncMessage(syncStep1);

    this.connectionManager.sendTo(session.socketId, message);

    // Also send SyncStep2 — the full server state so the client can catch up
    const encoder2 = encoding.createEncoder();
    syncProtocol.writeSyncStep2(encoder2, doc);
    const syncStep2 = encoding.toUint8Array(encoder2);
    const message2 = encodeSyncMessage(syncStep2);

    this.connectionManager.sendTo(session.socketId, message2);

    logger.debug({ docId, socketId: session.socketId }, 'sync handshake initiated');
  }

  /**
   * Handle an incoming sync message from a client.
   *
   * The payload is a y-protocols sync message which may be:
   * - SyncStep1: client is requesting our diff
   * - SyncStep2 / Update: client is sending us data
   *
   * For editor role: apply update to doc + broadcast to other subscribers.
   * For viewer/commenter: discard SYNC updates (handled by caller via role check).
   */
  handleSyncMessage(session: ClientSession, docId: string, syncPayload: Uint8Array): void {
    const doc = this.docRegistry.get(docId);
    if (!doc) {
      logger.warn({ docId, socketId: session.socketId }, 'sync message for unloaded doc');
      return;
    }

    // Buffer if hydrating
    if (this.docRegistry.bufferIfHydrating(docId, syncPayload)) {
      logger.debug({ docId, socketId: session.socketId }, 'buffered update during hydration');
      return;
    }

    const decoder = decoding.createDecoder(syncPayload);
    const encoder = encoding.createEncoder();

    const messageType = syncProtocol.readSyncMessage(
      decoder,
      encoder,
      doc,
      null, // no transaction origin for server-side application
    );

    // If there's a response to send back (e.g., SyncStep2 reply to client's SyncStep1)
    if (encoding.length(encoder) > 0) {
      const response = encoding.toUint8Array(encoder);
      const responseMessage = encodeSyncMessage(response);
      this.connectionManager.sendTo(session.socketId, responseMessage);
    }

    // messageType 2 = Update — broadcast to other subscribers
    // messageType 0 = SyncStep1 (request), messageType 1 = SyncStep2 (initial state)
    // Updates (type 2) should be relayed to all other clients
    if (messageType === 2) {
      // Re-encode the update for broadcast (the original payload is the update)
      const broadcastMessage = encodeSyncMessage(syncPayload);
      this.connectionManager.broadcast(docId, broadcastMessage, session.socketId);
    }
  }

  /**
   * Handle a Y.Doc 'update' event — called when the local Y.Doc changes.
   * Broadcasts the update to all subscribers except the origin.
   *
   * This is used as an alternative broadcast path: instead of re-broadcasting
   * the raw client message, we listen to the doc's own update events.
   */
  setupDocUpdateListener(docId: string, doc: Y.Doc): void {
    doc.on('update', (update: Uint8Array, origin: string | null) => {
      const message = encodeSyncMessage(update);
      // origin is the socketId of the client that made the edit (if set)
      this.connectionManager.broadcast(docId, message, origin ?? undefined);
    });
  }
}
