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
      logger.error({ event: 'init_sync_no_doc', docId, socketId: session.socketId }, 'initSync called but doc not loaded');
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

    logger.debug({ event: 'sync_handshake_initiated', docId, socketId: session.socketId }, 'sync handshake initiated');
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
      logger.warn({ event: 'sync_msg_no_doc', docId, socketId: session.socketId }, 'sync message for unloaded doc');
      return;
    }

    // Buffer if hydrating
    if (this.docRegistry.bufferIfHydrating(docId, syncPayload)) {
      logger.debug({ event: 'update_buffered_hydration', docId, socketId: session.socketId }, 'buffered update during hydration');
      return;
    }

    const decoder = decoding.createDecoder(syncPayload);
    const encoder = encoding.createEncoder();

    // Pass the client's socketId as the transaction origin so:
    // 1. The doc update listener can exclude the sender from broadcast
    // 2. The persistence bridge records the correct origin UID
    // 3. The Redis publish hook can attribute the update source
    const messageType = syncProtocol.readSyncMessage(
      decoder,
      encoder,
      doc,
      session.socketId,
    );

    // If there's a response to send back (e.g., SyncStep2 reply to client's SyncStep1)
    if (encoding.length(encoder) > 0) {
      const response = encoding.toUint8Array(encoder);
      const responseMessage = encodeSyncMessage(response);
      this.connectionManager.sendTo(session.socketId, responseMessage);
    }

    // Broadcast is handled by the doc 'update' event listener (setupDocUpdateListener)
    // which automatically excludes the origin socketId and publishes to Redis.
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
      // Wrap the raw Yjs update in y-protocols sync format (adds messageType=2 prefix)
      // before wrapping in our protocol's SYNC envelope.
      const innerEncoder = encoding.createEncoder();
      syncProtocol.writeUpdate(innerEncoder, update);
      const syncPayload = encoding.toUint8Array(innerEncoder);
      const message = encodeSyncMessage(syncPayload);
      // origin is the socketId of the client that made the edit, or 'redis' for cross-instance
      this.connectionManager.broadcast(docId, message, origin ?? undefined);
    });
  }
}
