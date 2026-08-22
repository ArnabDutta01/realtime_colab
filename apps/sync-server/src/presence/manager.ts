/**
 * Presence Manager — wraps Yjs Awareness for cursor/selection tracking.
 *
 * Each document gets its own Awareness instance. The manager handles:
 * - Per-doc awareness lifecycle (create on doc hydration, destroy on doc eviction)
 * - Broadcasting awareness updates to subscribers
 * - Pruning stale entries (30s TTL) for crashed/disconnected tabs
 * - Setting and clearing user awareness state
 */

import { Awareness, encodeAwarenessUpdate, applyAwarenessUpdate, removeAwarenessStates } from 'y-protocols/awareness';
import * as Y from 'yjs';
import pino from 'pino';
import { AWARENESS_TTL_MS, encodeAwarenessMessage } from '@collab/protocol';
import type { ConnectionManager } from '../ws/connection-manager.js';

const logger = pino({ name: 'presence' });

export interface UserAwareness {
  user: {
    id: string;
    name: string;
    color: string;
  };
  cursor: unknown | null;   // Yjs RelativePosition — opaque at this layer
  selection: { anchor: unknown; head: unknown } | null;
}

export class PresenceManager {
  /** docId → Awareness instance */
  private awarenessMap = new Map<string, Awareness>();
  /** Interval handle for the TTL pruner. */
  private pruneInterval: ReturnType<typeof setInterval> | null = null;
  private connectionManager: ConnectionManager;

  constructor(connectionManager: ConnectionManager) {
    this.connectionManager = connectionManager;
  }

  /**
   * Start the background pruner that removes stale awareness entries.
   * Call once at server startup.
   */
  startPruner(): void {
    if (this.pruneInterval) return;

    // Check every 10 seconds for stale entries
    this.pruneInterval = setInterval(() => {
      this.pruneStale();
    }, 10_000);

    // Don't prevent process exit
    if (this.pruneInterval.unref) {
      this.pruneInterval.unref();
    }
  }

  /**
   * Stop the background pruner. Call during shutdown.
   */
  stopPruner(): void {
    if (this.pruneInterval) {
      clearInterval(this.pruneInterval);
      this.pruneInterval = null;
    }
  }

  /**
   * Get or create the Awareness instance for a document.
   * The awareness instance is tied to the document's Y.Doc.
   */
  getOrCreate(docId: string, doc: Y.Doc): Awareness {
    let awareness = this.awarenessMap.get(docId);
    if (awareness) return awareness;

    awareness = new Awareness(doc);

    // When awareness changes, broadcast to all doc subscribers
    awareness.on('update', ({ added, updated, removed }: {
      added: number[];
      updated: number[];
      removed: number[];
    }) => {
      const changedClients = [...added, ...updated, ...removed];
      if (changedClients.length === 0) return;

      const encodedUpdate = encodeAwarenessUpdate(awareness!, changedClients);
      const message = encodeAwarenessMessage(encodedUpdate);

      this.connectionManager.broadcast(docId, message);
    });

    this.awarenessMap.set(docId, awareness);
    logger.debug({ docId, event: 'awareness_created' }, 'awareness created');
    return awareness;
  }

  /**
   * Get an existing awareness instance (returns null if not created yet).
   */
  get(docId: string): Awareness | null {
    return this.awarenessMap.get(docId) ?? null;
  }

  /**
   * Apply an incoming awareness update from a client.
   */
  applyUpdate(docId: string, update: Uint8Array): void {
    const awareness = this.awarenessMap.get(docId);
    if (!awareness) {
      logger.warn({ docId, event: 'awareness_update_unknown_doc' }, 'awareness update for unknown doc — discarding');
      return;
    }

    try {
      applyAwarenessUpdate(awareness, update, null);
    } catch (err) {
      logger.warn({ docId, event: 'awareness_update_failed', err }, 'failed to apply awareness update');
    }
  }

  /**
   * Get the full encoded awareness state for a document.
   * Used to send the current state to a newly connected client.
   */
  getFullState(docId: string): Uint8Array | null {
    const awareness = this.awarenessMap.get(docId);
    if (!awareness) return null;

    const clients = Array.from(awareness.getStates().keys());
    if (clients.length === 0) return null;

    return encodeAwarenessUpdate(awareness, clients);
  }

  /**
   * Remove a specific client's awareness state (on disconnect).
   */
  removeClient(docId: string, awarenessClientId: number): void {
    const awareness = this.awarenessMap.get(docId);
    if (!awareness) return;

    removeAwarenessStates(awareness, [awarenessClientId], null);
    logger.debug({ docId, awarenessClientId, event: 'awareness_client_removed' }, 'removed client awareness state');
  }

  /**
   * Destroy the awareness instance for a document (when the doc is evicted).
   */
  destroy(docId: string): void {
    const awareness = this.awarenessMap.get(docId);
    if (!awareness) return;

    awareness.destroy();
    this.awarenessMap.delete(docId);
    logger.debug({ docId, event: 'awareness_destroyed' }, 'awareness destroyed');
  }

  /**
   * Destroy all awareness instances — used during shutdown.
   */
  destroyAll(): void {
    for (const docId of [...this.awarenessMap.keys()]) {
      this.destroy(docId);
    }
  }

  /**
   * Prune stale awareness entries across all docs.
   * An entry is stale if its clock hasn't been updated within AWARENESS_TTL_MS.
   */
  private pruneStale(): void {
    const now = Date.now();

    for (const [docId, awareness] of this.awarenessMap) {
      const states = awareness.getStates();
      const meta = awareness.meta;
      const staleClients: number[] = [];

      for (const [clientId] of states) {
        const clientMeta = meta.get(clientId);
        if (!clientMeta) continue;

        const age = now - clientMeta.lastUpdated;
        if (age > AWARENESS_TTL_MS) {
          staleClients.push(clientId);
        }
      }

      if (staleClients.length > 0) {
        removeAwarenessStates(awareness, staleClients, null);
        logger.debug({ docId, event: 'awareness_pruned', pruned: staleClients.length }, 'pruned stale awareness entries');
      }
    }
  }
}
