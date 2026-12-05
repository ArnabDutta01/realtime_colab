/**
 * Document Registry — manages the lifecycle of in-memory Y.Doc instances.
 *
 * Key invariants:
 * - At most one Y.Doc per docId is resident in memory at any time.
 * - Hydration is serialized per-doc via a mutex to prevent double-hydration
 *   when two clients connect within milliseconds.
 * - Updates arriving during hydration are buffered and applied after completion.
 * - Docs are destroyed after a grace period following the last client disconnect.
 * - LRU eviction caps memory when the resident doc count hits the limit.
 */

import * as Y from 'yjs';
import pino from 'pino';
import {
  DOC_IDLE_DESTROY_MS,
  MAX_RESIDENT_DOCS,
} from '@collab/protocol';

const logger = pino({ name: 'doc-registry' });

export interface DocEntry {
  doc: Y.Doc;
  subscriberCount: number;
  /**
   * True once broadcast/persistence/broker hooks are installed on `doc`.
   * Set by the first subscriber to finish setup (not "subscriberCount === 1":
   * with slow hydration several subscribers can be counted before any of
   * them gets to install the hooks, and then nobody would).
   */
  hooksInstalled?: boolean;
  /** Buffered inbound updates received while hydration was in progress. */
  pendingUpdates: Uint8Array[];
  /** True while the doc is being hydrated from storage. */
  hydrating: boolean;
  /** Resolve queue for callers waiting on hydration to complete. */
  hydrationWaiters: Array<() => void>;
  /** Timer handle for the idle destruction grace period. */
  destroyTimer: ReturnType<typeof setTimeout> | null;
  /** Epoch ms of last subscriber activity (for LRU ordering). */
  lastAccessAt: number;
  /** Callback fired when the doc is destroyed (for cleanup in connection manager). */
  onDestroy: Array<() => void>;
}

export type HydrationProvider = (docId: string) => Promise<Uint8Array | null>;

export class DocumentRegistry {
  private docs = new Map<string, DocEntry>();
  private hydrationProvider: HydrationProvider | null = null;

  /**
   * Register an optional hydration provider that loads the initial doc state.
   * In Chunk 1 (single-instance, no persistence), this is null — docs start empty.
   * In Chunk 2, this will load from PostgreSQL snapshots + update logs.
   */
  setHydrationProvider(provider: HydrationProvider): void {
    this.hydrationProvider = provider;
  }

  /**
   * Get or create a Y.Doc for the given docId.
   * If the doc doesn't exist, it is created and hydrated.
   * If hydration is already in progress, the caller waits for it to complete.
   *
   * Returns the ready-to-use Y.Doc.
   */
  async acquire(docId: string): Promise<Y.Doc> {
    let entry = this.docs.get(docId);

    if (entry) {
      // Cancel any pending destruction — a new subscriber arrived
      if (entry.destroyTimer !== null) {
        clearTimeout(entry.destroyTimer);
        entry.destroyTimer = null;
        logger.debug({ docId, event: 'idle_destroy_cancelled' }, 'cancelled idle destruction — new subscriber');
      }

      // If hydration is in progress, wait for it
      if (entry.hydrating) {
        await new Promise<void>((resolve) => {
          entry!.hydrationWaiters.push(resolve);
        });
      }

      entry.subscriberCount++;
      entry.lastAccessAt = Date.now();
      return entry.doc;
    }

    // Evict if at capacity before creating a new doc
    if (this.docs.size >= MAX_RESIDENT_DOCS) {
      this.evictLru(docId);
    }

    // Create new entry
    const doc = new Y.Doc({ gc: true });
    entry = {
      doc,
      subscriberCount: 0, // will be incremented below
      pendingUpdates: [],
      hydrating: true,
      hydrationWaiters: [],
      destroyTimer: null,
      lastAccessAt: Date.now(),
      onDestroy: [],
    };
    this.docs.set(docId, entry);

    // Hydrate from storage if a provider is available
    try {
      if (this.hydrationProvider) {
        const snapshot = await this.hydrationProvider(docId);
        if (snapshot && snapshot.length > 0) {
          Y.applyUpdate(doc, snapshot);
          logger.info({
            docId,
            event: 'hydration_complete',
            snapshotBytes: snapshot.length,
          }, 'hydrated from storage');
        }
      }
    } catch (err) {
      logger.error({ docId, event: 'hydration_failed', err }, 'hydration failed — doc starts empty');
      // The doc continues as empty; better than blocking all subscribers.
      // In a production system with persistence, this would trigger a degraded mode.
    }

    // Apply any updates that arrived during hydration
    for (const update of entry.pendingUpdates) {
      Y.applyUpdate(doc, update);
    }
    entry.pendingUpdates = [];

    // Mark hydration complete and wake waiters
    entry.hydrating = false;
    for (const resolve of entry.hydrationWaiters) {
      resolve();
    }
    entry.hydrationWaiters = [];

    entry.subscriberCount++;
    return doc;
  }

  /**
   * Buffer an inbound update for a doc that is currently hydrating.
   * Returns true if the update was buffered, false if the doc is ready
   * (caller should apply the update directly to the Y.Doc).
   */
  bufferIfHydrating(docId: string, update: Uint8Array): boolean {
    const entry = this.docs.get(docId);
    if (!entry || !entry.hydrating) return false;
    entry.pendingUpdates.push(update);
    return true;
  }

  /**
   * Decrement subscriber count. When it hits zero, start the idle
   * destruction timer (grace period before the doc is evicted from memory).
   */
  release(docId: string): void {
    const entry = this.docs.get(docId);
    if (!entry) return;

    entry.subscriberCount = Math.max(0, entry.subscriberCount - 1);

    if (entry.subscriberCount === 0 && entry.destroyTimer === null) {
      entry.destroyTimer = setTimeout(() => {
        this.destroy(docId, 'idle');
      }, DOC_IDLE_DESTROY_MS);
      logger.debug({
        docId,
        event: 'idle_destroy_scheduled',
        graceMs: DOC_IDLE_DESTROY_MS,
      }, 'starting idle destruction timer');
    }
  }

  /**
   * Get the Y.Doc for a docId if it is resident in memory.
   * Returns null if not loaded.
   */
  get(docId: string): Y.Doc | null {
    return this.docs.get(docId)?.doc ?? null;
  }

  /**
   * Get the full entry for a docId (for subscriber count checks, etc.).
   */
  getEntry(docId: string): DocEntry | null {
    return this.docs.get(docId) ?? null;
  }

  /**
   * Register a callback to fire when a doc is destroyed.
   */
  onDestroy(docId: string, callback: () => void): void {
    const entry = this.docs.get(docId);
    if (entry) {
      entry.onDestroy.push(callback);
    }
  }

  /**
   * Destroy a doc, freeing its memory. Called after idle timeout, LRU
   * eviction, or server shutdown.
   */
  destroy(docId: string, reason: 'idle' | 'eviction' | 'shutdown'): void {
    const entry = this.docs.get(docId);
    if (!entry) return;

    if (entry.destroyTimer !== null) {
      clearTimeout(entry.destroyTimer);
    }

    // Fire destroy callbacks (connection manager uses this to clean up)
    for (const cb of entry.onDestroy) {
      try { cb(); } catch { /* swallow — cleanup must not throw */ }
    }

    entry.doc.destroy();
    this.docs.delete(docId);
    logger.info({ docId, event: 'doc_destroyed', reason }, 'doc destroyed');
  }

  /**
   * Destroy all docs — used during graceful shutdown.
   */
  destroyAll(): void {
    for (const docId of [...this.docs.keys()]) {
      this.destroy(docId, 'shutdown');
    }
  }

  /** Current number of resident docs. */
  get size(): number {
    return this.docs.size;
  }

  /**
   * Evict the least-recently-accessed doc with zero subscribers.
   * If all docs have subscribers, evict the least-recently-accessed anyway.
   */
  private evictLru(excludeDocId: string): void {
    let victim: { docId: string; accessAt: number } | null = null;
    let idleVictim: { docId: string; accessAt: number } | null = null;

    for (const [docId, entry] of this.docs) {
      if (docId === excludeDocId) continue;

      if (entry.subscriberCount === 0) {
        if (!idleVictim || entry.lastAccessAt < idleVictim.accessAt) {
          idleVictim = { docId, accessAt: entry.lastAccessAt };
        }
      }
      if (!victim || entry.lastAccessAt < victim.accessAt) {
        victim = { docId, accessAt: entry.lastAccessAt };
      }
    }

    const target = idleVictim ?? victim;
    if (target) {
      logger.warn({ docId: target.docId, event: 'doc_evicted' }, 'evicting doc due to capacity limit');
      this.destroy(target.docId, 'eviction');
    }
  }
}
