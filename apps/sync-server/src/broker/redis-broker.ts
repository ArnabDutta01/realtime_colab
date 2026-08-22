/**
 * Redis Pub/Sub Broker — cross-instance sync for horizontal scaling.
 *
 * Architecture:
 * - Two Redis connections: one for subscribing (blocking), one for publishing.
 * - Per-doc channels: `doc:{docId}:sync` and `doc:{docId}:awareness`
 * - Envelope: { originInstanceId, payload: base64(update) }
 * - Own messages are dropped via originInstanceId check (no echo loops).
 * - Anti-entropy: every ANTI_ENTROPY_INTERVAL_MS, publish state vectors on
 *   `doc:{docId}:sv`. Peers respond with diffs if they hold newer state.
 * - Compaction triggers: XADD to `compaction:pending` when thresholds are hit.
 *
 * Yjs guarantees make at-most-once pub/sub delivery acceptable:
 * updates are idempotent and commutative, so dropped messages are repaired
 * by the next reconnect handshake or anti-entropy tick.
 */

import { Redis } from 'ioredis';
import { randomUUID } from 'node:crypto';
import * as Y from 'yjs';
import pino from 'pino';
import {
  ANTI_ENTROPY_INTERVAL_MS,
  encodeSyncMessage,
  encodeAwarenessMessage,
} from '@collab/protocol';
import type { DocumentRegistry } from '../doc/registry.js';
import type { ConnectionManager } from '../ws/connection-manager.js';
import type { PresenceManager } from '../presence/manager.js';

const logger = pino({ name: 'redis-broker' });

/** Channel naming conventions for doc-scoped pub/sub. */
function syncChannel(docId: string): string {
  return `doc:${docId}:sync`;
}

function awarenessChannel(docId: string): string {
  return `doc:${docId}:awareness`;
}

function stateVectorChannel(docId: string): string {
  return `doc:${docId}:sv`;
}

/**
 * Envelope shape for cross-instance messages.
 * payload is base64-encoded binary data.
 */
interface BrokerEnvelope {
  originInstanceId: string;
  payload: string; // base64
}

export interface RedisBrokerConfig {
  /** Redis connection URL (e.g. redis://localhost:6379). */
  redisUrl: string;
}

export class RedisBroker {
  /** Unique ID for this server instance — used to drop own messages. */
  readonly instanceId: string;

  /** Subscriber connection — dedicated to blocking SUBSCRIBE calls. */
  private sub: Redis;
  /** Publisher connection — for PUBLISH and XADD. */
  private pub: Redis;

  private docRegistry: DocumentRegistry | null = null;
  private connectionManager: ConnectionManager | null = null;
  private presenceManager: PresenceManager | null = null;

  /** Set of docIds we are currently subscribed to. */
  private subscribedDocs = new Set<string>();

  /** Anti-entropy timer handle. */
  private antiEntropyTimer: ReturnType<typeof setInterval> | null = null;

  private started = false;
  private shuttingDown = false;

  constructor(config: RedisBrokerConfig) {
    this.instanceId = randomUUID();

    // Two separate connections: ioredis subscriber connection enters a
    // special mode where only (P)SUBSCRIBE commands are allowed.
    this.sub = new Redis(config.redisUrl, {
      lazyConnect: true,
      maxRetriesPerRequest: null,
      retryStrategy: (times: number) => Math.min(times * 200, 5000),
    });
    this.pub = new Redis(config.redisUrl, {
      lazyConnect: true,
      maxRetriesPerRequest: null,
      retryStrategy: (times: number) => Math.min(times * 200, 5000),
    });

    // Wire up subscriber message handler
    this.sub.on('message', (channel: string, message: string) => {
      this.handleMessage(channel, message);
    });

    this.sub.on('error', (err: Error) => {
      logger.error({ event: 'redis_subscriber_error', err }, 'redis subscriber error');
    });

    this.pub.on('error', (err: Error) => {
      logger.error({ event: 'redis_publisher_error', err }, 'redis publisher error');
    });
  }

  /**
   * Attach subsystems that the broker needs to interact with.
   * Must be called before start().
   */
  attach(
    docRegistry: DocumentRegistry,
    connectionManager: ConnectionManager,
    presenceManager: PresenceManager,
  ): void {
    this.docRegistry = docRegistry;
    this.connectionManager = connectionManager;
    this.presenceManager = presenceManager;
  }

  /**
   * Connect to Redis and start the anti-entropy timer.
   */
  async start(): Promise<void> {
    if (this.started) return;

    await Promise.all([this.sub.connect(), this.pub.connect()]);
    this.started = true;

    // Start anti-entropy tick
    this.antiEntropyTimer = setInterval(() => {
      this.antiEntropyTick().catch((err) => {
        logger.error({ err }, 'anti-entropy tick failed');
      });
    }, ANTI_ENTROPY_INTERVAL_MS);

    if (this.antiEntropyTimer.unref) {
      this.antiEntropyTimer.unref();
    }

    logger.info(
      { event: 'redis_broker_started', instanceId: this.instanceId, antiEntropyMs: ANTI_ENTROPY_INTERVAL_MS },
      'redis broker started',
    );
  }

  /**
   * Subscribe to channels for a document.
   * Called when a doc is first hydrated (first subscriber on this instance).
   */
  async subscribeDoc(docId: string): Promise<void> {
    if (this.subscribedDocs.has(docId) || !this.started) return;

    const channels = [
      syncChannel(docId),
      awarenessChannel(docId),
      stateVectorChannel(docId),
    ];

    await this.sub.subscribe(...channels);
    this.subscribedDocs.add(docId);

    logger.debug({ docId, event: 'redis_doc_subscribed', instanceId: this.instanceId }, 'subscribed to doc channels');
  }

  /**
   * Unsubscribe from channels for a document.
   * Called when a doc is destroyed (last subscriber left, after grace period).
   */
  async unsubscribeDoc(docId: string): Promise<void> {
    if (!this.subscribedDocs.has(docId)) return;

    const channels = [
      syncChannel(docId),
      awarenessChannel(docId),
      stateVectorChannel(docId),
    ];

    try {
      await this.sub.unsubscribe(...channels);
    } catch (err) {
      // During shutdown, the connection may already be closing
      if (!this.shuttingDown) {
        logger.error({ docId, event: 'redis_unsubscribe_failed', err }, 'failed to unsubscribe from doc channels');
      }
    }

    this.subscribedDocs.delete(docId);
    logger.debug({ docId, event: 'redis_doc_unsubscribed' }, 'unsubscribed from doc channels');
  }

  /**
   * Publish a sync update to other instances.
   * Called when a local Y.Doc receives an update from a local client.
   */
  publishSyncUpdate(docId: string, update: Uint8Array): void {
    if (!this.started) return;

    const envelope: BrokerEnvelope = {
      originInstanceId: this.instanceId,
      payload: Buffer.from(update).toString('base64'),
    };

    this.pub.publish(syncChannel(docId), JSON.stringify(envelope)).catch((err: Error) => {
      logger.error({ docId, event: 'redis_publish_sync_failed', err }, 'failed to publish sync update');
    });
  }

  /**
   * Publish an awareness update to other instances.
   */
  publishAwarenessUpdate(docId: string, update: Uint8Array): void {
    if (!this.started) return;

    const envelope: BrokerEnvelope = {
      originInstanceId: this.instanceId,
      payload: Buffer.from(update).toString('base64'),
    };

    this.pub.publish(awarenessChannel(docId), JSON.stringify(envelope)).catch((err: Error) => {
      logger.error({ docId, event: 'redis_publish_awareness_failed', err }, 'failed to publish awareness update');
    });
  }

  /**
   * Trigger compaction for a document by adding an entry to the
   * `compaction:pending` Redis Stream. The compactor worker consumes these.
   */
  async triggerCompaction(docId: string): Promise<void> {
    if (!this.started) return;

    try {
      await this.pub.xadd(
        'compaction:pending',
        '*',
        'docId', docId,
        'instanceId', this.instanceId,
        'triggeredAt', Date.now().toString(),
      );
      logger.info({ docId, event: 'compaction_queued' }, 'compaction job queued via XADD');
    } catch (err) {
      logger.error({ docId, event: 'compaction_queue_failed', err }, 'failed to queue compaction job');
    }
  }

  /**
   * Handle an incoming pub/sub message from Redis.
   * Dispatches to the appropriate handler based on channel prefix.
   */
  private handleMessage(channel: string, rawMessage: string): void {
    let envelope: BrokerEnvelope;
    try {
      envelope = JSON.parse(rawMessage);
    } catch {
      logger.warn({ channel, event: 'redis_invalid_json' }, 'invalid JSON in pub/sub message — discarding');
      return;
    }

    // Drop our own messages — origin check prevents echo loops
    if (envelope.originInstanceId === this.instanceId) {
      return;
    }

    if (!envelope.payload || typeof envelope.payload !== 'string') {
      logger.warn({ channel, event: 'redis_missing_payload' }, 'missing payload in pub/sub envelope');
      return;
    }

    // Extract docId from channel name: `doc:{docId}:{type}`
    const match = channel.match(/^doc:(.+?):(sync|awareness|sv)$/);
    if (!match) {
      logger.warn({ channel, event: 'redis_unrecognized_channel' }, 'unrecognized channel format');
      return;
    }

    const docId = match[1];
    const channelType = match[2];

    const payload = Buffer.from(envelope.payload, 'base64');

    switch (channelType) {
      case 'sync':
        this.handleRemoteSyncUpdate(docId, payload);
        break;
      case 'awareness':
        this.handleRemoteAwarenessUpdate(docId, payload);
        break;
      case 'sv':
        this.handleRemoteStateVector(docId, payload, envelope.originInstanceId);
        break;
    }
  }

  /**
   * Apply a sync update received from another instance.
   * The update is applied to the local Y.Doc and broadcast to local clients.
   */
  private handleRemoteSyncUpdate(docId: string, update: Uint8Array): void {
    if (!this.docRegistry) return;

    const doc = this.docRegistry.get(docId);
    if (!doc) return; // Doc not loaded on this instance

    // Buffer if hydrating
    if (this.docRegistry.bufferIfHydrating(docId, update)) {
      return;
    }

    // Apply the update to the local Y.Doc.
    // Use 'redis' as the transaction origin so the doc update listener
    // can distinguish remote updates and avoid re-publishing them.
    Y.applyUpdate(doc, update, 'redis');

    // Broadcast to local clients (the doc update listener handles this
    // via the 'update' event, but with origin 'redis' the sync handler
    // will broadcast without re-publishing to Redis).

    logger.debug({ docId, event: 'redis_remote_sync_applied', updateBytes: update.length }, 'applied remote sync update');
  }

  /**
   * Apply an awareness update received from another instance.
   */
  private handleRemoteAwarenessUpdate(docId: string, update: Uint8Array): void {
    if (!this.presenceManager) return;

    this.presenceManager.applyUpdate(docId, update);
    logger.debug({ docId, event: 'redis_remote_awareness_applied' }, 'applied remote awareness update');
  }

  /**
   * Handle a state vector received from another instance (anti-entropy).
   * Compare with our local state and publish any diffs the remote is missing.
   */
  private handleRemoteStateVector(
    docId: string,
    remoteStateVector: Uint8Array,
    remoteInstanceId: string,
  ): void {
    if (!this.docRegistry) return;

    const doc = this.docRegistry.get(docId);
    if (!doc) return;

    try {
      // Compute the diff: what updates do we have that the remote is missing?
      const diff = Y.encodeStateAsUpdate(doc, remoteStateVector);

      // Only publish if we actually have something new.
      // A zero-diff update from Yjs is still a valid (empty) update blob,
      // but we check length to avoid unnecessary traffic.
      // The minimum meaningful diff is more than 2 bytes (the empty update header).
      if (diff.length > 2) {
        const envelope: BrokerEnvelope = {
          originInstanceId: this.instanceId,
          payload: Buffer.from(diff).toString('base64'),
        };

        this.pub.publish(syncChannel(docId), JSON.stringify(envelope)).catch((err: Error) => {
          logger.error({ docId, event: 'anti_entropy_diff_publish_failed', err }, 'failed to publish anti-entropy diff');
        });

        logger.debug(
          { docId, diffBytes: diff.length, toInstance: remoteInstanceId },
          'published anti-entropy diff',
        );
      }
    } catch (err) {
      logger.error({ docId, event: 'anti_entropy_diff_failed', err }, 'anti-entropy diff computation failed');
    }
  }

  /**
   * Anti-entropy tick: for every resident doc, publish our state vector
   * so peers can detect and repair divergence.
   */
  private async antiEntropyTick(): Promise<void> {
    if (!this.docRegistry) return;

    for (const docId of this.subscribedDocs) {
      const doc = this.docRegistry.get(docId);
      if (!doc) continue;

      const stateVector = Y.encodeStateVector(doc);
      const envelope: BrokerEnvelope = {
        originInstanceId: this.instanceId,
        payload: Buffer.from(stateVector).toString('base64'),
      };

      try {
        await this.pub.publish(stateVectorChannel(docId), JSON.stringify(envelope));
      } catch (err) {
        logger.error({ docId, event: 'anti_entropy_sv_publish_failed', err }, 'failed to publish state vector');
      }
    }

    if (this.subscribedDocs.size > 0) {
      logger.debug(
        { docCount: this.subscribedDocs.size },
        'anti-entropy tick: published state vectors',
      );
    }
  }

  /**
   * Graceful shutdown:
   * 1. Stop the anti-entropy timer
   * 2. Unsubscribe from all channels
   * 3. Disconnect both Redis connections
   */
  async shutdown(): Promise<void> {
    this.shuttingDown = true;
    logger.info({ event: 'redis_broker_shutdown_start' }, 'redis broker shutting down');

    if (this.antiEntropyTimer) {
      clearInterval(this.antiEntropyTimer);
      this.antiEntropyTimer = null;
    }

    // Unsubscribe all
    for (const docId of [...this.subscribedDocs]) {
      await this.unsubscribeDoc(docId);
    }

    // Disconnect
    try {
      this.sub.disconnect();
    } catch { /* swallow */ }
    try {
      this.pub.disconnect();
    } catch { /* swallow */ }

    this.started = false;
    logger.info({ event: 'redis_broker_shutdown_complete' }, 'redis broker shutdown complete');
  }

  /** Whether the broker is connected and active. */
  get isStarted(): boolean {
    return this.started;
  }

  /** Number of docs currently subscribed to. */
  get subscribedDocCount(): number {
    return this.subscribedDocs.size;
  }

  /** Expose publisher for direct stream operations (e.g. compaction triggers). */
  getPublisher(): Redis {
    return this.pub;
  }
}
