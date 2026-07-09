/**
 * Compaction Worker — Redis Streams consumer that processes compaction jobs.
 *
 * Architecture:
 * - Consumer group `compactor-group` on the `compaction:pending` stream
 * - Each worker uses a unique consumer name based on hostname/PID
 * - XREADGROUP with block timeout for efficient polling
 * - XAUTOCLAIM for crash recovery: claims messages pending > 5 minutes
 *   from dead consumers
 * - After successful compaction, XACK removes the message from the PEL
 *
 * The sync-server triggers compaction by XADD to `compaction:pending` with:
 *   { docId, instanceId, triggeredAt }
 *
 * Deduplication: if multiple servers trigger compaction for the same docId
 * within a short window, we only compact once (tracked via an in-progress set).
 */

import { Redis } from 'ioredis';
import { Pool } from 'pg';
import pino from 'pino';
import { compact, checkCompactionNeeded } from '@collab/crdt-persistence';

const logger = pino({ name: 'compaction-worker' });

const STREAM_KEY = 'compaction:pending';
const GROUP_NAME = 'compactor-group';
const BLOCK_MS = 5_000;                  // block 5s waiting for new messages
const AUTOCLAIM_IDLE_MS = 5 * 60_000;    // reclaim messages idle > 5 minutes
const AUTOCLAIM_INTERVAL_MS = 30_000;    // check for abandoned messages every 30s
const BATCH_SIZE = 10;                   // process up to 10 messages per XREADGROUP

export interface CompactionWorkerConfig {
  redisUrl: string;
  databaseUrl: string;
  pgPoolSize?: number;
  /** Unique consumer name within the group (defaults to hostname-pid). */
  consumerName?: string;
}

export class CompactionWorker {
  private redis: Redis;
  private pool: Pool;
  private consumerName: string;
  private running = false;
  private autoclaimTimer: ReturnType<typeof setInterval> | null = null;

  /** Docs currently being compacted (deduplication guard). */
  private inProgress = new Set<string>();

  constructor(config: CompactionWorkerConfig) {
    this.redis = new Redis(config.redisUrl, {
      lazyConnect: true,
      maxRetriesPerRequest: null,
      retryStrategy: (times: number) => Math.min(times * 200, 5000),
    });

    this.pool = new Pool({
      connectionString: config.databaseUrl,
      max: config.pgPoolSize ?? 5,
      statement_timeout: 30_000, // compaction can take a while
      idleTimeoutMillis: 30_000,
    });

    this.consumerName = config.consumerName ?? `worker-${process.pid}`;
  }

  /**
   * Connect to Redis, ensure the consumer group exists, and start processing.
   */
  async start(): Promise<void> {
    await this.redis.connect();

    // Create the consumer group if it doesn't exist.
    // MKSTREAM creates the stream if it doesn't exist either.
    try {
      await this.redis.xgroup('CREATE', STREAM_KEY, GROUP_NAME, '0', 'MKSTREAM');
      logger.info('created consumer group');
    } catch (err: unknown) {
      // BUSYGROUP = group already exists — that's fine
      if (err instanceof Error && err.message.includes('BUSYGROUP')) {
        logger.debug('consumer group already exists');
      } else {
        throw err;
      }
    }

    this.running = true;

    // Start the XAUTOCLAIM loop for crash recovery
    this.autoclaimTimer = setInterval(() => {
      this.autoclaimLoop().catch((err) => {
        logger.error({ err }, 'autoclaim loop failed');
      });
    }, AUTOCLAIM_INTERVAL_MS);

    if (this.autoclaimTimer.unref) {
      this.autoclaimTimer.unref();
    }

    logger.info(
      { consumerName: this.consumerName, group: GROUP_NAME },
      'compaction worker started',
    );

    // Start the main processing loop (non-blocking, runs in the background)
    this.processLoop().catch((err) => {
      logger.error({ err }, 'process loop crashed');
    });
  }

  /**
   * Main processing loop — XREADGROUP for new messages.
   */
  private async processLoop(): Promise<void> {
    while (this.running) {
      try {
        const results = await this.redis.xreadgroup(
          'GROUP', GROUP_NAME, this.consumerName,
          'COUNT', BATCH_SIZE.toString(),
          'BLOCK', BLOCK_MS.toString(),
          'STREAMS', STREAM_KEY, '>',
        ) as [string, [string, string[]][]][] | null;

        if (!results) continue; // timeout, no new messages

        for (const [, messages] of results) {
          for (const [messageId, fields] of messages) {
            await this.handleMessage(messageId, fields);
          }
        }
      } catch (err) {
        if (!this.running) break;
        logger.error({ err }, 'xreadgroup failed — retrying');
        await new Promise((r) => setTimeout(r, 1000));
      }
    }
  }

  /**
   * XAUTOCLAIM loop — reclaim messages from dead consumers.
   * Handles crash recovery: if a worker dies mid-compaction, its pending
   * messages are picked up by another worker after AUTOCLAIM_IDLE_MS.
   */
  private async autoclaimLoop(): Promise<void> {
    try {
      // XAUTOCLAIM returns [nextStartId, claimedMessages, deletedIds]
      const result = await this.redis.xautoclaim(
        STREAM_KEY,
        GROUP_NAME,
        this.consumerName,
        AUTOCLAIM_IDLE_MS.toString(),
        '0-0',
        'COUNT', BATCH_SIZE.toString(),
      ) as [string, Array<[string, string[]]>, string[]];

      const [, claimedMessages] = result;

      if (claimedMessages && claimedMessages.length > 0) {
        logger.info(
          { count: claimedMessages.length },
          'autoclaimed messages from dead consumers',
        );

        for (const [messageId, fields] of claimedMessages) {
          await this.handleMessage(messageId, fields);
        }
      }
    } catch (err) {
      // XAUTOCLAIM may fail if stream/group doesn't exist yet
      logger.debug({ err }, 'autoclaim failed (may be expected on first run)');
    }
  }

  /**
   * Process a single compaction message.
   * Fields come as flat [key, value, key, value, ...] array from ioredis.
   */
  private async handleMessage(messageId: string, fields: string[]): Promise<void> {
    // Parse fields array into a map
    const fieldMap = new Map<string, string>();
    for (let i = 0; i < fields.length; i += 2) {
      fieldMap.set(fields[i], fields[i + 1]);
    }

    const docId = fieldMap.get('docId');
    if (!docId) {
      logger.warn({ messageId }, 'compaction message missing docId — acking');
      await this.redis.xack(STREAM_KEY, GROUP_NAME, messageId);
      return;
    }

    // Deduplication: skip if already compacting this doc
    if (this.inProgress.has(docId)) {
      logger.debug({ docId, messageId }, 'compaction already in progress — acking duplicate');
      await this.redis.xack(STREAM_KEY, GROUP_NAME, messageId);
      return;
    }

    this.inProgress.add(docId);

    try {
      // Check if compaction is actually needed (the threshold may have changed
      // since the trigger was fired, or another worker already compacted)
      const check = await checkCompactionNeeded(this.pool, docId);

      if (!check.shouldCompact) {
        logger.debug({ docId }, 'compaction no longer needed — skipping');
        await this.redis.xack(STREAM_KEY, GROUP_NAME, messageId);
        return;
      }

      logger.info(
        { docId, reason: check.reason, logRows: check.logRowCount },
        'starting compaction',
      );

      const stats = await compact(this.pool, docId);

      logger.info({
        docId,
        snapshotSeq: stats.newSnapshotSeq.toString(),
        snapshotBytes: stats.snapshotBytes,
        rowsPruned: stats.rowsPruned,
        oldSnapshotsPruned: stats.oldSnapshotsPruned,
        durationMs: stats.durationMs,
      }, 'compaction succeeded');

      // ACK the message — removes it from the pending entries list (PEL)
      await this.redis.xack(STREAM_KEY, GROUP_NAME, messageId);
    } catch (err) {
      logger.error({ docId, messageId, err }, 'compaction failed — message will be retried');
      // Don't ACK — the message stays in the PEL and will be retried
      // (either on our next pass or via XAUTOCLAIM by another worker)
    } finally {
      this.inProgress.delete(docId);
    }
  }

  /**
   * Graceful shutdown:
   * 1. Stop the processing loop
   * 2. Wait for in-progress compactions to finish
   * 3. Close Redis and PG connections
   */
  async shutdown(): Promise<void> {
    logger.info('compaction worker shutting down');
    this.running = false;

    if (this.autoclaimTimer) {
      clearInterval(this.autoclaimTimer);
      this.autoclaimTimer = null;
    }

    // Wait for in-progress compactions to drain (max 30s)
    const drainStart = Date.now();
    while (this.inProgress.size > 0 && Date.now() - drainStart < 30_000) {
      await new Promise((r) => setTimeout(r, 500));
    }

    if (this.inProgress.size > 0) {
      logger.warn(
        { remaining: this.inProgress.size },
        'shutdown deadline: some compactions still in progress',
      );
    }

    try {
      this.redis.disconnect();
    } catch { /* swallow */ }

    try {
      await this.pool.end();
    } catch (err) {
      logger.error({ err }, 'error closing PG pool');
    }

    logger.info('compaction worker shutdown complete');
  }
}
