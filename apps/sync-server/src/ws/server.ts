/**
 * WebSocket Server — the uWebSockets.js entry point.
 *
 * Wires together all subsystems:
 * - Document Registry (Y.Doc lifecycle)
 * - Connection Manager (session tracking, broadcast)
 * - Sync Handler (y-protocols message processing)
 * - Presence Manager (awareness/cursor state)
 * - Heartbeat Manager (keepalive, dead peer detection)
 * - Persistence Bridge (PG-backed durability)  ← Chunk 2
 * - Redis Broker (cross-instance pub/sub)      ← Chunk 3
 * - Rate Limiter (IP-based upgrade throttling) ← Chunk 5
 * - Prometheus Metrics (telemetry)             ← Chunk 5
 *
 * This is the "hot path" — only WebSocket concerns live here.
 * HTTP/REST endpoints live in the separate API server (Fastify).
 */

import uWS from 'uWebSockets.js';
import { randomUUID } from 'node:crypto';
import jwt from 'jsonwebtoken';
import pino from 'pino';
import {
  decodeMessage,
  MessageType,
  PingPongKind,
  encodePongMessage,
  encodeAwarenessMessage,
  CloseCode,
  CLOSE_REASONS,
  MalformedFrameError,
  MAX_INBOUND_FRAME_BYTES,
  isTerminalClose,
  DRAIN_DEADLINE_MS,
} from '@collab/protocol';
import { DocumentRegistry } from '../doc/registry.js';
import { ConnectionManager, type ClientSession, type WebSocketHandle } from './connection-manager.js';
import { SyncHandler } from './sync-handler.js';
import { PresenceManager } from '../presence/manager.js';
import { HeartbeatManager } from './heartbeat.js';
import { PersistenceBridge, type PersistenceBridgeConfig } from '../persistence/bridge.js';
import { RedisBroker, type RedisBrokerConfig } from '../broker/redis-broker.js';
import { UpgradeRateLimiter } from './rate-limiter.js';
import {
  metricsRegistry,
  hydrationDuration,
  residentDocs,
  wsBufferedBytes,
  flushFailures,
  wsConnections,
  wsMessages,
  rateLimitRejections,
  roleViolations,
  shutdownDuration,
} from '../telemetry/metrics.js';

/** Structured base logger — all child loggers inherit these fields. */
const baseLogger = pino({
  name: 'ws-server',
  level: process.env.LOG_LEVEL ?? 'info',
});

export interface ServerConfig {
  port: number;
  host?: string;
  /** PostgreSQL connection string. If provided, enables persistence. */
  databaseUrl?: string;
  /** PG pool size (default 20). */
  poolSize?: number;
  /** Redis connection URL. If provided, enables cross-instance sync. */
  redisUrl?: string;
}

const TICKET_SECRET = process.env.TICKET_SECRET ?? '';
const TRUST_PROXY = process.env.TRUST_PROXY === 'true';

/** Per-socket user data attached by uWS */
interface SocketData {
  socketId: string;
  docId: string;
  userId: string;
  role: 'viewer' | 'commenter' | 'editor';
  displayName: string;
  avatarColor: string;
  awarenessClientId: number;
}

export class SyncServer {
  private app: uWS.TemplatedApp;
  private listenSocket: uWS.us_listen_socket | null = null;
  private docRegistry: DocumentRegistry;
  private connectionManager: ConnectionManager;
  private syncHandler: SyncHandler;
  private presenceManager: PresenceManager;
  private heartbeatManager: HeartbeatManager;
  private persistenceBridge: PersistenceBridge | null = null;
  private redisBroker: RedisBroker | null = null;
  private rateLimiter: UpgradeRateLimiter;
  private rateLimitingEnabled: boolean;
  private isShuttingDown = false;
  /**
   * Inbound frames received while a socket's open() setup (hydration, listener
   * and persistence wiring) is still running. They are replayed through the
   * normal handler once setup completes, so no edit is applied before the
   * broadcast/persistence hooks exist.
   */
  private pendingMessages = new Map<string, Uint8Array[]>();
  private logger = baseLogger;

  constructor(config?: { databaseUrl?: string; poolSize?: number; redisUrl?: string; disableRateLimiting?: boolean }) {
    this.docRegistry = new DocumentRegistry();
    this.connectionManager = new ConnectionManager();
    this.syncHandler = new SyncHandler(this.docRegistry, this.connectionManager);
    this.presenceManager = new PresenceManager(this.connectionManager);
    this.heartbeatManager = new HeartbeatManager(this.connectionManager);
    this.rateLimiter = new UpgradeRateLimiter();
    this.rateLimitingEnabled = !(config?.disableRateLimiting);

    // Wire up the drop callback so we clean up awareness on forced drops
    this.connectionManager.onDrop((session, code, reason) => {
      this.presenceManager.removeClient(session.docId, session.awarenessClientId);
      this.docRegistry.release(session.docId);
    });

    // Initialize persistence if a database URL is provided
    if (config?.databaseUrl) {
      this.persistenceBridge = new PersistenceBridge({
        databaseUrl: config.databaseUrl,
        poolSize: config.poolSize,
      });
      this.persistenceBridge.attach(this.docRegistry);
      this.logger.info({ event: 'persistence_enabled' }, 'persistence layer enabled');
    } else {
      this.logger.info({ event: 'persistence_disabled' }, 'running without persistence (in-memory only)');
    }

    // Initialize Redis broker for cross-instance sync
    if (config?.redisUrl) {
      this.redisBroker = new RedisBroker({ redisUrl: config.redisUrl });
      this.redisBroker.attach(this.docRegistry, this.connectionManager, this.presenceManager);
      this.logger.info({
        event: 'redis_broker_enabled',
        instanceId: this.redisBroker.instanceId,
      }, 'redis broker enabled');

      // Wire compaction triggers through Redis Streams when both systems are active
      if (this.persistenceBridge) {
        const broker = this.redisBroker;
        this.persistenceBridge.setCompactionTrigger(async (docId: string) => {
          await broker.triggerCompaction(docId);
        });
      }
    } else {
      this.logger.info({ event: 'redis_broker_disabled' }, 'running without redis broker (single instance)');
    }

    this.app = this.createApp();
  }

  /** Expose for testing */
  getDocRegistry(): DocumentRegistry { return this.docRegistry; }
  getConnectionManager(): ConnectionManager { return this.connectionManager; }
  getPersistenceBridge(): PersistenceBridge | null { return this.persistenceBridge; }
  getRedisBroker(): RedisBroker | null { return this.redisBroker; }

  private createApp(): uWS.TemplatedApp {
    const app = uWS.App();

    // --- Prometheus /metrics endpoint ---
    // uWS requires careful async handling: responses can be aborted at any
    // time, and res.cork() is synchronous. We must track abort state and
    // call cork() inside the async callback.
    app.get('/metrics', (res, _req) => {
      // Snapshot current gauge values before serving
      residentDocs.set(this.docRegistry.size);
      this.updateBufferedBytesGauge();

      let aborted = false;
      res.onAborted(() => { aborted = true; });

      metricsRegistry.metrics().then((metrics) => {
        if (aborted) return;
        res.cork(() => {
          res.writeHeader('Content-Type', metricsRegistry.contentType);
          res.end(metrics);
        });
      }).catch(() => {
        if (aborted) return;
        res.cork(() => {
          res.writeStatus('500 Internal Server Error').end('metrics error');
        });
      });
    });

    // --- Health endpoint ---
    app.get('/health', (res, _req) => {
      res.cork(() => {
        res.writeHeader('Content-Type', 'application/json');
        res.end(JSON.stringify({
          status: this.isShuttingDown ? 'draining' : 'ok',
          residentDocs: this.docRegistry.size,
          connections: this.connectionManager.totalSessions,
        }));
      });
    });

    // --- WebSocket handler ---
    app.ws<SocketData>('/d/:docId', {
      /* Configuration */
      maxPayloadLength: MAX_INBOUND_FRAME_BYTES,
      idleTimeout: 0, // We handle keepalive ourselves
      compression: uWS.SHARED_COMPRESSOR,

      /* --- Upgrade --- */
      upgrade: (res, req, context) => {
        if (this.isShuttingDown) {
          res.writeStatus('503 Service Unavailable').end('shutting down');
          return;
        }

        // Rate limiting: 5 upgrade attempts / 10s / IP
        if (this.rateLimitingEnabled) {
          // Behind a proxy (TRUST_PROXY=true) every connection shares the
          // proxy's address, which would rate-limit all users as one IP.
          const forwarded = TRUST_PROXY ? req.getHeader('x-forwarded-for').split(',')[0].trim() : '';
          const ip = forwarded || Buffer.from(res.getRemoteAddressAsText()).toString();
          if (!this.rateLimiter.allow(ip)) {
            rateLimitRejections.inc();
            res.writeStatus('429 Too Many Requests').end('rate limit exceeded');
            return;
          }
        }

        const docId = req.getParameter(0);

        // Ticket JWT validation — extract `t` query parameter
        let userId: string;
        let role: 'viewer' | 'commenter' | 'editor';
        let displayName: string;
        let avatarColor: string;

        const queryString = req.getQuery();
        const params = new URLSearchParams(queryString);
        const ticket = params.get('t');

        if (TICKET_SECRET && !ticket) {
          // A secret is configured, so every connection must present a ticket.
          // Without this check, omitting `?t=` fell through to the anonymous
          // dev path below and granted editor access to any document.
          res.writeStatus('401 Unauthorized').end('missing ticket');
          return;
        }

        if (TICKET_SECRET && ticket) {
          try {
            const decoded = jwt.verify(ticket, TICKET_SECRET, { algorithms: ['HS256'] }) as {
              sub: string; docId: string; role: string;
              displayName: string; avatarColor: string;
            };
            if (decoded.docId !== docId) {
              res.writeStatus('403 Forbidden').end('ticket docId mismatch');
              return;
            }
            userId = decoded.sub;
            role = decoded.role as 'viewer' | 'commenter' | 'editor';
            displayName = decoded.displayName;
            avatarColor = decoded.avatarColor;
          } catch {
            res.writeStatus('401 Unauthorized').end('invalid or expired ticket');
            return;
          }
        } else {
          // Dev/testing only: no TICKET_SECRET configured (index.ts refuses to
          // start this way when NODE_ENV=production).
          userId = params.get('userId') || `anon-${randomUUID().slice(0, 8)}`;
          role = (params.get('role') as 'viewer' | 'commenter' | 'editor') || 'editor';
          displayName = params.get('name') || `User ${userId.slice(0, 6)}`;
          avatarColor = params.get('color') || '#5b8def';
        }

        if (!docId) {
          res.writeStatus('400 Bad Request').end('missing docId');
          return;
        }

        const socketData: SocketData = {
          socketId: randomUUID(),
          docId,
          userId,
          role,
          displayName,
          avatarColor,
          awarenessClientId: Math.floor(Math.random() * Number.MAX_SAFE_INTEGER),
        };

        res.upgrade(
          socketData,
          req.getHeader('sec-websocket-key'),
          req.getHeader('sec-websocket-protocol'),
          req.getHeader('sec-websocket-extensions'),
          context,
        );
      },

      /* --- Open --- */
      open: async (ws) => {
        const data = ws.getUserData();
        this.pendingMessages.set(data.socketId, []);
        const log = this.logger.child({
          socketId: data.socketId,
          docId: data.docId,
          userId: data.userId,
        });

        log.info({
          event: 'ws_connected',
          role: data.role,
        }, 'ws connected');

        // Update metrics
        wsConnections.inc();

        // Create a WebSocketHandle adapter for the connection manager
        const handle: WebSocketHandle = {
          send: (msg, isBinary) => ws.send(msg, isBinary),
          close: (code, reason) => ws.end(code, reason),
          getBufferedAmount: () => ws.getBufferedAmount(),
        };

        const session: ClientSession = {
          socketId: data.socketId,
          userId: data.userId,
          docId: data.docId,
          role: data.role,
          displayName: data.displayName,
          avatarColor: data.avatarColor,
          awarenessClientId: data.awarenessClientId,
          lastPongAt: Date.now(),
          backpressureBytes: 0,
          backpressureSince: 0,
          roleViolations: 0,
          ws: handle,
        };

        // Register the session
        this.connectionManager.register(session);

        try {
          // Acquire (or create) the Y.Doc for this document — instrument hydration timing
          const hydrationEnd = hydrationDuration.startTimer();
          let hydrationStatus = 'ok';
          try {
            const doc = await this.docRegistry.acquire(data.docId);
            hydrationEnd({ status: hydrationStatus });

            // Update resident doc gauge
            residentDocs.set(this.docRegistry.size);

            // Set up awareness for this doc
            const awareness = this.presenceManager.getOrCreate(data.docId, doc);

            // Set up the doc update listener and persistence hooks (only on first subscriber)
            const entry = this.docRegistry.getEntry(data.docId);
            if (entry && !entry.hooksInstalled) {
              entry.hooksInstalled = true;
              this.syncHandler.setupDocUpdateListener(data.docId, doc);

              // Chunk 2: install persistence hooks (update listener → append writer)
              if (this.persistenceBridge) {
                this.persistenceBridge.setupDocPersistence(data.docId, doc);
              }

              // Chunk 3: subscribe to Redis channels for cross-instance sync
              if (this.redisBroker) {
                const broker = this.redisBroker;
                broker.subscribeDoc(data.docId).catch((err) => {
                  log.error({ event: 'redis_subscribe_failed', err }, 'redis subscribe failed');
                });

                // Hook into Y.Doc updates to publish to Redis for other instances.
                // Use a named origin to distinguish local client edits from remote
                // Redis updates — only publish edits that originated from local clients.
                doc.on('update', (update: Uint8Array, origin: unknown) => {
                  // Don't re-publish updates that came from Redis (origin === 'redis')
                  if (origin === 'redis') return;
                  broker.publishSyncUpdate(data.docId, update);
                });

                // Hook into awareness updates to publish cross-instance.
                // The PresenceManager already broadcasts locally; here we also
                // publish to Redis so other instances receive awareness changes.
                const awarenessInstance = this.presenceManager.get(data.docId);
                if (awarenessInstance) {
                  // Import is already available at module level in presence/manager.ts
                  // but we need the raw encoder here. Use the y-protocols export directly.
                  const { encodeAwarenessUpdate: encodeAU } = await import('y-protocols/awareness');
                  awarenessInstance.on('update', ({ added, updated, removed }: {
                    added: number[]; updated: number[]; removed: number[];
                  }) => {
                    const changedClients = [...added, ...updated, ...removed];
                    if (changedClients.length === 0) return;
                    const encodedUpdate = encodeAU(awarenessInstance, changedClients);
                    broker.publishAwarenessUpdate(data.docId, encodedUpdate);
                  });
                }
              }

              // Register doc destroy callbacks once per doc lifecycle (not per subscriber)
              this.docRegistry.onDestroy(data.docId, () => {
                this.presenceManager.destroy(data.docId);
              });

              if (this.persistenceBridge) {
                const bridge = this.persistenceBridge;
                this.docRegistry.onDestroy(data.docId, () => {
                  bridge.teardownDocPersistence(data.docId, doc, 'idle').catch((err) => {
                    log.error({
                      event: 'persistence_teardown_failed',
                      err,
                    }, 'persistence teardown failed on destroy');
                  });
                });
              }

              // Chunk 3: unsubscribe from Redis on doc destroy
              if (this.redisBroker) {
                const broker = this.redisBroker;
                this.docRegistry.onDestroy(data.docId, () => {
                  broker.unsubscribeDoc(data.docId).catch((err) => {
                    log.error({
                      event: 'redis_unsubscribe_failed',
                      err,
                    }, 'redis unsubscribe failed on destroy');
                  });
                });
              }
            }

            // Initiate sync handshake — send server state to client
            await this.syncHandler.initSync(session, data.docId);

            // Send current awareness state to the new client
            const awarenessState = this.presenceManager.getFullState(data.docId);
            if (awarenessState) {
              const awarenessMsg = encodeAwarenessMessage(awarenessState);
              this.connectionManager.sendTo(data.socketId, awarenessMsg);
            }

            // Setup finished — replay any frames the client sent meanwhile.
            const queued = this.pendingMessages.get(data.socketId) ?? [];
            this.pendingMessages.delete(data.socketId);
            for (const frame of queued) {
              this.handleMessage(data, frame);
            }
          } catch (err) {
            hydrationStatus = 'error';
            hydrationEnd({ status: hydrationStatus });
            throw err;
          }
        } catch (err) {
          log.error({ event: 'ws_open_failed', err }, 'failed during open');
          this.pendingMessages.delete(data.socketId);
          try {
            ws.end(CloseCode.AUTH_FAILED, 'initialization failed');
          } catch {
            // Socket already closed by the client — nothing to do.
          }
        }
      },

      /* --- Message --- */
      message: (ws, message, isBinary) => {
        const data = ws.getUserData();

        if (!isBinary) {
          this.logger.warn({
            event: 'text_frame_received',
            socketId: data.socketId,
            docId: data.docId,
            userId: data.userId,
          }, 'received text frame — expected binary');
          return;
        }

        // uWS reuses the ArrayBuffer after this callback returns — copy it.
        const messageData = new Uint8Array(message.slice(0));

        const pending = this.pendingMessages.get(data.socketId);
        if (pending) {
          pending.push(messageData);
          return;
        }

        this.handleMessage(data, messageData);
      },

      /* --- Close --- */
      close: (ws, code, message) => {
        const data = ws.getUserData();
        this.logger.info({
          event: 'ws_disconnected',
          socketId: data.socketId,
          docId: data.docId,
          userId: data.userId,
          code,
        }, 'ws disconnected');

        // Update metrics
        wsConnections.dec();

        this.pendingMessages.delete(data.socketId);

        // Clean up awareness state for this client
        this.presenceManager.removeClient(data.docId, data.awarenessClientId);

        // Unregister the session
        this.connectionManager.unregister(data.socketId);

        // Release the doc reference
        this.docRegistry.release(data.docId);

        // Update resident docs gauge
        residentDocs.set(this.docRegistry.size);
      },
    });

    return app;
  }


  /**
   * Process one decoded-ready inbound frame. Never throws: a malformed or
   * hostile payload must not crash the process (it would disconnect everyone).
   */
  private handleMessage(data: SocketData, messageData: Uint8Array): void {
    try {
      this.processMessage(data, messageData);
    } catch (err) {
      this.logger.warn({
        event: 'message_processing_failed',
        socketId: data.socketId,
        docId: data.docId,
        userId: data.userId,
        err,
      }, 'failed to process inbound message — dropped');
    }
  }

  private processMessage(data: SocketData, messageData: Uint8Array): void {
    let decoded;
    try {
      decoded = decodeMessage(messageData);
    } catch (err) {
      if (err instanceof MalformedFrameError) {
        this.logger.warn({
          event: 'malformed_frame',
          socketId: data.socketId,
          docId: data.docId,
          userId: data.userId,
          err: err.message,
        }, 'malformed frame');
      } else {
        this.logger.error({
          event: 'decode_error',
          socketId: data.socketId,
          docId: data.docId,
          userId: data.userId,
          err,
        }, 'unexpected decode error');
      }
      return;
    }

    switch (decoded.type) {
      case MessageType.SYNC: {
        wsMessages.inc({ type: 'sync' });

        // Per-message role enforcement: only editors can send sync updates
        if (data.role !== 'editor') {
          roleViolations.inc();
          const dropped = this.connectionManager.recordRoleViolation(data.socketId);
          if (dropped) {
            this.logger.warn({
              event: 'role_violation_drop',
              socketId: data.socketId,
              docId: data.docId,
              userId: data.userId,
              role: data.role,
            }, 'dropped after role violations');
          }
          return;
        }

        // Chunk 2: reject updates if the doc is in degraded mode
        if (this.persistenceBridge?.isDegraded(data.docId)) {
          this.logger.warn({
            event: 'update_rejected_degraded',
            socketId: data.socketId,
            docId: data.docId,
            userId: data.userId,
          }, 'rejecting update — doc is degraded');
          return;
        }

        const session = this.connectionManager.getSession(data.socketId);
        if (session) {
          this.syncHandler.handleSyncMessage(session, data.docId, decoded.payload);
        }
        break;
      }

      case MessageType.AWARENESS: {
        wsMessages.inc({ type: 'awareness' });
        // Awareness updates are accepted from all roles
        this.presenceManager.applyUpdate(data.docId, decoded.payload);
        break;
      }

      case MessageType.AUTH: {
        wsMessages.inc({ type: 'auth' });
        // Mid-session token refresh — Chunk 4 concern
        this.logger.debug({
          event: 'auth_message',
          socketId: data.socketId,
          docId: data.docId,
          userId: data.userId,
        }, 'AUTH message received (not yet implemented)');
        break;
      }

      case MessageType.PING_PONG: {
        wsMessages.inc({ type: 'ping_pong' });
        if (decoded.kind === PingPongKind.PONG) {
          this.heartbeatManager.recordPong(data.socketId);
        } else if (decoded.kind === PingPongKind.PING) {
          // Client sent a ping — reply with pong
          const pong = encodePongMessage(decoded.timestamp);
          this.connectionManager.sendTo(data.socketId, pong);
        }
        break;
      }
    }
  }

  /** Snapshot total buffered bytes across all sessions for the gauge. */
  private updateBufferedBytesGauge(): void {
    let totalBuffered = 0;
    for (const session of this.connectionManager.allSessions()) {
      totalBuffered += session.ws.getBufferedAmount();
    }
    wsBufferedBytes.set(totalBuffered);
  }

  /**
   * Start listening on the configured port.
   */
  async listen(config: ServerConfig): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const host = config.host || '0.0.0.0';

      this.app.listen(host, config.port, async (socket) => {
        if (socket) {
          this.listenSocket = socket;
          this.logger.info({
            event: 'server_listening',
            host,
            port: config.port,
          }, 'sync server listening');

          // Start background tasks
          this.heartbeatManager.start();
          this.presenceManager.startPruner();
          this.rateLimiter.start();

          // Chunk 2: start the persistence layer
          if (this.persistenceBridge) {
            this.persistenceBridge.start();
          }

          // Chunk 3: connect Redis broker
          if (this.redisBroker) {
            try {
              await this.redisBroker.start();
            } catch (err) {
              this.logger.error({
                event: 'redis_broker_start_failed',
                err,
              }, 'redis broker failed to start — running single-instance');
              this.redisBroker = null;
            }
          }

          resolve();
        } else {
          reject(new Error(`Failed to listen on ${host}:${config.port}`));
        }
      });
    });
  }

  /**
   * Graceful shutdown (enhanced for Chunk 5):
   *
   * 1. Set draining flag — stop accepting new WS upgrades
   * 2. Stop heartbeat and presence pruning (no more background work)
   * 3. Stop rate limiter cleanup
   * 4. Shut down Redis broker (unsubscribe, disconnect)
   * 5. Flush all resident docs via persistence bridge (20s deadline)
   * 6. Close all sockets with 4001 GOING_AWAY
   * 7. Destroy all docs and presence state
   * 8. Close the listen socket
   *
   * The critical ordering: flush BEFORE dropping sockets, so no data is lost.
   * The 20s deadline (DRAIN_DEADLINE_MS) bounds the total drain time.
   */
  async shutdown(): Promise<void> {
    const shutdownEnd = shutdownDuration.startTimer();
    this.logger.info({ event: 'shutdown_started' }, 'initiating graceful shutdown');
    this.isShuttingDown = true;

    // Stop background tasks — no more heartbeats or pruning during drain
    this.heartbeatManager.stop();
    this.presenceManager.stopPruner();
    this.rateLimiter.stop();

    // Chunk 3: shut down Redis broker
    if (this.redisBroker) {
      await this.redisBroker.shutdown();
    }

    // Chunk 5: flush all docs BEFORE closing sockets.
    // The persistence bridge's shutdown() races against DRAIN_DEADLINE_MS.
    if (this.persistenceBridge) {
      this.logger.info({ event: 'drain_flush_start' }, 'flushing all resident docs');
      await this.persistenceBridge.shutdown();
      this.logger.info({ event: 'drain_flush_complete' }, 'persistence drain complete');
    }

    // Now close all connections — clients get 4001 GOING_AWAY and reconnect elsewhere
    this.connectionManager.dropAll(CloseCode.GOING_AWAY, CLOSE_REASONS[CloseCode.GOING_AWAY]);

    // Destroy all docs and presence state
    this.docRegistry.destroyAll();
    this.presenceManager.destroyAll();

    // Close the listen socket
    if (this.listenSocket) {
      uWS.us_listen_socket_close(this.listenSocket);
      this.listenSocket = null;
    }

    shutdownEnd();
    this.logger.info({ event: 'shutdown_complete' }, 'shutdown complete');
  }
}
