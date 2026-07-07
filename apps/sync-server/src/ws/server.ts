/**
 * WebSocket Server — the uWebSockets.js entry point.
 *
 * Wires together all subsystems:
 * - Document Registry (Y.Doc lifecycle)
 * - Connection Manager (session tracking, broadcast)
 * - Sync Handler (y-protocols message processing)
 * - Presence Manager (awareness/cursor state)
 * - Heartbeat Manager (keepalive, dead peer detection)
 *
 * This is the "hot path" — only WebSocket concerns live here.
 * HTTP/REST endpoints live in the separate API server (Fastify).
 */

import uWS from 'uWebSockets.js';
import { randomUUID } from 'node:crypto';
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
} from '@collab/protocol';
import { DocumentRegistry } from '../doc/registry.js';
import { ConnectionManager, type ClientSession, type WebSocketHandle } from './connection-manager.js';
import { SyncHandler } from './sync-handler.js';
import { PresenceManager } from '../presence/manager.js';
import { HeartbeatManager } from './heartbeat.js';

const logger = pino({ name: 'ws-server' });

export interface ServerConfig {
  port: number;
  host?: string;
}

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
  private isShuttingDown = false;

  constructor() {
    this.docRegistry = new DocumentRegistry();
    this.connectionManager = new ConnectionManager();
    this.syncHandler = new SyncHandler(this.docRegistry, this.connectionManager);
    this.presenceManager = new PresenceManager(this.connectionManager);
    this.heartbeatManager = new HeartbeatManager(this.connectionManager);

    // Wire up the drop callback so we clean up awareness on forced drops
    this.connectionManager.onDrop((session, code, reason) => {
      this.presenceManager.removeClient(session.docId, session.awarenessClientId);
      this.docRegistry.release(session.docId);
    });

    this.app = this.createApp();
  }

  /** Expose for testing */
  getDocRegistry(): DocumentRegistry { return this.docRegistry; }
  getConnectionManager(): ConnectionManager { return this.connectionManager; }

  private createApp(): uWS.TemplatedApp {
    return uWS.App().ws<SocketData>('/d/:docId', {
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

        const docId = req.getParameter(0);
        // In Chunk 1, we skip JWT ticket validation — all connections are allowed.
        // In Chunk 4, this will validate the `t` query parameter JWT.
        const userId = req.getQuery('userId') || `anon-${randomUUID().slice(0, 8)}`;
        const role = (req.getQuery('role') as 'viewer' | 'commenter' | 'editor') || 'editor';
        const displayName = req.getQuery('name') || `User ${userId.slice(0, 6)}`;
        const avatarColor = req.getQuery('color') || '#5b8def';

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
        logger.info({
          socketId: data.socketId,
          docId: data.docId,
          userId: data.userId,
          role: data.role,
        }, 'ws connected');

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
          // Acquire (or create) the Y.Doc for this document
          const doc = await this.docRegistry.acquire(data.docId);

          // Set up awareness for this doc
          const awareness = this.presenceManager.getOrCreate(data.docId, doc);

          // Set up the doc update listener (only on first subscriber)
          const entry = this.docRegistry.getEntry(data.docId);
          if (entry && entry.subscriberCount === 1) {
            this.syncHandler.setupDocUpdateListener(data.docId, doc);
          }

          // Register doc destroy callback to clean up awareness
          this.docRegistry.onDestroy(data.docId, () => {
            this.presenceManager.destroy(data.docId);
          });

          // Initiate sync handshake — send server state to client
          await this.syncHandler.initSync(session, data.docId);

          // Send current awareness state to the new client
          const awarenessState = this.presenceManager.getFullState(data.docId);
          if (awarenessState) {
            const awarenessMsg = encodeAwarenessMessage(awarenessState);
            this.connectionManager.sendTo(data.socketId, awarenessMsg);
          }
        } catch (err) {
          logger.error({ socketId: data.socketId, docId: data.docId, err }, 'failed during open');
          ws.end(CloseCode.AUTH_FAILED, 'initialization failed');
        }
      },

      /* --- Message --- */
      message: (ws, message, isBinary) => {
        const data = ws.getUserData();

        if (!isBinary) {
          logger.warn({ socketId: data.socketId }, 'received text frame — expected binary');
          return;
        }

        const messageData = new Uint8Array(message);

        let decoded;
        try {
          decoded = decodeMessage(messageData);
        } catch (err) {
          if (err instanceof MalformedFrameError) {
            logger.warn({ socketId: data.socketId, err: err.message }, 'malformed frame');
          } else {
            logger.error({ socketId: data.socketId, err }, 'unexpected decode error');
          }
          return;
        }

        switch (decoded.type) {
          case MessageType.SYNC: {
            // Authorization check: only editors can send sync updates
            if (data.role !== 'editor') {
              const dropped = this.connectionManager.recordRoleViolation(data.socketId);
              if (dropped) {
                logger.warn({ socketId: data.socketId, role: data.role }, 'dropped after role violations');
              }
              return;
            }

            const session = this.connectionManager.getSession(data.socketId);
            if (session) {
              this.syncHandler.handleSyncMessage(session, data.docId, decoded.payload);
            }
            break;
          }

          case MessageType.AWARENESS: {
            // Awareness updates are accepted from all roles
            this.presenceManager.applyUpdate(data.docId, decoded.payload);
            break;
          }

          case MessageType.AUTH: {
            // Mid-session token refresh — Chunk 4 concern
            logger.debug({ socketId: data.socketId }, 'AUTH message received (not yet implemented)');
            break;
          }

          case MessageType.PING_PONG: {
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
      },

      /* --- Close --- */
      close: (ws, code, message) => {
        const data = ws.getUserData();
        logger.info({
          socketId: data.socketId,
          docId: data.docId,
          code,
        }, 'ws disconnected');

        // Clean up awareness state for this client
        this.presenceManager.removeClient(data.docId, data.awarenessClientId);

        // Unregister the session
        this.connectionManager.unregister(data.socketId);

        // Release the doc reference
        this.docRegistry.release(data.docId);
      },
    });
  }

  /**
   * Start listening on the configured port.
   */
  async listen(config: ServerConfig): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const host = config.host || '0.0.0.0';

      this.app.listen(host, config.port, (socket) => {
        if (socket) {
          this.listenSocket = socket;
          logger.info({ host, port: config.port }, 'sync server listening');

          // Start background tasks
          this.heartbeatManager.start();
          this.presenceManager.startPruner();

          resolve();
        } else {
          reject(new Error(`Failed to listen on ${host}:${config.port}`));
        }
      });
    });
  }

  /**
   * Graceful shutdown:
   * 1. Stop accepting new connections
   * 2. Flush all resident docs (Chunk 2 concern — no-op for now)
   * 3. Close all sockets with GOING_AWAY
   * 4. Stop background tasks
   */
  async shutdown(): Promise<void> {
    logger.info('initiating graceful shutdown');
    this.isShuttingDown = true;

    // Stop background tasks
    this.heartbeatManager.stop();
    this.presenceManager.stopPruner();

    // Close all connections
    this.connectionManager.dropAll(CloseCode.GOING_AWAY, CLOSE_REASONS[CloseCode.GOING_AWAY]);

    // Destroy all docs
    this.docRegistry.destroyAll();
    this.presenceManager.destroyAll();

    // Close the listen socket
    if (this.listenSocket) {
      uWS.us_listen_socket_close(this.listenSocket);
      this.listenSocket = null;
    }

    logger.info('shutdown complete');
  }
}
