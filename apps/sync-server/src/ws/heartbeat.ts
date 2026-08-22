/**
 * Heartbeat Manager — application-level keepalive for WebSocket connections.
 *
 * Why not rely on TCP keepalive or WS protocol-level ping?
 * Intermediary proxies (Envoy, NGINX, CDNs) often eat protocol-level pings
 * and have their own timeouts. Application-level heartbeat gives us explicit
 * control over dead peer detection.
 *
 * Server sends PING every 25s. Client must reply with PONG within 10s.
 * If no PONG arrives, the socket is terminated (not gracefully closed —
 * assume dead peer). The client independently detects silence >45s and
 * initiates reconnect on its side.
 */

import pino from 'pino';
import {
  HEARTBEAT_INTERVAL_MS,
  HEARTBEAT_TIMEOUT_MS,
  encodePingMessage,
  CloseCode,
} from '@collab/protocol';
import type { ConnectionManager } from './connection-manager.js';

const logger = pino({ name: 'heartbeat' });

export class HeartbeatManager {
  private interval: ReturnType<typeof setInterval> | null = null;
  private connectionManager: ConnectionManager;

  constructor(connectionManager: ConnectionManager) {
    this.connectionManager = connectionManager;
  }

  /**
   * Start the heartbeat ticker. Call once at server startup.
   * Every HEARTBEAT_INTERVAL_MS, sends PING to all connected clients
   * and checks for stale connections that haven't sent PONG.
   */
  start(): void {
    if (this.interval) return;

    this.interval = setInterval(() => {
      this.tick();
    }, HEARTBEAT_INTERVAL_MS);

    // Don't prevent process exit
    if (this.interval.unref) {
      this.interval.unref();
    }

    logger.info({ event: 'heartbeat_started', intervalMs: HEARTBEAT_INTERVAL_MS }, 'heartbeat started');
  }

  /**
   * Stop the heartbeat ticker. Call during shutdown.
   */
  stop(): void {
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = null;
    }
    logger.info({ event: 'heartbeat_stopped' }, 'heartbeat stopped');
  }

  /**
   * Record a PONG from a client.
   */
  recordPong(socketId: string): void {
    const session = this.connectionManager.getSession(socketId);
    if (session) {
      session.lastPongAt = Date.now();
    }
  }

  /**
   * Single heartbeat tick:
   * 1. Check for dead peers (no PONG within timeout)
   * 2. Send PING to all live connections
   * 3. Check backpressure
   */
  private tick(): void {
    const now = Date.now();
    // A peer is dead if it hasn't ponged within one full heartbeat cycle
    // plus the pong timeout window. This accounts for the fact that we
    // only check at tick boundaries.
    const deadlineMs = HEARTBEAT_INTERVAL_MS + HEARTBEAT_TIMEOUT_MS;
    const deadPeers: string[] = [];

    for (const session of this.connectionManager.allSessions()) {
      if (session.lastPongAt > 0 && (now - session.lastPongAt) > deadlineMs) {
        deadPeers.push(session.socketId);
      }
    }

    // Terminate dead peers — not gracefully closed, assume dead
    for (const socketId of deadPeers) {
      logger.warn({ event: 'dead_peer', socketId }, 'dead peer — no pong received, terminating');
      this.connectionManager.drop(socketId, CloseCode.SLOW_CONSUMER, 'heartbeat timeout');
    }

    // Send PING to all remaining connections
    const pingMessage = encodePingMessage(now);
    for (const session of this.connectionManager.allSessions()) {
      this.connectionManager.sendTo(session.socketId, pingMessage);
    }

    // Also check backpressure while we're ticking
    this.connectionManager.checkBackpressure();
  }
}
