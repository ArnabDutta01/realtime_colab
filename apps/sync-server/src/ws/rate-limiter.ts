/**
 * IP-based rate limiter for WebSocket upgrade attempts.
 *
 * Enforces the plan's §3.1 spec: 5 upgrade attempts / 10s / IP.
 *
 * Uses a sliding-window counter approach:
 * - Each IP has an array of recent upgrade timestamps.
 * - On each attempt, prune timestamps older than the window, then check count.
 * - Periodic cleanup removes stale IPs to prevent unbounded memory growth.
 *
 * This runs in-process (no Redis dependency for the hot upgrade path).
 * In a multi-instance deployment behind Envoy, each instance enforces its own
 * local rate limit — Envoy can add a global rate limit service if needed.
 */

import pino from 'pino';
import {
  RATE_LIMIT_UPGRADES,
  RATE_LIMIT_WINDOW_MS,
} from '@collab/protocol';

const logger = pino({ name: 'rate-limiter' });

export class UpgradeRateLimiter {
  /** IP → array of upgrade timestamps within the current window */
  private windows = new Map<string, number[]>();

  /** Cleanup interval handle */
  private cleanupTimer: ReturnType<typeof setInterval> | null = null;

  /**
   * Start periodic cleanup of stale IP entries.
   * Call once at server startup.
   */
  start(): void {
    if (this.cleanupTimer) return;

    // Clean up every 30 seconds — entries older than the window are pruned,
    // and IPs with no remaining entries are deleted.
    this.cleanupTimer = setInterval(() => {
      this.cleanup();
    }, 30_000);

    if (this.cleanupTimer.unref) {
      this.cleanupTimer.unref();
    }
  }

  /**
   * Stop the cleanup timer.
   */
  stop(): void {
    if (this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
      this.cleanupTimer = null;
    }
  }

  /**
   * Check if an IP is allowed to attempt a WebSocket upgrade.
   * Returns true if allowed, false if rate-limited.
   *
   * This both checks and records the attempt atomically — if the attempt
   * is allowed, the timestamp is recorded. If rejected, it is not.
   */
  allow(ip: string): boolean {
    const now = Date.now();
    const windowStart = now - RATE_LIMIT_WINDOW_MS;

    let timestamps = this.windows.get(ip);
    if (!timestamps) {
      timestamps = [];
      this.windows.set(ip, timestamps);
    }

    // Prune timestamps outside the window
    const firstValid = timestamps.findIndex((t) => t > windowStart);
    if (firstValid > 0) {
      timestamps.splice(0, firstValid);
    } else if (firstValid === -1) {
      // All entries are stale
      timestamps.length = 0;
    }

    if (timestamps.length >= RATE_LIMIT_UPGRADES) {
      logger.warn({
        ip,
        attempts: timestamps.length,
        windowMs: RATE_LIMIT_WINDOW_MS,
        event: 'rate_limit_exceeded',
      }, 'upgrade rate limit exceeded');
      return false;
    }

    timestamps.push(now);
    return true;
  }

  /**
   * Remove stale entries to prevent unbounded memory growth.
   */
  private cleanup(): void {
    const now = Date.now();
    const windowStart = now - RATE_LIMIT_WINDOW_MS;
    let removed = 0;

    for (const [ip, timestamps] of this.windows) {
      // Remove timestamps outside the window
      const firstValid = timestamps.findIndex((t) => t > windowStart);
      if (firstValid === -1) {
        // All entries are stale — remove the IP entirely
        this.windows.delete(ip);
        removed++;
      } else if (firstValid > 0) {
        timestamps.splice(0, firstValid);
      }
    }

    if (removed > 0) {
      logger.debug({ removedIps: removed, remainingIps: this.windows.size }, 'rate limiter cleanup');
    }
  }

  /** Number of tracked IPs (for metrics/debugging). */
  get trackedIps(): number {
    return this.windows.size;
  }
}
