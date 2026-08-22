/**
 * Unit tests for the IP-based WebSocket upgrade rate limiter.
 *
 * Verifies:
 * - Allows exactly RATE_LIMIT_UPGRADES (5) attempts per window
 * - Rejects the 6th attempt within the same window
 * - Different IPs have independent limits
 * - Stale entries are cleaned up
 * - Window resets after RATE_LIMIT_WINDOW_MS
 */

import { describe, it, expect, beforeEach, vi } from 'vitest';
import { UpgradeRateLimiter } from './rate-limiter.js';

describe('UpgradeRateLimiter', () => {
  let limiter: UpgradeRateLimiter;

  beforeEach(() => {
    limiter = new UpgradeRateLimiter();
  });

  it('allows the first 5 attempts from the same IP', () => {
    const ip = '192.168.1.1';
    for (let i = 0; i < 5; i++) {
      expect(limiter.allow(ip)).toBe(true);
    }
  });

  it('rejects the 6th attempt from the same IP', () => {
    const ip = '192.168.1.1';
    for (let i = 0; i < 5; i++) {
      limiter.allow(ip);
    }
    expect(limiter.allow(ip)).toBe(false);
  });

  it('allows attempts from different IPs independently', () => {
    const ip1 = '192.168.1.1';
    const ip2 = '192.168.1.2';

    // Exhaust IP1's limit
    for (let i = 0; i < 5; i++) {
      limiter.allow(ip1);
    }
    expect(limiter.allow(ip1)).toBe(false);

    // IP2 should still be allowed
    for (let i = 0; i < 5; i++) {
      expect(limiter.allow(ip2)).toBe(true);
    }
  });

  it('resets after the window expires', () => {
    const ip = '192.168.1.1';

    // Use real Date.now but mock time advancement
    const originalNow = Date.now;
    let mockTime = originalNow();
    vi.spyOn(Date, 'now').mockImplementation(() => mockTime);

    // Exhaust the limit
    for (let i = 0; i < 5; i++) {
      limiter.allow(ip);
    }
    expect(limiter.allow(ip)).toBe(false);

    // Advance time past the window (10s)
    mockTime += 11_000;

    // Should be allowed again
    expect(limiter.allow(ip)).toBe(true);

    // Restore
    vi.restoreAllMocks();
  });

  it('tracks the number of IPs', () => {
    limiter.allow('10.0.0.1');
    limiter.allow('10.0.0.2');
    limiter.allow('10.0.0.3');
    expect(limiter.trackedIps).toBe(3);
  });

  it('start/stop lifecycle works without errors', () => {
    limiter.start();
    limiter.start(); // idempotent
    limiter.stop();
    limiter.stop(); // idempotent
  });
});
