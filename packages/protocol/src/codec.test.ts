import { describe, it, expect } from 'vitest';
import {
  encodeSyncMessage,
  encodeAwarenessMessage,
  encodeAuthMessage,
  encodePingMessage,
  encodePongMessage,
  decodeMessage,
  peekMessageType,
  MalformedFrameError,
  MessageType,
  PingPongKind,
} from './index.js';

// ---------------------------------------------------------------------------
// Round-trip tests: encode → decode → verify identical data
// ---------------------------------------------------------------------------

describe('SYNC message codec', () => {
  it('round-trips an empty payload', () => {
    const payload = new Uint8Array(0);
    const encoded = encodeSyncMessage(payload);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.SYNC);
    if (decoded.type === MessageType.SYNC) {
      expect(decoded.payload).toEqual(payload);
    }
  });

  it('round-trips a typical y-protocols sync payload', () => {
    // Simulate a realistic sync step1 payload (state vector)
    const payload = new Uint8Array([0, 1, 42, 10, 255, 128, 64, 32, 16, 8, 4, 2, 1]);
    const encoded = encodeSyncMessage(payload);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.SYNC);
    if (decoded.type === MessageType.SYNC) {
      expect(decoded.payload).toEqual(payload);
    }
  });

  it('round-trips a large payload (simulating a big update)', () => {
    const payload = new Uint8Array(64 * 1024); // 64KB
    for (let i = 0; i < payload.length; i++) {
      payload[i] = i % 256;
    }
    const encoded = encodeSyncMessage(payload);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.SYNC);
    if (decoded.type === MessageType.SYNC) {
      expect(decoded.payload).toEqual(payload);
    }
  });

  it('peek returns SYNC for a sync message', () => {
    const encoded = encodeSyncMessage(new Uint8Array([1, 2, 3]));
    expect(peekMessageType(encoded)).toBe(MessageType.SYNC);
  });
});

describe('AWARENESS message codec', () => {
  it('round-trips an awareness payload', () => {
    const payload = new Uint8Array([10, 20, 30, 40, 50]);
    const encoded = encodeAwarenessMessage(payload);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.AWARENESS);
    if (decoded.type === MessageType.AWARENESS) {
      expect(decoded.payload).toEqual(payload);
    }
  });

  it('peek returns AWARENESS', () => {
    const encoded = encodeAwarenessMessage(new Uint8Array([1]));
    expect(peekMessageType(encoded)).toBe(MessageType.AWARENESS);
  });
});

describe('AUTH message codec', () => {
  it('round-trips a JWT token string', () => {
    const token = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U';
    const encoded = encodeAuthMessage(token);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.AUTH);
    if (decoded.type === MessageType.AUTH) {
      expect(decoded.token).toBe(token);
    }
  });

  it('round-trips an empty token', () => {
    const encoded = encodeAuthMessage('');
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.AUTH);
    if (decoded.type === MessageType.AUTH) {
      expect(decoded.token).toBe('');
    }
  });

  it('round-trips a token with Unicode characters', () => {
    const token = 'token_with_émojis_🚀_and_ünïcödé';
    const encoded = encodeAuthMessage(token);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.AUTH);
    if (decoded.type === MessageType.AUTH) {
      expect(decoded.token).toBe(token);
    }
  });

  it('peek returns AUTH', () => {
    const encoded = encodeAuthMessage('test');
    expect(peekMessageType(encoded)).toBe(MessageType.AUTH);
  });
});

describe('PING_PONG message codec', () => {
  it('round-trips a PING with timestamp', () => {
    const timestamp = Date.now();
    const encoded = encodePingMessage(timestamp);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.PING_PONG);
    if (decoded.type === MessageType.PING_PONG) {
      expect(decoded.kind).toBe(PingPongKind.PING);
      expect(decoded.timestamp).toBe(timestamp);
    }
  });

  it('round-trips a PONG with timestamp', () => {
    const timestamp = 1720000000000;
    const encoded = encodePongMessage(timestamp);
    const decoded = decodeMessage(encoded);

    expect(decoded.type).toBe(MessageType.PING_PONG);
    if (decoded.type === MessageType.PING_PONG) {
      expect(decoded.kind).toBe(PingPongKind.PONG);
      expect(decoded.timestamp).toBe(timestamp);
    }
  });

  it('preserves floating point timestamp precision', () => {
    const timestamp = 1720000000123.456;
    const encoded = encodePingMessage(timestamp);
    const decoded = decodeMessage(encoded);

    if (decoded.type === MessageType.PING_PONG) {
      expect(decoded.timestamp).toBe(timestamp);
    }
  });

  it('peek returns PING_PONG for both ping and pong', () => {
    expect(peekMessageType(encodePingMessage(0))).toBe(MessageType.PING_PONG);
    expect(peekMessageType(encodePongMessage(0))).toBe(MessageType.PING_PONG);
  });
});

// ---------------------------------------------------------------------------
// Malformed frame rejection — must never throw uncaught
// ---------------------------------------------------------------------------

describe('malformed frame rejection', () => {
  it('rejects an empty frame', () => {
    expect(() => decodeMessage(new Uint8Array(0))).toThrow(MalformedFrameError);
    expect(() => decodeMessage(new Uint8Array(0))).toThrow('empty frame');
  });

  it('rejects an unknown message type', () => {
    // Type 0x04 is not defined
    const frame = new Uint8Array([0x04]);
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('unknown message type: 0x04');
  });

  it('rejects a very high unknown message type', () => {
    const frame = new Uint8Array([0xff, 0x01]); // varint = 255
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('unknown message type');
  });

  it('rejects a SYNC frame with truncated payload', () => {
    // Type SYNC (0x00) but no payload bytes follow
    const frame = new Uint8Array([0x00]);
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('SYNC: cannot read payload');
  });

  it('rejects an AWARENESS frame with truncated payload', () => {
    const frame = new Uint8Array([0x01]);
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('AWARENESS: cannot read payload');
  });

  it('rejects an AUTH frame with truncated token', () => {
    const frame = new Uint8Array([0x02]);
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('AUTH: cannot read token string');
  });

  it('rejects a PING_PONG frame with missing kind', () => {
    const frame = new Uint8Array([0x03]);
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('PING_PONG: cannot read kind');
  });

  it('rejects a PING_PONG frame with unknown kind', () => {
    // Type PING_PONG (0x03), kind 0x05 (invalid)
    const frame = new Uint8Array([0x03, 0x05]);
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('PING_PONG: unknown kind');
  });

  it('rejects a PING_PONG frame with missing timestamp', () => {
    // Type PING_PONG (0x03), kind PING (0x00), but no timestamp
    const frame = new Uint8Array([0x03, 0x00]);
    expect(() => decodeMessage(frame)).toThrow(MalformedFrameError);
    expect(() => decodeMessage(frame)).toThrow('PING_PONG: cannot read timestamp');
  });

  it('peek rejects empty frames', () => {
    expect(() => peekMessageType(new Uint8Array(0))).toThrow(MalformedFrameError);
  });

  it('peek rejects unknown types', () => {
    expect(() => peekMessageType(new Uint8Array([0x10]))).toThrow(MalformedFrameError);
  });

  it('MalformedFrameError has correct code property', () => {
    try {
      decodeMessage(new Uint8Array(0));
    } catch (e) {
      expect(e).toBeInstanceOf(MalformedFrameError);
      expect((e as MalformedFrameError).code).toBe('MALFORMED_FRAME');
      expect((e as MalformedFrameError).name).toBe('MalformedFrameError');
    }
  });
});

// ---------------------------------------------------------------------------
// Cross-type verification
// ---------------------------------------------------------------------------

describe('message type isolation', () => {
  it('different message types produce different first bytes', () => {
    const sync = encodeSyncMessage(new Uint8Array([1]));
    const awareness = encodeAwarenessMessage(new Uint8Array([1]));
    const auth = encodeAuthMessage('t');
    const ping = encodePingMessage(0);

    const types = new Set([
      peekMessageType(sync),
      peekMessageType(awareness),
      peekMessageType(auth),
      peekMessageType(ping),
    ]);

    expect(types.size).toBe(4); // All four types are distinct
  });
});
