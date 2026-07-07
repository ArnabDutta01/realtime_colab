/**
 * Binary message codecs for the collaboration WebSocket subprotocol.
 *
 * Wire format: each message is a single binary frame where the first varint
 * is the MessageType discriminator, followed by type-specific payload.
 *
 * Uses lib0/encoding for varint and byte-array encoding, matching the
 * conventions used by y-protocols internally.
 */
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import { MessageType, isValidMessageType, PingPongKind } from './message-types.js';

// ---------------------------------------------------------------------------
// Error types — typed failures, never bare catch
// ---------------------------------------------------------------------------

export class MalformedFrameError extends Error {
  public readonly code = 'MALFORMED_FRAME';

  constructor(reason: string) {
    super(`Malformed frame: ${reason}`);
    this.name = 'MalformedFrameError';
  }
}

// ---------------------------------------------------------------------------
// Decoded message union type
// ---------------------------------------------------------------------------

export interface SyncMessage {
  type: MessageType.SYNC;
  /** Raw y-protocols sync payload (step1/step2/update). */
  payload: Uint8Array;
}

export interface AwarenessMessage {
  type: MessageType.AWARENESS;
  /** Raw y-protocols awareness update payload. */
  payload: Uint8Array;
}

export interface AuthMessage {
  type: MessageType.AUTH;
  /** JWT token bytes for mid-session refresh. */
  token: string;
}

export interface PingMessage {
  type: MessageType.PING_PONG;
  kind: PingPongKind.PING;
  /** Monotonic timestamp from sender for RTT measurement. */
  timestamp: number;
}

export interface PongMessage {
  type: MessageType.PING_PONG;
  kind: PingPongKind.PONG;
  /** Echoed timestamp from the corresponding ping. */
  timestamp: number;
}

export type PingPongMessage = PingMessage | PongMessage;

export type ProtocolMessage =
  | SyncMessage
  | AwarenessMessage
  | AuthMessage
  | PingPongMessage;

// ---------------------------------------------------------------------------
// Encoders
// ---------------------------------------------------------------------------

/**
 * Encode a SYNC message wrapping a y-protocols payload.
 * The payload is written as a raw byte sequence (not length-prefixed again)
 * since it already represents a complete y-protocols message.
 */
export function encodeSyncMessage(payload: Uint8Array): Uint8Array {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, MessageType.SYNC);
  encoding.writeVarUint8Array(encoder, payload);
  return encoding.toUint8Array(encoder);
}

/**
 * Encode an AWARENESS message wrapping a y-protocols awareness payload.
 */
export function encodeAwarenessMessage(payload: Uint8Array): Uint8Array {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, MessageType.AWARENESS);
  encoding.writeVarUint8Array(encoder, payload);
  return encoding.toUint8Array(encoder);
}

/**
 * Encode an AUTH message for mid-session token refresh.
 * Token is encoded as a variable-length string.
 */
export function encodeAuthMessage(token: string): Uint8Array {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, MessageType.AUTH);
  encoding.writeVarString(encoder, token);
  return encoding.toUint8Array(encoder);
}

/**
 * Encode a PING message with the current timestamp for RTT measurement.
 */
export function encodePingMessage(timestamp: number): Uint8Array {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, MessageType.PING_PONG);
  encoding.writeVarUint(encoder, PingPongKind.PING);
  encoding.writeFloat64(encoder, timestamp);
  return encoding.toUint8Array(encoder);
}

/**
 * Encode a PONG message echoing back the received timestamp.
 */
export function encodePongMessage(timestamp: number): Uint8Array {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, MessageType.PING_PONG);
  encoding.writeVarUint(encoder, PingPongKind.PONG);
  encoding.writeFloat64(encoder, timestamp);
  return encoding.toUint8Array(encoder);
}

// ---------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------

/**
 * Decode a binary WebSocket frame into a typed ProtocolMessage.
 *
 * @throws {MalformedFrameError} if the frame is empty, has an unknown type,
 *         or the payload is truncated/malformed.
 */
export function decodeMessage(data: Uint8Array): ProtocolMessage {
  if (data.length === 0) {
    throw new MalformedFrameError('empty frame');
  }

  let decoder: decoding.Decoder;
  try {
    decoder = decoding.createDecoder(data);
  } catch {
    throw new MalformedFrameError('cannot create decoder from data');
  }

  let typeValue: number;
  try {
    typeValue = decoding.readVarUint(decoder);
  } catch {
    throw new MalformedFrameError('cannot read message type varint');
  }

  if (!isValidMessageType(typeValue)) {
    throw new MalformedFrameError(`unknown message type: 0x${typeValue.toString(16).padStart(2, '0')}`);
  }

  const msgType = typeValue as MessageType;

  switch (msgType) {
    case MessageType.SYNC: {
      let payload: Uint8Array;
      try {
        payload = decoding.readVarUint8Array(decoder);
      } catch {
        throw new MalformedFrameError('SYNC: cannot read payload');
      }
      return { type: MessageType.SYNC, payload };
    }

    case MessageType.AWARENESS: {
      let payload: Uint8Array;
      try {
        payload = decoding.readVarUint8Array(decoder);
      } catch {
        throw new MalformedFrameError('AWARENESS: cannot read payload');
      }
      return { type: MessageType.AWARENESS, payload };
    }

    case MessageType.AUTH: {
      let token: string;
      try {
        token = decoding.readVarString(decoder);
      } catch {
        throw new MalformedFrameError('AUTH: cannot read token string');
      }
      return { type: MessageType.AUTH, token };
    }

    case MessageType.PING_PONG: {
      let kindValue: number;
      try {
        kindValue = decoding.readVarUint(decoder);
      } catch {
        throw new MalformedFrameError('PING_PONG: cannot read kind');
      }

      if (kindValue !== PingPongKind.PING && kindValue !== PingPongKind.PONG) {
        throw new MalformedFrameError(`PING_PONG: unknown kind: 0x${kindValue.toString(16).padStart(2, '0')}`);
      }

      let timestamp: number;
      try {
        timestamp = decoding.readFloat64(decoder);
      } catch {
        throw new MalformedFrameError('PING_PONG: cannot read timestamp');
      }

      return {
        type: MessageType.PING_PONG,
        kind: kindValue as PingPongKind,
        timestamp,
      };
    }

    default: {
      // Exhaustiveness check — TypeScript guarantees this is unreachable
      const _exhaustive: never = msgType;
      throw new MalformedFrameError(`unhandled message type: ${_exhaustive}`);
    }
  }
}

/**
 * Peek at the message type without fully decoding the frame.
 * Useful for routing decisions before committing to a full decode.
 *
 * @throws {MalformedFrameError} if the frame is too short to contain a type.
 */
export function peekMessageType(data: Uint8Array): MessageType {
  if (data.length === 0) {
    throw new MalformedFrameError('empty frame');
  }

  let typeValue: number;
  try {
    const decoder = decoding.createDecoder(data);
    typeValue = decoding.readVarUint(decoder);
  } catch {
    throw new MalformedFrameError('cannot read message type');
  }

  if (!isValidMessageType(typeValue)) {
    throw new MalformedFrameError(`unknown message type: 0x${typeValue.toString(16).padStart(2, '0')}`);
  }

  return typeValue;
}
