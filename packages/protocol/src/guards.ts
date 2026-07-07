/**
 * Type guards for runtime message validation.
 *
 * These are useful at protocol boundaries where incoming data
 * may not conform to expected shapes (e.g., deserialized JSON
 * from Redis pub/sub envelopes, or untrusted client messages).
 */

import type { ProtocolMessage, SyncMessage, AwarenessMessage, AuthMessage, PingPongMessage } from './codec.js';
import { MessageType } from './message-types.js';
import { PingPongKind } from './message-types.js';

export function isSyncMessage(msg: ProtocolMessage): msg is SyncMessage {
  return msg.type === MessageType.SYNC;
}

export function isAwarenessMessage(msg: ProtocolMessage): msg is AwarenessMessage {
  return msg.type === MessageType.AWARENESS;
}

export function isAuthMessage(msg: ProtocolMessage): msg is AuthMessage {
  return msg.type === MessageType.AUTH;
}

export function isPingPongMessage(msg: ProtocolMessage): msg is PingPongMessage {
  return msg.type === MessageType.PING_PONG;
}

export function isPingMessage(msg: ProtocolMessage): msg is PingPongMessage & { kind: PingPongKind.PING } {
  return msg.type === MessageType.PING_PONG && msg.kind === PingPongKind.PING;
}

export function isPongMessage(msg: ProtocolMessage): msg is PingPongMessage & { kind: PingPongKind.PONG } {
  return msg.type === MessageType.PING_PONG && msg.kind === PingPongKind.PONG;
}

/**
 * Cross-instance pub/sub envelope shape.
 * Used when relaying updates through Redis pub/sub.
 */
export interface PubSubEnvelope {
  originInstanceId: string;
  payload: string; // base64-encoded update
}

export function isPubSubEnvelope(value: unknown): value is PubSubEnvelope {
  if (typeof value !== 'object' || value === null) return false;
  const obj = value as Record<string, unknown>;
  return (
    typeof obj.originInstanceId === 'string' &&
    typeof obj.payload === 'string'
  );
}
