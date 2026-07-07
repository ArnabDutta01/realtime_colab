/**
 * Message type discriminators for the binary WebSocket subprotocol.
 *
 * Each message starts with a single varint indicating its type.
 * The payload following the type byte depends on the message kind:
 *
 *   SYNC       — y-protocols sync step1/step2/update payloads
 *   AWARENESS  — y-protocols awareness update payloads
 *   AUTH       — mid-session token refresh (JWT bytes)
 *   PING_PONG  — application-level heartbeat
 */
export enum MessageType {
  SYNC = 0x00,
  AWARENESS = 0x01,
  AUTH = 0x02,
  PING_PONG = 0x03,
}

/** The number of defined message types — useful for validation bounds checks. */
export const MESSAGE_TYPE_COUNT = 4;

/** Returns true if the value is a valid MessageType. */
export function isValidMessageType(value: number): value is MessageType {
  return value >= 0 && value < MESSAGE_TYPE_COUNT;
}

/**
 * Sub-types within PING_PONG messages to distinguish direction.
 */
export enum PingPongKind {
  PING = 0x00,
  PONG = 0x01,
}
