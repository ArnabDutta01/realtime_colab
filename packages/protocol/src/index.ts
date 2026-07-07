/**
 * @collab/protocol — Shared message codecs, close codes, and type definitions
 * for the real-time collaboration WebSocket subprotocol.
 */

// Close codes
export { CloseCode, CLOSE_REASONS, isTerminalClose } from './close-codes.js';

// Message types
export { MessageType, MESSAGE_TYPE_COUNT, isValidMessageType, PingPongKind } from './message-types.js';

// Binary codec
export {
  // Encoder functions
  encodeSyncMessage,
  encodeAwarenessMessage,
  encodeAuthMessage,
  encodePingMessage,
  encodePongMessage,
  // Decoder
  decodeMessage,
  peekMessageType,
  // Error
  MalformedFrameError,
} from './codec.js';

// Re-export message types for consumers
export type {
  ProtocolMessage,
  SyncMessage,
  AwarenessMessage,
  AuthMessage,
  PingMessage,
  PongMessage,
  PingPongMessage,
} from './codec.js';

// Type guards
export {
  isSyncMessage,
  isAwarenessMessage,
  isAuthMessage,
  isPingPongMessage,
  isPingMessage,
  isPongMessage,
  isPubSubEnvelope,
} from './guards.js';
export type { PubSubEnvelope } from './guards.js';

// Ticket JWT
export type { TicketClaims, ValidatedTicket, TicketConfig, DocumentRole } from './ticket.js';
export { DEFAULT_TICKET_TTL_SECONDS } from './ticket.js';

// Constants
export * from './constants.js';
