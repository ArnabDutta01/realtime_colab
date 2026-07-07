/**
 * WebSocket close codes for the collaboration protocol.
 *
 * Standard WS close codes (1000–1015) are reserved by RFC 6455.
 * Application-level codes use the 4000–4999 range.
 */
export enum CloseCode {
  /** Server is shutting down gracefully; clients should reconnect to another instance. */
  GOING_AWAY = 4001,

  /** Authentication failed — invalid or expired ticket JWT. */
  AUTH_FAILED = 4401,

  /** Permission denied — user lacks required role for this document. */
  PERMISSION_DENIED = 4403,

  /** Slow consumer — client's outbound buffer exceeded the backpressure threshold. */
  SLOW_CONSUMER = 4408,

  /** Document connection cap reached — too many concurrent connections. */
  CONNECTION_CAP = 4429,
}

/**
 * Maps close codes to human-readable reasons for logging and client display.
 */
export const CLOSE_REASONS: Record<CloseCode, string> = {
  [CloseCode.GOING_AWAY]: 'Server shutting down',
  [CloseCode.AUTH_FAILED]: 'Authentication failed',
  [CloseCode.PERMISSION_DENIED]: 'Permission denied',
  [CloseCode.SLOW_CONSUMER]: 'Slow consumer: outbound buffer overflow',
  [CloseCode.CONNECTION_CAP]: 'Document connection limit reached',
};

/**
 * Returns true if the close code indicates the client should NOT attempt
 * automatic reconnection (permission issues won't resolve on retry).
 */
export function isTerminalClose(code: CloseCode): boolean {
  return code === CloseCode.AUTH_FAILED || code === CloseCode.PERMISSION_DENIED;
}
