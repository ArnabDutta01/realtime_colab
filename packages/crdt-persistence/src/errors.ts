/**
 * Typed error classes for the persistence layer.
 *
 * Each error type maps to a distinct recovery strategy or degraded mode
 * in the document service — no generic catch-all handlers.
 */

export class DocNotFoundError extends Error {
  public readonly code = 'DOC_NOT_FOUND' as const;

  constructor(public readonly docId: string) {
    super(`Document not found: ${docId}`);
    this.name = 'DocNotFoundError';
  }
}

export class AclDeniedError extends Error {
  public readonly code = 'ACL_DENIED' as const;

  constructor(
    public readonly docId: string,
    public readonly userId: string,
  ) {
    super(`Access denied: user ${userId} on document ${docId}`);
    this.name = 'AclDeniedError';
  }
}

export class SnapshotCorruptError extends Error {
  public readonly code = 'SNAPSHOT_CORRUPT' as const;

  constructor(
    public readonly docId: string,
    public readonly upToSeq: bigint,
    public readonly expected: string,
    public readonly actual: string,
  ) {
    super(
      `Snapshot corrupt for doc ${docId} at seq ${upToSeq}: ` +
      `expected SHA ${expected}, got ${actual}`,
    );
    this.name = 'SnapshotCorruptError';
  }
}

export class StorageUnavailableError extends Error {
  public readonly code = 'STORAGE_UNAVAILABLE' as const;
  public readonly retryable = true;

  constructor(message: string, public readonly cause?: unknown) {
    super(`Storage unavailable: ${message}`);
    this.name = 'StorageUnavailableError';
  }
}

export class BufferOverflowError extends Error {
  public readonly code = 'BUFFER_OVERFLOW' as const;

  constructor(
    public readonly docId: string,
    public readonly currentBytes: number,
    public readonly capBytes: number,
  ) {
    super(
      `Buffer overflow for doc ${docId}: ${currentBytes} bytes exceeds ${capBytes} byte cap`,
    );
    this.name = 'BufferOverflowError';
  }
}
