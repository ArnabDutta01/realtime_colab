/**
 * Offline convergence test — verifies that editing offline for 2 minutes
 * and reconnecting produces byte-identical state across replicas.
 *
 * Simulates the following scenario:
 * 1. Two clients connect to the same document
 * 2. Both insert some initial text
 * 3. Client B disconnects (simulating going offline)
 * 4. Both clients continue editing independently for ~2 minutes
 * 5. Client B reconnects
 * 6. After sync, both clients should have identical Y.Doc state
 *
 * This test runs against the actual sync server using ws (WebSocket client).
 */

import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import WebSocket from 'ws';

const MSG_SYNC = 0x00;
const SYNC_PORT = parseInt(process.env.SYNC_PORT ?? '9001', 10);
const SYNC_URL = `ws://localhost:${SYNC_PORT}`;
const TEST_DOC_ID = `test-offline-${Date.now()}`;

// How long the "offline" client edits independently (ms)
const OFFLINE_DURATION_MS = 5_000; // Use 5s for CI; change to 120_000 for full 2-min test

function createSyncMessage(doc: Y.Doc, type: 'step1'): Uint8Array {
  const syncEncoder = encoding.createEncoder();
  syncProtocol.writeSyncStep1(syncEncoder, doc);
  const outer = encoding.createEncoder();
  encoding.writeVarUint(outer, MSG_SYNC);
  encoding.writeVarUint8Array(outer, encoding.toUint8Array(syncEncoder));
  return encoding.toUint8Array(outer);
}

function createUpdateMessage(update: Uint8Array): Uint8Array {
  const syncEncoder = encoding.createEncoder();
  syncProtocol.writeUpdate(syncEncoder, update);
  const outer = encoding.createEncoder();
  encoding.writeVarUint(outer, MSG_SYNC);
  encoding.writeVarUint8Array(outer, encoding.toUint8Array(syncEncoder));
  return encoding.toUint8Array(outer);
}

class TestClient {
  doc: Y.Doc;
  ws: WebSocket | null = null;
  connected = false;
  private updateHandler: ((update: Uint8Array, origin: unknown) => void) | null = null;

  constructor(public name: string) {
    this.doc = new Y.Doc();
  }

  async connect(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const url = `${SYNC_URL}/d/${TEST_DOC_ID}?userId=${encodeURIComponent(this.name)}&name=${encodeURIComponent(this.name)}&role=editor`;
      this.ws = new WebSocket(url);
      this.ws.binaryType = 'arraybuffer';

      const timeout = setTimeout(() => reject(new Error(`${this.name}: connect timeout`)), 5000);

      this.ws.on('open', () => {
        clearTimeout(timeout);
        this.connected = true;

        // Send sync step 1
        this.ws!.send(createSyncMessage(this.doc, 'step1'));

        // Forward local edits to server
        this.updateHandler = (update: Uint8Array, origin: unknown) => {
          if (origin === 'remote' || !this.connected) return;
          this.ws!.send(createUpdateMessage(update));
        };
        this.doc.on('update', this.updateHandler);

        resolve();
      });

      this.ws.on('message', (data: ArrayBuffer) => {
        const msg = new Uint8Array(data);
        const decoder = decoding.createDecoder(msg);
        const msgType = decoding.readVarUint(decoder);

        if (msgType === MSG_SYNC) {
          const syncData = decoding.readVarUint8Array(decoder);
          const syncDecoder = decoding.createDecoder(syncData);
          const syncType = decoding.readVarUint(syncDecoder);

          if (syncType === 0) {
            // Sync step 1 — reply with step 2
            const enc = encoding.createEncoder();
            encoding.writeVarUint(enc, MSG_SYNC);
            const syncEnc = encoding.createEncoder();
            syncProtocol.readSyncStep1(syncDecoder, syncEnc, this.doc);
            encoding.writeVarUint8Array(enc, encoding.toUint8Array(syncEnc));
            this.ws!.send(encoding.toUint8Array(enc));
          } else if (syncType === 1) {
            syncProtocol.readSyncStep2(syncDecoder, this.doc, 'remote');
          } else if (syncType === 2) {
            syncProtocol.readUpdate(syncDecoder, this.doc, 'remote');
          }
        }
      });

      this.ws.on('error', (err) => {
        clearTimeout(timeout);
        reject(err);
      });

      this.ws.on('close', () => {
        this.connected = false;
      });
    });
  }

  disconnect(): void {
    if (this.updateHandler) {
      this.doc.off('update', this.updateHandler);
      this.updateHandler = null;
    }
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
    this.connected = false;
  }

  insertText(text: string): void {
    const yText = this.doc.getText('default');
    yText.insert(yText.length, text);
  }

  getText(): string {
    return this.doc.getText('default').toString();
  }

  destroy(): void {
    this.disconnect();
    this.doc.destroy();
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms));
}

describe('Offline convergence', () => {
  let clientA: TestClient;
  let clientB: TestClient;

  beforeAll(() => {
    clientA = new TestClient('Alice');
    clientB = new TestClient('Bob');
  });

  afterAll(() => {
    clientA.destroy();
    clientB.destroy();
  });

  it('should converge after offline editing and reconnect', async () => {
    // Step 1: Both clients connect
    await clientA.connect();
    await clientB.connect();
    await sleep(500);

    // Step 2: Both insert initial text
    clientA.insertText('Hello from Alice. ');
    clientB.insertText('Hello from Bob. ');
    await sleep(1000);

    // Verify initial sync
    expect(clientA.getText()).toBe(clientB.getText());
    console.log('Initial sync verified:', clientA.getText());

    // Step 3: Client B goes offline
    clientB.disconnect();
    console.log('Bob disconnected (simulating offline)');

    // Step 4: Both edit independently
    const editInterval = 200; // ms between edits
    const edits = Math.floor(OFFLINE_DURATION_MS / editInterval);

    const editPromises: Promise<void>[] = [];

    // Alice edits online
    editPromises.push((async () => {
      for (let i = 0; i < edits; i++) {
        clientA.insertText(`A${i} `);
        await sleep(editInterval);
      }
    })());

    // Bob edits offline (local Y.Doc only, not sent anywhere)
    editPromises.push((async () => {
      for (let i = 0; i < edits; i++) {
        clientB.insertText(`B${i} `);
        await sleep(editInterval);
      }
    })());

    await Promise.all(editPromises);
    console.log(`Offline editing complete. Alice: ${clientA.getText().length} chars, Bob: ${clientB.getText().length} chars`);

    // State should be different now
    expect(clientA.getText()).not.toBe(clientB.getText());

    // Step 5: Client B reconnects
    await clientB.connect();
    console.log('Bob reconnected');

    // Wait for sync to complete
    await sleep(3000);

    // Step 6: Verify convergence
    const stateA = Y.encodeStateAsUpdate(clientA.doc);
    const stateB = Y.encodeStateAsUpdate(clientB.doc);

    const svA = Y.encodeStateVector(clientA.doc);
    const svB = Y.encodeStateVector(clientB.doc);

    console.log(`Final Alice text (${clientA.getText().length} chars): ${clientA.getText().slice(0, 100)}...`);
    console.log(`Final Bob text (${clientB.getText().length} chars): ${clientB.getText().slice(0, 100)}...`);

    // State vectors should be equal
    expect(Buffer.from(svA).toString('hex')).toBe(Buffer.from(svB).toString('hex'));

    // Text content should be identical
    expect(clientA.getText()).toBe(clientB.getText());

    // Encoded state should be byte-identical
    expect(Buffer.from(stateA).toString('hex')).toBe(Buffer.from(stateB).toString('hex'));

    console.log('✅ Convergence verified — all replicas are byte-identical');
  }, 30_000 + OFFLINE_DURATION_MS);
});
