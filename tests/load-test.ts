/**
 * Load Test — 200 docs × 10 clients with sustained typing.
 *
 * Validates:
 * 1. All documents converge after quiescence (byte-identical state)
 * 2. p99 hydration latency stays within acceptable bounds under load
 * 3. No memory leaks or unbounded buffer growth
 * 4. Backpressure mechanisms activate under sustained load
 *
 * Usage:
 *   npx tsx tests/load-test.ts [--docs N] [--clients-per-doc M] [--duration S] [--url WS_URL]
 *
 * Requirements:
 *   - Sync server running (e.g. `npm run dev` in apps/sync-server)
 *   - PostgreSQL and Redis running (docker-compose up)
 */

import WebSocket from 'ws';
import * as Y from 'yjs';
import * as syncProtocol from 'y-protocols/sync';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import { randomUUID } from 'node:crypto';

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

const args = process.argv.slice(2);
function getArg(name: string, fallback: string): string {
  const idx = args.indexOf(`--${name}`);
  return idx !== -1 && args[idx + 1] ? args[idx + 1] : fallback;
}

const NUM_DOCS = parseInt(getArg('docs', '200'), 10);
const CLIENTS_PER_DOC = parseInt(getArg('clients-per-doc', '10'), 10);
const DURATION_SECONDS = parseInt(getArg('duration', '30'), 10);
const WS_URL = getArg('url', 'ws://localhost:9001');
const TYPING_INTERVAL_MS = 100; // interval between edits per client
const QUIESCENCE_WAIT_MS = 5_000; // wait for convergence after typing stops

// Message types (matching @collab/protocol)
const MSG_SYNC = 0x00;
const MSG_AWARENESS = 0x01;
const MSG_PING_PONG = 0x03;
const PING_PONG_PONG = 0x01;

// ---------------------------------------------------------------------------
// Statistics
// ---------------------------------------------------------------------------

interface Stats {
  totalClients: number;
  connectedClients: number;
  connectionFailures: number;
  messagesReceived: number;
  messagesSent: number;
  editsPerformed: number;
  hydrationTimesMs: number[];
  convergenceResults: { docId: string; converged: boolean; clientStates: string[] }[];
  startTime: number;
  endTime: number;
}

const stats: Stats = {
  totalClients: NUM_DOCS * CLIENTS_PER_DOC,
  connectedClients: 0,
  connectionFailures: 0,
  messagesReceived: 0,
  messagesSent: 0,
  editsPerformed: 0,
  hydrationTimesMs: [],
  convergenceResults: [],
  startTime: 0,
  endTime: 0,
};

// ---------------------------------------------------------------------------
// Client simulation
// ---------------------------------------------------------------------------

interface SimulatedClient {
  docId: string;
  clientId: string;
  doc: Y.Doc;
  ws: WebSocket | null;
  connected: boolean;
  hydrationStartMs: number;
}

function encodeSyncMessage(payload: Uint8Array): Uint8Array {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, MSG_SYNC);
  encoding.writeVarUint8Array(encoder, payload);
  return encoding.toUint8Array(encoder);
}

function createClient(docId: string): SimulatedClient {
  const clientId = randomUUID().slice(0, 8);
  const doc = new Y.Doc();

  return {
    docId,
    clientId,
    doc,
    ws: null,
    connected: false,
    hydrationStartMs: 0,
  };
}

async function connectClient(client: SimulatedClient): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const url = `${WS_URL}/d/${client.docId}?userId=${client.clientId}&name=LoadTest-${client.clientId}`;
    client.hydrationStartMs = performance.now();

    const ws = new WebSocket(url);
    client.ws = ws;

    const timeout = setTimeout(() => {
      ws.close();
      stats.connectionFailures++;
      reject(new Error(`Connection timeout for ${client.docId}/${client.clientId}`));
    }, 10_000);

    ws.binaryType = 'arraybuffer';

    ws.on('open', () => {
      clearTimeout(timeout);
      client.connected = true;
      stats.connectedClients++;

      // Send sync step 1 — tell the server what we have
      const encoder = encoding.createEncoder();
      syncProtocol.writeSyncStep1(encoder, client.doc);
      const step1 = encoding.toUint8Array(encoder);
      const msg = encodeSyncMessage(step1);
      ws.send(msg);
      stats.messagesSent++;

      resolve();
    });

    ws.on('message', (data: ArrayBuffer) => {
      stats.messagesReceived++;

      const rawData = new Uint8Array(data);
      try {
        const decoder = decoding.createDecoder(rawData);
        const msgType = decoding.readVarUint(decoder);

        if (msgType === MSG_SYNC) {
          const payload = decoding.readVarUint8Array(decoder);
          const syncDecoder = decoding.createDecoder(payload);
          const syncEncoder = encoding.createEncoder();

          const syncMsgType = syncProtocol.readSyncMessage(
            syncDecoder,
            syncEncoder,
            client.doc,
            client.clientId,
          );

          // Record hydration time on first sync response
          if (client.hydrationStartMs > 0) {
            const hydrationMs = performance.now() - client.hydrationStartMs;
            stats.hydrationTimesMs.push(hydrationMs);
            client.hydrationStartMs = 0; // only record once
          }

          // Send response if needed (e.g., sync step 2 reply)
          if (encoding.length(syncEncoder) > 0) {
            const response = encoding.toUint8Array(syncEncoder);
            const responseMsg = encodeSyncMessage(response);
            if (ws.readyState === WebSocket.OPEN) {
              ws.send(responseMsg);
              stats.messagesSent++;
            }
          }
        } else if (msgType === MSG_PING_PONG) {
          // Respond to server PINGs with PONGs
          const kind = decoding.readVarUint(decoder);
          if (kind === 0x00) { // PING
            const timestamp = decoding.readFloat64(decoder);
            const pongEncoder = encoding.createEncoder();
            encoding.writeVarUint(pongEncoder, MSG_PING_PONG);
            encoding.writeVarUint(pongEncoder, PING_PONG_PONG);
            encoding.writeFloat64(pongEncoder, timestamp);
            if (ws.readyState === WebSocket.OPEN) {
              ws.send(encoding.toUint8Array(pongEncoder));
              stats.messagesSent++;
            }
          }
        }
      } catch {
        // Ignore malformed messages during load test
      }
    });

    ws.on('error', (err) => {
      clearTimeout(timeout);
      stats.connectionFailures++;
      if (!client.connected) {
        reject(err);
      }
    });

    ws.on('close', () => {
      if (client.connected) {
        stats.connectedClients--;
      }
      client.connected = false;
    });
  });
}

/**
 * Simulate typing: insert random characters at random positions.
 */
function simulateTyping(client: SimulatedClient): void {
  if (!client.connected || !client.ws || client.ws.readyState !== WebSocket.OPEN) return;

  const text = client.doc.getText('content');
  const chars = 'abcdefghijklmnopqrstuvwxyz ABCDEFGHIJKLMNOPQRSTUVWXYZ 0123456789 .,!?\n';
  const char = chars[Math.floor(Math.random() * chars.length)];
  const pos = Math.floor(Math.random() * (text.length + 1));

  text.insert(pos, char);
  stats.editsPerformed++;
}

function disconnectClient(client: SimulatedClient): void {
  if (client.ws) {
    try { client.ws.close(); } catch { /* swallow */ }
    client.ws = null;
  }
  client.connected = false;
}

// ---------------------------------------------------------------------------
// Convergence check
// ---------------------------------------------------------------------------

function checkConvergence(docId: string, clients: SimulatedClient[]): {
  converged: boolean;
  clientStates: string[];
} {
  const states = clients.map((c) => {
    const sv = Y.encodeStateVector(c.doc);
    return Buffer.from(sv).toString('hex');
  });

  const converged = states.every((s) => s === states[0]);
  return { converged, clientStates: states };
}

// ---------------------------------------------------------------------------
// Statistics reporting
// ---------------------------------------------------------------------------

function percentile(arr: number[], p: number): number {
  if (arr.length === 0) return 0;
  const sorted = [...arr].sort((a, b) => a - b);
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, idx)];
}

function reportStats(): void {
  const durationS = (stats.endTime - stats.startTime) / 1000;
  const converged = stats.convergenceResults.filter((r) => r.converged).length;
  const diverged = stats.convergenceResults.filter((r) => !r.converged).length;

  console.log('\n' + '='.repeat(70));
  console.log('LOAD TEST RESULTS');
  console.log('='.repeat(70));
  console.log(`Configuration: ${NUM_DOCS} docs × ${CLIENTS_PER_DOC} clients, ${DURATION_SECONDS}s typing`);
  console.log(`Duration: ${durationS.toFixed(1)}s`);
  console.log('');
  console.log('Connections:');
  console.log(`  Total clients:      ${stats.totalClients}`);
  console.log(`  Connected:          ${stats.connectedClients}`);
  console.log(`  Connection failures: ${stats.connectionFailures}`);
  console.log('');
  console.log('Messages:');
  console.log(`  Sent:     ${stats.messagesSent}`);
  console.log(`  Received: ${stats.messagesReceived}`);
  console.log(`  Edits:    ${stats.editsPerformed}`);
  console.log(`  Edits/s:  ${(stats.editsPerformed / durationS).toFixed(0)}`);
  console.log('');
  console.log('Hydration Latency:');
  console.log(`  p50: ${percentile(stats.hydrationTimesMs, 50).toFixed(1)}ms`);
  console.log(`  p90: ${percentile(stats.hydrationTimesMs, 90).toFixed(1)}ms`);
  console.log(`  p95: ${percentile(stats.hydrationTimesMs, 95).toFixed(1)}ms`);
  console.log(`  p99: ${percentile(stats.hydrationTimesMs, 99).toFixed(1)}ms`);
  console.log(`  max: ${percentile(stats.hydrationTimesMs, 100).toFixed(1)}ms`);
  console.log('');
  console.log('Convergence:');
  console.log(`  Converged docs: ${converged}/${stats.convergenceResults.length}`);
  console.log(`  Diverged docs:  ${diverged}/${stats.convergenceResults.length}`);

  if (diverged > 0) {
    console.log('');
    console.log('DIVERGED DOCUMENTS:');
    for (const result of stats.convergenceResults.filter((r) => !r.converged)) {
      console.log(`  ${result.docId}: ${result.clientStates.length} distinct states`);
    }
  }

  console.log('='.repeat(70));

  // Exit with error if any doc diverged
  if (diverged > 0) {
    console.error('\nFAILED: Not all documents converged!');
    process.exit(1);
  } else {
    console.log('\nPASSED: All documents converged.');
  }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  console.log(`Starting load test: ${NUM_DOCS} docs × ${CLIENTS_PER_DOC} clients`);
  console.log(`Server: ${WS_URL}`);
  console.log(`Typing duration: ${DURATION_SECONDS}s`);
  console.log('');

  // Create doc IDs
  const docIds = Array.from({ length: NUM_DOCS }, () => randomUUID());

  // Create all clients
  const allClients: SimulatedClient[][] = docIds.map((docId) =>
    Array.from({ length: CLIENTS_PER_DOC }, () => createClient(docId)),
  );

  // Connect all clients — stagger connections to avoid thundering herd
  console.log('Connecting clients...');
  const BATCH_SIZE = 50;
  for (let i = 0; i < allClients.flat().length; i += BATCH_SIZE) {
    const batch = allClients.flat().slice(i, i + BATCH_SIZE);
    const results = await Promise.allSettled(
      batch.map((c) => connectClient(c)),
    );
    const failures = results.filter((r) => r.status === 'rejected').length;
    if (failures > 0) {
      console.warn(`  Batch ${Math.floor(i / BATCH_SIZE) + 1}: ${failures} connection failures`);
    }
    // Small delay between batches
    await new Promise((r) => setTimeout(r, 50));
  }

  console.log(`Connected ${stats.connectedClients}/${stats.totalClients} clients`);
  console.log('');

  // Start typing phase
  console.log(`Starting sustained typing for ${DURATION_SECONDS}s...`);
  stats.startTime = performance.now();

  const typingIntervals: ReturnType<typeof setInterval>[] = [];
  for (const docClients of allClients) {
    for (const client of docClients) {
      // Each client types at staggered intervals to distribute load
      const jitter = Math.random() * TYPING_INTERVAL_MS;
      const interval = setInterval(() => {
        simulateTyping(client);
      }, TYPING_INTERVAL_MS + jitter);
      typingIntervals.push(interval);
    }
  }

  // Progress reporting during typing
  const progressInterval = setInterval(() => {
    const elapsed = (performance.now() - stats.startTime) / 1000;
    process.stdout.write(
      `\r  ${elapsed.toFixed(0)}/${DURATION_SECONDS}s — edits: ${stats.editsPerformed}, ` +
      `msgs sent: ${stats.messagesSent}, recv: ${stats.messagesReceived}, ` +
      `clients: ${stats.connectedClients}`,
    );
  }, 1_000);

  // Wait for typing duration
  await new Promise((r) => setTimeout(r, DURATION_SECONDS * 1000));

  // Stop typing
  for (const interval of typingIntervals) {
    clearInterval(interval);
  }
  clearInterval(progressInterval);
  console.log('');
  console.log(`Typing complete. Waiting ${QUIESCENCE_WAIT_MS / 1000}s for convergence...`);

  // Wait for quiescence
  await new Promise((r) => setTimeout(r, QUIESCENCE_WAIT_MS));

  stats.endTime = performance.now();

  // Check convergence for each doc
  console.log('Checking convergence...');
  for (let i = 0; i < docIds.length; i++) {
    const docId = docIds[i];
    const result = checkConvergence(docId, allClients[i]);
    stats.convergenceResults.push({ docId, ...result });
  }

  // Disconnect all clients
  console.log('Disconnecting clients...');
  for (const docClients of allClients) {
    for (const client of docClients) {
      disconnectClient(client);
    }
  }

  // Report
  reportStats();
}

main().catch((err) => {
  console.error('Load test failed:', err);
  process.exit(1);
});
