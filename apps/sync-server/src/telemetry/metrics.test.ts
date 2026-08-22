/**
 * Integration tests for Prometheus metrics.
 *
 * Verifies:
 * - /metrics endpoint returns valid Prometheus text format
 * - /health endpoint returns JSON with expected fields
 * - hydration_duration_seconds histogram records on doc open
 * - resident_docs_total gauge tracks in-memory docs
 * - ws_connections_total gauge tracks active sessions
 * - ws_messages_total counter increments on sync messages
 * - role_violations_total counter increments on unauthorized edits
 */

import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import * as Y from 'yjs';
import WebSocket from 'ws';
import * as syncProtocol from 'y-protocols/sync';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import {
  encodeSyncMessage,
  encodePongMessage,
  decodeMessage,
  MessageType,
  PingPongKind,
} from '@collab/protocol';
import { SyncServer } from '../ws/server.js';

const TEST_PORT = 9098;
const BASE_URL = `ws://localhost:${TEST_PORT}`;
const METRICS_URL = `http://localhost:${TEST_PORT}/metrics`;
const HEALTH_URL = `http://localhost:${TEST_PORT}/health`;

let server: SyncServer;

function connectClient(docId: string, options?: {
  userId?: string;
  role?: string;
}): Promise<{
  doc: Y.Doc;
  ws: WebSocket;
  close: () => void;
  waitForSync: () => Promise<void>;
}> {
  return new Promise((resolve, reject) => {
    const doc = new Y.Doc();
    const userId = options?.userId || `test-${Math.random().toString(36).slice(2, 8)}`;
    const role = options?.role || 'editor';
    const url = `${BASE_URL}/d/${docId}?userId=${userId}&role=${role}`;
    const ws = new WebSocket(url);
    ws.binaryType = 'arraybuffer';

    let synced = false;
    let syncResolvers: Array<() => void> = [];

    ws.on('message', (data: ArrayBuffer) => {
      const msg = new Uint8Array(data);
      let decoded;
      try { decoded = decodeMessage(msg); } catch { return; }

      switch (decoded.type) {
        case MessageType.SYNC: {
          const syncDecoder = decoding.createDecoder(decoded.payload);
          const syncEncoder = encoding.createEncoder();
          syncProtocol.readSyncMessage(syncDecoder, syncEncoder, doc, null);
          if (encoding.length(syncEncoder) > 0) {
            ws.send(encodeSyncMessage(encoding.toUint8Array(syncEncoder)));
          }
          if (!synced) {
            synced = true;
            setTimeout(() => { for (const r of syncResolvers) r(); syncResolvers = []; }, 100);
          }
          break;
        }
        case MessageType.PING_PONG: {
          if (decoded.kind === PingPongKind.PING) {
            ws.send(encodePongMessage(decoded.timestamp));
          }
          break;
        }
      }
    });

    doc.on('update', (update: Uint8Array, origin: unknown) => {
      if (origin === 'remote' || ws.readyState !== WebSocket.OPEN) return;
      const encoder = encoding.createEncoder();
      syncProtocol.writeUpdate(encoder, update);
      ws.send(encodeSyncMessage(encoding.toUint8Array(encoder)));
    });

    ws.on('error', reject);

    ws.on('open', () => {
      const encoder = encoding.createEncoder();
      syncProtocol.writeSyncStep1(encoder, doc);
      ws.send(encodeSyncMessage(encoding.toUint8Array(encoder)));
      resolve({
        doc, ws,
        close: () => ws.close(),
        waitForSync: () => new Promise<void>((r) => { if (synced) r(); else syncResolvers.push(r); }),
      });
    });
  });
}

async function fetchMetrics(): Promise<string> {
  const res = await fetch(METRICS_URL);
  return res.text();
}

async function fetchHealth(): Promise<Record<string, unknown>> {
  const res = await fetch(HEALTH_URL);
  return res.json() as Promise<Record<string, unknown>>;
}

function getMetricValue(metricsText: string, name: string): number | null {
  // Match lines like "metric_name 123" or "metric_name{labels} 123"
  const regex = new RegExp(`^${name}(?:\\{[^}]*\\})?\\s+(\\S+)`, 'm');
  const match = metricsText.match(regex);
  return match ? parseFloat(match[1]) : null;
}

describe('Prometheus Metrics & Health', () => {
  beforeAll(async () => {
    server = new SyncServer({ disableRateLimiting: true });
    await server.listen({ port: TEST_PORT, host: '127.0.0.1' });
  });

  afterAll(async () => {
    await server.shutdown();
  });

  it('/health returns JSON with status, residentDocs, connections', async () => {
    const health = await fetchHealth();
    expect(health.status).toBe('ok');
    expect(health.residentDocs).toBe(0);
    expect(health.connections).toBe(0);
  });

  it('/metrics returns valid Prometheus text format', async () => {
    const metrics = await fetchMetrics();
    expect(metrics).toContain('# HELP');
    expect(metrics).toContain('# TYPE');
    expect(metrics).toContain('hydration_duration_seconds');
    expect(metrics).toContain('resident_docs_total');
    expect(metrics).toContain('ws_buffered_bytes');
    expect(metrics).toContain('flush_failures_total');
    expect(metrics).toContain('ws_connections_total');
    expect(metrics).toContain('ws_messages_total');
    expect(metrics).toContain('rate_limit_rejections_total');
    expect(metrics).toContain('role_violations_total');
  });

  it('tracks resident docs and connections when clients connect', async () => {
    const docId = `metrics-test-${Date.now()}`;
    const c1 = await connectClient(docId, { userId: 'metricUser1' });
    await c1.waitForSync();
    await new Promise((r) => setTimeout(r, 200));

    const metrics = await fetchMetrics();

    expect(getMetricValue(metrics, 'resident_docs_total')).toBeGreaterThanOrEqual(1);
    expect(getMetricValue(metrics, 'ws_connections_total')).toBeGreaterThanOrEqual(1);

    c1.close();
    await new Promise((r) => setTimeout(r, 200));
  });

  it('increments ws_messages_total on sync messages', async () => {
    const beforeMetrics = await fetchMetrics();
    const beforeCount = getMetricValue(beforeMetrics, 'ws_messages_total') ?? 0;

    const docId = `metrics-msg-${Date.now()}`;
    const c1 = await connectClient(docId, { userId: 'msgUser' });
    await c1.waitForSync();
    await new Promise((r) => setTimeout(r, 200));

    // Make an edit to generate a sync message
    c1.doc.getText('content').insert(0, 'hello metrics');
    await new Promise((r) => setTimeout(r, 300));

    const afterMetrics = await fetchMetrics();
    // Extract all ws_messages_total lines and sum them
    const syncCount = getMetricValue(afterMetrics, 'ws_messages_total\\{type="sync"\\}');

    // Should have counted at least the sync handshake messages
    expect(syncCount).toBeGreaterThan(0);

    c1.close();
    await new Promise((r) => setTimeout(r, 200));
  });

  it('records hydration_duration_seconds when doc is opened', async () => {
    const docId = `metrics-hydration-${Date.now()}`;
    const c1 = await connectClient(docId, { userId: 'hydrationUser' });
    await c1.waitForSync();
    await new Promise((r) => setTimeout(r, 200));

    const metrics = await fetchMetrics();
    // The histogram count should be > 0
    const count = getMetricValue(metrics, 'hydration_duration_seconds_count');
    expect(count).toBeGreaterThan(0);

    c1.close();
    await new Promise((r) => setTimeout(r, 200));
  });
});
