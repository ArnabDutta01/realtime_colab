/**
 * Collaboration hook — manages Y.Doc, WebSocket connection, and Tiptap binding.
 * 
 * Architecture:
 * - Mints a ticket via API, connects to sync server
 * - Uses y-protocols for sync handshake and update relay
 * - Awareness for remote cursor positions
 * - Full jitter exponential backoff on disconnect
 * - Offline editing: local Y.Doc persists edits, syncs on reconnect
 * - IndexedDB persistence for offline continuity
 */

import { useState, useEffect, useRef, useCallback } from 'react';
import * as Y from 'yjs';
import { Awareness } from 'y-protocols/awareness';
import * as syncProtocol from 'y-protocols/sync';
import * as awarenessProtocol from 'y-protocols/awareness';
import * as encoding from 'lib0/encoding';
import * as decoding from 'lib0/decoding';
import { mintTicket } from '../api.ts';

// Message types from @collab/protocol (inline to avoid cross-package import in Vite)
const MSG_SYNC = 0x00;
const MSG_AWARENESS = 0x01;
const MSG_PING_PONG = 0x03;
const PING = 0x00;
const PONG = 0x01;

// Backoff constants (matching protocol package)
const BACKOFF_BASE_MS = 500;
const BACKOFF_MAX_MS = 30_000;
const BACKOFF_RESET_AFTER_MS = 60_000;
const CLIENT_SILENCE_THRESHOLD_MS = 45_000;

export type ConnectionStatus = 'connecting' | 'connected' | 'disconnected' | 'offline';

export interface CollaborationState {
  doc: Y.Doc;
  awareness: Awareness;
  status: ConnectionStatus;
  reconnectIn: number | null;  // seconds until next reconnect attempt
  connectedUsers: AwarenessUser[];
}

export interface AwarenessUser {
  clientId: number;
  user: {
    id: string;
    name: string;
    color: string;
  };
}

interface UseCollaborationOptions {
  docId: string;
  userId: string;
  userName: string;
  userColor: string;
}

// Local Y.Doc persistence via IndexedDB for offline continuity
const DB_NAME = 'collab-offline';
const STORE_NAME = 'docs';

async function openDb(): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(DB_NAME, 1);
    req.onupgradeneeded = () => {
      req.result.createObjectStore(STORE_NAME);
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

async function loadDocState(docId: string): Promise<Uint8Array | null> {
  try {
    const db = await openDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_NAME, 'readonly');
      const store = tx.objectStore(STORE_NAME);
      const req = store.get(docId);
      req.onsuccess = () => resolve(req.result ?? null);
      req.onerror = () => reject(req.error);
    });
  } catch {
    return null;
  }
}

async function saveDocState(docId: string, state: Uint8Array): Promise<void> {
  try {
    const db = await openDb();
    const tx = db.transaction(STORE_NAME, 'readwrite');
    tx.objectStore(STORE_NAME).put(state, docId);
  } catch {
    // Silently fail — offline persistence is best-effort
  }
}

export function useCollaboration(options: UseCollaborationOptions | null): CollaborationState | null {
  const [status, setStatus] = useState<ConnectionStatus>('disconnected');
  const [reconnectIn, setReconnectIn] = useState<number | null>(null);
  const [connectedUsers, setConnectedUsers] = useState<AwarenessUser[]>([]);

  const docRef = useRef<Y.Doc | null>(null);
  const awarenessRef = useRef<Awareness | null>(null);
  const wsRef = useRef<WebSocket | null>(null);
  const attemptRef = useRef(0);
  const stableTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const reconnectTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const silenceTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const countdownRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const saveTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const destroyedRef = useRef(false);

  // Create Y.Doc and Awareness once per docId
  useEffect(() => {
    if (!options) return;

    const doc = new Y.Doc();
    const awareness = new Awareness(doc);

    docRef.current = doc;
    awarenessRef.current = awareness;
    destroyedRef.current = false;

    // Set local awareness state
    awareness.setLocalStateField('user', {
      id: options.userId,
      name: options.userName,
      color: options.userColor,
    });

    // Track awareness changes
    const onAwarenessChange = () => {
      const users: AwarenessUser[] = [];
      awareness.getStates().forEach((state, clientId) => {
        if (clientId === doc.clientID) return;
        if (state.user) {
          users.push({ clientId, user: state.user });
        }
      });
      setConnectedUsers(users);
    };
    awareness.on('change', onAwarenessChange);

    // Load offline state from IndexedDB
    loadDocState(options.docId).then((state) => {
      if (state && !destroyedRef.current) {
        Y.applyUpdate(doc, state);
      }
    });

    // Persist doc state periodically (debounced on updates)
    const scheduleOfflineSave = () => {
      if (saveTimerRef.current) clearTimeout(saveTimerRef.current);
      saveTimerRef.current = setTimeout(() => {
        if (!destroyedRef.current) {
          saveDocState(options.docId, Y.encodeStateAsUpdate(doc));
        }
      }, 1000);
    };
    doc.on('update', scheduleOfflineSave);

    return () => {
      destroyedRef.current = true;
      awareness.off('change', onAwarenessChange);
      doc.off('update', scheduleOfflineSave);

      // Final save before cleanup
      saveDocState(options.docId, Y.encodeStateAsUpdate(doc));

      awareness.destroy();
      doc.destroy();
      docRef.current = null;
      awarenessRef.current = null;

      if (saveTimerRef.current) clearTimeout(saveTimerRef.current);
    };
  }, [options?.docId, options?.userId, options?.userName, options?.userColor]);

  // WebSocket connection management
  const connect = useCallback(async () => {
    if (!options || !docRef.current || !awarenessRef.current || destroyedRef.current) return;

    const doc = docRef.current;
    const awareness = awarenessRef.current;

    setStatus('connecting');

    try {
      const { ticket, syncUrl } = await mintTicket(options.docId);
      const wsUrl = `${syncUrl}?t=${encodeURIComponent(ticket)}`;

      const ws = new WebSocket(wsUrl);
      ws.binaryType = 'arraybuffer';
      wsRef.current = ws;

      ws.onopen = () => {
        if (destroyedRef.current) { ws.close(); return; }

        setStatus('connected');
        setReconnectIn(null);

        // Reset backoff after stable connection
        stableTimerRef.current = setTimeout(() => {
          attemptRef.current = 0;
        }, BACKOFF_RESET_AFTER_MS);

        // Reset silence timer
        resetSilenceTimer();

        // Send sync step 1
        const encoder = encoding.createEncoder();
        encoding.writeVarUint(encoder, MSG_SYNC);
        const syncEncoder = encoding.createEncoder();
        syncProtocol.writeSyncStep1(syncEncoder, doc);
        encoding.writeVarUint8Array(encoder, encoding.toUint8Array(syncEncoder));
        ws.send(encoding.toUint8Array(encoder));

        // Send awareness
        const awarenessEncoder = encoding.createEncoder();
        encoding.writeVarUint(awarenessEncoder, MSG_AWARENESS);
        encoding.writeVarUint8Array(
          awarenessEncoder,
          awarenessProtocol.encodeAwarenessUpdate(awareness, [doc.clientID]),
        );
        ws.send(encoding.toUint8Array(awarenessEncoder));

        // Local update listener → send to server
        const onUpdate = (update: Uint8Array, origin: unknown) => {
          if (origin === 'remote' || ws.readyState !== WebSocket.OPEN) return;
          const enc = encoding.createEncoder();
          encoding.writeVarUint(enc, MSG_SYNC);
          const syncEnc = encoding.createEncoder();
          syncProtocol.writeUpdate(syncEnc, update);
          encoding.writeVarUint8Array(enc, encoding.toUint8Array(syncEnc));
          ws.send(encoding.toUint8Array(enc));
        };
        doc.on('update', onUpdate);

        // Awareness update listener → send to server
        const onAwarenessUpdate = ({ added, updated, removed }: {
          added: number[]; updated: number[]; removed: number[];
        }) => {
          if (ws.readyState !== WebSocket.OPEN) return;
          const changedClients = [...added, ...updated, ...removed];
          if (changedClients.length === 0) return;
          const enc = encoding.createEncoder();
          encoding.writeVarUint(enc, MSG_AWARENESS);
          encoding.writeVarUint8Array(
            enc,
            awarenessProtocol.encodeAwarenessUpdate(awareness, changedClients),
          );
          ws.send(encoding.toUint8Array(enc));
        };
        awareness.on('update', onAwarenessUpdate);

        // Store cleanup refs
        (ws as any).__cleanupFns = { onUpdate, onAwarenessUpdate };
      };

      ws.onmessage = (event) => {
        if (destroyedRef.current) return;
        resetSilenceTimer();

        const data = new Uint8Array(event.data as ArrayBuffer);
        const decoder = decoding.createDecoder(data);
        const msgType = decoding.readVarUint(decoder);

        switch (msgType) {
          case MSG_SYNC: {
            const syncData = decoding.readVarUint8Array(decoder);
            const syncDecoder = decoding.createDecoder(syncData);
            const syncType = decoding.readVarUint(syncDecoder);

            if (syncType === 0) {
              // Sync step 1 — server asking for our state diff
              const enc = encoding.createEncoder();
              encoding.writeVarUint(enc, MSG_SYNC);
              const syncEnc = encoding.createEncoder();
              syncProtocol.readSyncStep1(syncDecoder, syncEnc, doc);
              encoding.writeVarUint8Array(enc, encoding.toUint8Array(syncEnc));
              ws.send(encoding.toUint8Array(enc));
            } else if (syncType === 1) {
              // Sync step 2 — apply server's diff
              syncProtocol.readSyncStep2(syncDecoder, doc, 'remote');
            } else if (syncType === 2) {
              // Update
              syncProtocol.readUpdate(syncDecoder, doc, 'remote');
            }
            break;
          }

          case MSG_AWARENESS: {
            const awarenessData = decoding.readVarUint8Array(decoder);
            awarenessProtocol.applyAwarenessUpdate(awareness, awarenessData, 'remote');
            break;
          }

          case MSG_PING_PONG: {
            const kind = decoding.readVarUint(decoder);
            if (kind === PING) {
              const timestamp = decoding.readFloat64(decoder);
              // Reply with PONG
              const enc = encoding.createEncoder();
              encoding.writeVarUint(enc, MSG_PING_PONG);
              encoding.writeVarUint(enc, PONG);
              encoding.writeFloat64(enc, timestamp);
              ws.send(encoding.toUint8Array(enc));
            }
            break;
          }
        }
      };

      ws.onclose = (event) => {
        cleanup(ws);

        // Terminal close codes — don't reconnect
        if (event.code === 4401 || event.code === 4403) {
          setStatus('disconnected');
          return;
        }

        scheduleReconnect();
      };

      ws.onerror = () => {
        // onclose will fire after onerror
      };

    } catch {
      // Ticket minting failed (network error, auth expired)
      scheduleReconnect();
    }
  }, [options?.docId, options?.userId]);

  const cleanup = useCallback((ws: WebSocket) => {
    const fns = (ws as any).__cleanupFns;
    if (fns && docRef.current && awarenessRef.current) {
      docRef.current.off('update', fns.onUpdate);
      awarenessRef.current.off('update', fns.onAwarenessUpdate);
    }
    if (stableTimerRef.current) clearTimeout(stableTimerRef.current);
    if (silenceTimerRef.current) clearTimeout(silenceTimerRef.current);
    wsRef.current = null;
  }, []);

  const resetSilenceTimer = useCallback(() => {
    if (silenceTimerRef.current) clearTimeout(silenceTimerRef.current);
    silenceTimerRef.current = setTimeout(() => {
      // No data received for too long — force reconnect
      if (wsRef.current) {
        wsRef.current.close();
      }
    }, CLIENT_SILENCE_THRESHOLD_MS);
  }, []);

  const scheduleReconnect = useCallback(() => {
    if (destroyedRef.current) return;

    setStatus('offline');
    attemptRef.current++;

    const delay = Math.floor(
      Math.random() * Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * Math.pow(2, attemptRef.current)),
    );
    const delaySec = Math.ceil(delay / 1000);
    setReconnectIn(delaySec);

    // Countdown display
    let remaining = delaySec;
    countdownRef.current = setInterval(() => {
      remaining--;
      setReconnectIn(Math.max(0, remaining));
    }, 1000);

    reconnectTimerRef.current = setTimeout(() => {
      if (countdownRef.current) clearInterval(countdownRef.current);
      setReconnectIn(null);
      connect();
    }, delay);
  }, [connect]);

  // Initial connection
  useEffect(() => {
    if (!options) return;

    // Small delay to ensure doc/awareness are initialized
    const timer = setTimeout(() => connect(), 100);

    return () => {
      clearTimeout(timer);
      destroyedRef.current = true;

      if (wsRef.current) {
        wsRef.current.close();
        wsRef.current = null;
      }
      if (reconnectTimerRef.current) clearTimeout(reconnectTimerRef.current);
      if (countdownRef.current) clearInterval(countdownRef.current);
      if (stableTimerRef.current) clearTimeout(stableTimerRef.current);
      if (silenceTimerRef.current) clearTimeout(silenceTimerRef.current);
    };
  }, [options?.docId, connect]);

  if (!options || !docRef.current || !awarenessRef.current) return null;

  return {
    doc: docRef.current,
    awareness: awarenessRef.current,
    status,
    reconnectIn,
    connectedUsers,
  };
}
