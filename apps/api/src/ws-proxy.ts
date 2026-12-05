/**
 * Forwards WebSocket upgrades on /d/* to the sync server on localhost.
 *
 * Lets the API, the web app and the realtime sync server share a single
 * public origin/port (required by single-port PaaS hosts such as Render).
 * The raw upgrade request is replayed over TCP, then bytes are piped both
 * ways, so the uWS server sees an ordinary WebSocket handshake.
 */

import net from 'node:net';
import type { IncomingMessage, Server } from 'node:http';
import type { Duplex } from 'node:stream';

export function attachSyncProxy(server: Server, targetPort: number): void {
  server.on('upgrade', (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    if (!req.url?.startsWith('/d/')) {
      socket.destroy();
      return;
    }

    const upstream = net.connect(targetPort, '127.0.0.1', () => {
      // Preserve the real client IP for the sync server's per-IP rate limiter.
      const forwardedFor = [req.headers['x-forwarded-for'], req.socket.remoteAddress]
        .filter(Boolean)
        .join(', ');

      let raw = `${req.method} ${req.url} HTTP/1.1\r\n`;
      for (let i = 0; i < req.rawHeaders.length; i += 2) {
        if (req.rawHeaders[i].toLowerCase() === 'x-forwarded-for') continue;
        raw += `${req.rawHeaders[i]}: ${req.rawHeaders[i + 1]}\r\n`;
      }
      raw += `X-Forwarded-For: ${forwardedFor}\r\n\r\n`;

      upstream.write(raw);
      if (head.length > 0) upstream.write(head);
      socket.pipe(upstream).pipe(socket);
    });

    const cleanup = () => {
      socket.destroy();
      upstream.destroy();
    };
    upstream.on('error', cleanup);
    socket.on('error', cleanup);
    upstream.on('close', () => socket.destroy());
    socket.on('close', () => upstream.destroy());
  });
}
