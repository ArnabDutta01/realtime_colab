# Realtime Collab

Real-time collaborative document editor: React + TipTap + Yjs on the client,
a uWebSockets.js sync server, a Fastify control-plane API, and Postgres for
durable storage (append-only CRDT update log + snapshots).

```
apps/web          React client (Vite)
apps/api          Fastify API: auth, documents, sharing, WebSocket tickets
apps/sync-server  uWebSockets.js realtime sync (Yjs) + persistence
packages/*        shared protocol codec and CRDT persistence
workers/compactor optional snapshot compaction worker
infra/            migrations, docker-compose, Envoy config (multi-instance setup)
```

## Run locally

Requires Node 22+ and a Postgres database.

```bash
npm ci
npm run build

# API (applies infra/migrations automatically on start)
DATABASE_URL=postgresql://user:pass@localhost:5432/collab npm run dev -w apps/api
# Sync server
DATABASE_URL=postgresql://user:pass@localhost:5432/collab TICKET_SECRET=dev-ticket-secret-change-in-production \
  npm run dev -w apps/sync-server
# Web app (proxies API calls to :3001)
npm run dev -w apps/web
```

## Production (single service)

`npm start` runs everything behind one port (`$PORT`):

- the API serves the built web app and the REST endpoints,
- WebSocket upgrades on `/d/*` are forwarded to the sync server on an internal port.

Required environment:

| Variable         | Notes                                                    |
| ---------------- | -------------------------------------------------------- |
| `NODE_ENV`       | `production`                                             |
| `DATABASE_URL`   | Postgres connection string (e.g. Neon, with `sslmode=require`) |
| `SESSION_SECRET` | random, ≥ 32 chars                                       |
| `TICKET_SECRET`  | random, ≥ 32 chars, different from `SESSION_SECRET`      |

The server refuses to start in production if any of these are missing or left
at their development defaults. Redis (`REDIS_URL`) is only needed when running
more than one sync-server instance.

### Free deployment: Render + Neon

1. **Database:** create a free project at [neon.tech](https://neon.tech) and copy
   its connection string (`postgresql://...?sslmode=require`).
2. **App:** in [Render](https://render.com), choose **New → Blueprint**, select
   this repository; Render reads `render.yaml`. Paste the Neon string when asked
   for `DATABASE_URL`. Secrets are generated automatically.
3. Open the `https://<service>.onrender.com` URL once the deploy is live.

The free Render instance sleeps after ~15 minutes without traffic; the first
request after that takes up to a minute while it wakes up. Documents persist in
Neon, so nothing is lost when it sleeps.

## Tests

```bash
# Unit tests; persistence tests need DATABASE_URL pointing at an empty database
DATABASE_URL=postgresql://... npm test
```

`apps/sync-server/src/ws/offline-convergence.test.ts` is an integration test that
expects a sync server already running on `:9001` without `DATABASE_URL`.
