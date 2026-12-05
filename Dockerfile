# Whole app (web + API + sync server) as one image — used by render.yaml.
#
# Base must be Debian 13 "trixie" (glibc 2.41) or newer: the prebuilt
# uWebSockets.js binary needs glibc >= 2.38, which bookworm (2.36) and
# Render's native Node runtime don't have.

FROM node:22-trixie-slim AS build
WORKDIR /app
COPY . .
RUN npm ci --include=dev \
 && npm run build \
 && npm prune --omit=dev

FROM node:22-trixie-slim
ENV NODE_ENV=production
WORKDIR /app
COPY --from=build --chown=node:node /app /app
USER node
# Render sets $PORT; default for local `docker run -p 10000:10000`.
ENV PORT=10000
EXPOSE 10000
CMD ["node", "scripts/start.mjs"]
