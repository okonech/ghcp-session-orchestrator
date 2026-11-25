# syntax=docker/dockerfile:1

FROM node:24-slim AS builder
WORKDIR /app

# Copy workspace manifests first for deterministic dependency caching.
COPY package.json package-lock.json tsconfig.json tsconfig.base.json ./
COPY packages/shared/package.json packages/shared/tsconfig.json ./packages/shared/
COPY packages/hub/package.json packages/hub/tsconfig.json ./packages/hub/
COPY packages/extension/package.json packages/extension/tsconfig.json ./packages/extension/
COPY packages/cli/package.json packages/cli/tsconfig.json ./packages/cli/

RUN npm ci

COPY packages/shared/src ./packages/shared/src
COPY packages/hub/src ./packages/hub/src

# Build only what the Hub runtime needs (shared + hub).
RUN npm run build -w @ghcp-mesh/shared && npm run build -w @ghcp-mesh/hub

# Prune devDependencies for a lean production image.
RUN npm prune --omit=dev

FROM node:24-slim AS runner
WORKDIR /app

ENV NODE_ENV=production
ENV HUB_HOST=0.0.0.0
ENV HUB_PORT=8080
ENV HUB_DB_PATH=/tmp/ghcp-mesh.db
ENV HUB_BACKUP_PATH=/mnt/data/ghcp-mesh.db
ENV HUB_SQLITE_JOURNAL_MODE=WAL

# Create mount point owned by the built-in non-root node user (uid/gid 1000).
RUN mkdir -p /mnt/data && chown -R node:node /app /mnt/data

COPY --from=builder --chown=node:node /app/package.json ./package.json
COPY --from=builder --chown=node:node /app/node_modules ./node_modules
COPY --from=builder --chown=node:node /app/packages/shared/package.json ./packages/shared/package.json
COPY --from=builder --chown=node:node /app/packages/shared/dist ./packages/shared/dist
COPY --from=builder --chown=node:node /app/packages/hub/package.json ./packages/hub/package.json
COPY --from=builder --chown=node:node /app/packages/hub/dist ./packages/hub/dist

USER node
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:' + (process.env.HUB_PORT || '8080') + '/healthz').then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))"

CMD ["node", "packages/hub/dist/index.js"]
