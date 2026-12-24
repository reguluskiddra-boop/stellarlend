# ─────────────────────────────────────────────────────────────────────────────
# StellarLend API – Multi-stage Dockerfile
#
# Stages:
#   base        – shared Node.js base (deps only)
#   development – hot-reload via ts-node-dev (used by docker compose)
#   builder     – compiles TypeScript to JS
#   production  – minimal runtime image
#
# ARM / M1 compatible: node:20-alpine ships linux/amd64 + linux/arm64 manifests
# ─────────────────────────────────────────────────────────────────────────────

# ── Base ──────────────────────────────────────────────────────────────────────
FROM node:20-alpine AS base
WORKDIR /app
# Install wget for healthcheck
RUN apk add --no-cache wget
COPY package*.json ./

# ── Development (hot-reload) ──────────────────────────────────────────────────
# Use Debian for the Codespaces Dev Container features (notably Docker-in-Docker),
# which require an apt-based distribution.
FROM node:20-bookworm-slim AS development
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends wget \
    && rm -rf /var/lib/apt/lists/*
COPY package*.json ./
# Install ALL deps (including devDependencies for ts-node-dev)
RUN npm ci
COPY . .
EXPOSE 3000
CMD ["npm", "run", "dev"]

# ── Builder ───────────────────────────────────────────────────────────────────
FROM base AS builder
RUN npm ci
COPY . .
RUN npm run build

# ── Production ────────────────────────────────────────────────────────────────
FROM node:20-alpine AS production
WORKDIR /app
RUN apk add --no-cache wget
COPY package*.json ./
RUN npm ci --omit=dev
COPY --from=builder /app/dist ./dist
EXPOSE 3000
CMD ["node", "dist/index.js"]
