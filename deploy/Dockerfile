# syntax=docker/dockerfile:1.7
# One shared runtime image for all Blinkut TypeScript services (run with tsx).
FROM node:22-bookworm-slim AS base
ENV PNPM_HOME=/pnpm \
    PATH=/pnpm:$PATH \
    COREPACK_HOME=/opt/corepack \
    NODE_ENV=development \
    TSX_DISABLE_CACHE=1
# Prepare pnpm once in a shared, world-readable COREPACK_HOME so the unprivileged runtime user
# never has to download pnpm at container start.
RUN corepack enable && corepack prepare pnpm@9.15.1 --activate && chmod -R a+rX /opt/corepack

FROM base AS deps
WORKDIR /app
COPY package.json pnpm-workspace.yaml pnpm-lock.yaml tsconfig.base.json tsconfig.json ./
COPY packages/shared/package.json packages/shared/package.json
COPY apps/catalog/package.json apps/catalog/package.json
COPY apps/inventory/package.json apps/inventory/package.json
COPY apps/checkout/package.json apps/checkout/package.json
COPY apps/notification/package.json apps/notification/package.json
COPY apps/mock-psp/package.json apps/mock-psp/package.json
COPY apps/ops-mcp/package.json apps/ops-mcp/package.json
COPY tools/package.json tools/package.json
RUN pnpm install --frozen-lockfile

FROM deps AS runtime
WORKDIR /app
COPY packages packages
COPY apps apps
COPY tools tools
COPY contracts contracts
COPY scripts scripts
RUN mkdir -p /app/logs && chown -R node:node /app
USER node
CMD ["pnpm", "--filter", "@blinkut/inventory", "start"]
