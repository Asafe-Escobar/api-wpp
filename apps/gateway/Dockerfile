# Production image of the WhatsApp gateway (@iabio/gateway). Build from the repo root:
#   docker build -f apps/gateway/Dockerfile -t iabio-gateway .
# Runs its own Drizzle migrations on start (DATABASE_URL = the gateway's own database).
FROM node:22-bookworm-slim AS build
ENV PNPM_HOME=/pnpm PATH=/pnpm:$PATH
RUN corepack enable
WORKDIR /repo
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml tsconfig.base.json ./
COPY apps/gateway/package.json apps/gateway/
COPY packages/gateway-contract/package.json packages/gateway-contract/
COPY packages/whatsapp-provider/package.json packages/whatsapp-provider/
RUN pnpm install --frozen-lockfile
COPY apps apps
COPY packages packages
RUN pnpm --filter "@iabio/gateway..." build \
  && CI=true pnpm install --frozen-lockfile --prod --offline \
  && rm -rf apps/*/src apps/*/test apps/gateway/scripts packages/*/src packages/*/test

FROM node:22-bookworm-slim
ENV NODE_ENV=production GATEWAY_HOST=0.0.0.0 GATEWAY_PORT=3002
COPY --from=build --chown=node:node /repo /app
WORKDIR /app/apps/gateway
EXPOSE 3002
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.GATEWAY_PORT||3002)+'/healthz').then(r=>process.exit(r.ok?0:1),()=>process.exit(1))"
USER node
CMD ["node", "dist/index.js"]
