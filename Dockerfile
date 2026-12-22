FROM node:22-alpine

WORKDIR /app

COPY --chown=node:node package.json package-lock.json ./
COPY --chown=node:node packages/shared/package.json ./packages/shared/
COPY --chown=node:node services/inventory-service/package.json ./services/inventory-service/
COPY --chown=node:node services/checkout-service/package.json ./services/checkout-service/
COPY --chown=node:node services/catalog-service/package.json ./services/catalog-service/
COPY --chown=node:node services/worker-service/package.json ./services/worker-service/

RUN npm ci --omit=dev

COPY --chown=node:node packages ./packages
COPY --chown=node:node services ./services

USER node
