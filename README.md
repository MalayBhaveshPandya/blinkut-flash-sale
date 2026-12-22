# Blinkut Flash Sale

A horizontally scalable, high-concurrency flash-sale backend built with **Node.js 22 (ES Modules)**, **Fastify v5**, **PostgreSQL 16**, **Redis 7**, and **Nginx**.

## Core Engineering Guarantees

- **Zero Overselling Under Contention:** Single-row atomic SQL (`UPDATE inventory SET available_qty = available_qty - $1 ... WHERE available_qty >= $1`) backed by database `CHECK (available_qty >= 0)` and `CHECK (reserved_qty >= 0)` constraints.
- **Race-Safe Single-Shot Idempotency:** `POST /api/checkout` pre-generates `order_id` and inserts `idempotency_keys` (`status_code`, `response_body` `NOT NULL`) + `orders` (`reservation_id UNIQUE`) + `outbox_events` in one transaction, rolling back cleanly on `23505` conflicts and replaying retries with `x-idempotency-replayed: true`.
- **Linearized Saga & Compensation:** `POST /api/payments/webhook` verifies `X-Signature` over exact raw UTF-8 request bytes, executes all cross-service HTTP calls strictly outside DB transactions, and uses Inventory's `FOR UPDATE` row lock on `reservations` as the single linearized tiebreaker against timeout sweepers.
- **Transactional Outbox & Partitioned Streams:** `worker-service` relays `outbox_events` (`ORDER BY id ASC LIMIT 100 FOR UPDATE SKIP LOCKED`) via deterministic FNV-1a SKU partitioning across `events:p0`–`events:p7` (`MAXLEN ~ 100000`), feeding idempotent consumer groups (`cg-notifications`, `cg-catalog`) and `events:dlq`.
- **CQRS Read Isolation & Edge Protection:** `catalog-service` serves high-volume reads from `catalog_stock_view` + monotonic Lua Redis cache (`x-cache: HIT | MISS | BYPASS`), fronted by an atomic Lua rate limiter (`429` + `Retry-After`), optional Virtual Waiting Room, and Nginx edge routing that blocks `/internal/*`.

## System Architecture

```mermaid
flowchart LR
    C["Client / Load Generator"] -->|"HTTP :8080 (X-Request-Id)"| GW["Nginx API Gateway (:80)"]
    GW -->|"/api/eval/setup, /api/cart/*"| INV["inventory-service (:3001)"]
    GW -->|"/api/checkout, /api/orders/*, /api/payments/*"| CHK["checkout-service (:3002)"]
    GW -->|"/api/catalog, /api/queue/*"| CAT["catalog-service (:3003)"]
    GW -->|"/api/admin/*"| WRK["worker-service (:3004)"]
    GW -.->|"/internal/* -> 403 Forbidden"| BLK["Blocked at Edge"]

    CHK -->|"x-internal-token"| INV
    INV --> PG[("PostgreSQL 16 (:5432)")]
    CHK --> PG
    CAT --> PG
    WRK --> PG

    INV --> RD[("Redis 7 (:6379)")]
    CHK --> RD
    CAT --> RD
    WRK --> RD
```

## Repository Layout

```text
blinkut-flash-sale/
├── db/migrations/          # SQL schemas (001_init, 002_checkout, 003_worker, 004_catalog)
├── nginx/                  # Nginx gateway config with dynamic Docker DNS & /internal/ block
├── packages/shared/        # @blinkut/shared (logger, pg pool, JWT/queue auth, Redis, Lua rate limiter)
├── services/
│   ├── inventory-service/  # Stock reservations, internal confirm/release, TTL expiry sweeper
│   ├── checkout-service/   # Idempotent checkout, signed webhooks, timeout sweeper, mock payment
│   ├── worker-service/     # Outbox relay, cg-notifications consumer, DLQ & replay admin API
│   └── catalog-service/    # CQRS cg-catalog projector, monotonic Redis cache, waiting room
├── loadtest/               # Concurrency, saga E2E, gateway E2E, and benchmark suite
├── Dockerfile              # Workspace-aware Node 22 Alpine image
└── docker-compose.yml      # Full scaled stack (Postgres, Redis, 4 services, Nginx)
```

## Quick Start

### 1. Boot the Scaled Docker Stack
```powershell
docker compose up --build -d --scale inventory-service=2 --wait
```

Verify the gateway health endpoint:
```powershell
curl http://localhost:8080/health
```

### 2. Run Verification & Benchmark Suites
All test scripts target `http://localhost:8080` by default and work with or without a local `.env` file:
```powershell
npm run test:concurrency   # 100 concurrent reserves vs stock=10 (0 oversells)
npm run test:saga          # Reserve -> checkout -> signed webhook -> outbox/streams -> DLQ
npm run test:gateway       # Full gateway E2E, /internal/ 403, waiting room, DLQ & catalog replay
npm run bench              # 3-workload load benchmark + PostgreSQL EXPLAIN ANALYZE proofs
```

### 3. Local Development (Optional)
Start Postgres and Redis (`docker compose up -d postgres redis`), sync `.env` from `.env.example`, and run individual services:
```powershell
npm run dev:inventory
npm run dev:checkout
npm run dev:worker
npm run dev:catalog
```

## API Contract

| Method | Path | Auth / Required Headers | Expected Status Codes |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | None | `200` |
| `POST` | `/api/eval/setup` | `ENABLE_EVAL_HOOK=true` | `200` |
| `POST` | `/api/cart/reserve` | `Authorization: Bearer <jwt>`, optional `x-queue-token` | `200`, `401`, `403`, `409`, `429` |
| `POST` | `/api/checkout` | `Authorization: Bearer <jwt>`, `Idempotency-Key` | `201`, `401`, `403`, `404`, `409`, `422`, `429`, `502`, `503` |
| `GET` | `/api/orders/:id` | `Authorization: Bearer <jwt>` | `200`, `401`, `403`, `404` |
| `POST` | `/api/payments/webhook` | `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` | `200`, `400`, `401`, `404`, `409`, `502`, `503` |
| `POST` | `/api/eval/mock-payment` | `ENABLE_EVAL_HOOK=true` | `200` |
| `GET` | `/api/catalog/stores/:storeId/products/:productId` | None (returns `x-cache: HIT \| MISS \| BYPASS`) | `200`, `404`, `429` |
| `GET` | `/api/catalog?store_id=...&product_id=...` | None (returns `x-cache: HIT \| MISS \| BYPASS`) | `200`, `404`, `429` |
| `GET` | `/api/catalog/stores/:storeId/products` | Query `limit` (`1..100`), `offset` | `200`, `429` |
| `POST` | `/api/queue/join` | `Authorization: Bearer <jwt>` | `200`, `401` |
| `GET` | `/api/queue/status` | `Authorization: Bearer <jwt>` | `200`, `401` |
| `GET` | `/api/admin/dlq` | `x-internal-token` | `200`, `401` |
| `POST` | `/api/admin/dlq/replay` | `x-internal-token`, `{ all: true }` or `{ message_ids }` | `200`, `400`, `401` |
| `POST` | `/api/admin/replay/catalog` | `x-internal-token` | `200`, `401` |
| `*` | `/internal/*` | Blocked at Nginx edge | `403` |

## Measured Benchmark & Index Proofs

Measured via `npm run bench` against `http://localhost:8080` with `--scale inventory-service=2`:

| Workload | Requests | Elapsed (ms) | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Notes |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Hot-SKU Reserve Contention | 500 | 648 | 771.6 | 144.5 | 419 | 475 | 517.3 | `200:50`, `409:450`, `oversell:0` |
| Concurrent Checkout | 50 | 243.8 | 205.1 | 192.7 | 239.9 | 241.3 | 241.3 | `201:50` |
| Signed Payment Webhook | 50 | 134 | 373.1 | 82.3 | 129.7 | 131.2 | 131.2 | `200:50`, `confirmed:50` |
| CQRS Catalog Read Storm | 1000 | 596 | 1678 | 106.3 | 147.4 | 152.7 | 162.9 | `200:1000`, `cache HIT:100.0%` |

PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` partial index scans (`FOR UPDATE SKIP LOCKED`):
- `idx_reservations_active_expiry`: `Index Scan` (`Execution Time: 0.053 ms`, `Buffers: shared hit=1`)
- `idx_orders_pending_deadline`: `Index Scan` (`Execution Time: 0.026 ms`, `Buffers: shared hit=1`)
- `idx_outbox_events_unpublished`: `Index Scan` (`Execution Time: 0.023 ms`, `Buffers: shared hit=1`)

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgres://blinkut:blinkut_pass@localhost:5432/blinkut` | PostgreSQL connection string |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection string |
| `JWT_SECRET` | `super_secret_dev_key_change_in_prod` | HS256 JWT signing secret |
| `INTERNAL_SERVICE_SECRET` | `internal_service_secret_dev` | Shared secret for `x-internal-token` |
| `ENABLE_EVAL_HOOK` | `true` | Enables `/api/eval/setup` & `/api/eval/mock-payment` |
| `RESERVATION_TTL_SECONDS` | `300` | Reservation hold duration before sweeper expiry |
| `PAYMENT_TIMEOUT_SECONDS` | `120` | Order `PAYMENT_PENDING` deadline before cancellation |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 webhook verification secret |
| `MOCK_PAYMENT_AUTO_TRIGGER` | `false` | Keeps auto-mocking off for external webhook grading |
| `STREAM_PARTITIONS` | `8` | Partition count (`events:p0`–`events:p7`) |
| `WORKER_MAX_RETRIES` | `3` | Delivery attempts before routing to `events:dlq` |
| `CATALOG_CACHE_TTL_SECONDS` | `15` | Redis cache TTL for `catalog:stock:*` |
| `RATE_LIMIT_RESERVE_MAX` | `1000` | Max `/api/cart/reserve` requests per user per window |
| `RATE_LIMIT_CHECKOUT_MAX` | `1000` | Max `/api/checkout` requests per user per window |
| `RATE_LIMIT_CATALOG_MAX` | `2000` | Max `/api/catalog*` requests per IP per window |
| `RATE_LIMIT_WINDOW_MS` | `60000` | Sliding/fixed window duration in ms |
| `ENABLE_WAITING_ROOM` | `false` | Gates `/api/cart/reserve` with `x-queue-token` when `true` |
| `WAITING_ROOM_CAPACITY` | `50` | Queue rank threshold for immediate admission |
| `QUEUE_TOKEN_TTL_SECONDS` | `120` | Lifetime of HMAC-signed `x-queue-token` |
