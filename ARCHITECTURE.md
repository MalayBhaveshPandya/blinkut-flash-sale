# Blinkut Flash Sale — System Architecture

## 1. End-to-End Flows

### Reserve, Checkout & Signed Webhook Saga

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant Nginx as Nginx Gateway
    participant Inv as inventory-service
    participant Chk as checkout-service
    participant DB as PostgreSQL

    Client->>Nginx: POST /api/cart/reserve (JWT)
    Nginx->>Inv: Forward + X-Request-Id
    Inv->>DB: UPDATE inventory SET available_qty = available_qty - qty WHERE available_qty >= qty
    Inv->>DB: INSERT reservations (RESERVED) + outbox_events (InventoryReserved)
    Inv-->>Client: 200 { reservation_id }

    Client->>Nginx: POST /api/checkout (JWT, Idempotency-Key)
    Nginx->>Chk: Forward + X-Request-Id
    Chk->>Inv: GET /internal/reservations/:id (outside DB tx)
    Inv-->>Chk: 200 { status: RESERVED, user_id, expires_at }
    Chk->>DB: INSERT idempotency_keys + orders (PAYMENT_PENDING) + outbox_events (OrderCreated)
    Chk-->>Client: 201 { id, status: PAYMENT_PENDING }

    alt Payment Succeeded Webhook
        Client->>Nginx: POST /api/payments/webhook (X-Signature)
        Nginx->>Chk: Forward raw UTF-8 body
        Chk->>Chk: Verify HMAC-SHA256 + 300s replay window
        Chk->>Inv: POST /internal/reservations/:id/confirm (outside DB tx)
        Inv->>DB: SELECT reservations FOR UPDATE -> CONFIRMED, decrement reserved_qty
        Inv-->>Chk: 200 CONFIRMED
        Chk->>DB: SELECT orders FOR UPDATE -> CONFIRMED + outbox_events (OrderConfirmed)
        Chk-->>Client: 200 { status: CONFIRMED }
    else Payment Failed or Timeout Sweeper
        Chk->>Inv: POST /internal/reservations/:id/release (outside DB tx)
        Inv->>DB: SELECT reservations FOR UPDATE -> RELEASED, restore available_qty
        Chk->>DB: UPDATE orders -> FAILED/CANCELLED + outbox_events
    end
```

### Transactional Outbox, Partitioned Streams & CQRS Projection

```mermaid
sequenceDiagram
    autonumber
    participant DB as PostgreSQL
    participant Relay as worker-service Relay
    participant Redis as Redis Streams
    participant Notif as cg-notifications
    participant Cat as cg-catalog (catalog-service)

    Relay->>DB: SELECT outbox_events WHERE published_at IS NULL LIMIT 100 FOR UPDATE SKIP LOCKED
    Relay->>Redis: Pipeline XADD events:pN MAXLEN ~ 100000 (FNV-1a on product_id)
    Relay->>DB: UPDATE outbox_events SET published_at = NOW()

    Redis->>Notif: XREADGROUP BLOCK 1000
    Notif->>DB: INSERT processed_events ON CONFLICT DO NOTHING
    alt Exceeds WORKER_MAX_RETRIES via XAUTOCLAIM
        Notif->>Redis: XADD events:dlq (full replay metadata) + XACK
    else Processed OK
        Notif->>Redis: XACK
    end

    Redis->>Cat: XREADGROUP BLOCK 1000
    Cat->>DB: INSERT processed_events + UPSERT catalog_stock_view WHERE version < EXCLUDED.version
    Cat->>Redis: Lua setStockCacheIfNewer (catalog:stock:store:product)
    Cat->>Redis: XACK
```

---

## 2. Core Engineering Invariants & Trade-Offs

### Zero-Oversell Inventory & Deadlock Prevention
- **Single-Row Atomic Guard:** `POST /api/cart/reserve` executes `UPDATE inventory SET available_qty = available_qty - $1, reserved_qty = reserved_qty + $1, version = version + 1 WHERE store_id = $2 AND product_id = $3 AND available_qty >= $1` inside a short transaction. PostgreSQL's row-level write lock serializes concurrent buyers without explicit table locks, and `CHECK (available_qty >= 0)` enforces non-negative stock at the storage engine layer.
- **Deterministic Lock Ordering:** `confirm`, `release`, and the TTL sweeper always lock `reservations` (`FOR UPDATE` / `FOR UPDATE SKIP LOCKED`) *before* updating `inventory`. `sweepExpiredReservations` groups expired holds by `(store_id, product_id)` and sorts keys lexicographically before updating `inventory` to prevent multi-SKU deadlocks.

### Single-Shot Race-Safe Idempotency
- `POST /api/checkout` pre-generates `orderId = randomUUID()` in Node and inserts `(idempotency_key, user_id, request_hash, status_code, response_body)` with `NOT NULL` columns in a single `INSERT ... ON CONFLICT DO NOTHING` statement.
- Concurrent identical requests block on the `(idempotency_key, user_id)` primary key lock until the winner commits or rolls back, then immediately read the committed response and replay it with `x-idempotency-replayed: true` (or `422` if `request_hash` differs).
- If `orders.reservation_id` (`UNIQUE`) throws `23505`, `withTransaction()` rolls back the entire transaction—including `idempotency_keys` and `outbox_events`—and returns `409`.

### Raw-Byte Webhook Security & Linearized Tiebreaker
- **Encapsulated Raw Body Capture:** `webhookRoutes` registers a scoped Fastify `addContentTypeParser('application/json', { parseAs: 'buffer' })` that saves `request.rawBody` before `JSON.parse`, ensuring whitespace or key formatting differences never break `HMAC-SHA256(secret, "<t>.<rawBody>")` while leaving other routes untouched.
- **Zero DB Locks Across HTTP & Split-Brain Resolution:** All `inventory-service` HTTP calls (`AbortSignal.timeout(3000)`) happen outside `withTransaction()`. If `timeoutSweeper` marks an order `CANCELLED (PAYMENT_TIMEOUT)` concurrently with `payment.succeeded`, Inventory's `FOR UPDATE` lock on `reservations` acts as the linearized tiebreaker: if `confirmReservation()` returns `200`, `checkout-service` reconciles `CANCELLED (PAYMENT_TIMEOUT)` to `CONFIRMED`; if `releaseReservation()` won first, `confirmReservation()` returns `409` and the order transitions/stays `FAILED`.

### Transactional Outbox & Partitioned Redis Streams
- **Strict Per-SKU Ordering:** `relay.js` hashes `payload.product_id || aggregate_id` using 32-bit FNV-1a across `STREAM_PARTITIONS` (`events:p0`–`events:p7`). Both `Inventory*` and `Order*` events for the same SKU land in the same stream partition in causal order.
- **Dual Redis Client Isolation:** `worker-service` uses a fail-fast `redisRelay` (`commandTimeout: 2000`, `maxRetriesPerRequest: 1`, `enableOfflineQueue: false`) so a Redis outage aborts well below Postgres's 5s `idle_in_transaction_session_timeout`, while `redisConsumer` has no 2s timeout so `XREADGROUP BLOCK 1000` never drops.
- **Zero-Overhead Happy Path + Bounded DLQ:** Fresh `>` deliveries skip `XPENDING`; only `XAUTOCLAIM`-reclaimed messages check `XPENDING` and route to `events:dlq` (with full replay metadata) + `XACK` after `WORKER_MAX_RETRIES=3`.

### CQRS Monotonicity & Graceful Degradation
- `catalogProjector.js` enforces `WHERE catalog_stock_view.version < EXCLUDED.version` in Postgres and uses `setStockCacheIfNewer` (atomic Lua with `pcall(cjson.decode, ...)`) in Redis so replayed or out-of-order events—or a slow `MISS` read—can never overwrite a newer version.
- Post-commit cache write-through is wrapped in `try/catch` (warn & continue to `XACK`). If Redis is down, `GET /api/catalog*` fails open to `catalog_stock_view` (`x-cache: BYPASS`) and `GET /health` returns `200 { status: 'degraded', redis: 'down' }` rather than `503`.

### Edge Protection, Nearest-Store Fulfillment & Grounded AI Ops
- **Atomic Rate Limiting:** `packages/shared/src/rateLimiter.js` executes `INCR` + conditional `PEXPIRE` (with `PTTL < 0` self-healing) in one Lua `EVAL`, registered as `preHandler: [requireAuth, rateLimitHook]` so authenticated routes key by `userId` and unauthenticated routes key by `x-real-ip` (failing open on Redis errors). `POST /api/ops/ask` is additionally rate-limited at Nginx (`12r/m`, burst `8`).
- **Stateless Waiting Room:** `POST /api/queue/join` uses `ZADD NX` + `queue:opened_at` (`SET ... NX EX 3600`) for deterministic timed-batch advancement and issues an HMAC-SHA256 `queue_token` verified locally by `inventory-service`.
- **Deadlock-Free Nearest-Store Spillover (`Postgres Atomic CTE vs. Redis Locks` & `Single-Store Locking`):** Inventory mutations use single-statement PostgreSQL CTEs (`available_qty >= qty`) rather than distributed Redis locks so ACID durability and `CHECK >= 0` constraints hold even across Redis restarts. For `POST /api/cart/reserve-nearest`, candidate stores sorted by clamped Haversine distance (`ASIN(SQRT(LEAST(1.0, ...)))`) are attempted sequentially; each transaction locks only its single winning store row, making multi-store deadlocks impossible.
- **Transactional Outbox vs. Sync Fan-Out:** Committing `outbox_events` in the same DB transaction as `inventory`/`orders` avoids dual-write split-brain and lets `worker-service` fan out asynchronously to `cg-notifications` and `cg-catalog` via Redis Streams (`events:p0`–`events:p7`).
- **Deterministic Diagnostic Tools vs. Open-Ended LLM SQL Agents:** `POST /api/ops/ask` and `scripts/mcp-ops-server.js` execute 6 strictly read-only, parameterized SQL/Redis/Prometheus tools first and pass their JSON evidence to a single bounded Gemini Flash synthesis call (5s timeout, deterministic fallback, strict `hasData: false` no-guessing rule)—eliminating SQL injection and hallucinated metrics.
- **Dynamic Docker DNS:** `nginx/nginx.conf` uses `resolver 127.0.0.11 valid=10s ipv6=off;` with variable `proxy_pass` targets (preserving `$request_uri` and raw bodies across `--scale inventory-service=2`), blocks `/internal(/|$)` and `/metrics` with `403`, and deduplicates `X-Request-Id` via `proxy_hide_header`.

---

## 3. Database Schema & Index Proofs

| Migration | Tables | Key Constraints & Partial Indexes |
| :--- | :--- | :--- |
| `001_init.sql` | `users`, `inventory`, `reservations`, `outbox_events` | `available_qty >= 0`, `reserved_qty >= 0`, `idx_reservations_active_expiry`, `idx_outbox_events_unpublished` |
| `002_checkout.sql` | `orders`, `idempotency_keys` | `reservation_id UNIQUE`, `idx_orders_pending_deadline` |
| `003_worker.sql` | `processed_events` | `PRIMARY KEY (consumer_group, event_id)` |
| `004_catalog.sql` | `catalog_stock_view` | `PRIMARY KEY (store_id, product_id)` |
| `005_reserve_idempotency.sql` | `reservations` (alter) | `idempotency_key`, partial unique `idx_reservations_user_idem` |
| `006_late_payment_refund.sql` | `orders` (alter) | `refund_required`, `refund_requested_at` |
| `007_stores.sql` | `stores` | `store_id PK`, 5 seeded Mumbai dark stores |
| `008_inventory_audit.sql` | `inventory_audit_runs` | `audit_id PK`, `idx_inventory_audit_runs_checked_at` |
| `009_incident_events.sql` | `incident_events` | `idx_incident_events_occurred_at`, `idx_incident_events_status_time` |

Verified `EXPLAIN (ANALYZE, BUFFERS)` plans after `ANALYZE`:
```text
-- idx_reservations_active_expiry (0.053 ms)
Index Scan using idx_reservations_active_expiry on reservations  (actual time=0.012..0.012 rows=0 loops=1)
  Index Cond: (expires_at < now())

-- idx_orders_pending_deadline (0.026 ms)
Index Scan using idx_orders_pending_deadline on orders  (actual time=0.006..0.006 rows=0 loops=1)
  Index Cond: (payment_deadline < now())

-- idx_outbox_events_unpublished (0.023 ms)
Index Scan using idx_outbox_events_unpublished on outbox_events  (actual time=0.011..0.011 rows=0 loops=1)
```

---

## 4. Failure Modes & Production Hardening Path

| Failure Scenario | Current Behavior | 100x Scale Hardening Path |
| :--- | :--- | :--- |
| **Redis Outage** | Relay rolls back cleanly; rate limiter & catalog reads fail open (`x-cache: BYPASS`); projector `XACK`s DB-committed projections | Redis Sentinel / Cluster with multi-AZ replicas |
| **Worker Crash Mid-Batch** | Uncommitted relay tx rolls back; un-`XACK`ed stream messages are reclaimed via `XAUTOCLAIM` and deduplicated by `processed_events` | Horizontal `worker-service` replicas sharing `cg-notifications` & `cg-catalog` across 8+ partitions |
| **Duplicate or Late Webhook** | Duplicate returns `200 { idempotent: true }`; late `payment.succeeded` after `PAYMENT_TIMEOUT` is linearized by Inventory's `FOR UPDATE` lock | Automated refund job triggered from `OrderFailed (RESERVATION_EXPIRED_BEFORE_PAYMENT)` outbox events |
| **Postgres Connection Saturation** | `pg.Pool` capped at `15` per replica with `5s` statement/idle-tx timeouts | Place PgBouncer (transaction pooling) in front of Postgres + route `catalog-service` reads to read replicas |
| **Stream Throughput Ceiling** | Redis Streams (`MAXLEN ~ 100000`) partitioned across 8 shards | Swap `relay.js` & consumer transport to Kafka / Redpanda keyed by `product_id` |
