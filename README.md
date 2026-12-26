# Blinkut Flash Sale

[![CI](https://github.com/MalayBhaveshPandya/blinkut-flash-sale/actions/workflows/ci.yml/badge.svg)](https://github.com/MalayBhaveshPandya/blinkut-flash-sale/actions/workflows/ci.yml)

A horizontally scalable, high-concurrency flash-sale backend built with **Node.js 22 (ES Modules)**, **Fastify v5**, **PostgreSQL 16**, **Redis 7**, **Prometheus**, **Grafana**, and **Nginx**.

## Live Production Deployment

- **Live Judge & SRE Portal:** https://blinkut-flash.duckdns.org
- **Interactive Swagger UI:** https://blinkut-flash.duckdns.org/docs
- **Live Grafana RED Dashboard:** https://blinkut-flash.duckdns.org/grafana/
- **OpenAPI 3.0.3 Spec:** https://blinkut-flash.duckdns.org/openapi.json
- **Infrastructure:** AWS EC2 `t3.large` (`ap-south-1` Mumbai), Caddy Let's Encrypt HTTPS, 10 healthy Docker containers (2&times; `inventory-service` behind Nginx, PostgreSQL 16, Redis 7, Prometheus, Grafana), with `/metrics` and `/internal/*` blocked at the edge (`403`).

### 30-Second Judge Quick-Check

```bash
curl -s https://blinkut-flash.duckdns.org/health
curl -s "https://blinkut-flash.duckdns.org/api/stores?lat=19.1200&lng=72.8460"
curl -s https://blinkut-flash.duckdns.org/api/audit/invariants
curl -s -X POST https://blinkut-flash.duckdns.org/api/ops/ask \
  -H "Content-Type: application/json" \
  -d '{"question":"Are there any oversell violations or DLQ issues right now?"}'
```

---

## System Architecture

```mermaid
flowchart LR
    C["Client / Load Generator"] -->|"HTTPS / HTTP :8080 (X-Request-Id)"| GW["Nginx API Gateway (:80)"]
    GW -->|"GET /"| PORTAL["Live Judge & SRE Portal"]
    GW -->|"/api/eval/setup, /api/cart/*, /api/stores"| INV["inventory-service (:3001 x2)"]
    GW -->|"/api/checkout, /api/orders/*, /api/payments/*"| CHK["checkout-service (:3002)"]
    GW -->|"/api/catalog, /api/stores/:id/products, /api/queue/*, /docs"| CAT["catalog-service (:3003)"]
    GW -->|"/api/admin/*, /api/audit/*, /api/ops/*"| WRK["worker-service (:3004)"]
    GW -->|"/grafana/"| GRAF["Grafana (:3000)"]
    GW -.->|"/internal/*, /metrics -> 403 Forbidden"| BLK["Blocked at Edge"]

    CHK -->|"x-internal-token"| INV
    INV --> PG[("PostgreSQL 16 (:5432)")]
    CHK --> PG
    CAT --> PG
    WRK --> PG

    INV --> RD[("Redis 7 (:6379)")]
    CHK --> RD
    CAT --> RD
    WRK --> RD
    PROM["Prometheus (:9090)"] -->|"dns_sd_configs 5s"| INV
    PROM --> CHK
    PROM --> CAT
    PROM --> WRK
```

---

## Core Engineering Guarantees

- **Zero Overselling Under Contention:** Single-statement atomic PostgreSQL CTE (`UPDATE inventory ... WHERE available_qty >= $1` + `INSERT reservations` + `INSERT outbox_events`) backed by `CHECK (available_qty >= 0)` and `CHECK (reserved_qty >= 0)` constraints.
- **Overload Backpressure & Idempotency:** `DB_POOL_MAX_WAITING=1000` load shedding (`429` + `Retry-After: 1`) and `Idempotency-Key` protection on both `POST /api/cart/reserve` (`idx_reservations_user_idem`) and `POST /api/checkout` (`idempotency_keys` + `23505` rollback).
- **Linearized Saga & Refund Safety:** `POST /api/payments/webhook` verifies `X-Signature` over raw UTF-8 bytes, calls Inventory outside DB transactions, resolves timeout races via Inventory's `FOR UPDATE` lock, and emits a single `OrderRefundRequired` event (`WHERE refund_required = FALSE`) on late payments.
- **Transactional Outbox & Partitioned Streams:** `worker-service` relays `outbox_events` (`FOR UPDATE SKIP LOCKED`) via FNV-1a SKU partitioning across `events:p0`–`events:p7` (`MAXLEN ~ 100000`), feeding `cg-notifications` & `cg-catalog` (`processed_events` deduplication, `NOGROUP` self-healing, `events:dlq`).
- **CQRS Read Cache & Virtual Waiting Room:** `catalog-service` serves reads from `catalog_stock_view` + monotonic Lua Redis cache (`x-cache: HIT | MISS | BYPASS`) and supports per-product timed-batch admission (`queue:opened_at` + stateless HMAC `x-queue-token`).

---

## Differentiators

1. **Nearest-Store Fulfillment with Zero-Oversell Fallback (`POST /api/cart/reserve-nearest`, `GET /api/stores`):** Clamped Haversine distance ranking across 5 seeded Mumbai dark stores (`store-1`..`store-5`), locking only the winning store row per transaction and automatically spilling over to the next closest stocked store.
2. **Live Oversell Invariant Auditor (`GET /api/audit/invariants`, `GET /api/audit/history`):** Continuously checks non-negative stock, `inventory.reserved_qty` conservation against active `RESERVED` rows, CQRS drift, stale outbox/DLQ lag, and refund alerts—persisting snapshots to `inventory_audit_runs` and exporting `blinkut_oversell_violations` to Prometheus.
3. **Grounded AI Ops Copilot (`POST /api/ops/ask`), Time-Windowed Incident Diagnostics & MCP Stdio Server (`scripts/mcp-ops-server.js`):** Executes **6 read-only live diagnostic tools** (`get_live_invariants`, `get_store_inventory_summary`, `get_dlq_and_outbox_health`, `get_refund_alerts`, `diagnose_incident_window`, `get_restock_suggestions`) and synthesizes answers via Gemini Flash (`gemini-2.5-flash`) with deterministic fallback.
   - **Time-Windowed Incident Diagnostics:** Correlates PostgreSQL `incident_events` (`009_incident_events.sql`) with Prometheus `query_range` incident-vs-baseline comparisons (IST default parsing and strict `hasData: false` no-guessing rule).
   - **Real-IP Edge Rate Limiting:** `POST /api/ops/ask` is protected at Nginx by `limit_req` (`12 req/min`, burst `8`, verified live on EC2: `10 × 200 → 12 × 429`).
   - **MCP Stdio:** Connect via `node --env-file-if-exists=.env scripts/mcp-ops-server.js`.
4. **Read-Only Restock Suggestions (`GET /api/inventory/restock-suggestions`):** Computes per-store SKU `sales_per_hour` burn rate, `hours_of_cover`, urgency tiers (`CRITICAL` / `HIGH` / `OK`), and `recommended_restock_qty`.
5. **Automated Chaos Engineering (`npm run test:chaos`):** Runs `SIGKILL` against a live `inventory-service` replica mid-spike and against `worker-service` mid-checkout, verifying `0` oversells, zero lost outbox events, and `< 7s` self-recovery.

---

## Verified Benchmark & Chaos Proofs

### Load Benchmarks

| Environment | Workload | Throughput / Latency | Correctness & Cache |
| :--- | :--- | :--- | :--- |
| **Live EC2 HTTPS (`k6`, 150 VUs)** | `reserve_spike` + `catalog_browse` | `1,506` reqs (`237.4 RPS`), `p(95)=1.23s` | `100` reserved, `400` `409`, `0` `5xx`, `100%` cache hit (`500/500`), `1003/1003` checks, CQRS `available_qty === 0` |
| **Local Docker (`k6`, 150 VUs)** | `reserve_spike` + `catalog_browse` | `1,506` reqs (`1,051 RPS`), `p(95)=120.8ms` | `100` reserved, `400` `409`, `0` `5xx`, `100%` cache hit (`500/500`), `0` oversells |

### Live EC2 Chaos Recovery (`npm run test:chaos`)

| Scenario | Killed Container | Recovery Time | Oversells | Outbox Recovery | Audit Status |
| :--- | :--- | ---: | ---: | :--- | :--- |
| A: `inventory-service` `SIGKILL` | `f051b5da5b5c` | `6,836 ms` | `0` (`200=20, 409=20, dropped/5xx=0`) | N/A | `PASS` |
| B: `worker-service` `SIGKILL` | `80c35d48a0b9` | `6,471 ms` | `0` | `PASS` | `PASS` |

### Live EC2 Incident Copilot Proof (`https://blinkut-flash.duckdns.org/api/ops/ask`)

- **Question:** `"Why did errors spike around 10:44 IST?"`
- **Mode:** `gemini` | **Tool:** `diagnose_incident_window` | **Window:** `10:44 IST (±5m)` vs. `10:29–10:39 IST` baseline
- **Live Answer:** `"During the incident window around 10:44 IST, the error breakdown consisted of catalog-service (/api/catalog, status 400, avg 0.0045) and inventory-service (/api/cart/reserve, status 401, count 2). By comparison, the baseline window only recorded worker-service (/api/admin/dlq, status 401, avg 0.0043). Sample correlation IDs for this activity include inc-e2e-400-1798262092012, inc-e2e-401-1798262092012, inc-e2e-400-1798262015968, and inc-e2e-401-1798262015968."`

### E2E Verification Suites (6 Suites Passing Locally & Against `https://blinkut-flash.duckdns.org`)
- `npm run test:concurrency` — 100 concurrent reserves vs `stock=10` (`0` oversells)
- `npm run test:saga` — Reserve &rarr; checkout &rarr; signed webhook &rarr; outbox/Redis Streams &rarr; DLQ
- `npm run test:gateway` — Full gateway E2E, `/internal/*` `403`, waiting room, DLQ &amp; catalog replay
- `npm run test:nearest` — Nearest-store Haversine fallback, idempotency replay &amp; CQRS convergence
- `npm run test:audit` — Live invariant auditor, history, AI Ops Copilot &amp; MCP stdio `tools/list`
- `npm run test:incident` — Time-windowed incident diagnosis, empty-window honesty, restock suggestions &amp; ops rate limiting
- `npm run test:chaos` — Automated `SIGKILL` chaos &amp; crash-recovery verification

---

## Local Quick Start

1. Copy `.env.example` to `.env` if customizing values (all defaults work out of the box):
   ```bash
   cp .env.example .env
   ```
2. Boot the scaled stack (2&times; `inventory-service` + all 10 containers):
   ```bash
   docker compose up --build -d --scale inventory-service=2 --wait
   ```
3. Open the portal at `http://127.0.0.1:8080/`, Swagger UI at `http://127.0.0.1:8080/docs`, or Grafana at `http://127.0.0.1:8080/grafana/`.
4. Run any verification suite:
   ```bash
   npm run test:concurrency
   npm run test:nearest
   npm run test:audit
   npm run test:chaos
   ```

---

## Test Logins & Auth

- **Public & Read-Only Portal / Ops Tiers (No Login Required):** `GET /`, `/docs`, `/openapi.json`, `/api/stores`, `/api/catalog/*`, `/api/audit/invariants`, `/api/audit/history`, `/api/inventory/restock-suggestions`, and `POST /api/ops/ask` (rate-limited at Nginx).
- **Grafana (`GET /grafana/`):** Anonymous read-only **Viewer** access is enabled on the live deployment (`GF_AUTH_ANONYMOUS_ENABLED=true`, `GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer`).
- **Customer Endpoints (`POST /api/cart/reserve`, `/api/cart/reserve-nearest`, `/api/checkout`, `GET /api/orders/:id`, `/api/queue/*`):** Require `Authorization: Bearer <token>` (HS256 JWT signed with `JWT_SECRET`, plus `Idempotency-Key` on checkout and optional `Idempotency-Key` on reserve). On local/eval setups (`ENABLE_EVAL_HOOK=true`), `POST /api/eval/setup` mints user JWTs automatically, or you can mint a local test token for `user-1` using the `.env.example` default:
  ```bash
  node -e "import('jsonwebtoken').then(({default:jwt})=>console.log(jwt.sign({sub:'user-1'},'super_secret_dev_key_change_in_prod',{algorithm:'HS256',expiresIn:'2h'})))"
  ```
- **Internal & Admin Ops Endpoints (`GET /api/admin/dlq`, `POST /api/admin/dlq/replay`, `POST /api/admin/replay/catalog`):** Protected by `x-internal-token: <INTERNAL_SERVICE_SECRET>` (constant-time `timingSafeEqual`).

---

## Feature Status

| Capability | Status |
| :--- | :--- |
| Zero-Oversell Atomic CTE (`POST /api/cart/reserve`) | Implemented & Verified |
| `Idempotency-Key` Replay (`reserve`, `reserve-nearest`, `checkout`) | Implemented & Verified |
| `429` DB Pool Load Shedding (`DB_POOL_MAX_WAITING=1000`) | Implemented & Verified |
| Per-Product Timed-Batch Virtual Waiting Room | Implemented & Verified |
| Transactional Outbox &rarr; FNV-1a Redis Streams &rarr; CQRS Cache | Implemented & Verified |
| DLQ Inspection & Replay (`events:dlq`, `NOGROUP` self-healing) | Implemented & Verified |
| Haversine Nearest-Store Spillover (`POST /api/cart/reserve-nearest`) | Implemented & Verified |
| Live SQL Invariant Auditor (`GET /api/audit/invariants`, `history`) | Implemented & Verified |
| Velocity-Based Restock Suggestions (`GET /api/inventory/restock-suggestions`) | Implemented & Verified |
| Time-Windowed Gemini AI Ops Copilot + 6-Tool MCP Server | Implemented & Verified |
| Nginx Real-IP Rate Limiting on `POST /api/ops/ask` | Implemented & Verified |
| Automated `SIGKILL` Chaos Recovery (`npm run test:chaos`) | Implemented & Verified |
| GitHub Actions CI (`.github/workflows/ci.yml`) | Implemented & Verified |
| Live EC2 HTTPS Deployment (`https://blinkut-flash.duckdns.org`) | Implemented & Verified |

---

## AI Usage Log

- **Where AI Assisted:** Step-gated implementation planning, OpenAPI 3.0.3 scaffolding, `k6` and E2E test harness generation, static SRE portal HTML/CSS/JS, and documentation drafting.
- **Where Human Judgment & Deterministic Guardrails Overrode AI:**
  - Kept all inventory locking, checkout saga transitions, nearest-store spillover, and invariant conservation math 100% deterministic in PostgreSQL and Node.js.
  - Clamped `ASIN(SQRT(LEAST(1.0, ...)))` in Haversine SQL to prevent PostgreSQL `22003` floating-point range errors at exact store coordinates.
  - Added `COALESCE` to the `FULL OUTER JOIN` in `diagnostics.js` so zero-reservation drift rows never slip past `NULL <> 0`.
  - Scoped Grafana Panel 7 PromQL queries to `{service="worker-service"}` to eliminate duplicate stat tiles across scraped services.
  - Added Nginx real-IP `limit_req` rate limiting on `POST /api/ops/ask` (`12r/m`, burst `8`), a 5s Gemini timeout with deterministic SRE fallback, and a strict `hasData: false` no-guessing rule.
  - Verified every invariant across 6 E2E suites, live EC2 `k6` load testing, and automated `SIGKILL` chaos recovery.
