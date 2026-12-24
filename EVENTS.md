# Blinkut Flash Sale — Domain Events & Stream Contracts

## 1. Transactional Outbox & Redis Streams Backbone

All state transitions commit domain events to PostgreSQL `outbox_events` inside the same ACID transaction as the business write. `worker-service` (`src/relay.js`) polls unpublished rows in batches of `100` (`ORDER BY id ASC LIMIT 100 FOR UPDATE SKIP LOCKED`), pipelines `XADD ... MAXLEN ~ 100000` to Redis Streams, and marks `published_at = NOW()` only after Redis acknowledges the batch.

### Stream Partitioning (Per-SKU Causal Ordering)
- **Partition Key:** `String(row.payload?.product_id || row.aggregate_id)`
- **Hash Function:** 32-bit FNV-1a unsigned modulo `STREAM_PARTITIONS` (default `8`)
- **Streams:** `events:p0` through `events:p7`
- Because both `INVENTORY` events (`aggregate_id = product_id`) and `ORDER` events (`payload.product_id`) carry `product_id`, every event for a given SKU lands in the same partition in strict causal order.

### Redis Streams Message Envelope

| Field | Type | Description |
| :--- | :--- | :--- |
| `event_id` | String | Monotonic `outbox_events.id` |
| `event_type` | String | Event name (e.g., `InventoryReserved`, `OrderConfirmed`) |
| `aggregate_type` | String | `INVENTORY` or `ORDER` |
| `aggregate_id` | String | `product_id` (for `INVENTORY`) or `order_id` (for `ORDER`) |
| `correlation_id` | String | Propagated `X-Request-Id` or worker sweeper ID |
| `payload` | JSON String | Event-specific JSON body |
| `created_at` | ISO-8601 String | Outbox creation timestamp |

---

## 2. Consumer Groups, Idempotency & DLQ

| Consumer Group | Service | Purpose |
| :--- | :--- | :--- |
| `cg-notifications` | `worker-service` | Logs structured notifications with `correlation_id` via `runWithCorrelation()` |
| `cg-catalog` | `catalog-service` | Projects `Inventory*` events into `catalog_stock_view` + Redis cache |

- **Deduplication:** Both consumers insert `(consumer_group, event_id)` into `processed_events` (`ON CONFLICT DO NOTHING`) inside a transaction before applying side effects.
- **Retries & `NOGROUP` Self-Healing:** Fresh `>` deliveries skip `XPENDING`. Reclaimed `XAUTOCLAIM` messages check `XPENDING` delivery counts; if `deliveries > WORKER_MAX_RETRIES` (default `3`), the message is moved to `events:dlq` and `XACK`ed. On `NOGROUP` errors, consumers recreate groups (`0 MKSTREAM`) after a `200ms` pause.
- **DLQ Envelope (`events:dlq`):** Adds `consumer_group`, `original_stream`, `original_message_id`, `error`, and `failed_at` alongside all original envelope fields for `/api/admin/dlq/replay`.

---

## 3. Emitted Event Catalog

### Inventory Events (`aggregate_type: "INVENTORY"`)

#### `InventorySeeded`
Emitted by `POST /api/eval/setup` when stock is initialized or reset.
```json
{
  "store_id": "store-1",
  "product_id": "prod-flash",
  "available_qty": 50,
  "version": 1
}
```

#### `InventoryReserved`
Emitted atomically by `POST /api/cart/reserve` CTE.
```json
{
  "store_id": "store-1",
  "product_id": "prod-flash",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "qty": 1,
  "available_qty": 49,
  "version": 2
}
```

#### `InventoryConfirmed`
Emitted by `POST /internal/reservations/:id/confirm` after payment succeeds.
```json
{
  "store_id": "store-1",
  "product_id": "prod-flash",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "qty": 1,
  "available_qty": 49,
  "version": 3
}
```

#### `InventoryReleased`
Emitted by `POST /internal/reservations/:id/release` on payment failure or order timeout.
```json
{
  "store_id": "store-1",
  "product_id": "prod-flash",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "qty": 1,
  "available_qty": 50,
  "version": 4
}
```

#### `InventoryExpired`
Emitted in aggregated per-SKU batches by `inventory-service` TTL sweeper.
```json
{
  "store_id": "store-1",
  "product_id": "prod-flash",
  "restored_qty": 2,
  "available_qty": 50,
  "version": 5
}
```

---

### Order Events (`aggregate_type: "ORDER"`)

#### `OrderCreated`
Emitted by `POST /api/checkout` when an order enters `PAYMENT_PENDING`.
```json
{
  "order_id": "3483a772-b0f3-4376-81b4-5507a0bcd2e7",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "user_id": "eval-user-1",
  "store_id": "store-1",
  "product_id": "prod-flash",
  "qty": 1,
  "payment_deadline": "2026-12-24T15:45:00.000Z"
}
```

#### `OrderConfirmed`
Emitted by `POST /api/payments/webhook` when payment succeeds and reservation confirms.
```json
{
  "order_id": "3483a772-b0f3-4376-81b4-5507a0bcd2e7",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "user_id": "eval-user-1",
  "store_id": "store-1",
  "product_id": "prod-flash",
  "qty": 1,
  "payment_id": "pay_mock_1234abcd"
}
```

#### `OrderFailed`
Emitted by `POST /api/payments/webhook` when payment fails.
```json
{
  "order_id": "3483a772-b0f3-4376-81b4-5507a0bcd2e7",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "user_id": "eval-user-1",
  "failure_reason": "PAYMENT_FAILED",
  "payment_id": "pay_mock_1234abcd"
}
```

#### `OrderCancelled`
Emitted by `checkout-service` timeout sweeper when `payment_deadline` elapses.
```json
{
  "order_id": "3483a772-b0f3-4376-81b4-5507a0bcd2e7",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "user_id": "eval-user-1",
  "store_id": "store-1",
  "product_id": "prod-flash",
  "qty": 1,
  "failure_reason": "PAYMENT_TIMEOUT"
}
```

#### `OrderRefundRequired`
Emitted once (`WHERE refund_required = FALSE`) by `POST /api/payments/webhook` when `payment.succeeded` arrives after order cancellation/failure or `RESERVATION_EXPIRED_BEFORE_PAYMENT`.
```json
{
  "order_id": "3483a772-b0f3-4376-81b4-5507a0bcd2e7",
  "reservation_id": "3e8f2fee-a7f0-4e78-9ff6-bf71da14dd29",
  "user_id": "eval-user-1",
  "store_id": "store-1",
  "product_id": "prod-flash",
  "payment_id": "pay_late_1234",
  "reason": "RESERVATION_EXPIRED_BEFORE_PAYMENT"
}
```
