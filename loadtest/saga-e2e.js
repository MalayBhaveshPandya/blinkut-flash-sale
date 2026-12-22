import { createHmac } from 'node:crypto';
import { createDbPool, createRedisClient } from '@blinkut/shared';
import { getStreamName } from '../services/worker-service/src/relay.js';

const GATEWAY_URL = process.env.BASE_URL || process.env.GATEWAY_URL || 'http://localhost:8080';
const DATABASE_URL =
  process.env.DATABASE_URL || 'postgres://blinkut:blinkut_pass@localhost:5432/blinkut';
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';
const WEBHOOK_SECRET = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const STREAM_PARTITIONS = Number(process.env.STREAM_PARTITIONS || 8);

function signWebhook(rawBody, secret = WEBHOOK_SECRET) {
  const t = Math.floor(Date.now() / 1000);
  const v1 = createHmac('sha256', secret).update(`${t}.`).update(rawBody).digest('hex');
  return `t=${t},v1=${v1}`;
}

async function waitForCondition(fn, timeoutMs = 15000, intervalMs = 250) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

async function main() {
  const pool = createDbPool({ connectionString: DATABASE_URL });
  const redis = createRedisClient({ url: REDIS_URL });

  try {
    const sku = `prod-saga-e2e-${Date.now()}`;
    console.log(`1. Seeding store-1 / ${sku} with stock=2 and 3 users...`);
    const setupRes = await fetch(`${GATEWAY_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ store_id: 'store-1', product_id: sku, stock: 2, users: 3 }),
    });
    if (!setupRes.ok) throw new Error(`Setup failed: ${setupRes.status}`);
    const { users } = await setupRes.json();
    const [u1, u2, u3] = users;

    // 2. Reserve 2 units
    const res1 = (
      await (
        await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${u1.token}` },
          body: JSON.stringify({ store_id: 'store-1', product_id: sku, qty: 1 }),
        })
      ).json()
    ).reservation_id;

    const res2 = (
      await (
        await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${u2.token}` },
          body: JSON.stringify({ store_id: 'store-1', product_id: sku, qty: 1 }),
        })
      ).json()
    ).reservation_id;

    // 3. Checkout order 1 + idempotent duplicate checkout
    const idemKey1 = `e2e-k1-${Date.now()}`;
    const chk1Res = await fetch(`${GATEWAY_URL}/api/checkout`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${u1.token}`,
        'Idempotency-Key': idemKey1,
      },
      body: JSON.stringify({ reservation_id: res1 }),
    });
    const order1 = await chk1Res.json();
    if (chk1Res.status !== 201 || order1.status !== 'PAYMENT_PENDING') {
      throw new Error(`Order 1 checkout failed: ${chk1Res.status}`);
    }

    const chk1Dup = await fetch(`${GATEWAY_URL}/api/checkout`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${u1.token}`,
        'Idempotency-Key': idemKey1,
      },
      body: JSON.stringify({ reservation_id: res1 }),
    });
    const order1Dup = await chk1Dup.json();
    if (
      chk1Dup.status !== 201 ||
      chk1Dup.headers.get('x-idempotency-replayed') !== 'true' ||
      order1Dup.id !== order1.id
    ) {
      throw new Error('Duplicate checkout idempotency check failed');
    }

    // 4. Invalid webhook signature -> 401
    const badWebhook = await fetch(`${GATEWAY_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': 't=123,v1=0000' },
      body: JSON.stringify({ event: 'payment.succeeded', order_id: order1.id }),
    });
    if (badWebhook.status !== 401) {
      throw new Error(`Expected 401 for bad signature, got ${badWebhook.status}`);
    }

    // 5. Signed payment.succeeded + duplicate webhook -> CONFIRMED
    const okPayload = JSON.stringify({
      event: 'payment.succeeded',
      order_id: order1.id,
      payment_id: 'pay_e2e_1',
    });
    const okWebhook = await fetch(`${GATEWAY_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(okPayload) },
      body: okPayload,
    });
    if (okWebhook.status !== 200) throw new Error(`Webhook failed: ${okWebhook.status}`);

    const dupWebhook = await fetch(`${GATEWAY_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(okPayload) },
      body: okPayload,
    });
    const dupWebhookJson = await dupWebhook.json();
    if (dupWebhook.status !== 200 || !dupWebhookJson.idempotent) {
      throw new Error('Duplicate webhook idempotency check failed');
    }

    const order1Get = await (
      await fetch(`${GATEWAY_URL}/api/orders/${order1.id}`, {
        headers: { Authorization: `Bearer ${u1.token}` },
      })
    ).json();
    if (order1Get.status !== 'CONFIRMED') {
      throw new Error(`Expected order1 CONFIRMED, got ${order1Get.status}`);
    }

    // 6. Checkout order 2 + payment.failed compensates & restores stock
    const order2 = await (
      await fetch(`${GATEWAY_URL}/api/checkout`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${u2.token}`,
          'Idempotency-Key': `e2e-k2-${Date.now()}`,
        },
        body: JSON.stringify({ reservation_id: res2 }),
      })
    ).json();

    const failPayload = JSON.stringify({
      event: 'payment.failed',
      order_id: order2.id,
      payment_id: 'pay_e2e_2',
    });
    const failWebhook = await fetch(`${GATEWAY_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(failPayload) },
      body: failPayload,
    });
    if (failWebhook.status !== 200) throw new Error(`Fail webhook failed: ${failWebhook.status}`);

    const u3Reserve = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${u3.token}` },
      body: JSON.stringify({ store_id: 'store-1', product_id: sku, qty: 1 }),
    });
    if (u3Reserve.status !== 200) {
      throw new Error(`Expected restored stock for u3, got ${u3Reserve.status}`);
    }

    // 7. Verify outbox -> Redis Streams -> processed_events
    console.log('2. Verifying outbox relay -> Redis Streams -> cg-notifications...');
    const outboxRows = await waitForCondition(async () => {
      const r = await pool.query(
        `SELECT id FROM outbox_events
         WHERE aggregate_id = $1 AND published_at IS NOT NULL`,
        [order1.id]
      );
      return r.rowCount >= 2 ? r.rows : null;
    });

    await waitForCondition(async () => {
      const r = await pool.query(
        `SELECT event_id FROM processed_events
         WHERE consumer_group = 'cg-notifications' AND event_id = ANY($1::text[])`,
        [outboxRows.map((x) => String(x.id))]
      );
      return r.rowCount >= 2 ? r.rows : null;
    });

    const expectedStream = getStreamName(sku, STREAM_PARTITIONS);
    const streamLen = await redis.xlen(expectedStream);
    if (streamLen < 1) {
      throw new Error(`Expected messages in ${expectedStream}, got ${streamLen}`);
    }

    // 8. Verify DLQ routing after WORKER_MAX_RETRIES
    console.log('3. Verifying DLQ routing after max retries...');
    const poisonOrderId = `poison-${Date.now()}`;
    const dlqIns = await pool.query(
      `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
       VALUES ('ORDER', $1, 'NotificationTestFailure', $2::jsonb, $3)
       RETURNING id`,
      [
        poisonOrderId,
        JSON.stringify({ product_id: sku, reason: 'E2E simulated DLQ failure' }),
        `dlq-corr-${Date.now()}`,
      ]
    );
    const poisonEventId = String(dlqIns.rows[0].id);

    await waitForCondition(async () => {
      const entries = await redis.xrevrange('events:dlq', '+', '-', 'COUNT', 20);
      for (const [, fields] of entries) {
        const idx = fields.indexOf('event_id');
        if (idx !== -1 && fields[idx + 1] === poisonEventId) {
          return true;
        }
      }
      return false;
    }, 25000, 500);

    console.log('PASS: Checkout Saga + Outbox Relay + Redis Streams + DLQ E2E passed!');
  } finally {
    await redis.quit().catch(() => redis.disconnect());
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
