import { createHmac } from 'node:crypto';
import { createDbPool, createRedisClient } from '@blinkut/shared';

const GATEWAY_URL = process.env.GATEWAY_URL || 'http://localhost:8080';
const WEBHOOK_SECRET = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const INTERNAL_SECRET = process.env.INTERNAL_SERVICE_SECRET || 'internal_service_secret_dev';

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
  const pool = createDbPool();
  const redis = createRedisClient();

  try {
    // 1. Gateway health + X-Request-Id echo
    console.log('1. Checking Nginx gateway health & X-Request-Id propagation...');
    const customReqId = `e2e-req-${Date.now()}`;
    const healthRes = await fetch(`${GATEWAY_URL}/health`, {
      headers: { 'X-Request-Id': customReqId },
    });
    const healthBody = await healthRes.json();
    if (
      healthRes.status !== 200 ||
      healthBody.service !== 'api-gateway' ||
      healthRes.headers.get('x-request-id') !== customReqId
    ) {
      throw new Error(`Gateway health check failed: ${healthRes.status} ${JSON.stringify(healthBody)}`);
    }

    // 2. Edge security: /internal/ blocked with 403
    const internalRes = await fetch(
      `${GATEWAY_URL}/internal/reservations/00000000-0000-0000-0000-000000000000`
    );
    if (internalRes.status !== 403) {
      throw new Error(`Expected 403 on /internal/ at Nginx, got ${internalRes.status}`);
    }

    // 3. Seed via gateway + verify CQRS catalog projection & MISS -> HIT
    const sku = `prod-gateway-e2e-${Date.now()}`;
    console.log(`2. Seeding store-1 / ${sku} with stock=5 via gateway...`);
    const setupRes = await fetch(`${GATEWAY_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ store_id: 'store-1', product_id: sku, stock: 5, users: 2 }),
    });
    if (!setupRes.ok) throw new Error(`Setup failed: ${setupRes.status}`);
    const { users } = await setupRes.json();
    const [u1] = users;

    await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${sku}`);
      if (r.status !== 200) return null;
      const body = await r.json();
      return body.available_qty === 5 ? body : null;
    });

    await redis.del(`catalog:stock:store-1:${sku}`);
    const missRes = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${sku}`);
    if (missRes.status !== 200 || missRes.headers.get('x-cache') !== 'MISS') {
      throw new Error(`Expected x-cache: MISS, got ${missRes.headers.get('x-cache')}`);
    }

    const hitRes = await fetch(`${GATEWAY_URL}/api/catalog?store_id=store-1&product_id=${sku}`);
    if (
      hitRes.status !== 200 ||
      hitRes.headers.get('x-cache') !== 'HIT' ||
      !hitRes.headers.get('x-ratelimit-limit')
    ) {
      throw new Error(`Expected x-cache: HIT + rate-limit headers`);
    }

    // 4. Reserve -> Checkout -> Signed Webhook -> Catalog convergence
    console.log('3. Running Reserve -> Checkout -> Webhook -> Catalog convergence...');
    const reserveRes = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${u1.token}` },
      body: JSON.stringify({ store_id: 'store-1', product_id: sku, qty: 2 }),
    });
    if (reserveRes.status !== 200 || !reserveRes.headers.get('x-ratelimit-limit')) {
      throw new Error(`Reserve failed: ${reserveRes.status}`);
    }
    const { reservation_id: reservationId } = await reserveRes.json();

    const checkoutRes = await fetch(`${GATEWAY_URL}/api/checkout`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${u1.token}`,
        'Idempotency-Key': `d3-k1-${Date.now()}`,
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });
    const order = await checkoutRes.json();
    if (checkoutRes.status !== 201 || !checkoutRes.headers.get('x-ratelimit-limit')) {
      throw new Error(`Checkout failed: ${checkoutRes.status}`);
    }

    const webhookBody = JSON.stringify({
      event: 'payment.succeeded',
      order_id: order.id,
      payment_id: 'pay_gateway_1',
    });
    const webhookRes = await fetch(`${GATEWAY_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(webhookBody) },
      body: webhookBody,
    });
    if (webhookRes.status !== 200) throw new Error(`Webhook failed: ${webhookRes.status}`);

    const orderGet = await (
      await fetch(`${GATEWAY_URL}/api/orders/${order.id}`, {
        headers: { Authorization: `Bearer ${u1.token}` },
      })
    ).json();
    if (orderGet.status !== 'CONFIRMED') {
      throw new Error(`Expected CONFIRMED order, got ${orderGet.status}`);
    }

    await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${sku}`);
      if (r.status !== 200) return null;
      const body = await r.json();
      return body.available_qty === 3 ? body : null;
    });

    // 5. Virtual Waiting Room
    console.log('4. Verifying Virtual Waiting Room (/api/queue/join & /status)...');
    const joinRes = await (
      await fetch(`${GATEWAY_URL}/api/queue/join`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${u1.token}` },
        body: JSON.stringify({ store_id: 'store-1', product_id: sku }),
      })
    ).json();
    if (!joinRes.admitted || !joinRes.queue_token) {
      throw new Error(`Queue join failed: ${JSON.stringify(joinRes)}`);
    }

    const statusRes = await (
      await fetch(`${GATEWAY_URL}/api/queue/status?store_id=store-1&product_id=${sku}`, {
        headers: { Authorization: `Bearer ${u1.token}` },
      })
    ).json();
    if (!statusRes.in_queue || !statusRes.admitted || !statusRes.queue_token) {
      throw new Error(`Queue status failed: ${JSON.stringify(statusRes)}`);
    }

    // 6. Clean DLQ Replay Round-Trip
    console.log('5. Verifying Admin DLQ inspect & replay...');
    const syntheticEventId = `dlq-replay-${Date.now()}`;
    const dlqMsgId = await redis.xadd(
      'events:dlq',
      '*',
      'consumer_group',
      'cg-notifications',
      'original_stream',
      'events:p0',
      'original_message_id',
      '0-0',
      'event_id',
      syntheticEventId,
      'event_type',
      'SyntheticReplayTest',
      'aggregate_type',
      'ORDER',
      'aggregate_id',
      order.id,
      'correlation_id',
      customReqId,
      'payload',
      JSON.stringify({ order_id: order.id, product_id: sku }),
      'error',
      'Transient error',
      'failed_at',
      new Date().toISOString()
    );

    const dlqList = await (
      await fetch(`${GATEWAY_URL}/api/admin/dlq?limit=20`, {
        headers: { 'x-internal-token': INTERNAL_SECRET },
      })
    ).json();
    if (!dlqList.entries.some((e) => e.message_id === dlqMsgId)) {
      throw new Error('Synthetic DLQ entry not visible in GET /api/admin/dlq');
    }

    const dlqReplay = await (
      await fetch(`${GATEWAY_URL}/api/admin/dlq/replay`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-internal-token': INTERNAL_SECRET },
        body: JSON.stringify({ message_ids: [dlqMsgId] }),
      })
    ).json();
    if (dlqReplay.replayed_count !== 1) {
      throw new Error(`Expected replayed_count=1, got ${JSON.stringify(dlqReplay)}`);
    }

    await waitForCondition(async () => {
      const r = await pool.query(
        `SELECT 1 FROM processed_events WHERE consumer_group = 'cg-notifications' AND event_id = $1`,
        [syntheticEventId]
      );
      return r.rowCount === 1;
    });

    // 7. Full CQRS Catalog Projection Rebuild
    console.log('6. Verifying full CQRS catalog rebuild (POST /api/admin/replay/catalog)...');
    const catReplayRes = await fetch(`${GATEWAY_URL}/api/admin/replay/catalog`, {
      method: 'POST',
      headers: { 'x-internal-token': INTERNAL_SECRET },
    });
    if (catReplayRes.status !== 200) {
      throw new Error(`Catalog replay failed: ${catReplayRes.status}`);
    }

    await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${sku}`);
      if (r.status !== 200) return null;
      const body = await r.json();
      return body.available_qty === 3 ? body : null;
    });

    console.log('PASS: Gateway Scale E2E through Nginx passed!');
  } finally {
    await redis.quit().catch(() => redis.disconnect());
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
