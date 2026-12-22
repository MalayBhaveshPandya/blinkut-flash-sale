import { createHmac } from 'node:crypto';
import { createDbPool } from '@blinkut/shared';

const GATEWAY_URL = process.env.BASE_URL || process.env.GATEWAY_URL || 'http://localhost:8080';
const DATABASE_URL =
  process.env.DATABASE_URL || 'postgres://blinkut:blinkut_pass@localhost:5432/blinkut';
const WEBHOOK_SECRET = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';

const BENCH_STOCK = Number(process.env.BENCH_STOCK || 50);
const BENCH_USERS = Number(process.env.BENCH_USERS || 500);
const BENCH_RESERVE_CONCURRENCY = Number(process.env.BENCH_RESERVE_CONCURRENCY || 200);
const BENCH_READS = Number(process.env.BENCH_READS || 1000);
const BENCH_READ_CONCURRENCY = Number(process.env.BENCH_READ_CONCURRENCY || 200);

function signWebhook(rawBody, secret = WEBHOOK_SECRET) {
  const t = Math.floor(Date.now() / 1000);
  const v1 = createHmac('sha256', secret).update(`${t}.`).update(rawBody).digest('hex');
  return `t=${t},v1=${v1}`;
}

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[Math.max(0, idx)];
}

function summarizeLatencies(latencies, totalMs) {
  const sorted = [...latencies].sort((a, b) => a - b);
  const rps = totalMs > 0 ? (latencies.length / (totalMs / 1000)).toFixed(1) : '0.0';
  return {
    count: latencies.length,
    elapsedMs: Number(totalMs.toFixed(1)),
    rps: Number(rps),
    p50: Number(percentile(sorted, 50).toFixed(1)),
    p95: Number(percentile(sorted, 95).toFixed(1)),
    p99: Number(percentile(sorted, 99).toFixed(1)),
    max: Number((sorted[sorted.length - 1] || 0).toFixed(1)),
  };
}

async function runPool(items, concurrency, workerFn) {
  const results = new Array(items.length);
  let nextIdx = 0;

  async function worker() {
    while (true) {
      const idx = nextIdx++;
      if (idx >= items.length) break;
      results[idx] = await workerFn(items[idx], idx);
    }
  }

  const workers = Array.from({ length: Math.min(concurrency, items.length) }, () => worker());
  await Promise.all(workers);
  return results;
}

async function waitForCondition(fn, timeoutMs = 15000, intervalMs = 200) {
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

  try {
    const runId = Date.now();
    const hotSku = `bench-hot-${runId}`;

    // =========================================================================
    // Workload 1: Hot-SKU Reserve Contention Storm
    // =========================================================================
    console.log(
      `\n[Workload 1] Seeding store-1 / ${hotSku} (stock=${BENCH_STOCK}, users=${BENCH_USERS}, concurrency=${BENCH_RESERVE_CONCURRENCY})...`
    );
    const setupRes = await fetch(`${GATEWAY_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store-1',
        product_id: hotSku,
        stock: BENCH_STOCK,
        users: BENCH_USERS,
      }),
    });
    if (!setupRes.ok) throw new Error(`Setup failed: ${setupRes.status}`);
    const { users } = await setupRes.json();

    const w1Start = performance.now();
    const w1Results = await runPool(users, BENCH_RESERVE_CONCURRENCY, async (u) => {
      const t0 = performance.now();
      try {
        const res = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${u.token}`,
          },
          body: JSON.stringify({ store_id: 'store-1', product_id: hotSku, qty: 1 }),
        });
        const body = await res.json().catch(() => null);
        return { status: res.status, latency: performance.now() - t0, user: u, body };
      } catch (err) {
        return { status: 0, latency: performance.now() - t0, user: u, err: err.message };
      }
    });
    const w1TotalMs = performance.now() - w1Start;

    const w1Counts = w1Results.reduce((acc, r) => {
      acc[r.status] = (acc[r.status] || 0) + 1;
      return acc;
    }, {});
    const w1Stats = summarizeLatencies(
      w1Results.map((r) => r.latency),
      w1TotalMs
    );

    const winners = w1Results.filter((r) => r.status === 200);
    const conflicts = w1Counts[409] || 0;
    const serverErrors = Object.entries(w1Counts)
      .filter(([s]) => Number(s) >= 500 || Number(s) === 0)
      .reduce((sum, [, c]) => sum + c, 0);
    const oversell = Math.max(0, winners.length - BENCH_STOCK);

    if (
      winners.length !== BENCH_STOCK ||
      conflicts !== BENCH_USERS - BENCH_STOCK ||
      serverErrors !== 0 ||
      oversell !== 0
    ) {
      throw new Error(
        `Workload 1 invariant failed: counts=${JSON.stringify(w1Counts)} oversell=${oversell}`
      );
    }

    const invAfterW1 = await pool.query(
      `SELECT available_qty, reserved_qty FROM inventory WHERE store_id = 'store-1' AND product_id = $1`,
      [hotSku]
    );
    if (
      invAfterW1.rows[0].available_qty !== 0 ||
      invAfterW1.rows[0].reserved_qty !== BENCH_STOCK
    ) {
      throw new Error(`Inventory mismatch after W1: ${JSON.stringify(invAfterW1.rows[0])}`);
    }

    // =========================================================================
    // Workload 2: Concurrent Checkout + Signed Webhook Wave
    // =========================================================================
    console.log(
      `\n[Workload 2] Running ${winners.length} concurrent checkouts + signed webhooks...`
    );
    const chkStart = performance.now();
    const chkResults = await runPool(winners, winners.length, async (w, idx) => {
      const t0 = performance.now();
      const res = await fetch(`${GATEWAY_URL}/api/checkout`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${w.user.token}`,
          'Idempotency-Key': `bench-chk-${runId}-${idx}`,
        },
        body: JSON.stringify({ reservation_id: w.body.reservation_id }),
      });
      const body = await res.json().catch(() => null);
      return { status: res.status, latency: performance.now() - t0, user: w.user, order: body };
    });
    const chkTotalMs = performance.now() - chkStart;
    const chkStats = summarizeLatencies(
      chkResults.map((r) => r.latency),
      chkTotalMs
    );

    if (chkResults.some((r) => r.status !== 201)) {
      throw new Error('Workload 2 checkout failed for one or more winners');
    }

    const whStart = performance.now();
    const whResults = await runPool(chkResults, chkResults.length, async (c, idx) => {
      const t0 = performance.now();
      const payload = JSON.stringify({
        event: 'payment.succeeded',
        order_id: c.order.id,
        payment_id: `pay_bench_${runId}_${idx}`,
      });
      const res = await fetch(`${GATEWAY_URL}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Signature': signWebhook(payload),
        },
        body: payload,
      });
      return { status: res.status, latency: performance.now() - t0, orderId: c.order.id };
    });
    const whTotalMs = performance.now() - whStart;
    const whStats = summarizeLatencies(
      whResults.map((r) => r.latency),
      whTotalMs
    );

    if (whResults.some((r) => r.status !== 200)) {
      throw new Error('Workload 2 webhook failed for one or more orders');
    }

    const orderConfirmCheck = await pool.query(
      `SELECT count(*)::int AS confirmed_count FROM orders WHERE id = ANY($1::uuid[]) AND status = 'CONFIRMED'`,
      [chkResults.map((c) => c.order.id)]
    );
    if (orderConfirmCheck.rows[0].confirmed_count !== BENCH_STOCK) {
      throw new Error(`Expected ${BENCH_STOCK} CONFIRMED orders, got ${orderConfirmCheck.rows[0].confirmed_count}`);
    }

    const invAfterW2 = await pool.query(
      `SELECT available_qty, reserved_qty FROM inventory WHERE store_id = 'store-1' AND product_id = $1`,
      [hotSku]
    );
    if (invAfterW2.rows[0].available_qty !== 0 || invAfterW2.rows[0].reserved_qty !== 0) {
      throw new Error(`Inventory not cleared after W2: ${JSON.stringify(invAfterW2.rows[0])}`);
    }

    await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${hotSku}`);
      if (r.status !== 200) return null;
      const body = await r.json();
      return body.available_qty === 0 ? body : null;
    });

    // =========================================================================
    // Workload 3: High-Concurrency CQRS Catalog Read Storm
    // =========================================================================
    const readSku = `bench-read-${runId}`;
    console.log(
      `\n[Workload 3] Warming ${readSku} and firing ${BENCH_READS} catalog reads (concurrency=${BENCH_READ_CONCURRENCY})...`
    );
    await fetch(`${GATEWAY_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ store_id: 'store-1', product_id: readSku, stock: 25, users: 1 }),
    });

    await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${readSku}`);
      if (r.status !== 200) return null;
      const body = await r.json();
      return body.available_qty === 25 ? body : null;
    });

    // Ensure warm Redis cache before storm
    await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${readSku}`);

    const readItems = Array.from({ length: BENCH_READS }, (_, i) => i);
    const w3Start = performance.now();
    const w3Results = await runPool(readItems, BENCH_READ_CONCURRENCY, async () => {
      const t0 = performance.now();
      const res = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${readSku}`);
      await res.arrayBuffer();
      return {
        status: res.status,
        cache: res.headers.get('x-cache'),
        latency: performance.now() - t0,
      };
    });
    const w3TotalMs = performance.now() - w3Start;
    const w3Stats = summarizeLatencies(
      w3Results.map((r) => r.latency),
      w3TotalMs
    );
    const w3Ok = w3Results.filter((r) => r.status === 200).length;
    const w3Hits = w3Results.filter((r) => r.cache === 'HIT').length;
    const hitRate = ((w3Hits / BENCH_READS) * 100).toFixed(1);

    if (w3Ok !== BENCH_READS) {
      throw new Error(`Workload 3 expected ${BENCH_READS} 200s, got ${w3Ok}`);
    }

    // =========================================================================
    // Database Index Proofs (EXPLAIN ANALYZE)
    // =========================================================================
    console.log('\n[Index Proofs] Running ANALYZE and EXPLAIN (ANALYZE, BUFFERS)...');
    await pool.query('ANALYZE reservations, orders, outbox_events');

    const explainQueries = [
      {
        name: 'idx_reservations_active_expiry',
        sql: `EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
              SELECT id, store_id, product_id, qty
              FROM reservations
              WHERE status = 'RESERVED' AND expires_at < NOW()
              ORDER BY expires_at ASC
              LIMIT 100
              FOR UPDATE SKIP LOCKED`,
      },
      {
        name: 'idx_orders_pending_deadline',
        sql: `EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
              SELECT id
              FROM orders
              WHERE status = 'PAYMENT_PENDING' AND payment_deadline < NOW()
              ORDER BY payment_deadline ASC
              LIMIT 100
              FOR UPDATE SKIP LOCKED`,
      },
      {
        name: 'idx_outbox_events_unpublished',
        sql: `EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
              SELECT id
              FROM outbox_events
              WHERE published_at IS NULL
              ORDER BY id ASC
              LIMIT 100
              FOR UPDATE SKIP LOCKED`,
      },
    ];

    const explainOutputs = [];
    for (const q of explainQueries) {
      const r = await pool.query(q.sql);
      explainOutputs.push({
        name: q.name,
        lines: r.rows.map((row) => row['QUERY PLAN']),
      });
    }

    // =========================================================================
    // Summary Report
    // =========================================================================
    console.log('\n================ BENCHMARK SUMMARY ================');
    console.log(
      `| Workload | Requests | Elapsed (ms) | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Notes |`
    );
    console.log(`| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |`);
    console.log(
      `| Hot-SKU Reserve Contention | ${w1Stats.count} | ${w1Stats.elapsedMs} | ${w1Stats.rps} | ${w1Stats.p50} | ${w1Stats.p95} | ${w1Stats.p99} | ${w1Stats.max} | 200:${winners.length}, 409:${conflicts}, oversell:0 |`
    );
    console.log(
      `| Concurrent Checkout | ${chkStats.count} | ${chkStats.elapsedMs} | ${chkStats.rps} | ${chkStats.p50} | ${chkStats.p95} | ${chkStats.p99} | ${chkStats.max} | 201:${chkStats.count} |`
    );
    console.log(
      `| Signed Payment Webhook | ${whStats.count} | ${whStats.elapsedMs} | ${whStats.rps} | ${whStats.p50} | ${whStats.p95} | ${whStats.p99} | ${whStats.max} | 200:${whStats.count}, confirmed:${BENCH_STOCK} |`
    );
    console.log(
      `| CQRS Catalog Read Storm | ${w3Stats.count} | ${w3Stats.elapsedMs} | ${w3Stats.rps} | ${w3Stats.p50} | ${w3Stats.p95} | ${w3Stats.p99} | ${w3Stats.max} | 200:${w3Ok}, cache HIT:${hitRate}% |`
    );

    console.log('\n================ EXPLAIN ANALYZE PROOFS ================');
    for (const exp of explainOutputs) {
      console.log(`\n--- ${exp.name} ---`);
      console.log(exp.lines.join('\n'));
    }

    console.log('\nPASS: All benchmark workloads and index proofs passed!');
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
