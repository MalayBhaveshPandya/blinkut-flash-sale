import { createHmac } from 'node:crypto';
import { execFileSync } from 'node:child_process';

const GATEWAY_URL = process.env.GATEWAY_URL || process.env.BASE_URL || 'http://127.0.0.1:8080';
const WEBHOOK_SECRET = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';

function dockerCompose(args) {
  return execFileSync('docker', ['compose', ...args], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

function getServiceContainers(service) {
  const out = dockerCompose(['ps', '-q', service]);
  return out
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter(Boolean);
}

function signWebhook(rawBody, secret = WEBHOOK_SECRET) {
  const t = Math.floor(Date.now() / 1000);
  const v1 = createHmac('sha256', secret).update(`${t}.`).update(rawBody).digest('hex');
  return `t=${t},v1=${v1}`;
}

async function waitForCondition(fn, timeoutMs = 15000, intervalMs = 300) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

async function main() {
  const summaryRows = [];

  try {
    // Ensure 2 healthy inventory-service replicas and healthy worker-service
    dockerCompose(['up', '-d', '--scale', 'inventory-service=2', '--wait']);

    // =========================================================================
    // Scenario A: inventory-service Replica SIGKILL During Concurrent Spike
    // =========================================================================
    const invContainers = getServiceContainers('inventory-service');
    if (invContainers.length < 2) {
      throw new Error(`Expected >= 2 inventory-service containers, found ${invContainers.length}`);
    }
    const victimInv = invContainers[0];
    const skuA = `prod-chaos-inv-${Date.now()}`;
    const STOCK_A = 20;
    const USERS_A = 40;

    console.log(`\n[Scenario A] Seeding ${skuA} (stock=${STOCK_A}, users=${USERS_A})...`);
    const setupA = await (
      await fetch(`${GATEWAY_URL}/api/eval/setup`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          store_id: 'store-1',
          product_id: skuA,
          stock: STOCK_A,
          users: USERS_A,
        }),
      })
    ).json();
    const usersA = setupA.users;
    const idemKeysA = usersA.map((_, i) => `chaos-a-${skuA}-${i}`);

    // Schedule SIGKILL 25ms after launching the 40-request spike
    const killTimer = setTimeout(() => {
      try {
        execFileSync('docker', ['kill', '--signal=SIGKILL', victimInv], { stdio: 'ignore' });
        console.log(`[Scenario A] Sent SIGKILL to inventory-service container ${victimInv.slice(0, 12)}`);
      } catch {}
    }, 25);

    const waveResults = await Promise.all(
      usersA.map(async (u, i) => {
        try {
          const res = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              Authorization: `Bearer ${u.token}`,
              'Idempotency-Key': idemKeysA[i],
            },
            body: JSON.stringify({ store_id: 'store-1', product_id: skuA, qty: 1 }),
          });
          return {
            idx: i,
            status: res.status,
            body: await res.json().catch(() => null),
          };
        } catch (err) {
          return { idx: i, status: 0, err: err.message };
        }
      })
    );
    clearTimeout(killTimer);

    const initialOk = waveResults.filter((r) => r.status === 200);
    const droppedOr5xx = waveResults.filter((r) => r.status === 0 || r.status >= 500);
    console.log(
      `[Scenario A] Initial wave: 200=${initialOk.length}, 409=${waveResults.filter((r) => r.status === 409).length}, dropped/5xx=${droppedOr5xx.length}`
    );

    if (initialOk.length < 1 || initialOk.length > STOCK_A) {
      throw new Error(`Scenario A invalid initial 200 count: ${initialOk.length}`);
    }

    // Retry any dropped/5xx requests with their exact Idempotency-Key
    const uniqueWinningReservations = new Set(initialOk.map((r) => r.body?.reservation_id));
    for (const dropped of droppedOr5xx) {
      const retryRes = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${usersA[dropped.idx].token}`,
          'Idempotency-Key': idemKeysA[dropped.idx],
        },
        body: JSON.stringify({ store_id: 'store-1', product_id: skuA, qty: 1 }),
      });
      const retryBody = await retryRes.json().catch(() => null);
      if (retryRes.status === 200 && retryBody?.reservation_id) {
        uniqueWinningReservations.add(retryBody.reservation_id);
      } else if (retryRes.status !== 409) {
        throw new Error(`Unexpected retry status ${retryRes.status}`);
      }
    }

    if (uniqueWinningReservations.size > STOCK_A) {
      throw new Error(`Scenario A oversell! unique=${uniqueWinningReservations.size} > ${STOCK_A}`);
    }

    // Verify idempotent replay on a winning key
    const sampleWin = initialOk[0];
    const replayRes = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${usersA[sampleWin.idx].token}`,
        'Idempotency-Key': idemKeysA[sampleWin.idx],
      },
      body: JSON.stringify({ store_id: 'store-1', product_id: skuA, qty: 1 }),
    });
    const replayBody = await replayRes.json();
    if (
      replayRes.status !== 200 ||
      replayRes.headers.get('x-idempotency-replayed') !== 'true' ||
      replayBody.reservation_id !== sampleWin.body.reservation_id
    ) {
      throw new Error(`Scenario A idempotent replay failed: ${replayRes.status}`);
    }

    const recStartA = performance.now();
    dockerCompose(['up', '-d', '--scale', 'inventory-service=2', '--wait']);
    const recMsA = Math.round(performance.now() - recStartA);

    const auditA = await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/audit/invariants`);
      if (!r.ok) return null;
      const body = await r.json();
      if (body.oversellViolations !== 0 || body.reservationDriftCount !== 0) {
        throw new Error(`Scenario A invariant violation: ${JSON.stringify(body)}`);
      }
      return body.status === 'PASS' ? body : null;
    }, 10000, 500);

    summaryRows.push({
      scenario: 'A: inventory-service SIGKILL',
      killedContainer: victimInv.slice(0, 12),
      recoveryMs: recMsA,
      oversells: 0,
      outboxRecovery: 'N/A',
      auditStatus: auditA.status,
    });

    // =========================================================================
    // Scenario B: worker-service Crash & Durable Outbox Recovery Mid-Checkout
    // =========================================================================
    const workerContainers = getServiceContainers('worker-service');
    if (workerContainers.length < 1) {
      throw new Error('Expected running worker-service container');
    }
    const victimWorker = workerContainers[0];
    const skuB = `prod-chaos-worker-${Date.now()}`;

    console.log(`\n[Scenario B] Seeding ${skuB} (stock=5) and killing worker-service ${victimWorker.slice(0, 12)}...`);
    const setupB = await (
      await fetch(`${GATEWAY_URL}/api/eval/setup`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ store_id: 'store-1', product_id: skuB, stock: 5, users: 1 }),
      })
    ).json();
    const userB = setupB.users[0];

    execFileSync('docker', ['kill', '--signal=SIGKILL', victimWorker], { stdio: 'ignore' });

    // Execute Reserve -> Checkout -> Signed Webhook while worker-service is dead
    const resB = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${userB.token}`,
        'Idempotency-Key': `chaos-b-res-${skuB}`,
      },
      body: JSON.stringify({ store_id: 'store-1', product_id: skuB, qty: 2 }),
    });
    const resBBody = await resB.json();
    if (resB.status !== 200) throw new Error(`Scenario B reserve failed: ${resB.status}`);

    const chkB = await fetch(`${GATEWAY_URL}/api/checkout`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${userB.token}`,
        'Idempotency-Key': `chaos-b-chk-${skuB}`,
      },
      body: JSON.stringify({ reservation_id: resBBody.reservation_id }),
    });
    const ordB = await chkB.json();
    if (chkB.status !== 201) throw new Error(`Scenario B checkout failed: ${chkB.status}`);

    const whPayload = JSON.stringify({
      event: 'payment.succeeded',
      order_id: ordB.id,
      payment_id: `pay_chaos_${Date.now()}`,
    });
    const whB = await fetch(`${GATEWAY_URL}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(whPayload) },
      body: whPayload,
    });
    if (whB.status !== 200) throw new Error(`Scenario B webhook failed: ${whB.status}`);

    const ordBGet = await (
      await fetch(`${GATEWAY_URL}/api/orders/${ordB.id}`, {
        headers: { Authorization: `Bearer ${userB.token}` },
      })
    ).json();
    if (ordBGet.status !== 'CONFIRMED') {
      throw new Error(`Expected CONFIRMED order while worker down, got ${ordBGet.status}`);
    }

    // Restart worker-service and measure recovery + CQRS outbox convergence
    const recStartB = performance.now();
    dockerCompose(['up', '-d', 'worker-service', '--wait']);
    const recMsB = Math.round(performance.now() - recStartB);

    await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/catalog/stores/store-1/products/${skuB}`);
      if (r.status !== 200) return null;
      const body = await r.json();
      return body.available_qty === 3 ? body : null;
    }, 15000, 300);

    const auditB = await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/audit/invariants`);
      if (!r.ok) return null;
      const body = await r.json();
      if (body.oversellViolations !== 0 || body.reservationDriftCount !== 0) {
        throw new Error(`Scenario B invariant violation: ${JSON.stringify(body)}`);
      }
      return body.status === 'PASS' && body.catalogDriftCount === 0 ? body : null;
    }, 10000, 500);

    summaryRows.push({
      scenario: 'B: worker-service SIGKILL',
      killedContainer: victimWorker.slice(0, 12),
      recoveryMs: recMsB,
      oversells: 0,
      outboxRecovery: 'PASS',
      auditStatus: auditB.status,
    });

    console.log('\n================ CHAOS RECOVERY SUMMARY ================');
    console.log('| Scenario | Killed Container | Recovery (ms) | Oversells | Outbox Recovery | Audit Status |');
    console.log('| :--- | :--- | ---: | ---: | :--- | :--- |');
    for (const row of summaryRows) {
      console.log(
        `| ${row.scenario} | ${row.killedContainer} | ${row.recoveryMs} | ${row.oversells} | ${row.outboxRecovery} | ${row.auditStatus} |`
      );
    }
    console.log('\nPASS: Automated Chaos Engineering & Crash-Recovery E2E passed!');
  } finally {
    try {
      dockerCompose(['up', '-d', '--scale', 'inventory-service=2', '--wait']);
    } catch (err) {
      console.error('Failed to restore Docker stack in finally:', err.message);
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
