const GATEWAY_URL = process.env.GATEWAY_URL || process.env.BASE_URL || 'http://127.0.0.1:8080';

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
  const sku = `prod-nearest-${Date.now()}`;
  console.log(`1. Seeding ${sku} across store-1 (stock=5), store-2 (stock=5), store-3 (stock=0)...`);

  const setup1 = await (
    await fetch(`${GATEWAY_URL}/api/eval/setup`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ store_id: 'store-1', product_id: sku, stock: 5, users: 15 }),
    })
  ).json();

  await fetch(`${GATEWAY_URL}/api/eval/setup`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ store_id: 'store-2', product_id: sku, stock: 5, users: 1 }),
  });

  await fetch(`${GATEWAY_URL}/api/eval/setup`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ store_id: 'store-3', product_id: sku, stock: 0, users: 1 }),
  });

  const users = setup1.users;

  // Verify GET /api/stores?lat=19.1200&lng=72.8460 returns store-1 closest
  const storesRes = await fetch(`${GATEWAY_URL}/api/stores?lat=19.1200&lng=72.8460`);
  const storesBody = await storesRes.json();
  if (storesRes.status !== 200 || !storesBody.stores?.length || storesBody.stores[0].storeId !== 'store-1') {
    throw new Error(`Unexpected GET /api/stores response: ${JSON.stringify(storesBody)}`);
  }
  console.log(`2. GET /api/stores sorted by distance (closest=${storesBody.stores[0].storeId}, ${storesBody.stores[0].distanceKm}km): PASS`);

  // 3. Fire 15 concurrent POST /api/cart/reserve-nearest requests right next to store-1
  const idemKeys = users.map((_, i) => `nearest-${sku}-${i}`);
  const results = await Promise.all(
    users.map(async (u, i) => {
      const res = await fetch(`${GATEWAY_URL}/api/cart/reserve-nearest`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${u.token}`,
          'Idempotency-Key': idemKeys[i],
        },
        body: JSON.stringify({
          productId: sku,
          qty: 1,
          lat: 19.12,
          lng: 72.846,
        }),
      });
      return {
        idx: i,
        status: res.status,
        body: await res.json().catch(() => null),
      };
    })
  );

  const ok = results.filter((r) => r.status === 200);
  const conflicts = results.filter((r) => r.status === 409 && r.body?.code === 'NO_NEARBY_STOCK');
  const fiveXx = results.filter((r) => r.status >= 500 || r.status === 0);

  const fromStore1 = ok.filter((r) => r.body?.storeId === 'store-1');
  const fromStore2 = ok.filter((r) => r.body?.storeId === 'store-2');
  const fromStore3 = ok.filter((r) => r.body?.storeId === 'store-3');

  if (
    ok.length !== 10 ||
    conflicts.length !== 5 ||
    fiveXx.length !== 0 ||
    fromStore1.length !== 5 ||
    fromStore2.length !== 5 ||
    fromStore3.length !== 0 ||
    !fromStore1.every((r) => r.body.fallbackUsed === false) ||
    !fromStore2.every((r) => r.body.fallbackUsed === true)
  ) {
    throw new Error(
      `Nearest-store concurrency assertion failed: ok=${ok.length} conflicts=${conflicts.length} s1=${fromStore1.length} s2=${fromStore2.length} s3=${fromStore3.length}`
    );
  }
  console.log('3. 15 concurrent reserve-nearest -> 10x 200 (5 store-1 fallbackUsed=false, 5 store-2 fallbackUsed=true), 5x 409 NO_NEARBY_STOCK, 0x 5xx: PASS');

  // 4. Idempotency replay of a winning reservation
  const winner = ok[0];
  const replayRes = await fetch(`${GATEWAY_URL}/api/cart/reserve-nearest`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${users[winner.idx].token}`,
      'Idempotency-Key': idemKeys[winner.idx],
    },
    body: JSON.stringify({
      productId: sku,
      qty: 1,
      lat: 19.12,
      lng: 72.846,
    }),
  });
  const replayBody = await replayRes.json();
  if (
    replayRes.status !== 200 ||
    replayRes.headers.get('x-idempotency-replayed') !== 'true' ||
    replayBody.reservationId !== winner.body.reservationId ||
    !replayBody.storeName
  ) {
    throw new Error(`Idempotency replay failed: ${replayRes.status} ${JSON.stringify(replayBody)}`);
  }
  console.log('4. Idempotency replay returns 200 + x-idempotency-replayed: true + storeName: PASS');

  // 5. Faraway coordinate (Delhi) -> 409 NO_NEARBY_STOCK
  const farRes = await fetch(`${GATEWAY_URL}/api/cart/reserve-nearest`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${users[0].token}`,
    },
    body: JSON.stringify({
      productId: sku,
      qty: 1,
      lat: 28.6139,
      lng: 77.209,
    }),
  });
  const farBody = await farRes.json();
  if (farRes.status !== 409 || farBody.code !== 'NO_NEARBY_STOCK') {
    throw new Error(`Expected 409 NO_NEARBY_STOCK for Delhi, got ${farRes.status} ${JSON.stringify(farBody)}`);
  }
  console.log('5. Faraway coordinate (Delhi) -> 409 NO_NEARBY_STOCK: PASS');

  // 6. Verify store-1 and store-2 converge to 0 available stock in CQRS catalog view
  for (const storeId of ['store-1', 'store-2']) {
    await waitForCondition(async () => {
      const r = await fetch(`${GATEWAY_URL}/api/catalog/stores/${storeId}/products/${sku}`);
      if (r.status !== 200) return null;
      const body = await r.json();
      return body.available_qty === 0 ? body : null;
    });
  }
  console.log('6. CQRS catalog_stock_view converged to available_qty=0 for store-1 and store-2: PASS');
  console.log('PASS: Nearest-Store Fulfillment & Zero-Oversell Fallback E2E passed!');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
