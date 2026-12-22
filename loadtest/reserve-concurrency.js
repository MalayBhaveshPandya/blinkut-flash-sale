const BASE_URL = process.env.BASE_URL || process.env.GATEWAY_URL || 'http://localhost:8080';
const STOCK = 10;
const CONCURRENT_USERS = 100;

async function main() {
  console.log(`1. Seeding store-1 / prod-flash with stock=${STOCK} and ${CONCURRENT_USERS} users...`);
  const setupRes = await fetch(`${BASE_URL}/api/eval/setup`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      store_id: 'store-1',
      product_id: 'prod-flash',
      stock: STOCK,
      users: CONCURRENT_USERS,
    }),
  });

  if (!setupRes.ok) {
    throw new Error(`Setup failed: ${setupRes.status} ${await setupRes.text()}`);
  }

  const { users } = await setupRes.json();

  console.log(`2. Firing ${CONCURRENT_USERS} concurrent POST /api/cart/reserve requests...`);
  const start = performance.now();

  const responses = await Promise.all(
    users.map(async (u) => {
      const res = await fetch(`${BASE_URL}/api/cart/reserve`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${u.token}`,
        },
        body: JSON.stringify({
          store_id: 'store-1',
          product_id: 'prod-flash',
          qty: 1,
        }),
      });
      return { status: res.status, body: await res.json().catch(() => null) };
    })
  );

  const elapsedMs = (performance.now() - start).toFixed(1);
  const counts = responses.reduce((acc, r) => {
    acc[r.status] = (acc[r.status] || 0) + 1;
    return acc;
  }, {});

  const succeeded = counts[200] || 0;
  const soldOut = counts[409] || 0;
  const errors = CONCURRENT_USERS - succeeded - soldOut;
  const oversell = Math.max(0, succeeded - STOCK);

  console.log({ elapsedMs, counts, oversell });

  if (succeeded !== STOCK || soldOut !== CONCURRENT_USERS - STOCK || errors !== 0) {
    console.error('FAIL: Concurrency assertion failed!');
    process.exit(1);
  }

  console.log('PASS: Exactly 10 reserved, 90 got 409 Conflict, 0 oversells.');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});