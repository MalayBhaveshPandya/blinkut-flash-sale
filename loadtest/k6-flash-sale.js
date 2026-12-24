import http from 'k6/http';
import { check, sleep } from 'k6';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const K6_STOCK = Number(__ENV.K6_STOCK || 100);
const K6_USERS = Number(__ENV.K6_USERS || 500);

const reserve200 = new Counter('reserve_200');
const reserve409 = new Counter('reserve_409');
const reserve429 = new Counter('reserve_429');
const reserve5xx = new Counter('reserve_5xx');
const reserveLatencyMs = new Trend('reserve_latency_ms');
const cacheHitRate = new Rate('cache_hit_rate');

export const options = {
  scenarios: {
    reserve_spike: {
      executor: 'shared-iterations',
      vus: 100,
      iterations: K6_USERS,
      exec: 'reserveSpike',
    },
    catalog_browse: {
      executor: 'shared-iterations',
      vus: 50,
      iterations: 500,
      exec: 'catalogBrowse',
    },
  },
  thresholds: {
    reserve_200: [`count==${K6_STOCK}`],
    reserve_409: [`count==${K6_USERS - K6_STOCK}`],
    reserve_5xx: ['count==0'],
    http_req_duration: ['p(95)<2000'],
  },
};

export function setup() {
  const runId = Date.now();
  const flashSku = `k6-flash-${runId}`;
  const browseSku = `k6-browse-${runId}`;

  const flashSetup = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: 'store-1',
      product_id: flashSku,
      stock: K6_STOCK,
      users: K6_USERS,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(flashSetup, { 'flash setup 200': (r) => r.status === 200 });

  const browseSetup = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: 'store-1',
      product_id: browseSku,
      stock: 50,
      users: 1,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(browseSetup, { 'browse setup 200': (r) => r.status === 200 });

  // Warm CQRS catalog projection for browseSku
  for (let i = 0; i < 15; i++) {
    const r = http.get(`${BASE_URL}/api/catalog/stores/store-1/products/${browseSku}`);
    if (r.status === 200) break;
    sleep(0.2);
  }

  return {
    flashSku,
    browseSku,
    users: flashSetup.json('users'),
  };
}

export function reserveSpike(data) {
  const idx = exec.scenario.iterationInTest;
  const user = data.users[idx];

  const res = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({
      store_id: 'store-1',
      product_id: data.flashSku,
      qty: 1,
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${user.token}`,
      },
    }
  );

  reserveLatencyMs.add(res.timings.duration);
  if (res.status === 200) reserve200.add(1);
  else if (res.status === 409) reserve409.add(1);
  else if (res.status === 429) reserve429.add(1);
  else if (res.status >= 500 || res.status === 0) reserve5xx.add(1);
}

export function catalogBrowse(data) {
  const listRes = http.get(`${BASE_URL}/api/stores/store-1/products?limit=20&offset=0`);
  check(listRes, { 'store list 200': (r) => r.status === 200 });

  const itemRes = http.get(`${BASE_URL}/api/catalog/stores/store-1/products/${data.browseSku}`);
  check(itemRes, { 'catalog item 200': (r) => r.status === 200 });
  const xCache = itemRes.headers['X-Cache'] || itemRes.headers['x-cache'];
  cacheHitRate.add(xCache === 'HIT');
}

export function teardown(data) {
  let availableQty = null;
  for (let i = 0; i < 15; i++) {
    const res = http.get(`${BASE_URL}/api/catalog/stores/store-1/products/${data.flashSku}`);
    if (res.status === 200) {
      const body = res.json();
      if (body.available_qty === 0) {
        availableQty = 0;
        break;
      }
      availableQty = body.available_qty;
    }
    sleep(0.2);
  }

  check(
    { availableQty },
    {
      'CQRS catalog converged to available_qty === 0 (zero oversells)': (v) => v.availableQty === 0,
    }
  );
}
