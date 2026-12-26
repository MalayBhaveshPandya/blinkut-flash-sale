const GATEWAY_URL = process.env.GATEWAY_URL || process.env.BASE_URL || 'http://127.0.0.1:8080';

function getCurrentIstHHMM() {
  const istMs = Date.now() + 5.5 * 3600 * 1000;
  const d = new Date(istMs);
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  return `${hh}:${mm}`;
}

async function main() {
  // 1. Trigger controlled 400/401 errors with distinct X-Request-Id so incident_events records them
  const corrId1 = `inc-e2e-401-${Date.now()}`;
  const corrId2 = `inc-e2e-400-${Date.now()}`;

  const r401 = await fetch(`${GATEWAY_URL}/api/cart/reserve`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'x-request-id': corrId1 },
    body: JSON.stringify({ store_id: 'store-1', product_id: 'missing', qty: 1 }),
  });
  if (r401.status !== 401) throw new Error(`Expected 401, got ${r401.status}`);

  const r400 = await fetch(`${GATEWAY_URL}/api/catalog`, {
    headers: { 'x-request-id': corrId2 },
  });
  if (r400.status !== 400) throw new Error(`Expected 400, got ${r400.status}`);

  // Allow fire-and-forget setImmediate inserts to flush
  await new Promise((r) => setTimeout(r, 400));

  // 2. Ask Copilot about the current IST minute
  const hhmm = getCurrentIstHHMM();
  const askNowRes = await fetch(`${GATEWAY_URL}/api/ops/ask`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ question: `Why did errors spike at ${hhmm} IST?` }),
  });
  const askNow = await askNowRes.json();
  if (
    askNowRes.status !== 200 ||
    !askNow.toolsUsed?.includes('diagnose_incident_window') ||
    !askNow.incident?.hasData ||
    !Array.isArray(askNow.incident?.timeline) ||
    askNow.incident.timeline.length < 2 ||
    !askNow.incident.sampleCorrelationIds?.includes(corrId1) ||
    !askNow.evidence?.diagnose_incident_window?.metricsComparison
  ) {
    throw new Error(`Incident window ask failed: ${askNowRes.status} ${JSON.stringify(askNow)}`);
  }
  console.log(
    `1. Time-windowed incident diagnosis at ${hhmm} IST -> timeline=${askNow.incident.timeline.length}, corrId=${corrId1}: PASS`
  );

  // 3. Ask about an empty historical window (e.g., 12 hours ago) -> must honestly report hasData=false
  const emptyIstMs = Date.now() + 5.5 * 3600 * 1000 - 12 * 3600 * 1000;
  const emptyDate = new Date(emptyIstMs);
  const emptyHHMM = `${String(emptyDate.getUTCHours()).padStart(2, '0')}:${String(
    emptyDate.getUTCMinutes()
  ).padStart(2, '0')}`;

  const askEmptyRes = await fetch(`${GATEWAY_URL}/api/ops/ask`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ question: `Why did errors spike at ${emptyHHMM} IST?` }),
  });
  const askEmpty = await askEmptyRes.json();
  if (askEmptyRes.status !== 200 || askEmpty.incident?.hasData !== false) {
    throw new Error(`Expected hasData=false for empty window ${emptyHHMM}, got ${JSON.stringify(askEmpty)}`);
  }
  console.log(`2. Empty historical window (${emptyHHMM} IST) -> hasData=false (no guessing): PASS`);

  // 4. GET /api/inventory/restock-suggestions
  const restockRes = await fetch(`${GATEWAY_URL}/api/inventory/restock-suggestions?hours=24&targetCoverHours=24`);
  const restock = await restockRes.json();
  if (
    restockRes.status !== 200 ||
    !Array.isArray(restock.suggestions) ||
    restock.suggestions.length === 0 ||
    typeof restock.suggestions[0].sales_per_hour !== 'number' ||
    !['CRITICAL', 'HIGH', 'OK'].includes(restock.suggestions[0].urgency)
  ) {
    throw new Error(`Restock suggestions failed: ${restockRes.status} ${JSON.stringify(restock)}`);
  }
  console.log(`3. GET /api/inventory/restock-suggestions -> ${restock.count} SKUs analyzed: PASS`);

  // 5. Optional rate-limit burst verification (TEST_RATE_LIMIT=1)
  if (process.env.TEST_RATE_LIMIT === '1') {
    const burst = await Promise.all(
      Array.from({ length: 12 }, () =>
        fetch(`${GATEWAY_URL}/api/ops/ask`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ question: 'Which SKUs need urgent restock?' }),
        })
      )
    );
    const has429 = burst.some((r) => r.status === 429);
    if (!has429) {
      throw new Error('Expected at least one 429 on /api/ops/ask burst');
    }
    console.log('4. Nginx /api/ops/ask rate limit (429): PASS');
  }

  console.log('PASS: Incident Copilot & Restock Suggestions E2E passed!');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
