import {
  getLiveInvariants,
  getStoreInventorySummary,
  getDlqAndOutboxHealth,
  getRefundAlerts,
  diagnoseIncidentWindow,
  getRestockSuggestions,
} from './diagnostics.js';

function selectTools(question) {
  const q = question.toLowerCase();
  const tools = new Set();

  if (
    /spike|error|5xx|4xx|latency|timeout|why did|incident|last\s+\d+|past\s+\d+|\b\d{1,2}:\d{2}\b/.test(
      q
    )
  ) {
    tools.add('diagnose_incident_window');
  }
  if (/restock|reorder|burn rate|running low|velocity|cover/.test(q)) {
    tools.add('get_restock_suggestions');
  }
  if (/oversell|invariant|drift|conserv|health|status|audit/.test(q)) {
    tools.add('get_live_invariants');
  }
  if (/store|inventory|stock|sku|warehouse|sold out|available/.test(q)) {
    tools.add('get_store_inventory_summary');
  }
  if (/dlq|dead|outbox|stream|lag|queue|backlog/.test(q)) {
    tools.add('get_dlq_and_outbox_health');
  }
  if (/refund|late|payment|webhook|charge/.test(q)) {
    tools.add('get_refund_alerts');
  }

  if (tools.size === 0) {
    tools.add('get_live_invariants');
    tools.add('get_store_inventory_summary');
    tools.add('get_dlq_and_outbox_health');
  }

  return [...tools];
}

function buildDeterministicAnswer(evidence) {
  const parts = [];
  if (evidence.diagnose_incident_window) {
    const inc = evidence.diagnose_incident_window;
    if (!inc.hasData) {
      parts.push(
        `No telemetry or error event data exists for window ${inc.window.startIso} to ${inc.window.endIso} (${inc.window.label}).`
      );
    } else {
      const topErrs = (inc.errorEventsSummary || [])
        .slice(0, 3)
        .map((e) => `${e.count}x HTTP ${e.statusCode} on ${e.service} ${e.route}`)
        .join(', ');
      const corr = (inc.sampleCorrelationIds || []).slice(0, 3).join(', ');
      parts.push(
        `Incident window (${inc.window.label}): ${inc.likelyCauseHint}` +
          (topErrs ? ` Errors: ${topErrs}.` : '') +
          (corr ? ` Sample correlationIds: ${corr}.` : '')
      );
    }
  }
  if (evidence.get_restock_suggestions) {
    const rs = evidence.get_restock_suggestions;
    const critical = rs.suggestions.filter((s) => s.urgency === 'CRITICAL');
    const high = rs.suggestions.filter((s) => s.urgency === 'HIGH');
    const top = rs.suggestions
      .slice(0, 3)
      .map(
        (s) =>
          `${s.store_id}/${s.product_id} (${s.urgency}, avail=${s.available_qty}, restock=${s.recommended_restock_qty})`
      )
      .join('; ');
    parts.push(
      `Restock summary (${rs.count} SKUs): ${critical.length} CRITICAL, ${high.length} HIGH.` +
        (top ? ` Top items: ${top}.` : '')
    );
  }
  if (evidence.get_live_invariants) {
    const inv = evidence.get_live_invariants;
    parts.push(
      `Invariants: ${inv.status} (oversellViolations=${inv.oversellViolations}, reservationDriftCount=${inv.reservationDriftCount}, catalogDriftCount=${inv.catalogDriftCount}).`
    );
  }
  if (evidence.get_store_inventory_summary) {
    const stores = evidence.get_store_inventory_summary.stores || [];
    const storeText = stores
      .map(
        (s) =>
          `${s.storeId} (${s.storeName}): ${s.skuCount} SKUs, ${s.totalAvailable} available, ${s.totalReserved} reserved, ${s.soldOutSkus} sold out`
      )
      .join('; ');
    parts.push(
      stores.length > 0
        ? `Stores (${stores.length}): ${storeText}.`
        : 'No store inventory records found.'
    );
  }
  if (evidence.get_dlq_and_outbox_health) {
    const h = evidence.get_dlq_and_outbox_health;
    parts.push(
      `Pipeline: unpublishedOutbox=${h.unpublishedOutboxCount}, staleOutbox=${h.staleOutboxCount}, dlqDepth=${h.dlqDepth}.`
    );
  }
  if (evidence.get_refund_alerts) {
    const r = evidence.get_refund_alerts;
    parts.push(`Refund alerts: ${r.count} order(s) require refund.`);
  }
  return parts.join(' ');
}

async function synthesizeWithGemini(question, evidence, logger) {
  const apiKey = process.env.GEMINI_API_KEY;
  if (!apiKey) return null;

  const model = process.env.GEMINI_MODEL || 'gemini-2.5-flash';
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${encodeURIComponent(apiKey)}`;

  const prompt = [
    'You are an SRE copilot for Blinkut Flash Sale.',
    'Answer the question concisely in 2-4 sentences using ONLY the live diagnostic JSON below.',
    'Never invent numbers, causes, or statuses.',
    'If diagnose_incident_window has hasData=false, explicitly state that no telemetry or error event data exists for that time window.',
    'When diagnose_incident_window hasData=true, cite the error breakdown, baseline comparison, and sample correlation IDs if present.',
    `Question: ${question}`,
    `Evidence JSON: ${JSON.stringify(evidence)}`,
  ].join('\n');

  try {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        contents: [{ parts: [{ text: prompt }] }],
      }),
      signal: AbortSignal.timeout(5000),
    });
    if (!res.ok) {
      logger?.warn({ status: res.status }, 'Gemini API returned non-200; using deterministic fallback');
      return null;
    }
    const data = await res.json();
    const text = data?.candidates?.[0]?.content?.parts?.[0]?.text?.trim();
    return text || null;
  } catch (err) {
    logger?.warn({ err }, 'Gemini API call failed; using deterministic fallback');
    return null;
  }
}

export async function askOpsCopilot({ pool, redis, question, logger }) {
  const toolsUsed = selectTools(question);
  const evidence = {};

  await Promise.all(
    toolsUsed.map(async (toolName) => {
      if (toolName === 'diagnose_incident_window') {
        evidence.diagnose_incident_window = await diagnoseIncidentWindow(pool, { question });
      } else if (toolName === 'get_restock_suggestions') {
        evidence.get_restock_suggestions = await getRestockSuggestions(pool);
      } else if (toolName === 'get_live_invariants') {
        evidence.get_live_invariants = await getLiveInvariants(pool, redis);
      } else if (toolName === 'get_store_inventory_summary') {
        evidence.get_store_inventory_summary = await getStoreInventorySummary(pool);
      } else if (toolName === 'get_dlq_and_outbox_health') {
        evidence.get_dlq_and_outbox_health = await getDlqAndOutboxHealth(pool, redis);
      } else if (toolName === 'get_refund_alerts') {
        evidence.get_refund_alerts = await getRefundAlerts(pool);
      }
    })
  );

  const geminiAnswer = await synthesizeWithGemini(question, evidence, logger);
  const mode = geminiAnswer ? 'gemini' : 'deterministic';
  const answer = geminiAnswer || buildDeterministicAnswer(evidence);

  const response = {
    question,
    answer,
    mode,
    toolsUsed,
    evidence,
    checkedAt: new Date().toISOString(),
  };

  if (evidence.diagnose_incident_window) {
    const inc = evidence.diagnose_incident_window;
    response.incident = {
      window: inc.window,
      hasData: inc.hasData,
      timeline: inc.timeline,
      likelyCause: inc.likelyCauseHint,
      sampleCorrelationIds: inc.sampleCorrelationIds,
    };
  }

  return response;
}
