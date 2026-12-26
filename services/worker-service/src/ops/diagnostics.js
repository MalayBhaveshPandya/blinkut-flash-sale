const DLQ_STREAM = 'events:dlq';
const IST_OFFSET_MS = 5.5 * 3600 * 1000;

export function parseIncidentTimeWindow(question = '', now = new Date()) {
  const q = String(question || '');
  const nowMs = now.getTime();

  // 1. Relative duration e.g. "last 10 minutes", "past 2 hours"
  const relMatch = q.match(/(?:last|past)\s+(\d+)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours)\b/i);
  if (relMatch) {
    const amount = Math.min(Math.max(Number(relMatch[1]), 1), 1440);
    const unit = relMatch[2].toLowerCase();
    const deltaMs = unit.startsWith('h') ? amount * 3600_000 : amount * 60_000;
    return {
      startIso: new Date(nowMs - deltaMs).toISOString(),
      endIso: new Date(nowMs).toISOString(),
      baselineStartIso: new Date(nowMs - 2 * deltaMs).toISOString(),
      baselineEndIso: new Date(nowMs - deltaMs).toISOString(),
      label: `last ${amount}${unit.startsWith('h') ? 'h' : 'm'}`,
    };
  }

  // 2. Explicit clock time e.g. "20:03", "20:03 IST", "8:03 PM", "at 14:30"
  const timeMatch = q.match(/(?:at\s+)?(\d{1,2}):(\d{2})(?:\s*(am|pm))?(?:\s*(ist|utc))?/i);
  if (timeMatch) {
    let hour = Number(timeMatch[1]);
    const minute = Number(timeMatch[2]);
    const ampm = timeMatch[3]?.toLowerCase();
    const tz = timeMatch[4]?.toLowerCase() || 'ist';

    if (ampm === 'pm' && hour < 12) hour += 12;
    if (ampm === 'am' && hour === 12) hour = 0;

    if (hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59) {
      const offsetMs = tz === 'utc' ? 0 : IST_OFFSET_MS;
      const localNow = new Date(nowMs + offsetMs);
      let targetMs =
        Date.UTC(
          localNow.getUTCFullYear(),
          localNow.getUTCMonth(),
          localNow.getUTCDate(),
          hour,
          minute,
          0,
          0
        ) - offsetMs;

      // If parsed clock time is > 5 min in the future today, interpret as yesterday
      if (targetMs - nowMs > 5 * 60_000) {
        targetMs -= 24 * 3600_000;
      }

      return {
        startIso: new Date(targetMs - 5 * 60_000).toISOString(),
        endIso: new Date(targetMs + 5 * 60_000).toISOString(),
        baselineStartIso: new Date(targetMs - 15 * 60_000).toISOString(),
        baselineEndIso: new Date(targetMs - 5 * 60_000).toISOString(),
        label: `${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')} ${tz.toUpperCase()} (±5m)`,
      };
    }
  }

  // 3. Default 10-minute window
  const defaultMs = 10 * 60_000;
  return {
    startIso: new Date(nowMs - defaultMs).toISOString(),
    endIso: new Date(nowMs).toISOString(),
    baselineStartIso: new Date(nowMs - 2 * defaultMs).toISOString(),
    baselineEndIso: new Date(nowMs - defaultMs).toISOString(),
    label: 'last 10m',
  };
}

async function queryPromRange(promUrl, query, startIso, endIso, stepSec = 30) {
  try {
    const url = new URL(`${promUrl}/api/v1/query_range`);
    url.searchParams.set('query', query);
    url.searchParams.set('start', String(Math.floor(Date.parse(startIso) / 1000)));
    url.searchParams.set('end', String(Math.floor(Date.parse(endIso) / 1000)));
    url.searchParams.set('step', `${stepSec}s`);

    const res = await fetch(url, { signal: AbortSignal.timeout(3000) });
    if (!res.ok) return [];
    const data = await res.json();
    return data?.data?.result || [];
  } catch {
    return [];
  }
}

function summarizeSeries(seriesList, labelKeys = []) {
  return seriesList.map((s) => {
    const vals = (s.values || []).map(([, v]) => Number(v)).filter((n) => Number.isFinite(n));
    const max = vals.length ? Number(Math.max(...vals).toFixed(4)) : 0;
    const avg = vals.length
      ? Number((vals.reduce((a, b) => a + b, 0) / vals.length).toFixed(4))
      : 0;
    const labels = {};
    for (const k of labelKeys) {
      if (s.metric?.[k]) labels[k] = s.metric[k];
    }
    return { ...labels, avg, max, samples: vals.length };
  });
}

export async function diagnoseIncidentWindow(pool, { question = '', startIso, endIso } = {}) {
  const parsed = parseIncidentTimeWindow(question);
  const winStart = startIso || parsed.startIso;
  const winEnd = endIso || parsed.endIso;
  const baseStart = parsed.baselineStartIso;
  const baseEnd = parsed.baselineEndIso;
  const promUrl = process.env.PROMETHEUS_URL || 'http://prometheus:9090';

  const queries = {
    rps: 'sum by (service) (rate(http_requests_total[1m]))',
    errors: 'sum by (service, route, status_code) (rate(http_requests_total{status_code=~"4..|5.."}[1m]))',
    p95LatencySec: 'histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[1m])))',
    dbPoolWaiting: 'sum by (service) (db_pool_waiting_count)',
    outboxUnpublished: 'outbox_unpublished_events{service="worker-service"}',
    dlqDepth: 'dlq_messages_total{service="worker-service"}',
  };

  const [
    rpsWin,
    rpsBase,
    errWin,
    errBase,
    latWin,
    latBase,
    poolWin,
    outboxWin,
    dlqWin,
    groupedErrRes,
    timelineRes,
  ] = await Promise.all([
    queryPromRange(promUrl, queries.rps, winStart, winEnd),
    queryPromRange(promUrl, queries.rps, baseStart, baseEnd),
    queryPromRange(promUrl, queries.errors, winStart, winEnd),
    queryPromRange(promUrl, queries.errors, baseStart, baseEnd),
    queryPromRange(promUrl, queries.p95LatencySec, winStart, winEnd),
    queryPromRange(promUrl, queries.p95LatencySec, baseStart, baseEnd),
    queryPromRange(promUrl, queries.dbPoolWaiting, winStart, winEnd),
    queryPromRange(promUrl, queries.outboxUnpublished, winStart, winEnd),
    queryPromRange(promUrl, queries.dlqDepth, winStart, winEnd),
    pool.query(
      `SELECT service, route, status_code AS "statusCode", COUNT(*)::int AS count
       FROM incident_events
       WHERE occurred_at >= $1::timestamptz AND occurred_at <= $2::timestamptz
       GROUP BY service, route, status_code
       ORDER BY count DESC, status_code DESC
       LIMIT 20`,
      [winStart, winEnd]
    ),
    pool.query(
      `SELECT occurred_at AS "occurredAt",
              service,
              route,
              method,
              status_code AS "statusCode",
              correlation_id AS "correlationId",
              message
       FROM incident_events
       WHERE occurred_at >= $1::timestamptz AND occurred_at <= $2::timestamptz
       ORDER BY occurred_at DESC
       LIMIT 15`,
      [winStart, winEnd]
    ),
  ]);

  const metricsComparison = {
    rps: {
      incident: summarizeSeries(rpsWin, ['service']),
      baseline: summarizeSeries(rpsBase, ['service']),
    },
    errorRates: {
      incident: summarizeSeries(errWin, ['service', 'route', 'status_code']).filter((x) => x.max > 0),
      baseline: summarizeSeries(errBase, ['service', 'route', 'status_code']).filter((x) => x.max > 0),
    },
    p95LatencySec: {
      incident: summarizeSeries(latWin, []),
      baseline: summarizeSeries(latBase, []),
    },
    dbPoolWaiting: summarizeSeries(poolWin, ['service']),
    outboxUnpublished: summarizeSeries(outboxWin, []),
    dlqDepth: summarizeSeries(dlqWin, []),
  };

  const errorEventsSummary = groupedErrRes.rows;
  const timeline = [...timelineRes.rows].reverse();
  const sampleCorrelationIds = [
    ...new Set(timelineRes.rows.map((t) => t.correlationId).filter(Boolean)),
  ].slice(0, 10);

  const hasPromSignal =
    metricsComparison.rps.incident.some((s) => s.max > 0) ||
    metricsComparison.errorRates.incident.length > 0;
  const hasData = hasPromSignal || errorEventsSummary.length > 0;

  let likelyCauseHint = 'No telemetry or error event data recorded in this time window.';
  if (hasData) {
    if (errorEventsSummary.length > 0) {
      const top = errorEventsSummary[0];
      likelyCauseHint = `Top error cluster: ${top.count}x HTTP ${top.statusCode} on ${top.service} ${top.route}.`;
    } else if (metricsComparison.errorRates.incident.length > 0) {
      const topM = metricsComparison.errorRates.incident[0];
      likelyCauseHint = `Prometheus error rate elevated on ${topM.service || 'service'} ${topM.route || ''} (${topM.status_code || '4xx/5xx'}).`;
    } else {
      likelyCauseHint = 'Traffic observed in Prometheus with zero recorded 4xx/5xx incident events.';
    }
  }

  return {
    window: { startIso: winStart, endIso: winEnd, label: parsed.label },
    baselineWindow: { startIso: baseStart, endIso: baseEnd },
    hasData,
    metricsComparison,
    errorEventsSummary,
    timeline,
    sampleCorrelationIds,
    likelyCauseHint,
  };
}

export async function getRestockSuggestions(
  pool,
  { hours = 24, targetCoverHours = 24, storeId = null } = {}
) {
  const safeHours = Math.min(Math.max(Number(hours || 24), 1), 720);
  const safeCover = Math.min(Math.max(Number(targetCoverHours || 24), 1), 720);

  const res = await pool.query(
    `WITH demand AS (
       SELECT store_id,
              product_id,
              COALESCE(SUM(qty), 0)::int AS recent_units
       FROM reservations
       WHERE status IN ('RESERVED', 'CONFIRMED')
         AND created_at >= NOW() - make_interval(hours => $1::int)
       GROUP BY store_id, product_id
     )
     SELECT i.store_id,
            COALESCE(s.name, i.store_id) AS store_name,
            i.product_id,
            i.available_qty,
            COALESCE(d.recent_units, 0)::int AS recent_units
     FROM inventory i
     LEFT JOIN stores s ON s.store_id = i.store_id
     LEFT JOIN demand d ON d.store_id = i.store_id AND d.product_id = i.product_id
     WHERE ($2::text IS NULL OR i.store_id = $2::text)
     ORDER BY i.store_id ASC, i.product_id ASC`,
    [safeHours, storeId]
  );

  const urgencyRank = { CRITICAL: 0, HIGH: 1, OK: 2 };
  const suggestions = res.rows.map((row) => {
    const salesPerHour = Number((row.recent_units / safeHours).toFixed(3));
    const hoursOfCover =
      salesPerHour > 0
        ? Number((row.available_qty / salesPerHour).toFixed(2))
        : row.available_qty === 0
          ? 0
          : null;

    let urgency = 'OK';
    if (row.available_qty === 0 || (hoursOfCover !== null && hoursOfCover < 4)) {
      urgency = 'CRITICAL';
    } else if (hoursOfCover !== null && hoursOfCover < 12) {
      urgency = 'HIGH';
    }

    const recommendedRestockQty =
      salesPerHour > 0
        ? Math.max(0, Math.ceil(salesPerHour * safeCover - row.available_qty))
        : row.available_qty === 0
          ? 10
          : 0;

    return {
      store_id: row.store_id,
      store_name: row.store_name,
      product_id: row.product_id,
      available_qty: row.available_qty,
      recent_units: row.recent_units,
      sales_per_hour: salesPerHour,
      hours_of_cover: hoursOfCover,
      urgency,
      recommended_restock_qty: recommendedRestockQty,
    };
  });

  suggestions.sort((a, b) => {
    const uDiff = urgencyRank[a.urgency] - urgencyRank[b.urgency];
    if (uDiff !== 0) return uDiff;
    const aCover = a.hours_of_cover === null ? Number.MAX_SAFE_INTEGER : a.hours_of_cover;
    const bCover = b.hours_of_cover === null ? Number.MAX_SAFE_INTEGER : b.hours_of_cover;
    return aCover - bCover;
  });

  return {
    hours: safeHours,
    targetCoverHours: safeCover,
    count: suggestions.length,
    suggestions,
  };
}

export async function runInvariantAudit(pool, redis, { persist = true } = {}) {
  const [oversellRes, driftRes, catalogDriftRes, staleOutboxRes, refundRes, dlqDepth] =
    await Promise.all([
      pool.query(
        `SELECT store_id, product_id, available_qty, reserved_qty
         FROM inventory
         WHERE available_qty < 0 OR reserved_qty < 0`
      ),
      pool.query(
        `WITH active_res AS (
           SELECT store_id, product_id, COALESCE(SUM(qty), 0)::int AS active_reserved_qty
           FROM reservations
           WHERE status = 'RESERVED'
           GROUP BY store_id, product_id
         )
         SELECT COALESCE(i.store_id, a.store_id) AS store_id,
                COALESCE(i.product_id, a.product_id) AS product_id,
                COALESCE(i.reserved_qty, 0)::int AS inventory_reserved_qty,
                COALESCE(a.active_reserved_qty, 0)::int AS active_reserved_qty
         FROM inventory i
         FULL OUTER JOIN active_res a
           ON i.store_id = a.store_id AND i.product_id = a.product_id
         WHERE COALESCE(i.reserved_qty, 0) <> COALESCE(a.active_reserved_qty, 0)
         LIMIT 50`
      ),
      pool.query(
        `SELECT i.store_id, i.product_id,
                i.available_qty AS inventory_qty,
                c.available_qty AS catalog_qty
         FROM inventory i
         JOIN catalog_stock_view c
           ON c.store_id = i.store_id AND c.product_id = i.product_id
         WHERE i.available_qty <> c.available_qty
         LIMIT 50`
      ),
      pool.query(
        `SELECT count(*)::int AS cnt
         FROM outbox_events
         WHERE published_at IS NULL
           AND created_at < NOW() - INTERVAL '30 seconds'`
      ),
      pool.query(
        `SELECT count(*)::int AS cnt
         FROM orders
         WHERE refund_required = TRUE`
      ),
      redis.xlen(DLQ_STREAM).catch(() => 0),
    ]);

  const oversellViolations = oversellRes.rowCount;
  const reservationDriftCount = driftRes.rowCount;
  const catalogDriftCount = catalogDriftRes.rowCount;
  const staleOutboxCount = staleOutboxRes.rows[0]?.cnt ?? 0;
  const refundRequiredCount = refundRes.rows[0]?.cnt ?? 0;
  const dlqCount = Number(dlqDepth || 0);

  const status = oversellViolations === 0 && reservationDriftCount === 0 ? 'PASS' : 'FAIL';
  const details = {
    oversells: oversellRes.rows,
    reservationDrift: driftRes.rows,
    catalogDrift: catalogDriftRes.rows,
  };

  let auditId = null;
  let checkedAt = new Date().toISOString();

  if (persist) {
    const ins = await pool.query(
      `INSERT INTO inventory_audit_runs (
         status, oversell_violations, reservation_drift_count, catalog_drift_count,
         stale_outbox_count, dlq_depth, refund_required_count, details
       )
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
       RETURNING audit_id, checked_at`,
      [
        status,
        oversellViolations,
        reservationDriftCount,
        catalogDriftCount,
        staleOutboxCount,
        dlqCount,
        refundRequiredCount,
        JSON.stringify(details),
      ]
    );
    auditId = ins.rows[0].audit_id;
    checkedAt = ins.rows[0].checked_at;
  }

  return {
    auditId,
    checkedAt,
    status,
    oversellViolations,
    reservationDriftCount,
    catalogDriftCount,
    staleOutboxCount,
    dlqDepth: dlqCount,
    refundRequiredCount,
    invariants: {
      zeroOversells: { passed: oversellViolations === 0, violations: oversellViolations },
      reservationConservation: { passed: reservationDriftCount === 0, driftCount: reservationDriftCount },
      cqrsCatalogConvergence: { driftCount: catalogDriftCount },
      outboxAndDlqHealth: { staleOutboxCount, dlqDepth: dlqCount },
      latePaymentRefundAlerts: { refundRequiredCount },
    },
    details,
    summary:
      status === 'PASS'
        ? `PASS: 0 oversell violations, 0 reservation drift, ${catalogDriftCount} catalog drift, ${staleOutboxCount} stale outbox, ${dlqCount} DLQ, ${refundRequiredCount} refund alerts.`
        : `FAIL: ${oversellViolations} oversell violations, ${reservationDriftCount} reservation drift detected.`,
  };
}

export async function getAuditHistory(pool, limit = 20) {
  const safeLimit = Math.min(Math.max(Number(limit || 20), 1), 100);
  const res = await pool.query(
    `SELECT audit_id AS "auditId",
            checked_at AS "checkedAt",
            status,
            oversell_violations AS "oversellViolations",
            reservation_drift_count AS "reservationDriftCount",
            catalog_drift_count AS "catalogDriftCount",
            stale_outbox_count AS "staleOutboxCount",
            dlq_depth AS "dlqDepth",
            refund_required_count AS "refundRequiredCount",
            details
     FROM inventory_audit_runs
     ORDER BY checked_at DESC
     LIMIT $1`,
    [safeLimit]
  );
  return res.rows;
}

export async function getLiveInvariants(pool, redis) {
  return runInvariantAudit(pool, redis, { persist: false });
}

export async function getStoreInventorySummary(pool) {
  const res = await pool.query(
    `SELECT i.store_id AS "storeId",
            COALESCE(s.name, i.store_id) AS "storeName",
            COUNT(*)::int AS "skuCount",
            COALESCE(SUM(i.available_qty), 0)::int AS "totalAvailable",
            COALESCE(SUM(i.reserved_qty), 0)::int AS "totalReserved",
            COUNT(*) FILTER (WHERE i.available_qty = 0)::int AS "soldOutSkus"
     FROM inventory i
     LEFT JOIN stores s ON s.store_id = i.store_id
     GROUP BY i.store_id, s.name
     ORDER BY i.store_id ASC`
  );
  return { stores: res.rows };
}

export async function getDlqAndOutboxHealth(pool, redis) {
  const [unpublishedRes, staleRes, dlqDepth, dlqSample] = await Promise.all([
    pool.query(`SELECT count(*)::int AS cnt FROM outbox_events WHERE published_at IS NULL`),
    pool.query(
      `SELECT count(*)::int AS cnt
       FROM outbox_events
       WHERE published_at IS NULL AND created_at < NOW() - INTERVAL '30 seconds'`
    ),
    redis.xlen(DLQ_STREAM).catch(() => 0),
    redis.xrevrange(DLQ_STREAM, '+', '-', 'COUNT', 5).catch(() => []),
  ]);

  const sample = dlqSample.map(([id, fields]) => {
    const obj = { message_id: id };
    for (let i = 0; i < fields.length; i += 2) {
      obj[fields[i]] = fields[i + 1];
    }
    return obj;
  });

  return {
    unpublishedOutboxCount: unpublishedRes.rows[0]?.cnt ?? 0,
    staleOutboxCount: staleRes.rows[0]?.cnt ?? 0,
    dlqDepth: Number(dlqDepth || 0),
    dlqSample: sample,
  };
}

export async function getRefundAlerts(pool) {
  const res = await pool.query(
    `SELECT id AS "orderId",
            store_id AS "storeId",
            product_id AS "productId",
            user_id AS "userId",
            status,
            payment_id AS "paymentId",
            failure_reason AS "failureReason",
            refund_requested_at AS "refundRequestedAt"
     FROM orders
     WHERE refund_required = TRUE
     ORDER BY refund_requested_at DESC NULLS LAST
     LIMIT 25`
  );
  return { count: res.rowCount, orders: res.rows };
}
