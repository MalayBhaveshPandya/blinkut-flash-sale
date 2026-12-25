const DLQ_STREAM = 'events:dlq';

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
