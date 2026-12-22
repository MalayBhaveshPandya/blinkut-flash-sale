import { randomUUID } from 'node:crypto';
import { withTransaction, runWithCorrelation } from '@blinkut/shared';

export async function sweepExpiredReservations(pool, logger) {
  const correlationId = `sweeper-${randomUUID().slice(0, 8)}`;

  return runWithCorrelation(correlationId, async () => {
    const expiredCount = await withTransaction(pool, async (client) => {
      const expiredRes = await client.query(
        `WITH expired AS (
           SELECT id, store_id, product_id, qty
           FROM reservations
           WHERE status = 'RESERVED' AND expires_at < NOW()
           ORDER BY expires_at ASC
           LIMIT 100
           FOR UPDATE SKIP LOCKED
         )
         UPDATE reservations r
         SET status = 'EXPIRED'
         FROM expired e
         WHERE r.id = e.id
         RETURNING e.id, e.store_id, e.product_id, e.qty`
      );

      if (expiredRes.rowCount === 0) {
        return 0;
      }

      // Group by (store_id, product_id) and sort keys deterministically to prevent deadlocks
      const totals = new Map();
      for (const row of expiredRes.rows) {
        const key = `${row.store_id}\0${row.product_id}`;
        const existing = totals.get(key);
        if (existing) {
          existing.qty += row.qty;
        } else {
          totals.set(key, {
            store_id: row.store_id,
            product_id: row.product_id,
            qty: row.qty,
          });
        }
      }

      const sortedItems = [...totals.entries()]
        .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
        .map(([, v]) => v);

      for (const item of sortedItems) {
        const invRes = await client.query(
          `UPDATE inventory
           SET available_qty = available_qty + $1,
               reserved_qty  = reserved_qty - $1,
               version       = version + 1,
               updated_at    = NOW()
           WHERE store_id = $2 AND product_id = $3
           RETURNING available_qty, version`,
          [item.qty, item.store_id, item.product_id]
        );

        const inv = invRes.rows[0];
        if (!inv) continue;

        await client.query(
          `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
           VALUES (
             'INVENTORY',
             $1,
             'InventoryExpired',
             jsonb_build_object(
               'store_id', $2::text,
               'product_id', $1::text,
               'restored_qty', $3::int,
               'available_qty', $4::int,
               'version', $5::int
             ),
             $6
           )`,
          [item.product_id, item.store_id, item.qty, inv.available_qty, inv.version, correlationId]
        );
      }

      return expiredRes.rowCount;
    });

    if (expiredCount > 0) {
      logger.info({ expiredCount }, 'Swept expired reservations and restored stock');
    }
    return expiredCount;
  });
}

export function startReservationSweeper(pool, logger, intervalMs = 5_000) {
  let running = false;

  const timer = setInterval(async () => {
    if (running) return;
    running = true;
    try {
      await sweepExpiredReservations(pool, logger);
    } catch (err) {
      logger.error({ err }, 'Error sweeping expired reservations');
    } finally {
      running = false;
    }
  }, intervalMs);

  timer.unref();
  return () => clearInterval(timer);
}