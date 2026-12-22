import { randomUUID } from 'node:crypto';
import { withTransaction, runWithCorrelation } from '@blinkut/shared';
import { releaseReservation } from '../clients/inventory.js';

export async function sweepTimedOutOrders(pool, logger) {
  const correlationId = `order-sweeper-${randomUUID().slice(0, 8)}`;

  return runWithCorrelation(correlationId, async () => {
    const cancelledOrders = await withTransaction(pool, async (client) => {
      const expiredRes = await client.query(
        `WITH expired AS (
           SELECT id
           FROM orders
           WHERE status = 'PAYMENT_PENDING' AND payment_deadline < NOW()
           ORDER BY payment_deadline ASC
           LIMIT 100
           FOR UPDATE SKIP LOCKED
         )
         UPDATE orders o
         SET status = 'CANCELLED',
             failure_reason = 'PAYMENT_TIMEOUT',
             updated_at = NOW()
         FROM expired e
         WHERE o.id = e.id
         RETURNING o.id, o.reservation_id, o.user_id, o.store_id, o.product_id, o.qty`
      );

      if (expiredRes.rowCount === 0) {
        return [];
      }

      for (const row of expiredRes.rows) {
        await client.query(
          `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
           VALUES (
             'ORDER',
             $1,
             'OrderCancelled',
             jsonb_build_object(
               'order_id', $1::text,
               'reservation_id', $2::text,
               'user_id', $3::text,
               'store_id', $4::text,
               'product_id', $5::text,
               'qty', $6::int,
               'failure_reason', 'PAYMENT_TIMEOUT'
             ),
             $7
           )`,
          [
            row.id,
            row.reservation_id,
            row.user_id,
            row.store_id,
            row.product_id,
            row.qty,
            correlationId,
          ]
        );
      }

      return expiredRes.rows;
    });

    // Release reservations strictly OUTSIDE the DB transaction
    for (const order of cancelledOrders) {
      try {
        const res = await releaseReservation(order.reservation_id);
        if (res.status >= 500) {
          logger.warn(
            { orderId: order.id, reservationId: order.reservation_id, status: res.status },
            'Failed to release reservation for timed-out order (upstream 5xx)'
          );
        }
      } catch (err) {
        logger.warn(
          { err, orderId: order.id, reservationId: order.reservation_id },
          'Error releasing reservation for timed-out order'
        );
      }
    }

    if (cancelledOrders.length > 0) {
      logger.info({ cancelledCount: cancelledOrders.length }, 'Cancelled timed-out orders');
    }

    return cancelledOrders.length;
  });
}

export function startOrderTimeoutSweeper(pool, logger, intervalMs = 5_000) {
  let running = false;

  const timer = setInterval(async () => {
    if (running) return;
    running = true;
    try {
      await sweepTimedOutOrders(pool, logger);
    } catch (err) {
      logger.error({ err }, 'Error sweeping timed-out orders');
    } finally {
      running = false;
    }
  }, intervalMs);

  timer.unref();
  return () => clearInterval(timer);
}
