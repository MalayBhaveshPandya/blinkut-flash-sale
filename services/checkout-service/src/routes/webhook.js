import { createHmac, timingSafeEqual } from 'node:crypto';
import { withTransaction, getCorrelationId } from '@blinkut/shared';
import { confirmReservation, releaseReservation } from '../clients/inventory.js';

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_REPLAY_WINDOW_SECONDS = 300;

function parseSignatureHeader(header) {
  if (typeof header !== 'string' || !header.trim()) {
    return null;
  }

  let timestamp = null;
  let signature = null;

  for (const part of header.split(',')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    const value = part.slice(idx + 1).trim();
    if (key === 't') timestamp = value;
    if (key === 'v1') signature = value;
  }

  if (!timestamp || !/^\d+$/.test(timestamp) || !signature) {
    return null;
  }

  const normalizedHex = signature.toLowerCase();
  if (!/^[0-9a-f]{64}$/.test(normalizedHex)) {
    return null;
  }

  return {
    t: Number(timestamp),
    tRaw: timestamp,
    v1Hex: normalizedHex,
  };
}

function verifyWebhookSignature(header, rawBody, secret) {
  const parsed = parseSignatureHeader(header);
  if (!parsed) {
    return false;
  }

  const nowSeconds = Math.floor(Date.now() / 1000);
  if (Math.abs(nowSeconds - parsed.t) > MAX_REPLAY_WINDOW_SECONDS) {
    return false;
  }

  const expectedHex = createHmac('sha256', secret)
    .update(`${parsed.tRaw}.`)
    .update(rawBody)
    .digest('hex')
    .toLowerCase();

  const expectedBuf = Buffer.from(expectedHex, 'hex');
  const providedBuf = Buffer.from(parsed.v1Hex, 'hex');
  if (expectedBuf.length !== providedBuf.length) {
    return false;
  }

  return timingSafeEqual(expectedBuf, providedBuf);
}

function normalizeWebhookPayload(body) {
  if (!body || typeof body !== 'object') {
    return null;
  }

  const obj = body.data?.object && typeof body.data.object === 'object' ? body.data.object : {};
  const orderId = body.order_id ?? body.orderId ?? obj.order_id ?? obj.orderId ?? null;
  const paymentId = body.payment_id ?? body.id ?? obj.payment_id ?? obj.id ?? null;
  const rawEvent = String(body.event ?? body.type ?? body.status ?? obj.status ?? '').toLowerCase();
  const failureReason = body.failure_reason ?? body.reason ?? obj.failure_reason ?? 'PAYMENT_FAILED';

  let outcome = null;
  if (['payment.succeeded', 'succeeded', 'paid', 'success'].includes(rawEvent)) {
    outcome = 'SUCCEEDED';
  } else if (['payment.failed', 'failed', 'failure'].includes(rawEvent)) {
    outcome = 'FAILED';
  }

  return { orderId, paymentId, outcome, failureReason };
}

async function markRefundRequired(
  client,
  { current, paymentId, reason, correlationId, nextStatus = null, nextFailureReason = null }
) {
  if (current.status === 'CONFIRMED') {
    return { code: 200, body: { status: 'CONFIRMED', idempotent: true } };
  }

  const updRes = await client.query(
    `UPDATE orders
     SET payment_id = COALESCE(payment_id, $2),
         refund_required = TRUE,
         refund_requested_at = NOW(),
         status = COALESCE($3, status),
         failure_reason = COALESCE($4, failure_reason),
         updated_at = NOW()
     WHERE id = $1 AND refund_required = FALSE
     RETURNING id, status, payment_id, refund_required`,
    [current.id, paymentId, nextStatus, nextFailureReason]
  );

  if (updRes.rowCount === 1) {
    const updated = updRes.rows[0];
    await client.query(
      `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
       VALUES (
         'ORDER',
         $1,
         'OrderRefundRequired',
         jsonb_build_object(
           'order_id', $1::text,
           'reservation_id', $2::text,
           'user_id', $3::text,
           'store_id', $4::text,
           'product_id', $5::text,
           'payment_id', $6::text,
           'reason', $7::text
         ),
         $8
       )`,
      [
        current.id,
        current.reservation_id,
        current.user_id,
        current.store_id,
        current.product_id,
        updated.payment_id,
        reason,
        correlationId,
      ]
    );
    return {
      code: 200,
      body: {
        order_id: updated.id,
        status: updated.status,
        payment_id: updated.payment_id,
        refund_required: true,
      },
    };
  }

  return {
    code: 200,
    body: {
      order_id: current.id,
      status: nextStatus || current.status,
      payment_id: current.payment_id || paymentId,
      refund_required: true,
      idempotent: true,
    },
  };
}

export async function webhookRoutes(app, { pool }) {
  const webhookSecret = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';

  // Scoped raw UTF-8 body capture for exact HMAC-SHA256 verification
  app.addContentTypeParser('application/json', { parseAs: 'buffer' }, (req, body, done) => {
    req.rawBody = body;
    try {
      const text = body.toString('utf8');
      done(null, text ? JSON.parse(text) : {});
    } catch (err) {
      err.statusCode = 400;
      done(err, undefined);
    }
  });

  app.post('/api/payments/webhook', async (request, reply) => {
    const signatureHeader = request.headers['x-signature'];
    const rawBody = request.rawBody;

    if (!Buffer.isBuffer(rawBody) || !verifyWebhookSignature(signatureHeader, rawBody, webhookSecret)) {
      request.log.warn('Invalid or expired payment webhook signature');
      return reply.code(401).send({ error: 'Invalid webhook signature' });
    }

    const parsed = normalizeWebhookPayload(request.body);
    if (!parsed || typeof parsed.orderId !== 'string' || !UUID_REGEX.test(parsed.orderId)) {
      return reply.code(400).send({ error: 'Missing or invalid order_id' });
    }

    if (!parsed.outcome) {
      return reply.code(400).send({ error: 'Unsupported or missing payment event/status' });
    }

    const { orderId, paymentId, outcome, failureReason } = parsed;
    const correlationId = getCorrelationId() || request.id;

    // Pre-check order outside transaction
    const existingRes = await pool.query(
      `SELECT id, reservation_id, user_id, store_id, product_id, qty, status, payment_id, failure_reason, refund_required
       FROM orders
       WHERE id = $1`,
      [orderId]
    );

    if (existingRes.rowCount === 0) {
      return reply.code(404).send({ error: 'Order not found' });
    }

    const order = existingRes.rows[0];

    if (outcome === 'SUCCEEDED') {
      if (order.status === 'CONFIRMED') {
        return reply.code(200).send({ status: 'CONFIRMED', idempotent: true });
      }
      if (
        order.status === 'FAILED' ||
        (order.status === 'CANCELLED' && order.failure_reason !== 'PAYMENT_TIMEOUT')
      ) {
        const lateRes = await withTransaction(pool, async (client) => {
          const lockRes = await client.query(
            `SELECT id, reservation_id, user_id, store_id, product_id, qty, status, payment_id, failure_reason, refund_required
             FROM orders
             WHERE id = $1
             FOR UPDATE`,
            [orderId]
          );
          return markRefundRequired(client, {
            current: lockRes.rows[0],
            paymentId,
            reason: `LATE_PAYMENT_AFTER_${lockRes.rows[0].status}`,
            correlationId,
          });
        });
        return reply.code(lateRes.code).send(lateRes.body);
      }

      // Linearized tiebreaker: call inventory-service confirmReservation OUTSIDE DB transaction
      let confirmRes;
      try {
        confirmRes = await confirmReservation(order.reservation_id);
      } catch (err) {
        request.log.error({ err, orderId }, 'Failed to reach inventory-service during confirm');
        return reply.code(503).send({ error: 'Inventory service unavailable' });
      }

      if (confirmRes.status >= 500) {
        request.log.error({ orderId, upstreamStatus: confirmRes.status }, 'Inventory confirm 5xx');
        return reply.code(502).send({ error: 'Upstream inventory service error' });
      }

      const txResult = await withTransaction(pool, async (client) => {
        const lockRes = await client.query(
          `SELECT id, reservation_id, user_id, store_id, product_id, qty, status, payment_id, failure_reason, refund_required
           FROM orders
           WHERE id = $1
           FOR UPDATE`,
          [orderId]
        );
        const current = lockRes.rows[0];

        if (confirmRes.status === 200) {
          if (current.status === 'CONFIRMED') {
            return { code: 200, body: { status: 'CONFIRMED', idempotent: true } };
          }
          if (
            current.status === 'PAYMENT_PENDING' ||
            (current.status === 'CANCELLED' && current.failure_reason === 'PAYMENT_TIMEOUT')
          ) {
            await client.query(
              `UPDATE orders
               SET status = 'CONFIRMED',
                   payment_id = COALESCE(payment_id, $2),
                   failure_reason = NULL,
                   updated_at = NOW()
               WHERE id = $1`,
              [orderId, paymentId]
            );

            await client.query(
              `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
               VALUES (
                 'ORDER',
                 $1,
                 'OrderConfirmed',
                 jsonb_build_object(
                   'order_id', $1::text,
                   'reservation_id', $2::text,
                   'user_id', $3::text,
                   'store_id', $4::text,
                   'product_id', $5::text,
                   'qty', $6::int,
                   'payment_id', $7::text
                 ),
                 $8
               )`,
              [
                current.id,
                current.reservation_id,
                current.user_id,
                current.store_id,
                current.product_id,
                current.qty,
                paymentId,
                correlationId,
              ]
            );

            return { code: 200, body: { status: 'CONFIRMED' } };
          }

          return markRefundRequired(client, {
            current,
            paymentId,
            reason: `LATE_PAYMENT_AFTER_${current.status}`,
            correlationId,
          });
        }

        // Inventory returned 409/404 (reservation expired or already released)
        if (current.status === 'CONFIRMED') {
          return { code: 200, body: { status: 'CONFIRMED', idempotent: true } };
        }

        const isPending = current.status === 'PAYMENT_PENDING';
        const reason = isPending
          ? 'RESERVATION_EXPIRED_BEFORE_PAYMENT'
          : `LATE_PAYMENT_AFTER_${current.status}`;

        request.log.warn(
          { orderId, reservationId: current.reservation_id, status: current.status },
          'Inventory confirm rejected; marking order refund_required'
        );

        return markRefundRequired(client, {
          current,
          paymentId,
          reason,
          correlationId,
          nextStatus: isPending ? 'FAILED' : null,
          nextFailureReason: isPending ? 'RESERVATION_EXPIRED_BEFORE_PAYMENT' : null,
        });
      });

      return reply.code(txResult.code).send(txResult.body);
    }

    // outcome === 'FAILED'
    if (order.status === 'FAILED' || order.status === 'CANCELLED') {
      return reply.code(200).send({ status: order.status, idempotent: true });
    }
    if (order.status === 'CONFIRMED') {
      return reply.code(409).send({ error: 'Cannot fail an already confirmed order' });
    }

    // Release reservation BEFORE committing status = 'FAILED'
    let releaseRes;
    try {
      releaseRes = await releaseReservation(order.reservation_id);
    } catch (err) {
      request.log.error({ err, orderId }, 'Failed to reach inventory-service during release');
      return reply.code(503).send({ error: 'Inventory service unavailable' });
    }

    if (releaseRes.status >= 500) {
      request.log.error({ orderId, upstreamStatus: releaseRes.status }, 'Inventory release 5xx');
      return reply.code(503).send({ error: 'Inventory service unavailable' });
    }

    if (releaseRes.status === 409) {
      return reply.code(409).send({ error: 'Reservation is already confirmed' });
    }

    const failTxResult = await withTransaction(pool, async (client) => {
      const lockRes = await client.query(
        `SELECT id, reservation_id, user_id, store_id, product_id, qty, status
         FROM orders
         WHERE id = $1
         FOR UPDATE`,
        [orderId]
      );
      const current = lockRes.rows[0];

      if (current.status === 'FAILED' || current.status === 'CANCELLED') {
        return { code: 200, body: { status: current.status, idempotent: true } };
      }
      if (current.status === 'CONFIRMED') {
        return { code: 409, body: { error: 'Cannot fail an already confirmed order' } };
      }

      await client.query(
        `UPDATE orders
         SET status = 'FAILED',
             payment_id = COALESCE($2, payment_id),
             failure_reason = $3,
             updated_at = NOW()
         WHERE id = $1`,
        [orderId, paymentId, failureReason]
      );

      await client.query(
        `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
         VALUES (
           'ORDER',
           $1,
           'OrderFailed',
           jsonb_build_object(
             'order_id', $1::text,
             'reservation_id', $2::text,
             'user_id', $3::text,
             'failure_reason', $4::text,
             'payment_id', $5::text
           ),
           $6
         )`,
        [current.id, current.reservation_id, current.user_id, failureReason, paymentId, correlationId]
      );

      return { code: 200, body: { status: 'FAILED', failure_reason: failureReason } };
    });

    return reply.code(failTxResult.code).send(failTxResult.body);
  });
}
