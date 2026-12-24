import { createHash, randomUUID } from 'node:crypto';
import { withTransaction, getCorrelationId, createRateLimitHook } from '@blinkut/shared';
import { requireAuth } from '../middleware/auth.js';
import { getReservation, extendReservation, UpstreamHttpError } from '../clients/inventory.js';
import { scheduleMockPayment } from '../clients/mockPayment.js';

const checkoutSchema = {
  headers: {
    type: 'object',
    required: ['idempotency-key'],
    properties: {
      'idempotency-key': { type: 'string', minLength: 1 },
    },
  },
  body: {
    type: 'object',
    required: ['reservation_id'],
    additionalProperties: false,
    properties: {
      reservation_id: { type: 'string', format: 'uuid' },
    },
  },
};

const orderParamsSchema = {
  params: {
    type: 'object',
    required: ['id'],
    properties: {
      id: { type: 'string', format: 'uuid' },
    },
  },
};

function hashRequest(reservationId) {
  return createHash('sha256').update(reservationId).digest('hex');
}

function isPoolTimeoutError(err) {
  return typeof err?.message === 'string' && /timeout exceeded when trying to connect/i.test(err.message);
}

export async function checkoutRoutes(app, { pool, redis }) {
  const paymentTimeoutSeconds = Number(process.env.PAYMENT_TIMEOUT_SECONDS || 120);
  const maxWaiting = Number(process.env.DB_POOL_MAX_WAITING || 1000);
  const rateLimitHook = createRateLimitHook({
    redis,
    limit: Number(process.env.RATE_LIMIT_CHECKOUT_MAX || 1000),
    windowMs: Number(process.env.RATE_LIMIT_WINDOW_MS || 60_000),
    keyPrefix: 'rl:checkout',
    logger: app.log,
  });

  app.post(
    '/api/checkout',
    { preHandler: [requireAuth, rateLimitHook], schema: checkoutSchema },
    async (request, reply) => {
      if (pool.waitingCount >= maxWaiting) {
        return reply
          .header('Retry-After', '1')
          .code(429)
          .send({ error: 'System overloaded, please retry' });
      }

      const idempotencyKey = request.headers['idempotency-key'];
      const { reservation_id: reservationId } = request.body;
      const userId = request.user.userId;
      const correlationId = getCorrelationId() || request.id;
      const requestHash = hashRequest(reservationId);

      try {
        // 1. Fast-path idempotency check
        const existingKey = await pool.query(
        `SELECT request_hash, status_code, response_body
         FROM idempotency_keys
         WHERE idempotency_key = $1 AND user_id = $2`,
        [idempotencyKey, userId]
      );

      if (existingKey.rowCount > 0) {
        const row = existingKey.rows[0];
        if (row.request_hash !== requestHash) {
          return reply
            .code(422)
            .send({ error: 'Idempotency-Key reused with different request payload' });
        }
        return reply
          .header('x-idempotency-replayed', 'true')
          .code(row.status_code)
          .send(row.response_body);
      }

      // 2. Validate reservation across service boundary BEFORE opening DB transaction
      let reservation;
      try {
        reservation = await getReservation(reservationId);
      } catch (err) {
        if (err instanceof UpstreamHttpError) {
          request.log.error(
            { err, reservationId, upstreamStatus: err.status },
            'Unexpected error from inventory-service'
          );
          return reply.code(502).send({ error: 'Upstream inventory service error' });
        }
        request.log.error({ err, reservationId }, 'Failed to reach inventory-service');
        return reply.code(503).send({ error: 'Inventory service unavailable' });
      }

      if (!reservation) {
        return reply.code(404).send({ error: 'Reservation not found' });
      }
      if (reservation.user_id !== userId) {
        return reply.code(403).send({ error: 'Reservation does not belong to user' });
      }
      if (reservation.status !== 'RESERVED') {
        return reply
          .code(409)
          .send({ error: `Cannot checkout reservation in status ${reservation.status}` });
      }
      if (new Date(reservation.expires_at).getTime() <= Date.now()) {
        return reply.code(409).send({ error: 'Reservation has expired' });
      }

      // 3. Extend reservation expiry to payment_deadline + 30s BEFORE opening DB transaction
      const paymentDeadline = new Date(Date.now() + paymentTimeoutSeconds * 1000).toISOString();
      const extendUntil = new Date(Date.parse(paymentDeadline) + 30_000).toISOString();

      try {
        const extendRes = await extendReservation(reservationId, extendUntil);
        if (extendRes.status >= 500) {
          request.log.error(
            { reservationId, upstreamStatus: extendRes.status },
            'Inventory extend returned 5xx'
          );
          return reply.code(503).send({ error: 'Inventory service unavailable' });
        }
        if (extendRes.status === 409 || extendRes.status === 404) {
          return reply.code(409).send({ error: 'Reservation is not active or has expired' });
        }
        if (extendRes.status !== 200) {
          return reply.code(502).send({ error: 'Upstream inventory service error' });
        }
      } catch (err) {
        request.log.error({ err, reservationId }, 'Failed to reach inventory-service for extend');
        return reply.code(503).send({ error: 'Inventory service unavailable' });
      }

      // 4. Pre-generate orderId and persist idempotency_keys + order + outbox atomically
      const orderId = randomUUID();
      const createdAt = new Date().toISOString();

      const responseBody = {
        id: orderId,
        reservation_id: reservation.id,
        store_id: reservation.store_id,
        product_id: reservation.product_id,
        qty: reservation.qty,
        status: 'PAYMENT_PENDING',
        payment_deadline: paymentDeadline,
        created_at: createdAt,
      };

      try {
        const txResult = await withTransaction(pool, async (client) => {
          const keyInsert = await client.query(
            `INSERT INTO idempotency_keys (idempotency_key, user_id, request_hash, status_code, response_body)
             VALUES ($1, $2, $3, $4, $5::jsonb)
             ON CONFLICT (idempotency_key, user_id) DO NOTHING
             RETURNING idempotency_key`,
            [idempotencyKey, userId, requestHash, 201, JSON.stringify(responseBody)]
          );

          if (keyInsert.rowCount === 0) {
            const raceRow = await client.query(
              `SELECT request_hash, status_code, response_body
               FROM idempotency_keys
               WHERE idempotency_key = $1 AND user_id = $2`,
              [idempotencyKey, userId]
            );
            const existing = raceRow.rows[0];
            if (existing.request_hash !== requestHash) {
              return { code: 422, body: { error: 'Idempotency-Key reused with different request payload' } };
            }
            return {
              replayed: true,
              code: existing.status_code,
              body: existing.response_body,
            };
          }

          await client.query(
            `INSERT INTO orders (
               id, reservation_id, user_id, store_id, product_id, qty, status, payment_deadline, created_at, updated_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, 'PAYMENT_PENDING', $7, $8, $8)`,
            [
              orderId,
              reservation.id,
              userId,
              reservation.store_id,
              reservation.product_id,
              reservation.qty,
              paymentDeadline,
              createdAt,
            ]
          );

          await client.query(
            `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
             VALUES (
               'ORDER',
               $1,
               'OrderCreated',
               jsonb_build_object(
                 'order_id', $1::text,
                 'reservation_id', $2::text,
                 'user_id', $3::text,
                 'store_id', $4::text,
                 'product_id', $5::text,
                 'qty', $6::int,
                 'payment_deadline', $7::text
               ),
               $8
             )`,
            [
              orderId,
              reservation.id,
              userId,
              reservation.store_id,
              reservation.product_id,
              reservation.qty,
              paymentDeadline,
              correlationId,
            ]
          );

          return { replayed: false, code: 201, body: responseBody };
        });

        if (txResult.replayed) {
          return reply
            .header('x-idempotency-replayed', 'true')
            .code(txResult.code)
            .send(txResult.body);
        }

        request.log.info(
          { order_id: orderId, reservation_id: reservation.id },
          'Checkout order created'
        );

        if (process.env.MOCK_PAYMENT_AUTO_TRIGGER === 'true') {
          scheduleMockPayment({ orderId, logger: request.log });
        }

        return reply.code(txResult.code).send(txResult.body);
      } catch (err) {
        if (err.code === '23505') {
          return reply.code(409).send({ error: 'Order already exists for this reservation' });
        }
        if (isPoolTimeoutError(err)) {
          request.log.warn({ err }, 'DB pool timeout during checkout; shedding load with 429');
          return reply
            .header('Retry-After', '1')
            .code(429)
            .send({ error: 'System overloaded, please retry' });
        }
        throw err;
      }
      } catch (err) {
        if (isPoolTimeoutError(err)) {
          request.log.warn({ err }, 'DB pool timeout during checkout pre-check; shedding load with 429');
          return reply
            .header('Retry-After', '1')
            .code(429)
            .send({ error: 'System overloaded, please retry' });
        }
        throw err;
      }
    }
  );

  app.get(
    '/api/orders/:id',
    { preHandler: requireAuth, schema: orderParamsSchema },
    async (request, reply) => {
      const { id } = request.params;
      const userId = request.user.userId;

      const res = await pool.query(
        `SELECT id, reservation_id, user_id, store_id, product_id, qty, status,
                payment_id, failure_reason, payment_deadline, created_at, updated_at
         FROM orders
         WHERE id = $1`,
        [id]
      );

      if (res.rowCount === 0) {
        return reply.code(404).send({ error: 'Order not found' });
      }

      const order = res.rows[0];
      if (order.user_id !== userId) {
        return reply.code(403).send({ error: 'Order does not belong to user' });
      }

      return reply.code(200).send(order);
    }
  );
}
