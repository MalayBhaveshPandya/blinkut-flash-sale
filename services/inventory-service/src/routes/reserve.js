import {
  withTransaction,
  getCorrelationId,
  createRateLimitHook,
  verifyQueueToken,
} from '@blinkut/shared';
import { requireAuth } from '../middleware/auth.js';
import { requireInternalAuth } from '../middleware/internalAuth.js';

const reserveSchema = {
  body: {
    type: 'object',
    required: ['store_id', 'product_id', 'qty'],
    additionalProperties: false,
    properties: {
      store_id: { type: 'string', minLength: 1 },
      product_id: { type: 'string', minLength: 1 },
      qty: { type: 'integer', minimum: 1, maximum: 100 },
    },
  },
};

const reservationParamsSchema = {
  params: {
    type: 'object',
    required: ['id'],
    properties: {
      id: { type: 'string', format: 'uuid' },
    },
  },
};

export async function reserveRoutes(app, { pool, redis }) {
  const ttlSeconds = Number(process.env.RESERVATION_TTL_SECONDS || 300);
  const rateLimitHook = createRateLimitHook({
    redis,
    limit: Number(process.env.RATE_LIMIT_RESERVE_MAX || 1000),
    windowMs: Number(process.env.RATE_LIMIT_WINDOW_MS || 60_000),
    keyPrefix: 'rl:reserve',
    logger: app.log,
  });

  // 1. Client-facing atomic reservation
  app.post(
    '/api/cart/reserve',
    { preHandler: [requireAuth, rateLimitHook], schema: reserveSchema },
    async (request, reply) => {
      const { store_id, product_id, qty } = request.body;
      const userId = request.user.userId;
      const correlationId = getCorrelationId() || request.id;

      if (process.env.ENABLE_WAITING_ROOM === 'true') {
        const queueToken = request.headers['x-queue-token'];
        if (typeof queueToken !== 'string' || !queueToken.trim()) {
          return reply.code(429).send({
            error: 'Waiting room admission required',
            action: 'POST /api/queue/join',
          });
        }
        try {
          const claims = verifyQueueToken(queueToken.trim());
          if (
            claims.user_id !== userId ||
            claims.store_id !== store_id ||
            claims.product_id !== product_id
          ) {
            return reply.code(403).send({ error: 'Queue token does not match user or SKU' });
          }
        } catch (err) {
          return reply.code(429).send({
            error: `Invalid or expired queue token: ${err.message}`,
            action: 'POST /api/queue/join',
          });
        }
      }

      const result = await withTransaction(pool, async (client) => {
        const invRes = await client.query(
          `UPDATE inventory
           SET available_qty = available_qty - $1,
               reserved_qty  = reserved_qty + $1,
               version       = version + 1,
               updated_at    = NOW()
           WHERE store_id = $2
             AND product_id = $3
             AND available_qty >= $1
           RETURNING available_qty, reserved_qty, version`,
          [qty, store_id, product_id]
        );

        if (invRes.rowCount === 0) {
          return { soldOut: true };
        }

        const inv = invRes.rows[0];
        const resRow = await client.query(
          `INSERT INTO reservations (store_id, product_id, user_id, qty, status, expires_at)
           VALUES ($1, $2, $3, $4, 'RESERVED', NOW() + make_interval(secs => $5))
           RETURNING id, expires_at`,
          [store_id, product_id, userId, qty, ttlSeconds]
        );

        const reservation = resRow.rows[0];

        await client.query(
          `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
           VALUES (
             'INVENTORY',
             $1,
             'InventoryReserved',
             jsonb_build_object(
               'store_id', $2::text,
               'product_id', $1::text,
               'reservation_id', $3::text,
               'qty', $4::int,
               'available_qty', $5::int,
               'version', $6::int
             ),
             $7
           )`,
          [product_id, store_id, reservation.id, qty, inv.available_qty, inv.version, correlationId]
        );

        return { soldOut: false, reservation_id: reservation.id, expires_at: reservation.expires_at };
      });

      if (result.soldOut) {
        return reply.code(409).send({ error: 'Out of stock' });
      }

      request.log.info(
        { store_id, product_id, qty, reservation_id: result.reservation_id },
        'Inventory reserved'
      );
      return reply.code(200).send({ reservation_id: result.reservation_id });
    }
  );

  // 2. Internal: confirm reservation after payment succeeds (idempotent)
  app.post(
    '/internal/reservations/:id/confirm',
    { preHandler: requireInternalAuth, schema: reservationParamsSchema },
    async (request, reply) => {
      const { id } = request.params;
      const correlationId = getCorrelationId() || request.id;

      const result = await withTransaction(pool, async (client) => {
        const lockRes = await client.query(
          `SELECT id, store_id, product_id, user_id, qty, status
           FROM reservations
           WHERE id = $1
           FOR UPDATE`,
          [id]
        );

        if (lockRes.rowCount === 0) {
          return { code: 404, body: { error: 'Reservation not found' } };
        }

        const r = lockRes.rows[0];

        if (r.status === 'CONFIRMED') {
          return { code: 200, body: { reservation_id: r.id, status: 'CONFIRMED' } };
        }

        if (r.status !== 'RESERVED') {
          return {
            code: 409,
            body: { error: `Cannot confirm reservation in status ${r.status}` },
          };
        }

        await client.query(
          `UPDATE reservations SET status = 'CONFIRMED' WHERE id = $1`,
          [r.id]
        );

        const invRes = await client.query(
          `UPDATE inventory
           SET reserved_qty = reserved_qty - $1,
               version      = version + 1,
               updated_at   = NOW()
           WHERE store_id = $2 AND product_id = $3
           RETURNING available_qty, reserved_qty, version`,
          [r.qty, r.store_id, r.product_id]
        );

        const inv = invRes.rows[0];

        await client.query(
          `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
           VALUES (
             'INVENTORY',
             $1,
             'InventoryConfirmed',
             jsonb_build_object(
               'store_id', $2::text,
               'product_id', $1::text,
               'reservation_id', $3::text,
               'qty', $4::int,
               'available_qty', $5::int,
               'version', $6::int
             ),
             $7
           )`,
          [r.product_id, r.store_id, r.id, r.qty, inv.available_qty, inv.version, correlationId]
        );

        return {
          code: 200,
          body: {
            reservation_id: r.id,
            store_id: r.store_id,
            product_id: r.product_id,
            qty: r.qty,
            status: 'CONFIRMED',
          },
        };
      });

      return reply.code(result.code).send(result.body);
    }
  );

  // 3. Internal: release reservation on payment failure/timeout (idempotent)
  app.post(
    '/internal/reservations/:id/release',
    { preHandler: requireInternalAuth, schema: reservationParamsSchema },
    async (request, reply) => {
      const { id } = request.params;
      const correlationId = getCorrelationId() || request.id;

      const result = await withTransaction(pool, async (client) => {
        const lockRes = await client.query(
          `SELECT id, store_id, product_id, qty, status
           FROM reservations
           WHERE id = $1
           FOR UPDATE`,
          [id]
        );

        if (lockRes.rowCount === 0) {
          return { code: 404, body: { error: 'Reservation not found' } };
        }

        const r = lockRes.rows[0];

        if (r.status === 'RELEASED' || r.status === 'EXPIRED') {
          return { code: 200, body: { reservation_id: r.id, status: r.status } };
        }

        if (r.status === 'CONFIRMED') {
          return {
            code: 409,
            body: { error: 'Cannot release an already confirmed reservation' },
          };
        }

        await client.query(
          `UPDATE reservations SET status = 'RELEASED' WHERE id = $1`,
          [r.id]
        );

        const invRes = await client.query(
          `UPDATE inventory
           SET available_qty = available_qty + $1,
               reserved_qty  = reserved_qty - $1,
               version       = version + 1,
               updated_at    = NOW()
           WHERE store_id = $2 AND product_id = $3
           RETURNING available_qty, reserved_qty, version`,
          [r.qty, r.store_id, r.product_id]
        );

        const inv = invRes.rows[0];

        await client.query(
          `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
           VALUES (
             'INVENTORY',
             $1,
             'InventoryReleased',
             jsonb_build_object(
               'store_id', $2::text,
               'product_id', $1::text,
               'reservation_id', $3::text,
               'qty', $4::int,
               'available_qty', $5::int,
               'version', $6::int
             ),
             $7
           )`,
          [r.product_id, r.store_id, r.id, r.qty, inv.available_qty, inv.version, correlationId]
        );

        return { code: 200, body: { reservation_id: r.id, status: 'RELEASED' } };
      });

      return reply.code(result.code).send(result.body);
    }
  );

  // 4. Internal: read reservation details for cross-service validation
  app.get(
    '/internal/reservations/:id',
    { preHandler: requireInternalAuth, schema: reservationParamsSchema },
    async (request, reply) => {
      const { id } = request.params;
      const res = await pool.query(
        `SELECT id, store_id, product_id, user_id, qty, status, expires_at, created_at
         FROM reservations
         WHERE id = $1`,
        [id]
      );

      if (res.rowCount === 0) {
        return reply.code(404).send({ error: 'Reservation not found' });
      }

      return reply.code(200).send(res.rows[0]);
    }
  );
}