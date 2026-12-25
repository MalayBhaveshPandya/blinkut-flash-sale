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

const reserveNearestSchema = {
  body: {
    type: 'object',
    required: ['productId', 'qty', 'lat', 'lng'],
    additionalProperties: false,
    properties: {
      productId: { type: 'string', minLength: 1 },
      qty: { type: 'integer', minimum: 1, maximum: 100 },
      lat: { type: 'number', minimum: -90, maximum: 90 },
      lng: { type: 'number', minimum: -180, maximum: 180 },
      maxRadiusKm: { type: 'number', exclusiveMinimum: 0 },
    },
  },
};

const storesQuerySchema = {
  querystring: {
    type: 'object',
    properties: {
      lat: { type: 'number', minimum: -90, maximum: 90 },
      lng: { type: 'number', minimum: -180, maximum: 180 },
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

const RESERVE_CTE_SQL = `
WITH upd AS (
  UPDATE inventory
  SET available_qty = available_qty - $1::int,
      reserved_qty  = reserved_qty + $1::int,
      version       = version + 1,
      updated_at    = NOW()
  WHERE store_id = $2::text
    AND product_id = $3::text
    AND available_qty >= $1::int
  RETURNING available_qty, version
),
res AS (
  INSERT INTO reservations (store_id, product_id, user_id, qty, status, expires_at, idempotency_key)
  SELECT $2::text, $3::text, $4::text, $1::int, 'RESERVED', NOW() + make_interval(secs => $5::int), $7::text
  FROM upd
  RETURNING id, expires_at
),
ob AS (
  INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
  SELECT 'INVENTORY', $3::text, 'InventoryReserved',
         jsonb_build_object(
           'store_id', $2::text,
           'product_id', $3::text,
           'reservation_id', res.id::text,
           'qty', $1::int,
           'available_qty', upd.available_qty,
           'version', upd.version
         ),
         $6::text
  FROM upd, res
)
SELECT id, expires_at FROM res
`;

function isPoolTimeoutError(err) {
  return typeof err?.message === 'string' && /timeout exceeded when trying to connect/i.test(err.message);
}

async function lookupIdempotentReservation(pool, userId, idempotencyKey, { store_id, product_id, qty }) {
  const res = await pool.query(
    `SELECT id, store_id, product_id, qty, status
     FROM reservations
     WHERE user_id = $1 AND idempotency_key = $2`,
    [userId, idempotencyKey]
  );
  if (res.rowCount === 0) {
    return null;
  }
  const existing = res.rows[0];
  if (existing.store_id !== store_id || existing.product_id !== product_id || existing.qty !== qty) {
    return { code: 422, body: { error: 'Idempotency-Key reused with different request payload' } };
  }
  if (existing.status === 'RELEASED' || existing.status === 'EXPIRED') {
    return { code: 409, body: { error: `Reservation is no longer active (${existing.status})` } };
  }
  return { code: 200, replayed: true, body: { reservation_id: existing.id } };
}

async function isWaitingRoomEnabled(redis, storeId, productId, envProductsSet, logger) {
  if (process.env.ENABLE_WAITING_ROOM === 'true') {
    return true;
  }
  if (envProductsSet.has(productId)) {
    return true;
  }
  if (!redis) {
    return false;
  }
  try {
    const val = await redis.get(`waiting_room:config:${storeId}:${productId}`);
    return val === 'true';
  } catch (err) {
    logger.warn({ err, storeId, productId }, 'Failed to read waiting room config; failing open');
    return false;
  }
}

export async function reserveRoutes(app, { pool, redis, metrics }) {
  const ttlSeconds = Number(process.env.RESERVATION_TTL_SECONDS || 300);
  const maxWaiting = Number(process.env.DB_POOL_MAX_WAITING || 1000);
  const batchIntervalMs = Math.max(100, Number(process.env.WAITING_ROOM_BATCH_INTERVAL_MS || 5000));
  const waitingRoomRetryAfter = String(Math.max(1, Math.ceil(batchIntervalMs / 1000)));
  const envWaitingProducts = new Set(
    String(process.env.WAITING_ROOM_PRODUCTS || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean)
  );
  const rateLimitHook = createRateLimitHook({
    redis,
    limit: Number(process.env.RATE_LIMIT_RESERVE_MAX || 1000),
    windowMs: Number(process.env.RATE_LIMIT_WINDOW_MS || 60_000),
    keyPrefix: 'rl:reserve',
    logger: app.log,
  });

  // 1. Client-facing atomic single-statement CTE reservation
  app.post(
    '/api/cart/reserve',
    { preHandler: [requireAuth, rateLimitHook], schema: reserveSchema },
    async (request, reply) => {
      const { store_id, product_id, qty } = request.body;
      const userId = request.user.userId;
      const correlationId = getCorrelationId() || request.id;
      const rawIdemKey = request.headers['idempotency-key'];
      const idempotencyKey =
        typeof rawIdemKey === 'string' && rawIdemKey.trim() ? rawIdemKey.trim() : null;

      const waitingRoomActive = await isWaitingRoomEnabled(
        redis,
        store_id,
        product_id,
        envWaitingProducts,
        request.log
      );

      let usedQueueToken = false;
      if (waitingRoomActive) {
        const queueToken = request.headers['x-queue-token'];
        if (typeof queueToken !== 'string' || !queueToken.trim()) {
          return reply
            .header('Retry-After', waitingRoomRetryAfter)
            .code(429)
            .send({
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
          usedQueueToken = true;
        } catch (err) {
          return reply
            .header('Retry-After', waitingRoomRetryAfter)
            .code(429)
            .send({
              error: `Invalid or expired queue token: ${err.message}`,
              action: 'POST /api/queue/join',
            });
        }
      }

      if (pool.waitingCount >= maxWaiting) {
        metrics?.inventoryReservationsTotal.inc({ outcome: 'overloaded' });
        return reply
          .header('Retry-After', '1')
          .code(429)
          .send({ error: 'System overloaded, please retry' });
      }

      try {
        if (idempotencyKey) {
          const preCheck = await lookupIdempotentReservation(pool, userId, idempotencyKey, {
            store_id,
            product_id,
            qty,
          });
          if (preCheck) {
            if (preCheck.replayed) {
              metrics?.inventoryReservationsTotal.inc({ outcome: 'idempotent_replay' });
              reply.header('x-idempotency-replayed', 'true');
            }
            return reply.code(preCheck.code).send(preCheck.body);
          }
        }

        let cteRes;
        try {
          cteRes = await pool.query(RESERVE_CTE_SQL, [
            qty,
            store_id,
            product_id,
            userId,
            ttlSeconds,
            correlationId,
            idempotencyKey,
          ]);
        } catch (err) {
          if (err.code === '23505' && idempotencyKey) {
            const raceCheck = await lookupIdempotentReservation(pool, userId, idempotencyKey, {
              store_id,
              product_id,
              qty,
            });
            if (raceCheck) {
              if (raceCheck.replayed) {
                metrics?.inventoryReservationsTotal.inc({ outcome: 'idempotent_replay' });
                reply.header('x-idempotency-replayed', 'true');
              }
              return reply.code(raceCheck.code).send(raceCheck.body);
            }
          }
          throw err;
        }

        if (cteRes.rowCount === 0) {
          if (idempotencyKey) {
            const postCheck = await lookupIdempotentReservation(pool, userId, idempotencyKey, {
              store_id,
              product_id,
              qty,
            });
            if (postCheck) {
              if (postCheck.replayed) {
                metrics?.inventoryReservationsTotal.inc({ outcome: 'idempotent_replay' });
                reply.header('x-idempotency-replayed', 'true');
              }
              return reply.code(postCheck.code).send(postCheck.body);
            }
          }
          metrics?.inventoryReservationsTotal.inc({ outcome: 'sold_out' });
          return reply.code(409).send({ error: 'Out of stock' });
        }

        const reservation = cteRes.rows[0];
        metrics?.inventoryReservationsTotal.inc({ outcome: 'reserved' });
        if (usedQueueToken && redis) {
          redis.zrem(`queue:${store_id}:${product_id}`, userId).catch(() => {});
        }
        request.log.info(
          { store_id, product_id, qty, reservation_id: reservation.id },
          'Inventory reserved'
        );
        return reply.code(200).send({ reservation_id: reservation.id });
      } catch (err) {
        if (isPoolTimeoutError(err)) {
          metrics?.inventoryReservationsTotal.inc({ outcome: 'overloaded' });
          request.log.warn({ err }, 'DB pool timeout during reserve; shedding load with 429');
          return reply
            .header('Retry-After', '1')
            .code(429)
            .send({ error: 'System overloaded, please retry' });
        }
        throw err;
      }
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

  // 5. Internal: extend active reservation expiry during checkout
  app.post(
    '/internal/reservations/:id/extend',
    {
      preHandler: requireInternalAuth,
      schema: {
        params: reservationParamsSchema.params,
        body: {
          type: 'object',
          required: ['expires_at'],
          additionalProperties: false,
          properties: {
            expires_at: { type: 'string', minLength: 1 },
          },
        },
      },
    },
    async (request, reply) => {
      const { id } = request.params;
      const { expires_at: expiresAt } = request.body;

      if (Number.isNaN(Date.parse(expiresAt))) {
        return reply.code(400).send({ error: 'Invalid expires_at timestamp' });
      }

      const res = await pool.query(
        `UPDATE reservations
         SET expires_at = GREATEST(expires_at, $2::timestamptz)
         WHERE id = $1
           AND status = 'RESERVED'
           AND expires_at > NOW()
         RETURNING id, expires_at`,
        [id, expiresAt]
      );

      if (res.rowCount === 0) {
        return reply.code(409).send({ error: 'Reservation is not active or has expired' });
      }

      return reply.code(200).send(res.rows[0]);
    }
  );

  // 6. Nearest-store fulfillment with automatic zero-oversell fallback
  app.post(
    '/api/cart/reserve-nearest',
    { preHandler: [requireAuth, rateLimitHook], schema: reserveNearestSchema },
    async (request, reply) => {
      const { productId, qty, lat, lng, maxRadiusKm = null } = request.body;
      const userId = request.user.userId;
      const correlationId = getCorrelationId() || request.id;
      const rawIdemKey = request.headers['idempotency-key'];
      const idempotencyKey =
        typeof rawIdemKey === 'string' && rawIdemKey.trim() ? rawIdemKey.trim() : null;

      if (pool.waitingCount >= maxWaiting) {
        metrics?.inventoryReservationsTotal.inc({ outcome: 'overloaded' });
        return reply
          .header('Retry-After', '1')
          .code(429)
          .send({ error: 'System overloaded, please retry' });
      }

      const lookupNearestIdem = async () => {
        if (!idempotencyKey) return null;
        const r = await pool.query(
          `SELECT r.id, r.store_id, s.name AS store_name, r.product_id, r.qty, r.status, r.expires_at
           FROM reservations r
           LEFT JOIN stores s ON s.store_id = r.store_id
           WHERE r.user_id = $1 AND r.idempotency_key = $2`,
          [userId, idempotencyKey]
        );
        if (r.rowCount === 0) return null;
        const ex = r.rows[0];
        if (ex.product_id !== productId || ex.qty !== qty) {
          return { code: 422, body: { error: 'Idempotency-Key reused with different request payload' } };
        }
        if (ex.status === 'RELEASED' || ex.status === 'EXPIRED') {
          return { code: 409, body: { error: `Reservation is no longer active (${ex.status})` } };
        }
        return {
          code: 200,
          replayed: true,
          body: {
            reservationId: ex.id,
            storeId: ex.store_id,
            storeName: ex.store_name || ex.store_id,
            productId: ex.product_id,
            qty: ex.qty,
            status: ex.status,
            expiresAt: ex.expires_at,
          },
        };
      };

      try {
        const preCheck = await lookupNearestIdem();
        if (preCheck) {
          if (preCheck.replayed) {
            metrics?.inventoryReservationsTotal.inc({ outcome: 'idempotent_replay' });
            reply.header('x-idempotency-replayed', 'true');
          }
          return reply.code(preCheck.code).send(preCheck.body);
        }

        // Enforce per-product waiting room gate when enabled
        const activeCandidatesCheck = await pool.query(
          `SELECT store_id,
                  6371.0 * 2.0 * ASIN(SQRT(LEAST(1.0,
                    POWER(SIN(RADIANS((lat - $1::double precision) / 2.0)), 2) +
                    COS(RADIANS($1::double precision)) * COS(RADIANS(lat)) *
                    POWER(SIN(RADIANS((lng - $2::double precision) / 2.0)), 2)
                  ))) AS distance_km,
                  service_radius_km
           FROM stores
           WHERE is_active = TRUE
             AND 6371.0 * 2.0 * ASIN(SQRT(LEAST(1.0,
                   POWER(SIN(RADIANS((lat - $1::double precision) / 2.0)), 2) +
                   COS(RADIANS($1::double precision)) * COS(RADIANS(lat)) *
                   POWER(SIN(RADIANS((lng - $2::double precision) / 2.0)), 2)
                 ))) <= COALESCE($3::double precision, service_radius_km)
           ORDER BY distance_km ASC, store_id ASC`,
          [lat, lng, maxRadiusKm]
        );

        if (activeCandidatesCheck.rowCount === 0) {
          metrics?.inventoryReservationsTotal.inc({ outcome: 'sold_out' });
          return reply.code(409).send({
            error: 'No nearby store has sufficient stock',
            code: 'NO_NEARBY_STOCK',
          });
        }

        const primaryStoreId = activeCandidatesCheck.rows[0].store_id;
        const waitingRoomActive = await isWaitingRoomEnabled(
          redis,
          primaryStoreId,
          productId,
          envWaitingProducts,
          request.log
        );

        let usedQueueToken = false;
        let queueStoreId = primaryStoreId;
        if (waitingRoomActive) {
          const queueToken = request.headers['x-queue-token'];
          if (typeof queueToken !== 'string' || !queueToken.trim()) {
            return reply
              .header('Retry-After', waitingRoomRetryAfter)
              .code(429)
              .send({
                error: 'Waiting room admission required',
                action: 'POST /api/queue/join',
              });
          }
          try {
            const claims = verifyQueueToken(queueToken.trim());
            if (claims.user_id !== userId || claims.product_id !== productId) {
              return reply.code(403).send({ error: 'Queue token does not match user or SKU' });
            }
            usedQueueToken = true;
            queueStoreId = claims.store_id;
          } catch (err) {
            return reply
              .header('Retry-After', waitingRoomRetryAfter)
              .code(429)
              .send({
                error: `Invalid or expired queue token: ${err.message}`,
                action: 'POST /api/queue/join',
              });
          }
        }

        let txResult;
        try {
          txResult = await withTransaction(pool, async (client) => {
            const candRes = await client.query(
              `SELECT s.store_id,
                      s.name AS store_name,
                      6371.0 * 2.0 * ASIN(SQRT(LEAST(1.0,
                        POWER(SIN(RADIANS((s.lat - $1::double precision) / 2.0)), 2) +
                        COS(RADIANS($1::double precision)) * COS(RADIANS(s.lat)) *
                        POWER(SIN(RADIANS((s.lng - $2::double precision) / 2.0)), 2)
                      ))) AS distance_km,
                      i.available_qty
               FROM stores s
               LEFT JOIN inventory i
                 ON i.store_id = s.store_id
                AND i.product_id = $3::text
               WHERE s.is_active = TRUE
                 AND 6371.0 * 2.0 * ASIN(SQRT(LEAST(1.0,
                       POWER(SIN(RADIANS((s.lat - $1::double precision) / 2.0)), 2) +
                       COS(RADIANS($1::double precision)) * COS(RADIANS(s.lat)) *
                       POWER(SIN(RADIANS((s.lng - $2::double precision) / 2.0)), 2)
                     ))) <= COALESCE($4::double precision, s.service_radius_km)
               ORDER BY distance_km ASC, s.store_id ASC`,
              [lat, lng, productId, maxRadiusKm]
            );

            if (candRes.rowCount === 0) {
              return { soldOut: true };
            }

            const closestStoreId = candRes.rows[0].store_id;
            const stockCandidates = candRes.rows.filter(
              (c) => Number(c.available_qty ?? 0) >= qty
            );

            let attemptedStoresCount = 0;
            for (const cand of stockCandidates) {
              attemptedStoresCount++;
              const invRes = await client.query(
                `UPDATE inventory
                 SET available_qty = available_qty - $1::int,
                     reserved_qty  = reserved_qty + $1::int,
                     version       = version + 1,
                     updated_at    = NOW()
                 WHERE store_id = $2::text
                   AND product_id = $3::text
                   AND available_qty >= $1::int
                 RETURNING available_qty, reserved_qty, version`,
                [qty, cand.store_id, productId]
              );

              if (invRes.rowCount === 0) {
                continue;
              }

              const inv = invRes.rows[0];
              const resRow = await client.query(
                `INSERT INTO reservations (
                   store_id, product_id, user_id, qty, status, expires_at, idempotency_key
                 )
                 VALUES (
                   $1::text, $2::text, $3::text, $4::int, 'RESERVED',
                   NOW() + make_interval(secs => $5::int), $6::text
                 )
                 RETURNING id, status, expires_at`,
                [cand.store_id, productId, userId, qty, ttlSeconds, idempotencyKey]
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
                [
                  productId,
                  cand.store_id,
                  reservation.id,
                  qty,
                  inv.available_qty,
                  inv.version,
                  correlationId,
                ]
              );

              return {
                soldOut: false,
                body: {
                  reservationId: reservation.id,
                  storeId: cand.store_id,
                  storeName: cand.store_name,
                  distanceKm: Number(Number(cand.distance_km).toFixed(3)),
                  fallbackUsed: cand.store_id !== closestStoreId,
                  attemptedStoresCount,
                  productId,
                  qty,
                  status: reservation.status,
                  expiresAt: reservation.expires_at,
                },
              };
            }

            return { soldOut: true };
          });
        } catch (err) {
          if (err.code === '23505' && idempotencyKey) {
            const raceCheck = await lookupNearestIdem();
            if (raceCheck) {
              if (raceCheck.replayed) {
                metrics?.inventoryReservationsTotal.inc({ outcome: 'idempotent_replay' });
                reply.header('x-idempotency-replayed', 'true');
              }
              return reply.code(raceCheck.code).send(raceCheck.body);
            }
          }
          throw err;
        }

        if (txResult.soldOut) {
          metrics?.inventoryReservationsTotal.inc({ outcome: 'sold_out' });
          return reply.code(409).send({
            error: 'No nearby store has sufficient stock',
            code: 'NO_NEARBY_STOCK',
          });
        }

        if (usedQueueToken && redis) {
          redis.zrem(`queue:${queueStoreId}:${productId}`, userId).catch(() => {});
        }
        metrics?.inventoryReservationsTotal.inc({ outcome: 'reserved' });
        request.log.info(
          {
            store_id: txResult.body.storeId,
            product_id: productId,
            qty,
            reservation_id: txResult.body.reservationId,
            fallback_used: txResult.body.fallbackUsed,
          },
          'Nearest-store inventory reserved'
        );
        return reply.code(200).send(txResult.body);
      } catch (err) {
        if (isPoolTimeoutError(err)) {
          metrics?.inventoryReservationsTotal.inc({ outcome: 'overloaded' });
          request.log.warn({ err }, 'DB pool timeout during reserve-nearest; shedding load with 429');
          return reply
            .header('Retry-After', '1')
            .code(429)
            .send({ error: 'System overloaded, please retry' });
        }
        throw err;
      }
    }
  );

  // 7. Store discovery endpoint (optionally sorted by Haversine distance)
  app.get('/api/stores', { schema: storesQuerySchema }, async (request, reply) => {
    const { lat, lng } = request.query;
    const hasCoords = typeof lat === 'number' && typeof lng === 'number';

    if (hasCoords) {
      const res = await pool.query(
        `SELECT store_id AS "storeId",
                name,
                city,
                lat,
                lng,
                service_radius_km AS "serviceRadiusKm",
                ROUND((
                  6371.0 * 2.0 * ASIN(SQRT(LEAST(1.0,
                    POWER(SIN(RADIANS((lat - $1::double precision) / 2.0)), 2) +
                    COS(RADIANS($1::double precision)) * COS(RADIANS(lat)) *
                    POWER(SIN(RADIANS((lng - $2::double precision) / 2.0)), 2)
                  )))
                )::numeric, 3)::double precision AS "distanceKm"
         FROM stores
         WHERE is_active = TRUE
         ORDER BY "distanceKm" ASC, store_id ASC`,
        [lat, lng]
      );
      return reply.code(200).send({ stores: res.rows });
    }

    const res = await pool.query(
      `SELECT store_id AS "storeId",
              name,
              city,
              lat,
              lng,
              service_radius_km AS "serviceRadiusKm"
       FROM stores
       WHERE is_active = TRUE
       ORDER BY store_id ASC`
    );
    return reply.code(200).send({ stores: res.rows });
  });
}