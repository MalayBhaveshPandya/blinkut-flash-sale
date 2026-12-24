import { signQueueToken } from '@blinkut/shared';
import { requireAuth } from '../middleware/auth.js';

const joinSchema = {
  body: {
    type: 'object',
    required: ['store_id', 'product_id'],
    additionalProperties: false,
    properties: {
      store_id: { type: 'string', minLength: 1 },
      product_id: { type: 'string', minLength: 1 },
    },
  },
};

const statusSchema = {
  querystring: {
    type: 'object',
    required: ['store_id', 'product_id'],
    properties: {
      store_id: { type: 'string', minLength: 1 },
      product_id: { type: 'string', minLength: 1 },
    },
  },
};

function queueKey(storeId, productId) {
  return `queue:${storeId}:${productId}`;
}

function openedAtKey(storeId, productId) {
  return `queue:opened_at:${storeId}:${productId}`;
}

function computeBatchAdmission({ rank, openedAtMs, nowMs, capacity, batchSize, batchIntervalMs }) {
  const elapsedMs = Math.max(0, nowMs - openedAtMs);
  const batchesElapsed = Math.floor(elapsedMs / batchIntervalMs);
  const admittedSlots = capacity + batchesElapsed * batchSize;
  const admitted = rank < admittedSlots;

  if (admitted) {
    return { admitted: true, estimatedWaitSeconds: 0 };
  }

  const batchesRemaining = Math.floor((rank - admittedSlots) / batchSize) + 1;
  const msIntoCurrentBatch = elapsedMs % batchIntervalMs;
  const remainingMs = Math.max(0, batchesRemaining * batchIntervalMs - msIntoCurrentBatch);
  const estimatedWaitSeconds = Math.max(1, Math.ceil(remainingMs / 1000));

  return { admitted: false, estimatedWaitSeconds };
}

export async function waitingRoomRoutes(app, { redisCache }) {
  const capacity = Number(process.env.WAITING_ROOM_CAPACITY || 50);
  const batchSize = Math.max(1, Number(process.env.WAITING_ROOM_BATCH_SIZE || 25));
  const batchIntervalMs = Math.max(100, Number(process.env.WAITING_ROOM_BATCH_INTERVAL_MS || 5000));
  const tokenTtlSeconds = Number(process.env.QUEUE_TOKEN_TTL_SECONDS || 120);

  app.post(
    '/api/queue/join',
    { preHandler: requireAuth, schema: joinSchema },
    async (request, reply) => {
      const { store_id: storeId, product_id: productId } = request.body;
      const userId = request.user.userId;
      const key = queueKey(storeId, productId);
      const openKey = openedAtKey(storeId, productId);
      const nowMs = Date.now();

      await redisCache.set(openKey, String(nowMs), 'EX', 3600, 'NX');
      await redisCache.zadd(key, 'NX', nowMs, userId);
      await redisCache.expire(key, 3600, 'NX');

      const [rawOpenedAt, rank, totalWaiting] = await Promise.all([
        redisCache.get(openKey),
        redisCache.zrank(key, userId),
        redisCache.zcard(key),
      ]);

      const openedAtMs = rawOpenedAt ? Number(rawOpenedAt) : nowMs;
      const effectiveRank = rank === null ? totalWaiting : rank;
      const position = effectiveRank + 1;
      const { admitted, estimatedWaitSeconds } = computeBatchAdmission({
        rank: effectiveRank,
        openedAtMs,
        nowMs,
        capacity,
        batchSize,
        batchIntervalMs,
      });

      return reply.code(200).send({
        store_id: storeId,
        product_id: productId,
        position,
        total_waiting: totalWaiting,
        estimated_wait_seconds: estimatedWaitSeconds,
        admitted,
        queue_token: admitted
          ? signQueueToken({ userId, storeId, productId, ttlSeconds: tokenTtlSeconds })
          : null,
      });
    }
  );

  app.get(
    '/api/queue/status',
    { preHandler: requireAuth, schema: statusSchema },
    async (request, reply) => {
      const { store_id: storeId, product_id: productId } = request.query;
      const userId = request.user.userId;
      const key = queueKey(storeId, productId);
      const openKey = openedAtKey(storeId, productId);
      const nowMs = Date.now();

      const [rawOpenedAt, rank, totalWaiting, userScore] = await Promise.all([
        redisCache.get(openKey),
        redisCache.zrank(key, userId),
        redisCache.zcard(key),
        redisCache.zscore(key, userId),
      ]);

      if (rank === null) {
        return reply.code(200).send({
          in_queue: false,
          position: null,
          total_waiting: totalWaiting,
          admitted: false,
          queue_token: null,
        });
      }

      const openedAtMs = rawOpenedAt
        ? Number(rawOpenedAt)
        : userScore
          ? Number(userScore)
          : nowMs;

      const position = rank + 1;
      const { admitted, estimatedWaitSeconds } = computeBatchAdmission({
        rank,
        openedAtMs,
        nowMs,
        capacity,
        batchSize,
        batchIntervalMs,
      });

      return reply.code(200).send({
        in_queue: true,
        position,
        total_waiting: totalWaiting,
        estimated_wait_seconds: estimatedWaitSeconds,
        admitted,
        queue_token: admitted
          ? signQueueToken({ userId, storeId, productId, ttlSeconds: tokenTtlSeconds })
          : null,
      });
    }
  );
}
