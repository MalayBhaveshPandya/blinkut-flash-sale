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

export async function waitingRoomRoutes(app, { redisCache }) {
  const capacity = Number(process.env.WAITING_ROOM_CAPACITY || 50);
  const tokenTtlSeconds = Number(process.env.QUEUE_TOKEN_TTL_SECONDS || 120);

  app.post(
    '/api/queue/join',
    { preHandler: requireAuth, schema: joinSchema },
    async (request, reply) => {
      const { store_id: storeId, product_id: productId } = request.body;
      const userId = request.user.userId;
      const key = queueKey(storeId, productId);

      // Idempotent ZADD NX + refresh 3600s TTL
      await redisCache.zadd(key, 'NX', Date.now(), userId);
      await redisCache.expire(key, 3600);

      const [rank, totalWaiting] = await Promise.all([
        redisCache.zrank(key, userId),
        redisCache.zcard(key),
      ]);

      const position = rank === null ? totalWaiting : rank + 1;
      const admitted = rank !== null && rank < capacity;
      const estimatedWaitSeconds = admitted ? 0 : Math.ceil((position - capacity) / 10);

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

      const [rank, totalWaiting] = await Promise.all([
        redisCache.zrank(key, userId),
        redisCache.zcard(key),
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

      const position = rank + 1;
      const admitted = rank < capacity;

      return reply.code(200).send({
        in_queue: true,
        position,
        total_waiting: totalWaiting,
        estimated_wait_seconds: admitted ? 0 : Math.ceil((position - capacity) / 10),
        admitted,
        queue_token: admitted
          ? signQueueToken({ userId, storeId, productId, ttlSeconds: tokenTtlSeconds })
          : null,
      });
    }
  );
}
