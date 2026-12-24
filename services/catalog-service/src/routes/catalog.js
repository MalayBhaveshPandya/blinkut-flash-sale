import { createRateLimitHook } from '@blinkut/shared';
import { stockCacheKey, setStockCacheIfNewer } from '../cache.js';

const singleParamsSchema = {
  params: {
    type: 'object',
    required: ['storeId', 'productId'],
    properties: {
      storeId: { type: 'string', minLength: 1 },
      productId: { type: 'string', minLength: 1 },
    },
  },
};

const queryLookupSchema = {
  querystring: {
    type: 'object',
    required: ['store_id', 'product_id'],
    properties: {
      store_id: { type: 'string', minLength: 1 },
      product_id: { type: 'string', minLength: 1 },
    },
  },
};

const listStoreSchema = {
  params: {
    type: 'object',
    required: ['storeId'],
    properties: {
      storeId: { type: 'string', minLength: 1 },
    },
  },
  querystring: {
    type: 'object',
    properties: {
      limit: { type: 'integer', minimum: 1, maximum: 100, default: 20 },
      offset: { type: 'integer', minimum: 0, default: 0 },
    },
  },
};

async function readStockWithCache({
  pool,
  redisCache,
  storeId,
  productId,
  cacheTtlSeconds,
  logger,
  metrics,
}) {
  const key = stockCacheKey(storeId, productId);
  let redisHealthy = true;

  try {
    const cached = await redisCache.get(key);
    if (cached) {
      metrics?.catalogCacheRequestsTotal.inc({ outcome: 'hit' });
      return { hit: true, cacheHeader: 'HIT', row: JSON.parse(cached) };
    }
  } catch (err) {
    redisHealthy = false;
    logger.warn({ err, storeId, productId }, 'Redis cache read failed; bypassing to Postgres');
  }

  metrics?.catalogCacheRequestsTotal.inc({ outcome: redisHealthy ? 'miss' : 'bypass' });

  const dbRes = await pool.query(
    `SELECT store_id, product_id, available_qty, version, last_event_id, updated_at
     FROM catalog_stock_view
     WHERE store_id = $1 AND product_id = $2`,
    [storeId, productId]
  );

  if (dbRes.rowCount === 0) {
    return { hit: false, cacheHeader: redisHealthy ? 'MISS' : 'BYPASS', row: null };
  }

  const row = dbRes.rows[0];
  if (redisHealthy) {
    try {
      await setStockCacheIfNewer(redisCache, key, row, cacheTtlSeconds);
    } catch (err) {
      logger.warn({ err, storeId, productId }, 'Redis cache populate failed on MISS');
    }
  }

  return {
    hit: false,
    cacheHeader: redisHealthy ? 'MISS' : 'BYPASS',
    row,
  };
}

export async function catalogRoutes(app, { pool, redisCache, metrics }) {
  const cacheTtlSeconds = Number(process.env.CATALOG_CACHE_TTL_SECONDS || 15);
  const listCacheTtlSeconds = Number(process.env.CATALOG_LIST_CACHE_TTL_SECONDS || 5);
  const rateLimitHook = createRateLimitHook({
    redis: redisCache,
    limit: Number(process.env.RATE_LIMIT_CATALOG_MAX || 2000),
    windowMs: Number(process.env.RATE_LIMIT_WINDOW_MS || 60_000),
    keyPrefix: 'rl:catalog',
    logger: app.log,
  });

  app.get(
    '/api/catalog/stores/:storeId/products/:productId',
    { preHandler: rateLimitHook, schema: singleParamsSchema },
    async (request, reply) => {
      const { storeId, productId } = request.params;
      const result = await readStockWithCache({
        pool,
        redisCache,
        storeId,
        productId,
        cacheTtlSeconds,
        logger: request.log,
        metrics,
      });

      if (!result.row) {
        return reply.header('x-cache', result.cacheHeader).code(404).send({ error: 'Product not found' });
      }

      return reply.header('x-cache', result.cacheHeader).code(200).send(result.row);
    }
  );

  app.get('/api/catalog', { preHandler: rateLimitHook, schema: queryLookupSchema }, async (request, reply) => {
    const { store_id: storeId, product_id: productId } = request.query;
    const result = await readStockWithCache({
      pool,
      redisCache,
      storeId,
      productId,
      cacheTtlSeconds,
      logger: request.log,
      metrics,
    });

    if (!result.row) {
      return reply.header('x-cache', result.cacheHeader).code(404).send({ error: 'Product not found' });
    }

    return reply.header('x-cache', result.cacheHeader).code(200).send(result.row);
  });

  const listStoreProductsHandler = async (request, reply) => {
    const { storeId } = request.params;
    const limit = Number(request.query.limit ?? 20);
    const offset = Number(request.query.offset ?? 0);
    const cacheKey = `catalog:store:${storeId}:limit:${limit}:offset:${offset}`;
    let redisHealthy = true;

    try {
      const cached = await redisCache.get(cacheKey);
      if (cached) {
        metrics?.catalogCacheRequestsTotal.inc({ outcome: 'hit' });
        return reply.header('x-cache', 'HIT').code(200).send(JSON.parse(cached));
      }
    } catch (err) {
      redisHealthy = false;
      request.log.warn({ err, storeId, limit, offset }, 'Redis store list read failed; bypassing to Postgres');
    }

    metrics?.catalogCacheRequestsTotal.inc({ outcome: redisHealthy ? 'miss' : 'bypass' });

    const res = await pool.query(
      `SELECT store_id, product_id, available_qty, version, last_event_id, updated_at
       FROM catalog_stock_view
       WHERE store_id = $1
       ORDER BY product_id ASC
       LIMIT $2 OFFSET $3`,
      [storeId, limit, offset]
    );

    const payload = {
      store_id: storeId,
      limit,
      offset,
      items: res.rows,
    };

    if (redisHealthy) {
      try {
        await redisCache.set(cacheKey, JSON.stringify(payload), 'EX', listCacheTtlSeconds);
      } catch (err) {
        request.log.warn({ err, storeId, limit, offset }, 'Redis store list populate failed');
      }
    }

    return reply
      .header('x-cache', redisHealthy ? 'MISS' : 'BYPASS')
      .code(200)
      .send(payload);
  };

  app.get(
    '/api/catalog/stores/:storeId/products',
    { preHandler: rateLimitHook, schema: listStoreSchema },
    listStoreProductsHandler
  );

  app.get(
    '/api/stores/:storeId/products',
    { preHandler: rateLimitHook, schema: listStoreSchema },
    listStoreProductsHandler
  );
}
