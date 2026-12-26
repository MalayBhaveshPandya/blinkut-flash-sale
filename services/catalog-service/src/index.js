import Fastify from 'fastify';
import fastifySwagger from '@fastify/swagger';
import fastifySwaggerUi from '@fastify/swagger-ui';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import {
  createLogger,
  createDbPool,
  getPoolStats,
  createRedisClient,
  runWithCorrelation,
  createServiceMetrics,
  registerMetricsRoute,
  registerIncidentLogger,
} from '@blinkut/shared';
import { catalogRoutes } from './routes/catalog.js';
import { waitingRoomRoutes } from './routes/waitingRoom.js';
import { startCatalogProjector } from './consumers/catalogProjector.js';

const logger = createLogger('catalog-service');
const pool = createDbPool({ logger });

const redisCache = createRedisClient({
  logger,
  commandTimeout: 1000,
  maxRetriesPerRequest: 1,
  enableOfflineQueue: false,
});

const redisConsumer = createRedisClient({
  logger,
  maxRetriesPerRequest: null,
  enableOfflineQueue: true,
});

const app = Fastify({
  loggerInstance: logger,
  requestIdHeader: 'x-request-id',
  genReqId: () => randomUUID(),
  disableRequestLogging: (req) => req.url === '/health' || req.url === '/metrics',
});

const metrics = createServiceMetrics({ serviceName: 'catalog-service', pool });
registerMetricsRoute(app, metrics);
registerIncidentLogger(app, { serviceName: 'catalog-service', pool });

app.addHook('onRequest', (request, reply, done) => {
  reply.header('x-request-id', request.id);
  runWithCorrelation(request.id, done);
});

app.get('/health', async (_request, reply) => {
  try {
    await pool.query('SELECT 1');
  } catch (err) {
    app.log.error({ err }, 'Postgres health check failed');
    return reply.code(503).send({
      status: 'error',
      service: 'catalog-service',
      postgres: 'down',
    });
  }

  let redisStatus = 'ok';
  try {
    await redisCache.ping();
  } catch (err) {
    redisStatus = 'down';
    app.log.warn({ err }, 'Redis health check failed; operating in degraded mode');
  }

  return reply.code(200).send({
    status: redisStatus === 'ok' ? 'ok' : 'degraded',
    service: 'catalog-service',
    postgres: 'ok',
    redis: redisStatus,
    pool: getPoolStats(pool),
  });
});

await app.register(fastifySwagger, {
  mode: 'static',
  specification: {
    path: fileURLToPath(new URL('./openapi.json', import.meta.url)),
  },
});

await app.register(fastifySwaggerUi, {
  routePrefix: '/docs',
  uiConfig: {
    docExpansion: 'list',
    deepLinking: true,
  },
});

app.get('/openapi.json', async (_request, reply) => {
  return reply.code(200).send(app.swagger());
});

await app.register(catalogRoutes, { pool, redisCache, metrics });
await app.register(waitingRoomRoutes, { redisCache });

const stopProjector = startCatalogProjector(pool, redisConsumer, redisCache, logger);

const port = Number(process.env.CATALOG_PORT || 3003);
const host = process.env.HOST || '0.0.0.0';

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  app.log.info({ signal }, 'Shutting down catalog-service');
  try {
    await stopProjector();
    await app.close();
    await Promise.all([
      redisCache.quit().catch(() => redisCache.disconnect()),
      redisConsumer.quit().catch(() => redisConsumer.disconnect()),
    ]);
    await pool.end();
    process.exit(0);
  } catch (err) {
    app.log.error({ err }, 'Error during shutdown');
    process.exit(1);
  }
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

try {
  await app.listen({ port, host });
  app.log.info({ port, host }, 'catalog-service listening');
} catch (err) {
  app.log.fatal({ err }, 'Failed to start catalog-service');
  await stopProjector();
  await Promise.all([
    redisCache.quit().catch(() => redisCache.disconnect()),
    redisConsumer.quit().catch(() => redisConsumer.disconnect()),
  ]);
  await pool.end();
  process.exit(1);
}
