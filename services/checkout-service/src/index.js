import Fastify from 'fastify';
import { randomUUID } from 'node:crypto';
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
import { checkoutRoutes } from './routes/checkout.js';
import { webhookRoutes } from './routes/webhook.js';
import { evalRoutes } from './routes/eval.js';
import { startOrderTimeoutSweeper } from './workers/timeoutSweeper.js';

const logger = createLogger('checkout-service');
const pool = createDbPool({ logger });
const redisClient = createRedisClient({
  logger,
  commandTimeout: 1000,
  maxRetriesPerRequest: 1,
  enableOfflineQueue: false,
});

const app = Fastify({
  loggerInstance: logger,
  requestIdHeader: 'x-request-id',
  genReqId: () => randomUUID(),
  disableRequestLogging: (req) => req.url === '/health' || req.url === '/metrics',
});

const metrics = createServiceMetrics({ serviceName: 'checkout-service', pool });
registerMetricsRoute(app, metrics);
registerIncidentLogger(app, { serviceName: 'checkout-service', pool });

app.addHook('onRequest', (request, reply, done) => {
  reply.header('x-request-id', request.id);
  runWithCorrelation(request.id, done);
});

app.get('/health', async (_request, reply) => {
  try {
    await pool.query('SELECT 1');
    return reply.code(200).send({
      status: 'ok',
      service: 'checkout-service',
      pool: getPoolStats(pool),
    });
  } catch (err) {
    app.log.error({ err }, 'Health check failed');
    return reply.code(503).send({ status: 'error', service: 'checkout-service' });
  }
});

await app.register(checkoutRoutes, { pool, redis: redisClient });
await app.register(webhookRoutes, { pool });
await app.register(evalRoutes);

const stopSweeper = startOrderTimeoutSweeper(pool, logger);

const port = Number(process.env.CHECKOUT_PORT || 3002);
const host = process.env.HOST || '0.0.0.0';

async function shutdown(signal) {
  app.log.info({ signal }, 'Shutting down checkout-service');
  stopSweeper();
  try {
    await app.close();
    await redisClient.quit().catch(() => redisClient.disconnect());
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
  app.log.info({ port, host }, 'checkout-service listening');
} catch (err) {
  app.log.fatal({ err }, 'Failed to start checkout-service');
  stopSweeper();
  await redisClient.quit().catch(() => redisClient.disconnect());
  await pool.end();
  process.exit(1);
}
