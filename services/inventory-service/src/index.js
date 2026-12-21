import Fastify from 'fastify';
import { randomUUID } from 'node:crypto';
import {
  createLogger,
  createDbPool,
  getPoolStats,
  runWithCorrelation,
} from '@blinkut/shared';
import { evalRoutes } from './routes/eval.js';

const logger = createLogger('inventory-service');
const pool = createDbPool({ logger });

const app = Fastify({
  loggerInstance: logger,
  requestIdHeader: 'x-request-id',
  genReqId: () => randomUUID(),
  disableRequestLogging: (req) => req.url === '/health',
});

// Propagate correlationId through AsyncLocalStorage and echo it back to the client
app.addHook('onRequest', (req, res, done) => {
  res.header('x-request-id', req.id);
  runWithCorrelation(req.id, done);
});

app.get('/health', async (req, res) => {
  try {
    await pool.query('SELECT 1');
    return res.code(200).send({
      status: 'ok',
      service: 'inventory-service',
      pool: getPoolStats(pool),
    });
  } catch (err) {
    app.log.error({ err }, 'Health check failed');
    return res.code(503).send({ status: 'error', service: 'inventory-service' });
  }
});

await app.register(evalRoutes, { pool });

const port = Number(process.env.INVENTORY_PORT || 3001);
const host = process.env.HOST || '0.0.0.0';

async function shutdown(signal) {
  app.log.info({ signal }, 'Shutting down inventory-service');
  try {
    await app.close();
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
  app.log.info({ port, host }, 'inventory-service listening');
} catch (err) {
  app.log.fatal({ err }, 'Failed to start inventory-service');
  await pool.end();
  process.exit(1);
}