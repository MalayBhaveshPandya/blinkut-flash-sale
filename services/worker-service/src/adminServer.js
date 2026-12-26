import Fastify from 'fastify';
import { randomUUID, timingSafeEqual } from 'node:crypto';
import {
  withTransaction,
  getPoolStats,
  runWithCorrelation,
  createServiceMetrics,
  registerMetricsRoute,
  registerIncidentLogger,
  PromGauge,
} from '@blinkut/shared';
import { runInvariantAudit, getAuditHistory, getRestockSuggestions } from './ops/diagnostics.js';
import { askOpsCopilot } from './ops/copilot.js';

const DLQ_STREAM = 'events:dlq';
const CATALOG_GROUP = 'cg-catalog';

function requireInternalAuth(request, reply, done) {
  const expected = process.env.INTERNAL_SERVICE_SECRET;
  if (!expected) {
    request.log.error('INTERNAL_SERVICE_SECRET is not configured');
    return reply.code(500).send({ error: 'Internal auth misconfigured' });
  }
  const provided = request.headers['x-internal-token'];
  if (typeof provided !== 'string') {
    return reply.code(401).send({ error: 'Missing internal service token' });
  }
  const expectedBuf = Buffer.from(expected);
  const providedBuf = Buffer.from(provided);
  if (expectedBuf.length !== providedBuf.length || !timingSafeEqual(expectedBuf, providedBuf)) {
    return reply.code(401).send({ error: 'Invalid internal service token' });
  }
  done();
}

function parseFields(fieldArray) {
  const fields = {};
  for (let i = 0; i < fieldArray.length; i += 2) {
    fields[fieldArray[i]] = fieldArray[i + 1];
  }
  return fields;
}

async function scanAndDeleteCache(redis, pattern) {
  let cursor = '0';
  let deleted = 0;
  do {
    const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
    cursor = nextCursor;
    if (Array.isArray(keys) && keys.length > 0) {
      deleted += await redis.del(...keys);
    }
  } while (cursor !== '0');
  return deleted;
}

export async function startAdminServer(pool, redisAdmin, logger) {
  const partitions = Number(process.env.STREAM_PARTITIONS || 8);
  const port = Number(process.env.WORKER_ADMIN_PORT || 3004);
  const host = process.env.HOST || '0.0.0.0';

  const app = Fastify({
    loggerInstance: logger,
    requestIdHeader: 'x-request-id',
    genReqId: () => randomUUID(),
    disableRequestLogging: (req) => req.url === '/health' || req.url === '/metrics',
  });

  const metrics = createServiceMetrics({
    serviceName: 'worker-service',
    pool,
    collectExtra: async ({ outboxUnpublishedEvents, dlqMessagesTotal }) => {
      try {
        const obRes = await pool.query(
          `SELECT count(*)::int AS cnt FROM outbox_events WHERE published_at IS NULL`
        );
        outboxUnpublishedEvents.set(obRes.rows[0]?.cnt ?? 0);
      } catch (err) {
        logger.warn({ err }, 'Failed to sample outbox_unpublished_events');
      }
      try {
        const dlqLen = await redisAdmin.xlen(DLQ_STREAM);
        dlqMessagesTotal.set(Number(dlqLen || 0));
      } catch (err) {
        logger.warn({ err }, 'Failed to sample dlq_messages_total');
      }
    },
  });
  const oversellGauge = new PromGauge({
    name: 'blinkut_oversell_violations',
    help: 'Latest oversell violation count from inventory_audit_runs',
    registers: [metrics.register],
  });
  registerMetricsRoute(app, metrics);
  registerIncidentLogger(app, { serviceName: 'worker-service', pool });

  // Background audit every 60s (best-effort, non-blocking)
  let auditRunning = false;
  const auditTimer = setInterval(async () => {
    if (auditRunning) return;
    auditRunning = true;
    try {
      const audit = await runInvariantAudit(pool, redisAdmin, { persist: true });
      oversellGauge.set(audit.oversellViolations);
    } catch (err) {
      logger.warn({ err }, 'Background invariant audit failed');
    } finally {
      auditRunning = false;
    }
  }, 60_000);
  auditTimer.unref();

  app.addHook('onRequest', (request, reply, done) => {
    reply.header('x-request-id', request.id);
    runWithCorrelation(request.id, done);
  });

  app.get('/health', async (_request, reply) => {
    try {
      await pool.query('SELECT 1');
      await redisAdmin.ping();
      return reply.code(200).send({
        status: 'ok',
        service: 'worker-service',
        pool: getPoolStats(pool),
      });
    } catch (err) {
      app.log.error({ err }, 'Worker health check failed');
      return reply.code(503).send({ status: 'error', service: 'worker-service' });
    }
  });

  app.get('/api/admin/dlq', { preHandler: requireInternalAuth }, async (request, reply) => {
    const limit = Math.min(Math.max(Number(request.query.limit || 50), 1), 500);
    const rawEntries = await redisAdmin.xrevrange(DLQ_STREAM, '+', '-', 'COUNT', limit);
    const entries = rawEntries.map(([id, fieldArray]) => ({
      message_id: id,
      ...parseFields(fieldArray),
    }));

    return reply.code(200).send({
      stream: DLQ_STREAM,
      count: entries.length,
      entries,
    });
  });

  app.post('/api/admin/dlq/replay', { preHandler: requireInternalAuth }, async (request, reply) => {
    const { message_ids: messageIds, all } = request.body || {};
    const hasIds = Array.isArray(messageIds) && messageIds.length > 0;
    if (all !== true && !hasIds) {
      return reply
        .code(400)
        .send({ error: 'Provide either { all: true } or a non-empty message_ids array' });
    }

    const rawEntries = await redisAdmin.xrange(DLQ_STREAM, '-', '+', 'COUNT', 500);
    const idSet = hasIds ? new Set(messageIds) : null;
    let replayedCount = 0;

    for (const [dlqId, fieldArray] of rawEntries) {
      if (idSet && !idSet.has(dlqId)) continue;
      const entry = parseFields(fieldArray);
      if (!entry.original_stream) continue;

      const createdAt = entry.created_at || entry.failed_at || new Date().toISOString();
      await redisAdmin.xadd(
        entry.original_stream,
        'MAXLEN',
        '~',
        '100000',
        '*',
        'event_id',
        entry.event_id || '',
        'event_type',
        entry.event_type || '',
        'aggregate_type',
        entry.aggregate_type || '',
        'aggregate_id',
        entry.aggregate_id || '',
        'correlation_id',
        entry.correlation_id || request.id,
        'payload',
        entry.payload || '{}',
        'created_at',
        createdAt
      );

      await redisAdmin.xdel(DLQ_STREAM, dlqId);
      replayedCount++;
    }

    return reply.code(200).send({ replayed_count: replayedCount });
  });

  app.post('/api/admin/replay/catalog', { preHandler: requireInternalAuth }, async (_request, reply) => {
    // 1. Reset durable projection + processed_events in Postgres
    await withTransaction(pool, async (client) => {
      await client.query('TRUNCATE TABLE catalog_stock_view');
      await client.query('DELETE FROM processed_events WHERE consumer_group = $1', [CATALOG_GROUP]);
    });

    // 2. Clear stale Redis catalog cache via non-blocking SCAN + DEL
    const clearedCacheKeys = await scanAndDeleteCache(redisAdmin, 'catalog:stock:*');

    // 3. Reset cg-catalog stream offsets to 0-0 across all partitions
    for (let i = 0; i < partitions; i++) {
      const stream = `events:p${i}`;
      try {
        await redisAdmin.xgroup('SETID', stream, CATALOG_GROUP, '0-0');
      } catch (err) {
        if (String(err.message).includes('NOGROUP') || String(err.message).includes('no such key')) {
          await redisAdmin.xgroup('CREATE', stream, CATALOG_GROUP, '0', 'MKSTREAM');
        } else {
          throw err;
        }
      }
    }

    return reply.code(200).send({
      status: 'replay_started',
      partitions,
      cleared_cache_keys: clearedCacheKeys,
    });
  });

  app.get('/api/audit/invariants', async (_request, reply) => {
    const audit = await runInvariantAudit(pool, redisAdmin, { persist: true });
    oversellGauge.set(audit.oversellViolations);
    return reply.code(200).send(audit);
  });

  app.get(
    '/api/audit/history',
    {
      schema: {
        querystring: {
          type: 'object',
          properties: {
            limit: { type: 'integer', minimum: 1, maximum: 100, default: 20 },
          },
        },
      },
    },
    async (request, reply) => {
      const rows = await getAuditHistory(pool, request.query.limit);
      return reply.code(200).send({ runs: rows });
    }
  );

  app.post(
    '/api/ops/ask',
    {
      schema: {
        body: {
          type: 'object',
          required: ['question'],
          additionalProperties: false,
          properties: {
            question: { type: 'string', minLength: 3, maxLength: 500 },
          },
        },
      },
    },
    async (request, reply) => {
      const result = await askOpsCopilot({
        pool,
        redis: redisAdmin,
        question: request.body.question,
        logger: request.log,
      });
      return reply.code(200).send(result);
    }
  );

  app.get(
    '/api/inventory/restock-suggestions',
    {
      schema: {
        querystring: {
          type: 'object',
          properties: {
            hours: { type: 'integer', minimum: 1, maximum: 720, default: 24 },
            targetCoverHours: { type: 'integer', minimum: 1, maximum: 720, default: 24 },
            storeId: { type: 'string', minLength: 1 },
          },
        },
      },
    },
    async (request, reply) => {
      const { hours, targetCoverHours, storeId } = request.query;
      const result = await getRestockSuggestions(pool, { hours, targetCoverHours, storeId });
      return reply.code(200).send(result);
    }
  );

  await app.listen({ port, host });
  logger.info({ port, host }, 'worker-service admin server listening');

  return async () => {
    clearInterval(auditTimer);
    await app.close();
  };
}
