import { Registry, collectDefaultMetrics, Counter, Histogram, Gauge } from 'prom-client';
import { getPoolStats } from './db.js';

export { Gauge as PromGauge };

const IN_FLIGHT_TRACKED = Symbol('metricsInFlightTracked');
const START_TIME = Symbol('metricsStartTime');

export function createServiceMetrics({ serviceName, pool, collectExtra } = {}) {
  const register = new Registry();
  register.setDefaultLabels({ service: serviceName });
  collectDefaultMetrics({ register });

  const httpRequestsTotal = new Counter({
    name: 'http_requests_total',
    help: 'Total HTTP requests processed',
    labelNames: ['method', 'route', 'status_code'],
    registers: [register],
  });

  const httpRequestDurationSeconds = new Histogram({
    name: 'http_request_duration_seconds',
    help: 'HTTP request latency in seconds',
    labelNames: ['method', 'route', 'status_code'],
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
    registers: [register],
  });

  const httpRequestsInFlight = new Gauge({
    name: 'http_requests_in_flight',
    help: 'Current in-flight HTTP requests',
    registers: [register],
  });

  const dbPoolWaitingCount = new Gauge({
    name: 'db_pool_waiting_count',
    help: 'Clients waiting for a PostgreSQL connection',
    registers: [register],
  });

  const dbPoolTotalCount = new Gauge({
    name: 'db_pool_total_count',
    help: 'Total PostgreSQL connections in pool',
    registers: [register],
  });

  const dbPoolIdleCount = new Gauge({
    name: 'db_pool_idle_count',
    help: 'Idle PostgreSQL connections in pool',
    registers: [register],
  });

  const inventoryReservationsTotal = new Counter({
    name: 'inventory_reservations_total',
    help: 'Reservation outcomes',
    labelNames: ['outcome'],
    registers: [register],
  });

  const catalogCacheRequestsTotal = new Counter({
    name: 'catalog_cache_requests_total',
    help: 'Catalog Redis cache outcomes',
    labelNames: ['outcome'],
    registers: [register],
  });

  const outboxUnpublishedEvents = new Gauge({
    name: 'outbox_unpublished_events',
    help: 'Unpublished rows currently queued in outbox_events',
    registers: [register],
  });

  const dlqMessagesTotal = new Gauge({
    name: 'dlq_messages_total',
    help: 'Current messages in events:dlq stream',
    registers: [register],
  });

  async function scrape() {
    if (pool) {
      const stats = getPoolStats(pool);
      dbPoolWaitingCount.set(stats.waitingCount);
      dbPoolTotalCount.set(stats.totalCount);
      dbPoolIdleCount.set(stats.idleCount);
    }
    if (typeof collectExtra === 'function') {
      await collectExtra({ outboxUnpublishedEvents, dlqMessagesTotal });
    }
    return register.metrics();
  }

  return {
    register,
    httpRequestsTotal,
    httpRequestDurationSeconds,
    httpRequestsInFlight,
    inventoryReservationsTotal,
    catalogCacheRequestsTotal,
    outboxUnpublishedEvents,
    dlqMessagesTotal,
    scrape,
  };
}

export function registerMetricsRoute(app, metrics) {
  app.addHook('onRequest', (request, _reply, done) => {
    const route = request.routeOptions?.url || request.url;
    if (route === '/health' || route === '/metrics') {
      done();
      return;
    }
    request[START_TIME] = process.hrtime.bigint();
    if (!request[IN_FLIGHT_TRACKED]) {
      request[IN_FLIGHT_TRACKED] = true;
      metrics.httpRequestsInFlight.inc();
    }
    done();
  });

  function decrementInFlight(request) {
    if (request[IN_FLIGHT_TRACKED]) {
      request[IN_FLIGHT_TRACKED] = false;
      metrics.httpRequestsInFlight.dec();
    }
  }

  app.addHook('onResponse', (request, reply, done) => {
    decrementInFlight(request);
    const startNs = request[START_TIME];
    if (startNs !== undefined) {
      const durationSec = Number(process.hrtime.bigint() - startNs) / 1e9;
      const route = request.routeOptions?.url || 'unmatched';
      const labels = {
        method: request.method,
        route,
        status_code: String(reply.statusCode),
      };
      metrics.httpRequestsTotal.inc(labels);
      metrics.httpRequestDurationSeconds.observe(labels, durationSec);
    }
    done();
  });

  app.addHook('onRequestAbort', (request, done) => {
    decrementInFlight(request);
    done();
  });

  app.get('/metrics', async (_request, reply) => {
    const body = await metrics.scrape();
    return reply.header('Content-Type', metrics.register.contentType).code(200).send(body);
  });
}
