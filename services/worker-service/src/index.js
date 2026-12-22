import { createLogger, createDbPool, createRedisClient } from '@blinkut/shared';
import { startOutboxRelay } from './relay.js';
import { startNotificationWorker } from './consumers/notificationWorker.js';

const logger = createLogger('worker-service');
const pool = createDbPool({ logger });

// Fail-fast Redis client for outbox relay (well below Postgres 5s idle_in_transaction_session_timeout)
const redisRelay = createRedisClient({
  logger,
  commandTimeout: 2000,
  maxRetriesPerRequest: 1,
  enableOfflineQueue: false,
});

// Blocking-safe Redis client for XREADGROUP BLOCK 1000 consumer loop
const redisConsumer = createRedisClient({
  logger,
  maxRetriesPerRequest: null,
  enableOfflineQueue: true,
});

const stopRelay = startOutboxRelay(pool, redisRelay, logger);
const stopWorker = startNotificationWorker(pool, redisConsumer, logger);

logger.info('worker-service started (outbox relay + cg-notifications consumer)');

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info({ signal }, 'Shutting down worker-service');

  try {
    await Promise.all([stopRelay(), stopWorker()]);
    await Promise.all([
      redisRelay.quit().catch(() => redisRelay.disconnect()),
      redisConsumer.quit().catch(() => redisConsumer.disconnect()),
    ]);
    await pool.end();
    process.exit(0);
  } catch (err) {
    logger.error({ err }, 'Error during worker-service shutdown');
    process.exit(1);
  }
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
