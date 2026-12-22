import Redis from 'ioredis';

export function createRedisClient({
  url = process.env.REDIS_URL || 'redis://localhost:6379',
  logger,
  maxRetriesPerRequest = null,
  commandTimeout,
  enableOfflineQueue = true,
} = {}) {
  const options = {
    maxRetriesPerRequest,
    enableOfflineQueue,
    retryStrategy(times) {
      return Math.min(times * 100, 2000);
    },
  };

  if (typeof commandTimeout === 'number') {
    options.commandTimeout = commandTimeout;
  }

  const client = new Redis(url, options);

  client.on('error', (err) => {
    if (logger) {
      logger.error({ err }, 'Redis client error');
    } else {
      console.error('Redis client error', err);
    }
  });

  return client;
}
