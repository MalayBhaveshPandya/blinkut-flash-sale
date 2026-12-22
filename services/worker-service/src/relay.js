import { withTransaction } from '@blinkut/shared';

const BATCH_SIZE = 100;
const STREAM_MAXLEN = '100000';

export function hashPartitionKey(key, partitions) {
  let hash = 2166136261;
  for (let i = 0; i < key.length; i++) {
    hash ^= key.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0) % partitions;
}

export function getStreamName(partitionKey, partitions) {
  const partition = hashPartitionKey(String(partitionKey), partitions);
  return `events:p${partition}`;
}

export async function relayOutboxBatch(pool, redis, logger, { partitions = 8 } = {}) {
  const relayedCount = await withTransaction(pool, async (client) => {
    const res = await client.query(
      `SELECT id, aggregate_type, aggregate_id, event_type, payload, correlation_id, created_at
       FROM outbox_events
       WHERE published_at IS NULL
       ORDER BY id ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [BATCH_SIZE]
    );

    if (res.rowCount === 0) {
      return 0;
    }

    const pipeline = redis.pipeline();
    const ids = [];

    for (const row of res.rows) {
      const partitionKey = String(row.payload?.product_id || row.aggregate_id);
      const streamKey = getStreamName(partitionKey, partitions);
      const createdAtIso =
        row.created_at instanceof Date ? row.created_at.toISOString() : String(row.created_at);

      pipeline.xadd(
        streamKey,
        'MAXLEN',
        '~',
        STREAM_MAXLEN,
        '*',
        'event_id',
        String(row.id),
        'event_type',
        row.event_type,
        'aggregate_type',
        row.aggregate_type,
        'aggregate_id',
        row.aggregate_id,
        'correlation_id',
        row.correlation_id,
        'payload',
        JSON.stringify(row.payload),
        'created_at',
        createdAtIso
      );

      ids.push(row.id);
    }

    const results = await pipeline.exec();
    if (!results) {
      throw new Error('Redis pipeline returned null');
    }
    for (const [err] of results) {
      if (err) throw err;
    }

    await client.query(
      `UPDATE outbox_events
       SET published_at = NOW()
       WHERE id = ANY($1::bigint[])`,
      [ids]
    );

    return res.rowCount;
  });

  if (relayedCount > 0) {
    logger.info({ relayedCount }, 'Relayed outbox events to Redis Streams');
  }

  return relayedCount;
}

export function startOutboxRelay(
  pool,
  redis,
  logger,
  {
    partitions = Number(process.env.STREAM_PARTITIONS || 8),
    pollIntervalMs = Number(process.env.OUTBOX_POLL_INTERVAL_MS || 500),
  } = {}
) {
  let stopped = false;
  let timer = null;

  async function loop() {
    while (!stopped) {
      let count = 0;
      try {
        count = await relayOutboxBatch(pool, redis, logger, { partitions });
      } catch (err) {
        logger.error({ err }, 'Outbox relay batch failed');
      }

      if (stopped) break;

      // Burst drain immediately when a full batch of 100 was relayed
      if (count === BATCH_SIZE) {
        continue;
      }

      await new Promise((resolve) => {
        timer = setTimeout(resolve, pollIntervalMs);
        timer.unref();
      });
    }
  }

  const loopPromise = loop();

  return async () => {
    stopped = true;
    if (timer) clearTimeout(timer);
    await loopPromise;
  };
}
