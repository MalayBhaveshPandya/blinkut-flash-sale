import { randomUUID } from 'node:crypto';
import { withTransaction, runWithCorrelation } from '@blinkut/shared';

const CONSUMER_GROUP = 'cg-notifications';
const DLQ_STREAM = 'events:dlq';

function parseFields(fieldArray) {
  const fields = {};
  for (let i = 0; i < fieldArray.length; i += 2) {
    fields[fieldArray[i]] = fieldArray[i + 1];
  }
  return fields;
}

export function getPartitionStreams(partitions) {
  return Array.from({ length: partitions }, (_, i) => `events:p${i}`);
}

export async function ensureConsumerGroups(redis, partitions, logger) {
  const streams = getPartitionStreams(partitions);
  for (const stream of streams) {
    try {
      await redis.xgroup('CREATE', stream, CONSUMER_GROUP, '0', 'MKSTREAM');
    } catch (err) {
      if (!String(err.message).includes('BUSYGROUP')) {
        throw err;
      }
    }
  }
  logger.info({ consumerGroup: CONSUMER_GROUP, partitions }, 'Redis Stream consumer groups ready');
}

async function sendToDlq(redis, stream, messageId, fields, errorMessage) {
  await redis.xadd(
    DLQ_STREAM,
    'MAXLEN',
    '~',
    '100000',
    '*',
    'consumer_group',
    CONSUMER_GROUP,
    'original_stream',
    stream,
    'original_message_id',
    messageId,
    'event_id',
    fields.event_id || '',
    'event_type',
    fields.event_type || '',
    'aggregate_type',
    fields.aggregate_type || '',
    'aggregate_id',
    fields.aggregate_id || '',
    'correlation_id',
    fields.correlation_id || '',
    'payload',
    fields.payload || '{}',
    'error',
    errorMessage,
    'failed_at',
    new Date().toISOString()
  );
  await redis.xack(stream, CONSUMER_GROUP, messageId);
}

async function getDeliveryCount(redis, stream, messageId) {
  const pending = await redis.xpending(stream, CONSUMER_GROUP, messageId, messageId, 1);
  if (!Array.isArray(pending) || pending.length === 0) {
    return 1;
  }
  return Number(pending[0][3] || 1);
}

async function handleMessage({ pool, redis, logger, stream, messageId, fieldArray, isReclaimed, maxRetries }) {
  const fields = parseFields(fieldArray);
  const correlationId = fields.correlation_id || `worker-${randomUUID().slice(0, 8)}`;

  await runWithCorrelation(correlationId, async () => {
    // Skip XPENDING RTT on fresh '>' deliveries (delivery count is 1)
    if (isReclaimed) {
      const deliveries = await getDeliveryCount(redis, stream, messageId);
      if (deliveries > maxRetries) {
        logger.warn(
          { stream, messageId, event_id: fields.event_id, deliveries, maxRetries },
          'Message exceeded max retries; routing to DLQ'
        );
        await sendToDlq(
          redis,
          stream,
          messageId,
          fields,
          `Exceeded max retries (${maxRetries})`
        );
        return;
      }
    }

    try {
      const eventId = fields.event_id || `${stream}:${messageId}`;

      await withTransaction(pool, async (client) => {
        const dedupRes = await client.query(
          `INSERT INTO processed_events (consumer_group, event_id)
           VALUES ($1, $2)
           ON CONFLICT (consumer_group, event_id) DO NOTHING
           RETURNING event_id`,
          [CONSUMER_GROUP, eventId]
        );

        if (dedupRes.rowCount === 0) {
          logger.debug({ stream, messageId, event_id: eventId }, 'Duplicate event skipped');
          return;
        }

        const payload = fields.payload ? JSON.parse(fields.payload) : {};

        if (fields.event_type === 'NotificationTestFailure') {
          throw new Error(payload.reason || 'Simulated notification failure');
        }

        logger.info(
          {
            stream,
            messageId,
            event_id: eventId,
            event_type: fields.event_type,
            aggregate_type: fields.aggregate_type,
            aggregate_id: fields.aggregate_id,
            payload,
          },
          'Notification processed'
        );
      });

      await redis.xack(stream, CONSUMER_GROUP, messageId);
    } catch (err) {
      logger.error(
        { err, stream, messageId, event_id: fields.event_id },
        'Failed to process stream message; leaving pending for retry'
      );
    }
  });
}

export function startNotificationWorker(
  pool,
  redis,
  logger,
  {
    partitions = Number(process.env.STREAM_PARTITIONS || 8),
    maxRetries = Number(process.env.WORKER_MAX_RETRIES || 3),
    claimIdleMs = Number(process.env.WORKER_CLAIM_IDLE_MS || 5000),
  } = {}
) {
  const consumerId = `worker-${process.pid}-${randomUUID().slice(0, 6)}`;
  const streams = getPartitionStreams(partitions);
  const newIds = streams.map(() => '>');

  let stopped = false;
  let lastClaimAt = 0;

  async function loop() {
    await ensureConsumerGroups(redis, partitions, logger);

    while (!stopped) {
      try {
        // 1. Read fresh messages across all partitions
        const response = await redis.xreadgroup(
          'GROUP',
          CONSUMER_GROUP,
          consumerId,
          'COUNT',
          20,
          'BLOCK',
          1000,
          'STREAMS',
          ...streams,
          ...newIds
        );

        if (Array.isArray(response)) {
          for (const [stream, entries] of response) {
            for (const [messageId, fieldArray] of entries) {
              if (stopped) break;
              await handleMessage({
                pool,
                redis,
                logger,
                stream,
                messageId,
                fieldArray,
                isReclaimed: false,
                maxRetries,
              });
            }
          }
        }

        // 2. Periodically reclaim idle pending messages for retry / DLQ routing
        const now = Date.now();
        if (!stopped && now - lastClaimAt >= Math.min(claimIdleMs, 1000)) {
          lastClaimAt = now;
          for (const stream of streams) {
            if (stopped) break;
            const claimed = await redis.xautoclaim(
              stream,
              CONSUMER_GROUP,
              consumerId,
              claimIdleMs,
              '0-0',
              'COUNT',
              20
            );
            const entries = Array.isArray(claimed) ? claimed[1] : [];
            for (const [messageId, fieldArray] of entries) {
              if (stopped) break;
              await handleMessage({
                pool,
                redis,
                logger,
                stream,
                messageId,
                fieldArray,
                isReclaimed: true,
                maxRetries,
              });
            }
          }
        }
      } catch (err) {
        if (stopped) break;
        if (err?.message?.includes('NOGROUP')) {
          logger.warn({ err }, 'Redis consumer group missing (NOGROUP); recreating groups');
          try {
            await ensureConsumerGroups(redis, partitions, logger);
          } catch (recreateErr) {
            logger.error({ err: recreateErr }, 'Failed to recreate consumer groups');
          }
          await new Promise((r) => setTimeout(r, 200));
          continue;
        }
        logger.error({ err }, 'Notification worker loop error');
        await new Promise((r) => setTimeout(r, 500));
      }
    }
  }

  const loopPromise = loop();

  return async () => {
    stopped = true;
    await loopPromise;
  };
}
