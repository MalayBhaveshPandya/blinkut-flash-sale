import { randomUUID } from 'node:crypto';
import { withTransaction, runWithCorrelation } from '@blinkut/shared';
import { stockCacheKey, setStockCacheIfNewer } from '../cache.js';

const CONSUMER_GROUP = 'cg-catalog';
const DLQ_STREAM = 'events:dlq';
const INVENTORY_EVENTS = new Set([
  'InventorySeeded',
  'InventoryReserved',
  'InventoryConfirmed',
  'InventoryReleased',
  'InventoryExpired',
]);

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

export async function ensureCatalogConsumerGroups(redis, partitions, logger) {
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
  logger.info({ consumerGroup: CONSUMER_GROUP, partitions }, 'Catalog stream consumer groups ready');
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

async function handleMessage({
  pool,
  redisConsumer,
  redisCache,
  logger,
  stream,
  messageId,
  fieldArray,
  isReclaimed,
  maxRetries,
  cacheTtlSeconds,
}) {
  const fields = parseFields(fieldArray);
  const correlationId = fields.correlation_id || `catalog-proj-${randomUUID().slice(0, 8)}`;

  await runWithCorrelation(correlationId, async () => {
    if (isReclaimed) {
      const deliveries = await getDeliveryCount(redisConsumer, stream, messageId);
      if (deliveries > maxRetries) {
        logger.warn(
          { stream, messageId, event_id: fields.event_id, deliveries, maxRetries },
          'Catalog projection exceeded max retries; routing to DLQ'
        );
        await sendToDlq(
          redisConsumer,
          stream,
          messageId,
          fields,
          `Exceeded max retries (${maxRetries})`
        );
        return;
      }
    }

    if (!INVENTORY_EVENTS.has(fields.event_type)) {
      await redisConsumer.xack(stream, CONSUMER_GROUP, messageId);
      return;
    }

    let projectedRow = null;
    try {
      const eventId = fields.event_id || `${stream}:${messageId}`;
      const lastEventId = /^\d+$/.test(String(fields.event_id)) ? Number(fields.event_id) : null;

      await withTransaction(pool, async (client) => {
        const dedupRes = await client.query(
          `INSERT INTO processed_events (consumer_group, event_id)
           VALUES ($1, $2)
           ON CONFLICT (consumer_group, event_id) DO NOTHING
           RETURNING event_id`,
          [CONSUMER_GROUP, eventId]
        );

        if (dedupRes.rowCount === 0) {
          return;
        }

        const payload = fields.payload ? JSON.parse(fields.payload) : {};
        const { store_id: storeId, product_id: productId, available_qty: availableQty, version } =
          payload;

        if (
          typeof storeId !== 'string' ||
          typeof productId !== 'string' ||
          !Number.isInteger(availableQty) ||
          !Number.isInteger(version)
        ) {
          throw new Error(`Invalid inventory event payload for ${fields.event_type}`);
        }

        const upsertRes = await client.query(
          `INSERT INTO catalog_stock_view (store_id, product_id, available_qty, version, last_event_id, updated_at)
           VALUES ($1, $2, $3, $4, $5, NOW())
           ON CONFLICT (store_id, product_id)
           DO UPDATE SET
             available_qty = EXCLUDED.available_qty,
             version = EXCLUDED.version,
             last_event_id = EXCLUDED.last_event_id,
             updated_at = NOW()
           WHERE catalog_stock_view.version < EXCLUDED.version
           RETURNING store_id, product_id, available_qty, version, last_event_id, updated_at`,
          [storeId, productId, availableQty, version, lastEventId]
        );

        if (upsertRes.rowCount > 0) {
          projectedRow = upsertRes.rows[0];
        }
      });

      // Best-effort cache write-through outside DB transaction; warn & continue on Redis hiccup
      if (projectedRow) {
        try {
          await setStockCacheIfNewer(
            redisCache,
            stockCacheKey(projectedRow.store_id, projectedRow.product_id),
            projectedRow,
            cacheTtlSeconds
          );
        } catch (cacheErr) {
          logger.warn(
            { err: cacheErr, store_id: projectedRow.store_id, product_id: projectedRow.product_id },
            'Failed to update catalog Redis cache; continuing to XACK'
          );
        }
      }

      await redisConsumer.xack(stream, CONSUMER_GROUP, messageId);
    } catch (err) {
      logger.error(
        { err, stream, messageId, event_id: fields.event_id },
        'Failed to project inventory event; leaving pending for retry'
      );
    }
  });
}

export function startCatalogProjector(
  pool,
  redisConsumer,
  redisCache,
  logger,
  {
    partitions = Number(process.env.STREAM_PARTITIONS || 8),
    maxRetries = Number(process.env.WORKER_MAX_RETRIES || 3),
    claimIdleMs = Number(process.env.WORKER_CLAIM_IDLE_MS || 5000),
    cacheTtlSeconds = Number(process.env.CATALOG_CACHE_TTL_SECONDS || 15),
  } = {}
) {
  const consumerId = `catalog-${process.pid}-${randomUUID().slice(0, 6)}`;
  const streams = getPartitionStreams(partitions);
  const newIds = streams.map(() => '>');

  let stopped = false;
  let lastClaimAt = 0;

  async function loop() {
    await ensureCatalogConsumerGroups(redisConsumer, partitions, logger);

    while (!stopped) {
      try {
        const response = await redisConsumer.xreadgroup(
          'GROUP',
          CONSUMER_GROUP,
          consumerId,
          'COUNT',
          50,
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
                redisConsumer,
                redisCache,
                logger,
                stream,
                messageId,
                fieldArray,
                isReclaimed: false,
                maxRetries,
                cacheTtlSeconds,
              });
            }
          }
        }

        const now = Date.now();
        if (!stopped && now - lastClaimAt >= Math.min(claimIdleMs, 1000)) {
          lastClaimAt = now;
          for (const stream of streams) {
            if (stopped) break;
            const claimed = await redisConsumer.xautoclaim(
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
                redisConsumer,
                redisCache,
                logger,
                stream,
                messageId,
                fieldArray,
                isReclaimed: true,
                maxRetries,
                cacheTtlSeconds,
              });
            }
          }
        }
      } catch (err) {
        if (stopped) break;
        if (err?.message?.includes('NOGROUP')) {
          logger.warn({ err }, 'Catalog consumer group missing (NOGROUP); recreating groups');
          try {
            await ensureCatalogConsumerGroups(redisConsumer, partitions, logger);
          } catch (recreateErr) {
            logger.error({ err: recreateErr }, 'Failed to recreate catalog consumer groups');
          }
          await new Promise((r) => setTimeout(r, 200));
          continue;
        }
        logger.error({ err }, 'Catalog projector loop error');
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
