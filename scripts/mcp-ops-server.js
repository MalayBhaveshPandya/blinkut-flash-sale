import { createInterface } from 'node:readline';
import { createDbPool, createRedisClient } from '@blinkut/shared';
import {
  getLiveInvariants,
  getStoreInventorySummary,
  getDlqAndOutboxHealth,
  getRefundAlerts,
  diagnoseIncidentWindow,
  getRestockSuggestions,
} from '../services/worker-service/src/ops/diagnostics.js';

const TOOLS = [
  {
    name: 'get_live_invariants',
    description: 'Check live oversell, reservation conservation, CQRS drift, outbox lag, DLQ depth, and refund alerts.',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'get_store_inventory_summary',
    description: 'Summarize per-store SKU counts, total available/reserved quantities, and sold-out SKUs.',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'get_dlq_and_outbox_health',
    description: 'Inspect unpublished outbox events, stale outbox lag, and Redis DLQ depth/samples.',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'get_refund_alerts',
    description: 'List orders flagged with refund_required = TRUE due to late payments or expired reservations.',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'diagnose_incident_window',
    description: 'Analyze Prometheus query_range metrics vs baseline and Postgres incident_events for a time window.',
    inputSchema: {
      type: 'object',
      properties: {
        question: { type: 'string' },
        startIso: { type: 'string' },
        endIso: { type: 'string' },
      },
      additionalProperties: false,
    },
  },
  {
    name: 'get_restock_suggestions',
    description: 'Compute per-store SKU velocity, hours of cover, urgency, and recommended restock quantities.',
    inputSchema: {
      type: 'object',
      properties: {
        hours: { type: 'integer' },
        targetCoverHours: { type: 'integer' },
        storeId: { type: 'string' },
      },
      additionalProperties: false,
    },
  },
];

const silentLogger = {
  info() {},
  warn() {},
  debug() {},
  error(obj, msg) {
    process.stderr.write(`[mcp-ops-server] ${msg || ''}\n`);
  },
};

const pool = createDbPool({ logger: silentLogger });
const redis = createRedisClient({
  logger: silentLogger,
  commandTimeout: 3000,
  maxRetriesPerRequest: 1,
  enableOfflineQueue: false,
});

function writeResponse(msg) {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

async function handleRequest(req) {
  const { id, method, params } = req;

  if (method === 'initialize') {
    return writeResponse({
      jsonrpc: '2.0',
      id,
      result: {
        protocolVersion: '2024-11-05',
        capabilities: { tools: {} },
        serverInfo: { name: 'blinkut-ops-mcp', version: '1.0.0' },
      },
    });
  }

  if (method === 'notifications/initialized') {
    return;
  }

  if (method === 'tools/list') {
    return writeResponse({
      jsonrpc: '2.0',
      id,
      result: { tools: TOOLS },
    });
  }

  if (method === 'tools/call') {
    const toolName = params?.name;
    let payload;
    try {
      if (toolName === 'get_live_invariants') {
        payload = await getLiveInvariants(pool, redis);
      } else if (toolName === 'get_store_inventory_summary') {
        payload = await getStoreInventorySummary(pool);
      } else if (toolName === 'get_dlq_and_outbox_health') {
        payload = await getDlqAndOutboxHealth(pool, redis);
      } else if (toolName === 'get_refund_alerts') {
        payload = await getRefundAlerts(pool);
      } else if (toolName === 'diagnose_incident_window') {
        payload = await diagnoseIncidentWindow(pool, params || {});
      } else if (toolName === 'get_restock_suggestions') {
        payload = await getRestockSuggestions(pool, params || {});
      } else {
        return writeResponse({
          jsonrpc: '2.0',
          id,
          error: { code: -32601, message: `Unknown tool: ${toolName}` },
        });
      }

      return writeResponse({
        jsonrpc: '2.0',
        id,
        result: {
          content: [{ type: 'text', text: JSON.stringify(payload, null, 2) }],
        },
      });
    } catch (err) {
      return writeResponse({
        jsonrpc: '2.0',
        id,
        error: { code: -32000, message: err.message },
      });
    }
  }

  if (id !== undefined) {
    writeResponse({
      jsonrpc: '2.0',
      id,
      error: { code: -32601, message: `Method not found: ${method}` },
    });
  }
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', async (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  try {
    const req = JSON.parse(trimmed);
    await handleRequest(req);
  } catch (err) {
    process.stderr.write(`[mcp-ops-server] Invalid JSON-RPC input: ${err.message}\n`);
  }
});

let closed = false;
async function shutdown() {
  if (closed) return;
  closed = true;
  await redis.quit().catch(() => redis.disconnect());
  await pool.end().catch(() => {});
  process.exit(0);
}

rl.on('close', shutdown);
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
