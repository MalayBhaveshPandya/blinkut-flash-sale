import { spawn } from 'node:child_process';

const GATEWAY_URL = process.env.GATEWAY_URL || process.env.BASE_URL || 'http://127.0.0.1:8080';

async function verifyMcpStdio() {
  return new Promise((resolve, reject) => {
    const child = spawn('node', ['--env-file-if-exists=.env', 'scripts/mcp-ops-server.js'], {
      stdio: ['pipe', 'pipe', 'pipe'],
    });

    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => {
      stdout += d.toString('utf8');
    });
    child.stderr.on('data', (d) => {
      stderr += d.toString('utf8');
    });

    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`MCP stdio timed out. stdout=${stdout} stderr=${stderr}`));
    }, 8000);

    child.on('exit', (code) => {
      clearTimeout(timer);
      if (code !== 0) {
        return reject(new Error(`MCP server exited with ${code}: ${stderr}`));
      }
      const lines = stdout
        .trim()
        .split(/\r?\n/)
        .filter(Boolean)
        .map((l) => JSON.parse(l));
      const initMsg = lines.find((m) => m.id === 1);
      const listMsg = lines.find((m) => m.id === 2);
      const toolNames = listMsg?.result?.tools?.map((t) => t.name) || [];
      if (
        !initMsg?.result?.serverInfo ||
        !toolNames.includes('get_live_invariants') ||
        !toolNames.includes('get_store_inventory_summary') ||
        !toolNames.includes('get_dlq_and_outbox_health') ||
        !toolNames.includes('get_refund_alerts')
      ) {
        return reject(new Error(`Unexpected MCP stdio output: ${stdout}`));
      }
      resolve(toolNames);
    });

    child.stdin.write(
      JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: {} }) + '\n'
    );
    child.stdin.write(
      JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/list', params: {} }) + '\n'
    );
    child.stdin.end();
  });
}

async function main() {
  // 1. GET /api/audit/invariants
  const auditRes = await fetch(`${GATEWAY_URL}/api/audit/invariants`);
  const audit = await auditRes.json();
  if (
    auditRes.status !== 200 ||
    audit.status !== 'PASS' ||
    audit.oversellViolations !== 0 ||
    audit.reservationDriftCount !== 0 ||
    !audit.auditId
  ) {
    throw new Error(`Audit invariants failed: ${auditRes.status} ${JSON.stringify(audit)}`);
  }
  console.log(`1. GET /api/audit/invariants -> PASS (auditId=${audit.auditId}): PASS`);

  // 2. GET /api/audit/history includes the new auditId
  const histRes = await fetch(`${GATEWAY_URL}/api/audit/history?limit=10`);
  const hist = await histRes.json();
  if (histRes.status !== 200 || !hist.runs?.some((r) => r.auditId === audit.auditId)) {
    throw new Error(`Audit history missing auditId ${audit.auditId}`);
  }
  console.log('2. GET /api/audit/history includes recorded auditId: PASS');

  // 3. POST /api/ops/ask — oversell / DLQ question
  const ask1Res = await fetch(`${GATEWAY_URL}/api/ops/ask`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ question: 'Are there any oversell violations or DLQ issues right now?' }),
  });
  const ask1 = await ask1Res.json();
  if (
    ask1Res.status !== 200 ||
    !ask1.answer ||
    !Array.isArray(ask1.toolsUsed) ||
    ask1.toolsUsed.length < 1 ||
    !ask1.evidence
  ) {
    throw new Error(`Ops ask 1 failed: ${ask1Res.status} ${JSON.stringify(ask1)}`);
  }
  console.log(`3. POST /api/ops/ask (invariants/DLQ, mode=${ask1.mode}, tools=${ask1.toolsUsed.join(',')}): PASS`);

  // 4. POST /api/ops/ask — store inventory question
  const ask2Res = await fetch(`${GATEWAY_URL}/api/ops/ask`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ question: 'Which dark stores have inventory?' }),
  });
  const ask2 = await ask2Res.json();
  if (
    ask2Res.status !== 200 ||
    !ask2.answer ||
    !ask2.evidence?.get_store_inventory_summary?.stores
  ) {
    throw new Error(`Ops ask 2 failed: ${ask2Res.status} ${JSON.stringify(ask2)}`);
  }
  console.log(`4. POST /api/ops/ask (stores=${ask2.evidence.get_store_inventory_summary.stores.length}): PASS`);

  // 5. MCP stdio server tools/list check
  const mcpTools = await verifyMcpStdio();
  console.log(`5. MCP stdio server tools/list (${mcpTools.join(', ')}): PASS`);

  console.log('PASS: Live Oversell Auditor, Grounded AI Ops Copilot & MCP Server E2E passed!');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
