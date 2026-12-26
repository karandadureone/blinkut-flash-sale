import http from 'node:http';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { z } from 'zod';
import { diagnoseCheckoutSpike } from './diagnose';
import { getOrderTrace, queryMetrics, searchLogs, serviceHealth } from './tools';

function textResult(payload: unknown, isError = false) {
  return {
    content: [{ type: 'text' as const, text: typeof payload === 'string' ? payload : JSON.stringify(payload, null, 2) }],
    ...(isError ? { isError: true } : {}),
  };
}

function errorResult(err: unknown) {
  return textResult({ error: err instanceof Error ? err.message : String(err) }, true);
}

export function buildOpsServer(): McpServer {
  const server = new McpServer({
    name: 'blinkut-ops-mcp',
    version: '1.0.0',
  });

  server.registerTool(
    'diagnose_checkout_spike',
    {
      title: 'Diagnose checkout error spike',
      description:
        'Explains why checkout errors spiked around a given time (e.g. "20:03" in DISPLAY_TIMEZONE, default Asia/Kolkata, or ISO-8601). Compares checkout error rate, latency, webhook signature failures, dependency errors, DB pool saturation, rate limiting, PSP delivery failures, outbox lag and DLQ growth against a baseline window, pulls matching Loki error groups and sample correlation IDs, and returns a ranked, evidence-backed root cause with a timeline and suggested actions.',
      inputSchema: {
        at: z
          .string()
          .optional()
          .describe('Time of the spike: "HH:MM" (interpreted in DISPLAY_TIMEZONE, default Asia/Kolkata), ISO-8601, or epoch seconds. Defaults to now.'),
        window_seconds: z
          .number()
          .int()
          .min(30)
          .max(3600)
          .optional()
          .describe('Width of the analysis window in seconds, centered on "at". Default 300.'),
        include_logs: z.boolean().optional().describe('Include Loki log grouping (default true).'),
      },
    },
    async (args) => {
      try {
        const result = await diagnoseCheckoutSpike({
          at: args.at,
          window_seconds: args.window_seconds,
          include_logs: args.include_logs,
        });
        return textResult(result);
      } catch (err) {
        return errorResult(err);
      }
    },
  );

  server.registerTool(
    'search_logs',
    {
      title: 'Search service logs (Loki)',
      description:
        'Search structured service logs stored in Loki. Pass a raw LogQL query containing "{" or free text (matched with |= against catalog/inventory/checkout/notification/mock-psp). Times accept "HH:MM" (display timezone), ISO-8601, relative "-15m", or defaults to the last 15 minutes.',
      inputSchema: {
        query: z.string().min(1).describe('Free text or raw LogQL selector'),
        start: z.string().optional().describe('Start time (HH:MM, ISO-8601, "-15m"). Default 15m before end.'),
        end: z.string().optional().describe('End time. Default now.'),
        limit: z.number().int().min(1).max(500).optional().describe('Max log lines (default 100, max 500).'),
        service: z.string().optional().describe('Restrict free-text searches to one service label.'),
      },
    },
    async (args) => {
      try {
        return textResult(await searchLogs(args));
      } catch (err) {
        return errorResult(err);
      }
    },
  );

  server.registerTool(
    'query_metrics',
    {
      title: 'Query Prometheus metrics',
      description:
        'Run a bounded read-only PromQL range query against Prometheus. Range is clamped to at most 6 hours, step is at least 5 seconds, and at most ~1500 points are returned.',
      inputSchema: {
        promql: z.string().min(1).describe('PromQL expression, e.g. sum(rate(http_requests_total[1m]))'),
        start: z.string().optional().describe('Start time (HH:MM, ISO-8601, "-15m"). Default 15m before end.'),
        end: z.string().optional().describe('End time. Default now.'),
        step: z.union([z.string(), z.number()]).optional().describe('Step like "15s", "1m" or seconds (default 15s, min 5s).'),
      },
    },
    async (args) => {
      try {
        return textResult(await queryMetrics(args));
      } catch (err) {
        return errorResult(err);
      }
    },
  );

  server.registerTool(
    'get_order_trace',
    {
      title: 'Trace an order across services',
      description:
        'Fetch an order from checkout (saga fields, payment, refund, timeline of emitted order events) and correlate it with structured logs across catalog, inventory, checkout, mock-psp and notification by order_id and correlation_id.',
      inputSchema: {
        order_id: z.string().min(1).describe('Order id, e.g. ord_...'),
      },
    },
    async (args) => {
      try {
        return textResult(await getOrderTrace(args));
      } catch (err) {
        return errorResult(err);
      }
    },
  );

  server.registerTool(
    'service_health',
    {
      title: 'Service health',
      description:
        'Check health and readiness of catalog, inventory, checkout, mock-psp, notification, Prometheus and Loki, including latency.',
      inputSchema: {},
    },
    async () => {
      try {
        return textResult(await serviceHealth());
      } catch (err) {
        return errorResult(err);
      }
    },
  );

  return server;
}

async function runStdio(): Promise<void> {
  const server = buildOpsServer();
  const transport = new StdioServerTransport();
  await server.connect(transport);
  console.error('blinkut-ops-mcp listening on stdio');
}

async function runHttp(port: number): Promise<void> {
  const httpServer = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`);
      if (url.pathname === '/healthz' || url.pathname === '/readyz') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ status: 'ok', service: 'ops-mcp', transport: 'http' }));
        return;
      }
      if (url.pathname !== '/mcp') {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'NOT_FOUND', message: 'Use POST /mcp (Streamable HTTP MCP endpoint)' } }));
        return;
      }
      if (req.method !== 'POST') {
        res.writeHead(405, { 'content-type': 'application/json', allow: 'POST' });
        res.end(
          JSON.stringify({
            jsonrpc: '2.0',
            error: { code: -32000, message: 'Method not allowed; this stateless MCP endpoint only accepts POST.' },
            id: null,
          }),
        );
        return;
      }
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      const raw = Buffer.concat(chunks).toString('utf8');
      let body: unknown;
      try {
        body = raw ? JSON.parse(raw) : undefined;
      } catch {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ jsonrpc: '2.0', error: { code: -32700, message: 'Parse error' }, id: null }));
        return;
      }
      const server = buildOpsServer();
      const transport = new StreamableHTTPServerTransport({
        sessionIdGenerator: undefined,
        enableJsonResponse: true,
      });
      res.on('close', () => {
        void transport.close();
        void server.close();
      });
      await server.connect(transport);
      await transport.handleRequest(req, res, body);
    } catch (err) {
      if (!res.headersSent) {
        res.writeHead(500, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({
            jsonrpc: '2.0',
            error: { code: -32603, message: err instanceof Error ? err.message : 'Internal error' },
            id: null,
          }),
        );
      }
    }
  });
  await new Promise<void>((resolve) => httpServer.listen(port, '0.0.0.0', resolve));
  console.error(`blinkut-ops-mcp listening on http://0.0.0.0:${port}/mcp`);
}

const transportMode = (process.env.OPS_MCP_TRANSPORT || 'stdio').toLowerCase();
if (transportMode === 'http') {
  const port = Number.parseInt(process.env.OPS_MCP_PORT || '3010', 10);
  runHttp(port).catch((err) => {
    console.error('ops-mcp failed to start', err);
    process.exit(1);
  });
} else {
  runStdio().catch((err) => {
    console.error('ops-mcp failed to start', err);
    process.exit(1);
  });
}
