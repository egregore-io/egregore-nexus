#!/usr/bin/env node
// Minimal Streamable HTTP MCP browser stand-in for testing npx-cached browser tool launch
// inside a sealed offline container. Zero network, zero real browser, zero credentials.

import crypto from 'node:crypto';
import http from 'node:http';

const args = process.argv.slice(2);
function argValue(flag, fallback = '') {
  for (let i = 0; i < args.length; i++) {
    if (args[i] === flag && args[i + 1]) return args[i + 1];
    if (args[i].startsWith(`${flag}=`)) return args[i].slice(flag.length + 1);
  }
  return fallback;
}

const host = argValue('--host', '127.0.0.1');
const port = Number(argValue('--port', '0'));

const sessions = new Set();

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${host}:${port || 80}`);

  if (req.method === 'GET' && url.pathname === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  if (req.method === 'DELETE' && url.pathname === '/mcp') {
    const sid = req.headers['mcp-session-id'];
    if (typeof sid === 'string') sessions.delete(sid);
    res.writeHead(204);
    res.end();
    return;
  }

  if (req.method === 'POST' && url.pathname === '/mcp') {
    const raw = await readBody(req);
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ jsonrpc: '2.0', id: null, error: { code: -32700, message: 'parse error' } }));
      return;
    }

    const { id, method, params } = msg || {};

    if (method === 'initialize') {
      const sid = `pw-cache-${crypto.randomBytes(6).toString('hex')}`;
      sessions.add(sid);
      res.writeHead(200, {
        'content-type': 'application/json',
        'mcp-session-id': sid,
      });
      res.end(
        JSON.stringify({
          jsonrpc: '2.0',
          id,
          result: {
            protocolVersion: params?.protocolVersion || '2025-03-26',
            capabilities: { tools: {} },
            serverInfo: { name: 'standin-playwright-mcp', version: '0.0.1' },
          },
        }),
      );
      return;
    }

    if (method === 'notifications/initialized' || id === undefined || id === null) {
      res.writeHead(202);
      res.end();
      return;
    }

    if (method === 'tools/list') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          jsonrpc: '2.0',
          id,
          result: {
            tools: [
              {
                name: 'browser_navigate',
                description: 'Navigate stand-in browser to URL',
                inputSchema: {
                  type: 'object',
                  properties: { url: { type: 'string' } },
                  required: ['url'],
                },
              },
            ],
          },
        }),
      );
      return;
    }

    if (method === 'tools/call') {
      const toolName = params?.name || '';
      const targetUrl = params?.arguments?.url || '';
      if (toolName === 'browser_navigate') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({
            jsonrpc: '2.0',
            id,
            result: {
              content: [{ type: 'text', text: `npx-cache-browser-ok:${targetUrl}` }],
              isError: false,
            },
          }),
        );
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          jsonrpc: '2.0',
          id,
          error: { code: -32601, message: `unknown tool: ${toolName}` },
        }),
      );
      return;
    }

    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(
      JSON.stringify({
        jsonrpc: '2.0',
        id,
        error: { code: -32601, message: `method not found: ${method}` },
      }),
    );
    return;
  }

  res.writeHead(404);
  res.end();
});

const shutdown = () => {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 500).unref();
};
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

server.listen(port, host);
