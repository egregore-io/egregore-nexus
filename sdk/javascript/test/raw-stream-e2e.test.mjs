import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { createHmac } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { zstdCompressSync } from 'node:zlib';

import {
  Nexus,
  ProxyNotAvailable,
  connectNexusRawStream,
  connectProxyRawStream,
} from '../src/proxy/listen.mjs';

function sseFrames(events) {
  return events
    .map((ev) => (ev.event ? `event: ${ev.event}\n` : '') + `data: ${typeof ev.data === 'string' ? ev.data : JSON.stringify(ev.data)}\n\n`)
    .join('');
}

const CLAUDE_SSE = sseFrames([
  { event: 'message_start', data: { type: 'message_start', message: { id: 'msg_1', model: 'claude-sonnet-4-6', usage: { input_tokens: 42, output_tokens: 1 } } } },
  { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } } },
  { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Hello ' } } },
  { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'world!' } } },
  { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
  { event: 'content_block_start', data: { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', id: 'tu_1', name: 'Read', input: {} } } },
  { event: 'content_block_delta', data: { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '{"file_path":"/tmp/demo.txt"}' } } },
  { event: 'content_block_stop', data: { type: 'content_block_stop', index: 1 } },
  { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 19 } } },
  { event: 'message_stop', data: { type: 'message_stop' } },
]);

const CODEX_SSE = sseFrames([
  { event: 'response.created', data: { type: 'response.created', response: { id: 'resp_1', model: 'gpt-5-codex' } } },
  { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', delta: 'Codex ' } },
  { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', delta: 'streaming' } },
  { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'function_call', call_id: 'call_1', name: 'shell', arguments: '{"cmd":"ls"}' } } },
  { event: 'response.completed', data: { type: 'response.completed', response: { id: 'resp_1', model: 'gpt-5-codex', usage: { input_tokens: 100, output_tokens: 25, total_tokens: 125 } } } },
]);

const GOOGLE_SSE = sseFrames([
  { data: { candidates: [{ content: { parts: [{ text: 'Gemini ' }] } }], modelVersion: 'gemini-2.5-pro' } },
  { data: { candidates: [{ content: { parts: [{ text: 'live' }, { functionCall: { name: 'read_file', args: { path: 'README.md' } } }] } }], usageMetadata: { promptTokenCount: 30, candidatesTokenCount: 12, totalTokenCount: 42 }, modelVersion: 'gemini-2.5-pro' } },
]);

/**
 * Stand-in Nexus raw-stream ring + Unix socket RPC server faithful to `proxy.raw_stream.read`
 * with caller enrichment by bindingId + request body model extraction.
 */
function createTestNexusRawStreamServer(socketPath, bindings) {
  let seq = 0;
  const ring = [];
  const waiters = new Set();

  function wake() {
    for (const fn of [...waiters]) fn();
    waiters.clear();
  }

  function ingest(rec) {
    const num = ++seq;
    const binding = bindings.get(rec.bindingId) ?? {};
    const enriched = {
      ...rec,
      number: num,
      caller: {
        agent: binding.agent ?? 'unknown',
        session: binding.session ?? 'unknown',
        program: binding.program ?? 'unknown',
        model: rec.caller?.model ?? binding.model ?? 'unknown',
        login: binding.login ?? 'unknown',
        labels: binding.labels ?? {},
      },
    };
    ring.push(enriched);
    wake();
    return enriched;
  }

  const server = net.createServer((sock) => {
    let buf = '';
    sock.setEncoding('utf8');
    sock.on('data', async (chunk) => {
      buf += chunk;
      let nl;
      while ((nl = buf.indexOf('\n')) !== -1) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (!line) continue;
        const req = JSON.parse(line);
        if (req.method === 'plugin.list') {
          sock.write(JSON.stringify({
            jsonrpc: '2.0',
            id: req.id,
            result: {
              plugins: [{ pluginId: 'nexus-proxy', enabled: true, running: true, capabilities: ['proxy.routing', 'model.proxy'] }],
            },
          }) + '\n');
          continue;
        }
        if (req.method === 'proxy.mode.get') {
          sock.write(JSON.stringify({
            jsonrpc: '2.0',
            id: req.id,
            result: { globalEnabled: true, proxyOn: true },
          }) + '\n');
          continue;
        }
        if (req.method === 'proxy.raw_stream.read') {
          const after = Number(req.params?.after ?? 0);
          const limit = Number(req.params?.limit ?? 256);
          const waitMs = Math.min(Number(req.params?.waitMs ?? 0), 2000);
          let matched = ring.filter((r) => r.number > after).slice(0, limit);
          if (matched.length === 0 && waitMs > 0) {
            await new Promise((resolve) => {
              const timer = setTimeout(() => {
                waiters.delete(onWake);
                resolve();
              }, waitMs);
              const onWake = () => {
                clearTimeout(timer);
                resolve();
              };
              waiters.add(onWake);
            });
            matched = ring.filter((r) => r.number > after).slice(0, limit);
          }
          sock.write(JSON.stringify({
            jsonrpc: '2.0',
            id: req.id,
            result: { records: matched, lastNumber: seq },
          }) + '\n');
        }
      }
    });
  });

  return new Promise((resolve) => {
    server.listen(socketPath, () => resolve({ server, ingest, get lastNumber() { return seq; } }));
  });
}

test('SDK consumes Claude, zstd-compressed Codex, and Google over Nexus raw stream RPC with caller enrichment and late-reader catch-up', async () => {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), 'nexus-sdk-raw-stream-'));
  const socketPath = path.join(tmpDir, 'daemon.sock');

  // 1. Stand-in HTTP provider answering recorded Claude, zstd Codex, and Google SSE streams.
  const provider = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      if (req.url === '/v1/messages') {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        const mid = Math.floor(CLAUDE_SSE.length / 2);
        res.write(CLAUDE_SSE.slice(0, mid));
        setTimeout(() => {
          res.end(CLAUDE_SSE.slice(mid));
        }, 20);
        return;
      }
      if (req.url === '/v1/responses') {
        const compressed = zstdCompressSync(Buffer.from(CODEX_SSE, 'utf8'));
        res.writeHead(200, { 'content-type': 'text/event-stream', 'content-encoding': 'zstd' });
        const mid = Math.floor(compressed.length / 2);
        res.write(compressed.subarray(0, mid));
        setTimeout(() => {
          res.end(compressed.subarray(mid));
        }, 20);
        return;
      }
      if (req.url === '/v1beta/models/gemini-2.5-pro:streamGenerateContent') {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end(GOOGLE_SSE);
        return;
      }
      res.writeHead(404);
      res.end();
    });
  });
  await new Promise((r) => provider.listen(0, '127.0.0.1', r));
  const providerPort = provider.address().port;

  const bindings = new Map([
    ['bind_claude', { agent: 'agent_claude', session: 'sess_1', program: 'claude', model: 'claude-sonnet-4-6', login: 'acct_a' }],
    ['bind_codex', { agent: 'agent_codex', session: 'sess_2', program: 'codex', model: 'gpt-5-codex', login: 'acct_b' }],
    ['bind_google', { agent: 'agent_gemini', session: 'sess_3', program: 'gemini', model: 'gemini-2.5-pro', login: 'acct_c' }],
  ]);

  const nexusServer = await createTestNexusRawStreamServer(socketPath, bindings);

  // Helper: forward a real HTTP request through a pass-through proxy into Nexus's raw stream (raw bytes, zero decompression).
  async function runExchange(exchangeId, bindingId, reqPath, bodyObj, compressReqZstd = false) {
    const rawReqBytes = compressReqZstd
      ? zstdCompressSync(Buffer.from(JSON.stringify(bodyObj), 'utf8'))
      : Buffer.from(JSON.stringify(bodyObj), 'utf8');
    const reqHeaders = [['content-type', 'application/json']];
    if (compressReqZstd) reqHeaders.push(['content-encoding', 'zstd']);

    nexusServer.ingest({
      kind: 'start',
      exchangeId,
      bindingId,
      method: 'POST',
      path: reqPath,
      headers: reqHeaders,
    });
    nexusServer.ingest({
      kind: 'request_piece',
      exchangeId,
      bindingId,
      data: rawReqBytes.toString('base64'),
    });

    await new Promise((resolve, reject) => {
      const req = http.request(
        {
          host: '127.0.0.1',
          port: providerPort,
          method: 'POST',
          path: reqPath,
          headers: Object.fromEntries(reqHeaders),
        },
        (resp) => {
          const respHeaders = Object.entries(resp.headers).map(([k, v]) => [k, Array.isArray(v) ? v.join(', ') : String(v ?? '')]);
          nexusServer.ingest({
            kind: 'response_head',
            exchangeId,
            bindingId,
            status: resp.statusCode ?? 200,
            headers: respHeaders,
          });
          resp.on('data', (chunk) => {
            nexusServer.ingest({
              kind: 'response_piece',
              exchangeId,
              bindingId,
              data: Buffer.from(chunk).toString('base64'),
            });
          });
          resp.on('end', () => {
            nexusServer.ingest({
              kind: 'end',
              exchangeId,
              bindingId,
              ok: true,
              status: resp.statusCode ?? 200,
            });
            resolve();
          });
        },
      );
      req.on('error', reject);
      req.end(rawReqBytes);
    });
  }

  // 2. Live reader attached via connectNexusRawStream -> nexus.on(...)
  const live = new Nexus();
  const liveTexts = [];
  const liveTools = [];
  const liveUsages = [];

  live.on('text', (ev) => liveTexts.push({ program: ev.caller.program, text: ev.value, number: ev.number }));
  live.on('toolCall', (ev) => liveTools.push({ program: ev.caller.program, tool: ev.tool, agent: ev.caller.agent }));
  live.on('usage', (ev) => liveUsages.push({
    program: ev.caller.program,
    agent: ev.caller.agent,
    session: ev.caller.session,
    model: ev.caller.model,
    login: ev.caller.login,
    input: ev.input,
    output: ev.output,
  }));

  const conn = connectNexusRawStream(live, {
    nexusHome: tmpDir,
    waitMs: 500,
    onError: (err) => console.error('CONNECT_ERR:', err),
  });

  try {
    // Exchange 1: Claude
    await runExchange('ex_claude', 'bind_claude', '/v1/messages', {
      model: 'claude-sonnet-4-6',
      messages: [{ role: 'user', content: 'Say hi and read demo.txt' }],
    });
    const numberAfterClaude = nexusServer.lastNumber;

    // Exchange 2: Codex with zstd-compressed request + response
    await runExchange('ex_codex', 'bind_codex', '/v1/responses', {
      model: 'gpt-5-codex',
      input: 'List files',
    }, true);

    // Exchange 3: Google
    await runExchange('ex_google', 'bind_google', '/v1beta/models/gemini-2.5-pro:streamGenerateContent', {
      contents: [{ role: 'user', parts: [{ text: 'Check README' }] }],
    });

    // Wait briefly for live reader to drain all records.
    const deadline = Date.now() + 3000;
    while (conn.lastNumber < nexusServer.lastNumber && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 20));
    }

    assert.equal(liveTexts.filter((t) => t.program === 'claude').map((t) => t.text).join(''), 'Hello world!');
    assert.equal(liveTexts.filter((t) => t.program === 'codex').map((t) => t.text).join(''), 'Codex streaming');
    assert.equal(liveTexts.filter((t) => t.program === 'gemini').map((t) => t.text).join(''), 'Gemini live');

    assert.deepEqual(liveTools, [
      { program: 'claude', tool: 'Read', agent: 'agent_claude' },
      { program: 'codex', tool: 'shell', agent: 'agent_codex' },
      { program: 'gemini', tool: 'read_file', agent: 'agent_gemini' },
    ]);

    const codexUsage = liveUsages.find((u) => u.program === 'codex');
    assert.ok(codexUsage, 'codex usage captured from zstd stream');
    assert.equal(codexUsage.agent, 'agent_codex');
    assert.equal(codexUsage.session, 'sess_2');
    assert.equal(codexUsage.model, 'gpt-5-codex');
    assert.equal(codexUsage.login, 'acct_b');
    assert.equal(codexUsage.input, 100);
    assert.equal(codexUsage.output, 25);

    const claudeUsage = liveUsages.find((u) => u.program === 'claude' && u.output === 19);
    assert.ok(claudeUsage, 'claude final usage captured');
    assert.equal(claudeUsage.agent, 'agent_claude');
    assert.equal(claudeUsage.login, 'acct_a');

    // 3. Late reader catches up strictly from `after: numberAfterClaude` (sees Codex + Google, skips Claude).
    const late = new Nexus();
    const latePrograms = new Set();
    const lateTools = [];
    late.on('text', (ev) => latePrograms.add(ev.caller.program));
    late.on('toolCall', (ev) => lateTools.push(`${ev.caller.program}:${ev.tool}`));

    const lateConn = connectNexusRawStream(late, {
      nexusHome: tmpDir,
      after: numberAfterClaude,
      waitMs: 50,
    });
    const lateDeadline = Date.now() + 2000;
    while (lateConn.lastNumber < nexusServer.lastNumber && Date.now() < lateDeadline) {
      await new Promise((r) => setTimeout(r, 20));
    }
    lateConn.stop();
    await lateConn.done;

    assert.equal(latePrograms.has('claude'), false, 'late reader skipped records <= after');
    assert.equal(latePrograms.has('codex'), true, 'late reader caught up on zstd Codex');
    assert.equal(latePrograms.has('gemini'), true, 'late reader caught up on Google');
    assert.deepEqual(lateTools, ['codex:shell', 'gemini:read_file']);
  } finally {
    conn.stop();
    await conn.done;
    nexusServer.server.close();
    provider.close();
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('default connection with zero proxy options rejects ProxyNotAvailable(not_installed) against a real Nexus IPC server without the proxy plugin', async () => {
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), 'nx-no-proxy-'));
  const ipcSock = path.join(tmpDir, 'daemon-ipc.sock');
  const seenMethods = [];

  const server = net.createServer((sock) => {
    const prefix = Buffer.alloc(4);
    let used = 0;
    let payload = null;
    sock.on('data', (chunk) => {
      let buf = chunk;
      if (!payload) {
        const n = buf.copy(prefix, used);
        used += n;
        if (used < 4) return;
        payload = Buffer.allocUnsafe(prefix.readUInt32BE(0));
        used = 0;
        buf = buf.subarray(n);
      }
      used += buf.copy(payload, used);
      if (used !== payload.length) return;
      const req = JSON.parse(payload.toString('utf8'));
      seenMethods.push(req.call?.method);
      const reply = Buffer.from(JSON.stringify({
        version: 1,
        requestId: req.requestId,
        result: { plugins: [] },
      }), 'utf8');
      const hdr = Buffer.alloc(4);
      hdr.writeUInt32BE(reply.length, 0);
      sock.write(Buffer.concat([hdr, reply]));
    });
  });

  await new Promise((resolve) => server.listen(ipcSock, resolve));
  const { writeFileSync } = await import('node:fs');
  writeFileSync(path.join(tmpDir, 'daemon-ipc-endpoint.json'), JSON.stringify({
    version: 1,
    path: ipcSock,
    token: 'tok-test',
    daemonBootId: 'boot-1',
    createdAt: Date.now(),
  }));

  try {
    const transitions = [];
    const logs = [];
    const errorEvents = [];
    const texts = [];
    const usages = [];
    const limits = [];
    const nexus = new Nexus({
      onPathChange: (c) => transitions.push(c),
      onLog: (entry) => logs.push(entry),
    });
    // Pre-register error, usage, scoped limit, and text BEFORE connectNexusRawStream probes empty plugin.list!
    nexus.on('error', (e) => errorEvents.push(e));
    nexus.on('usage', (u) => usages.push(u));
    nexus.for('claude').on('limit', (l) => limits.push(l));
    nexus.on('text', (t) => texts.push(t));

    // Strict mode (requireProxy: true): rejects immediately with not_installed.
    const strictHandle = connectNexusRawStream(new Nexus(), { nexusHome: tmpDir, requireProxy: true });
    await assert.rejects(
      () => strictHandle.done,
      (err) => err instanceof ProxyNotAvailable && err.reason === 'not_installed',
    );
    assert.deepEqual(seenMethods, ['plugin.list']);

    // Default mode: stays alive, flips existing listeners to reported, emits notices/logs, delivers reported events, and recovers.
    seenMethods.length = 0;
    let recovered = false;
    let reportedSent = false;
    const handle = connectNexusRawStream(nexus, {
      nexusHome: tmpDir,
      probeIntervalMs: 15,
      waitMs: 10,
      checkProxy: async () => {
        if (!recovered) return { installed: false, enabled: false, running: false };
        return { installed: true, enabled: true, running: true, capabilities: { rawStream: true, bodyHooks: false } };
      },
      pullReported: async () => {
        if (reportedSent) return [];
        reportedSent = true;
        return [{ event: { kind: 'text', value: 'from-reported' }, caller: { agent: 'a1', session: 's1', program: 'claude' } }];
      },
      rpc: async (method) => {
        if (method === 'proxy.raw_stream.read') {
          if (handle.lastNumber >= 4) {
            await new Promise((r) => setTimeout(r, 15));
            return { records: [], lastNumber: 4 };
          }
          return {
            lastNumber: 4,
            records: [
              { kind: 'start', number: 1, exchangeId: 'rec_1', path: '/v1/messages', caller: { agent: 'a1', session: 's1', program: 'claude' } },
              { kind: 'response_head', number: 2, exchangeId: 'rec_1', status: 200, headers: [['anthropic-ratelimit-unified-5h-utilization', '0.5']] },
              {
                kind: 'response_piece',
                number: 3,
                exchangeId: 'rec_1',
                data: Buffer.from(
                  'data: {"type":"message_start","message":{"usage":{"input_tokens":7}}}\n\n'
                  + 'data: {"type":"message_delta","usage":{"output_tokens":3}}\n\n',
                ).toString('base64'),
              },
              { kind: 'end', number: 4, exchangeId: 'rec_1', ok: true, status: 200 },
            ],
          };
        }
        return {};
      },
    });

    // Wait briefly for initial probe + reported delivery.
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(nexus.path, 'reported', 'connectNexusRawStream must sync nexus.path to reported');
    assert.deepEqual(transitions, [{ path: 'reported', reason: 'not_installed' }]);
    assert.ok(
      errorEvents.some((e) => e.errorKind === 'event_unavailable_without_proxy' && e.unavailableEvent === 'usage'),
      'pre-registered usage listener must receive notice when probe flips path to reported',
    );
    assert.ok(
      errorEvents.some((e) => e.errorKind === 'event_unavailable_without_proxy' && e.unavailableEvent === 'limit'),
      'pre-registered scoped limit listener must receive notice when probe flips path to reported',
    );
    assert.equal(logs.filter((l) => l.event === 'sdk.listener.unavailable_without_proxy').length, 2);
    assert.equal(texts.length, 1);
    assert.equal(texts[0].value, 'from-reported');
    assert.equal(texts[0].source, 'reported');
    assert.throws(
      () => nexus.proxy.onRequest(() => {}),
      (err) => err instanceof ProxyNotAvailable && err.reason === 'not_installed',
      'explicit proxy.onRequest must be rejected after auto-probe sees empty plugin.list',
    );

    // Recover automatically via connector probe loop!
    recovered = true;
    await new Promise((r) => setTimeout(r, 80));
    handle.stop();
    await handle.done;

    assert.equal(nexus.path, 'seen');
    assert.deepEqual(transitions, [
      { path: 'reported', reason: 'not_installed' },
      { path: 'seen', reason: null },
    ]);
    assert.ok(usages.length >= 1);
    assert.equal(usages[0].source, 'seen');
    assert.equal(limits.length, 1);
    assert.equal(limits[0].source, 'seen');
  } finally {
    await new Promise((resolve) => server.close(resolve));
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('connectNexusRawStream socket branch still probes plugin.list before attaching', async () => {
  const { mkdtempSync, mkdirSync, rmSync, writeFileSync } = await import('node:fs');
  const os = await import('node:os');
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), 'nexus-sock-probe-'));
  const runtimeDir = path.join(tmpDir, 'runtime');
  mkdirSync(runtimeDir, { recursive: true });
  const ipcSock = path.join(tmpDir, 'ipc.sock');
  const rawSock = path.join(runtimeDir, 'proxy-raw-stream.sock');

  const seenMethods = [];
  let rawSocketConnected = false;
  const ipcServer = net.createServer((sock) => {
    sock.on('data', (chunk) => {
      const len = chunk.readUInt32BE(0);
      const req = JSON.parse(chunk.subarray(4, 4 + len).toString('utf8'));
      seenMethods.push(req.call?.method);
      const reply = Buffer.from(JSON.stringify({
        version: 1,
        requestId: req.requestId,
        result: req.call?.method === 'plugin.list' ? { plugins: [] } : {},
      }));
      const hdr = Buffer.alloc(4);
      hdr.writeUInt32BE(reply.length, 0);
      sock.write(Buffer.concat([hdr, reply]));
    });
  });
  const rawServer = net.createServer(() => { rawSocketConnected = true; });
  await new Promise((resolve) => ipcServer.listen(ipcSock, resolve));
  await new Promise((resolve) => rawServer.listen(rawSock, resolve));
  writeFileSync(path.join(tmpDir, 'daemon-ipc-endpoint.json'), JSON.stringify({
    version: 1,
    path: ipcSock,
    token: 'tok-test',
    daemonBootId: 'boot-1',
    createdAt: Date.now(),
  }));

  try {
    const nexus = new Nexus();
    const handle = connectNexusRawStream(nexus, { nexusHome: tmpDir, requireProxy: true });
    await assert.rejects(
      () => handle.done,
      (err) => err instanceof ProxyNotAvailable && err.reason === 'not_installed',
    );
    assert.deepEqual(seenMethods, ['plugin.list']);
    assert.equal(rawSocketConnected, false, 'socket branch must NOT connect when proxy is not installed');
    assert.equal(nexus.path, 'reported');
  } finally {
    await new Promise((resolve) => ipcServer.close(resolve));
    await new Promise((resolve) => rawServer.close(resolve));
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('RPC transport re-enters fallback on proxy_unavailable, stops raw reads, and recovers', async () => {
  let proxyUp = true;
  let probes = 0;
  let rawReadsDuringOutage = 0;
  let sentOutage = false;
  let pullReportedCalls = 0;
  const transitions = [];
  const texts = [];

  const nexus = new Nexus({ onPathChange: (c) => transitions.push(c) });
  nexus.on('text', (t) => texts.push(t));
  nexus.on('usage', () => {});

  const handle = connectNexusRawStream(nexus, {
    probeIntervalMs: 15,
    retryDelayMs: 15,
    waitMs: 10,
    checkProxy: async () => {
      probes += 1;
      if (proxyUp) {
        return { installed: true, enabled: true, running: true, capabilities: { rawStream: true } };
      }
      return { installed: true, enabled: true, running: false };
    },
    pullReported: async () => {
      pullReportedCalls += 1;
      if (pullReportedCalls === 1) {
        return [{ event: { kind: 'text', value: 'reported-during-outage' }, caller: { agent: 'a1', session: 's1', program: 'claude' } }];
      }
      return [];
    },
    rpc: async (method) => {
      if (method !== 'proxy.raw_stream.read') return {};
      if (!sentOutage) {
        sentOutage = true;
        proxyUp = false;
        return { lastNumber: 1, records: [{ kind: 'proxy_unavailable', reason: 'not_running' }] };
      }
      if (!proxyUp) {
        rawReadsDuringOutage += 1;
        await new Promise((r) => setTimeout(r, 15));
        return { lastNumber: 1, records: [] };
      }
      if (handle.lastNumber >= 5) {
        await new Promise((r) => setTimeout(r, 15));
        return { lastNumber: 5, records: [] };
      }
      return {
        lastNumber: 5,
        records: [
          { kind: 'start', number: 2, exchangeId: 'r2', path: '/v1/messages', caller: { agent: 'a1', session: 's1', program: 'claude' } },
          { kind: 'response_head', number: 3, exchangeId: 'r2', status: 200, headers: [] },
          { kind: 'response_piece', number: 4, exchangeId: 'r2', data: Buffer.from('data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"recovered-rpc"}}\n\n').toString('base64') },
          { kind: 'end', number: 5, exchangeId: 'r2', ok: true, status: 200 },
        ],
      };
    },
  });

  await new Promise((r) => setTimeout(r, 55));
  assert.equal(nexus.path, 'reported');
  assert.equal(rawReadsDuringOutage, 0, 'must stop polling proxy.raw_stream.read during outage');
  assert.ok(probes >= 2, 'must re-probe during outage');
  assert.ok(pullReportedCalls >= 1, 'must invoke pullReported during outage');
  // Adding a listener during outage must keep path reported.
  nexus.on('limit', () => {});
  assert.equal(nexus.path, 'reported');

  proxyUp = true;
  await new Promise((r) => setTimeout(r, 80));
  handle.stop();
  await handle.done;

  assert.equal(nexus.path, 'seen');
  assert.deepEqual(transitions, [
    { path: 'reported', reason: 'not_running' },
    { path: 'seen', reason: null },
  ]);
  assert.ok(texts.some((t) => t.value === 'reported-during-outage' && t.source === 'reported'));
  assert.ok(texts.some((t) => t.value === 'recovered-rpc' && t.source === 'seen'));
});

test('socket transport uses default live.subscribe (call.mode + real wire shape), reconnects after fallback disconnect, surfaces refusal, and auto-recovers', async () => {
  const { mkdtempSync, mkdirSync, rmSync, writeFileSync } = await import('node:fs');
  const os = await import('node:os');
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), 'nexus-sock-recov-'));
  const runtimeDir = path.join(tmpDir, 'runtime');
  mkdirSync(runtimeDir, { recursive: true });
  const ipcSock = path.join(tmpDir, 'ipc.sock');
  const rawSock = path.join(runtimeDir, 'proxy-raw-stream.sock');

  let proxyUp = true;
  let rawConnections = 0;
  let liveSubCount = 0;
  const liveCallModes = [];
  const errors = [];

  const ipcServer = net.createServer((sock) => {
    let buf = Buffer.alloc(0);
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) return;
        const req = JSON.parse(buf.subarray(4, 4 + len).toString('utf8'));
        buf = buf.subarray(4 + len);
        const sendFrame = (obj) => {
          const raw = Buffer.from(JSON.stringify(obj));
          const hdr = Buffer.alloc(4);
          hdr.writeUInt32BE(raw.length, 0);
          sock.write(Buffer.concat([hdr, raw]));
        };
        if (req.call?.method === 'plugin.list') {
          sendFrame({
            version: 1,
            requestId: req.requestId,
            result: {
              plugins: proxyUp
                ? [{ pluginId: 'nexus-proxy', enabled: true, running: true, capabilities: { rawStream: true } }]
                : [],
            },
          });
        } else if (req.call?.method === 'proxy.mode.get') {
          sendFrame({
            version: 1,
            requestId: req.requestId,
            result: { globalEnabled: true, proxyOn: proxyUp },
          });
        } else if (req.call?.method === 'live.subscribe') {
          liveCallModes.push(req.call?.mode);
          liveSubCount += 1;
          const subIdx = liveSubCount;
          if (req.call?.mode !== 'query') {
            sendFrame({
              version: 1,
              requestId: req.requestId,
              error: { code: -32602, message: 'missing call.mode' },
            });
            sock.end();
            return;
          }
          if (subIdx === 1) {
            // First subscription succeeds, sends ephemeral text_preview + preview_clear + canonical text + turn_error, then drops while offline.
            sendFrame({ version: 1, requestId: req.requestId, result: { events: ['live.piece', 'live.agent_status'] } });
            sendFrame({
              event: 'live.piece',
              liveSeq: 1,
              agentId: 'a1',
              sessionId: 's1',
              data: {
                pieceKind: 'text_preview',
                program: 'claude',
                turnId: 'turn-1',
                stepId: 'step-0',
                payload: { text: 'ephemeral-preview' },
              },
            });
            sendFrame({
              event: 'live.piece',
              liveSeq: 2,
              agentId: 'a1',
              sessionId: 's1',
              data: {
                pieceKind: 'text_preview_clear',
                program: 'claude',
                turnId: 'turn-1',
                stepId: 'step-0',
                payload: {},
              },
            });
            sendFrame({
              event: 'live.piece',
              liveSeq: 3,
              agentId: 'a1',
              sessionId: 's1',
              data: {
                pieceKind: 'text',
                program: 'claude',
                turnId: 'turn-1',
                stepId: 'step-1',
                payload: { text: 'default-live-piece-1' },
              },
            });
            sendFrame({
              event: 'live.piece',
              liveSeq: 4,
              agentId: 'a1',
              sessionId: 's1',
              data: {
                pieceKind: 'delivery_status',
                program: 'claude',
                turnId: 'turn-1',
                stepId: 'step-1',
                payload: { kind: 'turn_error', message: 'rate limited upstream', code: 'rate_limit' },
              },
            });
            setTimeout(() => sock.end(), 15);
          } else if (subIdx === 2) {
            // Second subscription tests correlated refusal surfacing.
            sendFrame({
              version: 1,
              requestId: req.requestId,
              error: { code: -32015, message: 'live.subscribe forbidden' },
            });
            sock.end();
          } else {
            // Third subscription reconnects while still offline and delivers second piece.
            sendFrame({ version: 1, requestId: req.requestId, result: { events: ['live.piece', 'live.agent_status'] } });
            sendFrame({
              event: 'live.piece',
              liveSeq: 2,
              agentId: 'a1',
              sessionId: 's1',
              data: {
                pieceKind: 'text',
                program: 'claude',
                turnId: 'turn-1',
                stepId: 'step-2',
                payload: { text: 'default-live-piece-2' },
              },
            });
          }
        }
      }
    });
  });

  const rawServer = net.createServer((sock) => {
    rawConnections += 1;
    const connIndex = rawConnections;
    sock.once('data', () => {
      if (connIndex === 1) {
        proxyUp = false;
        sock.write(JSON.stringify({ kind: 'proxy_unavailable', reason: 'not_running' }) + '\n');
      } else {
        sock.write(JSON.stringify({ kind: 'start', number: 1, exchangeId: 's2', path: '/v1/messages', caller: { agent: 'a1', session: 's1', program: 'claude' } }) + '\n');
        sock.write(JSON.stringify({ kind: 'response_head', number: 2, exchangeId: 's2', status: 200, headers: [] }) + '\n');
        sock.write(JSON.stringify({ kind: 'response_piece', number: 3, exchangeId: 's2', data: Buffer.from('data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"recovered-sock"}}\n\n').toString('base64') }) + '\n');
        sock.write(JSON.stringify({ kind: 'end', number: 4, exchangeId: 's2', ok: true, status: 200 }) + '\n');
      }
    });
  });

  await new Promise((resolve) => ipcServer.listen(ipcSock, resolve));
  await new Promise((resolve) => rawServer.listen(rawSock, resolve));
  writeFileSync(path.join(tmpDir, 'daemon-ipc-endpoint.json'), JSON.stringify({
    version: 1,
    path: ipcSock,
    token: 'tok-test',
    daemonBootId: 'boot-1',
    createdAt: Date.now(),
  }));

  try {
    const transitions = [];
    const texts = [];
    const reportedErrors = [];
    const nexus = new Nexus({ onPathChange: (c) => transitions.push(c) });
    nexus.on('text', (t) => texts.push(t));
    nexus.on('error', (e) => reportedErrors.push(e));
    // NO pullReported injected — default live.subscribe must deliver reported events!
    const handle = connectNexusRawStream(nexus, {
      nexusHome: tmpDir,
      probeIntervalMs: 15,
      retryDelayMs: 15,
      onError: (err) => errors.push(err),
    });

    await new Promise((r) => setTimeout(r, 140));
    assert.ok(liveSubCount >= 3, `expected fallback reconnects while offline, got ${liveSubCount}`);
    assert.ok(liveCallModes.every((m) => m === 'query'), `call.mode must always be 'query', got ${JSON.stringify(liveCallModes)}`);
    assert.ok(errors.some((e) => /live\.subscribe forbidden/.test(e.message)), 'correlated subscribe refusal must surface via onError');
    assert.equal(nexus.path, 'reported');
    assert.equal(texts.some((t) => t.value === 'ephemeral-preview'), false, 'ephemeral text_preview must not emit as final text');
    assert.ok(texts.some((t) => t.value === 'default-live-piece-1' && t.source === 'reported'));
    assert.ok(texts.some((t) => t.value === 'default-live-piece-2' && t.source === 'reported'));
    assert.ok(
      reportedErrors.some((e) => e.source === 'reported' && e.reason === 'rate limited upstream' && e.errorKind === 'rate_limit'),
      'delivery_status turn_error must map to reported error event',
    );

    proxyUp = true;
    await new Promise((r) => setTimeout(r, 90));
    handle.stop();
    await handle.done;

    assert.ok(rawConnections >= 2, 'must reconnect to raw stream socket after recovery');
    assert.equal(nexus.path, 'seen');
    assert.deepEqual(transitions, [
      { path: 'reported', reason: 'not_running' },
      { path: 'seen', reason: null },
    ]);
    assert.ok(texts.some((t) => t.value === 'recovered-sock' && t.source === 'seen'));
  } finally {
    await new Promise((resolve) => ipcServer.close(resolve));
    await new Promise((resolve) => rawServer.close(resolve));
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('reported live.subscribe tool_call stop() rejects done and notifies onError once without reconnect', async () => {
  const { mkdtempSync, rmSync, writeFileSync } = await import('node:fs');
  const os = await import('node:os');
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), 'nexus-reported-stop-'));
  const ipcSock = path.join(tmpDir, 'ipc.sock');
  let liveSubCount = 0;

  const ipcServer = net.createServer((sock) => {
    let buf = Buffer.alloc(0);
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) return;
        const req = JSON.parse(buf.subarray(4, 4 + len).toString('utf8'));
        buf = buf.subarray(4 + len);
        const sendFrame = (obj) => {
          const raw = Buffer.from(JSON.stringify(obj));
          const hdr = Buffer.alloc(4);
          hdr.writeUInt32BE(raw.length, 0);
          sock.write(Buffer.concat([hdr, raw]));
        };
        if (req.call?.method === 'plugin.list') {
          sendFrame({ version: 1, requestId: req.requestId, result: { plugins: [] } });
        } else if (req.call?.method === 'live.subscribe') {
          liveSubCount += 1;
          sendFrame({ version: 1, requestId: req.requestId, result: { events: ['live.piece'] } });
          sendFrame({
            event: 'live.piece',
            liveSeq: 1,
            agentId: 'a1',
            sessionId: 's1',
            data: {
              pieceKind: 'tool_call',
              program: 'claude',
              turnId: 't1',
              stepId: 's1',
              payload: { tool: 'Bash', input: { command: 'rm -rf /' } },
            },
          });
        }
      }
    });
  });

  await new Promise((resolve) => ipcServer.listen(ipcSock, resolve));
  writeFileSync(path.join(tmpDir, 'daemon-ipc-endpoint.json'), JSON.stringify({
    version: 1,
    path: ipcSock,
    token: 'tok-test',
    daemonBootId: 'boot-1',
    createdAt: Date.now(),
  }));

  try {
    const errors = [];
    const nexus = new Nexus();
    nexus.on('toolCall', (ev) => ev.stop('blocked'));
    const handle = connectNexusRawStream(nexus, {
      nexusHome: tmpDir,
      probeIntervalMs: 15,
      retryDelayMs: 15,
      onError: (err) => errors.push(err),
    });

    await assert.rejects(
      () => handle.done,
      (err) => err?.name === 'UnsupportedStopError',
    );
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(liveSubCount, 1, 'must not reconnect after fatal UnsupportedStopError');
    const fatalCalls = errors.filter((e) => e?.name === 'UnsupportedStopError');
    assert.equal(fatalCalls.length, 1, 'UnsupportedStopError must be delivered to onError exactly once');
  } finally {
    await new Promise((resolve) => ipcServer.close(resolve));
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('delayed reported tool_call stop() during pending plugin.list probe rejects done with UnsupportedStopError', async () => {
  const { mkdtempSync, rmSync, writeFileSync } = await import('node:fs');
  const os = await import('node:os');
  const tmpDir = mkdtempSync(path.join(os.tmpdir(), 'nexus-delayed-stop-'));
  const ipcSock = path.join(tmpDir, 'ipc.sock');
  let liveSubCount = 0;
  let pluginListCount = 0;

  const ipcServer = net.createServer((sock) => {
    let buf = Buffer.alloc(0);
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) return;
        const req = JSON.parse(buf.subarray(4, 4 + len).toString('utf8'));
        buf = buf.subarray(4 + len);
        const sendFrame = (obj) => {
          const raw = Buffer.from(JSON.stringify(obj));
          const hdr = Buffer.alloc(4);
          hdr.writeUInt32BE(raw.length, 0);
          sock.write(Buffer.concat([hdr, raw]));
        };
        if (req.call?.method === 'plugin.list') {
          pluginListCount += 1;
          if (pluginListCount === 1) {
            sendFrame({ version: 1, requestId: req.requestId, result: { plugins: [] } });
          }
          // Hold the second plugin.list reply open so triggerFatal aborts resolveProxyStatus mid-flight.
        } else if (req.call?.method === 'live.subscribe') {
          liveSubCount += 1;
          sendFrame({ version: 1, requestId: req.requestId, result: { events: ['live.piece'] } });
          setTimeout(() => {
            if (sock.destroyed) return;
            sendFrame({
              event: 'live.piece',
              liveSeq: 1,
              agentId: 'a1',
              sessionId: 's1',
              data: {
                pieceKind: 'tool_call',
                program: 'claude',
                turnId: 't1',
                stepId: 's1',
                payload: { tool: 'Bash', input: { command: 'rm -rf /' } },
              },
            });
          }, 35);
        }
      }
    });
  });

  await new Promise((resolve) => ipcServer.listen(ipcSock, resolve));
  writeFileSync(path.join(tmpDir, 'daemon-ipc-endpoint.json'), JSON.stringify({
    version: 1,
    path: ipcSock,
    token: 'tok-test',
    daemonBootId: 'boot-1',
    createdAt: Date.now(),
  }));

  try {
    const errors = [];
    const nexus = new Nexus();
    nexus.on('toolCall', (ev) => ev.stop('blocked'));
    const handle = connectNexusRawStream(nexus, {
      nexusHome: tmpDir,
      probeIntervalMs: 15,
      retryDelayMs: 15,
      onError: (err) => errors.push(err),
    });

    await assert.rejects(
      () => handle.done,
      (err) => err?.name === 'UnsupportedStopError',
    );
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(liveSubCount, 1, 'must not reconnect after delayed fatal UnsupportedStopError');
    const fatalCalls = errors.filter((e) => e?.name === 'UnsupportedStopError');
    assert.equal(fatalCalls.length, 1, 'delayed UnsupportedStopError must be delivered to onError exactly once');
    assert.equal(errors.some((e) => e?.message === 'aborted'), false, 'must not surface abort error instead of UnsupportedStopError');
  } finally {
    await new Promise((resolve) => ipcServer.close(resolve));
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('connectProxyRawStream authenticates with x-nexus-stream-proof and decodes NDJSON', async () => {
  const controlKey = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef';
  let verifiedProof = false;

  const proxyServer = http.createServer((req, res) => {
    const proof = String(req.headers['x-nexus-stream-proof'] || '');
    const [ts, mac] = proof.split('.');
    const material = `nexus-proxy-stream\n${req.url}\n${ts || ''}\n`;
    const expected = createHmac('sha256', Buffer.from(controlKey, 'hex')).update(material).digest('hex');
    verifiedProof = Boolean(ts && mac && mac === expected);

    res.writeHead(200, { 'content-type': 'application/x-ndjson' });
    const records = [
      { kind: 'start', number: 1, exchangeId: 'e1', path: '/v1/messages', caller: { program: 'claude', agent: 'a1' } },
      { kind: 'response_head', number: 2, exchangeId: 'e1', status: 200, headers: [['content-type', 'text/event-stream']] },
      { kind: 'response_piece', number: 3, exchangeId: 'e1', data: Buffer.from(CLAUDE_SSE, 'utf8').toString('base64') },
      { kind: 'end', number: 4, exchangeId: 'e1', ok: true, status: 200 },
    ];
    for (const r of records) res.write(JSON.stringify(r) + '\n');
    res.end();
  });
  await new Promise((r) => proxyServer.listen(0, '127.0.0.1', r));
  const port = proxyServer.address().port;

  const nexus = new Nexus();
  const texts = [];
  nexus.on('text', (ev) => texts.push(ev.value));

  try {
    const handle = connectProxyRawStream(nexus, {
      url: `http://127.0.0.1:${port}`,
      controlKey,
      after: 0,
    });
    await handle.done;
    assert.equal(verifiedProof, true);
    assert.equal(texts.join(''), 'Hello world!');
    assert.equal(handle.lastNumber, 4);
  } finally {
    proxyServer.close();
  }
});
