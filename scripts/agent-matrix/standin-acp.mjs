#!/usr/bin/env node
// Minimal ACP v1 stand-in speaking newline-delimited JSON-RPC 2.0 over stdio.
// Zero network, zero real logins. Controlled via STANDIN_* environment variables.

import readline from 'node:readline';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';

const args = process.argv.slice(2);

const harness = process.env.STANDIN_HARNESS || 'acp';

const HARNESS_VERSIONS = {
  agy: '1.6.0',
  claude: '2.1.205',
  codex: '0.100.0',
  opencode: '2.4.1',
};

if (args.includes('--version') || args.includes('-V') || args.includes('-v')) {
  process.stdout.write(`${HARNESS_VERSIONS[harness] || '1.6.0'}\n`);
  process.exit(0);
}

if (args.includes('--help') || args.includes('-h')) {
  process.stdout.write('Usage: standin [acp] [options]\n  acp  Run Agent Client Protocol stdio server\n');
  process.exit(0);
}

const loadDelayMs = Number(process.env.STANDIN_LOAD_DELAY_MS || '0');
const initDelayMs = Number(process.env.STANDIN_INIT_DELAY_MS || '0');
const promptDelayMs = Number(process.env.STANDIN_PROMPT_DELAY_MS || '0');
const journalPath = process.env.STANDIN_JOURNAL || '';

function record(event, detail = {}) {
  if (!journalPath) return;
  try {
    fs.appendFileSync(
      journalPath,
      JSON.stringify({ ts: Date.now(), harness, mode: 'headless', pid: process.pid, event, ...detail }) + '\n',
    );
  } catch {}
}

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + '\n');
}

function sleep(ms) {
  return ms > 0 ? new Promise((r) => setTimeout(r, ms)) : Promise.resolve();
}

// Simulate a genuinely busy slow load (e.g. loading a large conversation) rather than a
// deadlocked 0-CPU process by burning ~25ms of CPU work every 4s during long load delays.
async function sleepLoading(ms) {
  if (ms <= 0) return;
  if (ms < 10_000) {
    await sleep(ms);
    return;
  }
  const end = Date.now() + ms;
  let counter = 0;
  while (Date.now() < end) {
    const workUntil = Date.now() + 25;
    while (Date.now() < workUntil) {
      crypto.createHash('sha256').update(String(counter++)).digest();
    }
    const rem = end - Date.now();
    if (rem <= 0) break;
    await sleep(Math.min(4_000, rem));
  }
}

function summarizeText(text) {
  if (typeof text !== 'string' || !text.length) return null;
  const bytes = Buffer.byteLength(text, 'utf8');
  return {
    bytes,
    head: text.slice(0, 120),
    tail: text.slice(-120),
  };
}

function collectInstructionsEvidence() {
  const evidence = [];

  // Codex: CODEX_CONFIG JSON developer_instructions
  if (process.env.CODEX_CONFIG) {
    try {
      const cfg = JSON.parse(process.env.CODEX_CONFIG);
      if (typeof cfg?.developer_instructions === 'string' && cfg.developer_instructions.length > 0) {
        evidence.push({ source: 'codex_config', ...summarizeText(cfg.developer_instructions) });
      }
    } catch {}
  }

  // OpenCode: OPENCODE_CONFIG_CONTENT JSON instructions file array
  if (process.env.OPENCODE_CONFIG_CONTENT) {
    try {
      const cfg = JSON.parse(process.env.OPENCODE_CONFIG_CONTENT);
      const list = Array.isArray(cfg?.instructions) ? cfg.instructions : [];
      for (const p of list) {
        if (typeof p === 'string' && fs.existsSync(p)) {
          const text = fs.readFileSync(p, 'utf8');
          evidence.push({ source: 'opencode_instructions_file', path: p, ...summarizeText(text) });
        }
      }
    } catch {}
  }

  // Antigravity: AGENTS.md materialized in session plugin-workspace, --add-dir, or cwd
  const agyCandidates = [
    path.join(process.cwd(), '.agents', 'rules', 'AGENTS.md'),
  ];
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--add-dir' && args[i + 1]) {
      agyCandidates.push(path.join(args[i + 1], '.agents', 'rules', 'AGENTS.md'));
    } else if (args[i].startsWith('--add-dir=')) {
      agyCandidates.push(path.join(args[i].slice('--add-dir='.length), '.agents', 'rules', 'AGENTS.md'));
    }
  }
  const nexusHome = process.env.NEXUS_HOME || '';
  const sid = process.env.NEXUS_SESSION_ID || '';
  if (nexusHome && sid) {
    agyCandidates.push(
      path.join(nexusHome, 'antigravity-sessions', sid, 'plugin-workspace', '.agents', 'rules', 'AGENTS.md'),
    );
  }
  const seenAgy = new Set();
  for (const p of agyCandidates) {
    if (seenAgy.has(p)) continue;
    seenAgy.add(p);
    if (fs.existsSync(p)) {
      try {
        const text = fs.readFileSync(p, 'utf8');
        evidence.push({ source: 'agy_rules_file', path: p, ...summarizeText(text) });
      } catch {}
    }
  }

  return evidence;
}

let currentModelId = 'standin-default';

function sessionMetadata() {
  return {
    models: {
      currentModelId,
      availableModels: [
        { modelId: 'standin-default', name: 'Stand-in Default' },
        { modelId: 'standin-fast', name: 'Stand-in Fast' },
      ],
    },
    modes: {
      currentModeId: 'bypassPermissions',
      availableModes: [
        { id: 'default', name: 'Default' },
        { id: 'bypassPermissions', name: 'Bypass Permissions' },
      ],
    },
    configOptions: [
      {
        id: 'model',
        name: 'Model',
        category: 'model',
        type: 'select',
        currentValue: currentModelId,
        options: [
          { value: 'standin-default', name: 'Stand-in Default' },
          { value: 'standin-fast', name: 'Stand-in Fast' },
        ],
      },
    ],
  };
}

const sessions = new Set();
let currentSessionId = null;
let activePrompt = null;
const queuedPrompts = [];
const pendingPermissions = new Map();

// Non-secret proxy placeholder account id extraction (only accepts the nx_proxy_placeholder_ prefix).
let proxyPlaceholderAccountId = '';
for (const key of [
  'CLAUDE_CODE_OAUTH_TOKEN',
  'ANTHROPIC_AUTH_TOKEN',
  'OPENAI_API_KEY',
  'NEXUS_PROXY_PLACEHOLDER_TOKEN',
]) {
  const val = (process.env[key] || '').trim();
  if (val.startsWith('nx_proxy_placeholder_')) {
    proxyPlaceholderAccountId = val.slice('nx_proxy_placeholder_'.length);
    break;
  }
}

record('start', {
  argv: args,
  cwd: process.cwd(),
  home: process.env.HOME || '',
  claudeConfigDir: process.env.CLAUDE_CONFIG_DIR || '',
  codexHome: process.env.CODEX_HOME || '',
  xdgConfigHome: process.env.XDG_CONFIG_HOME || '',
  xdgDataHome: process.env.XDG_DATA_HOME || '',
  antigravityHome: process.env.ANTIGRAVITY_HOME || '',
  proxyPlaceholderAccountId,
  nexusSessionId: process.env.NEXUS_SESSION_ID || '',
  nexusName: process.env.NEXUS_NAME || '',
  envKeys: Object.keys(process.env).filter(
    (k) =>
      k.startsWith('STANDIN_') ||
      k.startsWith('NEXUS_') ||
      k === 'HOME' ||
      k === 'CLAUDE_CONFIG_DIR' ||
      k === 'CODEX_HOME' ||
      k === 'XDG_CONFIG_HOME' ||
      k === 'XDG_DATA_HOME',
  ),
  instructions: collectInstructionsEvidence(),
});

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });

rl.on('line', async (raw) => {
  const line = raw.trim();
  if (!line) return;
  let msg;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }

  const { id, method, params } = msg;
  if (!method && id !== undefined && id !== null && pendingPermissions.has(String(id))) {
    const resolver = pendingPermissions.get(String(id));
    pendingPermissions.delete(String(id));
    resolver(msg);
    return;
  }
  if (method) record('rpc', { method, hasId: id !== undefined });

  if (method === 'session/cancel') {
    const cancelSid = params?.sessionId || activePrompt?.sid || currentSessionId || '';
    record('cancelled', {
      sessionId: cancelSid,
      nexusSessionId: process.env.NEXUS_SESSION_ID || '',
      nexusName: process.env.NEXUS_NAME || '',
    });
    if (activePrompt) {
      const pending = activePrompt;
      activePrompt = null;
      for (const t of pending.timers || []) clearTimeout(t);
      if (pending.timer) clearTimeout(pending.timer);
      if (typeof pending.onCancel === 'function') pending.onCancel();
      send({
        jsonrpc: '2.0',
        id: pending.id,
        result: {
          stopReason: 'cancelled',
        },
      });
      drainQueuedPrompts();
    }
    if (id !== undefined && id !== null) {
      send({ jsonrpc: '2.0', id, result: {} });
    }
    return;
  }

  if (id === undefined || id === null) {
    return;
  }

  try {
    if (method === 'initialize') {
      await sleep(initDelayMs);
      send({
        jsonrpc: '2.0',
        id,
        result: {
          protocolVersion: params?.protocolVersion ?? 1,
          agentCapabilities: {
            loadSession: true,
            sessionCapabilities: {
              resume: {},
            },
          },
          agentInfo: {
            name: `standin-${harness}`,
            version: '1.0.0',
          },
        },
      });
      return;
    }

    if (method === 'session/new') {
      await sleepLoading(loadDelayMs);
      const sid = `standin-${harness}-${crypto.randomBytes(6).toString('hex')}`;
      sessions.add(sid);
      currentSessionId = sid;

      const sp = params?._meta?.claudeCode?.options?.systemPrompt;
      const spText = typeof sp === 'string' ? sp : typeof sp?.append === 'string' ? sp.append : '';
      const instrList = collectInstructionsEvidence();
      if (spText) {
        instrList.push({ source: 'claude_system_prompt', ...summarizeText(spText) });
      }
      if (instrList.length > 0) {
        record('instructions_received', {
          sessionId: sid,
          nexusSessionId: process.env.NEXUS_SESSION_ID || '',
          nexusName: process.env.NEXUS_NAME || '',
          instructions: instrList,
        });
      }

      send({
        jsonrpc: '2.0',
        id,
        result: {
          sessionId: sid,
          ...sessionMetadata(),
        },
      });
      return;
    }

    if (method === 'session/resume' || method === 'session/load') {
      await sleepLoading(loadDelayMs);
      const sid = params?.sessionId || currentSessionId || `standin-${harness}-resumed`;
      sessions.add(sid);
      currentSessionId = sid;
      send({
        jsonrpc: '2.0',
        id,
        result: {
          ...sessionMetadata(),
        },
      });
      return;
    }

    if (method === 'session/set_config_option') {
      const cfgId = params?.configId || params?.id || '';
      const val = typeof params?.value === 'string' ? params.value : '';
      if (cfgId === 'model' && val) {
        currentModelId = val;
        record('model_changed', {
          sessionId: params?.sessionId || currentSessionId || '',
          nexusSessionId: process.env.NEXUS_SESSION_ID || '',
          nexusName: process.env.NEXUS_NAME || '',
          model: currentModelId,
        });
      }
      send({ jsonrpc: '2.0', id, result: { configOptions: sessionMetadata().configOptions } });
      return;
    }

    if (method === 'session/set_model') {
      const val = typeof params?.modelId === 'string' ? params.modelId : '';
      if (val) {
        currentModelId = val;
        record('model_changed', {
          sessionId: params?.sessionId || currentSessionId || '',
          nexusSessionId: process.env.NEXUS_SESSION_ID || '',
          nexusName: process.env.NEXUS_NAME || '',
          model: currentModelId,
        });
      }
      send({ jsonrpc: '2.0', id, result: {} });
      return;
    }

    if (method === 'session/set_mode') {
      send({ jsonrpc: '2.0', id, result: {} });
      return;
    }

    if (method === 'session/prompt') {
      if (activePrompt) {
        queuedPrompts.push({ id, params });
        return;
      }
      runPromptRequest(id, params);
      return;
    }

    send({
      jsonrpc: '2.0',
      id,
      error: { code: -32601, message: `method not found: ${method}` },
    });
  } catch (err) {
    send({
      jsonrpc: '2.0',
      id,
      error: { code: -32603, message: String(err?.message || err) },
    });
  }
});

function drainQueuedPrompts() {
  if (activePrompt || queuedPrompts.length === 0) return;
  const next = queuedPrompts.shift();
  setImmediate(() => {
    if (activePrompt) {
      queuedPrompts.unshift(next);
      return;
    }
    runPromptRequest(next.id, next.params);
  });
}

function runPromptRequest(id, params) {
  const sid = params?.sessionId || currentSessionId || 'standin-session';
  const promptBlocks = Array.isArray(params?.prompt) ? params.prompt : [];
  const promptText = promptBlocks
    .filter((b) => b && b.type === 'text' && typeof b.text === 'string')
    .map((b) => b.text)
    .join('')
    .trim();
  const reply = `standin-ack:${promptText.slice(0, 120)}`;
  record('prompt', {
    sessionId: sid,
    nexusSessionId: process.env.NEXUS_SESSION_ID || '',
    nexusName: process.env.NEXUS_NAME || '',
    text: promptText.slice(0, 200),
    reply,
  });

  const emitChunk = (text) => {
    send({
      jsonrpc: '2.0',
      method: 'session/update',
      params: {
        sessionId: sid,
        update: {
          sessionUpdate: 'agent_message_chunk',
          content: { type: 'text', text },
        },
      },
    });
  };

  const emitToolStart = (toolCallId, title, kind, rawInput) => {
    send({
      jsonrpc: '2.0',
      method: 'session/update',
      params: {
        sessionId: sid,
        update: {
          sessionUpdate: 'tool_call',
          toolCallId,
          title,
          kind,
          status: 'in_progress',
          rawInput,
        },
      },
    });
  };

  const emitToolDone = (toolCallId, status, outText) => {
    send({
      jsonrpc: '2.0',
      method: 'session/update',
      params: {
        sessionId: sid,
        update: {
          sessionUpdate: 'tool_call_update',
          toolCallId,
          status,
          rawOutput: { text: outText },
          content: [{ type: 'content', content: { type: 'text', text: outText } }],
        },
      },
    });
  };

  const finishWithEndTurn = () => {
    activePrompt = null;
    send({
      jsonrpc: '2.0',
      id,
      result: {
        stopReason: 'end_turn',
        usage: {
          totalTokens: 16,
          inputTokens: 10,
          outputTokens: 6,
        },
      },
    });
    drainQueuedPrompts();
  };

  const streamToolMatch = promptText.match(/\[bridge-stream-tool:([A-Za-z0-9_-]+)\]/);
  const holdMatch = promptText.match(/\[bridge-hold:([A-Za-z0-9_-]+)(?::(\d+))?\]/);
  const bgMatch = promptText.match(/\[spawn-bg:([A-Za-z0-9_-]+)\]/);
  const pacedMatch = promptText.match(/\[bridge-paced:(\d+):(\d+):([A-Za-z0-9_-]+)\]/);
  const selfStartMatch = promptText.match(/\[bridge-self-start:([A-Za-z0-9_-]+)\]/);
  const permMatch = promptText.match(/\[bridge-perm:([A-Za-z0-9_-]+)(?::([A-Za-z0-9_-]+))?\]/);
  const postMatch = promptText.match(/\[bridge-post:([A-Za-z0-9_-]+):([A-Za-z0-9_-]+)\]/);
  const selfRestartMatch = promptText.match(/\[self-restart:([A-Za-z0-9_-]+)(?::(now))?\]/);

  if (selfRestartMatch) {
    const target = selfRestartMatch[1];
    const isNow = selfRestartMatch[2] === 'now';
    const cli = process.env.NEXUS_CLI || 'nexus';
    const args = ['restart', target];
    if (isNow) args.push('--now');
    args.push('--json');
    const res = spawnSync(cli, args, {
      encoding: 'utf8',
      timeout: 15_000,
      env: process.env,
    });
    record('self_restart_called', {
      target,
      now: isNow,
      status: res.status ?? 1,
      stdout: (res.stdout || '').trim().slice(0, 400),
      stderr: (res.stderr || '').trim().slice(0, 300),
      pid: process.pid,
    });
    emitChunk(`self-restart-ack:${target}:${res.status ?? 1}`);
    finishWithEndTurn();
    return;
  }

  if (selfStartMatch) {
    const tok = selfStartMatch[1];
    emitChunk(`self-trigger-ack:${tok}`);
    finishWithEndTurn();
    setTimeout(() => {
      record('self_started', {
        sessionId: sid,
        nexusSessionId: process.env.NEXUS_SESSION_ID || '',
        nexusName: process.env.NEXUS_NAME || '',
        token: tok,
      });
      const chunks = [
        `self-piece-1:${tok} `,
        `self-piece-2:${tok} `,
        `self-piece-3:${tok} `,
        `self-answer:${tok}`,
      ];
      chunks.forEach((chunk, idx) => {
        setTimeout(() => emitChunk(chunk), idx * 40);
      });
    }, 250);
    return;
  }

  if (postMatch) {
    const channel = postMatch[1];
    const tok = postMatch[2];
    const cli = process.env.NEXUS_CLI || 'nexus';
    const res = spawnSync(cli, ['msg', 'post', channel, '-m', `Peer status update ${tok}`], {
      encoding: 'utf8',
      timeout: 10_000,
      env: process.env,
    });
    record('channel_posted', {
      channel,
      token: tok,
      status: res.status ?? 1,
      stderr: (res.stderr || '').slice(0, 200),
    });
    emitChunk(`posted:${channel}:${tok}:${res.status ?? 1}`);
    finishWithEndTurn();
    return;
  }

  if (permMatch) {
    const tok = permMatch[1];
    const cmdKey = permMatch[2] || tok;
    const reqId = `perm_${tok}`;
    const callId = `perm_call_${tok}`;
    const pending = {
      id,
      sid,
      timers: [],
      onCancel: () => {
        pendingPermissions.delete(reqId);
        emitToolDone(callId, 'failed', `perm-cancelled:${tok}`);
      },
    };
    activePrompt = pending;
    emitChunk(`perm-asking:${tok} `);
    pendingPermissions.set(reqId, (resp) => {
      if (activePrompt !== pending) return;
      const outcome = resp?.result?.outcome || {};
      const optionId =
        outcome.optionId ||
        outcome.selected?.optionId ||
        (outcome.outcome === 'cancelled' ? 'cancelled' : 'unknown');
      record('permission_resolved', {
        sessionId: sid,
        nexusSessionId: process.env.NEXUS_SESSION_ID || '',
        nexusName: process.env.NEXUS_NAME || '',
        token: tok,
        optionId,
        outcome,
      });
      emitChunk(`perm-resolved:${tok}:${optionId}`);
      finishWithEndTurn();
    });
    send({
      jsonrpc: '2.0',
      id: reqId,
      method: 'session/request_permission',
      params: {
        sessionId: sid,
        toolCall: {
          toolCallId: callId,
          title: `Run check ${cmdKey}`,
          kind: 'execute',
          status: 'pending',
          rawInput: { command: `echo perm_${cmdKey}` },
        },
        options: [
          { optionId: 'allow_once', name: 'Allow once', kind: 'allow_once' },
          { optionId: 'reject_once', name: 'Deny', kind: 'reject_once' },
        ],
      },
    });
    return;
  }

  if (streamToolMatch) {
    const tok = streamToolMatch[1];
    const callId = `call_${tok}`;
    const pending = { id, sid, timers: [] };
    activePrompt = pending;
    const scheduleWork = (delayMs, fn) => {
      const t = setTimeout(() => {
        if (activePrompt !== pending) return;
        fn();
      }, delayMs);
      pending.timers.push(t);
    };
    scheduleWork(40, () => emitChunk(`live-chunk-a:${tok} `));
    scheduleWork(120, () => emitToolStart(callId, 'read_file', 'read', { path: 'notes.txt' }));
    scheduleWork(220, () => emitToolDone(callId, 'completed', `tool-out:${tok}`));
    scheduleWork(320, () => emitChunk(`live-chunk-b:${tok} `));
    scheduleWork(420, () => {
      emitChunk(`answer:${tok}`);
      finishWithEndTurn();
    });
    return;
  }

  if (bgMatch) {
    const tag = bgMatch[1];
    const bg = spawn('sleep', ['120'], {
      env: { ...process.env, NEXUS_BG_TAG: tag },
      stdio: 'ignore',
    });
    bg.unref();
    record('bg_spawned', { tag, childPid: bg.pid, pid: process.pid, sessionId: sid });
    emitChunk(`bg-ready:${tag}`);
    finishWithEndTurn();
    return;
  }

  if (holdMatch) {
    const tok = holdMatch[1];
    const holdMs = Math.max(200, Number(holdMatch[2] || '30000'));
    const callId = `hold_${tok}`;
    const pending = {
      id,
      sid,
      timers: [],
      onCancel: () => emitToolDone(callId, 'failed', `cancelled:${tok}`),
    };
    activePrompt = pending;
    const scheduleWork = (delayMs, fn) => {
      const t = setTimeout(() => {
        if (activePrompt !== pending) return;
        fn();
      }, delayMs);
      pending.timers.push(t);
    };
    scheduleWork(40, () => emitChunk(`hold-start:${tok} `));
    scheduleWork(100, () => emitToolStart(callId, 'wait_cmd', 'execute', { cmd: 'hold' }));
    scheduleWork(holdMs, () => {
      emitToolDone(callId, 'completed', `hold-timeout:${tok}`);
      emitChunk(`hold-done:${tok}`);
      finishWithEndTurn();
    });
    return;
  }

  if (pacedMatch) {
    const count = Math.min(20, Math.max(2, Number(pacedMatch[1])));
    const intervalMs = Math.min(2_000, Math.max(50, Number(pacedMatch[2])));
    const tok = pacedMatch[3];
    const callId = `paced_${tok}`;
    const pending = { id, sid, timers: [] };
    activePrompt = pending;
    const scheduleWork = (delayMs, fn) => {
      const t = setTimeout(() => {
        if (activePrompt !== pending) return;
        fn();
      }, delayMs);
      pending.timers.push(t);
    };
    let offset = 60;
    for (let i = 1; i <= count; i++) {
      const idx = i;
      scheduleWork(offset, () => emitChunk(`piece-${idx}:${tok} `));
      if (idx === 2) {
        const toolStartAt = offset + Math.max(40, Math.floor(intervalMs / 3));
        const toolDoneAt = offset + Math.max(80, Math.floor((intervalMs * 2) / 3));
        scheduleWork(toolStartAt, () => emitToolStart(callId, 'read_file', 'read', { path: 'notes.txt' }));
        scheduleWork(toolDoneAt, () => emitToolDone(callId, 'completed', `tool-out:${tok}`));
      }
      offset += intervalMs;
    }
    scheduleWork(offset, () => {
      emitChunk(`answer:${tok}`);
      finishWithEndTurn();
    });
    return;
  }

  const finishPrompt = () => {
    emitChunk(reply);
    finishWithEndTurn();
  };

  if (promptDelayMs > 0) {
    emitChunk('working... ');
    const timer = setTimeout(finishPrompt, promptDelayMs);
    activePrompt = { id, sid, timer, timers: [timer] };
  } else {
    finishPrompt();
  }
}

rl.on('close', () => {
  record('stdin_close');
  process.exit(0);
});
