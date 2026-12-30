/** Anthropic Messages format adapter: stream/JSON -> one shape, and refusal back. */

import {
  createStreamFramer,
  finiteNumber,
  headerValue,
  matchesFormatPath,
  parseRetryAfterMs,
  safeJson,
} from '../format.mjs';

function clampPercent(n) {
  return Math.max(0, Math.min(100, n));
}

function roundClean(n) {
  return Math.abs(n - Math.round(n)) < 1e-9 ? Math.round(n) : Math.round(n * 1000) / 1000;
}

function extractTextFromContent(content) {
  if (typeof content === 'string') return content;
  if (!Array.isArray(content)) return '';
  const parts = [];
  for (const block of content) {
    if (block && typeof block === 'object' && block.type === 'text' && typeof block.text === 'string') {
      parts.push(block.text);
    }
  }
  return parts.join('');
}

function parseAllowance(raw) {
  const root = raw.rate_limits && typeof raw.rate_limits === 'object' ? raw.rate_limits : raw;
  const HOUR = 3600;
  const specs = [
    ['5h', 'five_hour', 5 * HOUR],
    ['7d', 'seven_day', 7 * 24 * HOUR],
    ['7d_opus', 'seven_day_opus', 7 * 24 * HOUR],
    ['7d_sonnet', 'seven_day_sonnet', 7 * 24 * HOUR],
    ['7d_oauth_apps', 'seven_day_oauth_apps', 7 * 24 * HOUR],
  ];
  const windows = [];
  for (const [label, key, windowSeconds] of specs) {
    const slot = root[key];
    if (!slot || typeof slot !== 'object') continue;
    const used = finiteNumber(slot.utilization);
    const resetRaw = typeof slot.resets_at === 'string'
      ? slot.resets_at
      : typeof slot.resetsAt === 'string' ? slot.resetsAt : undefined;
    const resetMs = resetRaw ? Date.parse(resetRaw) : Number.NaN;
    const resetsAtUnixSec = Number.isFinite(resetMs) ? Math.floor(resetMs / 1000) : null;
    if (used === undefined && resetsAtUnixSec === null) continue;
    const pct = used === undefined ? null : roundClean(clampPercent(used));
    windows.push({
      window: label,
      usedPercent: pct,
      resetsAtUnixSec,
      status: pct !== null && pct >= 100 ? 'exhausted' : null,
      windowSeconds,
    });
  }
  return windows;
}

export const anthropic = {
  name: 'anthropic',

  speaks(path) {
    return matchesFormatPath('anthropic', path);
  },

  limitsFromHeaders(headers, nowMs) {
    const windows = [];
    for (const label of ['5h', '7d']) {
      const usedRaw = finiteNumber(headerValue(headers, `anthropic-ratelimit-unified-${label}-utilization`));
      const resetRaw = finiteNumber(headerValue(headers, `anthropic-ratelimit-unified-${label}-reset`));
      const status = headerValue(headers, `anthropic-ratelimit-unified-${label}-status`) ?? null;
      if (usedRaw !== undefined || resetRaw !== undefined || status !== null) {
        windows.push({
          window: label,
          usedPercent: usedRaw === undefined ? null : roundClean(clampPercent(usedRaw * 100)),
          resetsAtUnixSec: resetRaw === undefined ? null : Math.trunc(resetRaw),
          status,
        });
      }
    }
    const retryAfterMs = parseRetryAfterMs(headers, nowMs);
    if (windows.length === 0 && retryAfterMs === undefined) return [];
    const ev = { kind: 'limit', windows };
    if (retryAfterMs !== undefined) ev.retryAfterMs = retryAfterMs;
    return [ev];
  },

  reader() {
    const framer = createStreamFramer();
    const tools = new Map();
    let input = 0;
    let output = 0;
    let cached = 0;
    let cacheWrite = 0;
    let model;

    function handlePayload(raw) {
      if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
        return [{ kind: 'unknown' }];
      }

      // Request body: { messages: [...] } without a stream event type
      if (typeof raw.type !== 'string' && Array.isArray(raw.messages)) {
        const reqModel = typeof raw.model === 'string' && raw.model.trim() ? raw.model.trim() : undefined;
        if (reqModel) model = reqModel;
        for (let i = raw.messages.length - 1; i >= 0; i -= 1) {
          const msg = raw.messages[i];
          if (msg && typeof msg === 'object' && msg.role === 'user') {
            const text = extractTextFromContent(msg.content);
            return [{ kind: 'message', role: 'user', text, ...(model ? { model } : {}) }];
          }
        }
        return [];
      }

      // Allowance response JSON
      if (typeof raw.type !== 'string' && (raw.five_hour || raw.seven_day || raw.rate_limits)) {
        const windows = parseAllowance(raw);
        return windows.length > 0 ? [{ kind: 'limit', windows }] : [{ kind: 'unknown' }];
      }

      switch (raw.type) {
        case 'message_start': {
          const msg = raw.message && typeof raw.message === 'object' ? raw.message : {};
          if (typeof msg.model === 'string' && msg.model.trim()) model = msg.model.trim();
          const u = msg.usage && typeof msg.usage === 'object' ? msg.usage : {};
          if (typeof u.input_tokens === 'number') input = Math.max(input, u.input_tokens);
          if (typeof u.output_tokens === 'number') output = Math.max(output, u.output_tokens);
          if (typeof u.cache_read_input_tokens === 'number') cached = Math.max(cached, u.cache_read_input_tokens);
          if (typeof u.cache_creation_input_tokens === 'number') cacheWrite = Math.max(cacheWrite, u.cache_creation_input_tokens);
          const ev = { kind: 'message', role: 'assistant', text: '' };
          if (typeof msg.id === 'string' && msg.id) ev.id = msg.id;
          if (model) ev.model = model;
          return [ev];
        }

        case 'content_block_start': {
          const block = raw.content_block && typeof raw.content_block === 'object' ? raw.content_block : {};
          if (block.type === 'tool_use' && typeof raw.index === 'number') {
            tools.set(raw.index, {
              id: typeof block.id === 'string' ? block.id : '',
              tool: typeof block.name === 'string' ? block.name : '',
              input: '',
            });
          }
          return [];
        }

        case 'content_block_delta': {
          const delta = raw.delta && typeof raw.delta === 'object' ? raw.delta : {};
          if (typeof delta.text === 'string' && delta.text.length > 0) {
            return [{ kind: 'text', value: delta.text }];
          }
          if (typeof delta.thinking === 'string' && delta.thinking.length > 0) {
            return [{ kind: 'thinking', value: delta.thinking }];
          }
          if (typeof delta.partial_json === 'string' && typeof raw.index === 'number') {
            const t = tools.get(raw.index);
            if (t) t.input += delta.partial_json;
          }
          return [];
        }

        case 'content_block_stop': {
          if (typeof raw.index !== 'number') return [];
          const t = tools.get(raw.index);
          tools.delete(raw.index);
          return t ? [{ kind: 'toolCall', id: t.id, tool: t.tool, input: safeJson(t.input) }] : [];
        }

        case 'message_delta': {
          const u = raw.usage && typeof raw.usage === 'object' ? raw.usage : {};
          if (typeof u.input_tokens === 'number') input = Math.max(input, u.input_tokens);
          if (typeof u.output_tokens === 'number') output = Math.max(output, u.output_tokens);
          if (typeof u.cache_read_input_tokens === 'number') cached = Math.max(cached, u.cache_read_input_tokens);
          if (typeof u.cache_creation_input_tokens === 'number') cacheWrite = Math.max(cacheWrite, u.cache_creation_input_tokens);
          const ev = { kind: 'usage', input, output, cached };
          if (cacheWrite > 0) ev.cacheWrite = cacheWrite;
          if (model) ev.model = model;
          return [ev];
        }

        case 'message': {
          // Non-streaming Anthropic response body.
          const out = [];
          if (typeof raw.model === 'string' && raw.model.trim()) model = raw.model.trim();
          const msgEv = { kind: 'message', role: typeof raw.role === 'string' ? raw.role : 'assistant', text: extractTextFromContent(raw.content) };
          if (typeof raw.id === 'string' && raw.id) msgEv.id = raw.id;
          if (model) msgEv.model = model;
          out.push(msgEv);
          if (Array.isArray(raw.content)) {
            for (const block of raw.content) {
              if (!block || typeof block !== 'object') continue;
              if (block.type === 'thinking' && typeof block.thinking === 'string') {
                out.push({ kind: 'thinking', value: block.thinking });
              } else if (block.type === 'text' && typeof block.text === 'string') {
                out.push({ kind: 'text', value: block.text });
              } else if (block.type === 'tool_use') {
                out.push({
                  kind: 'toolCall',
                  id: typeof block.id === 'string' ? block.id : '',
                  tool: typeof block.name === 'string' ? block.name : '',
                  input: block.input ?? {},
                });
              }
            }
          }
          if (raw.usage && typeof raw.usage === 'object') {
            const u = raw.usage;
            if (typeof u.input_tokens === 'number') input = Math.max(input, u.input_tokens);
            if (typeof u.output_tokens === 'number') output = Math.max(output, u.output_tokens);
            if (typeof u.cache_read_input_tokens === 'number') cached = Math.max(cached, u.cache_read_input_tokens);
            if (typeof u.cache_creation_input_tokens === 'number') cacheWrite = Math.max(cacheWrite, u.cache_creation_input_tokens);
            const uEv = { kind: 'usage', input, output, cached };
            if (cacheWrite > 0) uEv.cacheWrite = cacheWrite;
            if (model) uEv.model = model;
            out.push(uEv);
          }
          return out;
        }

        case 'message_stop':
        case 'ping':
          return [];

        case 'error': {
          const errObj = raw.error && typeof raw.error === 'object' ? raw.error : {};
          const reason = typeof errObj.message === 'string'
            ? errObj.message
            : typeof raw.message === 'string' ? raw.message : 'unknown error';
          const ev = { kind: 'error', reason };
          if (typeof errObj.type === 'string' && errObj.type) ev.errorKind = errObj.type;
          return [ev];
        }

        default:
          return [{ kind: 'unknown' }];
      }
    }

    const read = (chunk) => {
      if (chunk !== null && typeof chunk === 'object' && !(chunk instanceof Uint8Array) && !ArrayBuffer.isView(chunk)) {
        return handlePayload(chunk);
      }
      const out = [];
      for (const item of framer.push(chunk)) {
        out.push(...handlePayload(item.payload));
      }
      return out;
    };

    read.end = () => {
      const out = [];
      for (const item of framer.end()) {
        out.push(...handlePayload(item.payload));
      }
      for (const [idx, t] of tools.entries()) {
        tools.delete(idx);
        out.push({ kind: 'toolCall', id: t.id, tool: t.tool, input: safeJson(t.input) });
      }
      return out;
    };

    return read;
  },

  refuse(reason, status = 403) {
    return {
      status,
      body: {
        type: 'error',
        error: {
          type: 'permission_error',
          message: typeof reason === 'string' ? reason : String(reason ?? ''),
        },
      },
    };
  },
};
