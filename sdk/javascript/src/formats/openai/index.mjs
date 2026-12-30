/** OpenAI Responses & Chat Completions format adapter. */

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

export const openai = {
  name: 'openai',

  speaks(path) {
    return matchesFormatPath('openai', path);
  },

  limitsFromHeaders(headers, nowMs) {
    const windows = [];
    for (const label of ['primary', 'secondary']) {
      const usedRaw = finiteNumber(headerValue(headers, `x-codex-${label}-used-percent`));
      const resetRaw = finiteNumber(headerValue(headers, `x-codex-${label}-reset-at`));
      if (usedRaw !== undefined || resetRaw !== undefined) {
        windows.push({
          window: label,
          usedPercent: usedRaw === undefined ? null : roundClean(clampPercent(usedRaw)),
          resetsAtUnixSec: resetRaw === undefined ? null : Math.trunc(resetRaw),
          status: null,
        });
      }
    }
    const remReq = finiteNumber(headerValue(headers, 'x-ratelimit-remaining-requests'));
    const remTok = finiteNumber(headerValue(headers, 'x-ratelimit-remaining-tokens'));
    if (remReq !== undefined || remTok !== undefined) {
      windows.push({
        window: 'ratelimit',
        usedPercent: null,
        resetsAtUnixSec: null,
        status: null,
        remainingRequests: remReq ?? null,
        remainingTokens: remTok ?? null,
      });
    }
    const retryAfterMs = parseRetryAfterMs(headers, nowMs);
    if (windows.length === 0 && retryAfterMs === undefined) return [];
    const ev = { kind: 'limit', windows };
    if (retryAfterMs !== undefined) ev.retryAfterMs = retryAfterMs;
    return [ev];
  },

  reader() {
    const framer = createStreamFramer();
    const chatTools = new Map();
    let model;

    function flushChatTools(out) {
      if (chatTools.size === 0) return;
      for (const [idx, t] of chatTools.entries()) {
        chatTools.delete(idx);
        out.push({
          kind: 'toolCall',
          id: t.id,
          tool: t.tool,
          input: safeJson(t.arguments),
        });
      }
    }

    function usageFromObj(u) {
      if (!u || typeof u !== 'object') return null;
      const input = typeof u.input_tokens === 'number'
        ? u.input_tokens
        : typeof u.prompt_tokens === 'number' ? u.prompt_tokens : undefined;
      const output = typeof u.output_tokens === 'number'
        ? u.output_tokens
        : typeof u.completion_tokens === 'number' ? u.completion_tokens : undefined;
      if (input === undefined && output === undefined) return null;
      const cached =
        typeof u.input_tokens_details?.cached_tokens === 'number'
          ? u.input_tokens_details.cached_tokens
          : typeof u.prompt_tokens_details?.cached_tokens === 'number'
            ? u.prompt_tokens_details.cached_tokens
            : 0;
      const ev = { kind: 'usage', input: input ?? 0, output: output ?? 0, cached };
      if (model) ev.model = model;
      return ev;
    }

    function handlePayload(raw) {
      if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
        return [{ kind: 'unknown' }];
      }

      if (typeof raw.response?.model === 'string' && raw.response.model.trim()) {
        model = raw.response.model.trim();
      } else if (typeof raw.model === 'string' && raw.model.trim()) {
        model = raw.model.trim();
      }

      // OpenAI Responses API events
      if (typeof raw.type === 'string') {
        switch (raw.type) {
          case 'response.created': {
            const ev = { kind: 'message', role: 'assistant', text: '' };
            if (typeof raw.response?.id === 'string' && raw.response.id) ev.id = raw.response.id;
            if (model) ev.model = model;
            return [ev];
          }
          case 'response.output_text.delta':
            return typeof raw.delta === 'string' && raw.delta.length > 0
              ? [{ kind: 'text', value: raw.delta }]
              : [];
          case 'response.reasoning_summary_text.delta':
          case 'response.reasoning_text.delta':
            return typeof raw.delta === 'string' && raw.delta.length > 0
              ? [{ kind: 'thinking', value: raw.delta }]
              : [];
          case 'response.output_item.done': {
            const item = raw.item && typeof raw.item === 'object' ? raw.item : {};
            if (item.type === 'function_call') {
              return [{
                kind: 'toolCall',
                id: typeof item.call_id === 'string' ? item.call_id : (typeof item.id === 'string' ? item.id : ''),
                tool: typeof item.name === 'string' ? item.name : '',
                input: safeJson(typeof item.arguments === 'string' ? item.arguments : ''),
              }];
            }
            return [];
          }
          case 'response.completed':
          case 'response.incomplete': {
            const u = usageFromObj(raw.response?.usage);
            return u ? [u] : [];
          }
          case 'response.failed': {
            const err = raw.response?.error;
            const reason = typeof err?.message === 'string' ? err.message : 'response failed';
            const ev = { kind: 'error', reason };
            if (typeof err?.code === 'string' && err.code) ev.errorKind = err.code;
            return [ev];
          }
          case 'error': {
            const reason = typeof raw.message === 'string'
              ? raw.message
              : typeof raw.error?.message === 'string' ? raw.error.message : 'unknown error';
            const ev = { kind: 'error', reason };
            if (typeof raw.code === 'string' && raw.code) ev.errorKind = raw.code;
            else if (typeof raw.error?.type === 'string' && raw.error.type) ev.errorKind = raw.error.type;
            return [ev];
          }
          case 'response.in_progress':
          case 'response.output_item.added':
          case 'response.content_part.added':
          case 'response.content_part.done':
          case 'response.output_text.done':
          case 'response.function_call_arguments.delta':
          case 'response.function_call_arguments.done':
            return [];
          default:
            return [{ kind: 'unknown' }];
        }
      }

      // OpenAI error JSON without top-level type
      if (raw.error && typeof raw.error === 'object' && typeof raw.error.message === 'string') {
        const ev = { kind: 'error', reason: raw.error.message };
        if (typeof raw.error.type === 'string' && raw.error.type) ev.errorKind = raw.error.type;
        return [ev];
      }

      // Chat Completions streaming or non-streaming JSON
      if (Array.isArray(raw.choices)) {
        const out = [];
        for (const choice of raw.choices) {
          if (!choice || typeof choice !== 'object') continue;
          const delta = choice.delta && typeof choice.delta === 'object' ? choice.delta : null;
          if (delta) {
            if (typeof delta.reasoning_content === 'string' && delta.reasoning_content.length > 0) {
              out.push({ kind: 'thinking', value: delta.reasoning_content });
            } else if (typeof delta.reasoning === 'string' && delta.reasoning.length > 0) {
              out.push({ kind: 'thinking', value: delta.reasoning });
            }
            if (typeof delta.content === 'string' && delta.content.length > 0) {
              out.push({ kind: 'text', value: delta.content });
            }
            if (Array.isArray(delta.tool_calls)) {
              for (const tc of delta.tool_calls) {
                if (!tc || typeof tc !== 'object') continue;
                const idx = typeof tc.index === 'number' ? tc.index : 0;
                const slot = chatTools.get(idx) ?? { id: '', tool: '', arguments: '' };
                if (typeof tc.id === 'string' && tc.id) slot.id = tc.id;
                if (typeof tc.function?.name === 'string' && tc.function.name) slot.tool = tc.function.name;
                if (typeof tc.function?.arguments === 'string') slot.arguments += tc.function.arguments;
                chatTools.set(idx, slot);
              }
            }
            if (typeof choice.finish_reason === 'string' && choice.finish_reason) {
              flushChatTools(out);
            }
          }

          const message = choice.message && typeof choice.message === 'object' ? choice.message : null;
          if (message) {
            const text = typeof message.content === 'string' ? message.content : '';
            const msgEv = { kind: 'message', role: typeof message.role === 'string' ? message.role : 'assistant', text };
            if (typeof raw.id === 'string' && raw.id) msgEv.id = raw.id;
            if (model) msgEv.model = model;
            out.push(msgEv);
            if (text) out.push({ kind: 'text', value: text });
            if (Array.isArray(message.tool_calls)) {
              for (const tc of message.tool_calls) {
                if (!tc || typeof tc !== 'object') continue;
                out.push({
                  kind: 'toolCall',
                  id: typeof tc.id === 'string' ? tc.id : '',
                  tool: typeof tc.function?.name === 'string' ? tc.function.name : '',
                  input: safeJson(typeof tc.function?.arguments === 'string' ? tc.function.arguments : ''),
                });
              }
            }
          }
        }
        const u = usageFromObj(raw.usage);
        if (u) out.push(u);
        return out;
      }

      // Usage-only trailing chunk in chat completions
      if (raw.usage && typeof raw.usage === 'object') {
        const u = usageFromObj(raw.usage);
        if (u) return [u];
      }

      return [{ kind: 'unknown' }];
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
      flushChatTools(out);
      return out;
    };

    return read;
  },

  refuse(reason, status = 403) {
    return {
      status,
      body: {
        error: {
          type: 'permission_denied',
          message: typeof reason === 'string' ? reason : String(reason ?? ''),
        },
      },
    };
  },
};
