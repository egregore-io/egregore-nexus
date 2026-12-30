/** Google Generative / Cloud Code format adapter. */

import {
  createStreamFramer,
  matchesFormatPath,
  parseRetryAfterMs,
} from '../format.mjs';

export const google = {
  name: 'google',

  speaks(path) {
    return matchesFormatPath('google', path);
  },

  limitsFromHeaders(headers, nowMs) {
    const retryAfterMs = parseRetryAfterMs(headers, nowMs);
    if (retryAfterMs === undefined) return [];
    return [{ kind: 'limit', windows: [], retryAfterMs }];
  },

  reader() {
    const framer = createStreamFramer();
    let model;

    function handlePayload(raw) {
      if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
        return [{ kind: 'unknown' }];
      }

      if (raw.error && typeof raw.error === 'object' && typeof raw.error.message === 'string') {
        const ev = { kind: 'error', reason: raw.error.message };
        if (typeof raw.error.code === 'number') ev.status = raw.error.code;
        if (typeof raw.error.status === 'string' && raw.error.status) ev.errorKind = raw.error.status;
        return [ev];
      }

      // Support both wrapped `{ response: { candidates, usageMetadata } }` and unwrapped payloads.
      const body = raw.response && typeof raw.response === 'object' ? raw.response : raw;
      if (typeof body.modelVersion === 'string' && body.modelVersion.trim()) {
        model = body.modelVersion.trim();
      } else if (typeof raw.modelVersion === 'string' && raw.modelVersion.trim()) {
        model = raw.modelVersion.trim();
      }

      const out = [];
      const parts = body.candidates?.[0]?.content?.parts;
      if (Array.isArray(parts)) {
        for (const part of parts) {
          if (!part || typeof part !== 'object') continue;
          if (part.functionCall && typeof part.functionCall === 'object') {
            out.push({
              kind: 'toolCall',
              id: typeof part.functionCall.id === 'string' ? part.functionCall.id : '',
              tool: typeof part.functionCall.name === 'string' ? part.functionCall.name : '',
              input: part.functionCall.args ?? {},
            });
          } else if (typeof part.text === 'string' && part.text.length > 0) {
            out.push({ kind: part.thought ? 'thinking' : 'text', value: part.text });
          }
        }
      }

      const u = body.usageMetadata;
      if (u && typeof u === 'object' && (typeof u.promptTokenCount === 'number' || typeof u.candidatesTokenCount === 'number')) {
        if (typeof u.candidatesTokenCount === 'number' && u.candidatesTokenCount > 0) {
          const ev = {
            kind: 'usage',
            input: typeof u.promptTokenCount === 'number' ? u.promptTokenCount : 0,
            output: u.candidatesTokenCount,
            cached: typeof u.cachedContentTokenCount === 'number' ? u.cachedContentTokenCount : 0,
          };
          if (model) ev.model = model;
          out.push(ev);
        }
      }

      return out.length > 0 ? out : [{ kind: 'unknown' }];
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
      return out;
    };

    return read;
  },

  refuse(reason, status = 403) {
    return {
      status,
      body: {
        error: {
          code: status,
          status: 'PERMISSION_DENIED',
          message: typeof reason === 'string' ? reason : String(reason ?? ''),
        },
      },
    };
  },
};
