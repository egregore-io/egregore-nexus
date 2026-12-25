/** Incremental UTF-8, SSE, and JSON body framing. Never throws. */

/** Parse JSON text safely; broken JSON is handed on as text. */
export function safeJson(text) {
  if (typeof text !== 'string') return text;
  const trimmed = text.trim();
  if (!trimmed) return {};
  try {
    return JSON.parse(trimmed);
  } catch {
    return text;
  }
}

/**
 * Create a streaming framer that accepts Uint8Array, Buffer, string, or pre-parsed objects.
 * Handles arbitrary byte splits, including cuts inside multi-byte UTF-8 characters.
 * Emits `{ payload, original }` items for each completed SSE event or JSON body.
 */
export function createStreamFramer() {
  const decoder = new TextDecoder('utf-8', { fatal: false });
  let lineBuf = '';
  let dataLines = [];
  let sawSse = false;
  let plainBuf = '';

  function flushSseEvent(out) {
    if (dataLines.length === 0) return;
    const raw = dataLines.join('\n').trim();
    dataLines = [];
    if (!raw || raw === '[DONE]') return;
    try {
      out.push({ payload: JSON.parse(raw), original: raw });
    } catch {
      out.push({ payload: raw, original: raw });
    }
  }

  function processText(text, out) {
    if (!text) return;
    lineBuf += text;
    if (!sawSse) plainBuf += text;

    for (;;) {
      const nl = lineBuf.indexOf('\n');
      if (nl === -1) break;
      let line = lineBuf.slice(0, nl);
      lineBuf = lineBuf.slice(nl + 1);
      if (line.endsWith('\r')) line = line.slice(0, -1);

      if (line === '') {
        if (sawSse) flushSseEvent(out);
        continue;
      }
      if (line.startsWith('data:')) {
        sawSse = true;
        plainBuf = '';
        let val = line.slice(5);
        if (val.startsWith(' ')) val = val.slice(1);
        dataLines.push(val);
        continue;
      }
      if (line.startsWith('event:') || line.startsWith('id:') || line.startsWith('retry:') || line.startsWith(':')) {
        sawSse = true;
        plainBuf = '';
      }
    }
  }

  return {
    push(chunk) {
      const out = [];
      if (chunk === null || chunk === undefined) return out;
      if (typeof chunk === 'string') {
        processText(chunk, out);
        return out;
      }
      if (chunk instanceof Uint8Array || ArrayBuffer.isView(chunk)) {
        const bytes = chunk instanceof Uint8Array
          ? chunk
          : new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
        processText(decoder.decode(bytes, { stream: true }), out);
        return out;
      }
      // Already a parsed payload object.
      out.push({ payload: chunk, original: chunk });
      return out;
    },

    end() {
      const out = [];
      const tail = decoder.decode();
      if (tail) processText(tail, out);

      if (sawSse) {
        if (lineBuf.length > 0) {
          let line = lineBuf.endsWith('\r') ? lineBuf.slice(0, -1) : lineBuf;
          lineBuf = '';
          if (line.startsWith('data:')) {
            let val = line.slice(5);
            if (val.startsWith(' ')) val = val.slice(1);
            dataLines.push(val);
          }
        }
        flushSseEvent(out);
        return out;
      }

      const body = plainBuf.trim();
      plainBuf = '';
      lineBuf = '';
      if (!body) return out;
      try {
        const parsed = JSON.parse(body);
        if (Array.isArray(parsed)) {
          for (const item of parsed) out.push({ payload: item, original: item });
        } else {
          out.push({ payload: parsed, original: parsed });
        }
      } catch {
        out.push({ payload: body, original: body });
      }
      return out;
    },
  };
}
