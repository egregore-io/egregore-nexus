/** Raw ACP envelope admission. Method schemas/capabilities remain Core authority. */
export class AcpWireError extends Error {
  constructor() { super("invalid ACP wire message"); this.name = "AcpWireError"; }
}

export interface AcpWireFrame {
  readonly raw: string;
  readonly kind: "request" | "notification" | "response";
  readonly method?: string;
  readonly idJson?: string;
  readonly idKey?: string;
  /** Exact raw JSON text of each direct `params` member; only when requested. */
  readonly paramsJson?: ReadonlyMap<string, string>;
}

const MAX_BYTES = 16 * 1024 * 1024;
const MAX_DEPTH = 128;
const NUMBER = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/y;
interface Token {
  type: "object" | "array" | "string" | "number" | "null" | "boolean";
  start: number;
  end: number;
  text?: string;
  fields?: Map<string, Token>;
}

/**
 * Scan the entire JSON text with duplicate/depth checks but retain only envelope
 * fields. Never turn arbitrary payloads/numbers into JS objects or Number.
 * JSON.parse is used only for individual string tokens, never protocol objects.
 */
export function parseAcpWire(raw: string, limits = { maxBytes: MAX_BYTES, maxDepth: MAX_DEPTH }, options: { params?: boolean } = {}): AcpWireFrame {
  if (!Number.isSafeInteger(limits.maxBytes) || limits.maxBytes <= 0 || limits.maxBytes > MAX_BYTES ||
      !Number.isSafeInteger(limits.maxDepth) || limits.maxDepth <= 0 || limits.maxDepth > MAX_DEPTH ||
      Buffer.byteLength(raw, "utf8") > limits.maxBytes) throw new AcpWireError();
  let index = 0;
  const fail = (): never => { throw new AcpWireError(); };
  const whitespace = () => {
    while (index < raw.length && (raw[index] === " " || raw[index] === "\t" || raw[index] === "\r" || raw[index] === "\n")) index++;
  };
  const string = (): string => {
    if (raw[index] !== '"') return fail();
    const start = index++;
    while (index < raw.length) {
      const char = raw[index++];
      if (char === "\\") { index++; continue; }
      if (char === '"') {
        let decoded: string;
        try { decoded = JSON.parse(raw.slice(start, index)) as string; } catch { return fail(); }
        // serde/Rust's UTF-8 data model cannot represent lone UTF-16 surrogates.
        for (let cursor = 0; cursor < decoded.length; cursor++) {
          const code = decoded.charCodeAt(cursor);
          if (code >= 0xd800 && code <= 0xdbff) {
            const next = decoded.charCodeAt(++cursor);
            if (!(next >= 0xdc00 && next <= 0xdfff)) return fail();
          } else if (code >= 0xdc00 && code <= 0xdfff) return fail();
        }
        return decoded;
      }
    }
    return fail();
  };
  const value = (depth: number, capture = false): Token => {
    whitespace();
    const start = index;
    const first = raw[index];
    if (first === "{" || first === "[") {
      if (depth >= limits.maxDepth) return fail();
      const object = first === "{";
      const close = object ? "}" : "]";
      const keys = new Set<string>();
      const fields = capture && object ? new Map<string, Token>() : undefined;
      index++;
      whitespace();
      if (raw[index] !== close) {
        for (;;) {
          let key: string | undefined;
          if (object) {
            key = string();
            if (keys.has(key)) return fail();
            keys.add(key);
            whitespace();
            if (raw[index++] !== ":") return fail();
          }
          const child = value(depth + 1, capture && (key === "error" || (depth === 0 && key === "params" && options.params === true)));
          if (key !== undefined) fields?.set(key, child);
          whitespace();
          if (raw[index] !== ",") break;
          index++;
          whitespace();
          if (raw[index] === close) return fail();
        }
      }
      if (raw[index++] !== close) return fail();
      return { type: object ? "object" : "array", start, end: index, ...(fields ? { fields } : {}) };
    }
    if (first === '"') {
      const text = string();
      return { type: "string", start, end: index, ...(capture || depth === 1 ? { text } : {}) };
    }
    for (const [word, type] of [["null", "null"], ["true", "boolean"], ["false", "boolean"]] as const) {
      if (raw.startsWith(word, index)) { index += word.length; return { type, start, end: index }; }
    }
    NUMBER.lastIndex = index;
    const numeric = NUMBER.exec(raw);
    if (!numeric) return fail();
    index = NUMBER.lastIndex;
    return { type: "number", start, end: index };
  };

  const root = value(0, true);
  whitespace();
  const fields = root.fields;
  if (index !== raw.length || root.type !== "object" || !fields || fields.get("jsonrpc")?.text !== "2.0") return fail();
  const id = fields.get("id");
  let idJson: string | undefined;
  let idKey: string | undefined;
  if (id) {
    idJson = raw.slice(id.start, id.end);
    if (id.type === "string") idKey = `s:${id.text!}`;
    else if (id.type === "null") idKey = "null";
    else if (id.type === "number") idKey = `n:${integerToken(idJson, -9223372036854775808n, 9223372036854775807n)}`;
    else return fail();
  }
  const method = fields.get("method");
  const result = fields.has("result");
  const error = fields.get("error");
  const params = fields.get("params");
  let kind: AcpWireFrame["kind"];
  if (method) {
    if (method.type !== "string" || result || error) return fail();
    kind = id ? "request" : "notification";
  } else {
    if (!id || result === Boolean(error) || params) return fail();
    if (error) {
      const code = error.fields?.get("code");
      const message = error.fields?.get("message");
      if (error.type !== "object" || code?.type !== "number" || message?.type !== "string") return fail();
      integerToken(raw.slice(code.start, code.end), -2147483648n, 2147483647n);
    }
    kind = "response";
  }
  const members = options.params === true && params?.fields
    ? new Map([...params.fields].map(([key, token]) => [key, raw.slice(token.start, token.end)] as const)) : undefined;
  return Object.freeze({ raw, kind, ...(method ? { method: method.text! } : {}), ...(id ? { idJson, idKey } : {}), ...(members ? { paramsJson: members } : {}) });
}

/** Exact integer comparison; exponent length never becomes an allocation size. */
function integerToken(token: string, min: bigint, max: bigint): string {
  const match = /^(-?)([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$/.exec(token);
  if (!match) throw new AcpWireError();
  let digits = (match[2]! + (match[3] ?? "")).replace(/^0+/, "");
  if (!digits) return "0";
  const exponent = match[4] ?? "0";
  const magnitude = exponent.replace(/^[+-]/, "").replace(/^0+/, "") || "0";
  // A nonzero number cannot be an in-range integer if its exponent dwarfs
  // the bounded input length. Avoid parsing gigantic exponent text as Number.
  if (magnitude.length > 8) throw new AcpWireError();
  const power = Number((exponent.startsWith("-") ? "-" : "") + magnitude) - (match[3]?.length ?? 0);
  if (power < 0) {
    const fractional = -power;
    if (fractional >= digits.length || !/^0*$/.test(digits.slice(-fractional))) throw new AcpWireError();
    digits = digits.slice(0, -fractional);
  } else {
    if (digits.length + power > 20) throw new AcpWireError();
    digits += "0".repeat(power);
  }
  if (digits.length > 20) throw new AcpWireError();
  const value = BigInt(`${match[1]}${digits}`);
  if (value < min || value > max) throw new AcpWireError();
  return value.toString();
}

/** Only requests get replies. Never answer a notification or a response. */
export function acpWireError(request: AcpWireFrame, code: number, message: string): string | undefined {
  if (request.kind !== "request") return undefined;
  if (!Number.isInteger(code) || code < -2147483648 || code > 2147483647) throw new AcpWireError();
  return `{"jsonrpc":"2.0","id":${request.idJson},"error":${JSON.stringify({ code, message })}}`;
}
