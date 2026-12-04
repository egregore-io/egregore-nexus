/** Lossless JSON boundary. No protocol object is passed through JSON.parse/stringify. */
export const FRAME_BYTES = 16 * 1024 * 1024;
const DEPTH = 128;
const NODES = 262144;
const NUMERIC = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/y;
const validNumber = token => typeof token === 'string' && /^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(token);
export class AcpProtocolError extends Error {
  constructor() { super('invalid ACP wire message'); this.name = 'AcpProtocolError'; }
}
const fail = () => { throw new AcpProtocolError(); };
function unicode(text) {
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdbff) {
      const next = text.charCodeAt(++i);
      if (!(next >= 0xdc00 && next <= 0xdfff)) fail();
    } else if (c >= 0xdc00 && c <= 0xdfff) fail();
  }
  return text;
}
/** Canonical exact integer key; exponent magnitude never controls an allocation. */
export function integerKey(token, min = -9223372036854775808n, max = 9223372036854775807n) {
  if (!validNumber(token)) fail();
  const [, sign, whole, fraction = '', exponent = '0'] = /^(-?)([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$/.exec(token);
  let digits = (whole + fraction).replace(/^0+/, '');
  if (!digits) return '0';
  const magnitude = exponent.replace(/^[+-]/, '').replace(/^0+/, '') || '0';
  if (magnitude.length > 8) fail();
  const power = Number((exponent.startsWith('-') ? '-' : '') + magnitude) - fraction.length;
  if (power < 0) {
    if (-power >= digits.length || !/^0*$/.test(digits.slice(power))) fail();
    digits = digits.slice(0, power);
  } else {
    if (digits.length + power > 20) fail();
    digits += '0'.repeat(power);
  }
  if (digits.length > 20) fail();
  const number = BigInt(sign + digits);
  if (number < min || number > max) fail();
  return number.toString();
}
export class JsonNumber {
  constructor(raw) {
    if (!validNumber(raw) || raw.length > FRAME_BYTES) fail();
    Object.defineProperty(this, 'raw', { value: raw, enumerable: true }); Object.freeze(this);
  }
  asSafeInteger() {
    try { return Number(integerKey(this.raw, BigInt(Number.MIN_SAFE_INTEGER), BigInt(Number.MAX_SAFE_INTEGER))); }
    catch { throw new TypeError('JSON number is not an exact safe integer'); }
  }
  [Symbol.toPrimitive]() { throw new TypeError('lossless JSON numbers require explicit safe conversion'); }
  toJSON() { throw new TypeError('use stringifyAcpJson for lossless JSON'); }
}
export function parseAcpJson(input) {
  let raw;
  try { raw = typeof input === 'string' ? input : new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(input); }
  catch { return fail(); }
  if (Buffer.byteLength(raw) > FRAME_BYTES) fail();
  let index = 0, nodes = 0;
  const whitespace = () => { while (' \n\r\t'.includes(raw[index]) && index < raw.length) index++; };
  const string = () => {
    if (raw[index++] !== '"') fail();
    const start = index - 1;
    while (index < raw.length) {
      const char = raw[index++];
      if (char === '\\') { index++; continue; }
      if (char === '"') {
        try { return unicode(JSON.parse(raw.slice(start, index))); } catch { return fail(); }
      }
    }
    return fail();
  };
  const value = depth => {
    if (++nodes > NODES) fail();
    whitespace(); const first = raw[index];
    if (first === '{' || first === '[') {
      if (depth >= DEPTH) fail();
      const object = first === '{', close = object ? '}' : ']';
      const out = object ? Object.create(null) : [];
      index++; whitespace();
      if (raw[index] !== close) for (;;) {
        let key;
        if (object) {
          key = string(); if (Object.hasOwn(out, key)) fail(); whitespace();
          if (raw[index++] !== ':') fail();
        }
        const child = value(depth + 1);
        if (object) Object.defineProperty(out, key, { value: child, enumerable: true });
        else out.push(child);
        whitespace();
        if (raw[index] !== ',') break;
        index++; whitespace();
        if (raw[index] === close) fail();
      }
      if (raw[index++] !== close) fail();
      return Object.freeze(out);
    }
    if (first === '"') return string();
    for (const [word, decoded] of [['null', null], ['true', true], ['false', false]]) {
      if (raw.startsWith(word, index)) { index += word.length; return decoded; }
    }
    NUMERIC.lastIndex = index; const token = NUMERIC.exec(raw);
    if (!token) fail(); index = NUMERIC.lastIndex; return new JsonNumber(token[0]);
  };
  const decoded = value(0); whitespace(); if (index !== raw.length) fail();
  return decoded;
}
export const jsonObject = value => value !== null && typeof value === 'object' && !Array.isArray(value) && !(value instanceof JsonNumber);
export function parseAcpMessage(input) {
  let raw;
  try { raw = typeof input === 'string' ? input : new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(input); }
  catch { return fail(); }
  const value = parseAcpJson(raw);
  if (!jsonObject(value) || value.jsonrpc !== '2.0') fail();
  const has = key => Object.hasOwn(value, key);
  const method = has('method'); let idKey;
  if (has('id')) {
    const id = value.id;
    if (id === null) idKey = 'null';
    else if (typeof id === 'string') idKey = `s:${id}`;
    else if (id instanceof JsonNumber) idKey = `n:${integerKey(id.raw)}`;
    else fail();
  }
  let kind;
  if (method) {
    if (typeof value.method !== 'string' || has('result') || has('error')) fail();
    kind = has('id') ? 'request' : 'notification';
  } else {
    if (!has('id') || has('result') === has('error') || has('params')) fail();
    if (has('error')) {
      if (!jsonObject(value.error) || !(value.error.code instanceof JsonNumber) || typeof value.error.message !== 'string') fail();
      integerKey(value.error.code.raw, -2147483648n, 2147483647n);
    }
    kind = 'response';
  }
  return Object.freeze({ raw, value, kind, ...(method ? { method: value.method } : {}), ...(has('id') ? { idKey } : {}) });
}
export function stringifyAcpJson(input) {
  const seen = new Set(); let nodes = 0, bytes = 0;
  const charge = text => { bytes += Buffer.byteLength(text); if (bytes > FRAME_BYTES) fail(); return text; };
  const encode = (value, depth) => {
    if (++nodes > NODES || depth > DEPTH) fail();
    if (value instanceof JsonNumber) return charge(value.raw);
    if (value === null || typeof value === 'boolean') return charge(String(value));
    if (typeof value === 'string') return charge(JSON.stringify(unicode(value)));
    if (typeof value === 'number') {
      if (!Number.isSafeInteger(value)) throw new TypeError('use JsonNumber for non-safe-integer JSON numbers');
      return charge(Object.is(value, -0) ? '-0' : String(value));
    }
    if (!value || typeof value !== 'object' || seen.has(value)) fail();
    if (!Array.isArray(value) && ![null, Object.prototype].includes(Object.getPrototypeOf(value))) fail();
    seen.add(value);
    const entries = Object.getOwnPropertyDescriptors(value), out = [];
    if (Reflect.ownKeys(value).some(key => typeof key !== 'string')) fail();
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i++) {
        const item = entries[i]; if (!item || !Object.hasOwn(item, 'value')) fail();
        out.push(encode(item.value, depth + 1));
      }
      charge('[]' + ','.repeat(Math.max(0, out.length - 1)));
    } else {
      for (const [key, descriptor] of Object.entries(entries)) {
        if (!descriptor.enumerable) continue;
        if (!Object.hasOwn(descriptor, 'value')) fail();
        out.push(charge(JSON.stringify(unicode(key)) + ':') + encode(descriptor.value, depth + 1));
      }
      charge('{}' + ','.repeat(Math.max(0, out.length - 1)));
    }
    seen.delete(value); return Array.isArray(value) ? `[${out.join(',')}]` : `{${out.join(',')}}`;
  };
  return encode(input, 0);
}
