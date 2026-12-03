// @vitest-environment node
import { describe, expect, it } from "vitest";
import { parseAcpWire, acpWireError, AcpWireError } from "./wire";
import corpus from "../../../../sdk/fixtures/acp-v1-session.json";

describe("raw ACP wire boundary", () => {
  it("keeps the original bytes without converting extension numbers or keys", () => {
    const raw = ' {"jsonrpc":"2.0","id":9223372036854775807,"method":"session/prompt","params":{"sessionId":"primary","prompt":[],"_meta":{"n":1.2300e+400,"unsigned":18446744073709551615,"__proto__":{"value":1},"$serde_json::private::Number":"ordinary"}}} ';
    const frame = parseAcpWire(raw);
    expect(frame).toEqual({ raw, kind: "request", method: "session/prompt", idJson: "9223372036854775807", idKey: "n:9223372036854775807" });
    expect(({} as Record<string, unknown>).value).toBeUndefined();
  });

  it.each([
    ['"hello"', 's:hello'], ['"h\\u0065llo"', 's:hello'],
    ["null", "null"], ["-0", "n:0"], ["0.00e-99999999", "n:0"],
    ["1e0", "n:1"], ["10.00e-1", "n:1"], ["1e-00000", "n:1"],
    ["-9223372036854775808", "n:-9223372036854775808"],
  ])("preserves and exactly identifies permitted ID %s", (id, key) => {
    const frame = parseAcpWire(`{"jsonrpc":"2.0","id":${id},"method":"_extension"}`);
    expect(frame.idJson).toBe(id);
    expect(frame.idKey).toBe(key);
  });

  it.each(["1.5", "1e-1", "9223372036854775808", "18446744073709551616", "-9223372036854775809", "1e9999999999", "{}", "[]", "true"])("refuses invalid ID %s without rounding", id => {
    expect(() => parseAcpWire(`{"jsonrpc":"2.0","id":${id},"method":"_extension"}`)).toThrow(AcpWireError);
  });

  it("distinguishes notification, null result, and absent result", () => {
    expect(parseAcpWire('{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}').kind).toBe("notification");
    expect(parseAcpWire('{"jsonrpc":"2.0","id":null,"result":null}').kind).toBe("response");
    expect(() => parseAcpWire('{"jsonrpc":"2.0","id":null}')).toThrow(AcpWireError);
  });

  it("retains exact error envelopes and IDs when producing local failures", () => {
    const request = parseAcpWire('{"jsonrpc":"2.0","id":1.00e0,"method":"_extension"}');
    const raw = acpWireError(request, -32601, "unsupported method");
    expect(raw).toBe('{"jsonrpc":"2.0","id":1.00e0,"error":{"code":-32601,"message":"unsupported method"}}');
    if (raw === undefined) throw new Error("request error reply missing");
    expect(parseAcpWire(raw).idKey).toBe("n:1");
    expect(acpWireError(parseAcpWire('{"jsonrpc":"2.0","method":"_event"}'), -32601, "unsupported")).toBeUndefined();
    expect(acpWireError(parseAcpWire('{"jsonrpc":"2.0","id":1,"result":null}'), -32601, "unsupported")).toBeUndefined();
  });

  it.each([
    '{"jsonrpc":"2.0","jsonrpc":"2.0","method":"_event"}',
    '{"jsonrpc":"2.0","method":"_event","params":{"a":1,"\\u0061":1}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"x":[{"same":null,"same":null}]}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"__proto__":1,"__proto__":1}}',
    '{"jsonrpc":"2.0","method":"_event","result":null}',
    '{"jsonrpc":"2.0","id":1,"result":null,"error":{"code":1,"message":"bad"}}',
    '{"jsonrpc":"2.0","id":1,"result":null,"params":{}}',
    '{"jsonrpc":"2.0","__proto__":{"method":"_event"}}',
    '[{"jsonrpc":"2.0","method":"_event"}]',
    '{"jsonrpc":"2.0","id":1,"error":{"code":1.2,"message":"bad"}}',
    '{"jsonrpc":"2.0","id":1,"error":{"code":2147483648,"message":"bad"}}',
    '{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":null}}',
  ])("refuses duplicate/mixed/invalid envelope %s", raw => {
    expect(() => parseAcpWire(raw)).toThrow(AcpWireError);
  });

  it.each([
    '{"jsonrpc":"2.0","method":"_event",}',
    '{"jsonrpc":"2.0","method":"_event","params":{"n":01}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"n":1.}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"n":1e}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"x":[1,]}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"x":"\\x00"}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"x":"\\ud800"}}',
    '{"jsonrpc":"2.0","method":"_event","params":{"x":"\\udc00"}}',
    '{"jsonrpc":"2.0","method":"_event"} trailing',
  ])("refuses invalid nested JSON without logging content", raw => {
    try { parseAcpWire(raw); expect.fail("must reject"); }
    catch (error) { expect(error).toBeInstanceOf(AcpWireError); expect(String(error)).toBe("AcpWireError: invalid ACP wire message"); }
  });

  it("counts UTF-8 bytes and bounds nesting before stack exhaustion", () => {
    const raw = '{"jsonrpc":"2.0","method":"_event","params":{"text":"🦉"}}';
    expect(parseAcpWire(raw, { maxBytes: Buffer.byteLength(raw), maxDepth: 128 }).raw).toBe(raw);
    expect(() => parseAcpWire(raw, { maxBytes: Buffer.byteLength(raw) - 1, maxDepth: 128 })).toThrow(AcpWireError);
    const nested = (count: number) => '{"jsonrpc":"2.0","method":"_event","params":{"nested":' + '['.repeat(count) + 'null' + ']'.repeat(count) + '}}';
    expect(parseAcpWire(nested(126)).kind).toBe("notification");
    expect(() => parseAcpWire(nested(127))).toThrow(AcpWireError);
    expect(() => parseAcpWire(nested(10000))).toThrow(AcpWireError);
  });

  it("is envelope admission only, not method-schema or capability certification", () => {
    expect(parseAcpWire('{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{}}').method).toBe("session/prompt");
    expect(parseAcpWire('{"jsonrpc":"2.0","id":1,"method":""}').method).toBe("");
    expect(parseAcpWire('{"jsonrpc":"2.0","id":1,"method":"_extension","params":null}').kind).toBe("request");
  });

  it.each(corpus.valid)("admits shared stable-v1 envelope $name", fixture => {
    expect(parseAcpWire(JSON.stringify(fixture.message)).kind).toBe(fixture.kind);
  });
  it.each(corpus.rawNegative)("rejects shared raw-negative $name", fixture => {
    expect(() => parseAcpWire(fixture.wire)).toThrow(AcpWireError);
  });
});

describe("opt-in direct params member tokens", () => {
  it("returns exact raw member lexemes only when requested, without converting numbers", () => {
    const raw = '{"jsonrpc":"2.0","method":"_x","params":{ "responseId" : 9007199254740993, "one":1.0e0,"s":"\\u0063ontext-1","nested":{"a":[1,{"b":2}]},"n":null}}';
    expect(parseAcpWire(raw)).not.toHaveProperty("paramsJson");
    const frame = parseAcpWire(raw, undefined, { params: true });
    expect([...frame.paramsJson!]).toEqual([["responseId", "9007199254740993"], ["one", "1.0e0"], ["s", '"\\u0063ontext-1"'], ["nested", '{"a":[1,{"b":2}]}'], ["n", "null"]]);
    expect(frame).toMatchObject({ raw, kind: "notification", method: "_x" });
  });
  it("still refuses duplicate, oversized-depth and non-object params structures", () => {
    expect(() => parseAcpWire('{"jsonrpc":"2.0","method":"_x","params":{"a":1,"a":2}}', undefined, { params: true })).toThrow(AcpWireError);
    expect(() => parseAcpWire('{"jsonrpc":"2.0","method":"_x","params":{"a":[[1]]}}', { maxBytes: 1024, maxDepth: 3 }, { params: true })).toThrow(AcpWireError);
    expect(parseAcpWire('{"jsonrpc":"2.0","method":"_x","params":[1]}', undefined, { params: true })).not.toHaveProperty("paramsJson");
  });
});
