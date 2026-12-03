import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import * as sdk from '../src/index.mjs';

const vectors = JSON.parse(await readFile(new URL('../../fixtures/acp-duplex.v1.json', import.meta.url)));
test('lossless wire model preserves raw numeric tokens, null/absence and prototype keys', () => {
  assert.equal(typeof sdk.parseAcpMessage, 'function', 'owned lossless parser is exported');
  for (const vector of vectors.valid) {
    const frame = sdk.parseAcpMessage(vector.raw);
    assert.equal(frame.raw, vector.raw);
    assert.equal(frame.idKey, vector.idKey);
  }
  const { value } = sdk.parseAcpMessage(vectors.valid[0].raw);
  assert.equal(value.result.large.raw, '9007199254740993');
  assert.equal(value.result.huge.raw, '1e400');
  assert.equal(value.result.decimal.raw, '0.12345678901234567890123456789');
  assert.equal(value.result.explicit, null);
  assert.equal(Object.hasOwn(value.result, 'absent'), false);
  assert.equal(Object.getPrototypeOf(value.result), null);
  assert.equal(value.result.__proto__.safe, true);
  assert.equal(Object.isFrozen(value.result), true);
  assert.throws(() => JSON.stringify(value), /lossless/i);
  assert.throws(() => Number(value.result.large), /explicit/i);
  assert.throws(() => value.result.large.asSafeInteger(), /safe/i);
  assert.equal(sdk.parseAcpMessage(vectors.valid[1].raw).value.id.asSafeInteger(), 1);
});
test('lossless admission rejects duplicates, fractional/oversized IDs, BOM, UTF8 and depth', () => {
  assert.equal(typeof sdk.parseAcpMessage, 'function');
  for (const raw of vectors.invalid) assert.throws(() => sdk.parseAcpMessage(raw), /invalid ACP/i);
  assert.throws(() => sdk.parseAcpMessage(Buffer.from([0xff])), /invalid ACP/i);
  assert.throws(() => sdk.parseAcpMessage('{"jsonrpc":"2.0","method":"x","params":' + '['.repeat(129) + '0' + ']'.repeat(129) + '}'), /invalid ACP/i);
  assert.throws(() => sdk.parseAcpMessage('{"jsonrpc":"2.0","id":1e99999999999999999999,"result":{}}'), /invalid ACP/i);
});
test('lossless encoder refuses unsafe Numbers and encodes explicit tokens without invoking getters', () => {
  assert.equal(typeof sdk.stringifyAcpJson, 'function');
  const n = new sdk.JsonNumber('1e400');
  assert.equal(sdk.stringifyAcpJson({ n }), '{"n":1e400}');
  for (const value of [9007199254740992, Infinity, NaN, 0.1]) assert.throws(() => sdk.stringifyAcpJson({ value }));
  let invoked = false;
  const unsafe = Object.defineProperty({}, 'value', { enumerable: true, get() { invoked = true; return 1; } });
  assert.throws(() => sdk.stringifyAcpJson(unsafe));
  assert.equal(invoked, false);
});
