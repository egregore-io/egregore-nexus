import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash, createHmac, randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  HOOK_LAYERS,
  HOOK_TIERS,
  BLOCK_LEVELS,
  KNOWN_HARNESSES,
  HookRegistry,
  ModelTrafficDecision,
  ProxyHookClient,
  UnsupportedHookCombinationError,
  createHookVerdictReceipt,
  getCapabilities,
  supportsHook,
} from '../src/hooks.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const fixture = JSON.parse(readFileSync(join(here, '..', '..', 'fixtures', 'hooks-envelope.json'), 'utf8'));

test('hooks v2 capability table matches shared fixture across all harnesses and layers', () => {
  assert.deepEqual([...HOOK_LAYERS], fixture.layers);
  assert.deepEqual([...HOOK_TIERS], fixture.tiers);
  assert.deepEqual([...BLOCK_LEVELS], fixture.blockLevels);
  assert.deepEqual([...KNOWN_HARNESSES], fixture.harnesses);
  assert.deepEqual(getCapabilities(), fixture.capabilities);
});

test('hooks v2 valid registrations succeed and mark alter/block as requiresApproval', () => {
  const reg = new HookRegistry();
  for (let i = 0; i < fixture.validRegistrations.length; i += 1) {
    const spec = fixture.validRegistrations[i];
    assert.equal(supportsHook(spec.harness, spec.layer, spec.tier, spec.block), true);
    const entry = reg.register({ ...spec, hookId: `h_${i}` }, () => ModelTrafficDecision.pass());
    assert.equal(entry.requiresApproval, spec.tier === 'alter' || spec.tier === 'block');
    assert.equal(entry.onFailure, spec.tier === 'block' ? 'fail_closed' : 'fail_open');
  }
  const manifest = reg.exportManifest();
  assert.equal(manifest.schemaVersion, 1);
  assert.equal(manifest.hooks.length, fixture.validRegistrations.length);
});

test('hooks v2 invalid registrations fail closed at registration (no auto-pick, no silent fallback)', () => {
  const reg = new HookRegistry();
  for (const spec of fixture.invalidRegistrations) {
    assert.equal(supportsHook(spec.harness, spec.layer, spec.tier, spec.block), false, spec.reason);
    assert.throws(
      () => reg.register(spec, () => ModelTrafficDecision.pass()),
      UnsupportedHookCombinationError,
      spec.reason,
    );
  }
  assert.equal(reg.list().length, 0);
});

test('synthetic block decisions and receipts always mark synthetic=true', () => {
  const synth = ModelTrafficDecision.blockSynthetic({ text: 'policy fallback' }, 'policy_denied');
  assert.equal(synth.decision, 'synthetic');
  assert.equal(synth.synthetic, true);
  const receipt = createHookVerdictReceipt({
    hookId: 'guard',
    layer: 'model_traffic',
    tier: 'block',
    block: 'proxy',
    decision: synth.decision,
    synthetic: synth.synthetic,
    reasonCode: synth.reasonCode,
  });
  assert.equal(receipt.synthetic, true);
  assert.equal(receipt.block, 'proxy');
});

test('ProxyHookClient signs Control v1 requests with HMAC-SHA256 and talks to loopback proxy', async () => {
  const key = randomBytes(32);
  const seen = [];
  const server = createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const raw = Buffer.concat(chunks);
      const ts = req.headers['x-nexus-control-timestamp'];
      const nonce = req.headers['x-nexus-control-nonce'];
      const dir = req.headers['x-nexus-control-direction'];
      const sig = req.headers['x-nexus-control-signature'];
      const bodyHash = createHash('sha256').update(raw).digest('hex');
      const canonical = `v1\n${dir}\n${req.method}\n${req.url}\n${ts}\n${nonce}\n${bodyHash}`;
      const expected = createHmac('sha256', key).update(canonical).digest('hex');
      assert.equal(sig, expected);
      seen.push({ method: req.method, url: req.url, body: raw.length ? JSON.parse(raw.toString('utf8')) : null });
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, state: 'applied' }));
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const { port } = server.address();
    const client = new ProxyHookClient(`http://127.0.0.1:${port}`, key);
    await client.setTurnBoundary({ bindingId: 'b1', runtimeId: 'r1', incarnation: 1, turnId: 't1', phase: 'start' });
    await client.queueTurnInjection({ editId: 'e1', bindingId: 'b1', turnId: 't1', content: 'RAG payload', scope: 'turn' });
    const receipt = await client.getEditReceipt({ bindingId: 'b1', turnId: 't1', editId: 'e1' });
    assert.equal(receipt.state, 'applied');
    assert.equal(seen.length, 3);
    assert.equal(seen[1].body.content, 'RAG payload');
  } finally {
    server.close();
  }
});
