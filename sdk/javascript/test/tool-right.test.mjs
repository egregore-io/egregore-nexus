import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { ToolRight, canonicalToolRightTarget, permits, permitsToolRight } from '../dist/objects.mjs';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

function makeBinding(handler) {
  const controller = new AbortController();
  const seen = [];
  const binding = {
    nodeId: 'node-local',
    generation: 'boot-mcp',
    daemonBootId: 'boot-mcp',
    capabilities: new Set(),
    signal: controller.signal,
    current: () => !controller.signal.aborted,
    transport: {
      async write(bytes, options) {
        const call = JSON.parse(decoder.decode(bytes));
        seen.push({ call, operator: options?.operator });
        const reply = await handler(call, options);
        return encoder.encode(JSON.stringify(reply));
      },
    },
  };
  return { binding, seen };
}

function sampleEntry(overrides = {}) {
  return {
    agentId: 'a_worker',
    agentName: 'worker',
    target: 'playwright',
    effect: 'allow',
    originScope: 'local',
    updatedAt: 1_797_000_000_000,
    updatedBy: 'operator:main:lens',
    note: null,
    ...overrides,
  };
}

describe('ToolRight SDK object', () => {
  it('reads list, effective, audit, and global snapshots and extracts canonical global targets', async () => {
    const { binding, seen } = makeBinding((call) => {
      if (call.method === 'mcp_hub.list') {
        return {
          revision: 4,
          defaultPolicy: 'deny',
          migrationVersion: 1,
          enforceDenyAll: false,
          grants: [sampleEntry()],
        };
      }
      if (call.method === 'mcp_hub.effective') {
        return {
          revision: 4,
          agentId: call.params.agent,
          agentName: 'worker',
          origin: 'local',
          defaultPolicy: 'deny',
          overrides: [sampleEntry()],
          providers: [
            {
              providerId: 'playwright',
              displayName: 'Playwright',
              online: true,
              allowed: true,
              effect: 'allow',
              reason: 'explicit_allow',
              matchedTarget: 'playwright',
              isOverride: true,
              tools: [
                {
                  toolId: 'browser_click',
                  wireName: 'playwright__browser_click',
                  allowed: true,
                  effect: 'allow',
                  reason: 'explicit_allow',
                  matchedTarget: 'playwright',
                  isOverride: false,
                },
              ],
            },
          ],
        };
      }
      if (call.method === 'mcp_hub.audit') {
        return {
          revision: 4,
          entries: [
            {
              revision: 4,
              at: 1_797_000_000_000,
              actor: 'operator:main:lens',
              op: 'set_global',
              agentId: '*',
              target: 'playwright/browser_click',
              effect: 'deny',
            },
          ],
        };
      }
      if (call.method === 'mcp_hub.global') {
        return {
          revision: 4,
          defaultPolicy: 'deny',
          disabledProviders: [],
          disabledTools: ['playwright/browser_click'],
          providers: [
            {
              providerId: 'playwright',
              displayName: 'Playwright',
              online: true,
              enabled: true,
              tools: [
                { toolId: 'browser_click', wireName: 'playwright__browser_click', enabled: false },
              ],
            },
          ],
        };
      }
      throw new Error(`unexpected ${call.method}`);
    });

    const list = await ToolRight.list(binding, { agent: 'a_worker', provider: 'playwright' });
    assert.equal(list.state, 'done');
    assert.equal(list.value.grants[0].agentId, 'a_worker');

    const effective = await ToolRight.effective(binding, 'a_worker');
    assert.equal(effective.state, 'done');
    assert.equal(effective.value.providers[0].globalEnabled, true);
    assert.equal(effective.value.providers[0].tools[0].canGrantForAgent, true);

    const audit = await ToolRight.audit(binding, { limit: 25 });
    assert.equal(audit.state, 'done');
    assert.equal(audit.value.entries[0].agentId, '*');

    const globalSnap = await ToolRight.global(binding);
    assert.equal(globalSnap.state, 'done');
    assert.deepEqual(ToolRight.globalTargets(globalSnap.value), [
      'playwright',
      'playwright/browser_click',
    ]);

    assert.ok(seen.every(entry => entry.operator === true));
  });

  it('sends durable mode=command mutations supported by 0.3.9 and validates canonical target, agent, effect, and enabled state', async () => {
    const { binding, seen } = makeBinding((call) => {
      assert.equal(call.mode, 'command');
      assert.equal(call.idempotencyKey, call.commandId);
      const kind = call.kind;
      const p = call.params;
      if (kind === 'mcp_hub.grant') {
        return {
          revision: 5,
          changed: true,
          entry: sampleEntry({
            agentId: p.agent,
            target: canonicalToolRightTarget(p.target),
            effect: 'allow',
          }),
        };
      }
      if (kind === 'mcp_hub.revoke') {
        return {
          revision: 6,
          changed: true,
          entry: sampleEntry({
            agentId: p.agent,
            target: canonicalToolRightTarget(p.target),
            effect: 'deny',
          }),
        };
      }
      if (kind === 'mcp_hub.reset') {
        return { revision: 7, agentId: p.agent, removedCount: 2 };
      }
      if (kind === 'mcp_hub.set_global') {
        return {
          revision: 8,
          target: canonicalToolRightTarget(p.target),
          enabled: p.enabled,
          changed: true,
          notifiedSessions: 1,
        };
      }
      throw new Error(`unexpected ${kind}`);
    });

    const tr = new ToolRight(binding, { agentId: 'a_worker' });
    const granted = await tr.grant('playwright', { expectedRevision: 4, note: 'allow browser', callId: 'c-grant' });
    assert.equal(granted.state, 'done');
    assert.equal(granted.value.entry.effect, 'allow');
    assert.equal(granted.value.entry.target, 'playwright');

    // Accepts provider__tool alias when daemon returns canonical provider/tool.
    const revoked = await tr.revoke('playwright__browser_click', { callId: 'c-revoke' });
    assert.equal(revoked.state, 'done');
    assert.equal(revoked.value.entry.effect, 'deny');
    assert.equal(revoked.value.entry.target, 'playwright/browser_click');

    const reset = await tr.reset({ target: 'playwright', callId: 'c-reset' });
    assert.equal(reset.state, 'done');
    assert.equal(reset.value.removedCount, 2);

    const toggled = await ToolRight.setGlobal(binding, 'playwright__browser_click', false, {
      expectedRevision: 7,
      callId: 'c-global',
    });
    assert.equal(toggled.state, 'done');
    assert.equal(toggled.value.target, 'playwright/browser_click');
    assert.equal(toggled.value.enabled, false);
    assert.ok(seen.every(entry => entry.operator === true && entry.call.mode === 'command'));

    // Wildcard '*' and malformed targets are rejected locally before transport.
    assert.throws(() => ToolRight.setGlobal(binding, '*', false), /provider/);
    assert.throws(() => tr.grant('a/b/c'), /Invalid tool right target/);
    assert.throws(() => ToolRight.list(binding, { provider: 'playwright/click' }), /provider/);
    assert.throws(() => ToolRight.audit(binding, { limit: 201 }), /limit/);

    // Mismatched target, effect, agent, or enabled state must return unknown.
    const bad = makeBinding((call) => {
      if (call.method === 'mcp_hub.effective') {
        return { revision: 1, agentId: 'a_other', origin: 'local', defaultPolicy: 'deny', overrides: [], providers: [] };
      }
      if (call.mode === 'command' && call.kind === 'mcp_hub.grant') {
        return { revision: 2, changed: true, entry: sampleEntry({ target: 'other', effect: 'allow' }) };
      }
      if (call.mode === 'command' && call.kind === 'mcp_hub.revoke') {
        return { revision: 2, changed: true, entry: sampleEntry({ target: 'playwright', effect: 'allow' }) };
      }
      if (call.mode === 'command' && call.kind === 'mcp_hub.set_global') {
        return { revision: 2, target: 'other', enabled: call.params.enabled, changed: true, notifiedSessions: 0 };
      }
      return {};
    });
    const badTr = new ToolRight(bad.binding, { agentId: 'a_worker' });
    assert.equal((await badTr.effective()).state, 'unknown');
    assert.equal((await badTr.grant('playwright', { callId: 'c-bad-target' })).state, 'unknown');
    assert.equal((await badTr.revoke('playwright', { callId: 'c-bad-effect' })).state, 'unknown');
    assert.equal((await ToolRight.setGlobal(bad.binding, 'first', false, { callId: 'c-bad-global' })).state, 'unknown');
  });

  it('requires bound Agent and ToolRightGlobal rows in scope for durable command permitsToolRight mutations', () => {
    const emptyScope = { capabilities: [], lookup: () => undefined };
    const boundScope = {
      capabilities: [],
      lookup(kind, id) {
        if (kind === 'Agent' && id === 'a_worker') return { agentId: 'a_worker' };
        if (kind === 'ToolRightGlobal' && id === 'playwright/browser_click') {
          return { target: 'playwright/browser_click' };
        }
        return undefined;
      },
    };

    assert.equal(permits({ mode: 'query', method: 'mcp_hub.list', params: { provider: 'playwright' } }, emptyScope), true);
    assert.equal(permitsToolRight({ mode: 'query', method: 'mcp_hub.list', params: { provider: 'a/b' } }, emptyScope), false);
    assert.equal(permitsToolRight({ mode: 'query', method: 'mcp_hub.audit', params: { limit: 0 } }, emptyScope), false);
    assert.equal(permits({ mode: 'query', method: 'mcp_hub.global', params: {} }, emptyScope), true);

    // live.command for mcp_hub.* is refused (unsupported by 0.3.9 live_command.rs).
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c0', method: 'mcp_hub.grant', params: { agent: 'a_worker', target: 'playwright' } },
    }, boundScope), false);

    // Unbound durable mutations are strictly refused.
    assert.equal(permits({
      mode: 'command',
      kind: 'mcp_hub.grant',
      commandId: 'c1',
      idempotencyKey: 'c1',
      params: { agent: 'a_worker', target: 'playwright' },
    }, emptyScope), false);
    assert.equal(permits({
      mode: 'command',
      kind: 'mcp_hub.set_global',
      commandId: 'c2',
      idempotencyKey: 'c2',
      params: { target: 'playwright/browser_click', enabled: false },
    }, emptyScope), false);

    // Bound durable mutations pass for verified Agent / canonical ToolRightGlobal targets and refuse wildcard '*'.
    assert.equal(permits({
      mode: 'command',
      kind: 'mcp_hub.grant',
      commandId: 'c1',
      idempotencyKey: 'c1',
      params: { agent: 'a_worker', target: 'playwright' },
    }, boundScope), true);
    assert.equal(permits({
      mode: 'command',
      kind: 'mcp_hub.reset',
      commandId: 'c3',
      idempotencyKey: 'c3',
      params: { agent: 'a_worker' },
    }, boundScope), true);
    assert.equal(permits({
      mode: 'command',
      kind: 'mcp_hub.set_global',
      commandId: 'c4',
      idempotencyKey: 'c4',
      params: { target: 'playwright__browser_click', enabled: false },
    }, boundScope), true);
    assert.equal(permitsToolRight({
      mode: 'command',
      kind: 'mcp_hub.set_global',
      commandId: 'c5',
      idempotencyKey: 'c5',
      params: { target: '*', enabled: false },
    }, boundScope), false);
  });
});
