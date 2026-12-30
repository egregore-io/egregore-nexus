import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { ToolRight, permits, permitsToolRight } from '../dist/objects.mjs';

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

  it('sends signed live.command mutations and rejects wrong agent, wrong effect, or wrong enabled state', async () => {
    const { binding, seen } = makeBinding((call) => {
      assert.equal(call.method, 'live.command');
      const inner = call.params.method;
      const p = call.params.params;
      if (inner === 'mcp_hub.grant') {
        return {
          ok: true,
          status: 'done',
          callId: call.params.callId,
          result: { revision: 5, changed: true, entry: sampleEntry({ agentId: p.agent, target: p.target, effect: 'allow' }) },
        };
      }
      if (inner === 'mcp_hub.revoke') {
        return {
          ok: true,
          status: 'done',
          callId: call.params.callId,
          result: { revision: 6, changed: true, entry: sampleEntry({ agentId: p.agent, target: p.target, effect: 'deny' }) },
        };
      }
      if (inner === 'mcp_hub.reset') {
        return {
          ok: true,
          status: 'done',
          callId: call.params.callId,
          result: { revision: 7, agentId: p.agent, removedCount: 2 },
        };
      }
      if (inner === 'mcp_hub.set_global') {
        return {
          ok: true,
          status: 'done',
          callId: call.params.callId,
          result: { revision: 8, target: p.target, enabled: p.enabled, changed: true, notifiedSessions: 1 },
        };
      }
      throw new Error(`unexpected ${inner}`);
    });

    const tr = new ToolRight(binding, { agentId: 'a_worker' });
    const granted = await tr.grant('playwright', { expectedRevision: 4, note: 'allow browser', callId: 'c-grant' });
    assert.equal(granted.state, 'done');
    assert.equal(granted.value.entry.effect, 'allow');

    const revoked = await tr.revoke('playwright/browser_click', { callId: 'c-revoke' });
    assert.equal(revoked.state, 'done');
    assert.equal(revoked.value.entry.effect, 'deny');

    const reset = await tr.reset({ target: 'playwright', callId: 'c-reset' });
    assert.equal(reset.state, 'done');
    assert.equal(reset.value.removedCount, 2);

    const toggled = await ToolRight.setGlobal(binding, 'playwright', false, { expectedRevision: 7, callId: 'c-global' });
    assert.equal(toggled.state, 'done');
    assert.equal(toggled.value.enabled, false);
    assert.ok(seen.every(entry => entry.operator === false));

    // Wildcard '*' is rejected locally before transport for setGlobal.
    assert.throws(() => ToolRight.setGlobal(binding, '*', false), /provider/);
    assert.throws(() => ToolRight.list(binding, { provider: 'playwright/click' }), /provider/);
    assert.throws(() => ToolRight.audit(binding, { limit: 201 }), /limit/);

    // Mismatched replies return unknown.
    const bad = makeBinding((call) => {
      if (call.method === 'mcp_hub.effective') {
        return { revision: 1, agentId: 'a_other', origin: 'local', defaultPolicy: 'deny', overrides: [], providers: [] };
      }
      if (call.method === 'live.command' && call.params.method === 'mcp_hub.grant') {
        return { ok: true, status: 'done', callId: call.params.callId, result: { revision: 2, changed: true, entry: sampleEntry({ effect: 'deny' }) } };
      }
      if (call.method === 'live.command' && call.params.method === 'mcp_hub.set_global') {
        return { ok: true, status: 'done', callId: call.params.callId, result: { revision: 2, target: 'playwright', enabled: true, changed: true, notifiedSessions: 0 } };
      }
      return {};
    });
    const badTr = new ToolRight(bad.binding, { agentId: 'a_worker' });
    assert.equal((await badTr.effective()).state, 'unknown');
    assert.equal((await badTr.grant('playwright', { callId: 'c-bad-effect' })).state, 'unknown');
    assert.equal((await ToolRight.setGlobal(bad.binding, 'playwright', false, { callId: 'c-bad-enabled' })).state, 'unknown');
  });

  it('requires bound Agent and ToolRightGlobal rows in scope for permitsToolRight mutations', () => {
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

    // Unbound mutations are strictly refused.
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c1', method: 'mcp_hub.grant', params: { agent: 'a_worker', target: 'playwright' } },
    }, emptyScope), false);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c2', method: 'mcp_hub.set_global', params: { target: 'playwright/browser_click', enabled: false } },
    }, emptyScope), false);

    // Bound mutations pass for verified Agent / ToolRightGlobal targets and refuse wildcard '*'.
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c1', method: 'mcp_hub.grant', params: { agent: 'a_worker', target: 'playwright' } },
    }, boundScope), true);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c3', method: 'mcp_hub.reset', params: { agent: 'a_worker' } },
    }, boundScope), true);
    assert.equal(permits({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c4', method: 'mcp_hub.set_global', params: { target: 'playwright/browser_click', enabled: false } },
    }, boundScope), true);
    assert.equal(permitsToolRight({
      mode: 'query',
      method: 'live.command',
      params: { callId: 'c5', method: 'mcp_hub.set_global', params: { target: '*', enabled: false } },
    }, boundScope), false);
  });
});
