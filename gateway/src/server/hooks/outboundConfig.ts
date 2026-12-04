import { isAbsolute } from "node:path";
import type { Client } from "@libsql/client";

import { canonicalExactSessionBinding } from "../read/canonical";
import type { HotCacheStore } from "../recording/hotCacheSqlite";
import type { HookVerdictStore } from "../store/repos/hookVerdicts";
import type { SessionFanoutHub } from "../stream/sessionFanout";
import {
  MAX_BLOCKING_HOOK_TIMEOUT_MS,
  OutOfProcessBlockingHookRunner,
  type BlockingHookRegistration,
  type HookSubscriptionAcl,
} from "./blockingOutboundGate";

const SAFE_ID = /^[A-Za-z0-9._:-]{1,128}$/;
const ROOT_KEYS = new Set(["hooks"]);
const HOOK_KEYS = new Set(["id", "command", "args", "cwd", "passEnv", "env", "timeoutMs", "onTimeout", "order", "acl"]);

function invalid(): never { throw new Error("outbound_hooks_configuration_invalid"); }
function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return invalid();
  return value as Record<string, unknown>;
}
function onlyKeys(value: Record<string, unknown>, keys: Set<string>): void {
  if (Object.keys(value).some(key => !keys.has(key))) invalid();
}
function strings(value: unknown, pattern?: RegExp): string[] {
  if (!Array.isArray(value) || value.some(item => typeof item !== "string" || item.includes("\0") || (pattern && !pattern.test(item)))) return invalid();
  return value as string[];
}
function allowlist(value: unknown): string[] | "*" {
  return value === "*" ? "*" : strings(value, SAFE_ID);
}

/**
 * Operator opt-in: NEXUS_OUTBOUND_HOOKS is inline JSON {"hooks":[...]}.
 * An absent variable is deliberately unconfigured. Blank/malformed/empty policy refuses startup.
 * Each hook requires id, absolute command, timeoutMs (1..30000), and explicit acl agents/eventKinds.
 * Optional args/cwd/passEnv/env configure a shell:false, stripped-env OutOfProcessBlockingHookRunner.
 * onTimeout defaults to block; only an explicit "allow" enables fail-open. No dynamic reload.
 */
export function resolveGatewayOutboundHooks(env: NodeJS.ProcessEnv = process.env): readonly BlockingHookRegistration[] | undefined {
  if (env.NEXUS_OUTBOUND_HOOKS === undefined) return undefined;
  let parsed: unknown;
  try { parsed = JSON.parse(env.NEXUS_OUTBOUND_HOOKS); } catch { return invalid(); }
  const root = object(parsed);
  onlyKeys(root, ROOT_KEYS);
  if (!Array.isArray(root.hooks) || root.hooks.length < 1 || root.hooks.length > 64) return invalid();
  const ids = new Set<string>();
  return root.hooks.map((raw): BlockingHookRegistration => {
    const hook = object(raw);
    onlyKeys(hook, HOOK_KEYS);
    if (typeof hook.id !== "string" || !SAFE_ID.test(hook.id) || ids.has(hook.id)) return invalid();
    ids.add(hook.id);
    if (typeof hook.command !== "string" || !isAbsolute(hook.command) || hook.command.includes("\0")) return invalid();
    if (!Number.isSafeInteger(hook.timeoutMs) || Number(hook.timeoutMs) < 1 || Number(hook.timeoutMs) > MAX_BLOCKING_HOOK_TIMEOUT_MS) return invalid();
    if (hook.onTimeout !== undefined && hook.onTimeout !== "block" && hook.onTimeout !== "allow") return invalid();
    if (hook.order !== undefined && !Number.isSafeInteger(hook.order)) return invalid();
    if (hook.cwd !== undefined && (typeof hook.cwd !== "string" || !isAbsolute(hook.cwd) || hook.cwd.includes("\0"))) return invalid();
    const aclValue = object(hook.acl);
    onlyKeys(aclValue, new Set(["agents", "sessions", "eventKinds"]));
    const acl: HookSubscriptionAcl = {
      agents: allowlist(aclValue.agents),
      eventKinds: allowlist(aclValue.eventKinds),
      ...(aclValue.sessions !== undefined ? { sessions: allowlist(aclValue.sessions) } : {}),
    };
    const args = hook.args === undefined ? undefined : strings(hook.args);
    const passEnv = hook.passEnv === undefined ? undefined : strings(hook.passEnv, /^[A-Za-z_][A-Za-z0-9_]*$/);
    let staticEnv: Record<string, string> | undefined;
    if (hook.env !== undefined) {
      const values = object(hook.env);
      if (Object.entries(values).some(([key, value]) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key) || typeof value !== "string" || value.includes("\0"))) return invalid();
      staticEnv = values as Record<string, string>;
    }
    return {
      id: hook.id,
      timeoutMs: Number(hook.timeoutMs),
      acl,
      ...(hook.order !== undefined ? { order: Number(hook.order) } : {}),
      ...(hook.onTimeout !== undefined ? { onTimeout: hook.onTimeout } : {}),
      handler: new OutOfProcessBlockingHookRunner({
        command: hook.command,
        ...(args ? { args } : {}),
        ...(hook.cwd ? { cwd: hook.cwd as string } : {}),
        ...(passEnv ? { passEnv } : {}),
        ...(staticEnv ? { env: staticEnv } : {}),
        sourceEnv: env,
      }),
    };
  });
}

/** Shared production activation; call before releasing pruning or accepting client traffic. */
export async function configureGatewayOutboundGate(options: {
  fanout: SessionFanoutHub;
  store: HotCacheStore;
  verdictStore: HookVerdictStore;
  db: Client;
  env?: NodeJS.ProcessEnv;
}): Promise<void> {
  const env = options.env ?? process.env;
  // Reserve the policy synchronously, including invalid configuration/startup failures.
  if (env.NEXUS_OUTBOUND_HOOKS !== undefined) options.fanout.requireOutboundGate();
  const hooks = resolveGatewayOutboundHooks(env);
  if (!hooks) return;
  await options.fanout.attachOutboundGate({
    store: options.store,
    verdictStore: options.verdictStore,
    hooks,
    resolveBinding: sessionId => canonicalExactSessionBinding(options.db, sessionId),
  });
}
