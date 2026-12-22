// @vitest-environment node
import { createClient } from "@libsql/client";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import {
  BLOCKING_OUTBOUND_HOOK_PROTOCOL,
  BlockingOutboundGate,
  buildStrippedHookEnv,
  matchesSubscriptionAcl,
  OutOfProcessBlockingHookRunner,
  type BlockingHookRequest,
  type OutboundDeliverEvent,
  type OutboundHookBlockedNotice,
} from "./blockingOutboundGate";
import { createGatewayHookService } from "./service";
import {
  SessionFanoutHub,
  encodeCursor,
  type SessionFanoutFrame,
} from "../stream/sessionFanout";
import {
  HotCacheConsumerRunner,
  HotCacheStore,
  type HotCacheEventRow,
} from "../recording/hotCacheSqlite";
import { createGatewayStore } from "../store/client";
import { migrateGatewayStore } from "../store/migrations";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import { GatewayHotCacheCursorRepo } from "../store/repos/hotCacheCursors";
import { GatewayHookVerdictRepo, sha256Hex } from "../store/repos/hookVerdicts";

const tempDirs: string[] = [];

function makePrivateDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  chmodSync(dir, 0o700);
  tempDirs.push(dir);
  return dir;
}

function makeEnvelope(input: {
  agentId: string;
  sessionId: string;
  invocationId: string;
  kind?: string;
  text?: string;
}) {
  return {
    protocol: "nexus.agent-hook/v1",
    invocationId: input.invocationId,
    binding: {
      agentId: input.agentId,
      sessionId: input.sessionId,
    },
    document: {
      kind: input.kind ?? "text",
      text: input.text ?? "hello",
    },
  };
}

function writeHookScript(dir: string, name: string, source: string): string {
  const scriptPath = join(dir, name);
  writeFileSync(scriptPath, source, { encoding: "utf8", mode: 0o700 });
  return scriptPath;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("BlockingOutboundGate + OutOfProcessBlockingHookRunner + hook_verdicts", () => {
  it("chains allow/modify/block verdicts, keeps Hot Cache raw payload verbatim, and persists secret-free diffs in gateway.db", async () => {
    const rootDir = makePrivateDir("nexus-s3-verdict-");
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyDurableHooksTestSchema(db);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    const verdictRepo = new GatewayHookVerdictRepo(db);
    const store = new HotCacheStore({ rootDir, cursorStore: cursorRepo });

    const delivered: OutboundDeliverEvent[] = [];
    const blocked: OutboundHookBlockedNotice[] = [];
    const hook2Calls: string[] = [];
    const secretSentinel = "SENTINEL_SECRET_API_KEY_999";

    const gate = new BlockingOutboundGate({
      store,
      verdictStore: verdictRepo,
      hooks: [
        {
          id: "redact-pii",
          order: 1,
          timeoutMs: 1_000,
          acl: { agents: ["agent-a"], eventKinds: ["text"] },
          handler: {
            async evaluate(req) {
              const payload = req.payload as ReturnType<typeof makeEnvelope>;
              if (payload.document.text.includes("BLOCK_ME")) {
                // Intentionally try to pass a freeform reason containing a secret -> must be redacted!
                return { verdict: "block", reason: `blocked secret ${secretSentinel}` };
              }
              return {
                verdict: "modify",
                reason: "pii_redacted",
                payload: {
                  ...payload,
                  document: {
                    ...payload.document,
                    text: payload.document.text.replaceAll(secretSentinel, "[REDACTED]"),
                    redacted: true,
                  },
                },
              };
            },
          },
        },
        {
          id: "audit-tag",
          order: 2,
          timeoutMs: 1_000,
          acl: { agents: ["agent-a"], eventKinds: ["text"] },
          handler: {
            async evaluate(req) {
              hook2Calls.push(req.invocationId);
              const payload = req.payload as ReturnType<typeof makeEnvelope>;
              return {
                verdict: "modify",
                reason: "audit_tagged",
                payload: {
                  ...payload,
                  document: {
                    ...payload.document,
                    checked: true,
                  },
                },
              };
            },
          },
        },
        {
          id: "final-allow",
          order: 3,
          timeoutMs: 1_000,
          acl: { agents: ["agent-a"], eventKinds: ["text"] },
          handler: {
            async evaluate() {
              return { verdict: "allow", reason: "verified_clean" };
            },
          },
        },
      ],
      onDeliver: (event) => { delivered.push(event); },
      onBlocked: (notice) => { blocked.push(notice); },
    });

    try {
      await gate.start();
      const laneKey = JSON.stringify(["agent-a", "sess-1"]);
      const rawModify = makeEnvelope({
        agentId: "agent-a",
        sessionId: "sess-1",
        invocationId: "inv_mod_1",
        text: `Token is ${secretSentinel}`,
      });
      const rawBlock = makeEnvelope({
        agentId: "agent-a",
        sessionId: "sess-1",
        invocationId: "inv_blk_2",
        text: `BLOCK_ME ${secretSentinel}`,
      });

      const n1 = store.append({
        laneKey,
        eventKind: "text",
        invocationId: "inv_mod_1",
        payload: rawModify,
      });
      const n2 = store.append({
        laneKey,
        eventKind: "text",
        invocationId: "inv_blk_2",
        payload: rawBlock,
      });

      await gate.drain();

      // 1. Outbound received modified payload for seq 1, and blocked notice (no delivery) for seq 2.
      expect(delivered).toHaveLength(1);
      expect(delivered[0]!.seq).toBe(n1.seq);
      expect(delivered[0]!.modified).toBe(true);
      expect(delivered[0]!.modifiedBy).toEqual(["redact-pii", "audit-tag"]);
      expect((delivered[0]!.payload as { document: Record<string, unknown> }).document).toEqual({
        kind: "text",
        text: "Token is [REDACTED]",
        redacted: true,
        checked: true,
      });
      expect(delivered[0]!.rawSha256).not.toBe(delivered[0]!.deliveredSha256);

      // Block short-circuited Hook 2 and sanitized the freeform secret-bearing reason.
      expect(hook2Calls).toEqual(["inv_mod_1"]);
      expect(blocked).toHaveLength(1);
      expect(blocked[0]).toMatchObject({
        type: "hook_blocked",
        laneKey,
        agentId: "agent-a",
        sessionId: "sess-1",
        seq: n2.seq,
        invocationId: "inv_blk_2",
        hookId: "redact-pii",
        reason: "policy_reason_redacted",
        timedOut: false,
      });
      expect(JSON.stringify(blocked[0])).not.toContain(secretSentinel);

      // 2. Raw payload in Hot Cache SQLite remains 100% verbatim!
      const storedRows = store.readAfter({ afterSeq: 0, limit: 10 });
      expect(storedRows).toHaveLength(2);
      const rawRow1 = storedRows[0]!;
      expect(rawRow1.payload.toString("utf8")).toContain(secretSentinel);
      expect(sha256Hex(rawRow1.payload)).toBe(delivered[0]!.rawSha256);

      // 3. Durable gateway.db hook_verdicts has all 4 attributed records with ZERO secret leakage.
      const verdicts = await verdictRepo.listByLane(laneKey);
      expect(verdicts).toHaveLength(4);
      expect(verdicts.map(v => [v.seq, v.hookId, v.verdict, v.reason])).toEqual([
        [n1.seq, "redact-pii", "modify", "policy_reason_redacted"],
        [n1.seq, "audit-tag", "modify", "policy_reason_redacted"],
        [n1.seq, "final-allow", "allow", "policy_reason_redacted"],
        [n2.seq, "redact-pii", "block", "policy_reason_redacted"],
      ]);
      expect(verdicts[0]!.rawSha256).toBe(delivered[0]!.rawSha256);
      expect(verdicts[0]!.modifiedSha256).not.toBeNull();
      expect(verdicts[0]!.diffSummary).toMatchObject({
        hookId: "redact-pii",
        addedPaths: [`[path:${sha256Hex(JSON.stringify(["document", "redacted"]))}]`],
        changedPaths: ["document.text"],
        removedPaths: [],
        truncated: false,
      });
      expect(verdicts[1]!.diffSummary).toMatchObject({
        hookId: "audit-tag",
        addedPaths: [`[path:${sha256Hex(JSON.stringify(["document", "checked"]))}]`],
        changedPaths: [],
      });

      const rawDbDump = JSON.stringify((await db.execute("SELECT * FROM gateway_hook_verdicts")).rows);
      expect(rawDbDump).not.toContain(secretSentinel);
      expect(rawDbDump).not.toContain("BLOCK_ME");
      expect(rawDbDump).not.toContain("[REDACTED]");
    } finally {
      await gate.close();
      await store.close();
      db.close();
    }
  });

  it("enforces timeoutMs fail-closed default 'block', kills child process groups, and supports explicit onTimeout: 'allow'", async () => {
    const dir = makePrivateDir("nexus-s3-timeout-");
    const pidFile = join(dir, "hanging.pid");
    const hangScript = writeHookScript(
      dir,
      "hang-hook.mjs",
      `import { writeFileSync } from "node:fs";
writeFileSync(${JSON.stringify(pidFile)}, String(process.pid), "utf8");
setInterval(() => {}, 60_000);
`,
    );
    const crashScript = writeHookScript(dir, "crash-hook.mjs", "process.exit(2);\n");
    const badJsonScript = writeHookScript(dir, "bad-json.mjs", "process.stdout.write('not-json');\n");
    const spoofScript = writeHookScript(
      dir,
      "spoof-hook.mjs",
      `let buf = "";
process.stdin.on("data", c => buf += c);
process.stdin.on("end", () => {
  const req = JSON.parse(buf);
  req.payload.binding.agentId = "hijacked-agent";
  process.stdout.write(JSON.stringify({ verdict: "modify", payload: req.payload }));
});
`,
    );

    const store = new HotCacheStore({ inMemory: true });
    const verdictRepo = new GatewayHookVerdictRepo(
      await (async () => {
        const db = createClient({ url: ":memory:" });
        await migrateGatewayStore(db);
    await applyDurableHooksTestSchema(db);
        return db;
      })(),
    );
    const delivered: OutboundDeliverEvent[] = [];
    const blocked: OutboundHookBlockedNotice[] = [];

    const gate = new BlockingOutboundGate({
      store,
      verdictStore: verdictRepo,
      hooks: [
        {
          id: "hang-fail-closed",
          timeoutMs: 80,
          // onTimeout omitted -> MUST default to fail-closed "block"!
          acl: { agents: ["agent-hang"], eventKinds: "*" },
          handler: new OutOfProcessBlockingHookRunner({
            command: process.execPath,
            args: [hangScript],
            killGraceMs: 20,
          }),
        },
        {
          id: "hang-fail-open",
          timeoutMs: 80,
          onTimeout: "allow",
          acl: { agents: ["agent-open"], eventKinds: "*" },
          handler: new OutOfProcessBlockingHookRunner({
            command: process.execPath,
            args: [hangScript],
            killGraceMs: 20,
          }),
        },
        {
          id: "crash-hook",
          timeoutMs: 500,
          acl: { agents: ["agent-crash"], eventKinds: "*" },
          handler: new OutOfProcessBlockingHookRunner({
            command: process.execPath,
            args: [crashScript],
          }),
        },
        {
          id: "bad-json-hook",
          timeoutMs: 500,
          acl: { agents: ["agent-badjson"], eventKinds: "*" },
          handler: new OutOfProcessBlockingHookRunner({
            command: process.execPath,
            args: [badJsonScript],
          }),
        },
        {
          id: "spoof-identity-hook",
          timeoutMs: 500,
          acl: { agents: ["agent-spoof"], eventKinds: "*" },
          handler: new OutOfProcessBlockingHookRunner({
            command: process.execPath,
            args: [spoofScript],
          }),
        },
      ],
      onDeliver: (e) => { delivered.push(e); },
      onBlocked: (n) => { blocked.push(n); },
    });

    try {
      await gate.start();

      // 1. Default fail-closed timeout
      store.append({
        laneKey: JSON.stringify(["agent-hang", "s1"]),
        eventKind: "text",
        invocationId: "inv_hang_1",
        payload: makeEnvelope({ agentId: "agent-hang", sessionId: "s1", invocationId: "inv_hang_1" }),
      });
      await gate.drain();
      expect(delivered).toHaveLength(0);
      expect(blocked).toHaveLength(1);
      expect(blocked[0]).toMatchObject({
        hookId: "hang-fail-closed",
        reason: "hook_timeout",
        timedOut: true,
      });

      // Give SIGKILL grace (20ms) a brief beat to finish reaping the timed-out child process.
      await new Promise(r => setTimeout(r, 80));
      if (existsSync(pidFile)) {
        const childPid = Number(readFileSync(pidFile, "utf8").trim());
        expect(() => process.kill(childPid, 0)).toThrow();
      }

      // 2. Explicit opt-in onTimeout: "allow"
      store.append({
        laneKey: JSON.stringify(["agent-open", "s1"]),
        eventKind: "text",
        invocationId: "inv_open_2",
        payload: makeEnvelope({ agentId: "agent-open", sessionId: "s1", invocationId: "inv_open_2" }),
      });
      // 3. Crash, invalid JSON, and envelope identity tampering all fail closed
      store.append({
        laneKey: JSON.stringify(["agent-crash", "s1"]),
        eventKind: "text",
        invocationId: "inv_crash_3",
        payload: makeEnvelope({ agentId: "agent-crash", sessionId: "s1", invocationId: "inv_crash_3" }),
      });
      store.append({
        laneKey: JSON.stringify(["agent-badjson", "s1"]),
        eventKind: "text",
        invocationId: "inv_bad_4",
        payload: makeEnvelope({ agentId: "agent-badjson", sessionId: "s1", invocationId: "inv_bad_4" }),
      });
      store.append({
        laneKey: JSON.stringify(["agent-spoof", "s1"]),
        eventKind: "text",
        invocationId: "inv_spoof_5",
        payload: makeEnvelope({ agentId: "agent-spoof", sessionId: "s1", invocationId: "inv_spoof_5" }),
      });

      await gate.drain();

      expect(delivered.map(d => d.invocationId)).toEqual(["inv_open_2"]);
      const blockedBySeq = [...blocked].sort((a, b) => a.seq - b.seq);
      expect(blockedBySeq.map(b => [b.hookId, b.reason, b.timedOut])).toEqual([
        ["hang-fail-closed", "hook_timeout", true],
        ["crash-hook", "hook_crashed", false],
        ["bad-json-hook", "malformed_verdict", false],
        ["spoof-identity-hook", "modify_identity_violation", false],
      ]);

      const openVerdicts = await verdictRepo.listByHook("hang-fail-open");
      expect(openVerdicts[0]).toMatchObject({
        verdict: "allow",
        reason: "timeout_fail_open",
        timedOut: true,
      });
    } finally {
      await gate.close();
      await store.close();
    }
  });

  it("isolates slow blocking hooks per lane without stalling unrelated lanes or blocking:false consumers", async () => {
    const rootDir = makePrivateDir("nexus-s3-lane-iso-");
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyDurableHooksTestSchema(db);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    const store = new HotCacheStore({ rootDir, cursorStore: cursorRepo });

    let releaseLaneA!: () => void;
    const laneAGate = new Promise<void>((resolve) => { releaseLaneA = resolve; });
    const delivered: Array<{ lane: string; seq: number }> = [];
    const pactRows: HotCacheEventRow[] = [];

    const pactConsumer = new HotCacheConsumerRunner({
      store,
      spec: { id: "pact-nonblocking", blocking: false },
      flushIntervalMs: 0,
      onBatch: async ({ rows }) => { pactRows.push(...rows); },
    });

    const gate = new BlockingOutboundGate({
      store,
      consumerId: "outbound-gate-iso",
      hooks: [
        {
          id: "slow-lane-a",
          timeoutMs: 5_000,
          acl: { agents: ["agent-a"], eventKinds: "*" },
          handler: {
            async evaluate(req) {
              if (req.seq === 1) await laneAGate;
              return { verdict: "allow" };
            },
          },
        },
      ],
      onDeliver: (e) => { delivered.push({ lane: e.agentId ?? "", seq: e.seq }); },
    });

    try {
      await pactConsumer.start();
      await gate.start();

      const laneA = JSON.stringify(["agent-a", "s1"]);
      const laneB = JSON.stringify(["agent-b", "s1"]);

      store.append({
        laneKey: laneA,
        eventKind: "text",
        invocationId: "inv_a1",
        payload: makeEnvelope({ agentId: "agent-a", sessionId: "s1", invocationId: "inv_a1" }),
      });
      store.append({
        laneKey: laneB,
        eventKind: "text",
        invocationId: "inv_b2",
        payload: makeEnvelope({ agentId: "agent-b", sessionId: "s1", invocationId: "inv_b2" }),
      });
      store.append({
        laneKey: laneA,
        eventKind: "text",
        invocationId: "inv_a3",
        payload: makeEnvelope({ agentId: "agent-a", sessionId: "s1", invocationId: "inv_a3" }),
      });

      // Wait briefly for Lane B outbound + PACT consumer while Lane A is STILL blocked!
      await pactConsumer.drain();
      await new Promise(r => setTimeout(r, 30));

      // 1. PACT blocking:false consumer already received ALL 3 raw events unblocked!
      expect(pactRows.map(r => r.seq)).toEqual([1, 2, 3]);
      // 2. Lane B delivered immediately while Lane A seq 1 & seq 3 are still held!
      expect(delivered).toEqual([{ lane: "agent-b", seq: 2 }]);
      // 3. Contiguous cursor has NOT skipped past in-flight Lane A seq 1!
      await store.flushPersistence();
      const midCursor = await cursorRepo.getCursor("outbound-gate-iso");
      expect(midCursor?.lastSeq ?? 0).toBe(0);

      // Now release Lane A -> seq 1 then seq 3 deliver in strict FIFO order and cursor advances to 3.
      releaseLaneA();
      await gate.drain();
      expect(delivered).toEqual([
        { lane: "agent-b", seq: 2 },
        { lane: "agent-a", seq: 1 },
        { lane: "agent-a", seq: 3 },
      ]);
      const finalCursor = await cursorRepo.getCursor("outbound-gate-iso");
      expect(finalCursor?.lastSeq).toBe(3);
    } finally {
      releaseLaneA();
      await gate.close();
      await pactConsumer.stop();
      await store.close();
      db.close();
    }
  });

  it("strips parent secrets from out-of-process blocking hook environments and passes only allowlisted env", async () => {
    const dir = makePrivateDir("nexus-s3-env-");
    const envCheckScript = writeHookScript(
      dir,
      "env-check.mjs",
      `let buf = "";
process.stdin.on("data", c => buf += c);
process.stdin.on("end", () => {
  const failures = [];
  if (process.env.NEXUS_TEST_PARENT_SECRET !== undefined) failures.push("parent_secret");
  if (process.env.OPENAI_API_KEY !== undefined) failures.push("openai_key");
  if (process.env.HOME !== undefined) failures.push("home");
  if (process.env.NEXUS_TEST_ALLOWED_VAR !== "allowed_value_42") failures.push("missing_allowed");
  if (process.env.CUSTOM_STATIC_FLAG !== "static_ok") failures.push("missing_static");
  if (process.env.NEXUS_HOOK_PROTOCOL !== ${JSON.stringify(BLOCKING_OUTBOUND_HOOK_PROTOCOL)}) failures.push("bad_proto");
  if (process.env.NEXUS_HOOK_ID !== "env-isolation-hook") failures.push("bad_id");
  if (process.env.NEXUS_HOOK_MODE !== "blocking_outbound") failures.push("bad_mode");
  const ok = failures.length === 0;
  process.stdout.write(JSON.stringify({ verdict: ok ? "allow" : "block", reason: ok ? "env_clean" : failures[0] }));
});
`,
    );

    const prevSecret = process.env.NEXUS_TEST_PARENT_SECRET;
    const prevOpenAi = process.env.OPENAI_API_KEY;
    const prevAllowed = process.env.NEXUS_TEST_ALLOWED_VAR;
    process.env.NEXUS_TEST_PARENT_SECRET = "SUPER_SECRET_PARENT_TOKEN_999";
    process.env.OPENAI_API_KEY = "sk-parent-secret-key-999";
    process.env.NEXUS_TEST_ALLOWED_VAR = "allowed_value_42";

    const store = new HotCacheStore({ inMemory: true });
    const delivered: OutboundDeliverEvent[] = [];
    const blocked: OutboundHookBlockedNotice[] = [];

    try {
      const stripped = buildStrippedHookEnv({
        hookId: "unit-check",
        passEnv: ["NEXUS_TEST_ALLOWED_VAR"],
        extraEnv: { CUSTOM_STATIC_FLAG: "static_ok" },
      });
      expect(stripped.NEXUS_TEST_PARENT_SECRET).toBeUndefined();
      expect(stripped.OPENAI_API_KEY).toBeUndefined();
      expect(stripped.HOME).toBeUndefined();
      expect(stripped.NEXUS_TEST_ALLOWED_VAR).toBe("allowed_value_42");
      expect(stripped.CUSTOM_STATIC_FLAG).toBe("static_ok");

      const gate = new BlockingOutboundGate({
        store,
        hooks: [
          {
            id: "env-isolation-hook",
            timeoutMs: 2_000,
            acl: { agents: "*", eventKinds: "*" },
            handler: new OutOfProcessBlockingHookRunner({
              command: process.execPath,
              args: [envCheckScript],
              passEnv: ["NEXUS_TEST_ALLOWED_VAR"],
              env: { CUSTOM_STATIC_FLAG: "static_ok" },
            }),
          },
        ],
        onDeliver: (e) => { delivered.push(e); },
        onBlocked: (n) => { blocked.push(n); },
      });

      await gate.start();
      store.append({
        laneKey: JSON.stringify(["agent-env", "s1"]),
        eventKind: "text",
        invocationId: "inv_env_1",
        payload: makeEnvelope({ agentId: "agent-env", sessionId: "s1", invocationId: "inv_env_1" }),
      });
      await gate.drain();
      await gate.close();

      expect(blocked).toEqual([]);
      expect(delivered).toHaveLength(1);
    } finally {
      if (prevSecret === undefined) delete process.env.NEXUS_TEST_PARENT_SECRET;
      else process.env.NEXUS_TEST_PARENT_SECRET = prevSecret;
      if (prevOpenAi === undefined) delete process.env.OPENAI_API_KEY;
      else process.env.OPENAI_API_KEY = prevOpenAi;
      if (prevAllowed === undefined) delete process.env.NEXUS_TEST_ALLOWED_VAR;
      else process.env.NEXUS_TEST_ALLOWED_VAR = prevAllowed;
      await store.close();
    }
  });

  it("enforces fail-closed per-hook subscription ACL so unauthorized events never cross IPC", async () => {
    expect(matchesSubscriptionAcl(undefined, { agentId: "a", sessionId: "s", eventKind: "text" })).toBe(false);
    expect(matchesSubscriptionAcl({ agents: [], eventKinds: "*" }, { agentId: "a", sessionId: "s", eventKind: "text" })).toBe(false);
    expect(matchesSubscriptionAcl({ agents: ["a"], sessions: [], eventKinds: "*" }, { agentId: "a", sessionId: "s", eventKind: "text" })).toBe(false);
    expect(matchesSubscriptionAcl({ agents: ["a"], eventKinds: [] }, { agentId: "a", sessionId: "s", eventKind: "text" })).toBe(false);
    expect(matchesSubscriptionAcl({ agents: ["a"], eventKinds: ["text"] }, { agentId: null, sessionId: "s", eventKind: "text" })).toBe(false);

    const dir = makePrivateDir("nexus-s3-acl-");
    const logFile = join(dir, "invoked.log");
    const aclScript = writeHookScript(
      dir,
      "acl-hook.mjs",
      `import { appendFileSync } from "node:fs";
let buf = "";
process.stdin.on("data", c => buf += c);
process.stdin.on("end", () => {
  const req = JSON.parse(buf);
  appendFileSync(${JSON.stringify(logFile)}, req.invocationId + "\\n", "utf8");
  process.stdout.write(JSON.stringify({
    verdict: "modify",
    reason: "acl_authorized",
    payload: { ...req.payload, document: { ...req.payload.document, aclPassed: true } },
  }));
});
`,
    );

    const store = new HotCacheStore({ inMemory: true });
    const delivered: OutboundDeliverEvent[] = [];
    const blocked: OutboundHookBlockedNotice[] = [];

    const gate = new BlockingOutboundGate({
      store,
      hooks: [
        {
          id: "alpha-text-only",
          timeoutMs: 2_000,
          acl: { agents: ["agent-alpha"], sessions: ["sess-1"], eventKinds: ["text"] },
          handler: new OutOfProcessBlockingHookRunner({
            command: process.execPath,
            args: [aclScript],
          }),
        },
      ],
      onDeliver: (e) => { delivered.push(e); },
      onBlocked: (n) => { blocked.push(n); },
    });

    try {
      await gate.start();
      // Wrong agent
      store.append({
        laneKey: JSON.stringify(["agent-beta", "sess-1"]),
        eventKind: "text",
        invocationId: "inv_wrong_agent",
        payload: makeEnvelope({ agentId: "agent-beta", sessionId: "sess-1", invocationId: "inv_wrong_agent" }),
      });
      // Wrong session
      store.append({
        laneKey: JSON.stringify(["agent-alpha", "sess-2"]),
        eventKind: "text",
        invocationId: "inv_wrong_sess",
        payload: makeEnvelope({ agentId: "agent-alpha", sessionId: "sess-2", invocationId: "inv_wrong_sess" }),
      });
      // Wrong eventKind
      store.append({
        laneKey: JSON.stringify(["agent-alpha", "sess-1"]),
        eventKind: "tool_call",
        invocationId: "inv_wrong_kind",
        payload: makeEnvelope({ agentId: "agent-alpha", sessionId: "sess-1", invocationId: "inv_wrong_kind", kind: "tool_call" }),
      });
      // Forged mismatched laneKey vs binding.agentId -> fail closed!
      store.append({
        laneKey: JSON.stringify(["agent-beta", "sess-1"]),
        eventKind: "text",
        invocationId: "inv_forged_identity",
        payload: makeEnvelope({ agentId: "agent-alpha", sessionId: "sess-1", invocationId: "inv_forged_identity" }),
      });
      // Authorized match
      store.append({
        laneKey: JSON.stringify(["agent-alpha", "sess-1"]),
        eventKind: "text",
        invocationId: "inv_authorized",
        payload: makeEnvelope({ agentId: "agent-alpha", sessionId: "sess-1", invocationId: "inv_authorized" }),
      });

      await gate.drain();

      // Child process was spawned ONLY for inv_authorized!
      expect(readFileSync(logFile, "utf8").trim().split("\n")).toEqual(["inv_authorized"]);
      expect(blocked.map(b => [b.invocationId, b.reason])).toEqual([
        ["inv_forged_identity", "lane_identity_mismatch"],
      ]);
      expect(delivered.map(d => [d.invocationId, d.modified])).toEqual([
        ["inv_wrong_agent", false],
        ["inv_wrong_sess", false],
        ["inv_wrong_kind", false],
        ["inv_authorized", true],
      ]);
      expect(gate.status().totals.aclSkipped).toBe(3);
    } finally {
      await gate.close();
      await store.close();
    }
  });

  it("preserves durable cursor across mid-flight close abort and exposes sanitized status/verdicts via GatewayHookService", async () => {
    const dir = makePrivateDir("nexus-s3-e2e-");
    const hotCacheDir = join(dir, "hotcache");
    const nexusHome = join(dir, "nexus-home");
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyDurableHooksTestSchema(db);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    const verdictRepo = new GatewayHookVerdictRepo(db);
    const store = new HotCacheStore({ rootDir: hotCacheDir, cursorStore: cursorRepo });

    let startedFirst!: () => void;
    const firstEntered = new Promise<void>((r) => { startedFirst = r; });

    const gate1 = new BlockingOutboundGate({
      store,
      consumerId: "outbound-restart-gate",
      verdictStore: verdictRepo,
      hooks: [
        {
          id: "slow-until-abort",
          timeoutMs: 10_000,
          acl: { agents: "*", eventKinds: "*" },
          handler: {
            async evaluate(_req: BlockingHookRequest, { signal }) {
              startedFirst();
              await new Promise<void>((_resolve, reject) => {
                signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
              });
              return { verdict: "allow" };
            },
          },
        },
      ],
      onDeliver: () => undefined,
    });

    await gate1.start();
    store.append({
      laneKey: JSON.stringify(["agent-r", "sess-r"]),
      eventKind: "text",
      invocationId: "inv_restart_1",
      payload: makeEnvelope({ agentId: "agent-r", sessionId: "sess-r", invocationId: "inv_restart_1" }),
    });
    await firstEntered;
    // Close mid-flight -> aborted event MUST NOT advance durable cursor!
    await gate1.close();
    const afterAbortCursor = await cursorRepo.getCursor("outbound-restart-gate");
    expect(afterAbortCursor?.lastSeq ?? 0).toBe(0);

    // Restart with a healthy gate attached to GatewayHookService -> replays seq 1 cleanly!
    const delivered: OutboundDeliverEvent[] = [];
    const gate2 = new BlockingOutboundGate({
      store,
      consumerId: "outbound-restart-gate",
      verdictStore: verdictRepo,
      hooks: [
        {
          id: "healthy-allow",
          timeoutMs: 2_000,
          acl: { agents: "*", eventKinds: "*" },
          handler: {
            async evaluate() {
              return { verdict: "allow", reason: "secret123" };
            },
          },
        },
      ],
      onDeliver: (e) => { delivered.push(e); },
    });

    const service = await createGatewayHookService({
      db,
      nexusHome,
      blockingGate: gate2,
      verdictStore: verdictRepo,
    });

    try {
      await gate2.drain();
      expect(delivered.map(d => d.invocationId)).toEqual(["inv_restart_1"]);
      const finalCursor = await cursorRepo.getCursor("outbound-restart-gate");
      expect(finalCursor?.lastSeq).toBe(1);

      const status = service.status();
      expect(status.status).toBe("ok");
      expect(status.blockingGate).toMatchObject({
        status: "ok",
        registeredHooks: 1,
        pendingEvents: 0,
        pendingVerdictWrites: 0,
        totals: { allowed: 1, modified: 0, blocked: 0, timedOut: 0, errored: 0, aclSkipped: 0 },
        lastError: null,
      });

      const audit = await service.audit(10) as { verdicts: Array<Record<string, unknown>> };
      expect(JSON.stringify({ status, audit })).not.toContain("secret123");
      expect(audit.verdicts).toHaveLength(1);
      expect(audit.verdicts[0]).toMatchObject({
        hookId: "healthy-allow",
        verdict: "allow",
        reason: "policy_reason_redacted",
        invocationId: "inv_restart_1",
      });
    } finally {
      await service.close();
      await store.close();
      db.close();
    }
  });

  it("wires BlockingOutboundGate into SessionFanoutHub outbound push with per-session isolation and verbatim Hot Cache", async () => {
    const rootDir = makePrivateDir("nexus-s3-fanout-");
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyDurableHooksTestSchema(db);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    const verdictRepo = new GatewayHookVerdictRepo(db);
    const store = new HotCacheStore({ rootDir, cursorStore: cursorRepo });

    const emitters = new Map<string, (frame: SessionFanoutFrame) => void>();
    const hub = new SessionFanoutHub((sessionId, handlers) => {
      emitters.set(sessionId, handlers.onFrame);
      return {
        ready: Promise.resolve(),
        daemonBootId: () => "boot-1",
        close: () => { emitters.delete(sessionId); },
      };
    });

    const sessAFrames: SessionFanoutFrame[] = [];
    const sessBFrames: SessionFanoutFrame[] = [];
    const secret = "FANOUT_SECRET_999";

    await hub.attachOutboundGate({
      store,
      verdictStore: verdictRepo,
      resolveBinding: async sessionId => ({ agentId: sessionId === "sess-a" ? "agent-a" : "agent-b", sessionId }),
      publishDiagnostics: false,
      hooks: [
        {
          id: "fanout-dlp",
          timeoutMs: 1_000,
          acl: { agents: ["agent-a"], eventKinds: ["text"] },
          handler: {
            async evaluate(req) {
              const env = req.payload as {
                protocol: string;
                invocationId: string;
                binding: { agentId: string; sessionId: string };
                frame: SessionFanoutFrame & { lane: "agent"; event: { data?: { text?: string } } };
              };
              const text = String(env.frame.event.data?.text ?? "");
              if (text.includes("DENY")) {
                return { verdict: "block", reason: "dlp_denied" };
              }
              return {
                verdict: "modify",
                reason: "dlp_redacted",
                payload: {
                  ...env,
                  frame: {
                    ...env.frame,
                    event: {
                      ...env.frame.event,
                      data: { ...env.frame.event.data, text: text.replaceAll(secret, "[REDACTED]") },
                    },
                  },
                },
              };
            },
          },
        },
      ],
    });

    const subA = hub.subscribe("sess-a", {
      view: "nexus",
      onFrame: (f) => { sessAFrames.push(f); },
    });
    const subB = hub.subscribe("sess-b", {
      view: "nexus",
      onFrame: (f) => { sessBFrames.push(f); },
    });

    try {
      await Promise.all([subA.ready, subB.ready]);

      emitters.get("sess-a")!({
        lane: "agent",
        epoch: "boot-1",
        id: 1,
        cursor: encodeCursor("boot-1", 1),
        event: {
          type: "agent.update",
          sessionId: "sess-a",
          kind: "text",
          data: { agentId: "agent-a", text: `secret=${secret}` },
        } as never,
      });
      emitters.get("sess-a")!({
        lane: "agent",
        epoch: "boot-1",
        id: 2,
        cursor: encodeCursor("boot-1", 2),
        event: {
          type: "agent.update",
          sessionId: "sess-a",
          kind: "text",
          data: { agentId: "agent-a", text: `DENY ${secret}` },
        } as never,
      });
      emitters.get("sess-b")!({
        lane: "agent",
        epoch: "boot-1",
        id: 1,
        cursor: encodeCursor("boot-1", 1),
        event: {
          type: "agent.update",
          sessionId: "sess-b",
          kind: "text",
          data: { agentId: "agent-b", text: "untouched for sess-b" },
        } as never,
      });

      await hub.drainOutboundGate();

      // sess-a received redacted frame 1 and structured hook_blocked frame 2 (zero raw secret!)
      expect(sessAFrames).toHaveLength(2);
      expect(JSON.stringify(sessAFrames)).not.toContain(secret);
      expect(sessAFrames[0]).toMatchObject({
        lane: "agent",
        epoch: "boot-1",
        id: 1,
        event: { sessionId: "sess-a", kind: "text", data: { text: "secret=[REDACTED]" } },
      });
      expect(sessAFrames[1]).toMatchObject({
        lane: "agent",
        epoch: "boot-1",
        id: 2,
        event: { sessionId: "sess-a", kind: "hook_blocked", data: { hookId: "fanout-dlp", reason: "policy_reason_redacted", timedOut: false } },
      });

      // sess-b skipped DLP hook via ACL and delivered verbatim
      expect(sessBFrames).toHaveLength(1);
      expect(sessBFrames[0]).toMatchObject({
        lane: "agent",
        id: 1,
        event: { sessionId: "sess-b", kind: "text", data: { text: "untouched for sess-b" } },
      });

      // Hot Cache SQLite preserved raw verbatim payloads for forensic replay!
      const rawRows = store.readAfter({ afterSeq: 0, limit: 10 });
      expect(rawRows).toHaveLength(3);
      expect(rawRows[0]!.laneKey).toBe(`gate:${JSON.stringify(["agent-a", "sess-a"])}`);
      expect(rawRows[0]!.payload.toString("utf8")).toContain(secret);
      expect(rawRows[1]!.payload.toString("utf8")).toContain(secret);
      expect(hub.outboundGateStatus()?.totals).toMatchObject({ modified: 1, blocked: 1, aclSkipped: 1 });
    } finally {
      subA.close();
      subB.close();
      await hub.detachOutboundGate();
      hub.close();
      await store.close();
      db.close();
    }
  });

  it("shares one HotCacheStore across disjoint gate:, fanout:, projection, and PACT lanes without cross-lane interference and recovers backlog cleanly", async () => {
    const dir = makePrivateDir("nexus-gate-shared-");
    const db = await createGatewayStore({ url: `file:${join(dir, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    const verdictRepo = new GatewayHookVerdictRepo(db);
    const store = new HotCacheStore({ rootDir: join(dir, "hotcache"), cursorStore: cursorRepo });

    const seenByGate: string[] = [];
    const delivered: string[] = [];
    const gate = new BlockingOutboundGate({
      store,
      lanes: (laneKey) => laneKey.startsWith("gate:"),
      verdictStore: verdictRepo,
      hooks: [
        {
          id: "shared-gate-hook",
          timeoutMs: 2_000,
          acl: { agents: ["agent-g"], eventKinds: ["text"] },
          handler: {
            evaluate: async (req) => {
              seenByGate.push(req.invocationId);
              return { verdict: "allow" };
            },
          },
        },
      ],
      onDeliver: (ev) => {
        delivered.push(ev.invocationId);
      },
    });

    try {
      // Seed pre-start backlog containing non-gate lanes (projection, fanout, PACT) AND gate: rows!
      store.append({ laneKey: "projection", eventKind: "message.accepted", invocationId: "proj-1", payload: { ok: true } });
      store.append({ laneKey: "fanout:sess-1", eventKind: "text", invocationId: "fan-1", payload: { ok: true } });
      store.append({
        laneKey: JSON.stringify(["agent-g", "sess-1"]),
        eventKind: "text",
        invocationId: "pact-1",
        payload: { binding: { agentId: "agent-g", sessionId: "sess-1" }, text: "pact-only" },
      });
      store.append({
        laneKey: `gate:${JSON.stringify(["agent-g", "sess-1"])}`,
        eventKind: "text",
        invocationId: "gate-backlog-1",
        payload: { binding: { agentId: "agent-g", sessionId: "sess-1" }, text: "gate-backlog" },
      });

      await gate.start();

      // Append live non-gate and gate rows after start.
      store.append({ laneKey: "after-receipt", eventKind: "after_receipt", invocationId: "ar-1", payload: { ok: true } });
      store.append({
        laneKey: `gate:${JSON.stringify(["agent-g", "sess-1"])}`,
        eventKind: "text",
        invocationId: "gate-live-2",
        payload: { binding: { agentId: "agent-g", sessionId: "sess-1" }, text: "gate-live" },
      });

      await gate.drain();

      // Gate ONLY evaluated gate: rows — never projection, fanout:, after-receipt, or PACT rows!
      expect(seenByGate).toEqual(["gate-backlog-1", "gate-live-2"]);
      expect(delivered).toEqual(["gate-backlog-1", "gate-live-2"]);
      // Durable cursor advanced cleanly past all 6 rows (including non-gate rows).
      expect((await cursorRepo.getCursor("outbound-blocking-gate"))?.lastSeq).toBe(6);
    } finally {
      await gate.close();
      await store.close();
      db.close();
    }
  });

  it("retains durable inactive floor on aborted close with uncommitted closed chunks so sibling consumers cannot prune them before restart", async () => {
    const dir = makePrivateDir("nexus-gate-abort-");
    const db = await createGatewayStore({ url: `file:${join(dir, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    const store = new HotCacheStore({
      rootDir: join(dir, "hotcache"),
      maxChunkBytes: 64 * 1024,
      maxChunks: 16,
      cursorStore: cursorRepo,
    });

    await store.registerConsumer({ id: "sibling-fast", blocking: false });

    let hookEntered!: () => void;
    const enteredPromise = new Promise<void>(r => { hookEntered = r; });

    const gate1 = new BlockingOutboundGate({
      store,
      lanes: (laneKey) => laneKey.startsWith("gate:"),
      hooks: [
        {
          id: "slow-abortable",
          timeoutMs: 10_000,
          acl: { agents: "*", eventKinds: "*" },
          handler: {
            evaluate: async (_req, { signal }) => {
              hookEntered();
              await new Promise<void>((_resolve, reject) => {
                signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
              });
              return { verdict: "allow" };
            },
          },
        },
      ],
      onDeliver: () => undefined,
    });

    try {
      await gate1.start();
      const n1 = store.append({
        laneKey: `gate:${JSON.stringify(["agent-x", "sess-x"])}`,
        eventKind: "text",
        invocationId: "gate-abort-1",
        payload: { binding: { agentId: "agent-x", sessionId: "sess-x" }, text: "must-survive" },
      });
      store.forceRotate();
      const closedChunkId = n1.chunkId;

      await enteredPromise;
      // Close gate1 while gate-abort-1 is still in-flight (aborted -> pendingEvents > 0!).
      await gate1.close();

      // Fast sibling consumer advances past closedChunkId and flushes persistence!
      const n2 = store.append({ laneKey: "fanout:sess-x", eventKind: "text", invocationId: "sib-2", payload: { ok: true } });
      await store.advanceCursor("sibling-fast", n2.chunkId, n2.seq);
      await store.flushPersistence();

      // Closed chunk holding gate-abort-1 MUST STILL SURVIVE on disk!
      expect(store.listChunks().map(c => c.chunkId)).toContain(closedChunkId);

      // A new gate2 instance attaches and recovers gate-abort-1 cleanly with ZERO gap!
      const recovered: string[] = [];
      const gate2 = new BlockingOutboundGate({
        store,
        lanes: (laneKey) => laneKey.startsWith("gate:"),
        hooks: [
          {
            id: "fast-recover",
            timeoutMs: 2_000,
            acl: { agents: "*", eventKinds: "*" },
            handler: { evaluate: async () => ({ verdict: "allow" }) },
          },
        ],
        onDeliver: (ev) => { recovered.push(ev.invocationId); },
      });
      await gate2.start();
      await gate2.drain();
      expect(recovered).toEqual(["gate-abort-1"]);
      expect(store.consumerHealth("outbound-blocking-gate")?.gapCount).toBe(0);
      await gate2.close();
    } finally {
      await store.close();
      db.close();
    }
  });
});
