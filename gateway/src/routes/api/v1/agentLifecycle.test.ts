// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from "vitest";
import { makeDispatch, MAX_AGENT_LIFECYCLE_BODY_BYTES, MAX_LAUNCH_BODY_BYTES } from "./$";
import { resolveGatewayCaller } from "@server/auth/requestIdentity";
import { seedDb } from "@drizzle/fixtures/seedDb";
import type { ReadDb } from "@drizzle/client";
import { Kind, Locality, Tier } from "@shared/types";
import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";

vi.mock("@server/auth/requestIdentity", async (importOriginal) => ({
  ...await importOriginal<typeof import("@server/auth/requestIdentity")>(),
  resolveGatewayCaller: vi.fn(),
}));

const operator: GatewayCallerIdentity = {
  name: "operator", project: "default", kind: Kind.Human, locality: Locality.Local, tier: Tier.Admin,
  scopes: ["agent:lifecycle"], sessionId: "local-operator", runtimeId: "local-operator",
};

const recoverySnapshot = {
  agentId: "a_ben", sessionId: "s_ben_old", revision: 7,
  desired: "running", status: "exited", resumable: true,
};

async function fixture(recoveryReply: unknown = recoverySnapshot) {
  const db: ReadDb = await seedDb();
  const enqueue = vi.fn(async (..._args: unknown[]) => ({
    commandId: "cmd_lc", status: "pending", createdAt: 100, revision: 1, seq: 0,
  }));
  const submit = vi.fn(async () => { throw new Error("lifecycle must not block on submit"); });
  // Emulates the daemon's `local.lifecycle.status` query over the seeded command_intents rows:
  // only the three lifecycle kinds are visible; anything else reads as no command.
  const daemonQuery = vi.fn(async (method: string, params?: unknown) => {
    if (method === "takeover") return params;
    if (method === "recoverySnapshot") return recoveryReply;
    if (method === "applyLaunchConfig") {
      const p = params as { sessionId: string; launchConfig?: { instructions?: { roleId?: string; projectId?: string } } };
      return {
        sessionId: p.sessionId,
        applied: true,
        roleId: p.launchConfig?.instructions?.roleId ?? null,
        projectId: p.launchConfig?.instructions?.projectId ?? null,
        report: {
          harness: "agy",
          mode: "headless",
          instructions: { support: "workaround", mechanism: "AGENTS.md", survivesCompaction: true },
          skills: { support: "native", mechanism: "skills", survivesCompaction: true },
          mcpTools: { support: "native", mechanism: "hub", survivesCompaction: true },
          builtinTools: { support: "unsupported", mechanism: "none", survivesCompaction: false },
          liveUpdateApplied: true,
          restartRequired: false,
          limitations: [],
        },
      };
    }
    if (method !== "local.lifecycle.status") throw new Error(`unexpected daemon query ${method}`);
    const { commandId } = params as { commandId: string };
    const res = await db.$client.execute({
      sql: "SELECT * FROM command_intents WHERE command_id = ? AND kind IN ('harness.revive', 'harness.restart', 'harness.stop', 'harness.recover')",
      args: [commandId],
    });
    const row = res.rows[0] as Record<string, unknown> | undefined;
    if (!row) return { command: null };
    return {
      command: {
        commandId: row.command_id, kind: row.kind, status: row.status,
        sessionId: JSON.parse(String(row.request_json)).sessionId ?? null,
        error: row.error_json ? JSON.parse(String(row.error_json)) : null,
        revision: Number(row.revision ?? 1),
      },
    };
  });
  const dispatch = makeDispatch({
    authMode: "local",
    db: async () => { throw new Error("no daemon store reads: split authority refuses local.store.read"); },
    readDb: async () => db,
    daemonQuery: daemonQuery as never,
    commands: { submit, enqueue } as unknown as CommandIntentSender,
  });
  const insertIntent = (commandId: string, kind: string, status: string, req: unknown, error?: unknown) =>
    db.$client.execute({
      sql: "INSERT INTO command_intents (command_id, kind, status, project, caller_name, request_json, error_json, created_at) " +
        "VALUES (?, ?, ?, 'default', 'operator', ?, ?, 1)",
      args: [commandId, kind, status, JSON.stringify(req), error === undefined ? null : JSON.stringify(error)],
    });
  return { db, enqueue, submit, dispatch, insertIntent, daemonQuery };
}

const post = (agentId: string, body: unknown, headers: Record<string, string> = {}) =>
  new Request(`http://localhost/api/v1/agents/${agentId}/lifecycle`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: typeof body === "string" ? body : JSON.stringify(body),
  });

const status = (agentId: string, commandId: string, sessionId: string) =>
  new Request(`http://localhost/api/v1/agents/${agentId}/lifecycle/${commandId}?sessionId=${sessionId}`);

beforeEach(() => {
  vi.mocked(resolveGatewayCaller).mockResolvedValue({ caller: operator });
});

describe("POST /api/v1/agents/:agentId/lifecycle", () => {
  it.each([
    ["stop", "harness.stop"],
    ["restart", "harness.restart"],
    ["resume", "harness.revive"],
  ] as const)("accepts %s for an operator and enqueues %s", async (action, kind) => {
    const f = await fixture();
    const res = await f.dispatch(post("a_ben", { sessionId: "s_ben", action }, { "Idempotency-Key": "k-1" }));
    expect(res.status).toBe(202);
    expect(await res.json()).toEqual({
      commandId: "cmd_lc", status: "pending", createdAt: 100, revision: 1, seq: 0, sessionId: "s_ben",
    });
    expect(f.enqueue).toHaveBeenCalledWith(kind, { sessionId: "s_ben" }, operator, { idempotencyKey: "k-1" });
    expect(f.submit).not.toHaveBeenCalled();
  });

  it("accepts a stopped (retained) session of the agent for resume", async () => {
    const f = await fixture();
    const res = await f.dispatch(post("a_ben", { sessionId: "s_ben_old", action: "resume" }));
    expect(res.status).toBe(202);
    expect(f.enqueue).toHaveBeenCalledWith("harness.revive", { sessionId: "s_ben_old" }, operator, {});
  });

  it.each([
    [{ ...operator, kind: undefined }, 403],
    [{ ...operator, kind: Kind.Agent }, 403],
    [{ ...operator, agentId: "a_claimed" }, 403],
    [{ ...operator, tier: Tier.Agent }, 403],
    [{ ...operator, scopes: ["agent:read"] }, 403],
  ])("refuses a non-operator or unscoped caller before reading the body (%#)", async (caller, code) => {
    const f = await fixture();
    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({ caller: caller as GatewayCallerIdentity });
    const req = post("a_ben", { sessionId: "s_ben", action: "stop" });
    const body = vi.fn(() => { throw new Error("body read before authorization"); });
    Object.defineProperty(req, "body", { get: body });
    expect((await f.dispatch(req)).status).toBe(code);
    expect(body).not.toHaveBeenCalled();
    expect(f.enqueue).not.toHaveBeenCalled();
  });

  it("refuses an unauthenticated caller with 401", async () => {
    const f = await fixture();
    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({ caller: undefined });
    expect((await f.dispatch(post("a_ben", { sessionId: "s_ben", action: "stop" }))).status).toBe(401);
    expect(f.enqueue).not.toHaveBeenCalled();
  });

  it.each([
    [{ sessionId: "s_ben", action: "kill" }],
    [{ sessionId: "s_ben" }],
    [{ action: "stop" }],
    [{ sessionId: "s_ben", action: "stop", prompt: "smuggled" }],
    [{ sessionId: "", action: "stop" }],
    ["{not json"],
  ])("rejects a bad body with 400 (%#)", async (body) => {
    const f = await fixture();
    expect((await f.dispatch(post("a_ben", body))).status).toBe(400);
    expect(f.enqueue).not.toHaveBeenCalled();
  });

  it("refuses a session that does not belong to the agent with 404", async () => {
    const f = await fixture();
    const res = await f.dispatch(post("a_ben", { sessionId: "s_erin", action: "stop" }));
    expect(res.status).toBe(404);
    expect(f.enqueue).not.toHaveBeenCalled();
  });
});

describe("GET /api/v1/agents/:agentId/lifecycle/:commandId", () => {
  it.each([
    ["harness.stop", "pending", "stop", "queued"],
    ["harness.stop", "claimed", "stop", "stopping"],
    ["harness.stop", "done", "stop", "stopped"],
    ["harness.restart", "claimed", "restart", "stopping"],
    ["harness.restart", "done", "restart", "resumed"],
    ["harness.revive", "claimed", "resume", "resuming"],
    ["harness.revive", "done", "resume", "resumed"],
    ["harness.revive", "error", "resume", "failed"],
    ["harness.stop", "cancelled", "stop", "cancelled"],
  ])("maps %s/%s to action %s phase %s", async (kind, rowStatus, action, phase) => {
    const f = await fixture();
    await f.insertIntent("cmd_x", kind, rowStatus, { sessionId: "s_ben" });
    const res = await f.dispatch(status("a_ben", "cmd_x", "s_ben"));
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({
      commandId: "cmd_x", agentId: "a_ben", sessionId: "s_ben", action, phase, revision: 1,
    });
  });

  it("surfaces only a typed daemon reason on failure", async () => {
    const f = await fixture();
    await f.insertIntent("cmd_busy", "harness.stop", "error", { sessionId: "s_ben" }, { code: -32009, reason: "busy", message: "busy" });
    await f.insertIntent("cmd_other", "harness.stop", "error", { sessionId: "s_ben" }, { code: -32000, reason: "something_new" });
    expect(await (await f.dispatch(status("a_ben", "cmd_busy", "s_ben"))).json())
      .toMatchObject({ phase: "failed", reason: "busy" });
    const other = await (await f.dispatch(status("a_ben", "cmd_other", "s_ben"))).json();
    expect(other).toMatchObject({ phase: "failed" });
    expect(other).not.toHaveProperty("reason");
  });

  it("surfaces external_holder and external_holder_ambiguous reasons with detail on async revive failure", async () => {
    const f = await fixture();
    await f.insertIntent(
      "cmd_holder",
      "harness.revive",
      "error",
      { sessionId: "s_ben" },
      {
        code: -32004,
        message: "external holder active in interactive terminal; awaiting takeover or exit: pid 4242 (claude --resume sess-1)",
      },
    );
    await f.insertIntent(
      "cmd_ambig",
      "harness.revive",
      "error",
      { sessionId: "s_ben" },
      {
        code: -32004,
        message: "ambiguous external holder; refusing unsafe takeover: shared bg-pty-host",
      },
    );
    expect(await (await f.dispatch(status("a_ben", "cmd_holder", "s_ben"))).json()).toMatchObject({
      phase: "failed",
      reason: "external_holder",
      detail: expect.stringContaining("pid 4242"),
    });
    expect(await (await f.dispatch(status("a_ben", "cmd_ambig", "s_ben"))).json()).toMatchObject({
      phase: "failed",
      reason: "external_holder_ambiguous",
      detail: expect.stringContaining("ambiguous external holder"),
    });
  });

  it("returns 404 for unknown, non-lifecycle or mismatched targets", async () => {
    const f = await fixture();
    await f.insertIntent("cmd_x", "harness.stop", "pending", { sessionId: "s_ben" });
    await f.insertIntent("cmd_prompt", "harness.prompt", "pending", { sessionId: "s_ben" });
    await f.insertIntent("cmd_erin", "harness.stop", "pending", { sessionId: "s_erin" });
    for (const req of [
      status("a_ben", "cmd_missing", "s_ben"),
      status("a_ben", "cmd_prompt", "s_ben"),
      status("a_ben", "cmd_x", "s_ben_old"),
      status("a_erin", "cmd_x", "s_ben"),
      status("a_ben", "cmd_erin", "s_erin"),
    ]) {
      expect((await f.dispatch(req)).status).toBe(404);
    }
  });

  it("requires the lifecycle scope", async () => {
    const f = await fixture();
    await f.insertIntent("cmd_x", "harness.stop", "pending", { sessionId: "s_ben" });
    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({ caller: { ...operator, scopes: ["message:read"] } });
    expect((await f.dispatch(status("a_ben", "cmd_x", "s_ben"))).status).toBe(403);
  });
});

describe("GET /api/v1/whoami", () => {
  it("exposes the authenticated scopes at the top level", async () => {
    const f = await fixture();
    const scopes = ["agent:lifecycle", "message:read"];
    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({ caller: { ...operator, scopes } });
    const res = await f.dispatch(new Request("http://localhost/api/v1/whoami"));
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ kind: Kind.Human, tier: Tier.Admin, scopes });
  });
});

// T-795 live finding (Owner, batch7): Lens reads status once after submit, then re-reads only on a
// pushed `agent.lifecycle` frame (T-1161, no polling). A Resume of an already-live runtime finishes
// with no presence change, so no frame ever came and Lens stayed on "Resuming session…". The route
// must push one frame for its own command when that command settles.
describe("lifecycle completion push", () => {
  async function waitForFrame(frames: Array<Record<string, unknown>>, commandId: string) {
    await vi.waitFor(() => {
      expect(frames.some((f) => f.commandId === commandId && f.phase !== "queued")).toBe(true);
    }, { timeout: 4000, interval: 25 });
    return frames.find((f) => f.commandId === commandId && f.phase !== "queued")!;
  }

  it.each([
    ["resume", "harness.revive", "done", "completed"],
    ["stop", "harness.stop", "done", "stopped"],
    ["restart", "harness.restart", "error", "failed"],
  ] as const)("pushes agent.lifecycle when the accepted %s command settles", async (action, kind, settled, phase) => {
    const { gatewayPushEvents } = await import("@server/agui/pushEventsBus.mjs");
    const frames: Array<Record<string, unknown>> = [];
    const stop = gatewayPushEvents.subscribeAgentLifecycle((frame) => { frames.push({ ...frame }); });
    try {
      const f = await fixture();
      // Each accepted command has its own id (production ids are unique UUIDs).
      const commandId = `cmd_settle_${action}`;
      f.enqueue.mockResolvedValueOnce({ commandId, status: "pending", createdAt: 100, revision: 1, seq: 0 });
      await f.insertIntent(commandId, kind, "claimed", { sessionId: "s_ben" });
      expect((await f.dispatch(post("a_ben", { sessionId: "s_ben", action }))).status).toBe(202);
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(frames.filter((fr) => fr.commandId === commandId && fr.phase !== "queued")).toHaveLength(0);
      await f.db.$client.execute({
        sql: "UPDATE command_intents SET status = ? WHERE command_id = ?",
        args: [settled, commandId],
      });
      const frame = await waitForFrame(frames, commandId);
      expect(frame).toMatchObject({ t: "agent.lifecycle", agentId: "a_ben", sessionId: "s_ben", phase });
    } finally {
      stop();
    }
  });
});

// T-636: an external readiness policy uses exact, conditional recovery, never explicit Resume.
describe("neutral recovery", () => {
  const recovery = (agentId = "a_ben", sessionId = "s_ben_old", extra = "") =>
    new Request(`http://localhost/api/v1/agents/${agentId}/recovery?sessionId=${sessionId}${extra}`);

  it("reads an authoritative exact-runtime intent snapshot without submitting work", async () => {
    const f = await fixture();
    const res = await f.dispatch(recovery());
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual(recoverySnapshot);
    expect(f.daemonQuery).toHaveBeenCalledWith(
      "recoverySnapshot",
      { sessionId: "s_ben_old" },
      expect.objectContaining({ kind: "human", name: "operator", tier: "admin" }),
    );
    expect(f.enqueue).not.toHaveBeenCalled();
    expect(f.submit).not.toHaveBeenCalled();
  });

  it("enqueues conditional recovery preserving the observed intent revision and idempotency", async () => {
    const f = await fixture();
    const res = await f.dispatch(post("a_ben", {
      sessionId: "s_ben_old", action: "recover", expectedRevision: 7,
    }, { "Idempotency-Key": "recovery-7" }));
    expect(res.status).toBe(202);
    expect(f.enqueue).toHaveBeenCalledWith("harness.recover", {
      sessionId: "s_ben_old", expectedRevision: 7,
    }, operator, { idempotencyKey: "recovery-7" });
    expect(f.submit).not.toHaveBeenCalled();
  });

  it.each(["pending", "claimed", "done", "error", "cancelled"])("reports recover %s through the existing lifecycle status", async (rowStatus) => {
    const f = await fixture();
    await f.insertIntent("cmd_recover", "harness.recover", rowStatus, {
      sessionId: "s_ben_old", expectedRevision: 7,
    });
    const res = await f.dispatch(status("a_ben", "cmd_recover", "s_ben_old"));
    expect(res.status).toBe(200);
    const phases: Record<string, string> = { pending: "queued", claimed: "resuming", done: "resumed", error: "failed", cancelled: "cancelled" };
    expect(await res.json()).toMatchObject({ action: "recover", phase: phases[rowStatus], sessionId: "s_ben_old" });
  });

  it.each([
    { ...operator, kind: Kind.Agent },
    { ...operator, agentId: "a_claimed" },
    { ...operator, tier: Tier.Agent },
    { ...operator, scopes: ["agent:read"] },
  ])("requires lifecycle operator authority before daemon/target reads (%#)", async (caller) => {
    const f = await fixture();
    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({ caller });
    expect((await f.dispatch(recovery())).status).toBe(403);
    expect(f.daemonQuery).not.toHaveBeenCalled();
    expect(f.enqueue).not.toHaveBeenCalled();
  });

  it("refuses a missing or foreign local runtime before reading its private intent", async () => {
    const f = await fixture();
    expect((await f.dispatch(recovery("a_erin", "s_ben_old"))).status).toBe(404);
    expect(f.daemonQuery).not.toHaveBeenCalled();
  });

  it.each([
    { ...recoverySnapshot, agentId: "a_erin" },
    { ...recoverySnapshot, sessionId: "s_erin" },
    { ...recoverySnapshot, revision: Number.MAX_SAFE_INTEGER + 1 },
    { ...recoverySnapshot, revision: 1.5 },
    { ...recoverySnapshot, desired: "guess" },
    { ...recoverySnapshot, status: "maybe" },
    { ...recoverySnapshot, privateGeneration: "not-public" },
  ])("fails closed on a foreign or invalid daemon snapshot (%#)", async (reply) => {
    const f = await fixture(reply);
    expect((await f.dispatch(recovery())).status).toBe(502);
    expect(f.enqueue).not.toHaveBeenCalled();
  });

  it.each([
    { sessionId: "s_ben_old", action: "recover" },
    { sessionId: "s_ben_old", action: "recover", expectedRevision: 0 },
    { sessionId: "s_ben_old", action: "recover", expectedRevision: 1.5 },
    { sessionId: "s_ben_old", action: "recover", expectedRevision: Number.MAX_SAFE_INTEGER + 1 },
    { sessionId: "s_ben_old", action: "recover", expectedRevision: 7, initialPrompt: "smuggled" },
    { sessionId: "s_ben_old", action: "resume", expectedRevision: 7 },
  ])("refuses invalid/ambiguous conditional recovery without work (%#)", async (body) => {
    const f = await fixture();
    expect((await f.dispatch(post("a_ben", body))).status).toBe(400);
    expect(f.enqueue).not.toHaveBeenCalled();
  });
});

describe("a privileged agent (local admin-tier agent with its own credential)", () => {
  const privileged: GatewayCallerIdentity = {
    name: "triage", project: "default", kind: Kind.Agent, locality: Locality.Local, tier: Tier.Admin,
    agentId: "a_triage", tokenId: "tok_triage", credentialFacet: "machine",
    scopes: ["agent:lifecycle"], sessionId: "s_triage", runtimeId: "s_triage",
  };

  it.each([
    ["stop", "harness.stop"],
    ["restart", "harness.restart"],
    ["resume", "harness.revive"],
  ] as const)("accepts %s and enqueues %s as the agent itself", async (action, kind) => {
    const f = await fixture();
    vi.mocked(resolveGatewayCaller).mockResolvedValue({ caller: privileged });
    const res = await f.dispatch(post("a_ben", { sessionId: "s_ben", action }));
    expect(res.status).toBe(202);
    expect(f.enqueue).toHaveBeenCalledWith(kind, { sessionId: "s_ben" }, privileged, {});
  });

  it.each([
    ["no locality", { ...privileged, locality: undefined }],
    ["remote", { ...privileged, locality: Locality.External }],
    ["no own credential", { ...privileged, tokenId: undefined, clientKey: undefined }],
    ["no agent id", { ...privileged, agentId: undefined }],
    ["peer-delegated", { ...privileged, access: "peer" }],
    ["guest", { ...privileged, access: "guest" }],
    ["system tier", { ...privileged, tier: Tier.System }],
    ["agent tier", { ...privileged, tier: Tier.Agent }],
  ])("refuses a near-miss caller (%s)", async (_label, caller) => {
    const f = await fixture();
    vi.mocked(resolveGatewayCaller).mockResolvedValue({ caller: caller as GatewayCallerIdentity });
    const res = await f.dispatch(post("a_ben", { sessionId: "s_ben", action: "restart" }));
    expect(res.status).toBe(403);
    expect(f.enqueue).not.toHaveBeenCalled();
  });

  it.each(["?delete=1", "", "?kill=1"])("refuses agent delete/remove (%s) before the daemon", async (query) => {
    const f = await fixture();
    vi.mocked(resolveGatewayCaller).mockResolvedValue({ caller: privileged });
    const res = await f.dispatch(new Request(`http://localhost/api/v1/agents/a_ben${query}`, { method: "DELETE" }));
    expect(res.status).toBe(403);
    expect(f.submit).not.toHaveBeenCalled();
  });

  it("still lets the human operator delete", async () => {
    const f = await fixture();
    f.submit.mockResolvedValueOnce({ status: "removed" } as never);
    const res = await f.dispatch(new Request("http://localhost/api/v1/agents/a_ben", { method: "DELETE" }));
    expect(res.status).not.toBe(403);
    expect(f.submit).toHaveBeenCalled();
  });
});

describe("exact session takeover", () => {
  const takeover = () => new Request("http://localhost/api/v1/sessions/s_ben/takeover", {
    method: "POST", headers: { "content-type": "application/json" }, body: "{}",
  });

  it("forwards the resolved local operator and session ID", async () => {
    const f = await fixture();
    const caller = { ...operator, credentialFacet: "local" as const };
    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({ caller });
    const res = await f.dispatch(takeover());
    expect(res.status).toBe(200);
    expect(f.daemonQuery).toHaveBeenCalledWith("takeover", { sessionId: "s_ben" }, caller);
    expect(await res.json()).toMatchObject({ ok: true, sessionId: "s_ben" });
  });

  it("refuses an admin without a local operator credential before daemon dispatch", async () => {
    const f = await fixture();
    const res = await f.dispatch(takeover());
    expect(res.status).toBe(403);
    expect(f.daemonQuery).not.toHaveBeenCalled();
  });
});

describe("lifecycle and launch payload size bounds", () => {
  function maxPermittedLaunchConfig() {
    const maxInstructions = "a".repeat(64 * 1024);
    // Exact 64 KiB serialized settings object: `{"pad":"..."}` has 10 bytes of JSON framing.
    const maxSettings = { pad: "s".repeat(64 * 1024 - 10) };
    const maxSkillContent = "k".repeat(64 * 1024);
    const skills = Array.from({ length: 32 }, (_, idx) => ({
      name: `skill-${idx}`,
      content: maxSkillContent,
    }));
    const mcpServers: Record<string, { type: "http"; url: string }> = {};
    for (let idx = 0; idx < 32; idx += 1) {
      mcpServers[`srv_${idx}`] = { type: "http", url: `https://example.invalid/mcp/${idx}` };
    }
    const hubGrants = Array.from({ length: 64 }, (_, idx) => ({
      target: `provider_${idx}/tool_${idx}`,
      effect: "allow" as const,
    }));
    return {
      version: 1 as const,
      settings: maxSettings,
      mcpServers,
      hubGrants,
      skills,
      instructions: {
        text: maxInstructions,
        roleId: "role_operator",
        projectId: "proj_default",
        versionTag: "standing-rules",
      },
    };
  }

  function rawPayloadOfExactByteLength(prefix: string, suffix: string, totalBytes: number): string {
    const fillBytes = totalBytes - Buffer.byteLength(prefix, "utf8") - Buffer.byteLength(suffix, "utf8");
    expect(fillBytes).toBeGreaterThan(0);
    return `${prefix}${"x".repeat(fillBytes)}${suffix}`;
  }

  it.each([
    ["resume", "harness.revive"],
    ["restart", "harness.restart"],
  ] as const)("accepts %s with the largest permitted launchConfig", async (action, kind) => {
    const f = await fixture();
    const launchConfig = maxPermittedLaunchConfig();
    const bodyText = JSON.stringify({ sessionId: "s_ben", action, launchConfig });
    expect(Buffer.byteLength(bodyText, "utf8")).toBeGreaterThan(2 * 1024 * 1024);
    expect(Buffer.byteLength(bodyText, "utf8")).toBeLessThanOrEqual(MAX_AGENT_LIFECYCLE_BODY_BYTES);
    expect(MAX_AGENT_LIFECYCLE_BODY_BYTES).toBe(MAX_LAUNCH_BODY_BYTES);

    const res = await f.dispatch(post("a_ben", bodyText));
    expect(res.status).toBe(202);
    expect(f.enqueue).toHaveBeenCalledWith(
      kind,
      { sessionId: "s_ben", launchConfig },
      operator,
      {},
    );
  });

  it.each(["resume", "restart"] as const)(
    "refuses %s when the body is one byte over the 4 MiB limit in plain words",
    async (action) => {
      const f = await fixture();
      const overByOne = rawPayloadOfExactByteLength(
        `{"sessionId":"s_ben","action":"${action}","launchConfig":{"version":1,"instructions":{"text":"`,
        `"}}}`,
        MAX_AGENT_LIFECYCLE_BODY_BYTES + 1,
      );
      expect(Buffer.byteLength(overByOne, "utf8")).toBe(MAX_AGENT_LIFECYCLE_BODY_BYTES + 1);

      const withHeader = await f.dispatch(
        post("a_ben", overByOne, { "content-length": String(Buffer.byteLength(overByOne, "utf8")) }),
      );
      expect(withHeader.status).toBe(413);
      expect(await withHeader.json()).toEqual({
        error: { code: "payload_too_large", message: "lifecycle payload exceeds 4 MiB" },
      });

      const streamed = await f.dispatch(post("a_ben", overByOne));
      expect(streamed.status).toBe(413);
      expect(await streamed.json()).toEqual({
        error: { code: "payload_too_large", message: "lifecycle payload exceeds 4 MiB" },
      });
      expect(f.enqueue).not.toHaveBeenCalled();
    },
  );

  it.each(["resume", "restart"] as const)(
    "refuses %s when launchConfig instructions or settings exceed their 64 KiB field cap by one byte",
    async (action) => {
      const f = await fixture();
      const overInstructions = await f.dispatch(
        post("a_ben", {
          sessionId: "s_ben",
          action,
          launchConfig: {
            version: 1,
            instructions: { text: "a".repeat(64 * 1024 + 1) },
          },
        }),
      );
      expect(overInstructions.status).toBe(400);
      expect(JSON.stringify(await overInstructions.json())).toContain(
        "launchConfig.instructions.text exceeds 64 KiB limit",
      );

      const overSettings = await f.dispatch(
        post("a_ben", {
          sessionId: "s_ben",
          action,
          launchConfig: {
            version: 1,
            settings: { pad: "s".repeat(64 * 1024 - 9) },
          },
        }),
      );
      expect(overSettings.status).toBe(400);
      expect(JSON.stringify(await overSettings.json())).toContain(
        "launchConfig.settings exceeds 64 KiB limit",
      );

      const overSkill = await f.dispatch(
        post("a_ben", {
          sessionId: "s_ben",
          action,
          launchConfig: {
            version: 1,
            skills: [{ name: "skill-over", content: "k".repeat(64 * 1024 + 1) }],
          },
        }),
      );
      expect(overSkill.status).toBe(400);
      expect(JSON.stringify(await overSkill.json())).toContain(
        "skill content exceeds 64 KiB limit",
      );
      expect(f.enqueue).not.toHaveBeenCalled();
    },
  );

  it("enforces the same 4 MiB body ceiling on POST /api/v1/agents", async () => {
    const f = await fixture();
    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({
      caller: { ...operator, scopes: ["agent:launch", "agent:lifecycle"] },
    });
    const overByOne = rawPayloadOfExactByteLength(
      `{"kind":"claude","initialPrompt":"`,
      `"}`,
      MAX_LAUNCH_BODY_BYTES + 1,
    );
    expect(Buffer.byteLength(overByOne, "utf8")).toBe(MAX_LAUNCH_BODY_BYTES + 1);
    const res = await f.dispatch(
      new Request("http://localhost/api/v1/agents", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: overByOne,
      }),
    );
    expect(res.status).toBe(413);
    expect(await res.json()).toEqual({
      error: { code: "payload_too_large", message: "launch payload exceeds 4 MiB" },
    });
    expect(f.submit).not.toHaveBeenCalled();
  });

  it("PUT /api/v1/agents/:id/launch-config applies and clears role config for owner and refuses device principals or wrong sessions", async () => {
    const f = await fixture();
    const launchConfig = {
      version: 1,
      instructions: {
        text: "## Role Instructions (reviewer)\nVerify changes.",
        roleId: "reviewer",
        projectId: "proj-alpha",
      },
    };

    const applyRes = await f.dispatch(
      new Request("http://localhost/api/v1/agents/a_ben/launch-config", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sessionId: "s_ben", launchConfig }),
      }),
    );
    expect(applyRes.status).toBe(200);
    const applyBody = await applyRes.json();
    expect(applyBody).toMatchObject({
      sessionId: "s_ben",
      applied: true,
      roleId: "reviewer",
      projectId: "proj-alpha",
    });
    expect(f.daemonQuery).toHaveBeenCalledWith(
      "applyLaunchConfig",
      { sessionId: "s_ben", launchConfig },
      expect.objectContaining({ name: "operator" }),
    );

    const clearRes = await f.dispatch(
      new Request("http://localhost/api/v1/agents/a_ben/launch-config", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sessionId: "s_ben", launchConfig: null }),
      }),
    );
    expect(clearRes.status).toBe(200);
    expect(await clearRes.json()).toMatchObject({ sessionId: "s_ben", applied: true, roleId: null });
    expect(f.daemonQuery).toHaveBeenCalledWith(
      "applyLaunchConfig",
      { sessionId: "s_ben" },
      expect.objectContaining({ name: "operator" }),
    );

    const wrongSession = await f.dispatch(
      new Request("http://localhost/api/v1/agents/a_ben/launch-config", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sessionId: "s_other", launchConfig }),
      }),
    );
    expect(wrongSession.status).toBe(404);

    vi.mocked(resolveGatewayCaller).mockResolvedValueOnce({
      caller: { ...operator, devicePrincipal: { deviceId: "dev_1", scope: "full" } } as never,
    });
    const deviceRes = await f.dispatch(
      new Request("http://localhost/api/v1/agents/a_ben/launch-config", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sessionId: "s_ben", launchConfig }),
      }),
    );
    expect(deviceRes.status).toBe(403);
  });
});
