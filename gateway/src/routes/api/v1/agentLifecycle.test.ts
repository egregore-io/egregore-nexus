import { beforeEach, describe, expect, it, vi } from "vitest";
import { makeDispatch } from "./$";
import { resolveGatewayCaller } from "@server/auth/requestIdentity";
import { seedDb } from "@drizzle/__mocks__/seedDb";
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

async function fixture() {
  const db: ReadDb = await seedDb();
  const enqueue = vi.fn(async (..._args: unknown[]) => ({
    commandId: "cmd_lc", status: "pending", createdAt: 100, revision: 1, seq: 0,
  }));
  const submit = vi.fn(async () => { throw new Error("lifecycle must not block on submit"); });
  // Emulates the daemon's `local.lifecycle.status` query over the seeded command_intents rows:
  // only the three lifecycle kinds are visible; anything else reads as no command.
  const daemonQuery = vi.fn(async (method: string, params?: unknown) => {
    if (method !== "local.lifecycle.status") throw new Error(`unexpected daemon query ${method}`);
    const { commandId } = params as { commandId: string };
    const res = await db.$client.execute({
      sql: "SELECT * FROM command_intents WHERE command_id = ? AND kind IN ('harness.revive', 'harness.restart', 'harness.stop')",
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
  return { db, enqueue, submit, dispatch, insertIntent };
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
