// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { createClient, type Client } from "@libsql/client";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { issueBearerToken } from "@server/identity/bearer";
import { Kind, Tier } from "@shared/types";
import { DaemonIpcError } from "@server/daemon/ipc";
import switchRequest from "../../../../../core/crates/nexus-contracts/fixtures/headed.model_switch.req.json";
import { makeDispatch } from "./$";

const options = [
  { id: "provider-model", name: "Model", category: "model", type: "select", currentValue: "m/a", options: [
    { group: "recommended", name: "Recommended", _meta: { provider: "native" }, options: [
      { value: "m/a", name: "A" }, { value: "m/b", name: "B", description: "Unicode 日本語" },
    ] },
  ], _meta: { retained: true } },
  { id: "reasoning", name: "Reasoning", type: "select", currentValue: "low", options: [{ value: "low", name: "Low" }] },
];
const state = { version: 1, binding: { agentId: "a_target", runtimeId: "r_target", sessionId: "s_target" }, backend: "acp", revision: 1,
  initialize: { protocolVersion: 1, agentCapabilities: { loadSession: true }, authMethods: [] },
  session: { sessionId: "native-session", configOptions: options }, methods: ["session/set_config_option", "session/cancel"] };
const databases: Client[] = [];
afterEach(() => { for (const db of databases.splice(0)) db.close(); });

async function fixture() {
  const db = createClient({ url: ":memory:" }); databases.push(db);
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  await seedTestIdentity(db, { agentId: "a_target", name: "target", role: "default", tier: "agent", metadataJson: '{"ownerAgentId":"a_owner"}' });
  await seedTestRuntime(db, { runtimeId: "r_target", agentId: "a_target", sessionId: "s_target", harness: "claude", mode: "headless", status: "online" });
  const read = vi.fn(async (): Promise<unknown> => structuredClone(state));
  const call = vi.fn(async (): Promise<Record<string, unknown>> => ({ configOptions: [{ ...options[0], currentValue: "m/b" }, { ...options[1], options: [], currentValue: "none" }] }));
  const submit = vi.fn();
  const dispatch = makeDispatch({ db: async () => db, canonicalDb: () => db, authMode: "remote",
    commands: { submit }, sessionAcp: { state: read, call } });
  async function token(scopes = ["agent:read", "agent:configure"], actor = "a_owner") {
    return (await issueBearerToken({ actor: { name: "owner", agentId: actor, project: "default", kind: Kind.Agent, tier: Tier.Agent, scopes, credentialFacet: "machine" }, scopes }, { db, now: Date.now })).accessToken;
  }
  async function request(route: string, body?: unknown, access?: string) {
    access ??= await token();
    return dispatch(new Request(`http://localhost/api/v1/sessions/s_target/${route}?agentId=a_target`, {
      headers: { authorization: `Bearer ${access}`, "content-type": "application/json" },
      ...(body === undefined ? {} : { method: "POST", body: JSON.stringify(body) }),
    }));
  }
  return { db, read, call, submit, dispatch, token, request };
}

describe("exact session ACP configuration", () => {
  it("forwards explicit boolean false/true unchanged without claiming backend support", async () => {
    const f = await fixture();
    for (const value of [false, true]) {
      const params = { sessionId: "s_target", configId: "toggle", type: "boolean", value, _meta: { nullable: null } };
      const response = await f.request("acp", { jsonrpc: "2.0", id: 1, method: "session/set_config_option", params });
      expect(response.status).toBe(200);
      expect(f.call).toHaveBeenLastCalledWith({ agentId: "a_target", sessionId: "s_target" }, "session/set_config_option", params, expect.objectContaining({ agentId: "a_owner" }), expect.any(AbortSignal));
    }
    expect(f.submit).not.toHaveBeenCalled();
  });
  it("rejects missing/mismatched boolean shapes and numeric coercions before native calls", async () => {
    const f = await fixture();
    for (const fields of [{ value: false }, { value: true, type: "value_id" }, { value: "false", type: "boolean" }, { value: "true", type: "boolean" }, { value: 0, type: "boolean" }, { value: 1, type: "boolean" }, { value: null, type: "boolean" }, { value: {}, type: "boolean" }]) {
      const response = await f.request("acp", { jsonrpc: "2.0", id: 1, method: "session/set_config_option", params: { sessionId: "s_target", configId: "toggle", ...fields } });
      expect(response.status).toBe(400);
      expect(await response.json()).toMatchObject({ error: { code: -32602 } });
    }
    expect(f.call).not.toHaveBeenCalled();
    expect(f.submit).not.toHaveBeenCalled();
  });
  it("returns unflattened native state without launch, prompt or model mutation", async () => {
    const f = await fixture(); const response = await f.request("config");
    expect(response.status).toBe(200); expect(await response.json()).toEqual(state);
    expect(response.headers.get("x-nexus-session-id")).toBe("s_target");
    expect(f.read).toHaveBeenCalledWith({ agentId: "a_target", sessionId: "s_target" }, expect.objectContaining({ agentId: "a_owner" }), expect.any(AbortSignal));
    expect(f.call).not.toHaveBeenCalled(); expect(f.submit).not.toHaveBeenCalled();
  });
  it("projects model selectors but retains all generic options and native configured evidence", async () => {
    const f = await fixture(); const response = await f.request("models");
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ binding: state.binding, revision: 1, configOptions: options, availability: "available",
      selectors: [options[0]], configured: [{ configId: "provider-model", value: "m/a" }] });
    expect(f.call).not.toHaveBeenCalled();
  });
  it("keeps an unverified native model picker unavailable without stripping generic state", async () => {
    const f = await fixture();
    f.read.mockResolvedValue({ ...state, reason: "native_model_configuration_unverified" });
    const response = await f.request("models");
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({
      availability: "unavailable", reason: "native_model_configuration_unverified",
      configOptions: options, selectors: [options[0]],
      configured: [{ configId: "provider-model", value: "m/a" }], methods: state.methods,
    });
    expect(f.call).not.toHaveBeenCalled();
    const params = { sessionId: "s_target", configId: "reasoning", value: "low" };
    const control = await f.request("acp", { jsonrpc: "2.0", id: 1, method: "session/set_config_option", params });
    expect(control.status).toBe(200);
    expect(f.call).toHaveBeenCalledWith({ agentId: "a_target", sessionId: "s_target" },
      "session/set_config_option", params, expect.anything(), expect.any(AbortSignal));
    expect(f.submit).not.toHaveBeenCalled();
  });
  it.each([
    ["claude.transcript", "responseReported", "claude.transcript.assistant", "claude-sonnet"],
    ["codex.appserver", "configured", "codex.appserver.thread", "gpt-astra"],
  ])("reports the exact headed %s observation and preserves its meaning", async (backend, kind, source, modelId) => {
    const f = await fixture();
    f.read.mockResolvedValue({ ...state, backend: "headed", session: null, methods: [] });
    const observation = { source, modelId, observedAt: 1234, nativeSessionId: "root" };
    const unknown = { status: "unknown", capability: "unverified" };
    const report = { backend, observerActive: true, reportRevision: 4, configured: unknown,
      turnSelected: unknown, responseReported: unknown, [kind]: { status: "observed", capability: "supported", observation } };
    expect((await (await f.request("models")).json()).reportedActive).toBeNull();
    await f.db.execute({ sql: "UPDATE core_shared_runtime_status_v1 SET model_report_revision=4, model_report_json=? WHERE runtime_id='r_target'",
      args: [JSON.stringify(report)] });
    expect((await (await f.request("models")).json()).reportedActive).toEqual({ kind, ...observation });
    f.read.mockResolvedValue({ ...state, backend: "headed", nativeSessionId: "other-root", session: null });
    expect((await (await f.request("models")).json()).reportedActive).toBeNull();
    f.read.mockResolvedValue({ ...state, backend: "headed", nativeSessionId: "root", session: null });
    await f.db.execute({ sql: "UPDATE core_shared_runtime_status_v1 SET model_report_json=? WHERE runtime_id='r_target'",
      args: [JSON.stringify({ ...report, observerActive: false })] });
    expect((await (await f.request("models")).json()).reportedActive).toBeNull();
    f.read.mockResolvedValue({ ...state, backend: "headed", binding: { ...state.binding, runtimeId: "r_other" } });
    const mismatch = await f.request("models");
    expect(mismatch.status).toBe(502);
    expect(await mismatch.text()).not.toContain("r_other");
  });
  it("offers the headed catalog with its native method, source and alias metadata", async () => {
    const f = await fixture();
    const methods = ["_nexus/session/queue_model_switch"];
    const modelCatalog = {
      source: "claude.cli.initialize",
      effortAvailability: "available",
      options: [{
        modelId: "opus",
        name: "Opus 4.6",
        description: "Most capable model",
        resolvedModelId: "claude-opus-4-6",
        alias: true,
        efforts: ["low", "medium", "high", "xhigh", "max"],
        effortAvailability: "available",
      }],
    };
    f.read.mockResolvedValue({ ...state, backend: "headed", session: null, methods, modelCatalog });
    expect(await (await f.request("models")).json()).toMatchObject({
      availability: "available", effortAvailability: "available", reason: null, modelCatalog, methods, configured: [], reportedActive: null,
    });
  });
  it("preserves a headed picker when the stored model observation is corrupt", async () => {
    const f = await fixture();
    const methods = ["_nexus/session/queue_model_switch"];
    const modelCatalog = {
      source: "claude.cli.initialize",
      effortAvailability: "available",
      options: [{
        modelId: "opus",
        name: "Opus 4.6",
        resolvedModelId: "claude-opus-4-6",
        alias: true,
        efforts: ["low", "medium", "high"],
        effortAvailability: "available",
      }],
    };
    f.read.mockResolvedValue({ ...state, backend: "headed", session: null, modelCatalog, methods });
    await f.db.execute("UPDATE core_shared_runtime_status_v1 SET model_report_revision=1, model_report_json='{'");
    const response = await f.request("models");
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ availability: "available", effortAvailability: "available", modelCatalog, methods,
      reportedActive: null, reportedActiveReason: "invalid_stored_model_report" });
  });
  it("keeps native thread settings visible when the headed catalog is unavailable", async () => {
    const f = await fixture();
    const reportedActive = { kind: "configured", modelId: "gpt-astra", effort: "high", source: "codex.appserver.thread", observedAt: 1234 };
    f.read.mockResolvedValue({ ...state, backend: "headed", session: null, methods: [], reason: "model_list_unavailable", reportedActive });
    expect(await (await f.request("models")).json()).toMatchObject({ availability: "unavailable", reason: "model_list_unavailable", reportedActive });
  });
  it("routes a headed choice as one configuration call and reads its separate delivery facts", async () => {
    const f = await fixture();
    const method = "_nexus/session/queue_model_switch";
    const params = switchRequest.params;
    const requested = { modelId: "gpt-astra", effort: "high", observedAt: 42 };
    const modelSwitch = { requested, sent: null, confirmed: null, rejected: null };
    f.call.mockResolvedValue({ modelSwitch });
    const response = await f.request("acp", switchRequest);
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ jsonrpc: "2.0", id: 5, result: { modelSwitch } });
    expect(f.call).toHaveBeenCalledWith({ agentId: "a_target", sessionId: "s_target" }, method, params,
      expect.objectContaining({ agentId: "a_owner" }), expect.any(AbortSignal));
    f.read.mockResolvedValue({ ...state, backend: "headed", session: null, methods: [method], modelSwitch });
    expect(await (await f.request("models")).json()).toMatchObject({ modelSwitch, reportedActive: null });
    expect(f.call).toHaveBeenCalledTimes(1);
    expect(f.submit).not.toHaveBeenCalled();
  });
  it("denies headed model control with read scope, foreign ownership or unresolved ownership", async () => {
    const f = await fixture();
    const body = { jsonrpc: "2.0", id: 5, method: "_nexus/session/queue_model_switch", params: { sessionId: "s_target", modelId: "opus" } };
    expect((await f.request("acp", body, await f.token(["agent:read"]))).status).toBe(403);
    const foreign = await f.token(["agent:configure"], "a_foreign");
    expect((await f.request("acp", body, foreign)).status).toBe(403);
    await f.db.execute("UPDATE identities_metadata_v1 SET metadata_json='{}'");
    expect((await f.request("acp", body, foreign)).status).toBe(403);
    expect(f.call).not.toHaveBeenCalled();
  });
  it("admits only a bound model id and optional effort to the native switch", async () => {
    const f = await fixture();
    const method = "_nexus/session/queue_model_switch";
    for (const params of [{ modelId: " " }, { modelId: "opus\n/exit" }, { modelId: "opus", effort: 1 },
      { modelId: "opus", extra: "secret" }, { modelId: "opus", effort: "" }]) {
      const response = await f.request("acp", { jsonrpc: "2.0", id: 5, method, params: { sessionId: "s_target", ...params } });
      expect(await response.json()).toMatchObject({ error: { code: -32602 } });
    }
    expect(f.call).not.toHaveBeenCalled();
  });
  it("uses ACP request/result envelopes and the exact original config ID/value", async () => {
    const f = await fixture(); const params = { sessionId: "s_target", configId: "provider-model", value: "m/b", _meta: { caller: true } };
    const response = await f.request("acp", { jsonrpc: "2.0", id: "choice-1", method: "session/set_config_option", params });
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ jsonrpc: "2.0", id: "choice-1", result: await f.call.mock.results[0]!.value });
    expect(f.call).toHaveBeenCalledTimes(1);
    expect(f.call).toHaveBeenCalledWith({ agentId: "a_target", sessionId: "s_target" }, "session/set_config_option", params, expect.objectContaining({ agentId: "a_owner" }), expect.any(AbortSignal));
    expect(f.submit).not.toHaveBeenCalled();
  });
  it("read authority never permits setters, even for an Admin-tier token", async () => {
    const f = await fixture(); const access = await f.token(["agent:read"]);
    const response = await f.request("acp", { jsonrpc: "2.0", id: 2, method: "session/set_config_option", params: { sessionId: "s_target", configId: "provider-model", value: "m/b" } }, access);
    expect(response.status).toBe(403); expect(f.read).not.toHaveBeenCalled(); expect(f.call).not.toHaveBeenCalled();
  });
  it("denies missing/foreign scope and exact bindings without native calls or headers", async () => {
    const f = await fixture();
    for (const [suffix, access, code] of [
      ["config?agentId=a_target", undefined, 401],
      ["config?agentId=a_target", await f.token(["message:read"]), 403],
      ["config?agentId=a_target", await f.token(["agent:read"], "a_foreign"), 403],
      ["config", await f.token(), 400],
      ["config?agentId=a_wrong", await f.token(), 404],
      ["config?agentId=a_target&agentId=a_target", await f.token(), 400],
    ] as const) {
      const r = await f.dispatch(new Request(`http://localhost/api/v1/sessions/s_target/${suffix}`, { headers: access ? { authorization: `Bearer ${access}` } : {} }));
      expect(r.status).toBe(code); expect(r.headers.get("x-nexus-agent-id")).toBeNull();
    }
    expect(f.read).not.toHaveBeenCalled(); expect(f.call).not.toHaveBeenCalled();
  });
  it("rejects wrong-session/invalid requests and unknown methods before any native call", async () => {
    const f = await fixture();
    for (const [body, code] of [
      [{ jsonrpc: "2.0", id: 1, method: "session/set_config_option", params: { sessionId: "s_wrong", configId: "m", value: "v" } }, -32602],
      [{ jsonrpc: "2.0", id: 1, method: "session/prompt", params: { sessionId: "s_target", prompt: [] } }, -32601],
      [{ jsonrpc: "2.0", id: 1, method: "session/set_config_option", params: { sessionId: "s_target", value: "v" } }, -32602],
      [{ jsonrpc: "1.0", id: 1, method: "session/cancel", params: {} }, -32600],
    ] as const) {
      const r = await f.request("acp", body); expect(await r.json()).toMatchObject({ jsonrpc: "2.0", error: { code } });
    }
    expect(f.call).not.toHaveBeenCalled();
  });
  it("returns explicit unsupported headed state and never creates an ACP process", async () => {
    const f = await fixture(); f.read.mockResolvedValueOnce({ ...state, backend: "headed", initialize: null, session: null, methods: [] });
    const r = await f.request("config"); expect(await r.json()).toMatchObject({ backend: "headed", methods: [], session: null });
    f.call.mockRejectedValueOnce(new DaemonIpcError("not supported", -32601));
    const setter = await f.request("acp", { jsonrpc: "2.0", id: 3, method: "session/set_config_option", params: { sessionId: "s_target", configId: "model", value: "m" } });
    expect(await setter.json()).toEqual({ jsonrpc: "2.0", id: 3, error: { code: -32601, message: "not supported" } });
    expect(f.submit).not.toHaveBeenCalled();
  });
  it("never retries a native setter after an uncertain transport error", async () => {
    const f = await fixture(); f.call.mockRejectedValueOnce(new DaemonIpcError("private socket detail"));
    const r = await f.request("acp", { jsonrpc: "2.0", id: 4, method: "session/set_config_option", params: { sessionId: "s_target", configId: "provider-model", value: "m/b" } });
    expect(r.status).toBe(503); expect(await r.text()).not.toContain("private socket detail"); expect(f.call).toHaveBeenCalledTimes(1);
  });
  it("validates daemon state binding instead of exposing a different runtime session", async () => {
    const f = await fixture(); f.read.mockResolvedValueOnce({ ...state, binding: { ...state.binding, agentId: "a_other" } });
    const r = await f.request("config"); expect(r.status).toBe(502); expect(await r.text()).not.toContain("a_other");
  });
  it("supports a cancel notification without an invented acknowledgement result", async () => {
    const f = await fixture(); f.call.mockResolvedValueOnce({} as any);
    const r = await f.request("acp", { jsonrpc: "2.0", method: "session/cancel", params: { sessionId: "s_target" } });
    expect(r.status).toBe(204); expect(await r.text()).toBe(""); expect(f.call).toHaveBeenCalledTimes(1);
  });
  it("advertises only bound configuration methods, not unsupported full ACP sessions", async () => {
    const f = await fixture(); const access = await f.token(["agent:read"]);
    const response = await f.request("acp", { jsonrpc: "2.0", id: 0, method: "initialize", params: { protocolVersion: 1, clientCapabilities: {} } }, access);
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ jsonrpc: "2.0", id: 0, result: { protocolVersion: 1, agentCapabilities: {},
      _meta: { nexus: { configOnly: true, methods: ["initialize", "_nexus/session/state", "session/set_config_option", "session/cancel"], nativeAgentCapabilities: { loadSession: true } } } } });
    const capabilities = await f.dispatch(new Request("http://localhost/api/v1/capabilities", { headers: { authorization: `Bearer ${await f.token(["message:read"])}` } }));
    const body = await capabilities.json();
    expect(body.protocol.surfaces.acpSessionConfig.configOnly).toBe(true);
    expect(body.protocol.surfaces.acpSessionChannel).toMatchObject({ transport: "custom-websocket", replay: false, controllerOnly: true,
      path: "/api/v1/agents/{agentId}/acp", bindingQuery: "expectedSessionId" });
    expect(body.routes).toContainEqual(expect.objectContaining({ method: "GET", path: "/api/v1/agents/{agentId}/acp", transport: "custom-websocket", status: 101 }));
    expect(body.routes).toContainEqual(expect.objectContaining({ method: "GET", path: "/api/v1/sessions/{sessionId}/config", read: "agent.acp.state" }));
    expect(body.routes).toContainEqual(expect.objectContaining({ method: "POST", path: "/api/v1/sessions/{sessionId}/acp",
      commands: expect.arrayContaining(["_nexus/session/queue_model_switch"]) }));

    expect(f.call).not.toHaveBeenCalled();
  });
  it("validates explicit denied credentials before local operator fallback on ACP routes", async () => {
    const f = await fixture(); const dispatch = makeDispatch({ db: async () => f.db, canonicalDb: () => f.db, authMode: "local", sessionAcp: { state: f.read, call: f.call } });
    for (const headers of [{ cookie: "nexus_human=invalid" }, { authorization: "not-a-bearer" }] as Record<string, string>[]) {
      const response = await dispatch(new Request("http://localhost/api/v1/sessions/s_target/config?agentId=a_target", { headers }));
      expect(response.status).toBe(401); expect(response.headers.get("x-nexus-agent-id")).toBeNull();
    }
    expect(f.read).not.toHaveBeenCalled();
  });
  it("viewer delegation can read but cannot select a model", async () => {
    const f = await fixture();
    await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json = '{"ownerAgentId":"a_owner","accessGrants":[{"principalAgentId":"a_viewer","principalName":"viewer","principalProject":"default","role":"viewer"}]}' WHERE agent_id='a_target'`);
    const access = await f.token(["agent:read", "agent:configure"], "a_viewer");
    expect((await f.request("config", undefined, access)).status).toBe(200);
    const change = await f.request("acp", { jsonrpc: "2.0", id: 2, method: "session/set_config_option", params: { sessionId: "s_target", configId: "provider-model", value: "m/b" } }, access);
    expect(change.status).toBe(403); expect(f.call).not.toHaveBeenCalled();
  });
  it("forwards session/fork, _nexus/session/fork, and _nexus/session/rewind with historyCapabilities", async () => {
    const f = await fixture();
    const caps = { canFork: true, canRewind: true, restoresFiles: false, granularity: "turn", rewindInPlace: false };
    f.read.mockResolvedValueOnce({ ...state, historyCapabilities: caps, methods: [...state.methods, "session/fork", "_nexus/session/fork", "_nexus/session/rewind"] });
    const modelsRes = await f.request("models");
    expect(modelsRes.status).toBe(200);
    expect(await modelsRes.json()).toMatchObject({ historyCapabilities: caps });

    for (const method of ["session/fork", "_nexus/session/fork", "_nexus/session/rewind"] as const) {
      f.call.mockResolvedValueOnce({ sessionId: "s_forked", parentSessionId: "s_target", forkKind: method.endsWith("rewind") ? "rewind" : "fork", originalPreserved: true, inPlace: false });
      const res = await f.request("acp", { jsonrpc: "2.0", id: 9, method, params: { sessionId: "s_target", messageId: "m_1", messageOrdinal: 1 } });
      expect(res.status).toBe(200);
      expect(await res.json()).toMatchObject({ jsonrpc: "2.0", id: 9, result: { sessionId: "s_forked", parentSessionId: "s_target", originalPreserved: true } });
    }
    expect(f.call).toHaveBeenCalledTimes(3);
  });
  it("forwards backgroundCapabilities and background_task/list/foreground/stop with read-only list access", async () => {
    const f = await fixture();
    const bgCaps = {
      canBackground: true,
      canList: true,
      canForeground: false,
      canStop: false,
      foregroundReason: "Claude Code headed TUI has no programmatic foreground control",
      stopReason: "Claude Code headed TUI has no programmatic stop-by-task-id control",
    };
    f.read.mockResolvedValueOnce({
      ...state,
      backgroundCapabilities: bgCaps,
      methods: [...state.methods, "_nexus/session/background_task", "_nexus/session/background_tasks/list"],
    });
    const modelsRes = await f.request("models");
    expect(modelsRes.status).toBe(200);
    expect(await modelsRes.json()).toMatchObject({ backgroundCapabilities: bgCaps });

    // Background active task with optional toolCallId
    f.call.mockResolvedValueOnce({ outcome: "sent" });
    const bgRes = await f.request("acp", {
      jsonrpc: "2.0",
      id: 11,
      method: "_nexus/session/background_task",
      params: { sessionId: "s_target", toolCallId: "tc_1" },
    });
    expect(bgRes.status).toBe(200);
    expect(await bgRes.json()).toMatchObject({ jsonrpc: "2.0", id: 11, result: { outcome: "sent" } });

    // Invalid empty toolCallId rejected cleanly at parse boundary
    const badBg = await f.request("acp", {
      jsonrpc: "2.0",
      id: 12,
      method: "_nexus/session/background_task",
      params: { sessionId: "s_target", toolCallId: "  " },
    });
    expect(badBg.status).toBe(400);

    // Foreground/stop require non-empty taskId
    for (const method of ["_nexus/session/background_tasks/foreground", "_nexus/session/background_tasks/stop"] as const) {
      const bad = await f.request("acp", { jsonrpc: "2.0", id: 13, method, params: { sessionId: "s_target" } });
      expect(bad.status).toBe(400);
    }

    // Viewer delegation can call read-only _nexus/session/background_tasks/list
    await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json = '{"ownerAgentId":"a_owner","accessGrants":[{"principalAgentId":"a_viewer","principalName":"viewer","principalProject":"default","role":"viewer"}]}' WHERE agent_id='a_target'`);
    const viewerToken = await f.token(["agent:read"], "a_viewer");
    f.call.mockResolvedValueOnce({ tasks: [{ id: "bg-1", who: "Bash", kind: "background_process", startedAt: 1000, live: true }], capabilities: bgCaps });
    const listRes = await f.request("acp", {
      jsonrpc: "2.0",
      id: 14,
      method: "_nexus/session/background_tasks/list",
      params: { sessionId: "s_target" },
    }, viewerToken);
    expect(listRes.status).toBe(200);
    expect(await listRes.json()).toMatchObject({
      jsonrpc: "2.0",
      id: 14,
      result: { tasks: [{ id: "bg-1", live: true }], capabilities: bgCaps },
    });

    // Viewer cannot invoke write background_task
    const viewerWrite = await f.request("acp", {
      jsonrpc: "2.0",
      id: 15,
      method: "_nexus/session/background_task",
      params: { sessionId: "s_target" },
    }, viewerToken);
    expect(viewerWrite.status).toBe(403);
    expect(f.call).toHaveBeenCalledTimes(2);
  });
});
