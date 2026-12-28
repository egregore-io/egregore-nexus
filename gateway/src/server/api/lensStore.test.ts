import { beforeEach, describe, expect, it, vi } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { DaemonIpcError } from "@server/daemon/ipc";
import { checkDevicePrincipalApiRoute } from "../devices/auth";
import { isDevicePrincipalAllowedApiRoute } from "../remote/tunnelProtocol";
import type { ApiDeps, ApiRequest, DevicePrincipalScope, GatewayCallerIdentity } from "./http";

const callDaemonQueryMock = vi.fn();

vi.mock("@server/daemon/ipc", async () => {
  const actual = await vi.importActual<typeof import("@server/daemon/ipc")>("@server/daemon/ipc");
  return {
    ...actual,
    callDaemonQuery: (...args: unknown[]) => callDaemonQueryMock(...args),
  };
});

// Nexus keeps this store closed; these tests are about the code behind the closed ways in.
vi.mock("./lensStoreOpen", () => ({ LENS_STORE_OPEN: true }));

import { handle as routeApi } from "./router";

const pairedPhoneCaller: GatewayCallerIdentity = {
  name: "paired-phone",
  project: "default",
  kind: Kind.Human,
  locality: Locality.External,
  tier: Tier.Agent,
  devicePrincipal: {
    deviceId: "dev_phone_1",
    sessionId: "sess_phone_1",
    keyEpoch: 1,
    policyRevision: 1,
    grantRevision: 1,
    scopes: new Set(["read", "message", "operate"]),
    resources: {
      agentIds: [],
      threadIds: [],
      projectIds: [],
      operateActions: [],
      denyAgentIds: [],
      denyThreadIds: [],
    },
    operateExpiresAt: null,
  },
};

const localOpCaller: GatewayCallerIdentity = {
  name: "local-owner",
  project: "default",
  kind: Kind.Human,
  locality: Locality.Local,
  tier: Tier.Admin,
  credentialFacet: "local",
  sessionLocality: "local",
};

const baseDeps = {} as ApiDeps;

function req(
  method: string,
  path: string,
  opts: { body?: unknown; query?: Record<string, string>; caller?: GatewayCallerIdentity } = {},
): ApiRequest {
  return {
    method,
    path,
    headers: {},
    query: opts.query ?? {},
    body: opts.body,
    caller: opts.caller,
  };
}

describe("First-class routed Lens store Gateway API", () => {
  beforeEach(() => {
    callDaemonQueryMock.mockReset();
  });

  it.each([
    ["read", 200, 403],
    ["message", 200, 200],
    ["operate", 200, 200],
    [null, 403, 403],
  ] as const)("applies store permissions after device routing for scope %s", async (scope, read, write) => {
    const scopes = new Set<DevicePrincipalScope>(scope ? [scope] : []);
    const caller = { ...pairedPhoneCaller, devicePrincipal: { ...pairedPhoneCaller.devicePrincipal!, scopes } };
    callDaemonQueryMock.mockResolvedValue({});
    for (const [method, action, status] of [
      ["POST", "read", read],
      ["GET", "changes", read],
      ["POST", "batch", write],
    ] as const) {
      const path = "/api/v1/lens/store/" + action;
      expect(isDevicePrincipalAllowedApiRoute(method, path)).toBe(true);
      expect(checkDevicePrincipalApiRoute(caller, method, path)).toBeNull();
      const request = req(method, path, {
        caller,
        query: { subject: "s", afterSeq: "0" },
        body: action === "batch"
          ? { subject: "s", mutationId: "m1", expectedRevision: 1, operations: [] }
          : action === "read" ? { subject: "s", table: "comment_threads" } : undefined,
      });
      callDaemonQueryMock.mockClear();
      expect((await routeApi(request, baseDeps)).status).toBe(status);
      expect(callDaemonQueryMock).toHaveBeenCalledTimes(status === 200 ? 1 : 0);
    }
  });

  it.each([["GET", "read"], ["GET", "batch"], ["POST", "changes"], ["GET", "receipts/m1"]])(
    "keeps %s store/%s outside device routing", (method, action) => {
      const path = "/api/v1/lens/store/" + action;
      expect(isDevicePrincipalAllowedApiRoute(method, path)).toBe(false);
      expect(checkDevicePrincipalApiRoute(pairedPhoneCaller, method, path)?.status).toBe(403);
    },
  );

  it("forwards read, batch, receipt, and changes with verified caller principal", async () => {
    callDaemonQueryMock.mockResolvedValueOnce({
      rows: [{ id: "th_1" }],
      truncated: false,
      revision: 1,
      seq: 3,
      bootEpoch: "boot_1",
      elapsedMs: 1,
    });
    const readRes = await routeApi(
      req("POST", "/api/v1/lens/store/read", {
        caller: pairedPhoneCaller,
        body: { table: "comment_threads", subject: "file:README.md" },
      }),
      baseDeps,
    );
    expect(readRes.status).toBe(200);
    expect(callDaemonQueryMock).toHaveBeenLastCalledWith(
      "lens.store.read",
      { table: "comment_threads", subject: "file:README.md" },
      expect.objectContaining({
        principalId: "device:dev_phone_1",
        access: "device,read,message,operate",
      }),
    );

    callDaemonQueryMock.mockResolvedValueOnce({
      subject: "file:README.md",
      mutationId: "m_1",
      revision: 2,
      seq: 4,
      operationChanges: [1],
      queueWaitMs: 0,
      elapsedMs: 1,
      committedAtMs: 1000,
      bootEpoch: "boot_1",
    });
    const batchRes = await routeApi(
      req("POST", "/api/v1/lens/store/batch", {
        caller: localOpCaller,
        body: { subject: "file:README.md", mutationId: "m_1", expectedRevision: 1, operations: [] },
      }),
      baseDeps,
    );
    expect(batchRes.status).toBe(200);
    expect(callDaemonQueryMock).toHaveBeenLastCalledWith(
      "lens.store.batch",
      { subject: "file:README.md", mutationId: "m_1", expectedRevision: 1, operations: [] },
      expect.objectContaining({ locality: "local", tier: "admin" }),
    );

    callDaemonQueryMock.mockResolvedValueOnce({
      found: true,
      receipt: { mutationId: "m_1", revision: 2, seq: 4 },
      bootEpoch: "boot_1",
    });
    const rcptRes = await routeApi(
      req("GET", "/api/v1/lens/store/receipts/m_1", { caller: pairedPhoneCaller }),
      baseDeps,
    );
    expect(rcptRes.status).toBe(200);
    expect(callDaemonQueryMock).toHaveBeenLastCalledWith(
      "lens.store.receipt",
      { mutationId: "m_1" },
      expect.objectContaining({ principalId: "device:dev_phone_1" }),
    );

    callDaemonQueryMock.mockResolvedValueOnce({
      gap: false,
      events: [],
      nextSeq: 4,
      latestSeq: 4,
      currentRevision: 2,
      bootEpoch: "boot_1",
    });
    const chgRes = await routeApi(
      req("GET", "/api/v1/lens/store/changes", {
        caller: pairedPhoneCaller,
        query: { subject: "file:README.md", afterSeq: "4", waitMs: "5000", expectedBootEpoch: "boot_1" },
      }),
      baseDeps,
    );
    expect(chgRes.status).toBe(200);
    expect(callDaemonQueryMock).toHaveBeenLastCalledWith(
      "lens.store.changes",
      { subject: "file:README.md", afterSeq: 4, waitMs: 5000, expectedBootEpoch: "boot_1" },
      expect.objectContaining({ principalId: "device:dev_phone_1" }),
    );
  });

  it("maps stale_revision, duplicate_mutation_id receipt, and cross-caller forbidden to 409 / 403", async () => {
    callDaemonQueryMock.mockRejectedValueOnce(
      new DaemonIpcError("stale revision", -32012, {
        kind: "stale_revision",
        expected: 1,
        actual: 2,
      }),
    );
    const staleRes = await routeApi(
      req("POST", "/api/v1/lens/store/batch", {
        caller: pairedPhoneCaller,
        body: { subject: "s", mutationId: "m1", expectedRevision: 1, operations: [] },
      }),
      baseDeps,
    );
    expect(staleRes.status).toBe(409);

    callDaemonQueryMock.mockRejectedValueOnce(
      new DaemonIpcError("mutationId belongs to a different caller", -32015, { kind: "forbidden" }),
    );
    const forbRes = await routeApi(
      req("GET", "/api/v1/lens/store/receipts/m_other", { caller: pairedPhoneCaller }),
      baseDeps,
    );
    expect(forbRes.status).toBe(403);
  });

  it("rejects unauthenticated requests, untrusted agents, read-only paired device writes, and out-of-bounds waitMs", async () => {
    const unauth = await routeApi(
      req("POST", "/api/v1/lens/store/read", { body: { table: "comment_threads" } }),
      baseDeps,
    );
    expect(unauth.status).toBe(401);

    const agentCaller: GatewayCallerIdentity = {
      name: "worker-agent",
      project: "default",
      kind: Kind.Agent,
      locality: Locality.Local,
      tier: Tier.Agent,
      agentId: "a_worker_1",
    };
    const agentRead = await routeApi(
      req("POST", "/api/v1/lens/store/read", {
        caller: agentCaller,
        body: { table: "comment_threads" },
      }),
      baseDeps,
    );
    expect(agentRead.status).toBe(403);
    const agentBatch = await routeApi(
      req("POST", "/api/v1/lens/store/batch", {
        caller: agentCaller,
        body: { subject: "s", mutationId: "m_a", operations: [] },
      }),
      baseDeps,
    );
    expect(agentBatch.status).toBe(403);
    expect(callDaemonQueryMock).not.toHaveBeenCalled();

    const readOnlyPhone: GatewayCallerIdentity = {
      ...pairedPhoneCaller,
      devicePrincipal: {
        ...pairedPhoneCaller.devicePrincipal!,
        scopes: new Set(["read"]),
      },
    };
    const roBatch = await routeApi(
      req("POST", "/api/v1/lens/store/batch", {
        caller: readOnlyPhone,
        body: { subject: "s", mutationId: "m_ro", operations: [] },
      }),
      baseDeps,
    );
    expect(roBatch.status).toBe(403);
    expect(callDaemonQueryMock).not.toHaveBeenCalled();

    callDaemonQueryMock.mockResolvedValueOnce({
      rows: [],
      truncated: false,
      revision: 0,
      seq: 0,
      bootEpoch: "boot_1",
      elapsedMs: 1,
    });
    const roRead = await routeApi(
      req("POST", "/api/v1/lens/store/read", {
        caller: readOnlyPhone,
        body: { table: "comment_threads" },
      }),
      baseDeps,
    );
    expect(roRead.status).toBe(200);
    expect(callDaemonQueryMock).toHaveBeenLastCalledWith(
      "lens.store.read",
      { table: "comment_threads" },
      expect.objectContaining({
        principalId: "device:dev_phone_1",
        access: "device,read",
      }),
    );

    const badWait = await routeApi(
      req("GET", "/api/v1/lens/store/changes", {
        caller: pairedPhoneCaller,
        query: { waitMs: "30000" },
      }),
      baseDeps,
    );
    expect(badWait.status).toBe(400);
  });

  it("allows a verified local full_operator delegated system program and refuses plain, modified, or unverified system callers", async () => {
    const delegatedLensCaller: GatewayCallerIdentity = {
      name: "lens",
      project: "default",
      kind: Kind.System,
      locality: Locality.Local,
      tier: Tier.System,
      agentId: "a_sys_lens",
      sessionId: "s_sys_lens",
      runtimeId: "s_sys_lens",
      clientKey: "ck_sys_lens_1",
      access: "system:full_operator",
      delegationScope: "full_operator",
      contentChanged: false,
    };

    callDaemonQueryMock.mockResolvedValueOnce({
      subject: "file:README.md",
      mutationId: "m_lens_1",
      revision: 1,
      seq: 1,
      operationChanges: [1],
      queueWaitMs: 0,
      elapsedMs: 1,
      committedAtMs: 1000,
      bootEpoch: "boot_1",
    });
    const batchRes = await routeApi(
      req("POST", "/api/v1/lens/store/batch", {
        caller: delegatedLensCaller,
        body: { subject: "file:README.md", mutationId: "m_lens_1", operations: [] },
      }),
      baseDeps,
    );
    expect(batchRes.status).toBe(200);
    expect(callDaemonQueryMock).toHaveBeenLastCalledWith(
      "lens.store.batch",
      { subject: "file:README.md", mutationId: "m_lens_1", operations: [] },
      expect.objectContaining({
        agentId: "a_sys_lens",
        sessionId: "s_sys_lens",
        clientKey: "ck_sys_lens_1",
        kind: "system",
        tier: "system",
        locality: "local",
      }),
    );

    callDaemonQueryMock.mockResolvedValueOnce({
      rows: [],
      truncated: false,
      revision: 1,
      seq: 1,
      bootEpoch: "boot_1",
      elapsedMs: 1,
    });
    const readRes = await routeApi(
      req("POST", "/api/v1/lens/store/read", {
        caller: delegatedLensCaller,
        body: { table: "comment_threads", subject: "file:README.md" },
      }),
      baseDeps,
    );
    expect(readRes.status).toBe(200);

    callDaemonQueryMock.mockReset();

    const plainSystemCaller: GatewayCallerIdentity = {
      ...delegatedLensCaller,
      name: "plain-script",
      agentId: "a_sys_plain",
      access: undefined,
      delegationScope: null,
    };
    expect(
      (
        await routeApi(
          req("POST", "/api/v1/lens/store/read", {
            caller: plainSystemCaller,
            body: { table: "comment_threads" },
          }),
          baseDeps,
        )
      ).status,
    ).toBe(403);

    const modifiedProgramCaller: GatewayCallerIdentity = {
      ...delegatedLensCaller,
      contentChanged: true,
    };
    expect(
      (
        await routeApi(
          req("POST", "/api/v1/lens/store/batch", {
            caller: modifiedProgramCaller,
            body: { subject: "s", mutationId: "m_mod", operations: [] },
          }),
          baseDeps,
        )
      ).status,
    ).toBe(403);

    const pendingProofCaller: GatewayCallerIdentity = {
      ...delegatedLensCaller,
      pendingOperatorProof: { action: "human_send", sig: "unverified" },
    };
    expect(
      (
        await routeApi(
          req("POST", "/api/v1/lens/store/batch", {
            caller: pendingProofCaller,
            body: { subject: "s", mutationId: "m_pend", operations: [] },
          }),
          baseDeps,
        )
      ).status,
    ).toBe(403);

    const externalSystemCaller: GatewayCallerIdentity = {
      ...delegatedLensCaller,
      locality: Locality.External,
    };
    expect(
      (
        await routeApi(
          req("POST", "/api/v1/lens/store/read", {
            caller: externalSystemCaller,
            body: { table: "comment_threads" },
          }),
          baseDeps,
        )
      ).status,
    ).toBe(403);

    expect(callDaemonQueryMock).not.toHaveBeenCalled();
  });

  it("maps daemon IPC FORBIDDEN (-32015) to HTTP 403 and ref_counter_conflict (-32012) to HTTP 409", async () => {
    callDaemonQueryMock.mockRejectedValueOnce(
      new DaemonIpcError("forbidden write", -32015, { kind: "forbidden" }),
    );
    const forbiddenRes = await routeApi(
      req("POST", "/api/v1/lens/store/batch", {
        caller: localOpCaller,
        body: { subject: "s", mutationId: "m_forb", operations: [] },
      }),
      baseDeps,
    );
    expect(forbiddenRes.status).toBe(403);
    expect((forbiddenRes.body as { error?: { code?: string } }).error?.code).toBe("forbidden");

    callDaemonQueryMock.mockRejectedValueOnce(
      new DaemonIpcError("ref_counters compare mismatch", -32012, {
        kind: "ref_counter_conflict",
        operationIndex: 0,
        table: "ref_counters",
        cause: "compare_mismatch",
        actual: 0,
        min: 1,
      }),
    );
    const conflictRes = await routeApi(
      req("POST", "/api/v1/lens/store/batch", {
        caller: localOpCaller,
        body: { subject: "s", mutationId: "m_ref", operations: [] },
      }),
      baseDeps,
    );
    expect(conflictRes.status).toBe(409);
    expect((conflictRes.body as { error?: { code?: string } }).error?.code).toBe(
      "ref_counter_conflict",
    );
  });
});
