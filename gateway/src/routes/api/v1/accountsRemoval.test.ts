import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";
import { handle, type ApiDeps, type ApiRequest } from "@server/api/router";
import type { GatewayCallerIdentity } from "@server/api/http";
import { createPluginAccountsProvider } from "@server/accounts/provider";
import { AccountLoginManager } from "@server/accounts/loginManager";
import { closeNexusLogsDbForTest, queryNexusLogs } from "@server/logging/nexusLogsDb";
import { gatewayChangeBus } from "@server/store/changeBus";
import { Kind, Locality, Tier } from "@shared/types";

const tempDirs: string[] = [];

function makeTempHome(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gw-acc-rm-"));
  fs.chmodSync(dir, 0o700);
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  closeNexusLogsDbForTest();
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

const humanAdmin: GatewayCallerIdentity = {
  name: "owner",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  locality: Locality.Local,
  scopes: ["admin:*"],
};

const privilegedAgent: GatewayCallerIdentity = {
  name: "priv-agent",
  project: "default",
  kind: Kind.Agent,
  tier: Tier.Admin,
  locality: Locality.Local,
  agentId: "agt_PRIV",
  clientKey: "ck_priv",
  scopes: ["agent:read", "agent:admin", "agent:lifecycle", "agent:launch"],
};

const standardAgent: GatewayCallerIdentity = {
  name: "worker",
  project: "default",
  kind: Kind.Agent,
  tier: Tier.Agent,
  locality: Locality.Local,
  agentId: "agt_WORK",
  clientKey: "ck_work",
  scopes: ["agent:read", "message:send"],
};

const pairedDevice: GatewayCallerIdentity = {
  name: "device",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  locality: Locality.External,
  scopes: ["admin:*"],
  devicePrincipal: {
    deviceId: "dev_1",
    sessionId: "sess_1",
    keyEpoch: 1,
    policyRevision: 1,
    grantRevision: 1,
    scopes: new Set(["read", "message", "operate"]),
    resources: { mode: "all" } as any,
    operateExpiresAt: null,
  },
};

function apiReq(
  init: Omit<ApiRequest, "query" | "headers"> & Partial<Pick<ApiRequest, "query" | "headers">>,
): ApiRequest {
  return { query: {}, headers: {}, ...init };
}

function installSyntheticPlugin(
  nexusHome: string,
  opts: { id: string; capabilities: string[]; scriptBody: string },
): { pluginDir: string; binaryPath: string } {
  const pluginsRoot = path.join(nexusHome, "plugins");
  const pluginDir = path.join(pluginsRoot, opts.id);
  const binDir = path.join(pluginDir, "bin");
  fs.mkdirSync(binDir, { recursive: true, mode: 0o700 });
  fs.chmodSync(pluginsRoot, 0o700);
  fs.chmodSync(pluginDir, 0o700);
  fs.chmodSync(binDir, 0o700);
  const relBin = `bin/mock-${opts.id}`;
  const binaryPath = path.join(pluginDir, relBin);
  fs.writeFileSync(binaryPath, opts.scriptBody, { mode: 0o700 });
  const digest = createHash("sha256").update(opts.scriptBody).digest("hex");

  const regPath = path.join(pluginsRoot, "registry.json");
  let existing: { schemaVersion: number; plugins: Record<string, unknown> } = {
    schemaVersion: 1,
    plugins: {},
  };
  if (fs.existsSync(regPath)) {
    existing = JSON.parse(fs.readFileSync(regPath, "utf8"));
  }
  existing.plugins[opts.id] = {
    id: opts.id,
    state: "enabled",
    stateDir: opts.id,
    installDir: pluginDir,
    installedAt: 1,
    updatedAt: 1,
    manifest: {
      schemaVersion: 1,
      id: opts.id,
      package: `synthetic-${opts.id}`,
      version: "0.1.0",
      binary: relBin,
      capabilities: opts.capabilities,
      files: { [relBin]: digest },
      providerProtocol: opts.capabilities.includes("accounts.provider")
        ? { accountsV1: { command: ["provider-rpc"] } }
        : undefined,
    },
  };
  fs.writeFileSync(regPath, JSON.stringify(existing, null, 2), { mode: 0o600 });
  return { pluginDir, binaryPath };
}

function makeDeps(
  nexusHome: string,
  extra: Partial<ApiDeps> = {},
): ApiDeps {
  return {
    db: async () => {
      throw new Error("unused");
    },
    accountsProvider: createPluginAccountsProvider(nexusHome),
    ...extra,
  };
}

function makeRpcScript(stateFile: string): string {
  return `#!/usr/bin/env node
const fs = require("node:fs");
const req = JSON.parse(fs.readFileSync(0, "utf8"));
const statePath = ${JSON.stringify(stateFile)};
const log = fs.existsSync(statePath) ? JSON.parse(fs.readFileSync(statePath, "utf8")) : { calls: [], ownLogin: {} };
log.calls.push({ method: req.method, params: req.params });

const save = () => fs.writeFileSync(statePath, JSON.stringify(log));
const failRpc = (code, message, extra = {}) => {
  save();
  console.log(JSON.stringify({ error: { code, message, ...extra } }));
  process.exit(1);
};

const base = {
  id: "acc_work",
  harness: "claude",
  label: "Work",
  profileMode: "isolated",
  expectedHandle: "work@example.com",
  status: "active",
  configVersion: 1,
  configDrifted: false,
  authRevision: 2,
  lastVerifiedAt: "2026-01-01T00:00:00Z",
  sameLoginAs: [{ id: "acc_dup", label: "Work Copy" }],
  attachedIdentities: [{ agentId: "agt_1", name: "alpha", presence: "online", running: true }],
  usage: { windows: [], stale: false },
};

if (req.method === "accounts.list") {
  save();
  console.log(JSON.stringify({ result: { accounts: [base], canRemove: true } }));
} else if (req.method === "accounts.removalPlan") {
  const id = req.params.id;
  if (id === "acc_missing") failRpc(404, "account not found");
  if (id === "acc_check_fail") failRpc(503, "could not verify attached agents");
  save();
  console.log(JSON.stringify({
    result: {
      removable: !req.params.signingIn,
      reason: req.params.signingIn ? "signing_in" : null,
      revision: "rev_1",
      agents: [{ agentId: "agt_raw", name: "agt_raw", running: false }],
      folderBytes: 4096,
      onlyCopyInFolder: false,
      sameLoginAs: [{ id: "acc_dup", label: "Work Copy" }],
    },
  }));
} else if (req.method === "accounts.remove") {
  const id = req.params.id;
  const agents = [{ agentId: "agt_1", name: "alpha", running: true }];
  if (id === "acc_agents") failRpc(409, "agents are still attached", { errorCode: "agents_attached", agents });
  if (id === "acc_running") failRpc(409, "agents are still running on this account", { errorCode: "agents_running", agents: [{ agentId: "agt_raw", name: "agt_raw" }] });
  if (id === "acc_own") failRpc(409, "cannot remove this computer's own account", { errorCode: "own_account" });
  if (id === "acc_only_copy") failRpc(409, "only copy of data lives in this folder", { errorCode: "only_copy_in_folder" });
  if (id === "acc_changed") failRpc(409, "account state changed", { errorCode: "changed" });
  if (id === "acc_signing_in" || req.params.signingIn) failRpc(409, "sign-in in progress", { errorCode: "signing_in" });
  if (id === "acc_check_fail") failRpc(503, "agent check unavailable");
  if (id === "acc_missing") failRpc(404, "account not found");
  save();
  console.log(JSON.stringify({
    result: { removed: true, folderRemoved: false, keptAt: "/secret/local/path/acc_work" },
  }));
} else if (req.method === "accounts.setOwnLogin") {
  log.ownLogin[req.params.agentId + ":" + req.params.harness] = req.params.own;
  save();
  console.log(JSON.stringify({
    result: { ok: true, agentId: req.params.agentId, harness: req.params.harness, own: req.params.own },
  }));
} else {
  failRpc(400, "unexpected method " + req.method);
}
`;
}

function makeIdentitiesScript(): string {
  return `#!/usr/bin/env node
const args = process.argv.slice(2);
const dashIdx = args.indexOf("--");
const pos = args.slice(dashIdx + 1);
if (args[0] === "detach-account" && pos[0] === "agt_none") {
  console.log(JSON.stringify({ error: { code: 404, message: "no attachment found" } }));
  process.exit(1);
}
if (args[0] === "detach-account" && pos[0] === "agt_locked") {
  console.error("operator_key_unavailable");
  process.exit(1);
}
const harnessFlagIdx = args.indexOf("--harness");
const byHarness = args[0] === "detach-account" ? {} : { claude: pos[1] };
if (args[0] === "detach-account" && harnessFlagIdx === -1) {
  process.exit(2);
}
console.log(JSON.stringify({ agentId: pos[0], byHarness, version: 4 }));
`;
}

function createFakeCanonicalDb(): () => Client {
  const client = {
    async execute(stmt: string | { sql: string; args?: unknown[] }) {
      const sql = typeof stmt === "string" ? stmt : stmt.sql;
      if (sql.includes("FROM identities_directory_v1")) {
        return { rows: [{ agent_id: "agt_raw", name: "resolved-alpha" }] };
      }
      if (sql.includes("FROM core_shared_runtime_status_v1")) {
        return { rows: [{ agent_id: "agt_raw", status: "online" }] };
      }
      return { rows: [] };
    },
  };
  return () => client as unknown as Client;
}

describe("Accounts removal and own-login routes", () => {
  it("reports canRemove and sameLoginAs on GET /api/v1/accounts, and canRemove=false when unsupported", async () => {
    const emptyHome = makeTempHome();
    const emptyList = await handle(
      apiReq({ method: "GET", path: "/api/v1/accounts", caller: humanAdmin }),
      makeDeps(emptyHome),
    );
    expect(emptyList.status).toBe(200);
    expect(emptyList.body).toEqual({ accounts: [], providerAvailable: false, canRemove: false });

    const home = makeTempHome();
    const stateFile = path.join(home, "state.json");
    installSyntheticPlugin(home, {
      id: "accounts-rm-test",
      capabilities: ["accounts.provider"],
      scriptBody: makeRpcScript(stateFile),
    });

    const list = await handle(
      apiReq({ method: "GET", path: "/api/v1/accounts", caller: humanAdmin }),
      makeDeps(home),
    );
    expect(list.status).toBe(200);
    expect((list.body as any).canRemove).toBe(true);
    expect((list.body as any).accounts[0].sameLoginAs).toEqual([
      { id: "acc_dup", label: "Work Copy" },
    ]);
    expect((list.body as any).accounts[0].attachedIdentities[0].running).toBe(true);
  });

  it("handles GET /api/v1/accounts/:id/removal with signingIn detection, enrichment, and auth checks", async () => {
    const home = makeTempHome();
    const stateFile = path.join(home, "state.json");
    installSyntheticPlugin(home, {
      id: "accounts-rm-test",
      capabilities: ["accounts.provider"],
      scriptBody: makeRpcScript(stateFile),
    });

    const loginManager = new AccountLoginManager();
    (loginManager as any).sessions.set("login_pending_1", {
      loginId: "login_pending_1",
      harness: "claude",
      mode: "browser",
      accountId: "acc_busy",
      created: false,
      initialAuthRevision: 1,
      state: "pending",
      expiresAtMs: Date.now() + 60_000,
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
      provider: createPluginAccountsProvider(home),
    });
    expect(loginManager.isSigningIn("acc_busy")).toBe(true);
    expect(loginManager.isSigningIn("acc_work")).toBe(false);

    const deps = makeDeps(home, {
      accountLoginManager: loginManager,
      canonicalDb: createFakeCanonicalDb(),
    });

    for (const caller of [privilegedAgent, standardAgent]) {
      const denied = await handle(
        apiReq({ method: "GET", path: "/api/v1/accounts/acc_work/removal", caller }),
        deps,
      );
      expect(denied.status).toBe(403);
    }

    const plan = await handle(
      apiReq({ method: "GET", path: "/api/v1/accounts/acc_work/removal", caller: humanAdmin }),
      deps,
    );
    expect(plan.status).toBe(200);
    expect(plan.body).toEqual({
      removable: true,
      reason: null,
      revision: "rev_1",
      agents: [{ agentId: "agt_raw", name: "resolved-alpha", running: true }],
      folderBytes: 4096,
      onlyCopyInFolder: false,
      sameLoginAs: [{ id: "acc_dup", label: "Work Copy" }],
    });

    const busyPlan = await handle(
      apiReq({ method: "GET", path: "/api/v1/accounts/acc_busy/removal", caller: humanAdmin }),
      deps,
    );
    expect(busyPlan.status).toBe(200);
    expect((busyPlan.body as any).removable).toBe(false);
    expect((busyPlan.body as any).reason).toBe("signing_in");
  });

  it("validates DELETE /api/v1/accounts/:id, enforces auth, succeeds, logs without path, and publishes account-roster", async () => {
    const home = makeTempHome();
    const prevHome = process.env.NEXUS_HOME;
    process.env.NEXUS_HOME = home;
    try {
      const stateFile = path.join(home, "state.json");
      installSyntheticPlugin(home, {
        id: "accounts-rm-test",
        capabilities: ["accounts.provider"],
        scriptBody: makeRpcScript(stateFile),
      });
      const deps = makeDeps(home);

      const missingRev = await handle(
        apiReq({ method: "DELETE", path: "/api/v1/accounts/acc_work", caller: humanAdmin, body: {} }),
        deps,
      );
      expect(missingRev.status).toBe(400);

      for (const caller of [privilegedAgent, standardAgent, pairedDevice]) {
        const denied = await handle(
          apiReq({
            method: "DELETE",
            path: "/api/v1/accounts/acc_work",
            caller,
            body: { revision: "rev_1" },
          }),
          deps,
        );
        expect(denied.status).toBe(403);
      }

      const published: number[] = [];
      const unsub = gatewayChangeBus.subscribe("account-roster", (rev) => {
        published.push(rev);
      });
      let res;
      try {
        res = await handle(
          apiReq({
            method: "DELETE",
            path: "/api/v1/accounts/acc_work",
            caller: humanAdmin,
            body: { revision: "rev_1" },
          }),
          deps,
        );
      } finally {
        unsub();
      }

      expect(res.status).toBe(200);
      expect(res.body).toEqual({
        removed: true,
        folderRemoved: false,
        keptAt: "/secret/local/path/acc_work",
      });
      expect(published.length).toBeGreaterThanOrEqual(1);

      const logs = queryNexusLogs({ events: ["account.remove"], ascending: true }, { nexusHome: home });
      expect(logs).toHaveLength(1);
      expect(logs[0]!.outcome).toBe("ok");
      expect(JSON.stringify(logs[0]!)).not.toContain("/secret/local/path/acc_work");
    } finally {
      if (prevHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = prevHome;
    }
  });

  it("maps all five 409 removal conflict codes plus 503 and 404 through createPluginAccountsProvider", async () => {
    const home = makeTempHome();
    const stateFile = path.join(home, "state.json");
    installSyntheticPlugin(home, {
      id: "accounts-rm-test",
      capabilities: ["accounts.provider"],
      scriptBody: makeRpcScript(stateFile),
    });
    const deps = makeDeps(home);

    const agentsConflict = await handle(
      apiReq({ method: "DELETE", path: "/api/v1/accounts/acc_agents", caller: humanAdmin, body: { revision: "rev_1" } }),
      deps,
    );
    expect(agentsConflict.status).toBe(409);
    expect(agentsConflict.body).toEqual({
      error: {
        code: "agents_attached",
        message: "agents are still attached",
        agents: [{ agentId: "agt_1", name: "alpha", running: true }],
      },
    });

    const runningConflict = await handle(
      apiReq({ method: "DELETE", path: "/api/v1/accounts/acc_running", caller: humanAdmin, body: { revision: "rev_1" } }),
      makeDeps(home, { canonicalDb: createFakeCanonicalDb() }),
    );
    expect(runningConflict.status).toBe(409);
    expect(runningConflict.body).toEqual({
      error: {
        code: "agents_running",
        message: "agents are still running on this account",
        agents: [{ agentId: "agt_raw", name: "resolved-alpha" }],
      },
    });

    for (const [id, code] of [
      ["acc_own", "own_account"],
      ["acc_only_copy", "only_copy_in_folder"],
      ["acc_changed", "changed"],
      ["acc_signing_in", "signing_in"],
    ] as const) {
      const res = await handle(
        apiReq({ method: "DELETE", path: `/api/v1/accounts/${id}`, caller: humanAdmin, body: { revision: "rev_1" } }),
        deps,
      );
      expect(res.status).toBe(409);
      expect((res.body as any).error.code).toBe(code);
      expect((res.body as any).error.agents).toBeUndefined();
    }

    const unavailable = await handle(
      apiReq({ method: "DELETE", path: "/api/v1/accounts/acc_check_fail", caller: humanAdmin, body: { revision: "rev_1" } }),
      deps,
    );
    expect(unavailable.status).toBe(503);

    const missing = await handle(
      apiReq({ method: "DELETE", path: "/api/v1/accounts/acc_missing", caller: humanAdmin, body: { revision: "rev_1" } }),
      deps,
    );
    expect(missing.status).toBe(404);
  });

  it("supports selecting own login, clearing it on re-attach, and setting it on detach", async () => {
    const home = makeTempHome();
    const stateFile = path.join(home, "state.json");
    installSyntheticPlugin(home, {
      id: "accounts-rm-test",
      capabilities: ["accounts.provider"],
      scriptBody: makeRpcScript(stateFile),
    });
    installSyntheticPlugin(home, {
      id: "identities",
      capabilities: ["identities.carrier"],
      scriptBody: makeIdentitiesScript(),
    });
    const deps = makeDeps(home);

    const published: number[] = [];
    const unsub = gatewayChangeBus.subscribe("account-roster", (rev) => published.push(rev));
    try {
      const ownRes = await handle(
        apiReq({
          method: "POST",
          path: "/api/v1/identities/agt_1/accounts/attach",
          caller: humanAdmin,
          body: { own: true, harness: "claude" },
        }),
        deps,
      );
      expect(ownRes.status).toBe(200);
      expect(ownRes.body).toEqual({
        attachments: { agentId: "agt_1", byHarness: {}, version: 4 },
        own: true,
        harness: "claude",
      });

      const tolerateMissing = await handle(
        apiReq({
          method: "POST",
          path: "/api/v1/identities/agt_none/accounts/attach",
          caller: humanAdmin,
          body: { own: true, harness: "codex" },
        }),
        deps,
      );
      expect(tolerateMissing.status).toBe(200);
      expect((tolerateMissing.body as any).own).toBe(true);

      const lockedErr = await handle(
        apiReq({
          method: "POST",
          path: "/api/v1/identities/agt_locked/accounts/attach",
          caller: humanAdmin,
          body: { own: true, harness: "claude" },
        }),
        deps,
      );
      expect(lockedErr.status).toBe(503);

      const missingHarness = await handle(
        apiReq({
          method: "POST",
          path: "/api/v1/identities/agt_unknown/accounts/attach",
          caller: humanAdmin,
          body: { own: true },
        }),
        deps,
      );
      expect(missingHarness.status).toBe(400);

      const reattach = await handle(
        apiReq({
          method: "POST",
          path: "/api/v1/identities/agt_1/accounts/attach",
          caller: humanAdmin,
          body: { accountId: "acc_work" },
        }),
        deps,
      );
      expect(reattach.status).toBe(200);

      const detachAgy = await handle(
        apiReq({
          method: "DELETE",
          path: "/api/v1/identities/agt_2/accounts/agy",
          caller: humanAdmin,
        }),
        deps,
      );
      expect(detachAgy.status).toBe(200);
    } finally {
      unsub();
    }

    expect(published.length).toBeGreaterThanOrEqual(4);
    const saved = JSON.parse(fs.readFileSync(stateFile, "utf8"));
    expect(saved.ownLogin["agt_1:claude"]).toBe(false);
    expect(saved.ownLogin["agt_none:codex"]).toBe(true);
    expect(saved.ownLogin["agt_2:antigravity"]).toBe(true);
  });
});
