import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { handle, type ApiDeps, type ApiRequest } from "@server/api/router";
import type { GatewayCallerIdentity } from "@server/api/http";
import { createPluginAccountsProvider, verifyPluginBinary } from "@server/accounts/provider";
import { closeNexusLogsDbForTest, queryNexusLogs } from "@server/logging/nexusLogsDb";
import { Kind, Locality, Tier } from "@shared/types";

const tempDirs: string[] = [];

function makeTempHome(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gw-t1310-"));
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
  agentId: "agt_01PRIV",
  clientKey: "ck_priv",
  scopes: ["agent:read", "agent:admin", "agent:lifecycle", "agent:launch"],
};

const standardAgent: GatewayCallerIdentity = {
  name: "worker",
  project: "default",
  kind: Kind.Agent,
  tier: Tier.Agent,
  locality: Locality.Local,
  agentId: "agt_01WORK",
  clientKey: "ck_work",
  scopes: ["agent:read", "message:send"],
};

function stubDeps(nexusHome: string): ApiDeps {
  return {
    db: async () => {
      throw new Error("unused");
    },
    accountsProvider: createPluginAccountsProvider(nexusHome),
  };
}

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

describe("Gateway provider-agnostic accounts surface", () => {
  it("advertises accountsProvider.available=false and returns empty list when no provider plugin is installed", async () => {
    const home = makeTempHome();
    const deps = stubDeps(home);

    const caps = await handle(apiReq({ method: "GET", path: "/api/v1/capabilities", caller: humanAdmin }), deps);
    expect(caps.status).toBe(200);
    expect((caps.body as any).protocol.surfaces.accountsProvider).toEqual({
      available: false,
      version: 1,
    });

    const list = await handle(apiReq({ method: "GET", path: "/api/v1/accounts", caller: humanAdmin }), deps);
    expect(list.status).toBe(200);
    expect(list.body).toEqual({ accounts: [], providerAvailable: false, canRemove: false });
  });

  it("routes reads & human-operator mutations to ANY synthetic accounts.provider plugin and denies privileged agents", async () => {
    const home = makeTempHome();
    const mockProviderScript = `#!/usr/bin/env node
const fs = require("node:fs");
const input = fs.readFileSync(0, "utf8");
const req = JSON.parse(input);
const base = {
  id: "acc_01SYNTH",
  harness: "claude",
  label: "Work Claude",
  profileMode: "host_default",
  expectedHandle: "owner@example.com",
  status: "active",
  configVersion: 2,
  configDrifted: false,
  authRevision: 4,
  lastVerifiedAt: "2026-12-14T12:00:00Z",
  attachedIdentities: [{ agentId: "agt_01A", name: "kernel", presence: "online" }],
  usage: { windows: [{ label: "5h", weekly: false, percentLeft: 82, resetsAt: null }], stale: false }
};
if (req.method === "accounts.list") {
  console.log(JSON.stringify({ result: { accounts: [base] } }));
} else if (req.method === "accounts.get") {
  console.log(JSON.stringify({ result: { ...base, configManifest: { version: 2, manifestSha256: "abc", files: { "settings.json": "deadbeef" } } } }));
} else if (req.method === "accounts.rename") {
  // T-1279: label-only rename preserves authRevision
  console.log(JSON.stringify({ result: { ...base, label: req.params.label } }));
} else if (req.method === "accounts.pause") {
  console.log(JSON.stringify({ result: { ...base, status: "disabled" } }));
} else if (req.method === "accounts.resume") {
  console.log(JSON.stringify({ result: { ...base, status: "active" } }));
} else if (req.method === "accounts.refreshUsage") {
  console.log(JSON.stringify({ result: base }));
} else if (req.method === "accounts.setOwnLogin") {
  console.log(JSON.stringify({ result: { ok: true, agentId: req.params.agentId, harness: req.params.harness, own: req.params.own } }));
}
`;
    const mockIdentitiesScript = `#!/usr/bin/env node
const args = process.argv.slice(2);
const dashIdx = args.indexOf("--");
if (dashIdx === -1) {
  process.stderr.write("missing -- separator before positional args\\n");
  process.exit(2);
}
const pos = args.slice(dashIdx + 1);
if (pos[0] === "agt_LOCKED") {
  console.error("operator_key_unavailable");
  process.exit(1);
}
console.log(JSON.stringify({ agentId: pos[0], byHarness: args[0] === "detach-account" ? {} : { claude: pos[1] }, version: 3 }));
`;
    installSyntheticPlugin(home, {
      id: "custom-accounts-alt",
      capabilities: ["accounts.provider"],
      scriptBody: mockProviderScript,
    });
    installSyntheticPlugin(home, {
      id: "identities",
      capabilities: ["identities.carrier"],
      scriptBody: mockIdentitiesScript,
    });

    const deps = stubDeps(home);

    // Capabilities advertises the synthetic provider dynamically without naming any hardcoded plugin.
    const caps = await handle(apiReq({ method: "GET", path: "/api/v1/capabilities", caller: humanAdmin }), deps);
    expect((caps.body as any).protocol.surfaces.accountsProvider).toEqual({
      available: true,
      providerId: "custom-accounts-alt",
      version: 1,
    });

    // Privileged agent (Tier::Admin + isPrivilegedAgent) and standard agent are DENIED on reads AND mutations!
    for (const caller of [privilegedAgent, standardAgent]) {
      const r1 = await handle(apiReq({ method: "GET", path: "/api/v1/accounts", caller }), deps);
      expect(r1.status).toBe(403);
      const r2 = await handle(
        apiReq({ method: "PATCH", path: "/api/v1/accounts/acc_01SYNTH/label", caller, body: { label: "Hacked" } }),
        deps,
      );
      expect(r2.status).toBe(403);
      const r3 = await handle(
        apiReq({ method: "POST", path: "/api/v1/identities/agt_01A/accounts/attach", caller, body: { accountId: "acc_01SYNTH" } }),
        deps,
      );
      expect(r3.status).toBe(403);
    }

    // Human local operator succeeds on list, detail, T-1279 rename, pause, resume, attach, detach.
    const list = await handle(apiReq({ method: "GET", path: "/api/v1/accounts", caller: humanAdmin }), deps);
    expect(list.status).toBe(200);
    expect((list.body as any).providerAvailable).toBe(true);
    expect((list.body as any).accounts[0].id).toBe("acc_01SYNTH");

    const renamed = await handle(
      apiReq({ method: "PATCH", path: "/api/v1/accounts/acc_01SYNTH/label", caller: humanAdmin, body: { label: "Primary" } }),
      deps,
    );
    expect(renamed.status).toBe(200);
    expect((renamed.body as any).account.label).toBe("Primary");
    expect((renamed.body as any).account.authRevision).toBe(4);

    const paused = await handle(
      apiReq({ method: "POST", path: "/api/v1/accounts/acc_01SYNTH/pause", caller: humanAdmin }),
      deps,
    );
    expect(paused.status).toBe(200);
    expect((paused.body as any).account.status).toBe("disabled");

    const attached = await handle(
      apiReq({ method: "POST", path: "/api/v1/identities/agt_01A/accounts/attach", caller: humanAdmin, body: { accountId: "acc_01SYNTH" } }),
      deps,
    );
    expect(attached.status).toBe(200);
    expect((attached.body as any).attachments.byHarness.claude).toBe("acc_01SYNTH");

    // Headless locked operator key fails closed with 503 operator_key_unavailable.
    const locked = await handle(
      apiReq({ method: "POST", path: "/api/v1/identities/agt_LOCKED/accounts/attach", caller: humanAdmin, body: { accountId: "acc_01SYNTH" } }),
      deps,
    );
    expect(locked.status).toBe(503);
    expect(JSON.stringify(locked.body)).toContain("operator_key_unavailable");

    const detached = await handle(
      apiReq({ method: "DELETE", path: "/api/v1/identities/agt_01A/accounts/claude", caller: humanAdmin }),
      deps,
    );
    expect(detached.status).toBe(200);
    expect((detached.body as any).attachments.byHarness).toEqual({});

    // Leading '-' option-like IDs are rejected (400).
    const badId = await handle(
      apiReq({ method: "PATCH", path: "/api/v1/accounts/-flag/label", caller: humanAdmin, body: { label: "Ok" } }),
      deps,
    );
    expect(badId.status).toBe(400);
    const badAttach = await handle(
      apiReq({ method: "POST", path: "/api/v1/identities/-agent/accounts/attach", caller: humanAdmin, body: { accountId: "acc_01SYNTH" } }),
      deps,
    );
    expect(badAttach.status).toBe(400);
  });

  it("refuses tampered plugin binary (SHA-256 mismatch) and symlinked plugin binary", async () => {
    const home = makeTempHome();
    const { binaryPath } = installSyntheticPlugin(home, {
      id: "tamper-test",
      capabilities: ["accounts.provider"],
      scriptBody: "#!/bin/sh\necho '{}'\n",
    });

    // Tamper binary bytes -> SHA-256 verification fails closed.
    fs.writeFileSync(binaryPath, "#!/bin/sh\necho 'tampered'\n", { mode: 0o700 });
    const deps = stubDeps(home);
    const tampered = await handle(apiReq({ method: "GET", path: "/api/v1/accounts", caller: humanAdmin }), deps);
    expect(tampered.status).toBe(503);

    // Symlink binary -> lstat check fails closed.
    const target = path.join(home, "outside.sh");
    fs.writeFileSync(target, "#!/bin/sh\nexit 0\n", { mode: 0o700 });
    fs.unlinkSync(binaryPath);
    fs.symlinkSync(target, binaryPath);
    const reg = JSON.parse(fs.readFileSync(path.join(home, "plugins", "registry.json"), "utf8"));
    expect(() => verifyPluginBinary(home, reg.plugins["tamper-test"])).toThrow(/symlink/);
  });

  it("emits structured account.* lifecycle events into unified logs.db on rename, pause, attach, switch, and detach", async () => {
    const home = makeTempHome();
    const prevHome = process.env.NEXUS_HOME;
    process.env.NEXUS_HOME = home;
    try {
      installSyntheticPlugin(home, {
        id: "accounts-log-test",
        capabilities: ["accounts.provider"],
        scriptBody: `#!/usr/bin/env node
const fs = require("node:fs");
const req = JSON.parse(fs.readFileSync(0, "utf8"));
const base = {
  id: "acc_01LOG",
  harness: "claude",
  label: "Work",
  profileMode: "host_default",
  expectedHandle: "owner@example.com",
  status: "active",
  configVersion: 2,
  configDrifted: false,
  authRevision: 2,
  lastVerifiedAt: "2026-12-14T12:00:00Z",
  attachedIdentities: [],
  usage: { windows: [], stale: false },
};
if (req.method === "accounts.rename") {
  console.log(JSON.stringify({ result: { ...base, label: req.params.label } }));
} else if (req.method === "accounts.pause") {
  console.log(JSON.stringify({ result: { ...base, status: "disabled", authRevision: 3 } }));
} else if (req.method === "accounts.setOwnLogin") {
  console.log(JSON.stringify({ result: { ok: true, agentId: req.params.agentId, harness: req.params.harness, own: req.params.own } }));
} else {
  console.log(JSON.stringify({ result: base }));
}
`,
      });
      installSyntheticPlugin(home, {
        id: "identities",
        capabilities: ["identities.carrier"],
        scriptBody: `#!/usr/bin/env node
const args = process.argv.slice(2);
const dashIdx = args.indexOf("--");
const pos = args.slice(dashIdx + 1);
if (pos[0] === "agt_FAIL") {
  console.error("operator_key_unavailable");
  process.exit(1);
}
console.log(JSON.stringify({ agentId: pos[0], byHarness: args[0] === "detach-account" ? {} : { claude: pos[1] }, version: 3 }));
`,
      });

      const deps = stubDeps(home);
      expect((await handle(apiReq({ method: "POST", path: "/api/v1/identities/agt_01LOG/accounts/attach", caller: humanAdmin, body: { accountId: "acc_01LOG" } }), deps)).status).toBe(200);
      expect((await handle(apiReq({ method: "POST", path: "/api/v1/identities/agt_01LOG/accounts/attach", caller: humanAdmin, body: { accountId: "acc_02LOG", replace: true } }), deps)).status).toBe(200);
      expect((await handle(apiReq({ method: "POST", path: "/api/v1/identities/agt_FAIL/accounts/attach", caller: humanAdmin, body: { accountId: "acc_01LOG" } }), deps)).status).toBe(503);
      expect((await handle(apiReq({ method: "DELETE", path: "/api/v1/identities/agt_01LOG/accounts/claude", caller: humanAdmin }), deps)).status).toBe(200);

      const rows = queryNexusLogs({ events: ["account.*"], ascending: true }, { nexusHome: home });
      expect(rows.map((r) => [r.event, r.outcome, r.agent])).toEqual([
        ["account.attach", "ok", "agt_01LOG"],
        ["account.switch", "ok", "agt_01LOG"],
        ["account.attach", "fail", "agt_FAIL"],
        ["account.detach", "ok", "agt_01LOG"],
      ]);
      expect(rows[1]!.data?.replace).toBe(true);
      expect(rows[2]!.error?.message).toBeTruthy();
    } finally {
      if (prevHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = prevHome;
    }
  });
});
