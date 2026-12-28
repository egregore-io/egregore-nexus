// @vitest-environment node
/**
 * T-1811: Operator-initiated vendor CLI account sign-in, registered-only harness discovery,
 * optional per-account/per-agent CLI proxy settings, and fail-closed security invariants.
 */
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { handle } from "@server/api/router";
import type { ApiDeps, ApiRequest, GatewayCallerIdentity } from "@server/api/http";
import { createPluginAccountsProvider, type AccountsProviderPort, type AccountView } from "@server/accounts/provider";
import {
  AccountLoginManager,
  buildScrubbedLoginEnv,
  extractDeviceCode,
  extractSafeSignInUrl,
  sanitizeLoginError,
  validateProxyUrl,
} from "@server/accounts/loginManager";

function req(
  method: string,
  reqPath: string,
  caller: GatewayCallerIdentity,
  body?: unknown,
): ApiRequest {
  return { method, path: reqPath, query: {}, headers: {}, caller, body };
}

const humanOperator: GatewayCallerIdentity = {
  principalId: "local:operator",
  name: "operator",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  locality: Locality.Local,
  scopes: ["admin:*"],
};

const humanReader: GatewayCallerIdentity = {
  principalId: "local:lens-reader",
  name: "operator",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Agent,
  locality: Locality.Local,
  scopes: ["accounts:read"],
};

const privilegedAgent: GatewayCallerIdentity = {
  principalId: "agent:agt_01PRIV",
  name: "priv-agent",
  project: "default",
  kind: Kind.Agent,
  tier: Tier.Admin,
  locality: Locality.Local,
  agentId: "agt_01PRIV",
  clientKey: "ck_priv",
  scopes: ["admin:*", "accounts:read"],
};

const standardAgent: GatewayCallerIdentity = {
  principalId: "agent:agt_01WORK",
  name: "work-agent",
  project: "default",
  kind: Kind.Agent,
  tier: Tier.Agent,
  locality: Locality.Local,
  agentId: "agt_01WORK",
  clientKey: "ck_work",
  scopes: ["agent:read", "message:send"],
};

const pairedPhoneDevice: GatewayCallerIdentity = {
  principalId: "device:dev_phone_1",
  name: "Owner Phone",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  locality: Locality.Local,
  scopes: ["admin:*", "accounts:read"],
  devicePrincipal: {
    deviceId: "dev_phone_1",
    sessionId: "dev_sess_1",
    keyEpoch: 1,
    grantRevision: 1,
    policyRevision: 1,
    operateExpiresAt: null,
    scopes: new Set(["read"]),
    resources: {
      agentIds: [],
      threadIds: [],
      projectIds: [],
      operateActions: [],
      denyAgentIds: [],
      denyThreadIds: [],
    },
  },
};

function makeExecutable(dir: string, name: string, body: string): string {
  const full = path.join(dir, name);
  fs.writeFileSync(full, body, { mode: 0o755 });
  return full;
}

function makeFakeProvider(initialAccounts: AccountView[] = []) {
  const accounts = new Map<string, AccountView>(initialAccounts.map((a) => [a.id, { ...a }]));
  let seq = 1;
  const homesDir = fs.mkdtempSync(path.join(os.tmpdir(), "t1811-fake-homes-"));
  const purgedIds: string[] = [];

  const provider: AccountsProviderPort = {
    capability: () => ({ available: true, providerId: "accounts", version: 1 }),
    async listAccounts() {
      return {
        accounts: [...accounts.values()].filter((a) => a.status !== "archived"),
        providerAvailable: true,
      };
    },
    async getAccount(id: string) {
      const acc = accounts.get(id);
      if (!acc) throw new Error(`account ${id} not found`);
      return { ...acc, configManifest: null };
    },
    async renameAccount(id: string, label: string) {
      const acc = accounts.get(id)!;
      acc.label = label;
      return { ...acc };
    },
    async pauseAccount(id: string) {
      const acc = accounts.get(id)!;
      acc.status = "disabled";
      return { ...acc };
    },
    async resumeAccount(id: string) {
      const acc = accounts.get(id)!;
      acc.status = "active";
      return { ...acc };
    },
    async refreshUsage(id: string) {
      return { ...accounts.get(id)! };
    },
    async attachIdentityAccount(agentId: string, accountId: string) {
      const acc = accounts.get(accountId)!;
      if (!acc.attachedIdentities.some((i) => i.agentId === agentId)) {
        acc.attachedIdentities.push({ agentId });
      }
      return { agentId, byHarness: { [acc.harness]: accountId }, version: 1 };
    },
    async detachIdentityAccount(agentId: string) {
      return { agentId, byHarness: {}, version: 2 };
    },
    async setAccountProxy(id: string, proxyUrl: string | null) {
      const acc = accounts.get(id)!;
      acc.proxyUrl = proxyUrl;
      return { ...acc };
    },
    getCliSubcommand() {
      return "accounts";
    },
    async prepareLogin(params) {
      if (params.accountId) {
        const existing = accounts.get(params.accountId)!;
        if (params.proxyUrl !== undefined) existing.proxyUrl = params.proxyUrl;
        const dir = path.join(homesDir, existing.id);
        fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
        const envOverrides: Record<string, string> =
          existing.harness === "claude"
            ? { CLAUDE_CONFIG_DIR: dir }
            : existing.harness === "codex"
              ? { CODEX_HOME: dir }
              : existing.harness === "antigravity"
                ? { HOME: dir }
                : {};
        return {
          account: { ...existing },
          created: false,
          profileMode: existing.profileMode,
          envOverrides,
          envUnset: ["ANTHROPIC_API_KEY", "OPENAI_API_KEY"],
          hostHome: homesDir,
        };
      }
      const id = `acc_TEST000${seq++}`;
      const dir = path.join(homesDir, id);
      fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
      const acc: AccountView = {
        id,
        harness: params.harness,
        label: params.label ?? `${params.harness} ${seq}`,
        profileMode: "isolated",
        expectedHandle: null,
        proxyUrl: params.proxyUrl ?? null,
        status: "pending_signin",
        signinHint: null,
        configVersion: 0,
        configDrifted: false,
        authRevision: 1,
        lastVerifiedAt: null,
        attachedIdentities: [],
        sameLoginAs: [],
        usage: { windows: [], stale: false },
      };
      accounts.set(id, acc);
      const envOverrides: Record<string, string> =
        params.harness === "claude"
          ? { CLAUDE_CONFIG_DIR: dir }
          : params.harness === "codex"
            ? { CODEX_HOME: dir }
            : params.harness === "antigravity"
              ? { HOME: dir }
              : {};
      return {
        account: { ...acc },
        created: true,
        profileMode: "isolated",
        envOverrides,
        envUnset: ["ANTHROPIC_API_KEY", "OPENAI_API_KEY"],
        hostHome: homesDir,
      };
    },
    async completeLogin(id: string) {
      const acc = accounts.get(id)!;
      acc.status = "active";
      acc.authRevision += 1;
      acc.expectedHandle =
        acc.expectedHandle ??
        (acc.harness === "codex"
          ? "codex2@example.com"
          : acc.harness === "antigravity"
            ? "agy2@example.com"
            : "claude2@example.com");
      acc.lastVerifiedAt = new Date().toISOString();
      return { ...acc };
    },
    async abortPendingLogin(id: string) {
      const acc = accounts.get(id);
      if (acc && acc.status === "pending_signin" && acc.profileMode === "isolated") {
        accounts.delete(id);
        purgedIds.push(id);
        return { purged: true };
      }
      return { purged: false };
    },
  };

  return {
    provider,
    accounts,
    homesDir,
    purgedIds,
    cleanup: () => fs.rmSync(homesDir, { recursive: true, force: true }),
  };
}

async function waitForState(
  deps: ApiDeps,
  loginId: string,
  expected: string,
  timeoutMs = 5000,
) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const r = await handle(
      req("GET", `/api/v1/accounts/login/${loginId}`, humanOperator),
      deps,
    );
    expect(r.status).toBe(200);
    const body = r.body as { state: string };
    if (body.state === expected) return r.body as Record<string, unknown>;
    await new Promise((res) => setTimeout(res, 50));
  }
  const last = await handle(
    req("GET", `/api/v1/accounts/login/${loginId}`, humanOperator),
    deps,
  );
  throw new Error(`timed out waiting for state=${expected}; got ${JSON.stringify(last.body)}`);
}

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop()!;
    await fn();
  }
});

describe("account sign-in, registered harnesses, and proxy settings", () => {
  it("sanitizes sign-in URLs, device codes, proxy URLs, and redacts secret error text", () => {
    expect(
      extractSafeSignInUrl("Visit https://claude.ai/oauth/authorize?code=true&state=abc123"),
    ).toBe("https://claude.ai/oauth/authorize?code=true&state=abc123");
    // Refuse credential-bearing URLs
    expect(
      extractSafeSignInUrl("https://example.com/auth?access_token=secret123"),
    ).toBeNull();
    expect(
      extractSafeSignInUrl("https://user:pass@example.com/auth"),
    ).toBeNull();
    expect(extractSafeSignInUrl("http://insecure.example.com/auth")).toBeNull();

    expect(
      extractDeviceCode("Enter this one-time code:\n  7615-T58A5\n"),
    ).toBe("7615-T58A5");

    // Codex 0.178+ wraps device URL and code in ANSI SGR color sequences even when piped.
    const ansiCodexOutput =
      "1. Open this link in your browser:\n" +
      "   \x1b[94mhttps://auth.openai.com/codex/device\x1b[0m\n" +
      "2. Enter this one-time code:\n" +
      "   \x1b[94mABCD-EFGHI\x1b[0m\n";
    expect(extractSafeSignInUrl(ansiCodexOutput)).toBe("https://auth.openai.com/codex/device");
    expect(extractDeviceCode(ansiCodexOutput)).toBe("ABCD-EFGHI");
    expect(
      extractDeviceCode("Open https://opencode.ai/console/device?user_code=WXYZ-9876 to authorize"),
    ).toBe("WXYZ-9876");
    expect(sanitizeLoginError("\x1b[31merror:\x1b[0m failed login")).toBe("error: failed login");

    expect(validateProxyUrl("http://192.0.2.5:8080")).toBe("http://192.0.2.5:8080");
    expect(validateProxyUrl("socks5://127.0.0.1:1080")).toBe("socks5://127.0.0.1:1080");
    expect(() => validateProxyUrl("http://user:pass@192.0.2.5:8080")).toThrow(/credentials/i);
    expect(() => validateProxyUrl("ftp://192.0.2.5:21")).toThrow(/scheme/i);

    const scrubbed = sanitizeLoginError(
      "auth error Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig123456 and sk-ant-api03-SUPERSECRET123",
    );
    expect(scrubbed).not.toContain("eyJhbGciOiJIUzI1NiJ9");
    expect(scrubbed).not.toContain("SUPERSECRET123");
    expect(scrubbed).toContain("[REDACTED]");
  });

  it("hides unregistered harnesses (e.g. unused Hermes) even when installed on disk", async () => {
    const binDir = fs.mkdtempSync(path.join(os.tmpdir(), "t1811-bins-"));
    cleanups.push(() => fs.rmSync(binDir, { recursive: true, force: true }));
    const claudeBin = makeExecutable(binDir, "claude", "#!/bin/sh\nexit 0\n");
    const codexBin = makeExecutable(binDir, "codex", "#!/bin/sh\nexit 0\n");
    const hermesBin = makeExecutable(binDir, "hermes", "#!/bin/sh\nexit 0\n");

    const env: NodeJS.ProcessEnv = {
      PATH: binDir,
      HOME: binDir,
      NEXUS_ACCOUNTS_CLAUDE_BIN: claudeBin,
      NEXUS_ACCOUNTS_CODEX_BIN: codexBin,
      NEXUS_ACCOUNTS_HERMES_BIN: hermesBin,
    };

    const fake = makeFakeProvider([
      {
        id: "acc_CLAUDE1",
        harness: "claude",
        label: "Claude",
        profileMode: "host_default",
        expectedHandle: "owner@example.com",
        status: "active",
        configVersion: 0,
        configDrifted: false,
        authRevision: 1,
        attachedIdentities: [],
        sameLoginAs: [],
        usage: { windows: [], stale: false },
      },
      {
        // Pending stub should NOT register Hermes!
        id: "acc_HERMES_STUB",
        harness: "hermes",
        label: "Hermes",
        profileMode: "host_default",
        expectedHandle: null,
        status: "pending_signin",
        configVersion: 0,
        configDrifted: false,
        authRevision: 1,
        attachedIdentities: [],
        sameLoginAs: [],
        usage: { windows: [], stale: false },
      },
    ]);
    cleanups.push(() => fake.cleanup());

    const deps: ApiDeps = {
      db: async () => {
        throw new Error("unused");
      },
      accountsProvider: fake.provider,
      loginHarnessEnv: env,
    };

    const res = await handle(
      req("GET", "/api/v1/accounts/login/harnesses", humanReader),
      deps,
    );
    expect(res.status).toBe(200);
    const harnesses = (res.body as { harnesses: Array<{ harness: string }> }).harnesses;
    expect(harnesses.map((h) => h.harness)).toEqual(["claude"]);

    // On a brand-new empty node (no active accounts, no runtimes), installed harnesses show up.
    const emptyFake = makeFakeProvider([]);
    cleanups.push(() => emptyFake.cleanup());
    const emptyRes = await handle(
      req("GET", "/api/v1/accounts/login/harnesses", humanReader),
      { ...deps, accountsProvider: emptyFake.provider },
    );
    expect(emptyRes.status).toBe(200);
    const emptyList = (emptyRes.body as { harnesses: Array<{ harness: string }> }).harnesses;
    expect(emptyList.map((h) => h.harness)).toEqual(["claude", "codex", "hermes"]);
  });

  it("drives headed browser login for Claude + agy, device_code for Codex + OpenCode, and terminal mode for Hermes", async () => {
    const binDir = fs.mkdtempSync(path.join(os.tmpdir(), "t1811-flows-"));
    cleanups.push(() => fs.rmSync(binDir, { recursive: true, force: true }));

    // Fake claude: calls $BROWSER with https URL, waits briefly for callback, exits 0.
    const claudeBin = makeExecutable(
      binDir,
      "claude",
      `#!/bin/sh
"$BROWSER" "https://claude.com/cai/oauth/authorize?client_id=test&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=xyz"
echo "Opening browser..."
sleep 0.25
exit 0
`,
    );

    // Fake codex: fails browser mode with port-1455 address in use -> triggers device_code fallback!
    const codexBin = makeExecutable(
      binDir,
      "codex",
      `#!/bin/sh
if [ "$2" = "--device-auth" ]; then
  echo "1. Open https://auth.openai.com/codex/device"
  echo "2. Enter this one-time code: 7615-T58A5"
  sleep 0.25
  exit 0
fi
echo "Error: address already in use (127.0.0.1:1455)" >&2
exit 1
`,
    );

    // Fake agy: invokes xdg-open shim (not $BROWSER), verifies DISPLAY is set, exits 0.
    const agyBin = makeExecutable(
      binDir,
      "agy",
      `#!/bin/sh
if [ -z "$DISPLAY" ]; then
  echo "no display" >&2
  exit 1
fi
xdg-open "https://accounts.google.com/o/oauth2/auth?client_id=agy&state=ok"
sleep 0.25
exit 0
`,
    );

    // Fake opencode: verifies exact non-interactive device-code args, emits verification URL
    // with user_code query parameter, waits briefly for authorization, then exits 0.
    const opencodeBin = makeExecutable(
      binDir,
      "opencode",
      `#!/bin/sh
if [ "$1" = "auth" ] && [ "$2" = "login" ] && [ "$3" = "opencode" ] && [ "$4" = "--method" ] && [ "$5" = "device" ] && [ "$6" = "--standalone" ]; then
  echo "Go to https://opencode.ai/console/device?user_code=WXYZ-9876"
  sleep 0.25
  exit 0
fi
echo "unexpected opencode args: $*" >&2
exit 2
`,
    );
    const hermesBin = makeExecutable(binDir, "hermes", "#!/bin/sh\nexit 0\n");

    const env: NodeJS.ProcessEnv = {
      PATH: `${binDir}:${process.env.PATH ?? "/usr/bin:/bin"}`,
      HOME: binDir,
      NEXUS_ACCOUNTS_CLAUDE_BIN: claudeBin,
      NEXUS_ACCOUNTS_CODEX_BIN: codexBin,
      NEXUS_ACCOUNTS_AGY_BIN: agyBin,
      NEXUS_ACCOUNTS_OPENCODE_BIN: opencodeBin,
      NEXUS_ACCOUNTS_HERMES_BIN: hermesBin,
    };

    const fake = makeFakeProvider([]);
    cleanups.push(() => fake.cleanup());
    const manager = new AccountLoginManager({ env, captureTimeoutMs: 5_000 });
    cleanups.push(() => manager.disposeAll());

    const deps: ApiDeps = {
      db: async () => {
        throw new Error("unused");
      },
      accountsProvider: fake.provider,
      accountLoginManager: manager,
      loginHarnessEnv: env,
    };

    // 1. Claude browser OAuth + optional proxyUrl
    const claudeStart = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "claude",
        label: "Claude Work",
        proxyUrl: "http://192.0.2.5:8080",
      }),
      deps,
    );
    expect(claudeStart.status).toBe(200);
    const cs = claudeStart.body as Record<string, unknown>;
    expect(cs.ok).toBe(true);
    expect(cs.mode).toBe("browser");
    expect(cs.url).toBe(
      "https://claude.com/cai/oauth/authorize?client_id=test&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=xyz",
    );
    const claudeDone = await waitForState(deps, cs.loginId as string, "succeeded");
    expect((claudeDone.account as AccountView).expectedHandle).toBe("claude2@example.com");
    expect((claudeDone.account as AccountView).proxyUrl).toBe("http://192.0.2.5:8080");

    // 2. Codex port-1455 busy -> auto-fallback to device_code!
    const codexStart = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "codex",
        label: "Codex Second",
      }),
      deps,
    );
    expect(codexStart.status).toBe(200);
    const xs = codexStart.body as Record<string, unknown>;
    expect(xs.mode).toBe("device_code");
    expect(xs.url).toBe("https://auth.openai.com/codex/device");
    expect(xs.userCode).toBe("7615-T58A5");
    const codexDone = await waitForState(deps, xs.loginId as string, "succeeded");
    expect((codexDone.account as AccountView).expectedHandle).toBe("codex2@example.com");

    // 3. Antigravity (agy alias) browser OAuth via xdg-open shim
    const agyStart = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "agy",
        label: "Agy Work",
      }),
      deps,
    );
    expect(agyStart.status).toBe(200);
    const as = agyStart.body as Record<string, unknown>;
    expect(as.harness).toBe("antigravity");
    expect(as.mode).toBe("browser");
    expect(as.url).toBe("https://accounts.google.com/o/oauth2/auth?client_id=agy&state=ok");
    const agyDone = await waitForState(deps, as.loginId as string, "succeeded");
    expect((agyDone.account as AccountView).expectedHandle).toBe("agy2@example.com");

    // 4. OpenCode native device-code OAuth (`opencode auth login opencode --method device --standalone`)
    const ocStart = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "opencode",
        label: "OpenCode Work",
      }),
      deps,
    );
    expect(ocStart.status).toBe(200);
    const osBody = ocStart.body as Record<string, unknown>;
    expect(osBody.harness).toBe("opencode");
    expect(osBody.mode).toBe("device_code");
    expect(osBody.url).toBe("https://opencode.ai/console/device?user_code=WXYZ-9876");
    expect(osBody.userCode).toBe("WXYZ-9876");
    const ocDone = await waitForState(deps, osBody.loginId as string, "succeeded");
    expect((ocDone.account as AccountView).status).toBe("active");

    // 5. Hermes terminal mode -> detects activation when CLI completes!
    const hermesStart = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "hermes",
        label: "Hermes Work",
      }),
      deps,
    );
    expect(hermesStart.status).toBe(200);
    const hsBody = hermesStart.body as Record<string, unknown>;
    expect(hsBody.mode).toBe("terminal");
    expect(hsBody.argv).toEqual(["nexus", "accounts", "signin", hsBody.accountId]);
    const hermesAcc = fake.accounts.get(hsBody.accountId as string)!;
    hermesAcc.status = "active";
    hermesAcc.authRevision += 1;
    const hermesDone = await waitForState(deps, hsBody.loginId as string, "succeeded");
    expect((hermesDone.account as AccountView).status).toBe("active");
  });

  it("cancels running login, purges abandoned staged account, and enforces operator-only 403", async () => {
    const binDir = fs.mkdtempSync(path.join(os.tmpdir(), "t1811-cancel-"));
    cleanups.push(() => fs.rmSync(binDir, { recursive: true, force: true }));
    const slowClaude = makeExecutable(
      binDir,
      "claude",
      `#!/bin/sh
"$BROWSER" "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=slow"
sleep 30
`,
    );
    const env: NodeJS.ProcessEnv = {
      PATH: `${binDir}:${process.env.PATH ?? "/usr/bin:/bin"}`,
      HOME: binDir,
      NEXUS_ACCOUNTS_CLAUDE_BIN: slowClaude,
    };

    const fake = makeFakeProvider([]);
    cleanups.push(() => fake.cleanup());
    const manager = new AccountLoginManager({ env, captureTimeoutMs: 5_000 });
    cleanups.push(() => manager.disposeAll());

    const agentProxies = new Map<string, string>();
    const deps: ApiDeps = {
      db: async () => {
        throw new Error("unused");
      },
      accountsProvider: fake.provider,
      accountLoginManager: manager,
      loginHarnessEnv: env,
      daemonQuery: (async (method: string, params: unknown) => {
        const p = params as { agentId: string; proxyUrl?: string | null };
        if (method === "agent_proxy.get") {
          return { agentId: p.agentId, proxyUrl: agentProxies.get(p.agentId) ?? null };
        }
        if (method === "agent_proxy.set") {
          if (p.proxyUrl) agentProxies.set(p.agentId, p.proxyUrl);
          else agentProxies.delete(p.agentId);
          return { agentId: p.agentId, proxyUrl: agentProxies.get(p.agentId) ?? null };
        }
        throw new Error(`unexpected daemonQuery ${method}`);
      }) as ApiDeps["daemonQuery"],
    };

    // Start slow login, then cancel -> purges staged pending account
    const started = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "claude",
        label: "WillCancel",
      }),
      deps,
    );
    expect(started.status).toBe(200);
    const loginId = (started.body as { loginId: string }).loginId;
    const accId = (started.body as { accountId: string }).accountId;

    // Agents (including privileged Tier::Admin) and paired phone devices MUST get 403!
    for (const deniedCaller of [standardAgent, privilegedAgent, pairedPhoneDevice]) {
      const rStart = await handle(
        req("POST", "/api/v1/accounts/login/start", deniedCaller, { harness: "claude" }),
        deps,
      );
      expect(rStart.status).toBe(403);

      const rStatus = await handle(
        req("GET", `/api/v1/accounts/login/${loginId}`, deniedCaller),
        deps,
      );
      expect(rStatus.status).toBe(403);

      const rCancel = await handle(
        req("POST", `/api/v1/accounts/login/${loginId}/cancel`, deniedCaller),
        deps,
      );
      expect(rCancel.status).toBe(403);

      const rProxy = await handle(
        req("PATCH", "/api/v1/identities/agt_01WORK/proxy", deniedCaller, {
          proxyUrl: "http://192.0.2.1:8080",
        }),
        deps,
      );
      expect(rProxy.status).toBe(403);
    }

    // Operator cancels -> state=cancelled + staged account purged!
    const cancelled = await handle(
      req("POST", `/api/v1/accounts/login/${loginId}/cancel`, humanOperator),
      deps,
    );
    expect(cancelled.status).toBe(200);
    expect((cancelled.body as { state: string }).state).toBe("cancelled");
    expect(fake.purgedIds).toContain(accId);
    expect(fake.accounts.has(accId)).toBe(false);

    // Account proxy & per-agent override inheritance
    fake.accounts.set("acc_LIVE1", {
      id: "acc_LIVE1",
      harness: "claude",
      label: "Live Claude",
      profileMode: "host_default",
      expectedHandle: "owner@example.com",
      proxyUrl: null,
      status: "active",
      configVersion: 0,
      configDrifted: false,
      authRevision: 1,
      attachedIdentities: [{ agentId: "agt_01WORK" }],
      sameLoginAs: [],
      usage: { windows: [], stale: false },
    });

    const accProxyRes = await handle(
      req("PATCH", "/api/v1/accounts/acc_LIVE1/proxy", humanOperator, {
        proxyUrl: "http://192.0.2.8:8080",
      }),
      deps,
    );
    expect(accProxyRes.status).toBe(200);

    // Agent inherits account proxy by default
    const inherited = await handle(
      req("GET", "/api/v1/identities/agt_01WORK/proxy", humanReader),
      deps,
    );
    expect(inherited.status).toBe(200);
    expect(inherited.body).toEqual({
      agentId: "agt_01WORK",
      proxyUrl: null,
      effectiveProxyUrl: "http://192.0.2.8:8080",
      inheritedFromAccountId: "acc_LIVE1",
    });

    // Agent override wins
    const overrideRes = await handle(
      req("PATCH", "/api/v1/identities/agt_01WORK/proxy", humanOperator, {
        proxyUrl: "socks5://127.0.0.1:1080",
      }),
      deps,
    );
    expect(overrideRes.status).toBe(200);
    expect(overrideRes.body).toEqual({
      agentId: "agt_01WORK",
      proxyUrl: "socks5://127.0.0.1:1080",
      effectiveProxyUrl: "socks5://127.0.0.1:1080",
      inheritedFromAccountId: null,
    });

    // Reject credentials in proxyUrl
    const badProxy = await handle(
      req("PATCH", "/api/v1/identities/agt_01WORK/proxy", humanOperator, {
        proxyUrl: "http://user:secret@192.0.2.8:8080",
      }),
      deps,
    );
    expect(badProxy.status).toBe(400);
  });

  it("isolated binary e2e with real compiled nexus-accounts plugin binary (zero live ~/.nexus touch)", async () => {
    const compiledAccountsBin = path.resolve(
      process.cwd(),
      "../../nexus-accounts/target/debug/nexus-accounts",
    );
    if (!fs.existsSync(compiledAccountsBin)) {
      // Skip only when sibling plugin binary wasn't built yet in standalone gateway CI.
      return;
    }

    const isoHome = fs.mkdtempSync(path.join(os.tmpdir(), "t1811-real-bin-e2e-"));
    cleanups.push(() => fs.rmSync(isoHome, { recursive: true, force: true }));
    const pluginBinDir = path.join(isoHome, "plugins", "accounts", "bin");
    fs.mkdirSync(pluginBinDir, { recursive: true, mode: 0o700 });
    fs.chmodSync(path.join(isoHome, "plugins"), 0o700);
    fs.chmodSync(path.join(isoHome, "plugins", "accounts"), 0o700);

    const installedBin = path.join(pluginBinDir, "nexus-accounts");
    fs.copyFileSync(compiledAccountsBin, installedBin);
    fs.chmodSync(installedBin, 0o755);
    const digest = createHash("sha256").update(fs.readFileSync(installedBin)).digest("hex");

    fs.writeFileSync(
      path.join(isoHome, "plugins", "registry.json"),
      JSON.stringify(
        {
          schemaVersion: 1,
          plugins: {
            accounts: {
              id: "accounts",
              state: "enabled",
              installDir: path.join(isoHome, "plugins", "accounts"),
              manifest: {
                schemaVersion: 1,
                id: "accounts",
                package: "nexus-accounts",
                version: "0.1.0",
                binary: "bin/nexus-accounts",
                capabilities: ["accounts.provider"],
                files: { "bin/nexus-accounts": digest },
                providerProtocol: { accountsV1: { command: ["provider-rpc"] } },
              },
            },
          },
        },
        null,
        2,
      ),
      { mode: 0o600 },
    );

    const fakeCliDir = path.join(isoHome, "fake-cli");
    fs.mkdirSync(fakeCliDir, { recursive: true, mode: 0o700 });
    const fakeClaude = makeExecutable(
      fakeCliDir,
      "claude",
      `#!/bin/sh
if [ "$1" = "auth" ] && [ "$2" = "login" ]; then
  "$BROWSER" "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=e2e-isolated"
  touch "$CLAUDE_CONFIG_DIR/signed-in.ok"
  sleep 0.2
  exit 0
fi
if [ "$1" = "auth" ] && [ "$2" = "status" ]; then
  if [ -f "$CLAUDE_CONFIG_DIR/signed-in.ok" ]; then
    echo '{"loggedIn": true, "email": "e2e-second@example.com"}'
    exit 0
  fi
  echo '{"loggedIn": false}'
  exit 1
fi
exit 1
`,
    );

    const prevPath = process.env.PATH;
    const prevHome = process.env.HOME;
    const prevAutoDiscover = process.env.NEXUS_ACCOUNTS_AUTO_DISCOVER;
    process.env.PATH = `${fakeCliDir}${path.delimiter}${prevPath ?? "/usr/bin:/bin"}`;
    process.env.HOME = isoHome;
    process.env.NEXUS_ACCOUNTS_AUTO_DISCOVER = "0";
    cleanups.push(() => {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
      if (prevHome === undefined) delete process.env.HOME;
      else process.env.HOME = prevHome;
      if (prevAutoDiscover === undefined) delete process.env.NEXUS_ACCOUNTS_AUTO_DISCOVER;
      else process.env.NEXUS_ACCOUNTS_AUTO_DISCOVER = prevAutoDiscover;
    });

    const provider = createPluginAccountsProvider(isoHome);
    const manager = new AccountLoginManager({
      env: { ...process.env, NEXUS_ACCOUNTS_CLAUDE_BIN: fakeClaude },
      captureTimeoutMs: 5_000,
    });
    cleanups.push(() => manager.disposeAll());

    const deps: ApiDeps = {
      db: async () => {
        throw new Error("unused");
      },
      accountsProvider: provider,
      accountLoginManager: manager,
      loginHarnessEnv: { ...process.env, NEXUS_ACCOUNTS_CLAUDE_BIN: fakeClaude },
    };

    const started = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "claude",
        label: "Claude E2E",
        proxyUrl: "http://192.0.2.42:8080",
      }),
      deps,
    );
    expect(started.status).toBe(200);
    const loginId = (started.body as { loginId: string }).loginId;
    const done = await waitForState(deps, loginId, "succeeded", 8_000);
    const acc = done.account as AccountView;
    expect(acc.harness).toBe("claude");
    expect(acc.label).toBe("Claude E2E");
    expect(acc.expectedHandle).toBe("e2e-second@example.com");
    expect(acc.proxyUrl).toBe("http://192.0.2.42:8080");
    expect(acc.status).toBe("active");

    // Appears immediately in GET /api/v1/accounts
    const listed = await handle(
      req("GET", "/api/v1/accounts", humanReader),
      deps,
    );
    expect(listed.status).toBe(200);
    const all = (listed.body as { accounts: AccountView[] }).accounts;
    expect(all.some((a) => a.id === acc.id && a.expectedHandle === "e2e-second@example.com")).toBe(
      true,
    );
  }, 15_000);

  it("parses ANSI-colored Codex device-auth URL and code from piped CLI output", async () => {
    const binDir = fs.mkdtempSync(path.join(os.tmpdir(), "t1811-ansi-codex-"));
    cleanups.push(() => fs.rmSync(binDir, { recursive: true, force: true }));
    const ansiCodex = makeExecutable(
      binDir,
      "codex",
      `#!/bin/sh
printf '1. Open this link in your browser:\\n'
printf '   \\033[94mhttps://auth.openai.com/codex/device\\033[0m\\n'
printf '2. Enter this one-time code:\\n'
printf '   \\033[94mABCD-EFGHI\\033[0m\\n'
sleep 0.2
exit 0
`,
    );
    const env: NodeJS.ProcessEnv = {
      PATH: `${binDir}:${process.env.PATH ?? "/usr/bin:/bin"}`,
      HOME: binDir,
      NEXUS_ACCOUNTS_CODEX_BIN: ansiCodex,
    };
    const fake = makeFakeProvider([]);
    cleanups.push(() => fake.cleanup());
    const manager = new AccountLoginManager({ env, captureTimeoutMs: 5_000 });
    cleanups.push(() => manager.disposeAll());

    const deps: ApiDeps = {
      db: async () => {
        throw new Error("unused");
      },
      accountsProvider: fake.provider,
      accountLoginManager: manager,
      loginHarnessEnv: env,
    };

    const started = await handle(
      req("POST", "/api/v1/accounts/login/start", humanOperator, {
        harness: "codex",
        label: "Codex ANSI",
        preferDeviceCode: true,
      }),
      deps,
    );
    expect(started.status).toBe(200);
    const body = started.body as Record<string, unknown>;
    expect(body.mode).toBe("device_code");
    expect(body.url).toBe("https://auth.openai.com/codex/device");
    expect(body.userCode).toBe("ABCD-EFGHI");
    const done = await waitForState(deps, body.loginId as string, "succeeded");
    expect((done.account as AccountView).expectedHandle).toBe("codex2@example.com");
  });

  it("preserves Windows OS/profile env vars and Unix XDG vars while honoring isolated overrides and scrubbing NEXUS_*", () => {
    const basePrepared = {
      account: {
        id: "acc_OC1",
        harness: "opencode",
        label: "OpenCode",
        profileMode: "host_default" as const,
        expectedHandle: null,
        status: "pending_signin" as const,
        configVersion: 0,
        configDrifted: false,
        authRevision: 0,
        attachedIdentities: [],
        sameLoginAs: [],
        usage: { windows: [], stale: false },
      },
      created: false,
      profileMode: "host_default" as const,
      hostHome: "C:\\Users\\Test User",
      envOverrides: { NEXUS_SECRET: "must-not-leak" },
      envUnset: [],
    };

    const winEnv = buildScrubbedLoginEnv({
      sourceEnv: {
        Path: "C:\\Windows\\System32;C:\\Users\\Test User\\AppData\\Roaming\\npm",
        SystemRoot: "C:\\Windows",
        ComSpec: "C:\\Windows\\System32\\cmd.exe",
        PATHEXT: ".COM;.EXE;.BAT;.CMD",
        TEMP: "C:\\Users\\Test User\\AppData\\Local\\Temp",
        TMP: "C:\\Users\\Test User\\AppData\\Local\\Temp",
        USERPROFILE: "C:\\Users\\Test User",
        APPDATA: "C:\\Users\\Test User\\AppData\\Roaming",
        LOCALAPPDATA: "C:\\Users\\Test User\\AppData\\Local",
        HOMEDRIVE: "C:",
        HOMEPATH: "\\Users\\Test User",
        NEXUS_CLIENT_KEY: "secret-key",
      },
      harness: "opencode",
      prepared: basePrepared,
      shimDir: "C:\\Temp\\shim",
      captureScript: "C:\\Temp\\shim\\capture.cmd",
      platform: "win32",
    });

    expect(winEnv.PATH).toBe("C:\\Temp\\shim;C:\\Windows\\System32;C:\\Users\\Test User\\AppData\\Roaming\\npm");
    expect(winEnv.SystemRoot).toBe("C:\\Windows");
    expect(winEnv.ComSpec).toBe("C:\\Windows\\System32\\cmd.exe");
    expect(winEnv.PATHEXT).toBe(".COM;.EXE;.BAT;.CMD");
    expect(winEnv.TEMP).toBe("C:\\Users\\Test User\\AppData\\Local\\Temp");
    expect(winEnv.TMP).toBe("C:\\Users\\Test User\\AppData\\Local\\Temp");
    expect(winEnv.USERPROFILE).toBe("C:\\Users\\Test User");
    expect(winEnv.APPDATA).toBe("C:\\Users\\Test User\\AppData\\Roaming");
    expect(winEnv.LOCALAPPDATA).toBe("C:\\Users\\Test User\\AppData\\Local");
    expect(winEnv.HOMEDRIVE).toBe("C:");
    expect(winEnv.HOMEPATH).toBe("\\Users\\Test User");
    expect(winEnv.NEXUS_CLIENT_KEY).toBeUndefined();
    expect(winEnv.NEXUS_SECRET).toBeUndefined();

    // Unix host-default preserves XDG_*; isolated override replaces XDG_DATA_HOME cleanly.
    const unixHostEnv = buildScrubbedLoginEnv({
      sourceEnv: {
        PATH: "/usr/bin:/bin",
        HOME: "/home/user",
        XDG_DATA_HOME: "/custom/data",
        XDG_CONFIG_HOME: "/custom/config",
        XDG_CACHE_HOME: "/custom/cache",
      },
      harness: "opencode",
      prepared: { ...basePrepared, hostHome: "/home/user", envOverrides: {}, envUnset: [] },
      shimDir: "/tmp/shim",
      captureScript: "/tmp/shim/capture.sh",
      platform: "linux",
    });
    expect(unixHostEnv.XDG_DATA_HOME).toBe("/custom/data");
    expect(unixHostEnv.XDG_CONFIG_HOME).toBe("/custom/config");
    expect(unixHostEnv.XDG_CACHE_HOME).toBe("/custom/cache");

    const unixIsolatedEnv = buildScrubbedLoginEnv({
      sourceEnv: {
        PATH: "/usr/bin:/bin",
        HOME: "/home/user",
        XDG_DATA_HOME: "/custom/data",
        XDG_CONFIG_HOME: "/custom/config",
      },
      harness: "opencode",
      prepared: {
        ...basePrepared,
        hostHome: "/home/user",
        envOverrides: { XDG_DATA_HOME: "/isolated/data" },
        envUnset: ["XDG_CONFIG_HOME"],
      },
      shimDir: "/tmp/shim",
      captureScript: "/tmp/shim/capture.sh",
      platform: "linux",
    });
    expect(unixIsolatedEnv.XDG_DATA_HOME).toBe("/isolated/data");
    expect(unixIsolatedEnv.XDG_CONFIG_HOME).toBeUndefined();
  });
});
