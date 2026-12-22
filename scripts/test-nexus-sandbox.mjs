import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import {
  FORBIDDEN_GATEWAY_PORTS,
  TEST_AGENTS,
  listSandboxMembers,
  launchTestAgents,
  assertSafeSandboxConfig,
  assertSandboxDoctorHealthy,
  buildSandboxConfig,
  buildSandboxEnv,
  ensureSandboxDirs,
  findBestLensBundle,
  parseAcceptanceMatrixOptions,
  pidRecordMatchesLive,
  portsForSandboxName,
  readProcStartTicks,
  selectTestAgents,
  sandboxHistoryMatches,
} from "./lib/nexus-sandbox-core.mjs";

test("default and named sandbox port blocks avoid live ports 4100-4110 and 9463", () => {
  const def = portsForSandboxName("default");
  assert.equal(def.gatewayPort, 4610);
  assert.equal(def.mcpHubPort, 4612);
  assert.equal(def.lensUiPort, 4614);
  assert.equal(def.lensCdpPort, 9610);

  for (const name of ["default", "worker-a", "worker-b", "owner", "smoke-1"]) {
    const p = portsForSandboxName(name);
    for (const port of Object.values(p)) {
      assert.ok(!FORBIDDEN_GATEWAY_PORTS.has(port), `${name} port ${port} hit forbidden range`);
    }
    assert.equal(new Set(Object.values(p)).size, 4, `${name} ports must be distinct`);
  }
});

test("assertSafeSandboxConfig refuses live ~/.nexus, live Lens dirs, symlinks, and live ports", () => {
  const tmpHome = fs.mkdtempSync(path.join(os.tmpdir(), "sb-fake-home-"));
  try {
    fs.mkdirSync(path.join(tmpHome, ".nexus"), { recursive: true });
    fs.mkdirSync(path.join(tmpHome, ".local", "state", "lens-projects-dev"), { recursive: true });
    fs.mkdirSync(path.join(tmpHome, ".local", "share", "egregore-lens"), { recursive: true });

    // 1. Safe config succeeds
    const safeRoot = path.join(tmpHome, ".local", "state", "egregore-sandbox", "unit");
    const cfg = buildSandboxConfig({ name: "unit", root: safeRoot, realUserHome: tmpHome });
    assert.doesNotThrow(() => assertSafeSandboxConfig(cfg));

    // 2. Live ~/.nexus refused
    assert.throws(
      () => assertSafeSandboxConfig({ ...cfg, nexusHome: path.join(tmpHome, ".nexus") }),
      /overlaps live Nexus home/,
    );
    assert.throws(
      () => assertSafeSandboxConfig({ ...cfg, sandboxRoot: path.join(tmpHome, ".nexus", "sub") }),
      /overlaps live Nexus home/,
    );

    // 3. Symlink pointing into live ~/.nexus refused
    const sneakLink = path.join(tmpHome, "sneak-nexus");
    fs.symlinkSync(path.join(tmpHome, ".nexus"), sneakLink);
    assert.throws(
      () => assertSafeSandboxConfig({ ...cfg, nexusHome: sneakLink }),
      /overlaps live Nexus home/,
    );

    // 4. Live Lens dirs refused
    assert.throws(
      () =>
        assertSafeSandboxConfig({
          ...cfg,
          lensDataHome: path.join(tmpHome, ".local", "state", "lens-projects-dev"),
        }),
      /overlaps live Lens dev state/,
    );
    assert.throws(
      () =>
        assertSafeSandboxConfig({
          ...cfg,
          lensDataHome: path.join(tmpHome, ".local", "share", "egregore-lens"),
        }),
      /overlaps live Lens share state/,
    );

    // 5. Reserved live ports refused (4100..4110, 9463)
    for (const badPort of [4100, 4102, 4110, 9463]) {
      assert.throws(
        () => assertSafeSandboxConfig({ ...cfg, gatewayPort: badPort }),
        /reserved for live Nexus\/Lens/,
      );
    }

    // 6. Port collisions within sandbox refused
    assert.throws(
      () => assertSafeSandboxConfig({ ...cfg, mcpHubPort: cfg.gatewayPort }),
      /port collision/,
    );

    // 7. Invalid sandbox name refused
    assert.throws(
      () => assertSafeSandboxConfig({ ...cfg, name: "../escape" }),
      /Invalid sandbox name/,
    );
  } finally {
    fs.rmSync(tmpHome, { recursive: true, force: true });
  }
});

test("buildSandboxEnv scrubs inherited live Nexus agent vars and pins isolated sandbox paths", () => {
  const tmpHome = fs.mkdtempSync(path.join(os.tmpdir(), "sb-env-home-"));
  const prev = {
    NEXUS_SESSION: process.env.NEXUS_SESSION,
    NEXUS_TOKEN: process.env.NEXUS_TOKEN,
    NEXUS_CLIENT_KEY: process.env.NEXUS_CLIENT_KEY,
    NEXUS_HOME: process.env.NEXUS_HOME,
  };
  try {
    process.env.NEXUS_SESSION = "s_live_should_be_removed";
    process.env.NEXUS_TOKEN = "tok_live_should_be_removed";
    process.env.NEXUS_CLIENT_KEY = "ck_live_should_be_removed";
    process.env.NEXUS_HOME = path.join(tmpHome, ".nexus");

    const cfg = buildSandboxConfig({
      name: "envcheck",
      root: path.join(tmpHome, "sb"),
      realUserHome: tmpHome,
    });
    const env = buildSandboxEnv(cfg);
    assert.equal(env.NEXUS_SESSION, undefined);
    assert.equal(env.NEXUS_TOKEN, undefined);
    assert.equal(env.NEXUS_CLIENT_KEY, undefined);
    assert.equal(env.HOME, tmpHome);
    assert.equal(env.NEXUS_HOME, cfg.nexusHome);
    assert.equal(env.NEXUS_GATEWAY_PORT, String(cfg.gatewayPort));
    assert.equal(env.LENS_DATA_HOME, cfg.lensDataHome);
    assert.equal(env.LENS_NEXUS_GATEWAY_URL, cfg.gatewayUrl);
    assert.equal(env.LENS_ELECTRON_USER_DATA_DIR, cfg.lensUserDataDir);
  } finally {
    for (const [k, v] of Object.entries(prev)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
    fs.rmSync(tmpHome, { recursive: true, force: true });
  }
});

test("ensureSandboxDirs creates 0700 private roots, workspace git repo, and sandbox.json", () => {
  const tmpHome = fs.mkdtempSync(path.join(os.tmpdir(), "sb-dirs-home-"));
  try {
    const cfg = buildSandboxConfig({
      name: "dircheck",
      root: path.join(tmpHome, "sandboxes", "dircheck"),
      realUserHome: tmpHome,
    });
    ensureSandboxDirs(cfg);
    for (const dir of [cfg.sandboxRoot, cfg.nexusHome, cfg.recordingRoot, cfg.lensDataHome]) {
      const mode = fs.statSync(dir).mode & 0o777;
      assert.equal(mode, 0o700, `${dir} should be 0700 (got ${mode.toString(8)})`);
    }
    assert.ok(fs.existsSync(path.join(cfg.workspaceDir, ".git")));
    const manifest = JSON.parse(fs.readFileSync(path.join(cfg.sandboxRoot, "sandbox.json"), "utf8"));
    assert.equal(manifest.name, "dircheck");
    assert.equal(manifest.gatewayPort, cfg.gatewayPort);
    assert.equal(manifest.testAgents.length, 6);
  } finally {
    fs.rmSync(tmpHome, { recursive: true, force: true });
  }
});

test("selectTestAgents covers all 6 Claude/Codex/agy headed+headless combinations and filters cleanly", () => {
  assert.equal(TEST_AGENTS.length, 6);
  assert.equal(selectTestAgents().length, 6);
  assert.equal(selectTestAgents({ mode: "headed" }).length, 3);
  assert.equal(selectTestAgents({ mode: "headless" }).length, 3);
  assert.deepEqual(
    selectTestAgents({ only: "claude,agy", mode: "headless" }).map((a) => a.name),
    ["sb-claude-headless", "sb-agy-headless"],
  );
  assert.deepEqual(
    selectTestAgents({ only: "sb-codex-headed" }).map((a) => a.name),
    ["sb-codex-headed"],
  );
  assert.throws(() => selectTestAgents({ mode: "invalid" }), /Invalid --mode/);
});

test("pidRecordMatchesLive detects start-time mismatch to prevent PID-reuse kills", () => {
  const myTicks = readProcStartTicks(process.pid);
  assert.ok(myTicks, "current process should expose /proc/<pid>/stat startTicks on Linux");
  assert.equal(
    pidRecordMatchesLive({ pid: process.pid, startTicks: myTicks, marker: "node" }),
    true,
  );
  assert.equal(
    pidRecordMatchesLive({ pid: process.pid, startTicks: "999999999999", marker: "node" }),
    false,
  );
  assert.equal(
    pidRecordMatchesLive({ pid: process.pid, startTicks: myTicks, marker: "nonexistent-marker-xyz" }),
    false,
  );
});

test("bearer launches follow the strict spawn schema and a refusal stays on Gateway", async (t) => {
  const cfg = { gatewayUrl: "http://127.0.0.1:4610", operatorToken: "fixture", workspaceDir: "/work" };
  const requests = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    requests.push({ url, init });
    return init.method === "POST"
      ? Response.json({ sessionId: "s_fixture" })
      : new Response("private failure", { status: 403 });
  });
  const results = await launchTestAgents(cfg, { waitSecs: 0 });
  assert.equal(results.length, 6);
  TEST_AGENTS.forEach((agent, index) => {
    const { init } = requests[index];
    assert.equal(init.headers.authorization, "Bearer fixture");
    assert.equal(init.redirect, "error");
    assert.deepEqual(JSON.parse(init.body), {
      name: agent.name, kind: agent.harness, cwd: "/work", headless: agent.mode === "headless",
    });
  });
  assert.deepEqual(await listSandboxMembers(cfg), {
    ok: false, members: [], source: "gateway", status: 403,
  });
});

test("history requires the current prompt even with an active hook", () => {
  const prompt = "unique test prompt";
  const history = { recordingId: "r", records: [{ record: { text: prompt } }] };
  for (const state of ["waiting", "active"]) {
    assert.equal(sandboxHistoryMatches({ state }, history, prompt), true);
    assert.equal(sandboxHistoryMatches({ state }, history, "different"), false);
    assert.equal(sandboxHistoryMatches({ state }, { ...history, records: [] }, prompt), false);
    assert.equal(sandboxHistoryMatches({ state }, { ...history, records: [{ meta: prompt }] }, prompt), false);
  }
  assert.throws(() => sandboxHistoryMatches({ state: "retryable" }, history, prompt));
  assert.throws(() => sandboxHistoryMatches({ state: "waiting", error: "error" }, history, prompt));
});

test("parseAcceptanceMatrixOptions validates mode, identities, and only filters", () => {
  assert.deepEqual(parseAcceptanceMatrixOptions({}), {
    mode: "both",
    identitiesList: ["off"],
    only: "",
  });
  assert.deepEqual(parseAcceptanceMatrixOptions({ mode: "headed", identities: "both", only: "claude,agy" }), {
    mode: "headed",
    identitiesList: ["off", "on"],
    only: "claude,agy",
  });
  assert.throws(() => parseAcceptanceMatrixOptions({ token: "nope" }), /Acceptance accepts only/);
  assert.throws(() => parseAcceptanceMatrixOptions({ identities: "invalid" }), /Invalid --identities/);
});

test("assertSandboxDoctorHealthy catches null os_pid, stale busy, mux mismatch, and delivery stalls", () => {
  const healthyPty = {
    name: "sb-agy-headed",
    healthy: true,
    discrepancies: [],
    registryActive: true,
    registryPresence: "online",
    registryOsPid: 12345,
    observedPidAlive: true,
    promptReady: true,
    activeTurn: false,
    muxOwnerState: "live_verified",
    muxBuildMatchesDaemon: true,
    deliveryStalled: false,
  };
  assert.doesNotThrow(() => assertSandboxDoctorHealthy(healthyPty, { transport: "pty" }));
  assert.throws(
    () => assertSandboxDoctorHealthy({ ...healthyPty, registryOsPid: null }, { transport: "pty" }),
    /null\/invalid os_pid/,
  );
  assert.throws(
    () => assertSandboxDoctorHealthy({ ...healthyPty, registryPresence: "busy" }, { transport: "pty" }),
    /stale busy/,
  );
  assert.throws(
    () => assertSandboxDoctorHealthy({ ...healthyPty, muxBuildMatchesDaemon: false }, { transport: "pty" }),
    /mux-host build mismatch/,
  );
  assert.throws(
    () => assertSandboxDoctorHealthy({ ...healthyPty, deliveryStalled: true }, { transport: "pty" }),
    /delivery_stalled/,
  );
  assert.throws(
    () => assertSandboxDoctorHealthy({ ...healthyPty, healthy: false, discrepancies: ["active_with_null_os_pid"] }, { transport: "pty" }),
    /active_with_null_os_pid/,
  );
});

test("findBestLensBundle honors LENS_RELEASE_CACHE and discovers *-lens-release caches without source checkout", () => {
  const tmpHome = fs.mkdtempSync(path.join(os.tmpdir(), "sb-lens-cache-"));
  const mkCacheLayout = (cacheRoot, releaseName) => {
    const base = path.join(cacheRoot, releaseName);
    const hostDir = path.join(base, "host");
    const distDir = path.join(base, "renderer");
    const electronBin = path.join(hostDir, "node_modules", "electron", "dist", "electron");
    fs.mkdirSync(path.join(hostDir, "electron"), { recursive: true });
    fs.mkdirSync(path.dirname(electronBin), { recursive: true });
    fs.mkdirSync(distDir, { recursive: true });
    fs.writeFileSync(path.join(hostDir, "electron", "main.cjs"), "module.exports = {};\n");
    fs.writeFileSync(path.join(distDir, "index.html"), "<html></html>\n");
    fs.writeFileSync(electronBin, "#!/bin/sh\nexit 0\n");
    fs.chmodSync(electronBin, 0o755);
    return { base, hostDir, distDir, electronBin };
  };
  try {
    // 1. Explicit non-default LENS_RELEASE_CACHE
    const customCache = path.join(tmpHome, "custom-cache-root");
    const custom = mkCacheLayout(customCache, "rel-custom");
    const resolvedCustom = findBestLensBundle(tmpHome, { LENS_RELEASE_CACHE: customCache });
    assert.ok(resolvedCustom);
    assert.equal(resolvedCustom.lensDir, custom.hostDir);
    assert.equal(resolvedCustom.distDir, custom.distDir);
    assert.equal(resolvedCustom.electronBin, custom.electronBin);

    // 2. Neutral *-lens-release discovery under ~/.cache when no source build and no env override
    const prefixedCache = path.join(tmpHome, ".cache", "desktop-lens-release");
    const discovered = mkCacheLayout(prefixedCache, "rel-prefixed");
    const resolvedPrefixed = findBestLensBundle(tmpHome, {});
    assert.ok(resolvedPrefixed);
    assert.equal(resolvedPrefixed.lensDir, discovered.hostDir);
    assert.equal(resolvedPrefixed.distDir, discovered.distDir);
  } finally {
    fs.rmSync(tmpHome, { recursive: true, force: true });
  }
});
