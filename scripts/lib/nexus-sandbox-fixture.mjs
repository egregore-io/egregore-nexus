// Never open an existing store. Use the Gateway's test issuer in a fresh filesystem.
import fs from "node:fs";
import { spawn, spawnSync } from "node:child_process";
import { createRequire } from "node:module";

import {
  assertSandboxDoctorHealthy,
  selectTestAgents,
  sandboxLaunchBody,
  sandboxHistoryMatches,
} from "./nexus-sandbox-core.mjs";
const require = createRequire("/repo/gateway/package.json");
if (process.env.HOME !== "/work/home" || fs.existsSync("/home"))
  throw Error("requires isolated test filesystem");
const { createClient } = require("@libsql/client");
const { initSchema } =
  await import("/repo/gateway/src/server/conversation/store.ts");
const { migrateGatewayStore } =
  await import("/repo/gateway/src/server/store/migrations.ts");
const { issueOperatorBearerToken } =
  await import("/repo/gateway/src/server/identity/bearer.ts");
process.umask(0o077);
const root = fs.mkdtempSync("/work/test-");
const home = root + "/nexus";
for (const dir of [
  home,
  root + "/recordings",
  root + "/workspace",
  "/work/home",
  "/work/bin",
])
  fs.mkdirSync(dir);
fs.writeFileSync(home + "/nexus.toml", `[recording]\nroot = ${JSON.stringify(root + "/recordings")}\n`);
const db = createClient({ url: "file:" + home + "/gateway.db" });
await initSchema(db);
await migrateGatewayStore(db);
const token = await issueOperatorBearerToken(
  { name: "sandbox", scopes: ["admin:*"], ttlMs: 600000, refreshTtlMs: 600000 },
  { db, now: Date.now },
);
db.close();
const origin = "http://127.0.0.1:4610";
const env = {
  ...process.env,
  RUST_MIN_STACK: "16777216",
  NEXUS_HOME: home,
  NEXUS_GATEWAY_URL: origin,
  NEXUS_GATEWAY_BIND: "127.0.0.1",
  NEXUS_GATEWAY_PORT: "4610",
  NEXUS_RECORDING_PYTHON: "/runtime/recording-worker/bin/python",
  NEXUS_RECORDING_GATEWAY_URL: origin,
  NEXUS_E2E_BIN: "/tools/nexus",
  NEXUS_NATIVE_PID_LOG: root + "/pids",
  NEXUS_NO_SYSTEMD_SCOPE: "1",
  NEXUS_NO_SETUP: "1",
  NEXUS_CLAUDE_ACP_CMD: "/tools/fake_claude_acp_agent",
  NEXUS_CODEX_ACP_CMD: "/work/bin/codex-acp",
  NEXUS_ANTIGRAVITY_ACP_CMD: "/work/bin/agy-acp",
};
fs.writeFileSync(
  "/work/idle.json",
  JSON.stringify({
    thread: {
      id: "fake-thread",
      ephemeral: false,
      turns: [{ id: "t1", status: "completed", items: [] }],
      status: { type: "idle" },
      path: "/fixture/rollout.jsonl",
    },
  }),
);
for (const harness of ["claude", "agy"])
  fs.writeFileSync(
    "/work/bin/" + harness,
    "#!/bin/sh\nexec python3 /fixtures/" + harness + '.py "$@"\n',
    { mode: 0o700 },
  );
fs.writeFileSync(
  "/work/bin/codex",
  '#!/bin/sh\nif [ "$1" = app-server ]; then export FAKE_CODEX_NATIVE_INPUT_RECEIPT=1 FAKE_CODEX_SAVED_READ=/work/idle.json FAKE_CODEX_RESUME_RESPONSE_FILE=/work/idle.json; exec /tools/nexus_fake_codex_app_server "$@"; fi\nexec sleep 600\n',
  { mode: 0o700 },
);
fs.writeFileSync(
  "/work/bin/agy-acp",
  `#!/bin/sh
export FAKE_ACP_ADVERTISE_RESUME=1
exec /tools/fake_antigravity_acp_agent "$@"
`,
  { mode: 0o700 },
);
fs.writeFileSync(
  "/work/bin/codex-acp",
  `#!/bin/sh
export FAKE_ACP_BRIDGE_STARTUP_CONFIG=1
exec /tools/codex_fake_acp_agent "$@"
`,
  { mode: 0o700 },
);
function start(name, cmd, args) {
  const fd = fs.openSync(root + "/" + name + ".log", "a");
  const child = spawn(cmd, args, { env, cwd: root, stdio: ["ignore", fd, fd] });
  fs.closeSync(fd);
  child.unref();
  return child;
}
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
env.DBUS_SESSION_BUS_ADDRESS = "unix:path=/work/bus";
fs.writeFileSync(
  "/work/bus.conf",
  '<busconfig><type>session</type><listen>unix:path=/work/bus</listen><policy context="default"><allow send_destination="*"/><allow own="*"/><allow receive_sender="*"/></policy></busconfig>',
);
start("bus", "/usr/bin/dbus-daemon", [
  "--nofork",
  "--config-file=/work/bus.conf",
]);
await waitFor(() => fs.existsSync("/work/bus"), "private DBus", 3000);
start("keyring", "/usr/bin/python3", ["/fixtures/keyring_fixture.py"]);
await waitFor(
  () => fs.readFileSync(root + "/keyring.log", "utf8").includes("READY"),
  "fixture keyring",
  3000,
);
const checks = [];
const daemon = start("daemon", "/tools/nexus", ["daemon", "run"]);
await waitFor(() => fs.existsSync(home + "/daemon-ipc.sock"), "daemon startup");
start("gateway", "/tools/node", [
  "/runtime/gateway/scripts/nexus-gateway.mjs",
  "--api-only",
]);
async function api(route, body) {
  const r = await fetch(origin + "/api/v1/" + route, {
    method: body ? "POST" : "GET",
    redirect: "error",
    signal: AbortSignal.timeout(30000),
    headers: {
      authorization: "Bearer " + token.accessToken,
      "content-type": "application/json",
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await r.json();
  if (!r.ok)
    throw Error(
      "HTTP " +
        r.status +
        " " +
        (data.error?.code || "unknown") +
        " on " +
        route.split("/")[0],
    );
  return data;
}
await waitFor(
  () =>
    fetch(origin + "/api/v1/health", {
      redirect: "error",
      signal: AbortSignal.timeout(1000),
    })
      .then((r) => r.ok)
      .catch(() => false),
  "gateway startup",
);
const ids = new Set(),
  agentIds = new Set(),
  recordings = new Set();
const denied = await fetch(origin + "/api/v1/members", {
  headers: { authorization: "Bearer invalid" },
  redirect: "error",
  signal: AbortSignal.timeout(5000),
});
if (![401, 403].includes(denied.status))
  throw Error("Invalid bearer was not refused");
const identitiesMode = process.argv[3] || "off";
const onlyFilter = process.argv[4] || null;
if (identitiesMode === "on") {
  // Seed an isolated fixture identities/accounts directory strictly inside this bwrap tmpfs.
  const accountsDir = home + "/accounts";
  fs.mkdirSync(accountsDir, { recursive: true, mode: 0o700 });
  fs.writeFileSync(
    accountsDir + "/fixture-identities.json",
    JSON.stringify({ version: 1, mode: "sandbox-fixture", isolated: true }),
    { mode: 0o600 },
  );
  env.NEXUS_SANDBOX_IDENTITIES_MODE = "on";
}
const targets = selectTestAgents({ mode: process.argv[2] || "both", only: onlyFilter || undefined });
if (!targets.length || (await api("members")).length)
  throw Error("Expected selected fixtures and an empty sandbox");

function nexusCli(args, extraEnv = {}) {
  const res = spawnSync("/tools/nexus", args, {
    env: { ...env, ...extraEnv },
    cwd: root,
    encoding: "utf8",
    timeout: 20000,
  });
  return res;
}

// Register one isolated sandbox operator/sender session inside bwrap for DM delivery verification.
const senderClientKey = "ck_sandbox_sender_" + crypto.randomUUID().replace(/-/g, "");
const senderReg = nexusCli(
  ["--json", "register", "--name", "sandbox-probe", "--kind", "human", "--project", "default"],
  { NEXUS_NAME: "sandbox-probe", NEXUS_CLIENT_KEY: senderClientKey, NEXUS_PROJECT: "default" },
);
const senderSessionId =
  senderReg.status === 0
    ? (() => {
        try {
          return JSON.parse(senderReg.stdout).sessionId || null;
        } catch {
          return null;
        }
      })()
    : null;
const senderEnv = senderSessionId
  ? {
      NEXUS_NAME: "sandbox-probe",
      NEXUS_CLIENT_KEY: senderClientKey,
      NEXUS_SESSION_ID: senderSessionId,
      NEXUS_PROJECT: "default",
    }
  : null;

function doctorFor(agentName) {
  const res = nexusCli(["--json", "agents", "doctor", "--name", agentName, "--include-stopped"]);
  let parsed = null;
  try {
    parsed = JSON.parse(res.stdout || "{}");
  } catch {
    throw Error(`agents doctor invalid JSON (exit ${res.status}): ${(res.stderr || res.stdout || "").slice(0, 200)}`);
  }
  const entry = (parsed.agents || []).find((a) => a.name === agentName) || null;
  return { status: res.status, report: parsed, entry };
}

async function waitDoctorHealthy(agentName, transport, stage) {
  return waitFor(() => {
    const { entry } = doctorFor(agentName);
    try {
      assertSandboxDoctorHealthy(entry, { transport, expectIdle: true });
      return entry;
    } catch {
      return null;
    }
  }, `${agentName} doctor healthy (${stage})`, 25000);
}

async function sendDmAndVerifySettle(agentName, transport, tag) {
  if (!senderEnv) return;
  const canary = `t1864-${tag}-${agentName}-${crypto.randomUUID()}`;
  const res = nexusCli(["dm", agentName, "-m", canary], senderEnv);
  if (res.status !== 0) {
    throw Error(`DM delivery failed for ${agentName} (${tag}): ${(res.stderr || res.stdout || "").trim()}`);
  }
  await waitFor(() => {
    const { entry } = doctorFor(agentName);
    if (!entry) return false;
    if (entry.deliveryStalled) {
      throw Error(`delivery_stalled on ${agentName} (${tag})`);
    }
    return entry.pendingDeliveries === 0 && entry.injectingDeliveries === 0;
  }, `${agentName} DM settle (${tag})`, 20000);
}
async function waitFor(fn, label, limit = 20000) {
  const end = Date.now() + limit;
  do {
    const value = await fn();
    if (value) return value;
    await sleep(250);
  } while (Date.now() < end);
  throw Error("Timed out " + label);
}
async function lifecycle(agentId, sessionId, action) {
  const base = "agents/" + encodeURIComponent(agentId) + "/lifecycle";
  const receipt = await api(base, { sessionId, action });
  const id = receipt.commandId;
  if (!id || receipt.sessionId !== sessionId) throw Error("invalid receipt");
  await waitFor(async () => {
    const result = await api(
      base +
        "/" +
        encodeURIComponent(id) +
        "?" +
        new URLSearchParams({ sessionId }),
    );
    if (
      result.commandId !== id ||
      result.sessionId !== sessionId ||
      result.agentId !== agentId ||
      result.action !== action
    )
      throw Error("wrong lifecycle target");
    if (["cancelled", "failed", "unknown"].includes(result.phase))
      throw Error(action + " " + result.phase);
    return result.phase === (action === "stop" ? "stopped" : "resumed");
  }, action);
}
async function test(agent) {
  const cwd = root + "/workspace";
  const prompt = "sandbox acceptance " + agent.name + " " + crypto.randomUUID();
  const { sessionId } = await api(
    "agents",
    sandboxLaunchBody(agent, cwd, prompt),
  );
  if (typeof sessionId !== "string" || !sessionId || ids.has(sessionId))
    throw Error("missing or reused session");
  ids.add(sessionId);
  const { agentId } = await waitFor(
    async () =>
      (await api("members?includeOffline=true")).find(
        (m) => m.name === agent.name && m.sessionId === sessionId && m.agentId,
      ),
    "member",
  );
  if (agentIds.has(agentId)) throw Error("agent ID reused");
  agentIds.add(agentId);
  const transport =
    agent.mode === "headless"
      ? "acp"
      : agent.harness === "codex"
        ? "codex-appserver"
        : "pty";
  const runtime = async () => {
    const result = await api(
      "agents/" + encodeURIComponent(agentId) + "/runtimes?includeStopped=true",
    );
    return result.runtimes.find(
      (r) => r.runtimeId === sessionId && r.agentId === agentId,
    );
  };
  const check = (after = 0) =>
    waitFor(async () => {
      const row = await runtime();
      if (
        !row?.active ||
        !["online", "busy"].includes(row.presence) ||
        !(row.lastHeartbeat > after)
      )
        return false;
      if (
        row.cwd !== cwd ||
        row.harness !== agent.harness ||
        row.transport !== transport
      )
        throw Error("workspace or harness mismatch " + row.transport);
      return true;
    }, "active");
  await check();
  console.log(agent.name, "launched");
  let recordingId;
  let lastSample;
  const recording = (stage) =>
    waitFor(async () => {
      const url = "agent-sessions/" + encodeURIComponent(sessionId) + "/";
      const query =
        "?" + new URLSearchParams({ agentId, expectedSessionId: sessionId });
      const status = await api(url + "recording" + query);
      const history = await api(
        url + "history" + query + "&direction=before&limit=80",
      );
      const sample = [
        status.state,
        history.records?.length,
        JSON.stringify(history.records || []).includes(prompt),
      ].join("/");
      if (sample !== lastSample)
        console.log(agent.name, "readback state/count/prompt", sample);
      lastSample = sample;
      for (const result of [status, history]) {
        if (
          result.binding?.agentId !== agentId ||
          result.binding.sessionId !== sessionId
        )
          throw Error("recording target mismatch");
      }
      if (
        !history.recordingId ||
        !Array.isArray(history.records) ||
        !history.records.length
      )
        return false;
      if (recordingId && history.recordingId !== recordingId)
        throw Error("recording changed");
      if (!recordingId && recordings.has(history.recordingId))
        throw Error("recording shared");
      recordingId = history.recordingId;
      recordings.add(recordingId);
      const body = JSON.stringify(history.records);
      if (
        targets.some(
          (other) =>
            other !== agent &&
            body.includes("sandbox acceptance " + other.name),
        )
      )
        throw Error("cross-session prompt");
      if (!sandboxHistoryMatches(status, history, prompt)) return false;
      console.log(agent.name, stage, "history PASS", "hook=" + status.state);
      return true;
    }, "recording readback");
  await recording("launch");
  const initialDoc = await waitDoctorHealthy(agent.name, transport, "launch");
  console.log(agent.name, "doctor PASS", `pid=${initialDoc.registryOsPid}`, `identities=${identitiesMode}`);

  // Busy headed CLI delivery check: send two rapid back-to-back DMs to headed harnesses.
  if (agent.mode === "headed" && senderEnv) {
    const res1 = nexusCli(["dm", agent.name, "-m", `t1864-busy-1-${crypto.randomUUID()}`], senderEnv);
    const res2 = nexusCli(["dm", agent.name, "-m", `t1864-busy-2-${crypto.randomUUID()}`], senderEnv);
    if (res1.status !== 0 || res2.status !== 0) {
      throw Error(`busy headed DM failed for ${agent.name}`);
    }
    await waitFor(() => {
      const { entry } = doctorFor(agent.name);
      if (!entry) return false;
      if (entry.deliveryStalled) throw Error(`busy headed delivery stalled for ${agent.name}`);
      return entry.pendingDeliveries === 0 && entry.injectingDeliveries === 0;
    }, `${agent.name} busy headed queue settle`, 20000);
    console.log(agent.name, "busy-headed-delivery PASS");
  }

  // External SIGKILL crash detection + auto-resume / explicit resume truth check (T-1864).
  const killPid = initialDoc.muxChildPid || initialDoc.registryOsPid;
  if (Number.isInteger(killPid) && killPid > 1 && killPid !== process.pid) {
    process.kill(killPid, "SIGKILL");
    // Daemon must detect death and either auto-resume with a new live PID OR transition cleanly
    // to stopped/offline so explicit resume works (never stuck active+not_responding).
    const recoveredOrStopped = await waitFor(async () => {
      const { entry } = doctorFor(agent.name);
      if (!entry) return false;
      const newPid = entry.muxChildPid || entry.registryOsPid;
      if (entry.registryActive && entry.observedPidAlive && newPid && newPid !== killPid && entry.promptReady) {
        return "auto-resumed";
      }
      if (!entry.registryActive) {
        return "stopped";
      }
      return false;
    }, `${agent.name} SIGKILL detection`, 25000);
    if (recoveredOrStopped === "stopped") {
      await lifecycle(agentId, sessionId, "resume");
    }
    await check();
    await waitDoctorHealthy(agent.name, transport, "sigkill-recovery");
    await recording("sigkill-recovery");
    await sendDmAndVerifySettle(agent.name, transport, "post-sigkill");
    console.log(agent.name, "sigkill-recovery PASS", `via=${recoveredOrStopped}`);
  }

  for (const action of ["restart", "stop", "resume"]) {
    await lifecycle(agentId, sessionId, action);
    if (action !== "stop") {
      await check();
      await waitDoctorHealthy(agent.name, transport, action);
      await recording(action);
    } else
      await waitFor(async () => (await runtime())?.active === false, "stopped");
    console.log(agent.name, action);
  }

  // Verify same-mode `nexus resume --headed|--headless` is honest on a live healthy runtime.
  const sameModeFlag = agent.mode === "headless" ? "--headless" : "--headed";
  const sameModeRes = nexusCli(["--json", "resume", agent.name, sameModeFlag]);
  if (sameModeRes.status !== 0) {
    throw Error(`same-mode resume ${sameModeFlag} failed for ${agent.name}: ${(sameModeRes.stderr || sameModeRes.stdout || "").trim()}`);
  }
  await waitDoctorHealthy(agent.name, transport, "same-mode-resume");
  await sendDmAndVerifySettle(agent.name, transport, "post-resume");

  checks.push({
    agent,
    transport,
    check,
    recording,
    heartbeat: (await runtime()).lastHeartbeat,
  });
}
for (const agent of targets) {
  try {
    await test(agent);
  } catch (e) {
    console.error(agent.name, e.message);
    process.exitCode = 1;
  }
}

// Only signal our own child. The namespace reaps all remaining fixture processes.
if (!process.exitCode) {
  if (!daemon.kill("SIGTERM")) throw Error("could not stop sandbox daemon");
  await waitFor(
    () => daemon.exitCode !== null || daemon.signalCode !== null,
    "daemon shutdown",
    30000,
  );
  if (daemon.exitCode !== 0) throw Error("unclean daemon shutdown");
  const next = start("daemon", "/tools/nexus", ["daemon", "run"]);
  await waitFor(
    () => fs.existsSync(home + "/daemon-ipc.sock"),
    "daemon restart",
  );
  for (const { agent, transport, check, recording, heartbeat } of checks) {
    try {
      await check(heartbeat);
      await waitDoctorHealthy(agent.name, transport, "reboot");
      await recording("reboot");
      await sendDmAndVerifySettle(agent.name, transport, "post-reboot");
      console.log(agent.name, "reboot PASS");
    } catch (e) {
      console.error(agent.name, e.message);
      process.exitCode = 1;
    }
  }
  if (identitiesMode === "on" && !fs.existsSync(home + "/accounts/fixture-identities.json")) {
    throw Error("isolated identities state missing after daemon reboot");
  }
  if (next.exitCode !== null || next.signalCode !== null)
    throw Error("restarted daemon exited");
}
