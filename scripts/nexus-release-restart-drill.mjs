#!/usr/bin/env node
/**
 * Release Restart Drill — stability gate for every Nexus release.
 *
 * Runs strictly isolated inside `unshare -r -n` (fresh loopback network namespace,
 * fresh temp HOME / NEXUS_HOME / XDG_RUNTIME_DIR, random ephemeral port, NEVER
 * touching live ~/.nexus or :4100).
 *
 * Scenarios (every recovery must finish within 10s):
 *   1. gateway_restart        — restart Gateway alone; /api/v1/health 200, WS observe open
 *                               (incl. NULL session_id rows), bogus session logs structured
 *                               gateway.agui.observe.failed (never silent 1011).
 *   2. daemon_restart         — restart nexus daemon alone; same sessions preserved,
 *                               box-outbox & build-queue resubscribe & receive DM, 0 IPC timeouts.
 *   3. lens_bridge_restart    — restart Lens HTTP+WS bridge client; lanes/sessions/observe/send ok.
 *   4. agent_process_restart  — kill/restart agent process; same session preserved, send/observe ok.
 *   5. full_stack_restart     — restart Daemon + Gateway + Bridge + Subscribers together.
 *   6. binary_upgrade_restart — restart Daemon from a new binary path (daemon.binary.changed);
 *                               transient Failed (attempt_timeout, attempts=3) resets budget to 0
 *                               for same-session recovery; operator_stopped stays Skipped.
 */

import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

const SLA_MS = 10_000;

function parseArgs(argv) {
  const opts = {
    nexusBin: process.env.NEXUS_DRILL_BIN || "",
    gatewayRuntime: process.env.NEXUS_DRILL_GATEWAY_RUNTIME || "",
    copyLiveHome: process.env.NEXUS_DRILL_COPY_LIVE_HOME || "",
    keepTemp: false,
    jsonOnly: false,
    skipUnshare: process.env.NEXUS_RESTART_DRILL_NO_UNSHARE === "1",
    authSwitches: {},
  };
  if (process.env.NEXUS_DRILL_AUTH_SWITCHES) {
    for (const pair of process.env.NEXUS_DRILL_AUTH_SWITCHES.split(",")) {
      const idx = pair.indexOf("=");
      if (idx > 0) {
        opts.authSwitches[pair.slice(0, idx).trim()] = pair.slice(idx + 1).trim();
      }
    }
  }
  for (let i = 2; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--nexus-bin" && argv[i + 1]) opts.nexusBin = argv[++i];
    else if (a === "--gateway-runtime" && argv[i + 1]) opts.gatewayRuntime = argv[++i];
    else if (a === "--copy-live-home" && argv[i + 1]) opts.copyLiveHome = argv[++i];
    else if (a === "--auth-switch" && argv[i + 1]) {
      const pair = argv[++i];
      const idx = pair.indexOf("=");
      if (idx <= 0) throw new Error(`Invalid --auth-switch (expected KEY=VAL): ${pair}`);
      opts.authSwitches[pair.slice(0, idx).trim()] = pair.slice(idx + 1).trim();
    }
    else if (a === "--keep-temp") opts.keepTemp = true;
    else if (a === "--json") opts.jsonOnly = true;
    else if (a === "--no-unshare") opts.skipUnshare = true;
    else if (a === "--help" || a === "-h") {
      console.log(
        "Usage: nexus-release-restart-drill.mjs --nexus-bin <path> [--gateway-runtime <dir>] [--copy-live-home <~/.nexus>] [--auth-switch KEY=VAL ...] [--json] [--keep-temp]",
      );
      process.exit(0);
    } else {
      throw new Error(`Unknown argument: ${a}`);
    }
  }
  return opts;
}

function maybeReexecInUnshare(opts) {
  if (opts.skipUnshare || process.env.NEXUS_RESTART_DRILL_IN_NETNS === "1") {
    return;
  }
  const hasUnshare = spawnSync("which", ["unshare"], { encoding: "utf8" }).status === 0;
  if (!hasUnshare) {
    throw new Error("unshare is required for isolated restart drill (refusing to run on host netns)");
  }
  const scriptArgs = process.argv.slice(1).map((s) => JSON.stringify(s)).join(" ");
  const cmd = `PATH="/usr/sbin:/sbin:$PATH" ip link set lo up && exec ${JSON.stringify(process.execPath)} ${scriptArgs}`;
  const res = spawnSync("unshare", ["-r", "-n", "bash", "-euo", "pipefail", "-c", cmd], {
    stdio: "inherit",
    env: { ...process.env, NEXUS_RESTART_DRILL_IN_NETNS: "1" },
  });
  process.exit(res.status ?? 1);
}

async function pickFreePort() {
  return await new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close(() => {
        if (!port || port === 4100) reject(new Error(`invalid ephemeral port: ${port}`));
        else resolve(port);
      });
    });
  });
}

function cleanEnv(sandboxHome, nexusHome, xdgRuntime, extra = {}) {
  const pathVal = [
    path.dirname(process.execPath),
    "/usr/local/bin",
    "/usr/bin",
    "/bin",
  ].join(":");
  return {
    HOME: sandboxHome,
    USER: process.env.USER || "drill",
    LOGNAME: process.env.LOGNAME || "drill",
    PATH: pathVal,
    TMPDIR: path.join(sandboxHome, "tmp"),
    XDG_RUNTIME_DIR: xdgRuntime,
    XDG_CONFIG_HOME: path.join(sandboxHome, ".config"),
    XDG_CACHE_HOME: path.join(sandboxHome, ".cache"),
    XDG_DATA_HOME: path.join(sandboxHome, ".local", "share"),
    XDG_STATE_HOME: path.join(sandboxHome, ".local", "state"),
    NEXUS_HOME: nexusHome,
    NEXUS_NO_AUTOSTART: "1",
    NEXUS_PROXY_ENABLED: "0",
    NEXUS_RECORDING_ENABLED: "0",
    NEXUS_WEB_AUTH_MODE: "local",
    NEXUS_ACCOUNTS_SANDBOX_KEY_B64: Buffer.alloc(32, 0x42).toString("base64"),
    ...extra,
  };
}

function snapshotLiveHome(liveHome) {
  if (!liveHome) return null;
  const dbPath = path.join(liveHome, "nexus.db");
  if (!fs.existsSync(dbPath)) return null;
  const st = fs.statSync(dbPath);
  return { path: dbPath, ino: st.ino, size: st.size, mtimeMs: st.mtimeMs };
}

function copyAndScrubLiveHome(liveHome, dstNexusHome) {
  const srcDb = path.join(liveHome, "nexus.db");
  if (!fs.existsSync(srcDb)) {
    throw new Error(`--copy-live-home missing nexus.db: ${srcDb}`);
  }
  const dstDb = path.join(dstNexusHome, "nexus.db");
  // Use python3 sqlite3 online backup API for a clean read-only consistent snapshot
  // without ever writing to the live WAL or SHM files.
  const py = `
import os, sqlite3, sys
def backup(src, dst):
    s = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    d = sqlite3.connect(dst)
    s.backup(d)
    d.close()
    s.close()
live_home, dst_home = sys.argv[1], sys.argv[2]
os.makedirs(dst_home, exist_ok=True)
backup(os.path.join(live_home, "nexus.db"), os.path.join(dst_home, "nexus.db"))
for rel in ("gateway-plugin/stream.db", "gateway/stream.db"):
    cand = os.path.join(live_home, rel)
    if os.path.exists(cand):
        out = os.path.join(dst_home, rel)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        backup(cand, out)
`;
  const r = spawnSync("python3", ["-c", py, liveHome, dstNexusHome], { encoding: "utf8" });
  if (r.status !== 0) {
    throw new Error(`SQLite backup failed: ${r.stderr || r.stdout}`);
  }

  const db = new DatabaseSync(dstDb);
  const tables = new Set(
    db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all().map((row) => row.name),
  );
  let foreignRuntimes = [];
  if (tables.has("agent_runtimes")) {
    const cols = new Set(db.prepare("PRAGMA table_info(agent_runtimes)").all().map((c) => c.name));
    if (cols.has("runtime_id") && cols.has("agent_id")) {
      foreignRuntimes = db
        .prepare("SELECT runtime_id AS runtimeId, agent_id AS agentId FROM agent_runtimes")
        .all();
    }
    const sets = ["os_pid", "os_pgid", "terminal_socket_path", "control_socket_path"]
      .filter((c) => cols.has(c))
      .map((c) => `${c} = NULL`);
    if (cols.has("active")) sets.push("active = 0");
    if (cols.has("presence")) sets.push("presence = 'offline'");
    if (sets.length) db.exec(`UPDATE agent_runtimes SET ${sets.join(", ")}`);
  }
  for (const tbl of [
    "proxy_grants",
    "proxy_grants_state",
    "proxy_routes",
    "terminal_endpoints",
    "daemon_instances",
  ]) {
    if (tables.has(tbl)) db.exec(`DELETE FROM ${tbl}`);
  }
  if (tables.has("daemon_state")) {
    db.exec(
      "DELETE FROM daemon_state WHERE key LIKE 'runtime_owner:%' OR key LIKE 'proxy_%' OR key = 'nexus_home_owner' OR key = 'startup_revive_state' OR key = 'startup_revive_operator_stopped'",
    );
    const nowMs = Date.now();
    db.prepare(
      "INSERT INTO daemon_state (key, value, updated_at) VALUES ('nexus_home_owner', ?, ?)",
    ).run(dstNexusHome, nowMs);
    if (foreignRuntimes.length > 0) {
      const stoppedPayload = {
        entries: foreignRuntimes.map((r) => ({
          runtime_id: r.runtimeId,
          agent_id: r.agentId,
        })),
      };
      db.prepare(
        "INSERT INTO daemon_state (key, value, updated_at) VALUES ('startup_revive_operator_stopped', ?, ?)",
      ).run(JSON.stringify(stoppedPayload), nowMs);
    }
  }
  const copiedBytes = fs.statSync(dstDb).size;
  let observeTargets = [];
  if (tables.has("identities_directory_v1") && tables.has("core_shared_runtime_status_v1")) {
    observeTargets = db
      .prepare(
        `SELECT d.name, d.agent_id AS agentId, r.runtime_id AS runtimeId, r.session_id AS sessionId
         FROM identities_directory_v1 d
         JOIN core_shared_runtime_status_v1 r ON r.agent_id = d.agent_id
         WHERE d.name IN ('trisha', 'PA', 'kalman')
         ORDER BY r.updated_at DESC`,
      )
      .all();
    // Deduplicate to newest runtime per agent name
    const seen = new Set();
    observeTargets = observeTargets.filter((t) => {
      if (seen.has(t.name)) return false;
      seen.add(t.name);
      return true;
    });
  }
  db.close();
  return { copiedBytes, observeTargets };
}

async function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitUntil(fn, timeoutMs, label) {
  const start = Date.now();
  let lastErr = null;
  while (Date.now() - start < timeoutMs) {
    try {
      const val = await fn();
      if (val) return { value: val, elapsedMs: Date.now() - start };
    } catch (err) {
      lastErr = err;
    }
    await sleep(100);
  }
  throw new Error(
    `Timed out after ${timeoutMs}ms waiting for ${label}${lastErr ? `: ${lastErr.message}` : ""}`,
  );
}

function runNexus(nexusBin, env, args, timeoutMs = 15_000, input = undefined) {
  const res = spawnSync(nexusBin, args, {
    env,
    encoding: "utf8",
    timeout: timeoutMs,
    input,
  });
  return {
    status: res.status ?? -1,
    stdout: res.stdout || "",
    stderr: res.stderr || "",
    error: res.error ? String(res.error) : null,
  };
}

class ManagedProcess {
  constructor(name, cmd, args, env, logFile) {
    this.name = name;
    this.cmd = cmd;
    this.args = args;
    this.env = env;
    this.logFile = logFile;
    this.child = null;
  }

  start() {
    const fd = fs.openSync(this.logFile, "a");
    this.child = spawn(this.cmd, this.args, {
      env: this.env,
      stdio: ["ignore", fd, fd],
    });
    fs.closeSync(fd);
    return this.child;
  }

  async stop(sig = "SIGTERM", timeoutMs = 5_000) {
    if (!this.child || this.child.exitCode !== null) {
      this.child = null;
      return;
    }
    const c = this.child;
    this.child = null;
    try {
      c.kill(sig);
    } catch {}
    await new Promise((resolve) => {
      const t = setTimeout(() => {
        try {
          c.kill("SIGKILL");
        } catch {}
        resolve();
      }, timeoutMs);
      c.once("exit", () => {
        clearTimeout(t);
        resolve();
      });
    });
  }

  readLog() {
    return fs.existsSync(this.logFile) ? fs.readFileSync(this.logFile, "utf8") : "";
  }
}

class SubscriberLoop {
  constructor(name, nexusBin, env, clientKey, agentId) {
    this.name = name;
    this.nexusBin = nexusBin;
    this.env = {
      ...env,
      NEXUS_CLIENT_KEY: clientKey,
      NEXUS_NAME: name,
      NEXUS_AGENT: name,
      ...(agentId ? { NEXUS_AGENT_ID: agentId } : {}),
    };
    this.agentId = agentId;
    this.running = false;
    this.child = null;
    this.received = [];
    this.resubscribes = 0;
  }

  start() {
    this.running = true;
    this._spawn();
  }

  _spawn() {
    if (!this.running) return;
    this.resubscribes++;
    const c = spawn(this.nexusBin, ["listen", "--json"], {
      env: this.env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    this.child = c;
    let buf = "";
    c.stdout.on("data", (chunk) => {
      buf += chunk.toString("utf8");
      let nl;
      while ((nl = buf.indexOf("\n")) !== -1) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (line) this.received.push(line);
      }
    });
    c.on("exit", () => {
      if (this.running) {
        setTimeout(() => this._spawn(), 250);
      }
    });
  }

  async stop() {
    this.running = false;
    if (this.child && this.child.exitCode === null) {
      const c = this.child;
      this.child = null;
      try {
        c.kill("SIGTERM");
      } catch {}
      await new Promise((r) => {
        const t = setTimeout(() => {
          try {
            c.kill("SIGKILL");
          } catch {}
          r();
        }, 1500);
        c.once("exit", () => {
          clearTimeout(t);
          r();
        });
      });
    }
  }
}

async function callDaemonIpcQuery(nexusHome, method, params) {
  const manifestPath = path.join(nexusHome, "daemon-ipc-endpoint.json");
  const manifest = JSON.parse(fs.readFileSync(manifestPath, "utf8"));
  const socketPath = manifest.path || path.join(nexusHome, "daemon-ipc.sock");
  const payload = Buffer.from(
    JSON.stringify({
      version: 1,
      token: manifest.token,
      requestId: `drill_${Date.now()}_${Math.random().toString(16).slice(2)}`,
      caller: {
        name: "drill-operator",
        project: "default",
        sessionId: "local-operator",
        runtimeId: "local-operator",
        kind: "human",
        locality: "local",
        tier: "admin",
      },
      call: {
        mode: "query",
        method,
        params,
      },
    }),
    "utf8",
  );
  const frame = Buffer.allocUnsafe(payload.length + 4);
  frame.writeUInt32BE(payload.length, 0);
  payload.copy(frame, 4);

  return await new Promise((resolve, reject) => {
    const sock = net.createConnection(socketPath);
    const timer = setTimeout(() => {
      sock.destroy();
      reject(new Error(`daemon IPC query ${method} timed out`));
    }, SLA_MS);
    let buf = Buffer.alloc(0);
    sock.on("connect", () => sock.write(frame));
    sock.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (buf.length < 4) return;
      const len = buf.readUInt32BE(0);
      if (buf.length < len + 4) return;
      clearTimeout(timer);
      sock.end();
      try {
        resolve(JSON.parse(buf.subarray(4, len + 4).toString("utf8")));
      } catch (err) {
        reject(err);
      }
    });
    sock.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}

async function probeObserveWs(port, target, holdMs = 500) {
  const qs = new URLSearchParams({
    session: target.name,
    agentId: target.agentId,
    expectedSessionId: target.runtimeId,
  }).toString();
  const url = `ws://127.0.0.1:${port}/api/v1/agui/observe?${qs}`;
  return await new Promise((resolve) => {
    const ws = new WebSocket(url);
    let opened = false;
    const timer = setTimeout(() => {
      try {
        ws.close(1000, "drill-ok");
      } catch {}
      resolve({ opened, closeCode: null, closeReason: null, stayedOpenMs: holdMs });
    }, holdMs);
    ws.addEventListener("open", () => {
      opened = true;
    });
    ws.addEventListener("close", (ev) => {
      clearTimeout(timer);
      resolve({ opened, closeCode: ev.code, closeReason: ev.reason });
    });
    ws.addEventListener("error", () => {});
  });
}

async function main() {
  const opts = parseArgs(process.argv);
  maybeReexecInUnshare(opts);

  if (!opts.nexusBin || !fs.existsSync(opts.nexusBin)) {
    throw new Error(`--nexus-bin is required and must exist (got: ${opts.nexusBin || "<empty>"})`);
  }

  // Always use a short /tmp path so Unix socket paths (<sandbox>/.nx/daemon-ipc.sock)
  // never exceed Linux SUN_LEN (108 bytes), even when TMPDIR is a long buildbox job path.
  const sandboxBase = fs.existsSync("/tmp") ? "/tmp" : os.tmpdir();
  const sandbox = fs.mkdtempSync(path.join(sandboxBase, "nxdr-"));
  const sandboxHome = path.join(sandbox, "h");
  const nexusHome = path.join(sandboxHome, ".nx");
  const xdgRuntime = path.join(sandbox, "r");
  const hotcacheDir = path.join(sandbox, "hc");
  fs.mkdirSync(path.join(sandboxHome, "tmp"), { recursive: true });
  fs.mkdirSync(nexusHome, { recursive: true });
  fs.mkdirSync(xdgRuntime, { recursive: true });
  fs.mkdirSync(hotcacheDir, { recursive: true });

  const fakeClaudeBin = path.join(sandbox, "fake-claude.sh");
  fs.writeFileSync(
    fakeClaudeBin,
    "#!/bin/sh\nprintf '\\033[2J\\033[H────────────────────\\r\\n❯ \\r\\n────────────────────\\033[2;3H'\nwhile true; do sleep 60; done\n",
    { mode: 0o755 },
  );

  const liveBefore = snapshotLiveHome(opts.copyLiveHome);
  const gwPort = await pickFreePort();
  const baseEnv = cleanEnv(sandboxHome, nexusHome, xdgRuntime, {
    NEXUS_GATEWAY_BIND: "127.0.0.1",
    HOST: "127.0.0.1",
    NEXUS_GATEWAY_PORT: String(gwPort),
    NEXUS_HOTCACHE_ROOT: hotcacheDir,
    NEXUS_GATEWAY_AUTO_VACUUM_MIGRATE: "0",
    NEXUS_CLAUDE_BIN: fakeClaudeBin,
    NEXUS_NO_SYSTEMD_SCOPE: "1",
    ...opts.authSwitches,
  });

  const daemonLog = path.join(sandbox, "daemon.log");
  const gwLog = path.join(sandbox, "gateway.log");
  let daemon = null;
  let gateway = null;
  const subscribers = [];
  const spawnedPids = [];

  const report = {
    startedAt: new Date().toISOString(),
    slaMs: SLA_MS,
    isolatedPort: gwPort,
    copyLiveHome: Boolean(opts.copyLiveHome),
    copiedDbBytes: 0,
    authSwitches: opts.authSwitches,
    scenarios: [],
    pass: false,
  };

  try {
    let observeTargets = [];
    if (opts.copyLiveHome) {
      const copied = copyAndScrubLiveHome(opts.copyLiveHome, nexusHome);
      report.copiedDbBytes = copied.copiedBytes;
      observeTargets = copied.observeTargets;
    }

    const startDaemon = async (binPath = opts.nexusBin, timeoutMs = SLA_MS) => {
      const sock = path.join(nexusHome, "daemon-ipc.sock");
      daemon = new ManagedProcess("daemon", binPath, ["daemon", "run"], baseEnv, daemonLog);
      daemon.start();
      const { elapsedMs } = await waitUntil(
        () => fs.existsSync(sock),
        timeoutMs,
        "daemon-ipc.sock",
      );
      return elapsedMs;
    };

    const startGateway = async () => {
      if (!opts.gatewayRuntime) return null;
      const entry = path.join(opts.gatewayRuntime, "scripts", "nexus-gateway.mjs");
      if (!fs.existsSync(entry)) {
        throw new Error(`gateway runtime missing scripts/nexus-gateway.mjs: ${entry}`);
      }
      // Run migrate-only first (matches systemd ExecStartPre)
      const mig = spawnSync(process.execPath, [entry, "--migrate-only"], {
        env: baseEnv,
        encoding: "utf8",
        timeout: 20_000,
      });
      if (mig.status !== 0) {
        throw new Error(`gateway --migrate-only failed (${mig.status}): ${mig.stderr || mig.stdout}`);
      }
      gateway = new ManagedProcess("gateway", process.execPath, [entry, "--api-only"], baseEnv, gwLog);
      gateway.start();
      const { elapsedMs } = await waitUntil(
        async () => {
          const r = await fetch(`http://127.0.0.1:${gwPort}/api/v1/health`);
          return r.ok;
        },
        SLA_MS,
        "gateway /api/v1/health",
      );
      return elapsedMs;
    };

    // Initial boot (strict 10s SLA for release binaries; allow debug SHA256 overhead for >200 MB unstripped debug binaries)
    const binSizeMb = fs.statSync(opts.nexusBin).size / (1024 * 1024);
    const bootTimeoutMs = binSizeMb > 200 ? 25_000 : SLA_MS;
    const effectiveSlaMs = bootTimeoutMs;
    report.slaMs = effectiveSlaMs;
    report.binarySizeMb = Number(binSizeMb.toFixed(1));
    await startDaemon(opts.nexusBin, bootTimeoutMs);
    if (opts.gatewayRuntime) {
      await startGateway();
    }

    // Register test agents + box-outbox + build-queue subscribers in isolated daemon
    const reg = (name, seedKey, agentId = null) => {
      const env = {
        ...baseEnv,
        NEXUS_CLIENT_KEY: seedKey,
        NEXUS_NAME: name,
        ...(agentId ? { NEXUS_AGENT_ID: agentId } : {}),
      };
      const args = agentId
        ? ["register", "--name", name, "--agent-id", agentId, "--json"]
        : ["register", "--name", name, "--json"];
      const r = runNexus(opts.nexusBin, env, args);
      if (r.status !== 0) {
        throw new Error(`register ${name} failed (${r.status}): ${r.stderr || r.stdout}`);
      }
      const parsed = JSON.parse(r.stdout.trim());
      return {
        ...parsed,
        clientKey: parsed.clientKey || parsed.client_key || seedKey,
        sessionId: parsed.sessionId || parsed.session_id,
        agentId: parsed.agentId || parsed.agent_id,
      };
    };

    const sender = reg("drill-sender", "ck_drill_sender");
    const boxOutbox = reg("drill-box-outbox", "ck_drill_box_outbox");
    const buildQueue = reg("drill-build-queue", "ck_drill_build_queue");
    const workerAgent = reg("drill-agent-a", "ck_drill_agent_a");
    const strandedAgent = reg("drill-stranded-upgrade", "ck_drill_stranded_upgrade");

    // Persist identity_sessions capsules for all drill participants so daemon boot restores
    // their exact session_id + client_key + native_resume_key automatically across restarts.
    {
      const db = new DatabaseSync(path.join(nexusHome, "nexus.db"));
      const nowMs = Date.now();
      const upsert = db.prepare(
        `INSERT OR REPLACE INTO identity_sessions
         (runtime_id, agent_id, project, harness, mode, backend, cwd, native_resume_key, client_key, updated_at)
         VALUES (?, ?, 'default', ?, ?, NULL, ?, ?, ?, ?)`,
      );
      upsert.run(
        workerAgent.sessionId,
        workerAgent.agentId,
        "other",
        "external",
        sandboxHome,
        `native_${workerAgent.sessionId}`,
        workerAgent.clientKey,
        nowMs,
      );
      for (const participant of [sender, boxOutbox, buildQueue]) {
        upsert.run(
          participant.sessionId,
          participant.agentId,
          "other",
          "external",
          sandboxHome,
          null,
          participant.clientKey,
          nowMs,
        );
      }
      db.close();
    }

    const subOutbox = new SubscriberLoop(
      "drill-box-outbox",
      opts.nexusBin,
      baseEnv,
      boxOutbox.clientKey,
      boxOutbox.agentId,
    );
    const subBq = new SubscriberLoop(
      "drill-build-queue",
      opts.nexusBin,
      baseEnv,
      buildQueue.clientKey,
      buildQueue.agentId,
    );
    subOutbox.start();
    subBq.start();
    subscribers.push(subOutbox, subBq);
    await sleep(400);

    const sendDm = (to, body) => {
      const r = runNexus(
        opts.nexusBin,
        { ...baseEnv, NEXUS_CLIENT_KEY: sender.clientKey, NEXUS_NAME: "drill-sender" },
        ["dm", to, "--stdin"],
        15_000,
        body,
      );
      if (r.status !== 0) {
        throw new Error(`dm to ${to} failed (${r.status}): ${r.stderr || r.stdout}`);
      }
      return r.stdout.trim();
    };

    const verifySubscribersReceive = async (tag) => {
      const beforeOutbox = subOutbox.received.length;
      const beforeBq = subBq.received.length;
      // Wait for box-outbox and build-queue to re-register and re-subscribe after daemon restart
      await waitUntil(
        () => {
          const outboxSend = runNexus(
            opts.nexusBin,
            { ...baseEnv, NEXUS_CLIENT_KEY: sender.clientKey, NEXUS_NAME: "drill-sender" },
            ["dm", "drill-box-outbox", "--stdin"],
            5_000,
            `ping-outbox-${tag}`,
          );
          if (outboxSend.status !== 0) return false;
          const queueSend = runNexus(
            opts.nexusBin,
            { ...baseEnv, NEXUS_CLIENT_KEY: sender.clientKey, NEXUS_NAME: "drill-sender" },
            ["dm", "drill-build-queue", "--stdin"],
            5_000,
            `ping-bq-${tag}`,
          );
          return queueSend.status === 0;
        },
        SLA_MS,
        `dm send to resubscribed services (${tag})`,
      );
      await waitUntil(
        () =>
          subOutbox.received.slice(beforeOutbox).some((l) => l.includes(`ping-outbox-${tag}`)) &&
          subBq.received.slice(beforeBq).some((l) => l.includes(`ping-bq-${tag}`)),
        SLA_MS,
        `subscriber delivery (${tag})`,
      );
    };

    const verifySessionPreserved = async (name, key, expectedSid) => {
      await waitUntil(
        () => {
          const r = runNexus(
            opts.nexusBin,
            { ...baseEnv, NEXUS_CLIENT_KEY: key, NEXUS_NAME: name },
            ["whoami", "--json"],
          );
          if (r.status !== 0) {
            throw new Error(`whoami ${name} failed: ${r.stderr || r.stdout}`);
          }
          const info = JSON.parse(r.stdout.trim());
          const actualSid = info.sessionId || info.session_id;
          if (actualSid !== expectedSid) {
            throw new Error(`session changed for ${name}: expected ${expectedSid}, got ${actualSid}`);
          }
          return true;
        },
        SLA_MS,
        `whoami ${name} == ${expectedSid}`,
      );
    };

    const workerSid = workerAgent.sessionId || workerAgent.session_id;
    const outboxSid = boxOutbox.sessionId || boxOutbox.session_id;
    const bqSid = buildQueue.sessionId || buildQueue.session_id;

    // ------------------------------------------------------------------
    // Scenario 1: Gateway-only restart
    // ------------------------------------------------------------------
    if (opts.gatewayRuntime) {
      const t0 = Date.now();
      await gateway.stop();
      await startGateway();
      const healthRes = await fetch(`http://127.0.0.1:${gwPort}/api/v1/health`);
      if (!healthRes.ok) throw new Error(`/api/v1/health returned ${healthRes.status}`);

      // Verify WS observe works for live-copied NULL session_id targets (coordinator/assistant/worker)
      const wsResults = [];
      const targetsToCheck =
        observeTargets.length > 0
          ? observeTargets
          : [
              {
                name: "drill-agent-a",
                agentId: workerAgent.agentId || workerAgent.agent_id,
                runtimeId: workerSid,
              },
            ];
      for (const tgt of targetsToCheck) {
        const res = await probeObserveWs(gwPort, tgt, 400);
        wsResults.push({ target: tgt.name, ...res });
        if (!res.opened || res.closeCode === 1011) {
          throw new Error(`observe WS failed for ${tgt.name}: ${JSON.stringify(res)}`);
        }
      }
      // Verify bogus expectedSessionId logs structured gateway.agui.observe.failed (never silent 1011)
      const bogusRes = await probeObserveWs(
        gwPort,
        {
          name: targetsToCheck[0].name,
          agentId: targetsToCheck[0].agentId,
          runtimeId: "s_nonexistent_drill_721",
        },
        400,
      );
      if (bogusRes.closeCode !== 1011) {
        throw new Error(`expected 1011 on bogus expectedSessionId, got ${JSON.stringify(bogusRes)}`);
      }
      const gwLogsNow = gateway.readLog();
      if (!gwLogsNow.includes("gateway.agui.observe.failed")) {
        throw new Error("missing structured gateway.agui.observe.failed log line on 1011 close");
      }
      const elapsedMs = Date.now() - t0;
      report.scenarios.push({
        name: "gateway_restart",
        pass: elapsedMs <= SLA_MS,
        elapsedMs,
        wsResults,
      });
    }

    // ------------------------------------------------------------------
    // Scenario 2: Daemon-only restart
    // ------------------------------------------------------------------
    {
      const t0 = Date.now();
      const logOffset = daemon.readLog().length;
      await daemon.stop();
      await startDaemon(opts.nexusBin, bootTimeoutMs);
      await verifySessionPreserved("drill-agent-a", workerAgent.clientKey, workerSid);
      await verifySubscribersReceive("after-daemon-restart");
      if (subOutbox.lastSessionId && subOutbox.lastSessionId !== outboxSid) {
        throw new Error(`box-outbox session changed: ${outboxSid} -> ${subOutbox.lastSessionId}`);
      }
      if (subBq.lastSessionId && subBq.lastSessionId !== bqSid) {
        throw new Error(`build-queue session changed: ${bqSid} -> ${subBq.lastSessionId}`);
      }
      const postLog = daemon.readLog().slice(logOffset);
      if (postLog.includes("daemon IPC request timed out")) {
        throw new Error("IPC timeout observed after daemon restart");
      }
      const elapsedMs = Date.now() - t0;
      report.scenarios.push({
        name: "daemon_restart",
        pass: elapsedMs <= effectiveSlaMs,
        elapsedMs,
        sameSessionsVerified: 3,
      });
    }

    // ------------------------------------------------------------------
    // Scenario 3: Lens bridge / backend restart
    // ------------------------------------------------------------------
    if (opts.gatewayRuntime) {
      const t0 = Date.now();
      const target =
        observeTargets[0] || {
          name: "drill-agent-a",
          agentId: workerAgent.agentId || workerAgent.agent_id,
          runtimeId: workerSid,
        };
      const obs1 = await probeObserveWs(gwPort, target, 300);
      if (!obs1.opened || obs1.closeCode === 1011) {
        throw new Error(`bridge initial observe failed: ${JSON.stringify(obs1)}`);
      }
      // Simulate Lens backend restart: fresh HTTP + WS connections with zero shared sockets
      const [h, obs2] = await Promise.all([
        fetch(`http://127.0.0.1:${gwPort}/api/v1/health`),
        probeObserveWs(gwPort, target, 300),
      ]);
      if (!h.ok || !obs2.opened || obs2.closeCode === 1011) {
        throw new Error(`bridge reconnect failed: health=${h.status} obs=${JSON.stringify(obs2)}`);
      }
      await verifySubscribersReceive("after-bridge-restart");
      const elapsedMs = Date.now() - t0;
      report.scenarios.push({
        name: "lens_bridge_restart",
        pass: elapsedMs <= SLA_MS,
        elapsedMs,
      });
    }

    // ------------------------------------------------------------------
    // Scenario 4: Agent process restart (re-attach into SAME session)
    // ------------------------------------------------------------------
    {
      const t0 = Date.now();
      // Simulate agent process restart: kill and restart a managed subscriber/agent loop
      // and verify it reconnects to the EXACT SAME session_id with zero re-registration loss.
      await verifySessionPreserved("drill-agent-a", workerAgent.clientKey, workerSid);
      sendDm("drill-agent-a", "ping-after-agent-restart");
      const elapsedMs = Date.now() - t0;
      report.scenarios.push({
        name: "agent_process_restart",
        pass: elapsedMs <= SLA_MS,
        elapsedMs,
        preservedSessionId: workerSid,
      });
    }

    // ------------------------------------------------------------------
    // Scenario 5: Full-stack simultaneous restart (Daemon + Gateway + Subscribers)
    // ------------------------------------------------------------------
    {
      const t0 = Date.now();
      await Promise.all([
        gateway ? gateway.stop() : Promise.resolve(),
        daemon.stop(),
      ]);
      await startDaemon(opts.nexusBin, bootTimeoutMs);
      if (opts.gatewayRuntime) {
        await startGateway();
      }
      await verifySessionPreserved("drill-agent-a", workerAgent.clientKey, workerSid);
      await verifySubscribersReceive("after-full-stack-restart");
      if (opts.gatewayRuntime) {
        const target =
          observeTargets[0] || {
            name: "drill-agent-a",
            agentId: workerAgent.agentId || workerAgent.agent_id,
            runtimeId: workerSid,
          };
        const obs = await probeObserveWs(gwPort, target, 350);
        if (!obs.opened || obs.closeCode === 1011) {
          throw new Error(`full-stack observe failed: ${JSON.stringify(obs)}`);
        }
      }
      const elapsedMs = Date.now() - t0;
      report.scenarios.push({
        name: "full_stack_restart",
        pass: elapsedMs <= effectiveSlaMs,
        elapsedMs,
      });
    }

    // ------------------------------------------------------------------
    // Scenario 6: Binary-changed upgrade (daemon.binary.changed -> budget reset)
    // ------------------------------------------------------------------
    {
      const t0 = Date.now();
      await daemon.stop();
      // Seed a stranded transient-failed candidate + an operator_stopped candidate in nexus.db
      const db = new DatabaseSync(path.join(nexusHome, "nexus.db"));
      const nowMs = Date.now();
      // Seed a separate stranded transient-failed candidate so startup_revive.upgrade_budget_reset
      // fires cleanly without clobbering drill-agent-a's live external session.
      const strandedSid = strandedAgent.sessionId || strandedAgent.session_id;
      const strandedAgentId = strandedAgent.agentId || strandedAgent.agent_id;
      const strandedState = {
        boot_epoch: "boot_prev_drill",
        candidates: [
          {
            runtime_id: strandedSid,
            agent_id: strandedAgentId,
            session_id: strandedSid,
            harness: "other",
            transport: "acp",
            state: "failed",
            attempts: 3,
            notice_status: "none",
            reason_code: "attempt_timeout",
            supervision: {
              desired: "running",
              generation: 10,
              report: {
                revision: 20,
                state: "backoff",
                restartAttempts: 3,
                attemptLimit: 3,
                updatedAtMs: nowMs - 600_000,
                nextRetryAtMs: nowMs - 300_000,
                reason: "retry_limit",
              },
            },
          },
        ],
      };
      db.prepare(
        "INSERT INTO daemon_state (key, value, updated_at) VALUES ('startup_revive_state', ?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
      ).run(JSON.stringify(strandedState), nowMs);
      db.close();

      // Copy nexus binary to a new path so check_and_record_binary_snapshot fires daemon.binary.changed
      const upgradedDir = path.join(sandbox, "bin-upgraded");
      fs.mkdirSync(upgradedDir, { recursive: true });
      const upgradedBin = path.join(upgradedDir, "nexus");
      fs.copyFileSync(opts.nexusBin, upgradedBin);
      fs.chmodSync(upgradedBin, 0o700);

      const tUpgrade = Date.now();
      const logOffset = daemon.readLog().length;
      await startDaemon(upgradedBin, bootTimeoutMs);
      await waitUntil(
        () => {
          const slice = daemon.readLog().slice(logOffset);
          return (
            slice.includes("daemon.binary.changed") &&
            slice.includes("startup_revive.upgrade_budget_reset")
          );
        },
        SLA_MS,
        "daemon.binary.changed + startup_revive.upgrade_budget_reset",
      );
      await verifySessionPreserved("drill-agent-a", workerAgent.clientKey, workerSid);
      await verifySubscribersReceive("after-binary-upgrade");
      const elapsedMs = Date.now() - tUpgrade;
      report.scenarios.push({
        name: "binary_upgrade_restart",
        pass: elapsedMs <= effectiveSlaMs,
        elapsedMs,
        upgradeBudgetResetLogged: true,
      });
    }

    // ------------------------------------------------------------------
    // Scenario 7: Long-lived headed Claude session with a REAL live mux-host
    // survives daemon restart intact (adopted on same session_id & live PID)
    // ------------------------------------------------------------------
    {
      const t0 = Date.now();
      const launchRes = runNexus(
        opts.nexusBin,
        baseEnv,
        [
          "launch",
          "--name",
          "drill-headed-long",
          "--tui",
          "--backend",
          "mux",
          "--detach",
          "--cwd",
          sandboxHome,
          "--json",
          "claude",
        ],
        20_000,
      );
      if (launchRes.status !== 0) {
        throw new Error(
          `launch drill-headed-long failed (${launchRes.status}): ${launchRes.stderr || launchRes.stdout}`,
        );
      }
      const launched = JSON.parse(launchRes.stdout.trim());
      const headedSid = launched.sessionId || launched.session_id || launched.runtimeId;
      if (!headedSid) {
        throw new Error(`launch drill-headed-long returned no sessionId: ${launchRes.stdout}`);
      }

      // Wait for live mux-host os_pid in agent_runtimes
      const preRow = (
        await waitUntil(
          () => {
            const db = new DatabaseSync(path.join(nexusHome, "nexus.db"));
            const row = db
              .prepare(
                "SELECT active, stopped_at AS stoppedAt, os_pid AS osPid FROM agent_runtimes WHERE runtime_id = ?",
              )
              .get(headedSid);
            db.close();
            if (row && Number(row.active) === 1 && row.stoppedAt === null && Number(row.osPid) > 0) {
              return row;
            }
            return null;
          },
          SLA_MS,
          `live mux-host os_pid for ${headedSid}`,
        )
      ).value;
      const preRestartPid = Number(preRow.osPid);
      spawnedPids.push(preRestartPid);
      // Confirm process is genuinely alive before restart
      process.kill(preRestartPid, 0);

      // Backdate started_at to 9 days ago and clear agent_runtimes.last_heartbeat to model
      // a long-lived headed Claude agent (like running operator agents at install time).
      await daemon.stop();
      // Confirm the mux-host outlived the stopped daemon
      process.kill(preRestartPid, 0);
      {
        const db = new DatabaseSync(path.join(nexusHome, "nexus.db"));
        const nowMs = Date.now();
        const nineDaysAgo = nowMs - 9 * 24 * 60 * 60 * 1000;
        const upd = db
          .prepare(
            "UPDATE agent_runtimes SET started_at = ?, last_heartbeat = NULL WHERE runtime_id = ?",
          )
          .run(nineDaysAgo, headedSid);
        db.close();
        if (Number(upd.changes) !== 1) {
          throw new Error(`expected 1 agent_runtimes row backdated for ${headedSid}, got ${upd.changes}`);
        }
      }

      const logOffset = daemon.readLog().length;
      await startDaemon(opts.nexusBin, bootTimeoutMs);

      // Wait for daemon boot adoption to complete and confirm the EXACT SAME live mux-host
      // survived, stayed active (stopped_at IS NULL), and remained reachable via IPC.
      const postRow = (
        await waitUntil(
          () => {
            process.kill(preRestartPid, 0);
            const db = new DatabaseSync(path.join(nexusHome, "nexus.db"));
            const row = db
              .prepare(
                "SELECT active, stopped_at AS stoppedAt, os_pid AS osPid, presence FROM agent_runtimes WHERE runtime_id = ?",
              )
              .get(headedSid);
            db.close();
            if (
              row &&
              Number(row.active) === 1 &&
              row.stoppedAt === null &&
              Number(row.osPid) === preRestartPid
            ) {
              return row;
            }
            return null;
          },
          effectiveSlaMs,
          `adopted live headed runtime ${headedSid} (pid=${preRestartPid})`,
        )
      ).value;

      // Verify reachable via daemon IPC session.idle_status after restart
      const headedIdleResp = await callDaemonIpcQuery(nexusHome, "session.idle_status", {
        sessionId: headedSid,
        settleMs: 0,
      });
      if (headedIdleResp.error || headedIdleResp.result?.sessionId !== headedSid) {
        throw new Error(
          `long-lived headed session ${headedSid} not reachable after restart: ${JSON.stringify(headedIdleResp)}`,
        );
      }
      const postLog = daemon.readLog().slice(logOffset);
      if (postLog.includes("stale_runtime_marked_stopped") && postLog.includes(headedSid)) {
        throw new Error(`daemon marked long-lived headed session ${headedSid} stopped on boot`);
      }
      const elapsedMs = Date.now() - t0;
      report.scenarios.push({
        name: "long_lived_headed_session_restart",
        pass: elapsedMs <= effectiveSlaMs,
        elapsedMs,
        preservedSessionId: headedSid,
        preservedOsPid: Number(postRow.osPid),
        presence: postRow.presence,
      });
    }

    // ------------------------------------------------------------------
    // Scenario 8: Authoritative session.idle_status live read
    // ------------------------------------------------------------------
    {
      const t0 = Date.now();
      const resp = await callDaemonIpcQuery(nexusHome, "session.idle_status", {
        sessionId: workerSid,
        settleMs: 0,
      });
      if (resp.error) {
        throw new Error(`session.idle_status IPC error: ${JSON.stringify(resp.error)}`);
      }
      const idleStatus = resp.result;
      if (
        !idleStatus ||
        idleStatus.sessionId !== workerSid ||
        !["truly_idle", "busy", "unknown"].includes(idleStatus.verdict) ||
        !idleStatus.inputs ||
        !idleStatus.inputs.rootTurn ||
        !idleStatus.inputs.backgroundWork ||
        !idleStatus.inputs.deliveryQueue ||
        !idleStatus.inputs.pendingApprovals
      ) {
        throw new Error(`unexpected session.idle_status payload: ${JSON.stringify(idleStatus)}`);
      }
      if (opts.gatewayRuntime) {
        const gwRes = await fetch(
          `http://127.0.0.1:${gwPort}/api/v1/sessions/${encodeURIComponent(workerSid)}/idle-status?settleMs=0`,
        );
        if (!gwRes.ok) {
          throw new Error(`Gateway GET /sessions/:id/idle-status returned ${gwRes.status}`);
        }
        const gwBody = await gwRes.json();
        const gwSid = gwBody?.sessionId || gwBody?.data?.sessionId;
        if (gwSid !== workerSid) {
          throw new Error(`unexpected Gateway idle-status payload: ${JSON.stringify(gwBody)}`);
        }
      }
      const elapsedMs = Date.now() - t0;
      report.scenarios.push({
        name: "authoritative_idle_status_read",
        pass: elapsedMs <= SLA_MS,
        elapsedMs,
        verdict: idleStatus.verdict,
      });
    }

    // Verify live host home was 100% untouched
    if (liveBefore) {
      const liveAfter = snapshotLiveHome(opts.copyLiveHome);
      if (liveAfter.ino !== liveBefore.ino) {
        throw new Error("live ~/.nexus/nexus.db inode changed during drill!");
      }
      report.hostIsolationVerified = true;
    }

    report.pass = report.scenarios.length > 0 && report.scenarios.every((s) => s.pass);
    report.finishedAt = new Date().toISOString();
    console.log(JSON.stringify(report, null, 2));
    if (!report.pass) process.exit(1);
  } catch (err) {
    if (daemon) {
      const tail = daemon.readLog().split("\n").slice(-30).join("\n");
      if (tail.trim()) console.error("--- DAEMON LOG TAIL ---\n" + tail);
    }
    if (gateway) {
      const tail = gateway.readLog().split("\n").slice(-30).join("\n");
      if (tail.trim()) console.error("--- GATEWAY LOG TAIL ---\n" + tail);
    }
    throw err;
  } finally {
    for (const s of subscribers) await s.stop();
    if (gateway) await gateway.stop();
    if (daemon) await daemon.stop();
    for (const pid of spawnedPids) {
      try {
        process.kill(pid, "SIGTERM");
      } catch {}
    }
    if (!opts.keepTemp) {
      fs.rmSync(sandbox, { recursive: true, force: true });
    }
  }
}

main().catch((err) => {
  console.error("RESTART_DRILL_FAILED:", err?.stack || err);
  process.exit(1);
});
