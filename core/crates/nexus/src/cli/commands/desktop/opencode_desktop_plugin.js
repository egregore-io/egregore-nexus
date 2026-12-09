// Nexus Desktop Bridge — global OpenCode v2.4+ plugin (T-1124).
//
// Loaded in-process by OpenCode Desktop and hand-started OpenCode CLI from
// ~/.config/opencode/plugins/nexus-desktop-bridge.js.
//
// Safety invariants:
// - Inert whenever NEXUS_OPENCODE_BRIDGE_URL is set (Nexus-launched OpenCode
//   already has its own daemon-owned plugin bridge).
// - Spawns `nexus desktop bridge --mode stdio` which auto-registers the
//   external desktop identity (harness=other), subscribes to its durable Nexus
//   inbox, and pushes one JSON line per batch.
// - Calls `ctx.session.prompt({ sessionID, text })` directly in-process to wake
//   idle or busy OpenCode sessions, and writes `{"type":"ack","batchId":...}`
//   ONLY AFTER `ctx.session.prompt` resolves cleanly.
// - On error or missing active session, writes `{"type":"nack",...}` so Nexus
//   never drops or prematurely acks an undelivered message.

import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const PLUGIN_ID = "nexus-desktop-bridge";
const MAX_RESTART_BACKOFF_MS = 15_000;
const activeBridges = new Map();

function log(message) {
  process.stderr.write(`[${PLUGIN_ID}] ${message}\n`);
}

function loadConfig() {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const configPath =
    process.env.NEXUS_DESKTOP_CONFIG?.trim() ||
    path.resolve(here, "..", "nexus-desktop.json");
  let fileCfg = {};
  try {
    if (fs.existsSync(configPath)) {
      fileCfg = JSON.parse(fs.readFileSync(configPath, "utf8"));
    }
  } catch (err) {
    log(`failed to read ${configPath}: ${err?.message || err}`);
  }
  const name = process.env.NEXUS_DESKTOP_NAME?.trim() || String(fileCfg.name || "").trim();
  const project =
    process.env.NEXUS_DESKTOP_PROJECT?.trim() || String(fileCfg.project || "default").trim();
  const clientKey =
    process.env.NEXUS_DESKTOP_CLIENT_KEY?.trim() || String(fileCfg.clientKey || "").trim();
  const nexusBin =
    process.env.NEXUS_DESKTOP_CLI?.trim() || String(fileCfg.nexusBin || "nexus").trim();
  const nexusHome =
    process.env.NEXUS_HOME?.trim() || String(fileCfg.nexusHome || "").trim();
  const directory = String(fileCfg.directory || "").trim();
  return { name, project, clientKey, nexusBin, nexusHome, directory };
}

function pickRootSessionId(listResult) {
  const rows = Array.isArray(listResult?.data) ? listResult.data : [];
  let best = null;
  for (const row of rows) {
    if (!row || typeof row.id !== "string" || !row.id) continue;
    if (row.parentID) continue;
    const updated = Number(row?.time?.updated ?? row?.time?.created ?? 0);
    if (!best || updated >= best.updated) {
      best = { id: row.id, updated };
    }
  }
  return best ? best.id : null;
}

function extractRawSessionIdFromEvent(ev) {
  const data = ev?.data;
  if (!data || typeof data !== "object") return null;
  if (data.parentID || data.info?.parentID) return null;
  const candidate = data.sessionID || data.info?.id || (String(ev?.type || "").startsWith("session.") ? data.id : null);
  return typeof candidate === "string" && candidate.length > 0 ? candidate : null;
}

function extractSessionIdFromEvent(ev) {
  if (ev?.type === "session.deleted") return null;
  return extractRawSessionIdFromEvent(ev);
}

function extractDeletedSessionId(ev) {
  if (ev?.type !== "session.deleted") return null;
  return extractRawSessionIdFromEvent(ev);
}

export default {
  id: PLUGIN_ID,
  setup: async (ctx) => {
    // Never interfere with Nexus-launched OpenCode runtimes.
    if (process.env.NEXUS_OPENCODE_BRIDGE_URL?.trim()) {
      return;
    }

    const cfg = loadConfig();
    if (!cfg.name) {
      log("no agent name configured in nexus-desktop.json or NEXUS_DESKTOP_NAME; plugin inert");
      return;
    }

    const directory = String(ctx?.location?.directory || "").trim();
    if (cfg.directory && directory && path.resolve(cfg.directory) !== path.resolve(directory)) {
      return;
    }

    const effectiveClientKey = cfg.clientKey || `mcp:${cfg.name}`;
    const bridgeKey = `${cfg.nexusHome}\0${cfg.project}\0${effectiveClientKey}`;
    if (activeBridges.has(bridgeKey)) {
      log(
        `bridge already active for ${effectiveClientKey}; skipping duplicate setup for ${directory || "(no directory)"}`,
      );
      return;
    }
    const bridgeToken = Symbol(bridgeKey);
    activeBridges.set(bridgeKey, bridgeToken);

    let activeSessionId = null;
    let stopped = false;
    let child = null;
    let restartTimer = null;
    let restartDelayMs = 1_000;
    let inflight = Promise.resolve();

    async function refreshActiveSession() {
      try {
        const listed = await ctx.session.list();
        const found = pickRootSessionId(listed);
        activeSessionId = found || null;
      } catch (err) {
        log(`session.list failed: ${err?.message || err}`);
      }
      return activeSessionId;
    }

    function sendReply(proc, obj) {
      if (!proc || !proc.stdin || proc.stdin.destroyed) return;
      try {
        proc.stdin.write(`${JSON.stringify(obj)}\n`);
      } catch (err) {
        log(`failed to write reply to bridge stdin: ${err?.message || err}`);
      }
    }

    async function handleBridgeLine(proc, line) {
      let msg;
      try {
        msg = JSON.parse(line);
      } catch {
        return;
      }
      if (!msg || msg.type !== "batch" || typeof msg.batchId !== "string") {
        return;
      }
      const text = typeof msg.text === "string" ? msg.text : "";
      const sid = activeSessionId || (await refreshActiveSession());
      if (!sid) {
        sendReply(proc, {
          type: "nack",
          batchId: msg.batchId,
          error: "no active OpenCode session yet",
        });
        return;
      }
      try {
        await ctx.session.prompt({ sessionID: sid, text });
        sendReply(proc, { type: "ack", batchId: msg.batchId });
      } catch (err) {
        if (activeSessionId === sid) {
          activeSessionId = null;
        }
        log(`session.prompt(${sid}) failed: ${err?.message || err}`);
        sendReply(proc, {
          type: "nack",
          batchId: msg.batchId,
          error: String(err?.message || err),
        });
      }
    }

    function stopBridge() {
      stopped = true;
      if (activeBridges.get(bridgeKey) === bridgeToken) {
        activeBridges.delete(bridgeKey);
      }
      if (restartTimer) {
        clearTimeout(restartTimer);
        restartTimer = null;
      }
      const proc = child;
      child = null;
      if (!proc) return;
      try {
        if (proc.stdin && !proc.stdin.destroyed) proc.stdin.end();
      } catch {}
      setTimeout(() => {
        try {
          if (proc.exitCode === null) proc.kill("SIGTERM");
        } catch {}
      }, 500);
    }

    function startBridge() {
      if (stopped || child) return;
      const args = [
        "desktop",
        "bridge",
        "--mode",
        "stdio",
        "--as",
        cfg.name,
        "--project",
        cfg.project,
      ];
      if (cfg.clientKey) {
        args.push("--client-key", cfg.clientKey);
      }
      if (directory) {
        args.push("--cwd", directory);
      }
      const env = { ...process.env };
      if (cfg.nexusHome) {
        env.NEXUS_HOME = cfg.nexusHome;
      }
      let proc;
      try {
        proc = spawn(cfg.nexusBin, args, {
          stdio: ["pipe", "pipe", "pipe"],
          env,
        });
      } catch (err) {
        log(`failed to spawn ${cfg.nexusBin}: ${err?.message || err}`);
        scheduleRestart();
        return;
      }
      child = proc;
      let stdoutBuf = "";
      proc.stdout.setEncoding("utf8");
      proc.stdout.on("data", (chunk) => {
        restartDelayMs = 1_000;
        stdoutBuf += chunk;
        let idx;
        while ((idx = stdoutBuf.indexOf("\n")) !== -1) {
          const line = stdoutBuf.slice(0, idx).trim();
          stdoutBuf = stdoutBuf.slice(idx + 1);
          if (!line) continue;
          inflight = inflight
            .then(() => handleBridgeLine(proc, line))
            .catch((err) => {
              log(`unexpected error handling bridge line: ${err?.message || err}`);
            });
        }
      });
      proc.stderr.setEncoding("utf8");
      proc.stderr.on("data", (chunk) => {
        for (const line of chunk.split("\n")) {
          const trimmed = line.trim();
          if (trimmed) log(`bridge: ${trimmed}`);
        }
      });
      proc.on("exit", (code, signal) => {
        if (child === proc) child = null;
        if (!stopped) {
          log(`bridge exited (code=${code}, signal=${signal}); restarting`);
          scheduleRestart();
        }
      });
    }

    function scheduleRestart() {
      if (stopped || restartTimer) return;
      const delay = restartDelayMs;
      restartDelayMs = Math.min(restartDelayMs * 2, MAX_RESTART_BACKOFF_MS);
      restartTimer = setTimeout(() => {
        restartTimer = null;
        startBridge();
      }, delay);
    }

    try {
      await refreshActiveSession();

      if (ctx?.event && typeof ctx.event.subscribe === "function") {
        const sub = ctx.event.subscribe();
        if (sub && sub[Symbol.asyncIterator]) {
          (async () => {
            try {
              for await (const ev of sub) {
                if (ev?.type === "location.shutdown") {
                  stopBridge();
                  break;
                }
                if (ev?.type === "session.deleted") {
                  const deletedId = extractDeletedSessionId(ev);
                  if (deletedId && activeSessionId === deletedId) {
                    activeSessionId = null;
                  }
                  continue;
                }
                const sid = extractSessionIdFromEvent(ev);
                if (sid) activeSessionId = sid;
              }
            } catch (err) {
              if (!stopped) log(`event stream ended: ${err?.message || err}`);
            }
          })();
        }
      }

      process.once("exit", stopBridge);
      startBridge();
    } catch (err) {
      stopBridge();
      throw err;
    }
  },
};
