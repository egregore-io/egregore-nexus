#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import process from "node:process";
import {
  TEST_AGENTS,
  buildSandboxConfig,
  buildSandboxEnv,
  ensureSandboxDirs,
  getSandboxStatus,
  launchTestAgents,
  parseAcceptanceMatrixOptions,
  startDaemon,
  startGateway,
  startLens,
  startMcpHub,
  stopAllServices,
  stopManagedService,
  stopTestAgents,
  wipeSandboxState,
} from "./nexus-sandbox-core.mjs";

const USAGE = `nexus-sandbox — Isolated standing Nexus + Proxy + Gateway + Lens sandbox (T-1864)

Usage:
  nexus-sandbox <command> [options]

Commands:
  up                 Create (if needed) and start Daemon + Proxy + Gateway + MCP Hub + Lens
  reset              One-command full teardown, wipe, recreate, and clean restart
  down               Stop all sandbox processes cleanly without wiping state
  status             Show live health, ports, paths, and test agent status
  agents <op>        Manage the 6 standing test agents (Claude, Codex, agy x headed/headless)
                       ops: list | up | down | status
  lens <op>          Manage sandbox Lens (ops: up | ui | down)
  env                Print shell exports (use: eval "$(nexus-sandbox env)")
  exec -- <cmd...>   Run any command inside the sandbox environment (isolated NEXUS_HOME + Lens)
  acceptance         Disposable Gateway lifecycle and recording matrix (Linux)
  smoke              Verify end-to-end health & live-isolation invariants (add --with-agents to test launches)

Common options:
  --name <name>          Sandbox instance name (default: "default"; gets its own root & ports)
  --root <abs-dir>       Override sandbox root directory (refuses ~/.nexus and live Lens dirs)
  --gateway-port <port>  Override Gateway port (refuses 4100-4110 and 9463)
  --nexus-bin <path>     Override nexus binary (e.g. a compiled T-1866 debug/release binary)
  --gateway-dir <dir>    Override Gateway package directory
  --proxy-dir <dir>      Override @egregore/nexus-proxy package directory
  --lens-dir <dir>       Override Lens checkout/release directory
  --no-lens              Skip starting Lens (fast Daemon + Proxy + Gateway + MCP Hub only)
  --ui                   Launch sandbox Lens as a visible desktop window (default: headless xvfb + CDP)
  --with-agents          Also launch test agents on up/reset/smoke
  --only <list>          Comma-separated harnesses or agent names (e.g. claude,codex,agy or sb-agy-headless)
  --mode <mode>          Agent mode filter: headed | headless | both (default: both)
  --token <bearer>       Optional sandbox Gateway bearer token (for calling agents API from inside an agent scope)
  --keep-down            With reset: wipe cleanly and leave stopped
  --json                 Emit machine-readable JSON
  -h, --help             Show this help

Examples:
  nexus-sandbox up
  nexus-sandbox reset
  nexus-sandbox up --name kalman --nexus-bin ./core/target/debug/nexus --no-lens
  nexus-sandbox agents up --only claude,codex,agy --mode both
  nexus-sandbox lens ui
  nexus-sandbox exec -- nexus members --json
`;

function parseArgs(argv) {
  const execIdx = argv.indexOf("--");
  const head = execIdx >= 0 ? argv.slice(0, execIdx) : argv;
  const execArgs = execIdx >= 0 ? argv.slice(execIdx + 1) : [];

  const positionals = [];
  const flags = {};
  for (let i = 0; i < head.length; i++) {
    const tok = head[i];
    if (tok === "-h" || tok === "--help") {
      flags.help = true;
    } else if (tok === "--json") {
      flags.json = true;
    } else if (tok === "--no-lens") {
      flags.noLens = true;
    } else if (tok === "--ui") {
      flags.ui = true;
    } else if (tok === "--with-agents") {
      flags.withAgents = true;
    } else if (tok === "--keep-down") {
      flags.keepDown = true;
    } else if (
      [
        "--name",
        "--root",
        "--gateway-port",
        "--mcp-port",
        "--lens-ui-port",
        "--lens-cdp-port",
        "--nexus-bin",
        "--gateway-dir",
        "--proxy-dir",
        "--lens-dir",
        "--only",
        "--mode",
        "--identities",
        "--token",
      ].includes(tok)
    ) {
      const val = head[++i];
      if (val === undefined) throw new Error(`Missing value for ${tok}`);
      const camel = tok.slice(2).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
      flags[camel] = val;
    } else if (tok.startsWith("-")) {
      throw new Error(`Unknown option: ${tok}`);
    } else {
      positionals.push(tok);
    }
  }
  return { positionals, flags, execArgs };
}

function shellQuote(value) {
  return `'${String(value).replace(/'/g, `'\\''`)}'`;
}

function printStatusHuman(st) {
  const badge = (ok) => (ok ? "UP  " : "DOWN");
  console.log(`Sandbox: ${st.name}`);
  console.log(`  Root:         ${st.sandboxRoot}`);
  console.log(`  NEXUS_HOME:   ${st.nexusHome}`);
  console.log(`  LENS_DATA:    ${st.lensDataHome}`);
  console.log(`  Workspace:    ${st.workspaceDir}`);
  console.log(`Services:`);
  console.log(`  Daemon:       ${badge(st.health.daemon)}  pid=${st.services.daemon.pid ?? "-"}`);
  console.log(
    `  Proxy:        ${badge(st.health.proxy)}  control=${st.endpoints.proxyControlPort ?? "-"} model=${st.endpoints.proxyModelPort ?? "-"}`,
  );
  console.log(
    `  Gateway:      ${badge(st.health.gateway)}  pid=${st.services.gateway.pid ?? "-"} url=${st.endpoints.gatewayUrl}`,
  );
  console.log(
    `  MCP Hub:      ${badge(st.health.mcpHub)}  pid=${st.services["mcp-hub"].pid ?? "-"} bind=${st.endpoints.mcpHubBind}`,
  );
  console.log(
    `  Lens:         ${badge(st.health.lens)}  pid=${st.services["lens-electron"].pid ?? "-"} cdp=${st.endpoints.lensCdpUrl} ui=${st.endpoints.lensUiUrl}`,
  );
  console.log(`Test agents (${st.testAgents.filter((a) => a.registered).length}/${st.testAgents.length} registered):`);
  for (const a of st.testAgents) {
    console.log(
      `  ${a.name.padEnd(20)} ${a.harness.padEnd(7)} ${a.mode.padEnd(9)} status=${a.status}${a.sessionId ? ` session=${a.sessionId}` : ""}`,
    );
  }
  console.log(
    `Isolation: live ~/.nexus untouched=${st.isolation.liveNexusUntouched}, non-live gateway port=${st.isolation.nonLiveGatewayPort}`,
  );
}

async function cmdUp(cfg, flags) {
  ensureSandboxDirs(cfg);
  await startDaemon(cfg);
  await startGateway(cfg);
  await startMcpHub(cfg);
  if (!flags.noLens) {
    await startLens(cfg, { ui: Boolean(flags.ui) });
  }
  let agentResults = null;
  if (flags.withAgents) {
    agentResults = await launchTestAgents(cfg, {
      only: flags.only || null,
      mode: flags.mode || "both",
    });
  }
  const st = await getSandboxStatus(cfg);
  if (flags.json) {
    console.log(JSON.stringify({ ok: true, status: st, launchedAgents: agentResults }, null, 2));
  } else {
    printStatusHuman(st);
  }
}

async function main() {
  const { positionals, flags, execArgs } = parseArgs(process.argv.slice(2));
  const cmd = positionals[0];
  if (flags.help || !cmd) {
    process.stdout.write(USAGE);
    process.exit(0);
  }

  if (cmd === "acceptance") {
    if (positionals.length !== 1 || execArgs.length) {
      throw new Error("Acceptance accepts only --mode, --identities, and --only and uses a fresh fixture token");
    }
    const { mode, identitiesList, only } = parseAcceptanceMatrixOptions(flags);
    for (const identitiesMode of identitiesList) {
      const result = spawnSync(
        "bash",
        [
          fileURLToPath(new URL("./nexus-sandbox-acceptance.sh", import.meta.url)),
          mode,
          identitiesMode,
          only,
        ],
        { stdio: "inherit" },
      );
      if ((result.status ?? 1) !== 0) {
        process.exitCode = result.status ?? 1;
        return;
      }
    }
    process.exitCode = 0;
    return;
  }

  const cfg = buildSandboxConfig({
    name: flags.name,
    root: flags.root,
    gatewayPort: flags.gatewayPort,
    mcpHubPort: flags.mcpPort,
    lensUiPort: flags.lensUiPort,
    lensCdpPort: flags.lensCdpPort,
    nexusBin: flags.nexusBin,
    gatewayDir: flags.gatewayDir,
    proxyDir: flags.proxyDir,
    lensDir: flags.lensDir,
    token: flags.token,
  });

  if (cmd === "up") {
    await cmdUp(cfg, flags);
    return;
  }

  if (cmd === "reset") {
    await wipeSandboxState(cfg);
    if (flags.keepDown) {
      const st = await getSandboxStatus(cfg);
      if (flags.json) console.log(JSON.stringify({ ok: true, wiped: true, status: st }, null, 2));
      else console.log(`Sandbox "${cfg.name}" wiped cleanly and kept stopped (${cfg.sandboxRoot}).`);
      return;
    }
    await cmdUp(cfg, flags);
    return;
  }

  if (cmd === "down") {
    const stopped = await stopAllServices(cfg);
    if (flags.json) console.log(JSON.stringify({ ok: true, stopped }, null, 2));
    else console.log(`Sandbox "${cfg.name}" stopped.`);
    return;
  }

  if (cmd === "status") {
    const st = await getSandboxStatus(cfg);
    if (flags.json) console.log(JSON.stringify(st, null, 2));
    else printStatusHuman(st);
    return;
  }

  if (cmd === "env") {
    ensureSandboxDirs(cfg);
    const env = buildSandboxEnv(cfg);
    const exportKeys = [
      "HOME",
      "PATH",
      "NEXUS_HOME",
      "NEXUS_GATEWAY_PORT",
      "NEXUS_GATEWAY_BIND",
      "NEXUS_GATEWAY_URL",
      "LENS_DATA_HOME",
      "EGREGORE_LENS_DATA_HOME",
      "LENS_ELECTRON_USER_DATA_DIR",
      "LENS_NEXUS_GATEWAY_URL",
      "LENS_MCP_HUB_STATE_DIR",
      "NEXUS_PROXY_PACKAGE_DIR",
      "NEXUS_RECORDING_PYTHON",
      "NEXUS_RECORDING_ROOT",
      "NEXUS_RECORDING_GATEWAY_URL",
      "NEXUS_RECORDING_ENABLED",
    ];
    if (flags.json) {
      const out = {};
      for (const k of exportKeys) if (env[k] !== undefined) out[k] = env[k];
      console.log(JSON.stringify(out, null, 2));
    } else {
      for (const k of exportKeys) {
        if (env[k] !== undefined) console.log(`export ${k}=${shellQuote(env[k])}`);
      }
    }
    return;
  }

  if (cmd === "exec") {
    const runArgs = execArgs.length > 0 ? execArgs : positionals.slice(1);
    if (runArgs.length === 0) {
      throw new Error("Usage: nexus-sandbox exec -- <command> [args...]");
    }
    ensureSandboxDirs(cfg);
    const env = buildSandboxEnv(cfg);
    const res = spawnSync(runArgs[0], runArgs.slice(1), {
      env,
      stdio: "inherit",
    });
    process.exit(res.status ?? 1);
  }

  if (cmd === "agents") {
    const op = positionals[1] || "status";
    if (op === "list") {
      if (flags.json) console.log(JSON.stringify(TEST_AGENTS, null, 2));
      else {
        for (const a of TEST_AGENTS) {
          console.log(`${a.name.padEnd(20)} ${a.harness.padEnd(7)} ${a.mode.padEnd(9)} ${a.role}`);
        }
      }
      return;
    }
    if (op === "up") {
      const results = await launchTestAgents(cfg, {
        only: flags.only || null,
        mode: flags.mode || "both",
      });
      if (flags.json) console.log(JSON.stringify({ ok: results.every((r) => r.ok), results }, null, 2));
      else {
        for (const r of results) {
          console.log(`${r.ok ? "OK  " : "FAIL"} ${r.name.padEnd(20)} ${r.harness}/${r.mode}${r.sessionId ? ` session=${r.sessionId}` : ""}${r.ok ? "" : ` err=${r.stderr}`}`);
        }
        if (results.some((r) => r.operatorDenied)) {
          console.log(
            "\nNote: Nexus T-1108 provenance refuses ambient local-operator CLI calls from inside a live agent cgroup/harness.\n" +
              "Run `nexus-sandbox agents up` from the operator's own terminal, or pass `--token <sandbox-bearer>`.",
          );
        }
      }
      if (!results.every((r) => r.ok)) process.exit(1);
      return;
    }
    if (op === "down") {
      const results = await stopTestAgents(cfg, {
        only: flags.only || null,
        mode: flags.mode || "both",
      });
      if (flags.json) console.log(JSON.stringify({ ok: true, results }, null, 2));
      else console.log(`Stopped ${results.length} sandbox test agent(s).`);
      return;
    }
    if (op === "status") {
      const st = await getSandboxStatus(cfg);
      if (flags.json) console.log(JSON.stringify(st.testAgents, null, 2));
      else {
        for (const a of st.testAgents) {
          console.log(`${a.name.padEnd(20)} ${a.harness.padEnd(7)} ${a.mode.padEnd(9)} status=${a.status}${a.sessionId ? ` session=${a.sessionId}` : ""}`);
        }
      }
      return;
    }
    throw new Error(`Unknown agents op "${op}": expected list | up | down | status`);
  }

  if (cmd === "lens") {
    const op = positionals[1] || "up";
    if (op === "up" || op === "ui" || op === "open") {
      ensureSandboxDirs(cfg);
      const res = await startLens(cfg, { ui: op === "ui" || op === "open" || Boolean(flags.ui) });
      const st = await getSandboxStatus(cfg);
      if (flags.json) console.log(JSON.stringify({ ok: true, lens: res, health: st.health }, null, 2));
      else console.log(`Sandbox Lens running (${res.ui ? "desktop UI" : "headless xvfb"}), pid=${res.pid}, cdp=${cfg.lensCdpUrl}`);
      return;
    }
    if (op === "down") {
      await stopManagedService(cfg, "lens-electron");
      await stopManagedService(cfg, "lens-static");
      if (flags.json) console.log(JSON.stringify({ ok: true, stopped: true }, null, 2));
      else console.log("Sandbox Lens stopped.");
      return;
    }
    throw new Error(`Unknown lens op "${op}": expected up | ui | open | down`);
  }

  if (cmd === "smoke") {
    const st = await getSandboxStatus(cfg);
    const checks = [
      ["isolation.liveNexusUntouched", st.isolation.liveNexusUntouched],
      ["isolation.nonLiveGatewayPort", st.isolation.nonLiveGatewayPort],
      ["daemon.ipc", st.health.daemon],
      ["proxy.supervised", st.health.proxy],
      ["gateway.http", st.health.gateway],
      ["mcpHub.listen", st.health.mcpHub],
      ...(!flags.noLens ? [["lens.cdp_and_bridge", st.health.lens]] : []),
    ];
    let agentLaunch = null;
    if (flags.withAgents) {
      agentLaunch = await launchTestAgents(cfg, {
        only: flags.only || null,
        mode: flags.mode || "both",
      });
      checks.push(["agents.launched", agentLaunch.every((r) => r.ok)]);
    }
    const ok = checks.every(([, pass]) => pass);
    if (flags.json) {
      console.log(JSON.stringify({ ok, checks: Object.fromEntries(checks), agentLaunch, status: st }, null, 2));
    } else {
      for (const [name, pass] of checks) {
        console.log(`${pass ? "PASS" : "FAIL"} ${name}`);
      }
    }
    if (!ok) process.exit(1);
    return;
  }

  throw new Error(`Unknown command "${cmd}". Run "nexus-sandbox --help" for usage.`);
}

main().catch((error) => {
  process.stderr.write(`nexus-sandbox: ${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
});
