import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { pathGuidance } from "../lib/path-guidance.mjs";
import { reconcileRunningDaemon } from "../../nexus/scripts/provision-runtime.mjs";

function makeTempDir(prefix) {
  return mkdtempSync(join(tmpdir(), prefix));
}

test("pathGuidance ignores npm lifecycle node_modules/.bin entries under @egregore/nexus", () => {
  const prefix = "/opt/npm-global";
  const binDir = `${prefix}/bin`;
  const lifecycleBin = `${prefix}/lib/node_modules/@egregore/nexus/node_modules/.bin`;
  const guidance = pathGuidance({
    platform: "linux",
    shell: "/bin/bash",
    pathValue: `${lifecycleBin}:${binDir}:/usr/bin`,
    prefix,
    home: "/home/tester",
    probeExecutable: (p) => p === `${lifecycleBin}/nexus` || p === `${binDir}/nexus`,
    resolveRealpath: (p) => p,
  });
  assert.equal(guidance, null);
});

test("reconcileRunningDaemon prints one-command notice when systemd user unit points elsewhere", () => {
  const root = makeTempDir("nexus-reconcile-systemd-");
  try {
    const nexusHome = join(root, ".nexus");
    const xdgConfig = join(root, ".config");
    const unitDir = join(xdgConfig, "systemd", "user");
    mkdirSync(nexusHome, { recursive: true });
    mkdirSync(unitDir, { recursive: true });

    const foreignBin = join(root, "local-runtime", "nexus");
    const npmBin = join(root, "npm-global", "nexus");
    mkdirSync(join(root, "local-runtime"), { recursive: true });
    mkdirSync(join(root, "npm-global"), { recursive: true });
    writeFileSync(foreignBin, "#!/bin/sh\n");
    writeFileSync(npmBin, "#!/bin/sh\n");
    writeFileSync(
      join(unitDir, "nexus-daemon.service"),
      `[Service]\nExecStart=${foreignBin} daemon run\n`,
    );
    writeFileSync(join(nexusHome, "daemon.pid"), `${process.pid}\n`);

    let out = "";
    let err = "";
    let spawnCalled = false;
    const res = reconcileRunningDaemon({
      nexusHome,
      nativeBinary: npmBin,
      platform: "linux",
      env: { HOME: root, XDG_CONFIG_HOME: xdgConfig },
      stdout: { write: (s) => { out += s; } },
      stderr: { write: (s) => { err += s; } },
      spawnSyncImpl: () => { spawnCalled = true; return { status: 0 }; },
    });

    assert.equal(res.status, "foreign_systemd_unit");
    assert.equal(spawnCalled, false);
    assert.match(out, /nexus-daemon\.service/);
    assert.match(out, /nexus daemon install/);
    assert.equal(err, "");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("reconcileRunningDaemon restarts running self-managed daemon onto new binary", () => {
  const root = makeTempDir("nexus-reconcile-restart-");
  try {
    const nexusHome = join(root, ".nexus");
    mkdirSync(nexusHome, { recursive: true });
    const npmBin = join(root, "nexus");
    writeFileSync(npmBin, "#!/bin/sh\n");
    writeFileSync(join(nexusHome, "daemon.pid"), `${process.pid}\n`);

    let out = "";
    let spawnArgs = null;
    const res = reconcileRunningDaemon({
      nexusHome,
      nativeBinary: npmBin,
      platform: "linux",
      env: { HOME: root, XDG_CONFIG_HOME: join(root, ".config") },
      stdout: { write: (s) => { out += s; } },
      stderr: { write: () => {} },
      spawnSyncImpl: (bin, args) => {
        spawnArgs = { bin, args };
        return { status: 0, stdout: "", stderr: "" };
      },
    });

    assert.equal(res.status, "restarted");
    assert.deepEqual(spawnArgs, { bin: npmBin, args: ["daemon", "restart"] });
    assert.match(out, /restarted the running daemon/i);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("reconcileRunningDaemon writes upgrade-pending marker and banner when restart fails", () => {
  const root = makeTempDir("nexus-reconcile-fail-");
  try {
    const nexusHome = join(root, ".nexus");
    mkdirSync(nexusHome, { recursive: true });
    const npmBin = join(root, "nexus");
    writeFileSync(npmBin, "#!/bin/sh\n");
    writeFileSync(join(nexusHome, "daemon.pid"), `${process.pid}\n`);

    let err = "";
    const res = reconcileRunningDaemon({
      nexusHome,
      nativeBinary: npmBin,
      installedVersion: "0.3.0",
      platform: "linux",
      env: { HOME: root, XDG_CONFIG_HOME: join(root, ".config") },
      stdout: { write: () => {} },
      stderr: { write: (s) => { err += s; } },
      spawnSyncImpl: () => ({ status: 1, stdout: "", stderr: "permission denied" }),
    });

    assert.equal(res.status, "restart_failed");
    assert.match(err, /WARNING: An older Nexus daemon/);
    assert.match(err, /nexus daemon stop/);
    const marker = JSON.parse(readFileSync(join(nexusHome, ".daemon-upgrade-pending.json"), "utf8"));
    assert.equal(marker.pid, process.pid);
    assert.equal(marker.installedVersion, "0.3.0");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
