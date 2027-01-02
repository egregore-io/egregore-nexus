import assert from "node:assert/strict";
import {
  chmodSync,
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, dirname, join, relative, resolve } from "node:path";
import { spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { startNexusDirectly } from "../lib/windows-commands.mjs";

const repositoryRoot = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const launchers = [
  {
    name: "@egregore/nexus-cli",
    path: join(repositoryRoot, "packages/nexus-cli/bin/nexus.mjs"),
    root: join(repositoryRoot, "packages/nexus-cli"),
  },
  {
    name: "@egregore/nexus-gateway",
    path: join(repositoryRoot, "gateway/scripts/nexus.mjs"),
    root: join(repositoryRoot, "gateway"),
  },
  {
    name: "@egregore/nexus",
    path: join(repositoryRoot, "packages/nexus/bin/nexus.mjs"),
    root: join(repositoryRoot, "packages/nexus"),
  },
];

for (const launcher of launchers) {
  test(`${launcher.name} stamps its top-level managed install context`, () => {
    const { report, executedLauncher, managedRoot } = runLauncher(launcher);

    assert.equal(report.NEXUS_INSTALL_METHOD, "npm");
    assert.equal(report.NEXUS_MANAGED_PACKAGE, launcher.name);
    assert.equal(report.NEXUS_MANAGED_PACKAGE_ROOT, managedRoot);
    assert.equal(report.NEXUS_LAUNCHER_PATH, executedLauncher);
    assert.match(report.NEXUS_NATIVE_BIN, /fake-nexus$/);
  });
}

test("direct CLI launcher ignores spoofed managed package environment", () => {
  const launcher = launchers[0];
  const { report } = runLauncher(launcher, {
    NEXUS_INSTALL_METHOD: "cargo",
    NEXUS_MANAGED_PACKAGE: "@egregore/nexus",
    NEXUS_MANAGED_PACKAGE_ROOT: "/tmp/not-the-running-package",
    NEXUS_LAUNCHER_PATH: "/tmp/not-the-running-launcher",
  });

  assert.equal(report.NEXUS_INSTALL_METHOD, "npm");
  assert.equal(report.NEXUS_MANAGED_PACKAGE, "@egregore/nexus-cli");
  assert.equal(report.NEXUS_MANAGED_PACKAGE_ROOT, resolve(launcher.root));
  assert.equal(report.NEXUS_LAUNCHER_PATH, resolve(launcher.path));
});

test("no Node stays between the shell and Nexus", { skip: !process.execve || process.platform === "win32" }, () => {
  const directory = mkdtempSync(join(tmpdir(), "nexus-direct-start-"));
  const executable = join(directory, "fake-nexus");
  writeFileSync(executable, '#!/bin/sh\nread line; echo "$$ $line $# $2"; exit 23\n', { mode: 0o755 });
  try {
    const result = spawnSync(process.execPath, [launchers[0].path, "agent", "two words"], {
      encoding: "utf8", input: "typed\n", env: { ...process.env, NEXUS_NATIVE_BIN: executable },
    });
    assert.equal(result.stdout.trim(), `${result.pid} typed 2 two words`);
    assert.equal(result.status, 23);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("npm's Windows commands start nexus.exe and stay npm's own", async () => {
  const npm = createRequire(join(dirname(npmCli()), "../package.json"));
  const prefix = mkdtempSync(join(tmpdir(), "nexus-windows-commands-"));
  const launcher = join(prefix, "node_modules/@egregore/nexus/bin/nexus.mjs");
  const native = join(prefix, "node_modules/@egregore/nexus/node_modules/@egregore/nexus-cli/native/nexus.exe");
  try {
    for (const file of [launcher, native]) { mkdirSync(dirname(file), { recursive: true }); copyFileSync(launchers[2].path, file); }
    await npm("cmd-shim")(launcher, join(prefix, "nexus"));
    for (let run = 0; run < 2; run += 1) startNexusDirectly({ prefix, nativeBinary: native, nodeBinary: process.execPath });
    for (const file of ["nexus", "nexus.cmd", "nexus.ps1"]) {
      // npm refuses to update or remove a command in which it does not find its own package.
      const target = await npm("read-cmd-shim")(join(prefix, file));
      assert.equal(target.replaceAll("\\", "/"), "node_modules/@egregore/nexus/bin/nexus.mjs");
      assert.equal(readFileSync(join(prefix, file), "utf8").split("without Node in between").length, 2);
    }
  } finally { rmSync(prefix, { recursive: true, force: true }); }
});

test("the Windows commands leave the start to npm while an older daemon waits", { skip: process.platform !== "win32" }, async () => {
  const npm = createRequire(join(dirname(npmCli()), "../package.json"));
  const prefix = mkdtempSync(join(tmpdir(), "nexus windows start "));
  const launcher = join(prefix, "node_modules/@egregore/nexus/bin/nexus.mjs");
  const native = join(prefix, "node_modules/@egregore/nexus/node_modules/@egregore/nexus-cli/native/nexus.exe");
  const [home, profile] = ["home", "profile"].map((name) => join(prefix, name));
  try {
    for (const directory of [dirname(launcher), dirname(native), join(home, ".nexus"), profile]) mkdirSync(directory, { recursive: true });
    writeFileSync(launcher, '#!/usr/bin/env node\nconsole.log("through npm");process.exit(7);\n');
    copyFileSync(process.execPath, native);
    await npm("cmd-shim")(launcher, join(prefix, "nexus"));
    startNexusDirectly({ prefix, nativeBinary: native, nodeBinary: process.execPath });
    const report = join(prefix, "report.mjs");
    writeFileSync(report, "console.log(process.env.NEXUS_MANAGED_PACKAGE, process.argv[2]);process.exit(7);");
    const env = { ...process.env, HOME: home, USERPROFILE: profile, NEXUS_HOME: "" };
    const start = () => [["cmd.exe", "/d", "/c", "nexus.cmd"], ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "nexus.ps1"]]
      .map(([program, ...args]) => {
        const result = spawnSync(program, [...args, "report.mjs", "two words"], { cwd: prefix, encoding: "utf8", env });
        return `${result.stdout.trim()} ${result.status}`;
      });
    assert.deepEqual(start(), ["@egregore/nexus two words 7", "@egregore/nexus two words 7"]);
    writeFileSync(join(home, ".nexus/.daemon-upgrade-pending.json"), "{}");
    assert.deepEqual(start(), ["through npm 7", "through npm 7"]);
  } finally { rmSync(prefix, { recursive: true, force: true }); }
});

function runLauncher(launcher, overrides = {}) {
  const directory = mkdtempSync(join(tmpdir(), "nexus-install-context-"));
  const executable = join(directory, "fake-nexus");
  const output = join(directory, "env.json");
  let executedLauncher = resolve(launcher.path);
  let managedRoot = resolve(launcher.root);
  // Both forwarding packages need their declared CLI dependency. Construct the package
  // fixture explicitly; a fresh release checkout has no workspace node_modules yet.
  if (launcher.name !== "@egregore/nexus-cli") {
    managedRoot = join(directory, "nexus-package");
    executedLauncher = join(managedRoot, relative(launcher.root, launcher.path));
    mkdirSync(dirname(executedLauncher), { recursive: true });
    mkdirSync(join(managedRoot, "node_modules/@egregore"), { recursive: true });
    copyFileSync(launcher.path, executedLauncher);
    symlinkSync(
      join(repositoryRoot, "packages/nexus-cli"),
      join(managedRoot, "node_modules/@egregore/nexus-cli"),
      "dir",
    );
  }
  writeFileSync(
    executable,
    `#!/bin/sh\nnode -e 'const fs=require("node:fs"); const keys=["NEXUS_INSTALL_METHOD","NEXUS_MANAGED_PACKAGE","NEXUS_MANAGED_PACKAGE_ROOT","NEXUS_LAUNCHER_PATH","NEXUS_NATIVE_BIN"]; fs.writeFileSync(process.argv[1], JSON.stringify(Object.fromEntries(keys.map((key)=>[key,process.env[key]]))))' "${output}"\n`,
  );
  chmodSync(executable, 0o755);
  try {
    const result = spawnSync(process.execPath, [executedLauncher, "--version"], {
      encoding: "utf8",
      env: {
        ...process.env,
        ...overrides,
        NEXUS_NATIVE_BIN: executable,
      },
    });
    assert.equal(result.status, 0, result.stderr || result.stdout);
    return {
      report: JSON.parse(readFileSync(output, "utf8")),
      executedLauncher,
      managedRoot,
    };
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

function npmCli() {
  const candidates = [
    process.env.npm_execpath,
    join(dirname(process.execPath), "node_modules/npm/bin/npm-cli.js"),
    join(dirname(process.execPath), "../lib/node_modules/npm/bin/npm-cli.js"),
    ...(process.env.PATH ?? "").split(delimiter).flatMap(directory => [
      join(directory, "npm"), join(directory, "node_modules/npm/bin/npm-cli.js"),
    ]),
  ];
  for (const candidate of candidates.filter(Boolean)) {
    try {
      const path = realpathSync(candidate);
      if (/[/\\]npm-cli\.js$/.test(path)) return path;
    } catch { /* Try the next locally installed npm entry. */ }
  }
  throw new Error("fixture requires the locally installed npm CLI");
}
