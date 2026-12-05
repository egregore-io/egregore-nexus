import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, cpSync, mkdtempSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { platformTarget } from "../lib/platform-target.mjs";
import { profileFiles } from "../lib/path-setup.mjs";

import { findOtherNexusBinaries, pathGuidance } from "../lib/path-guidance.mjs";

const postinstall = fileURLToPath(new URL("../scripts/postinstall.mjs", import.meta.url));
const noOtherBinaries = () => false;

test("stays silent when the Unix global npm bin directory is already on PATH", () => {
  assert.equal(pathGuidance({
    platform: "linux",
    shell: "/usr/bin/zsh",
    pathValue: "/usr/local/bin:/opt/egregore/bin:/usr/bin",
    prefix: "/opt/egregore",
    home: "/home/ada",
    probeExecutable: noOtherBinaries,
  }), null);
});

test("prints an exact Bash profile command when the global bin directory is missing", () => {
  const guidance = pathGuidance({
    platform: "linux",
    shell: "/bin/bash",
    pathValue: "/usr/bin:/bin",
    prefix: "/home/ada/.npm-global",
    home: "/home/ada",
    probeExecutable: noOtherBinaries,
  });

  assert.match(guidance, /not on PATH/);
  assert.match(guidance, /\.bashrc/);
  assert.match(guidance, /\/home\/ada\/\.npm-global\/bin/);
  assert.match(guidance, /source "\$HOME\/\.bashrc"/);
});

test("uses the native Zsh and Fish profile commands", () => {
  const zsh = pathGuidance({
    platform: "darwin",
    shell: "/bin/zsh",
    pathValue: "/usr/bin",
    prefix: "/Users/ada/.npm-global",
    home: "/Users/ada",
    probeExecutable: noOtherBinaries,
  });
  const fish = pathGuidance({
    platform: "linux",
    shell: "/usr/bin/fish",
    pathValue: "/usr/bin",
    prefix: "/home/ada/.npm-global",
    home: "/home/ada",
    probeExecutable: noOtherBinaries,
  });

  assert.match(zsh, /\.zshrc/);
  assert.match(zsh, /source "\$HOME\/\.zshrc"/);
  assert.match(fish, /fish_add_path --universal/);
  assert.doesNotMatch(fish, /\.bashrc|\.zshrc/);
});

test("prints a user-scoped PowerShell PATH command on Windows", () => {
  const guidance = pathGuidance({
    platform: "win32",
    shell: undefined,
    pathValue: String.raw`C:\Windows\System32;C:\Program Files\nodejs`,
    prefix: String.raw`C:\Users\Ada\AppData\Roaming\npm`,
    home: String.raw`C:\Users\Ada`,
    probeExecutable: noOtherBinaries,
  });

  assert.match(guidance, /PowerShell/);
  assert.match(guidance, /SetEnvironmentVariable/);
  assert.match(guidance, /'User'/);
  assert.match(guidance, /C:\\Users\\Ada\\AppData\\Roaming\\npm/);
  assert.doesNotMatch(guidance, /\.TrimEnd/, "an empty Windows user PATH must not throw");
});

test("Windows PATH comparison is case-insensitive", () => {
  assert.equal(pathGuidance({
    platform: "win32",
    shell: undefined,
    pathValue: String.raw`C:\WINDOWS;C:\USERS\ADA\APPDATA\ROAMING\NPM`,
    prefix: String.raw`C:\Users\Ada\AppData\Roaming\npm`,
    home: String.raw`C:\Users\Ada`,
    probeExecutable: noOtherBinaries,
  }), null);
});

test("warns when an older nexus binary appears ahead of or behind the installed bin dir on PATH", () => {
  const existing = new Set([
    "/home/ada/.local/share/nexus/core-runtime/20261201-old/nexus",
    "/home/ada/.cargo/bin/nexus",
    "/home/ada/.npm-global/bin/nexus",
  ]);
  const guidance = pathGuidance({
    platform: "linux",
    shell: "/bin/zsh",
    pathValue: [
      "/home/ada/.local/share/nexus/core-runtime/20261201-old",
      "/home/ada/.npm-global/bin",
      "/home/ada/.cargo/bin",
    ].join(":"),
    prefix: "/home/ada/.npm-global",
    home: "/home/ada",
    probeExecutable: (p) => existing.has(p),
    resolveRealpath: (p) => p,
  });

  assert.ok(guidance, "expected shadowed/shadowing PATH warning");
  assert.match(guidance, /ahead of \/home\/ada\/\.npm-global\/bin on PATH/);
  assert.match(guidance, /20261201-old\/nexus/);
  assert.match(guidance, /shadowed behind \/home\/ada\/\.npm-global\/bin on PATH/);
  assert.match(guidance, /\.cargo\/bin\/nexus/);
  assert.doesNotMatch(guidance, /not on PATH/);
});

test("warns about stale shadowed binaries on Windows and ignores symlinks to the same target", () => {
  const win = findOtherNexusBinaries({
    platform: "win32",
    pathValue: String.raw`C:\Users\Ada\AppData\Roaming\npm;C:\Users\Ada\.cargo\bin`,
    binDir: String.raw`C:\Users\Ada\AppData\Roaming\npm`,
    probeExecutable: (p) => p.toLowerCase().endsWith(String.raw`\.cargo\bin\nexus.exe`),
    resolveRealpath: (p) => p,
  });
  assert.deepEqual(win.preceding, []);
  assert.equal(win.trailing.length, 1);
  assert.match(win.trailing[0], /nexus\.exe$/i);

  // A symlink on PATH pointing to the exact same real binary as binDir/nexus is NOT a conflict.
  const sameReal = pathGuidance({
    platform: "linux",
    shell: "/bin/bash",
    pathValue: "/opt/nexus/bin:/usr/local/bin",
    prefix: "/opt/nexus",
    home: "/home/ada",
    probeExecutable: (p) => p === "/usr/local/bin/nexus" || p === "/opt/nexus/bin/nexus",
    resolveRealpath: () => "/opt/nexus/bin/nexus",
  });
  assert.equal(sameReal, null);
});

test("postinstall emits missing-PATH guidance and shadowed-binary warnings only for global installs", () => {
  const tempRoot = mkdtempSync(join(tmpdir(), "nx-path-guidance-"));
  try {
    const cleanBin = join(tempRoot, "clean-bin");
    const prefix = join(tempRoot, "npm-global");
    const installedBin = join(prefix, "bin");
    const staleCargoBin = join(tempRoot, "cargo-bin");
    const aliasBin = join(tempRoot, "alias-bin");
    for (const dir of [cleanBin, installedBin, staleCargoBin, aliasBin]) {
      mkdirSync(dir, { recursive: true });
    }
    const installedExe = join(installedBin, "nexus");
    const staleExe = join(staleCargoBin, "nexus");
    writeFileSync(installedExe, "#!/bin/sh\nexit 0\n");
    writeFileSync(staleExe, "#!/bin/sh\nexit 0\n");
    chmodSync(installedExe, 0o755);
    chmodSync(staleExe, 0o755);
    symlinkSync(installedExe, join(aliasBin, "nexus"));

    const globalMissing = runPostinstall({
      npm_config_global: "true",
      npm_config_prefix: prefix,
      PATH: cleanBin,
      SHELL: "/bin/bash",
      HOME: tempRoot,
    });
    const localMissing = runPostinstall({
      npm_config_global: "false",
      npm_config_prefix: prefix,
      PATH: `${cleanBin}:${staleCargoBin}`,
      SHELL: "/bin/bash",
      HOME: tempRoot,
    });
    const globalPresentClean = runPostinstall({
      npm_config_global: "true",
      npm_config_prefix: prefix,
      PATH: `${installedBin}:${aliasBin}:${cleanBin}`,
      SHELL: "/bin/bash",
      HOME: tempRoot,
    });
    const globalPresentShadowed = runPostinstall({
      npm_config_global: "true",
      npm_config_prefix: prefix,
      PATH: `${installedBin}:${staleCargoBin}`,
      SHELL: "/bin/bash",
      HOME: tempRoot,
    });

    assert.equal(globalMissing.status, 0);
    assert.match(globalMissing.stdout, /npm-global\/bin/);
    assert.equal(localMissing.status, 0);
    assert.equal(localMissing.stdout, "");
    assert.equal(globalPresentClean.status, 0);
    assert.equal(globalPresentClean.stdout, "");
    assert.equal(globalPresentShadowed.status, 0);
    assert.match(globalPresentShadowed.stdout, /shadowed behind/);
    assert.match(globalPresentShadowed.stdout, /cargo-bin\/nexus/);
  } finally {
    rmSync(tempRoot, { recursive: true, force: true });
  }
});

function runPostinstall(overrides) {
  // PATH behavior is independent of native distribution, but postinstall now correctly requires
  // its exact selected optional package. Supply that dependency in a disposable facade fixture.
  const root = mkdtempSync(join(tmpdir(), "nx-postinstall-path-fixture-"));
  try {
    const source = dirname(dirname(postinstall));
    for (const path of ["lib", "scripts"]) cpSync(join(source, path), join(root, path), { recursive: true });
    const target = platformTarget({ platform: process.platform, arch: process.arch,
      glibcVersionRuntime: process.platform === "linux" ? process.report.getReport().header.glibcVersionRuntime : undefined });
    const version = JSON.parse(readFileSync(join(source, "package.json"))).version;
    const name = `@egregore/nexus-cli-${target}`;
    writeFileSync(join(root, "package.json"), JSON.stringify({ name: "@egregore/nexus-cli", version,
      optionalDependencies: { [name]: version } }));
    const optional = join(root, "node_modules", name);
    const binary = join(optional, "bin", process.platform === "win32" ? "nexus.exe" : "nexus");
    mkdirSync(dirname(binary), { recursive: true });
    const bytes = Buffer.from("path-guidance-native-fixture");
    writeFileSync(binary, bytes); chmodSync(binary, 0o755);
    writeFileSync(join(optional, "package.json"), JSON.stringify({ name, version,
      os: [process.platform], cpu: [process.arch], ...(process.platform === "linux" ? { libc: ["glibc"] } : {}) }));
    writeFileSync(join(optional, "integrity.json"), JSON.stringify({ version, target,
      sha256: createHash("sha256").update(bytes).digest("hex") }));
    return spawnSync(process.execPath, [join(root, "scripts/postinstall.mjs")], {
      encoding: "utf8", env: { ...process.env, ...overrides },
    });
  } finally { rmSync(root, { recursive: true, force: true }); }
}

test("global npm install makes Nexus available in fresh Bash shells without duplicating its PATH line", {
  skip: !["linux", "darwin"].includes(process.platform) || process.getuid?.() === 0,
}, () => {
  const home = mkdtempSync(join(tmpdir(), "nx-path-setup-"));
  try {
    const prefix = join(home, "Milan's packages");
    const bin = join(prefix, "bin");
    mkdirSync(bin, { recursive: true });
    writeFileSync(join(bin, "nexus"), "#!/bin/sh\nprintf 'found\\n'\n", { mode: 0o755 });
    writeFileSync(join(home, ".bash_profile"), "# my login profile\n", { mode: 0o600 });
    const env = {
      npm_config_global: "true", npm_config_prefix: prefix,
      PATH: "/usr/bin:/bin", SHELL: "/bin/bash", HOME: home,
    };
    for (let i = 0; i < 2; i++) assert.equal(runPostinstall(env).status, 0);
    for (const profile of [".bashrc", ".bash_profile"]) {
      assert.equal(readFileSync(join(home, profile), "utf8").match(/Egregore Nexus npm PATH/g)?.length, 1);
      const shell = spawnSync("/bin/bash", [
        "--noprofile", "--norc", "-c", '. "$HOME/$1"; nexus', "bash", profile,
      ], { env, encoding: "utf8" });
      assert.equal(shell.status, 0, shell.stderr);
      assert.equal(shell.stdout, "found\n");
    }
    assert.match(readFileSync(join(home, ".bash_profile"), "utf8"), /^# my login profile\n/);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
});

test("global npm install leaves a symlinked shell profile untouched", {
  skip: !["linux", "darwin"].includes(process.platform) || process.getuid?.() === 0,
}, () => {
  const home = mkdtempSync(join(tmpdir(), "nx-path-symlink-"));
  try {
    const destination = join(home, "managed-zshrc");
    writeFileSync(destination, "# managed\n");
    symlinkSync(destination, join(home, ".zshrc"));
    const install = runPostinstall({
      npm_config_global: "true", npm_config_prefix: join(home, "npm"),
      PATH: "/usr/bin:/bin", SHELL: "/bin/zsh", HOME: home,
    });
    assert.equal(install.status, 0);
    assert.equal(readFileSync(destination, "utf8"), "# managed\n");
    assert.match(install.stdout, /not on PATH/);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
});

test("profile files cover bash, zsh and POSIX login shells", () => {
  const home = mkdtempSync(join(tmpdir(), "nx-profile-files-"));
  try {
    assert.deepEqual(profileFiles("bash", home), [".bashrc", ".profile"]);
    writeFileSync(join(home, ".bash_profile"), "");
    assert.deepEqual(profileFiles("bash", home), [".bashrc", ".bash_profile"]);
    assert.deepEqual(profileFiles("zsh", home), [".zshrc", ".zprofile"]);
    for (const shell of ["sh", "dash", "ksh", ""]) assert.deepEqual(profileFiles(shell, home), [".profile"]);
    assert.deepEqual(profileFiles("fish", home), []);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
});

test("global npm install reaches sh login shells and zsh login files once", {
  skip: !["linux", "darwin"].includes(process.platform) || process.getuid?.() === 0,
}, () => {
  const home = mkdtempSync(join(tmpdir(), "nx-path-posix-"));
  try {
    const prefix = join(home, ".local", "opt", "node");
    const bin = join(prefix, "bin");
    mkdirSync(bin, { recursive: true });
    writeFileSync(join(bin, "nexus"), "#!/bin/sh\nprintf 'found\\n'\n", { mode: 0o755 });
    for (const shell of ["/bin/sh", "/bin/zsh"]) {
      const env = {
        npm_config_global: "true", npm_config_prefix: prefix,
        PATH: "/usr/bin:/bin", SHELL: shell, HOME: home,
      };
      for (let i = 0; i < 2; i++) assert.equal(runPostinstall(env).status, 0);
    }
    for (const profile of [".profile", ".zshrc", ".zprofile"]) {
      assert.equal(readFileSync(join(home, profile), "utf8").match(/Egregore Nexus npm PATH/g)?.length, 1, profile);
    }
    const login = spawnSync("/bin/sh", ["-l", "-c", "nexus"], {
      env: { HOME: home, PATH: "/usr/bin:/bin" }, cwd: home, encoding: "utf8",
    });
    assert.equal(login.status, 0, login.stderr);
    assert.equal(login.stdout, "found\n");
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
});
