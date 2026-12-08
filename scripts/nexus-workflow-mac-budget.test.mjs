import test from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { tarballName } from "./nexus-npm-release-layout.mjs";

const ROOT = new URL("..", import.meta.url).pathname;
const WORKFLOWS_DIR = join(ROOT, ".github", "workflows");

function onBlock(yaml) {
  const match = yaml.match(/^on:\n([\s\S]*?)(?=^\S)/m);
  return match ? match[1] : "";
}

test("no GitHub workflow with macOS runners can trigger on push, pull_request, or schedule (T-1115)", () => {
  const files = readdirSync(WORKFLOWS_DIR)
    .filter((name) => name.endsWith(".yml") || name.endsWith(".yaml"))
    .sort();
  assert.ok(files.length > 0, "expected workflow files");

  for (const file of files) {
    const content = readFileSync(join(WORKFLOWS_DIR, file), "utf8");
    const usesMac = /\bmacos-\d/i.test(content);
    if (!usesMac) continue;

    const triggerBlock = onBlock(content);
    assert.ok(
      /^\s{2}workflow_dispatch:/m.test(triggerBlock),
      `${file} uses macOS runners and must declare workflow_dispatch`,
    );
    for (const forbidden of ["push", "pull_request", "pull_request_target", "schedule"]) {
      assert.doesNotMatch(
        triggerBlock,
        new RegExp(`^\\s{2}${forbidden}:`, "m"),
        `${file} uses macOS runners and must never auto-trigger on ${forbidden}`,
      );
    }
  }
});

test("main-regression.yml burns zero macOS minutes", () => {
  const content = readFileSync(join(WORKFLOWS_DIR, "main-regression.yml"), "utf8");
  assert.doesNotMatch(content, /\bmacos-/i, "main-regression.yml must not reference macOS runners");
});

test("npm-native-artifacts.yml enforces preflight, concurrency, and opt-in macOS compute", () => {
  const content = readFileSync(join(WORKFLOWS_DIR, "npm-native-artifacts.yml"), "utf8");
  const triggerBlock = onBlock(content);

  assert.match(triggerBlock, /^\s{2}workflow_dispatch:/m);
  assert.doesNotMatch(triggerBlock, /^\s{2}push:/m);
  assert.match(triggerBlock, /include_macos:[\s\S]*?default:\s*false/);
  assert.match(triggerBlock, /run_macos_smoke:[\s\S]*?default:\s*false/);
  assert.match(triggerBlock, /reuse_native_run_id:/);

  assert.match(content, /^concurrency:\n[\s\S]*?cancel-in-progress:\s*true/m);
  assert.match(content, /^\s{2}preflight:\n[\s\S]*?runs-on:\s*ubuntu-latest[\s\S]*?scripts\/nexus-release-preflight --with-gateway/m);
  assert.match(content, /^\s{2}native:\n[\s\S]*?needs:\s*preflight/m);
  assert.match(
    content,
    /^\s{2}native-macos:\n[\s\S]*?needs:\s*preflight[\s\S]*?if:\s*\$\{\{\s*inputs\.include_macos\s*&&\s*\(inputs\.reuse_native_run_id \|\| ''\) == ''\s*\}\}/m,
  );
  assert.match(
    content,
    /^\s{2}macos-candidate-install:\n[\s\S]*?needs:\s*npm-tarballs[\s\S]*?if:\s*\$\{\{\s*!cancelled\(\)\s*&&\s*needs\.npm-tarballs\.result == 'success'\s*&&\s*\(inputs\.include_macos \|\| \(inputs\.run_macos_smoke && \(inputs\.reuse_native_run_id \|\| ''\) != ''\)\)\s*\}\}/m,
  );
  assert.match(
    content,
    /run_macos_smoke=true requires include_macos=true or a non-empty reuse_native_run_id/,
  );
  // Explicit mode controls:
  // (a) default non-Mac dry-run (include_macos=false, reuse='') uses --allow-partial-native ONLY
  //     when FULL_RELEASE_PACKET != true and never uploads nexus-npm;
  // (b) include_macos=true and reuse_native_run_id!='' both set FULL_RELEASE_PACKET=true,
  //     enforce strict 8-package nexus-npm-packet.mjs + strict fixture registry (no partial flag),
  //     and upload nexus-npm.
  assert.match(
    content,
    /FULL_RELEASE_PACKET:\s*\$\{\{\s*inputs\.include_macos \|\| \(inputs\.reuse_native_run_id \|\| ''\) != ''\s*\}\}/,
  );
  assert.match(
    content,
    /if \[ "\$FULL_RELEASE_PACKET" = "true" \]; then[\s\S]*?node scripts\/nexus-npm-packet\.mjs dist\/npm "\$VERSION"/,
  );
  assert.match(
    content,
    /if \[ "\$FULL_RELEASE_PACKET" != "true" \]; then\s+registry_args\+=\(--allow-partial-native\)\s+fi\s+node scripts\/nexus-macos-update-fixture-registry\.mjs "\$\{registry_args\[@\]\}"/,
  );
  assert.match(
    content,
    /uses: actions\/upload-artifact@v4\s+if: \$\{\{ inputs\.include_macos \|\| \(inputs\.reuse_native_run_id \|\| ''\) != '' \}\}\s+with:\s+name: nexus-npm/,
  );
  assert.doesNotMatch(content, /npm (publish|dist-tag)/);
});

function makeSyntheticTarball(dir, name, version, extraManifest = {}) {
  const pkgRoot = join(dir, "stage", name.replace(/[^a-z0-9-]/gi, "_"), "package");
  mkdirSync(pkgRoot, { recursive: true });
  writeFileSync(
    join(pkgRoot, "package.json"),
    JSON.stringify({ name, version, publishConfig: { access: "public" }, ...extraManifest }),
  );
  const tgz = join(dir, tarballName(name, version));
  const tar = spawnSync("tar", ["-czf", tgz, "-C", join(pkgRoot, ".."), "package"], { encoding: "utf8" });
  assert.equal(tar.status, 0, tar.stderr || tar.stdout);
  return tgz;
}

test("fixture registry preserves strict 8-package default and supports opt-in --allow-partial-native for 6-package non-Mac dry-runs", async () => {
  const temp = mkdtempSync(join(tmpdir(), "nexus-t1115-registry-"));
  const version = "0.2.5";
  const registryScript = join(ROOT, "scripts", "nexus-macos-update-fixture-registry.mjs");
  let child;
  try {
    const sixNonMac = [
      makeSyntheticTarball(temp, "@egregore/nexus-cli-linux-x64-gnu", version, { os: ["linux"], cpu: ["x64"], libc: ["glibc"] }),
      makeSyntheticTarball(temp, "@egregore/nexus-cli-linux-arm64-gnu", version, { os: ["linux"], cpu: ["arm64"], libc: ["glibc"] }),
      makeSyntheticTarball(temp, "@egregore/nexus-cli-win32-x64-msvc", version, { os: ["win32"], cpu: ["x64"] }),
      makeSyntheticTarball(temp, "@egregore/nexus-cli", version, {
        optionalDependencies: {
          "@egregore/nexus-cli-linux-x64-gnu": version,
          "@egregore/nexus-cli-linux-arm64-gnu": version,
          "@egregore/nexus-cli-win32-x64-msvc": version,
          "@egregore/nexus-cli-darwin-arm64": version,
          "@egregore/nexus-cli-darwin-x64": version,
        },
      }),
      makeSyntheticTarball(temp, "@egregore/nexus-gateway", version),
      makeSyntheticTarball(temp, "@egregore/nexus", version, {
        dependencies: { "@egregore/nexus-cli": version, "@egregore/nexus-gateway": version },
      }),
    ];

    // 1. Strict release default MUST reject the 6-tarball partial set.
    const strictFail = spawnSync(
      process.execPath,
      [registryScript, join(temp, "strict.port"), ...sixNonMac],
      { encoding: "utf8" },
    );
    assert.notEqual(strictFail.status, 0, "strict mode must reject 6-package partial sets");
    assert.match(strictFail.stderr, /complete candidate tarball set/);

    // 2. Partial mode MUST still reject missing public wrapper packages (e.g. only 5 tarballs or swapped darwin).
    const badPartial = spawnSync(
      process.execPath,
      [registryScript, "--allow-partial-native", join(temp, "bad.port"), ...sixNonMac.slice(0, 5)],
      { encoding: "utf8" },
    );
    assert.notEqual(badPartial.status, 0, "partial mode must reject incomplete non-Mac sets");

    // 3. Partial mode serves the exact 6 non-Mac tarballs and returns local 404 (never 302) for omitted darwin packages.
    const readyFile = join(temp, "partial.port");
    child = spawn(
      process.execPath,
      [registryScript, "--allow-partial-native", readyFile, ...sixNonMac],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    const deadline = Date.now() + 10_000;
    while (!existsSync(readyFile) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 25));
    }
    assert.ok(existsSync(readyFile), "partial fixture registry failed to start");
    const port = readFileSync(readyFile, "utf8").trim();

    const okMeta = await fetch(`http://127.0.0.1:${port}/@egregore/nexus`, { redirect: "manual" });
    assert.equal(okMeta.status, 200);
    const okJson = await okMeta.json();
    assert.equal(okJson["dist-tags"].latest, version);

    const darwinArm = await fetch(`http://127.0.0.1:${port}/@egregore/nexus-cli-darwin-arm64`, { redirect: "manual" });
    assert.equal(darwinArm.status, 404, "omitted darwin package must return local 404, never redirect to npmjs");

    const darwinX64 = await fetch(`http://127.0.0.1:${port}/@egregore/nexus-cli-darwin-x64`, { redirect: "manual" });
    assert.equal(darwinX64.status, 404, "omitted darwin-x64 package must return local 404");

    // 4. End-to-end npm install against the 6-tarball partial registry succeeds on Linux without Mac tarballs.
    const prefix = join(temp, "prefix");
    const cache = join(temp, "cache");
    const home = join(temp, "home");
    mkdirSync(prefix, { recursive: true });
    mkdirSync(cache, { recursive: true });
    mkdirSync(home, { recursive: true });
    writeFileSync(join(temp, "user.npmrc"), "");
    writeFileSync(join(temp, "global.npmrc"), "");
    const install = spawnSync(
      "npm",
      ["install", "--global", "--ignore-scripts", "--no-audit", "--no-fund", `@egregore/nexus@${version}`],
      {
        encoding: "utf8",
        env: {
          ...process.env,
          HOME: home,
          npm_config_registry: `http://127.0.0.1:${port}`,
          npm_config_userconfig: join(temp, "user.npmrc"),
          npm_config_globalconfig: join(temp, "global.npmrc"),
          npm_config_cache: cache,
          npm_config_prefix: prefix,
        },
      },
    );
    assert.equal(install.status, 0, install.stderr || install.stdout);
    const rootOut = spawnSync("npm", ["root", "--global"], {
      encoding: "utf8",
      env: { ...process.env, npm_config_prefix: prefix },
    });
    assert.equal(rootOut.status, 0);
    const installedRoot = rootOut.stdout.trim();
    const expectedNative = join(installedRoot, "@egregore", "nexus", "node_modules", "@egregore", "nexus-cli-linux-x64-gnu");
    const hoistedNative = join(installedRoot, "@egregore", "nexus-cli-linux-x64-gnu");
    assert.ok(
      existsSync(expectedNative) || existsSync(hoistedNative),
      "Linux x64 native package must be installed from the 6-tarball non-Mac registry",
    );
  } finally {
    child?.kill();
    rmSync(temp, { recursive: true, force: true });
  }
});
