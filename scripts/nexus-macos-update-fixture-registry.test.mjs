import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { startFixtureRegistry } from "./nexus-macos-update-fixture-registry.mjs";
import { facade, gateway, releasePackageNames, tarballName, umbrella } from "./nexus-npm-release-layout.mjs";

test("npm upgrades and rolls back using exact tarball versions in one registry", async () => {
  const root = mkdtempSync(join(tmpdir(), "nexus-registry-test-"));
  let registry;
  try {
    const dir = join(root, "package");
    const userconfig = join(root, "user.npmrc"), globalconfig = join(root, "global.npmrc");
    const prefix = join(root, "global");
    mkdirSync(dir);
    writeFileSync(userconfig, "");
    writeFileSync(globalconfig, "");
    const archives = version => releasePackageNames(version).map(name => {
      const dependencies = name === umbrella ? { [facade]: version, [gateway]: version } : undefined;
      writeFileSync(join(dir, "package.json"), JSON.stringify({ name, version, dependencies }));
      const archive = join(root, tarballName(name, version));
      execFileSync("tar", ["-czf", archive, "-C", root, "package"]);
      return archive;
    });
    const before = archives("0.2.3");
    registry = startFixtureRegistry(join(root, "ready"), archives("0.2.4"), process.env, before);
    const npm = (...args) => execFileSync("npm", args, { encoding: "utf8", timeout: 20_000, env: {
      ...process.env, npm_config_registry: registry.url, npm_config_prefix: prefix, npm_config_cache: join(root, "cache"),
      npm_config_userconfig: userconfig, npm_config_globalconfig: globalconfig,
    } });
    assert.equal(JSON.parse(npm("view", umbrella, "version", "--json")), "0.2.4");
    const metadata = await fetch(`${registry.url}/${encodeURIComponent(umbrella)}`).then(r => r.json());
    const tarball = new Uint8Array(await fetch(metadata.versions["0.2.3"].dist.tarball).then(r => r.arrayBuffer()));
    assert.equal(metadata.versions["0.2.3"].dist.integrity, `sha512-${createHash("sha512").update(tarball).digest("base64")}`);
    assert.deepEqual(Buffer.from(tarball), readFileSync(before.at(-1)));
    for (const version of ["0.2.4", "0.2.3"]) {
      npm("install", "--global", "--ignore-scripts", "--no-audit", "--no-fund", `${umbrella}@${version}`);
      const installed = JSON.parse(npm("ls", "--global", "--all", "--json")).dependencies[umbrella];
      assert.equal(installed.version, version);
      assert.equal(installed.dependencies[facade].version, version);
      assert.equal(installed.dependencies[gateway].version, version);
    }
  } finally {
    registry?.stop();
    rmSync(root, { recursive: true, force: true });
  }
});
