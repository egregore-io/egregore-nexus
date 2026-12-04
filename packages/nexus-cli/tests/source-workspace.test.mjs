import assert from "node:assert/strict";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import test from "node:test";

const source = fileURLToPath(new URL("..", import.meta.url));
const version = JSON.parse(readFileSync(join(source, "package.json"))).version;

test("only a matching pnpm source workspace skips unbuilt native templates", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "nexus-source-install-")));
  try {
    const checkout = join(root, "checkout");
    const packageRoot = join(checkout, "packages/nexus-cli");
    mkdirSync(packageRoot, { recursive: true });
    for (const file of ["package.json", "scripts", "lib"]) cpSync(join(source, file), join(packageRoot, file), { recursive: true });
    mkdirSync(join(checkout, "core")); mkdirSync(join(checkout, "gateway"));
    writeFileSync(join(checkout, "core/Cargo.toml"), "[workspace]\n");
    writeFileSync(join(checkout, "gateway/pnpm-workspace.yaml"), "packages: []\n");
    writeFileSync(join(checkout, ".git"), "gitdir: fixture\n");
    writeFileSync(join(checkout, "VERSION"), `${version}\n`);
    const env = { PATH: dirname(process.execPath), HOME: root, npm_config_user_agent: "pnpm/11.5.0",
      npm_lifecycle_event: "postinstall", INIT_CWD: join(checkout, "gateway") };
    const invoke = overrides => spawnSync(process.execPath, [join(packageRoot, "scripts/postinstall.mjs")], {
      env: { ...env, ...overrides }, encoding: "utf8", timeout: 10_000,
    });
    const workspace = invoke({});
    assert.equal(workspace.status, 0, workspace.stderr);
    assert.equal(existsSync(join(packageRoot, "native")), false);
    const npm = invoke({ npm_config_user_agent: "npm/11.5.0" });
    assert.equal(npm.status, 1); assert.match(npm.stderr, /missing_platform_package/);
    const outside = invoke({ INIT_CWD: root });
    assert.equal(outside.status, 1); assert.match(outside.stderr, /missing_platform_package/);
    writeFileSync(join(checkout, "VERSION"), "0.0.0\n");
    const mismatch = invoke({});
    assert.equal(mismatch.status, 1); assert.match(mismatch.stderr, /missing_platform_package/);
  } finally { rmSync(root, { recursive: true, force: true }); }
});
