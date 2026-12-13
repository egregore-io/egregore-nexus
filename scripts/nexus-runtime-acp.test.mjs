import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import test from "node:test";

test("desktop verification pins the binary and its adapters together, including rollback", t => {
  const root = mkdtempSync(join(tmpdir(), "nexus-runtime-acp-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const script = join(root, "scripts/nexus-runtime-acp.mjs");
  for (const [source, target] of [
    ["nexus-runtime-acp.mjs", script],
    ["../packages/nexus-cli/lib/native-package.mjs", join(root, "packages/nexus-cli/lib/native-package.mjs")],
    ["../packages/nexus-cli/lib/platform-target.mjs", join(root, "packages/nexus-cli/lib/platform-target.mjs")],
    ["../packages/nexus-cli/tests/acp-fixture.mjs", join(root, "scripts/stage-acp.mjs")],
  ]) {
    mkdirSync(dirname(target), { recursive: true });
    copyFileSync(new URL(source, import.meta.url), target);
  }
  function run(...args) {
    return spawnSync(process.execPath, [script, ...args], { encoding: "utf8" });
  }
  assert.equal(run("--help").status, 0);
  function stage(version) {
    const runtime = join(root, version, "runtime");
    mkdirSync(join(runtime, "bin"), { recursive: true });
    writeFileSync(join(runtime, "bin/nexus"), version, { mode: 0o755 });
    const staged = run("--runtime", runtime);
    assert.equal(staged.status, 0, staged.stderr);
    assert.match(staged.stdout.trim(), /^[a-f0-9]{64}$/);
    return { runtime, pin: staged.stdout.trim() };
  }
  const old = stage("previous"), next = stage("candidate");
  const verify = (runtime, pin) => run("--runtime", runtime, "--verify", pin).status;
  assert.equal(verify(next.runtime, next.pin), 0);
  assert.notEqual(verify(next.runtime, old.pin), 0);
  const entry = join(next.runtime, "acp/bin/claude-agent-acp.mjs");
  writeFileSync(entry, "tampered");
  assert.notEqual(verify(next.runtime, next.pin), 0);
  assert.equal(readFileSync(entry, "utf8"), "tampered", "verification never repairs a broken runtime");
  assert.equal(verify(old.runtime, old.pin), 0, "rollback reads its own adapter inventory");
});
