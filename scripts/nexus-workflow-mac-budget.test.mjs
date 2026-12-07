import test from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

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
    /^\s{2}macos-candidate-install:\n[\s\S]*?needs:\s*npm-tarballs[\s\S]*?if:\s*\$\{\{\s*!cancelled\(\)\s*&&\s*needs\.npm-tarballs\.result == 'success'\s*&&\s*\(inputs\.include_macos \|\| inputs\.run_macos_smoke\)\s*\}\}/m,
  );
  assert.doesNotMatch(content, /npm (publish|dist-tag)/);
});
