import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative } from "node:path";
import test from "node:test";
import { checkDependencies } from "./plugin-dependencies-gate.mjs";

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), "plugin-deps-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  mkdirSync(join(root, "core/crates/x"), { recursive: true });
  mkdirSync(join(root, "gateway/src"), { recursive: true });
  return {
    write: (file, text) => writeFileSync(join(root, file), text),
    check(metadata) {
      const hits = [];
      checkDependencies(root, metadata, (file, line) => hits.push(relative(root, file) + ":" + line));
      return hits;
    },
  };
}

test("workspace aliases, dotted keys, path-only, table and cfg dependencies", (t) => {
  const { write, check } = fixture(t);
  write("core/Cargo.toml", '[workspace.dependencies]\nhidden = { package = "agent-identities", version = "1" }');
  const path = "core/crates/x/Cargo.toml";
  write(path, `[dependencies]
hidden.workspace = true
nexus-identity = "1"
[build-dependencies.foo]
path = "../../../plugins/foo"
[target.'cfg(unix)'.dev-dependencies]
bar = {package = "nexus-accounts", version = "1"}
`);
  assert.deepEqual(check(), ["core/Cargo.toml:2", path + ":2", path + ":4", path + ":7"]);
});

test("metadata from another build root resolves renamed packages", (t) => {
  const { write, check } = fixture(t);
  write("core/crates/x/Cargo.toml", '[dependencies]\nsecret = "1"');
  const metadata = { workspace_root: "/build/core", packages: [
    { manifest_path: "/build/core/crates/x/Cargo.toml", name: "x", dependencies: [
      { name: "nexus-accounts", rename: "secret" },
    ] },
  ] };
  assert.deepEqual(check(metadata), ["core/crates/x/Cargo.toml:2"]);
});

test("static, dynamic, type, re-export, and require imports exclude comments and unrelated packages", (t) => {
  const { write, check } = fixture(t);
  const file = "gateway/src/server.ts";
  write(file, `// import "nexus-accounts";
/* require("nexus-proxy") */
import "@tanstack/react-start/plugin/vite";
const text = 'import "nexus-proxy"';
import type { Account } from "nexus-accounts";
export { x } from "../../plugins/local";
const x = await import("@egregore/nexus-proxy/runtime");
const y = require("agent-identities");
import "../../plugins/local";
`);
  assert.deepEqual(check(), [5,6,7,8,9].map((line) => file + ":" + line));
});
