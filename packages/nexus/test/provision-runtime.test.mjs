import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { provisionRuntimeSubsystems, resolveTemplateExeName } from "../scripts/provision-runtime.mjs";

test("resolveTemplateExeName only appends .exe to extensionless native binaries on win32", () => {
  assert.equal(resolveTemplateExeName({ binary: "bin/nexus-proxy.mjs" }, "win32"), "nexus-proxy.mjs");
  assert.equal(resolveTemplateExeName({ binary: "bin/helper.cjs" }, "win32"), "helper.cjs");
  assert.equal(resolveTemplateExeName({ binary: "bin/helper.js" }, "win32"), "helper.js");
  assert.equal(resolveTemplateExeName({ binary: "bin/tool.cmd" }, "win32"), "tool.cmd");
  assert.equal(resolveTemplateExeName({ binary: "bin/nexus-identities" }, "win32"), "nexus-identities.exe");
  assert.equal(resolveTemplateExeName({ binary: "bin/nexus-identities.exe" }, "win32"), "nexus-identities.exe");
  assert.equal(resolveTemplateExeName({ binary: "bin/nexus-identities" }, "linux"), "nexus-identities");
  assert.equal(resolveTemplateExeName({ binary: "bin/nexus-proxy.mjs" }, "linux"), "nexus-proxy.mjs");
});

test("provisionRuntimeSubsystems on win32 does not append .exe to proxy .mjs script", () => {
  const root = mkdtempSync(join(tmpdir(), "nx-provision-win32-"));
  try {
    const nativeDir = join(root, "native");
    const nexusHome = join(root, "home");

    const proxyDir = join(nativeDir, "plugins", "proxy");
    mkdirSync(join(proxyDir, "bin"), { recursive: true });
    writeFileSync(join(proxyDir, "bin", "nexus-proxy.mjs"), "#!/usr/bin/env node\nexport {};\n");
    writeFileSync(
      join(proxyDir, "nexus-plugin.json"),
      JSON.stringify({
        id: "proxy",
        version: "0.3.0",
        binary: "bin/nexus-proxy.mjs",
        cliSubcommand: "proxy",
        commands: ["status"],
      }),
    );

    const idDir = join(nativeDir, "plugins", "identities");
    mkdirSync(join(idDir, "bin"), { recursive: true });
    writeFileSync(join(idDir, "bin", "nexus-identities.exe"), "MZ-stub");
    writeFileSync(
      join(idDir, "nexus-plugin.json"),
      JSON.stringify({
        id: "identities",
        version: "0.3.0",
        binary: "bin/nexus-identities.exe",
        cliSubcommand: "identities",
        commands: ["list"],
      }),
    );

    const res = provisionRuntimeSubsystems({ nativeDir, nexusHome, platform: "win32" });
    assert.equal(res.plugins.proxy.status, "provisioned");
    assert.equal(res.plugins.identities.status, "provisioned");

    assert.ok(existsSync(join(nexusHome, "bin", "nexus-proxy.mjs")));
    assert.ok(!existsSync(join(nexusHome, "bin", "nexus-proxy.mjs.exe")));
    assert.ok(existsSync(join(nexusHome, "bin", "nexus-identities.exe")));

    const reg = JSON.parse(readFileSync(join(nexusHome, "plugins", "registry.json"), "utf8"));
    assert.equal(reg.plugins.proxy.activatedBinary, join(nexusHome, "bin", "nexus-proxy.mjs"));
    assert.equal(reg.plugins.identities.activatedBinary, join(nexusHome, "bin", "nexus-identities.exe"));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
