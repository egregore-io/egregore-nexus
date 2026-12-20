#!/usr/bin/env node
import assert from "node:assert/strict";
import { chmodSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { assertNoEgregorePackages, verifyRecordingHistoryReadback } from "./nexus-zero-credit-release-gate.mjs";

test("assertNoEgregorePackages passes on clean Rust-recorder runtime and fails closed on egregore or legacy Python dirs", () => {
  const root = mkdtempSync(join(tmpdir(), "t1869-no-egregore-"));
  try {
    mkdirSync(join(root, "bin"), { recursive: true });
    mkdirSync(join(root, "plugins", "pact-recorder", "bin"), { recursive: true });
    mkdirSync(join(root, "gateway", "node_modules", "@egregore"), { recursive: true });
    mkdirSync(join(root, "gateway", "webconsole", "dist"), { recursive: true });
    writeFileSync(join(root, "gateway", "webconsole", "dist", "egregore-sigil.svg"), "<svg/>\n");
    writeFileSync(join(root, "bin", "nexus"), "stub\n");

    const clean = assertNoEgregorePackages(root, { forbidPythonWorker: true });
    assert.equal(clean.ok, true);

    for (const forbidden of [
      "lib/egregore",
      "lib/egregore_nexus",
      "lib/egregore_nexus_sdk",
      "lib/egregore_nexus_sdk-0.2.5.dist-info",
      "lib/egregore-0.2.5.whl",
    ]) {
      const target = join(root, forbidden);
      mkdirSync(target, { recursive: true });
      assert.throws(() => assertNoEgregorePackages(root, { forbidPythonWorker: true }), /Forbidden egregore/);
      rmSync(target, { recursive: true, force: true });
    }

    for (const legacy of ["recording-worker", "python-base"]) {
      const target = join(root, legacy);
      mkdirSync(target, { recursive: true });
      assert.throws(() => assertNoEgregorePackages(root, { forbidPythonWorker: true }), /legacy Python runtime/);
      rmSync(target, { recursive: true, force: true });
      // Dangling symlink must also fail closed.
      symlinkSync("/nonexistent-target-for-test", target);
      assert.throws(() => assertNoEgregorePackages(root, { forbidPythonWorker: true }), /legacy Python runtime/);
      rmSync(target, { force: true });
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("verifyRecordingHistoryReadback exercises Rust recordingBinary protocol and checks wire-safe created_at_ns", async () => {
  const root = mkdtempSync(join(tmpdir(), "t1869-rust-readback-"));
  try {
    const fakeBin = join(root, "nexus-pact-recorder");
    writeFileSync(
      fakeBin,
      [
        "#!/usr/bin/env node",
        'const fs = require("node:fs");',
        'const mode = process.argv[2];',
        'let buf = "";',
        'process.stdin.on("data", chunk => {',
        '  buf += chunk.toString("utf8");',
        '  const nl = buf.indexOf("\\n");',
        '  if (nl < 0) return;',
        '  const req = JSON.parse(buf.slice(0, nl));',
        '  if (mode === "hook-runner") {',
        '    process.stdout.write(JSON.stringify({ protocol: req.protocol, requestId: req.requestId, invocationId: req.invocationId, generation: req.generation, result: { action: "continue" } }) + "\\n");',
        '  } else {',
        '    process.stdout.write(JSON.stringify({ version: 1, request_id: req.request_id, ok: true, result: { version: 1, binding: req.binding, recordingId: "nexus_hook_0", nativeVersion: { fileIdentity: "0".repeat(64), branchId: "main", revision: 1 }, records: [{ branch_id: "main", revision: 1, ordinal: 0, transaction_id: "tx_1", record: { created_at_ns: "1797552352586952924", created_at_ms: 1797552352586, payload: { event: { document: { kind: "text", data: { text: "zero-credit recording readback canary" } } } } } }], before: null, after: null, has_before: false, has_after: false } }) + "\\n");',
        '  }',
        '  process.exit(0);',
        '});',
      ].join("\n") + "\n",
    );
    chmodSync(fakeBin, 0o700);
    const res = await verifyRecordingHistoryReadback({ recordingBinary: fakeBin });
    assert.equal(res.ok, true);
    assert.equal(res.mode, "rust_pactree_roundtrip");
    assert.equal(res.records, 1);
    assert.equal(res.createdAtNsType, "string");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
