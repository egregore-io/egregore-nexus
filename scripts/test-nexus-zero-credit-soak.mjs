#!/usr/bin/env node
/**
 * T-1695 tests for scripts/nexus-zero-credit-soak.mjs.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import { resolveNexusBinary, resolveProxyModelHttp, runZeroCreditSoak } from "./nexus-zero-credit-soak.mjs";

test("zero-credit soak runs multi-cycle proxy + fault injection with 0 paid tokens and writes JSONL ledger", async t => {
  if (!resolveProxyModelHttp()) {
    t.skip("nexus-proxy model-http.mjs not present");
    return;
  }
  const metricsDir = fs.mkdtempSync(path.join(os.tmpdir(), "t1695-metrics-"));
  try {
    const res = await runZeroCreditSoak({
      cycles: 2,
      faultEvery: 2,
      latencyMs: 1,
      skipDaemon: true,
      writeMetricsDir: metricsDir,
    });
    assert.equal(res.ok, true);
    assert.equal(res.paid_egress_calls, 0);
    assert.equal(res.cycles_completed, 2);
    assert.equal(res.usage_observed_events, 6);
    assert.equal(res.faults_injected, 2);
    const files = fs.readdirSync(metricsDir).filter(f => f.endsWith(".jsonl"));
    assert.equal(files.length, 1);
    const lines = fs.readFileSync(path.join(metricsDir, files[0]), "utf8").trim().split("\n");
    assert.equal(lines.length, 1);
    const parsed = JSON.parse(lines[0]);
    assert.equal(parsed.paid_egress_calls, 0);
  } finally {
    fs.rmSync(metricsDir, { recursive: true, force: true });
  }
});

test("zero-credit soak runs full-stack isolated daemon + restart recovery + proxy + fake upstream", async t => {
  if (!resolveProxyModelHttp() || !resolveNexusBinary()) {
    t.skip("nexus binary or nexus-proxy not present");
    return;
  }
  const res = await runZeroCreditSoak({
    cycles: 2,
    faultEvery: 2,
    latencyMs: 1,
    skipDaemon: false,
  });
  assert.equal(res.ok, true);
  assert.equal(res.daemon_tested, true);
  assert.equal(res.paid_egress_calls, 0);
  assert.equal(res.usage_observed_events, 6);
  assert.ok(res.cycles[1].faults.some(f => f.startsWith("daemon_restart_recovery:")));
});
