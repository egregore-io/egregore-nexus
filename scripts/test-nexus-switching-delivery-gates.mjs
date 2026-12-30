import assert from "node:assert/strict";
import test from "node:test";

import { runSwitchingMatrixGate } from "./nexus-switching-matrix-gate.mjs";
import { runDeliveryStressGate } from "./nexus-delivery-stress-gate.mjs";

test("switching-matrix fails closed when real nexus-proxy model-http.mjs is missing", async () => {
  await assert.rejects(
    () =>
      runSwitchingMatrixGate({
        binary: process.execPath,
        proxyModelHttp: "/nonexistent/nexus-proxy/src/model-http.mjs",
        verifyHostIsolation: false,
      }),
    /fail-closed|nexus-proxy/i,
  );
});

test("switching-matrix and delivery-stress gate modules export runnable entrypoints", () => {
  assert.equal(typeof runSwitchingMatrixGate, "function");
  assert.equal(typeof runDeliveryStressGate, "function");
});
