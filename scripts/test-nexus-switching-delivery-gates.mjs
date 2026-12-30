import assert from "node:assert/strict";
import test from "node:test";

import {
  assertExactDeliverySet,
  assertStrictFifo,
  parseListenMessages,
  runDeliveryStressGate,
  separateCatchUpNotices,
} from "./nexus-delivery-stress-gate.mjs";
import {
  assertAccountIsolation,
  runSwitchingMatrixGate,
} from "./nexus-switching-matrix-gate.mjs";

test("switching-matrix fails closed when real nexus-proxy model-http.mjs is missing", async () => {
  await assert.rejects(
    () =>
      runSwitchingMatrixGate({
        binary: process.execPath,
        proxyModelHttp: "/nonexistent/nexus-proxy/src/model-http.mjs",
        verifyHostIsolation: false,
      }),
    /explicit real nexus-proxy src\/model-http\.mjs/i,
  );
});

test("switching-matrix and delivery-stress gate modules export runnable entrypoints", () => {
  assert.equal(typeof runSwitchingMatrixGate, "function");
  assert.equal(typeof runDeliveryStressGate, "function");
});

test("exact delivery checker catches lost burst-msg-1 even when burst-msg-11 is present", () => {
  const received = [
    { id: "m_11", from: "stress-sender", body: "burst-msg-11" },
  ];
  const expected = [
    { id: "m_1", from: "stress-sender", body: "burst-msg-1" },
    { id: "m_11", from: "stress-sender", body: "burst-msg-11" },
  ];
  assert.throws(
    () => assertExactDeliverySet(received, expected, "lost burst-msg-1"),
    /burst-msg-1/,
  );
});

test("exact delivery checker catches duplicate deliveries", () => {
  const received = [
    { id: "m_1", from: "stress-sender", body: "msg-1" },
    { id: "m_1", from: "stress-sender", body: "msg-1" },
  ];
  const expected = [{ id: "m_1", from: "stress-sender", body: "msg-1" }];
  assert.throws(
    () => assertExactDeliverySet(received, expected, "dup"),
    /duplicate message id/i,
  );
});

test("strict FIFO checker catches out-of-order deliveries", () => {
  const received = [
    { id: "m_1", from: "s", body: "fifo-seq-01" },
    { id: "m_3", from: "s", body: "fifo-seq-03" },
    { id: "m_2", from: "s", body: "fifo-seq-02" },
  ];
  assert.throws(
    () => assertStrictFifo(received, ["fifo-seq-01", "fifo-seq-02", "fifo-seq-03"], "order"),
    /FIFO sequence mismatch/i,
  );
});

test("account isolation checker catches swapped accounts", () => {
  const events = [
    { agentId: "a_alpha", accountRef: "acc_personal" },
    { agentId: "a_beta", accountRef: "acc_work" },
  ];
  assert.throws(
    () =>
      assertAccountIsolation(events, {
        a_alpha: ["acc_work"],
        a_beta: ["acc_personal"],
      }),
    /account attribution mismatch/i,
  );
});

test("listen JSON parser rejects malformed non-JSON output", () => {
  assert.throws(
    () => parseListenMessages("not-json-at-all"),
    /malformed listen --json output/i,
  );
});

test("catch-up digest filter isolates only synthetic digest and preserves real nexus messages", () => {
  const digest = { id: "", from: "nexus", body: "While you were away: 2 messages for you.\n- a: one" };
  const realNotice = { id: "m_sys_1", from: "nexus", body: "real system message" };
  const spoofedBody = { id: "m_2", from: "other", body: "While you were away: 1 message for you." };
  const { realMessages, catchUpNotices } = separateCatchUpNotices([digest, realNotice, spoofedBody]);
  assert.deepEqual(catchUpNotices, [digest]);
  assert.deepEqual(realMessages, [realNotice, spoofedBody]);
});
