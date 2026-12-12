// Scripted protocol-2 IM adapter for host tests. argv[2] = JSONL file recording every host frame.
import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";

const recordPath = process.argv[2];
const send = (frame) => process.stdout.write(`${JSON.stringify(frame)}\n`);
let ts = 0;
let outcomes = [];
send({ t: "transport/hello", protocolVersion: 2 });
createInterface({ input: process.stdin }).on("line", (line) => {
  if (!line.trim()) return;
  const frame = JSON.parse(line);
  appendFileSync(recordPath, `${line}\n`);
  if (frame.t === "transport/init") {
    const config = frame.config ?? {};
    outcomes = Array.isArray(config.deliver) ? [...config.deliver] : [];
    if (config.bindLane) send({ t: "transport/bindLane", external: { chatId: "C1" }, lane: { kind: "thread", name: "x" } });
    if (config.needsAuth) { send({ t: "transport/health", state: "needs_auth", reason: "invalid_auth" }); return; }
    send({ t: "transport/health", state: "connecting" });
    send({ t: "transport/health", state: "ready", self: { userId: config.self ?? "UBOT1", displayName: "nexus",
      ...(config.noWorkspace ? {} : { workspace: config.workspace ?? "T1" }) } });
    // Many small frames in one write: must not trip the 64 KiB per-frame limit.
    if (config.burst) process.stdout.write(Array.from({ length: config.burst }, (_, i) =>
      JSON.stringify({ t: "transport/log", level: "debug", message: `burst ${i} ${"x".repeat(900)}` })).join("\n") + "\n");
    for (const ingress of config.ingress ?? []) send({ t: "transport/ingress", ...ingress });
  } else if (frame.t === "transport/deliver") {
    ts += 1;
    const outcome = outcomes.shift() ?? "receipt";
    if (outcome === "retry") send({ t: "transport/retry", obligationId: frame.obligationId, reason: "ratelimited", retryAfterMs: 1 });
    else if (outcome === "uncertain") send({ t: "transport/uncertain", obligationId: frame.obligationId, reason: "network_error" });
    else if (outcome === "silent") { /* never answers: the attempt stays open */ }
    else send({ t: "transport/receipt", obligationId: frame.obligationId, externalMessageId: `${frame.externalChatId}:${ts}` });
  } else if (frame.t === "transport/query") {
    if (frame.op === "ensureRoom") send({ t: "transport/result", id: frame.id, ok: true, roomId: `C_${frame.threadName}` });
    else send({ t: "transport/result", id: frame.id, ok: true, rows: [{ roomId: "C_design", kind: "channel", name: "design" }] });
  } else if (frame.t === "transport/shutdown") {
    process.exit(0);
  }
});
