import { mkdtemp, readFile, writeFile, rm } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { openDaemonAcpChannel, type DaemonIpcRequest } from "../daemon/ipc";

const target = { agentId: "agent", runtimeId: "runtime", sessionId: "session" };
const caller = { project: "default", kind: "agent" as const, tier: "agent" as const, clientKey: "fixture" };
const response = '{"jsonrpc":"2.0","id":9223372036854775807,"result":{"__proto__":null,"value":9007199254740993}}';
const request = '{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}';
function frame(raw: string | Buffer) {
  const body = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
  const header = Buffer.alloc(4); header.writeUInt32BE(body.length);
  return Buffer.concat([header, body]);
}
function ack(requestId: string, overrides: Record<string, unknown> = {}) {
  return JSON.stringify({ version: 1, requestId, result: {
    version: 1, protocolVersion: 1, target: { ...target, conversationId: "primary" },
    access: "control", backend: "native-acp", framing: "u32be-jsonrpc",
    sendMethods: ["initialize", "session/prompt", "session/cancel"], limitations: [],
    profile: { protocolVersion: 1, liveBufferCapacity: 64 },
    limits: { maxFrameBytes: 16777216, queuedFramesPerDirection: 16, maxIngressQueuedBytes: 33554432, maxEgressQueuedBytes: 33554432 },
    ...overrides,
  } });
}
async function fixture(reply?: (request: DaemonIpcRequest, socket: net.Socket) => void) {
  const home = await mkdtemp(path.join(os.tmpdir(), "acp-channel-"));
  const sockets = new Set<net.Socket>(); const requests: DaemonIpcRequest[] = []; const input: string[] = []; const raws: string[] = [];
  const socketPath = process.platform === "win32" ? `\\\\.\\pipe\\acp-${process.pid}-${path.basename(home)}` : path.join(home, "ipc");
  let peer: net.Socket | undefined;
  const server = net.createServer(socket => {
    peer = socket; sockets.add(socket); socket.on("error", () => {}); socket.once("close", () => sockets.delete(socket));
    let bytes = Buffer.alloc(0); let first = true;
    socket.on("data", chunk => {
      bytes = Buffer.concat([bytes, chunk]);
      while (bytes.length >= 4 && bytes.length >= 4 + bytes.readUInt32BE(0)) {
        const size = bytes.readUInt32BE(0); const raw = bytes.subarray(4, size + 4).toString(); bytes = bytes.subarray(size + 4);
        if (first) {
          first = false; raws.push(raw); const req = JSON.parse(raw) as DaemonIpcRequest; requests.push(req);
          if (reply) reply(req, socket); else socket.write(Buffer.concat([frame(ack(req.requestId)), frame(response)]));
        } else input.push(raw);
      }
    });
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(socketPath, resolve); });
  await writeFile(path.join(home, "daemon-ipc-endpoint.json"), JSON.stringify({ version: 1, path: socketPath, token: "fixture-token", daemonBootId: "boot", createdAt: 0 }));
  return { home, requests, raws, input, peer: () => peer!, sockets, close: async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise<void>(resolve => server.close(() => resolve())); await rm(home, { recursive: true, force: true });
  } };
}

describe("owned raw daemon ACP channel", () => {
  it("opens once with boot gateway_credentials, validates ACK then preserves coalesced raw frames", async () => {
    const fx = await fixture();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      expect(fx.requests).toHaveLength(1);
      expect(fx.requests[0]).toMatchObject({ version: 1, token: "fixture-token", caller, call: {
        mode: "query", method: "agent.acp.channel.open", params: { protocolVersion: 1, ...target, access: "control" },
      } });
      expect(channel.profile.target).toEqual({ ...target, conversationId: "primary" });
      expect(await channel.receive()).toBe(response);
      await channel.send(request); await vi.waitFor(() => expect(fx.input).toEqual([request]));
      await channel.close(); expect(await channel.receive()).toBeNull();
    } finally { await fx.close(); }
  });
  it("decodes arbitrarily split headers and payloads without changing raw IDs", async () => {
    const fx = await fixture((req, socket) => { socket.write(frame(ack(req.requestId))); });
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      const encoded = frame(response);
      for (const byte of encoded) fx.peer().write(Buffer.from([byte]));
      expect(await channel.receive()).toBe(response); await channel.close();
    } finally { await fx.close(); }
  });
  it("waits for a split ACK and then keeps a coalesced first ACP frame", async () => {
    const fx = await fixture(() => {});
    try {
      let ready = false;
      const opening = openDaemonAcpChannel(target, caller, { nexusHome: fx.home }).then(channel => { ready = true; return channel; });
      await vi.waitFor(() => expect(fx.requests).toHaveLength(1));
      const bytes = frame(ack(fx.requests[0]!.requestId)); fx.peer().write(bytes.subarray(0, 2));
      await new Promise(resolve => setTimeout(resolve, 5)); expect(ready).toBe(false);
      fx.peer().write(bytes.subarray(2, 15)); await new Promise(resolve => setTimeout(resolve, 5)); expect(ready).toBe(false);
      fx.peer().write(Buffer.concat([bytes.subarray(15), frame(response)]));
      const channel = await opening; expect(await channel.receive()).toBe(response); await channel.close();
    } finally { await fx.close(); }
  });
  it.each([
    { target: { ...target, sessionId: "other", conversationId: "primary" } },
    { framing: "jsonl" }, { access: "observe" }, { version: 2 },
    { protocolVersion: 2 }, { sendMethods: [42] },
    { target: { ...target, conversationId: "" } },
    { target: { ...target, conversationId: "\n" } },
    { limits: { maxFrameBytes: 0 } },
  ])("rejects an incompatible open ACK before returning a channel: %j", async override => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId, override))));
    try { await expect(openDaemonAcpChannel(target, caller, { nexusHome: fx.home })).rejects.toThrow();
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0)); expect(fx.input).toEqual([]);
    } finally { await fx.close(); }
  });
  it("does not silently change a supplied public conversation", async () => {
    const fx = await fixture();
    try { await expect(openDaemonAcpChannel({ ...target, conversationId: "different" }, caller, { nexusHome: fx.home })).rejects.toThrow(); }
    finally { await fx.close(); }
  });
  it.each([Buffer.from([0xff]), Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from(response)]), Buffer.from('{"jsonrpc":"2.0","id":1,"id":2,"result":null}')])("closes on invalid incoming protocol bytes", async payload => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId))));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      const receive = channel.receive(); fx.peer().write(frame(payload)); await expect(receive).rejects.toThrow();
      await channel.close(); await vi.waitFor(() => expect(fx.sockets.size).toBe(0));
    } finally { await fx.close(); }
  });
  it("rejects an oversized length before allocating/accepting its payload", async () => {
    const fx = await fixture();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home }); await channel.receive();
      const receive = channel.receive(); const header = Buffer.alloc(4); header.writeUInt32BE(16777217); fx.peer().write(header);
      await expect(receive).rejects.toThrow(); await channel.close();
    } finally { await fx.close(); }
  });
  it("applies backpressure instead of closing when a harness burst exceeds 16 frames while the consumer drains", async () => {
    const burst = (start: number, count: number) =>
      Array.from({ length: count }, (_, i) =>
        JSON.stringify({ jsonrpc: "2.0", method: "session/update", params: { seq: start + i } }),
      );
    const firstBatch = burst(0, 40);
    const secondBatch = burst(40, 20);
    const fx = await fixture((req, socket) => {
      socket.write(Buffer.concat([frame(ack(req.requestId)), ...firstBatch.map(frame)]));
    });
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      const received: string[] = [];
      for (let i = 0; i < firstBatch.length; i++) {
        if (i === 10) {
          fx.peer().end(Buffer.concat(secondBatch.map(frame)));
        }
        const raw = await channel.receive();
        expect(raw).not.toBeNull();
        received.push(raw!);
        if (i % 5 === 0) await new Promise(resolve => setTimeout(resolve, 1));
      }
      while (true) {
        const raw = await channel.receive();
        if (raw === null) break;
        received.push(raw);
      }
      expect(received).toEqual([...firstBatch, ...secondBatch]);
      await channel.close();
    } finally { await fx.close(); }
  });
  it("bounds retained inbound frames even if the caller never consumes them", async () => {
    const fx = await fixture();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home, backpressureTimeoutMs: 50 });
      fx.peer().write(Buffer.concat(Array.from({ length: 17 }, () => frame(response))));
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0)); await expect(channel.receive()).rejects.toThrow(); await channel.close();
    } finally { await fx.close(); }
  });
  it("keeps the currently delivered frame charged until the consumer advances", async () => {
    const fx = await fixture();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home, backpressureTimeoutMs: 50 });
      expect(await channel.receive()).toBe(response);
      fx.peer().write(Buffer.concat(Array.from({ length: 16 }, () => frame(response))));
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0)); await expect(channel.receive()).rejects.toThrow("capacity"); await channel.close();
    } finally { await fx.close(); }
  });
  it("aborts an unacknowledged open with no second open/replay", async () => {
    const fx = await fixture(() => {}); const controller = new AbortController();
    try {
      const opening = openDaemonAcpChannel(target, caller, { nexusHome: fx.home, signal: controller.signal });
      const rejection = expect(opening).rejects.toThrow();
      await vi.waitFor(() => expect(fx.requests).toHaveLength(1)); controller.abort(); await rejection;
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0)); expect(fx.requests).toHaveLength(1);
    } finally { await fx.close(); }
  });
  it("bounds ACK wait but places no request-wide deadline on the live channel", async () => {
    const fx = await fixture();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home, timeoutMs: 20 });
      await channel.receive(); await new Promise(resolve => setTimeout(resolve, 45));
      const receive = channel.receive(); fx.peer().write(frame(response)); expect(await receive).toBe(response); await channel.close();
    } finally { await fx.close(); }
  });
  it("local close joins the socket and settles a held receive without native cancel", async () => {
    const fx = await fixture();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home }); await channel.receive();
      const receive = channel.receive(); await channel.close(); expect(await receive).toBeNull();
      await channel.close(); expect(fx.input).toEqual([]);
    } finally { await fx.close(); }
  });
  it("retains complete final frames received immediately before orderly EOF", async () => {
    const fx = await fixture((req, socket) => socket.end(Buffer.concat([frame(ack(req.requestId)), frame(response), frame(response)])));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0));
      expect(await channel.receive()).toBe(response); expect(await channel.receive()).toBe(response);
      expect(await channel.receive()).toBeNull(); await channel.close();
    } finally { await fx.close(); }
  });
  it("explicit close discards final buffered frames even after orderly EOF", async () => {
    const fx = await fixture((req, socket) => socket.end(Buffer.concat([frame(ack(req.requestId)), frame(response)])));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0)); await channel.close();
      expect(await channel.receive()).toBeNull();
    } finally { await fx.close(); }
  });
  it("accepts production-sized UTF-8 content above the old 1MiB test ceiling", async () => {
    const large = JSON.stringify({ jsonrpc: "2.0", method: "session/update", params: { text: "界".repeat(400_000) } });
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId))));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      const read = channel.receive(); fx.peer().write(frame(large)); expect(await read).toBe(large);
      await channel.send(large); await vi.waitFor(() => expect(fx.input).toEqual([large])); await channel.close();
    } finally { await fx.close(); }
  });
  it("aborts a live channel and settles a held read without issuing native cancel", async () => {
    const fx = await fixture(); const controller = new AbortController();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home, signal: controller.signal }); await channel.receive();
      const read = channel.receive(); const rejection = expect(read).rejects.toThrow("aborted"); controller.abort();
      await rejection; await channel.close(); expect(fx.input).toEqual([]);
    } finally { await fx.close(); }
  });
  it("rejects truncated frames rather than treating partial data as a successful close", async () => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId))));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      const read = channel.receive(); fx.peer().end(frame(response).subarray(0, 8));
      await expect(read).rejects.toThrow("protocol"); await channel.close();
    } finally { await fx.close(); }
  });
  it("allows only one held receive and settles it on close", async () => {
    const fx = await fixture();
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home }); await channel.receive();
      const read = channel.receive(); await expect(channel.receive()).rejects.toThrow("capacity");
      await channel.close(); expect(await read).toBeNull();
    } finally { await fx.close(); }
  });
  it("counts the active write in the 16-frame limit and rejects all held sends on close", async () => {
    const fx = await fixture((req, socket) => { socket.write(frame(ack(req.requestId))); socket.pause(); });
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      const large = JSON.stringify({ jsonrpc: "2.0", method: "session/update", params: { text: "a".repeat(1_000_000) } });
      const writes = Array.from({ length: 17 }, () => channel.send(large));
      const settled = Promise.allSettled(writes); await channel.close();
      const results = await settled;
      expect(results.every(result => result.status === "rejected")).toBe(true);
      expect(results[16]).toMatchObject({ status: "rejected", reason: { code: "capacity" } });
    } finally { await fx.close(); }
  });
  it("charges framing and active bytes against the 32MiB outbound limit", async () => {
    const fx = await fixture((req, socket) => { socket.write(frame(ack(req.requestId))); socket.pause(); });
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home });
      const prefix = '{"jsonrpc":"2.0","method":"x","params":{"text":"'; const suffix = '"}}';
      const large = prefix + "a".repeat(16777216 - prefix.length - suffix.length) + suffix;
      const first = channel.send(large); const handled = Promise.allSettled([first]);
      await expect(channel.send(large)).rejects.toThrow("capacity");
      await channel.close(); expect((await handled)[0]).toMatchObject({ status: "rejected" });
    } finally { await fx.close(); }
  });
});

describe("context-descriptor seam negotiation", () => {
  const seam = { descriptorSeam: 1, nativeConnection: "b_0123456789abcdef0123456789abcdef", backendId: "claude" };
  const refusal = (req: DaemonIpcRequest) => JSON.stringify({ version: 1, requestId: req.requestId, error: { code: -32602, message: "invalid ACP channel open parameters" } });
  it("keeps the flag-off open request byte-identical and ignores unrequested seam fields", async () => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId, seam))));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home, requestId: "acp_fixed" });
      expect(fx.raws).toEqual(['{"version":1,"token":"fixture-token","requestId":"acp_fixed","caller":{"project":"default","kind":"agent","tier":"agent","clientKey":"fixture"},"call":{"mode":"query","method":"agent.acp.channel.open","params":{"protocolVersion":1,"agentId":"agent","runtimeId":"runtime","sessionId":"session","access":"control"}}}']);
      expect(channel.profile).not.toHaveProperty("descriptorSeam");
      expect(Object.keys(channel.profile)).toEqual(["target", "sendMethods", "limitations", "backend"]);
      await channel.close();
    } finally { await fx.close(); }
  });
  it("requests the seam with a strict boolean and exposes the captured native connection and backend", async () => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId, seam))));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home, contextDescriptor: true });
      expect(fx.raws[0]).toContain('"access":"control","acceptsContextDescriptor":true}');
      expect(fx.requests[0]!.call).toMatchObject({ params: { acceptsContextDescriptor: true } });
      expect(channel.profile.descriptorSeam).toEqual({ nativeConnection: seam.nativeConnection, backendId: seam.backendId });
      expect(Object.isFrozen(channel.profile.descriptorSeam)).toBe(true);
      await channel.close();
    } finally { await fx.close(); }
  });
  it("never asks for the seam on an initial-launch-authentication open", async () => {
    await expect(openDaemonAcpChannel(target, caller, { intent: "initial-launch-authentication", contextDescriptor: true })).rejects.toThrow(TypeError);
  });
  it("fails typed, without reopening, when an old Core refuses the unknown open field", async () => {
    const fx = await fixture((req, socket) => socket.end(frame(refusal(req))));
    try {
      const opening = openDaemonAcpChannel(target, caller, { nexusHome: fx.home, contextDescriptor: true });
      await expect(opening).rejects.toMatchObject({ name: "AcpChannelError", code: "context_aliases_unsupported", message: "ACP context aliases unsupported by this Core" });
      await new Promise(resolve => setTimeout(resolve, 20)); expect(fx.requests).toHaveLength(1);
    } finally { await fx.close(); }
  });
  it("keeps an unrelated refusal untyped when the seam was requested, and any refusal untyped when it was not", async () => {
    const forbidden = (req: DaemonIpcRequest) => JSON.stringify({ version: 1, requestId: req.requestId, error: { code: -32001, message: "denied" } });
    for (const [reply, requested] of [[forbidden, true], [refusal, false]] as const) {
      const fx = await fixture((req, socket) => socket.end(frame(reply(req))));
      try {
        await expect(openDaemonAcpChannel(target, caller, { nexusHome: fx.home, contextDescriptor: requested })).rejects.toMatchObject({ code: "invalid_ack" });
        expect(fx.requests).toHaveLength(1);
      } finally { await fx.close(); }
    }
  });
  it.each([
    {}, { descriptorSeam: 1 }, { nativeConnection: seam.nativeConnection }, { ...seam, descriptorSeam: 2 }, { ...seam, descriptorSeam: "1" },
    { ...seam, nativeConnection: "" }, { ...seam, nativeConnection: null }, { ...seam, nativeConnection: 7 },
    { ...seam, nativeConnection: "b_\n" }, { ...seam, nativeConnection: "x".repeat(257) },
    // A negotiated ACK must also certify the captured backend id.
    { descriptorSeam: 1, nativeConnection: seam.nativeConnection }, { ...seam, backendId: "" }, { ...seam, backendId: null },
    { ...seam, backendId: 7 }, { ...seam, backendId: "cla\nude" }, { ...seam, backendId: " claude" }, { ...seam, backendId: "x".repeat(257) },
  ])("fails typed, without reopening, when a requested ACK lacks a valid seam: %j", async override => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId, override))));
    try {
      await expect(openDaemonAcpChannel(target, caller, { nexusHome: fx.home, contextDescriptor: true })).rejects.toMatchObject({ code: "context_aliases_unsupported" });
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0)); expect(fx.requests).toHaveLength(1); expect(fx.input).toEqual([]);
    } finally { await fx.close(); }
  });
  it("accepts a structured-bridge ACK without seam fields when contextDescriptor is requested", async () => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId, { backend: "structured-bridge" }))));
    try {
      const channel = await openDaemonAcpChannel(target, caller, { nexusHome: fx.home, contextDescriptor: true });
      expect(channel.profile.backend).toBe("structured-bridge");
      expect(channel.profile).not.toHaveProperty("descriptorSeam");
      await channel.close();
    } finally { await fx.close(); }
  });
  it.each([
    { backend: "structured-bridge", descriptorSeam: 1 },
    { backend: "structured-bridge", nativeConnection: seam.nativeConnection },
    { backend: "structured-bridge", backendId: "claude" },
    { backend: "structured-bridge", ...seam, descriptorSeam: 2 },
  ])("still fails closed when a structured-bridge ACK carries partial or malformed seam fields: %j", async override => {
    const fx = await fixture((req, socket) => socket.write(frame(ack(req.requestId, override))));
    try {
      await expect(openDaemonAcpChannel(target, caller, { nexusHome: fx.home, contextDescriptor: true })).rejects.toMatchObject({ code: "context_aliases_unsupported" });
      await vi.waitFor(() => expect(fx.sockets.size).toBe(0)); expect(fx.requests).toHaveLength(1);
    } finally { await fx.close(); }
  });
  it("keeps ACP channel frame and queue limits identical to the Rust daemon", async () => {
    const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../../..");
    const [tsSource, rustAcpSource, rustIpcSource] = await Promise.all([
      readFile(path.join(repoRoot, "gateway/src/server/acp/daemonChannel.ts"), "utf8"),
      readFile(path.join(repoRoot, "core/crates/nexus/src/daemon/services/acp_channel.rs"), "utf8"),
      readFile(path.join(repoRoot, "core/crates/nexus/src/daemon/daemon_ipc.rs"), "utf8"),
    ]);
    const evalProduct = (expr: string): number => {
      const cleaned = expr.replace(/_/g, "").trim();
      const parts = cleaned.split("*").map(p => p.trim());
      if (parts.length === 0 || parts.some(p => !/^\d+$/.test(p))) {
        throw new Error(`unsupported constant expression: ${expr}`);
      }
      return parts.reduce((acc, p) => acc * Number(p), 1);
    };
    const readTsConst = (name: string): number => {
      const m = tsSource.match(new RegExp(`^const\\s+${name}\\s*=\\s*([^;]+);`, "m"));
      if (!m) throw new Error(`missing TypeScript constant ${name} in daemonChannel.ts`);
      return evalProduct(m[1]!);
    };
    const readRustConst = (src: string, name: string): string => {
      const m = src.match(new RegExp(`^pub(?:\\([^)]*\\))?\\s+const\\s+${name}\\s*:\\s*usize\\s*=\\s*([^;]+);`, "m"));
      if (!m) throw new Error(`missing Rust constant ${name}`);
      return m[1]!.trim();
    };
    const resolveRustConst = (expr: string): number => {
      const ipcRef = expr.match(/^(?:super::super|crate::daemon)::daemon_ipc::([A-Z0-9_]+)$/);
      if (ipcRef) return evalProduct(readRustConst(rustIpcSource, ipcRef[1]!));
      return evalProduct(expr);
    };
    for (const name of ["FRAME_BYTES", "QUEUE_BYTES", "QUEUE_FRAMES"] as const) {
      expect(readTsConst(name), `${name} drifted between daemonChannel.ts and acp_channel.rs`).toBe(
        resolveRustConst(readRustConst(rustAcpSource, name)),
      );
    }
  });
});
