import { createServer, type Server } from "node:http";
import { generateKeyPairSync, randomUUID, sign } from "node:crypto";
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";
import WebSocket from "ws";
import {
  buildRelayBusStatement,
  MAX_OPAQUE_PAYLOAD_B64_BYTES,
  RELAY_BUS_WS_PATH,
  RelayBusHub,
  type RelayBusFrame,
} from "./relayBus";
import { createPeerRelayMember } from "../peer/store";
import { migrateGatewayStore } from "../store/migrations";
import { isAllowedTunnelHttpRoute, TUNNEL_CLOSE_FORBIDDEN } from "./tunnelProtocol";

function signStatement(privateKeyPem: string, statement: string): string {
  return sign(null, Buffer.from(statement, "utf8"), privateKeyPem).toString("base64");
}

function makeNodeIdentity() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const publicKeySpkiB64 = (publicKey.export({ type: "spki", format: "der" }) as Buffer).toString("base64");
  const privateKeyPkcs8Pem = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  return {
    nodeId: randomUUID(),
    keyEpoch: 1,
    publicKeySpkiB64,
    privateKeyPkcs8Pem,
  };
}

async function createMemoryDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await db.execute(`
    CREATE TABLE IF NOT EXISTS gateway_remote_tunnel_nodes (
      node_id TEXT PRIMARY KEY,
      public_key_spki_b64 TEXT NOT NULL,
      public_key_fingerprint TEXT NOT NULL,
      key_epoch INTEGER NOT NULL,
      first_seen_at INTEGER NOT NULL,
      last_seen_at INTEGER NOT NULL
    )
  `);
  return db;
}

function nextFrame(ws: WebSocket): Promise<RelayBusFrame> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("timeout waiting for relay bus frame")), 3_000);
    ws.once("message", (raw) => {
      clearTimeout(timer);
      resolve(JSON.parse(Buffer.from(raw as Buffer).toString("utf8")) as RelayBusFrame);
    });
    ws.once("close", (code, reason) => {
      clearTimeout(timer);
      reject(new Error(`closed before frame: ${code} ${reason.toString()}`));
    });
  });
}

async function connectAndRegister(port: number, id: ReturnType<typeof makeNodeIdentity>) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}${RELAY_BUS_WS_PATH}`);
  const challenge = await nextFrame(ws);
  expect(challenge.t).toBe("bus.challenge");
  const nonce = (challenge as { t: "bus.challenge"; nonce: string }).nonce;
  const statement = buildRelayBusStatement(id.nodeId, id.keyEpoch, nonce);
  const signatureB64 = signStatement(id.privateKeyPkcs8Pem, statement);
  ws.send(
    JSON.stringify({
      t: "bus.register",
      nodeId: id.nodeId,
      keyEpoch: id.keyEpoch,
      publicKeySpkiB64: id.publicKeySpkiB64,
      signatureB64,
    }),
  );
  const reg = await nextFrame(ws);
  expect(reg).toEqual({ t: "bus.registered", nodeId: id.nodeId });
  return ws;
}

describe("RelayBusHub (register/send/receive/ack opaque contract)", () => {
  const closers: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (closers.length > 0) {
      await closers.pop()!();
    }
  });

  async function startServer() {
    const db = await createMemoryDb();
    const hub = new RelayBusHub({ db: () => db, enabled: true });
    const server: Server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    server.on("upgrade", (req, socket, head) => {
      void hub.handleUpgrade(req, socket, head);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const addr = server.address();
    const port = typeof addr === "object" && addr ? addr.port : 0;
    closers.push(async () => {
      await hub.stop();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
    });
    return { port, hub };
  }

  it("forwards opaque payloads verbatim without decoding and relays receiver acks", async () => {
    const { port } = await startServer();
    const alice = makeNodeIdentity();
    const peerNode = makeNodeIdentity();
    const wsAlice = await connectAndRegister(port, alice);
    const wsPeer = await connectAndRegister(port, peerNode);
    closers.push(async () => { wsAlice.close(); wsPeer.close(); });

    // Intentionally opaque non-JSON ciphertext-like string: relay must never parse it.
    const opaquePayload = "not-json::ciphertext::" + Buffer.from([0, 255, 13, 10, 42]).toString("base64");
    const peerRecv = nextFrame(wsPeer);
    const aliceFwdAck = nextFrame(wsAlice);
    wsAlice.send(
      JSON.stringify({
        t: "bus.send",
        id: "msg-1",
        toNodeId: peerNode.nodeId,
        payloadB64: opaquePayload,
      }),
    );

    expect(await aliceFwdAck).toEqual({ t: "bus.ack", id: "msg-1", status: "forwarded" });
    expect(await peerRecv).toEqual({
      t: "bus.receive",
      id: "msg-1",
      fromNodeId: alice.nodeId,
      payloadB64: opaquePayload,
    });

    const aliceFinalAck = nextFrame(wsAlice);
    wsPeer.send(JSON.stringify({ t: "bus.ack", id: "msg-1" }));
    expect(await aliceFinalAck).toEqual({ t: "bus.ack", id: "msg-1", status: "acked" });
  });

  it("queues opaque envelopes for offline nodes and flushes on register", async () => {
    const { port } = await startServer();
    const alice = makeNodeIdentity();
    const peerNode = makeNodeIdentity();
    const wsAlice = await connectAndRegister(port, alice);
    closers.push(async () => { wsAlice.close(); });

    const queuedAck = nextFrame(wsAlice);
    wsAlice.send(
      JSON.stringify({
        t: "bus.send",
        id: "msg-offline-1",
        toNodeId: peerNode.nodeId,
        payloadB64: "b3BhcXVlLW9mZmxpbmU=",
      }),
    );
    expect(await queuedAck).toEqual({ t: "bus.ack", id: "msg-offline-1", status: "queued" });

    // Bravo comes online and receives the queued opaque envelope immediately after bus.registered.
    const wsPeer = new WebSocket(`ws://127.0.0.1:${port}${RELAY_BUS_WS_PATH}`);
    closers.push(async () => { wsPeer.close(); });
    const frames: RelayBusFrame[] = [];
    const done = new Promise<void>((resolve) => {
      wsPeer.on("message", (raw) => {
        const frame = JSON.parse(Buffer.from(raw as Buffer).toString("utf8")) as RelayBusFrame;
        frames.push(frame);
        if (frame.t === "bus.challenge") {
          const sig = signStatement(
            peerNode.privateKeyPkcs8Pem,
            buildRelayBusStatement(peerNode.nodeId, peerNode.keyEpoch, frame.nonce),
          );
          wsPeer.send(
            JSON.stringify({
              t: "bus.register",
              nodeId: peerNode.nodeId,
              keyEpoch: peerNode.keyEpoch,
              publicKeySpkiB64: peerNode.publicKeySpkiB64,
              signatureB64: sig,
            }),
          );
        } else if (frame.t === "bus.receive") {
          resolve();
        }
      });
    });
    await done;
    expect(frames.map((f) => f.t)).toEqual(["bus.challenge", "bus.registered", "bus.receive"]);
    expect(frames[2]).toEqual({
      t: "bus.receive",
      id: "msg-offline-1",
      fromNodeId: alice.nodeId,
      payloadB64: "b3BhcXVlLW9mZmxpbmU=",
    });
  });

  it("enforces payload size bounds and blocks /api/v1/relay/bus on tunneled HTTP routes", async () => {
    expect(isAllowedTunnelHttpRoute("GET", RELAY_BUS_WS_PATH)).toBe(false);
    const { port } = await startServer();
    const alice = makeNodeIdentity();
    const peerNode = makeNodeIdentity();
    const wsAlice = await connectAndRegister(port, alice);
    closers.push(async () => { wsAlice.close(); });

    const rejAck = nextFrame(wsAlice);
    wsAlice.send(
      JSON.stringify({
        t: "bus.send",
        id: "msg-too-big",
        toNodeId: peerNode.nodeId,
        payloadB64: "A".repeat(MAX_OPAQUE_PAYLOAD_B64_BYTES + 1),
      }),
    );
    expect(await rejAck).toEqual({
      t: "bus.ack",
      id: "msg-too-big",
      status: "rejected",
      reason: "payload_size_out_of_bounds",
    });
  });

  it("keys pending deliveries by sender+id without collisions and evicts pending on receiver disconnect", async () => {
    const { port } = await startServer();
    const alice = makeNodeIdentity();
    const carol = makeNodeIdentity();
    const peerNode = makeNodeIdentity();
    const wsAlice = await connectAndRegister(port, alice);
    const wsCarol = await connectAndRegister(port, carol);
    const wsPeer = await connectAndRegister(port, peerNode);
    closers.push(async () => { wsAlice.close(); wsCarol.close(); wsPeer.close(); });

    // Both Alice and Carol send the same id "dup-1" to Bravo.
    const firstPeerRecv = nextFrame(wsPeer);
    const aliceFwd = nextFrame(wsAlice);
    wsAlice.send(JSON.stringify({ t: "bus.send", id: "dup-1", toNodeId: peerNode.nodeId, payloadB64: "YQ==" }));
    expect(await aliceFwd).toEqual({ t: "bus.ack", id: "dup-1", status: "forwarded" });
    await firstPeerRecv;

    const secondPeerRecv = nextFrame(wsPeer);
    const carolFwd = nextFrame(wsCarol);
    wsCarol.send(JSON.stringify({ t: "bus.send", id: "dup-1", toNodeId: peerNode.nodeId, payloadB64: "Yg==" }));
    expect(await carolFwd).toEqual({ t: "bus.ack", id: "dup-1", status: "forwarded" });
    await secondPeerRecv;

    // Bravo acks Carol's dup-1 specifically -> Carol gets acked without touching Alice's pending entry.
    const carolAck = nextFrame(wsCarol);
    wsPeer.send(JSON.stringify({ t: "bus.ack", id: "dup-1", fromNodeId: carol.nodeId }));
    expect(await carolAck).toEqual({ t: "bus.ack", id: "dup-1", status: "acked" });

    // Bravo disconnects while Alice's dup-1 is still unacked -> pending map evicted on close.
    const peerClosed = new Promise<void>((resolve) => wsPeer.once("close", () => resolve()));
    wsPeer.close();
    await peerClosed;

    // Reconnecting Bravo works cleanly and accepts new deliveries without wedged pending slots.
    const wsPeerTwo = await connectAndRegister(port, peerNode);
    closers.push(async () => { wsPeerTwo.close(); });
    const peerTwoRecv = nextFrame(wsPeerTwo);
    const aliceFwd2 = nextFrame(wsAlice);
    wsAlice.send(JSON.stringify({ t: "bus.send", id: "after-reconnect", toNodeId: peerNode.nodeId, payloadB64: "Yw==" }));
    expect(await aliceFwd2).toEqual({ t: "bus.ack", id: "after-reconnect", status: "forwarded" });
    expect(await peerTwoRecv).toEqual({
      t: "bus.receive",
      id: "after-reconnect",
      fromNodeId: alice.nodeId,
      payloadB64: "Yw==",
    });
  });

  it("authenticates requireToken upgrades by memberId and disconnects the member's live socket on revokeMember", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    const { member, token } = await createPeerRelayMember(db, { label: "laptop-member" });

    const hub = new RelayBusHub({ db: () => db, enabled: true, requireToken: true });
    const server: Server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    server.on("upgrade", (req, socket, head) => {
      void hub.handleUpgrade(req, socket, head);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as { port: number }).port;
    closers.push(async () => {
      await hub.stop();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
    });

    const node = makeNodeIdentity();
    const ws = new WebSocket(`ws://127.0.0.1:${port}${RELAY_BUS_WS_PATH}`, {
      headers: { authorization: `Bearer ${token}` },
    });
    closers.push(async () => { ws.close(); });
    const challenge = await nextFrame(ws);
    expect(challenge.t).toBe("bus.challenge");
    const nonce = (challenge as { t: "bus.challenge"; nonce: string }).nonce;
    ws.send(
      JSON.stringify({
        t: "bus.register",
        nodeId: node.nodeId,
        keyEpoch: node.keyEpoch,
        publicKeySpkiB64: node.publicKeySpkiB64,
        signatureB64: signStatement(node.privateKeyPkcs8Pem, buildRelayBusStatement(node.nodeId, node.keyEpoch, nonce)),
      }),
    );
    expect(await nextFrame(ws)).toEqual({ t: "bus.registered", nodeId: node.nodeId });

    const closed = new Promise<{ code: number; reason: string }>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("expected revoked member socket to close")), 2_000);
      ws.once("close", (code, reason) => {
        clearTimeout(timer);
        resolve({ code, reason: reason.toString() });
      });
    });

    hub.revokeMember(member.memberId);
    expect(await closed).toEqual({ code: TUNNEL_CLOSE_FORBIDDEN, reason: "member_revoked" });
  });
});
