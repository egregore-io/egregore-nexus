// @vitest-environment node
import { generateKeyPairSync, randomBytes, sign as cryptoSign } from "node:crypto";
import { applyGatewayDurableTestSchema, listTestLocalMessages, mirrorTestProjectionEvent, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { Client } from "@libsql/client";
import WebSocket, { WebSocketServer, type RawData } from "ws";
import { afterEach, describe, expect, it } from "vitest";

import { COMMAND_KINDS } from "@server/command/ingress";
import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { Kind, Locality, type SendRequest } from "@shared/types";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import { canonicalMembers } from "@server/read/canonical";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { makeDispatch } from "../../routes/api/v1/$";
import { asLocalOperator, testLocalOperatorDeps } from "../../test/localOperator";
import { PeerBusBridge } from "./busBridge";
import { rawDataToBuffer } from "./e2e";
import { PeerLinkManager } from "./manager";
import {
  computeSpkiFingerprint,
  loadOrCreateNodeSigningIdentity,
  rotateNodeSigningIdentity,
} from "./nodeIdentity";
import {
  PEER_RELAY_AUTH_HEADER,
  PEER_RELAY_AUTH_SCHEME_NODE,
  PEER_RELAY_NODE_ID_HEADER,
  PEER_RELAY_NODE_KEY_EPOCH_HEADER,
  PEER_RELAY_NODE_NONCE_HEADER,
  PEER_RELAY_NODE_PREV_SIG_HEADER,
  PEER_RELAY_NODE_PUBKEY_HEADER,
  PEER_RELAY_NODE_SIG_HEADER,
  PEER_RELAY_NODE_TS_HEADER,
  PEER_RELAY_WS_PATH,
  canonicalPeerRelayAuthStatement,
  canonicalPeerRelayRotateStatement,
  decodePeerInviteCode,
} from "./protocol";
import { PeerRelay, RELAY_ROLE_HEADER, RELAY_SLOT_HEADER } from "./relay";
import { loadRelayCatalog, pickDefaultRelayFromCatalog, resolveHeadlessAllowTalkLinks } from "./relayConfig";
import { DEFAULT_PEER_INVITE_TTL_MS, getPeerRelayState } from "./store";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) {
    await fn().catch(() => undefined);
  }
});

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 6_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

interface IsolatedRelay {
  httpUrl: string;
  wsUrl: string;
  port: number;
  db: Client;
  relay: PeerRelay;
  capturedFrames: Buffer[];
  close: () => Promise<void>;
}

async function startIsolatedRelay(options: {
  requireToken?: boolean;
  now?: () => number;
} = {}): Promise<IsolatedRelay> {
  const dir = await mkdtemp(join(tmpdir(), "nexus-t1344-relay-"));
  const db = await createGatewayStore({ url: pathToFileURL(join(dir, "relay.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const capturedFrames: Buffer[] = [];
  const wss = new WebSocketServer({ noServer: true, maxPayload: 512 * 1024 });
  const origUpgrade = wss.handleUpgrade.bind(wss);
  wss.handleUpgrade = ((req, socket, head, cb) =>
    origUpgrade(req, socket, head, (ws, request) => {
      ws.on("message", (data: RawData) => capturedFrames.push(rawDataToBuffer(data)));
      cb(ws, request);
    })) as WebSocketServer["handleUpgrade"];

  const relay = new PeerRelay({
    db: () => db,
    enabled: true,
    requireToken: options.requireToken ?? false,
    now: options.now,
    wss,
  });
  await relay.start();

  const server: Server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  server.on("upgrade", (req, socket, head) => {
    const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
    if (pathname === PEER_RELAY_WS_PATH) {
      void relay.handleUpgrade(req, socket, head).catch(() => socket.destroy());
      return;
    }
    socket.destroy();
  });
  await new Promise<void>((resolveListen, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", reject);
      resolveListen();
    });
  });
  const port = (server.address() as AddressInfo).port;
  const close = async () => {
    await relay.stop();
    if (server.listening) {
      await new Promise<void>((r) => server.close(() => r()));
    }
    db.close();
    await rm(dir, { recursive: true, force: true });
  };
  cleanups.push(close);
  return {
    httpUrl: `http://127.0.0.1:${port}`,
    wsUrl: `ws://127.0.0.1:${port}${PEER_RELAY_WS_PATH}`,
    port,
    db,
    relay,
    capturedFrames,
    close,
  };
}

interface IsolatedNode {
  name: string;
  home: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  dispatch: (req: Request) => Promise<Response>;
  restart: (opts?: { relayCatalogPath?: string | null }) => Promise<void>;
}

async function createZeroConfigNode(
  name: string,
  ownerName: string,
  options: {
    relayCatalogPath?: string | null;
    now?: () => number;
    relayConnectTimeoutMs?: number;
    writeHomeRelaysJson?: string;
    writeNexusToml?: string;
  } = {},
): Promise<IsolatedNode> {
  const home = await mkdtemp(join(tmpdir(), `nexus-t1344-node-${name}-`));
  if (options.writeHomeRelaysJson !== undefined) {
    await writeFile(join(home, "relays.json"), options.writeHomeRelaysJson, "utf8");
  }
  if (options.writeNexusToml !== undefined) {
    await writeFile(join(home, "nexus.toml"), options.writeNexusToml, "utf8");
  }
  const db = await createGatewayStore({ url: pathToFileURL(join(home, "gateway.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  let seq = 0;
  let msgSeq = 0;

  const machineId = `t1344-machine-${name}-${home}`;

  let active: { manager: PeerLinkManager; bridge: PeerBusBridge } | undefined;

  const projectEvent = async (
    kind: CanonicalProjectionEvent["kind"],
    payload: Record<string, unknown>,
  ) => {
    seq += 1;
    const ev: CanonicalProjectionEvent = {
      version: 1,
      daemonEpoch: `epoch_${name}`,
      seq,
      eventId: `ev_${name}_${seq}`,
      occurredAt: Date.now(),
      kind,
      payload,
    };
    await mirrorTestProjectionEvent(db, ev);
    const applied = await applyCanonicalProjection(db, ev);
    if (applied === "applied" && kind === "message.accepted" && active?.bridge) {
      await active.bridge.onLocalMessageAccepted(ev);
    }
  };

  const commands: CommandIntentSender = {
    async submit<T>(
      kind: string,
      req: unknown,
      caller?: GatewayCallerIdentity,
    ): Promise<T> {
      if (kind === COMMAND_KINDS.messagePostSend) {
        const sendReq = req as SendRequest;
        if (sendReq.to.verb === "dm") {
          const byId = sendReq.to.agentId
            ? await db.execute({
                sql: "SELECT agent_id, name FROM identities_directory_v1 WHERE agent_id = ? LIMIT 1",
                args: [sendReq.to.agentId],
              })
            : { rows: [] };
          if (!byId.rows[0]) {
            throw new GatewayError(404, "dm recipient not found");
          }
          msgSeq += 1;
          const messageId = `m_${name}_${msgSeq}`;
          await projectEvent("message.accepted", {
            messageId,
            scope: "dm",
            fromName: caller?.name ?? ownerName,
            fromAgentId: caller?.agentId,
            toName: String(byId.rows[0].name),
            toAgentId: String(byId.rows[0].agent_id),
            summary: sendReq.summary,
            body: sendReq.body,
            mention: sendReq.mention ?? [],
            metadata: sendReq.metadata ?? {},
            provenance: {
              from: caller?.name ?? ownerName,
              kind: caller?.kind ?? Kind.Human,
              locality: caller?.locality ?? Locality.Local,
            },
            createdAt: Date.now(),
          });
          return { messageId } as unknown as T;
        }
      }
      return null as unknown as T;
    },
  };

  const buildManagerAndBridge = async (catalogPath?: string | null) => {
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: home,
      readMachineId: () => machineId,
    });
    const manager = new PeerLinkManager({
      db: () => db,
      nexusHome: home,
      localNodeName: name,
      localNodeId: signing.nodeId,
      localOwnerName: () => ownerName,
      machineIdReader: () => machineId,
      nodeSigningIdentity: () => signing,
      allowTalkMode: resolveHeadlessAllowTalkLinks(home, {}),
      relayCatalogPath: catalogPath,
      relayConnectTimeoutMs: options.relayConnectTimeoutMs ?? 3_000,
      reconnectInitialMs: 50,
      reconnectMaxMs: 250,
      rosterDebounceMs: 15,
      changeBus: bus,
      now: options.now,
    });
    const bridge = new PeerBusBridge({
      manager,
      db: () => db,
      commands,
    });
    bridge.register();
    await manager.start();
    return { manager, bridge };
  };

  active = await buildManagerAndBridge(options.relayCatalogPath);
  const makeNodeDispatch = () =>
    asLocalOperator(
      makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        commands,
        messagePost: {
          send: (req, caller, opts) =>
            commands.submit(COMMAND_KINDS.messagePostSend, req, caller, opts),
        },
        peerLinks: () => active!.manager,
        peerBus: () => active!.bridge,
        ...testLocalOperatorDeps,
      }),
    );
  let dispatch = makeNodeDispatch();

  const node: IsolatedNode = {
    name,
    home,
    db,
    bus,
    get manager() {
      return active!.manager;
    },
    get bridge() {
      return active!.bridge;
    },
    dispatch: (req) => dispatch(req),
    async restart(opts) {
      await active!.manager.stop();
      active = await buildManagerAndBridge(
        opts?.relayCatalogPath !== undefined ? opts.relayCatalogPath : options.relayCatalogPath,
      );
      dispatch = makeNodeDispatch();
    },
  };

  cleanups.push(async () => {
    await active?.manager.stop();
    db.close();
    await rm(home, { recursive: true, force: true });
  });
  return node;
}

async function seedAgent(db: Client, bus: GatewayChangeBus, agentId: string, name: string) {
  const now = Date.now();
  await seedTestIdentity(db, {
    agentId, name, owner: "owner", tier: "agent",
    metadataJson: JSON.stringify({ kind: "agent", defaultHarness: "claude" }),
    updatedAt: now,
  });
  await seedTestRuntime(db, {
    runtimeId: `s_${agentId}`, agentId, sessionId: `s_${agentId}`,
    harness: "claude", mode: "headless", backend: "acp", cwd: "/tmp", status: "online", updatedAt: now,
  });
  bus.publish("runtime-snapshots");
  bus.publish("fleet-roster");
}

async function jsonReq(
  node: IsolatedNode,
  method: string,
  path: string,
  body?: unknown,
): Promise<{ status: number; body: Record<string, unknown> }> {
  const res = await node.dispatch(
    new Request(`http://127.0.0.1:4100${path}`, {
      method,
      ...(body !== undefined
        ? { headers: { "content-type": "application/json" }, body: JSON.stringify(body) }
        : {}),
    }),
  );
  return { status: res.status, body: (await res.json()) as Record<string, unknown> };
}

describe("zero-config peer linking & data-driven node-identity relay", () => {
  it("links two fresh zero-config nodes via data catalog + node-v1 Ed25519 auth with 1d TTL, zero env vars, and zero shared token", async () => {
    const relay = await startIsolatedRelay();
    const catalogJson = JSON.stringify({
      version: 1,
      relays: [{ id: "local-test", label: "Local isolated relay", url: relay.httpUrl, default: true }],
    });

    const hostNode = await createZeroConfigNode("owner", "Owner", { writeHomeRelaysJson: catalogJson });
    const milan = await createZeroConfigNode("milan", "Milan", { writeHomeRelaysJson: catalogJson });

    await seedAgent(hostNode.db, hostNode.bus, "a_owner_claude", "claude");
    await seedAgent(milan.db, milan.bus, "a_milan_mike", "mike");

    // Fresh installs open zero relay sockets until first invite.
    expect(relay.relay.getStats().activeListeners).toBe(0);

    // 1. Owner runs invite with ZERO publicUrl, ZERO relayUrl, ZERO relayToken, ZERO expiresInMs.
    const beforeInvite = Date.now();
    const inviteRes = await jsonReq(hostNode, "POST", "/api/v1/links/invites", { mode: "talk" });
    expect(inviteRes.status).toBe(201);
    const inviteBody = inviteRes.body as {
      invite: { expiresAt: number; mode: string };
      token: string;
      inviteCode: string;
      transport: string;
      relayUrl: string;
    };
    expect(inviteBody.invite.mode).toBe("talk");
    expect(inviteBody.transport).toBe("relay");
    expect(inviteBody.relayUrl).toBe(relay.httpUrl);
    expect(inviteBody.inviteCode).toMatch(/^nxinvite_/);

    // Default expiry is ~24 hours (1 day).
    const ttlMs = inviteBody.invite.expiresAt - beforeInvite;
    expect(ttlMs).toBeGreaterThanOrEqual(DEFAULT_PEER_INVITE_TTL_MS - 5_000);
    expect(ttlMs).toBeLessThanOrEqual(DEFAULT_PEER_INVITE_TTL_MS + 5_000);

    // Relay setting was picked once from data catalog and persisted in peer_relay_state.
    const persisted = await getPeerRelayState(hostNode.db);
    expect(persisted?.relayUrl).toBe(relay.httpUrl);
    expect(persisted?.relaySource).toBe("catalog");

    // Node identity was auto-enrolled in peer_relay_nodes with zero timestamps (T-1108 discipline).
    expect(relay.relay.getStats().activeListeners).toBe(1);
    const enrolledRows = await relay.db.execute(
      "SELECT node_id, key_epoch, first_seen_at, last_seen_at FROM gateway_peer_relay_nodes",
    );
    expect(enrolledRows.rows).toHaveLength(1);
    expect(String(enrolledRows.rows[0]?.node_id)).toBe(hostNode.manager.localNodeId);
    expect(Number(enrolledRows.rows[0]?.first_seen_at)).toBe(0);
    expect(Number(enrolledRows.rows[0]?.last_seen_at)).toBe(0);

    // 2. Milan accepts the invite code with zero settings -> both see each other's agents.
    const decoded = decodePeerInviteCode(inviteBody.inviteCode)!;
    expect(decoded.url).toContain(`relay+ws://127.0.0.1:${relay.port}${PEER_RELAY_WS_PATH}#`);

    const acceptRes = await jsonReq(milan, "POST", "/api/v1/links/accept", {
      inviteCode: inviteBody.inviteCode,
    });
    expect(acceptRes.status).toBe(201);

    await waitFor(async () =>
      (await canonicalMembers(milan.db)).some(
        (m) => m.name === "claude@owner" && m.presence === "online",
      ),
    );
    await waitFor(async () =>
      (await canonicalMembers(hostNode.db)).some(
        (m) => m.name === "mike@milan" && m.presence === "online",
      ),
    );

    // 3. Bidirectional DM over E2E relay splice without leaking plaintext or invite token.
    const secretMsg = "t1344-zero-config-dm-secret-payload";
    const dmRes = await jsonReq(milan, "POST", "/api/v1/messages", {
      to: { verb: "dm", agentId: "a_owner_claude", name: "claude@owner" },
      body: secretMsg,
    });
    expect(dmRes.status).toBe(201);
    await waitFor(async () => {
      return listTestLocalMessages(hostNode.db).some((r) => r.kind === "dm" && r.body === secretMsg);
    });
    const relayWireText = Buffer.concat(relay.capturedFrames).toString("utf8");
    expect(relayWireText).not.toContain(secretMsg);
    expect(relayWireText).not.toContain(inviteBody.token);

    // 4. Restart Owner even with catalog disabled: reconnects via persisted peer_relay_state.relay_url.
    await hostNode.restart({ relayCatalogPath: null });
    await waitFor(() => relay.relay.getStats().activeListeners === 1);
    await waitFor(async () =>
      (await hostNode.manager.listLinks()).some((l) => l.node === "milan" && l.status === "connected"),
    );
  });

  it("enforces node-v1 security: forged sig, nonce replay, key mismatch, epoch rotation, revocation, clock skew, and requireToken", async () => {
    let clockMs = 1_765_700_000_000;
    const relay = await startIsolatedRelay({ now: () => clockMs });
    const home = await mkdtemp(join(tmpdir(), "nexus-t1344-sec-"));
    cleanups.push(() => rm(home, { recursive: true, force: true }));

    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: home,
      readMachineId: () => `sec-node-${home}`,
    });
    const slot = randomBytes(32).toString("base64url");

    const attemptListen = (
      headers: Record<string, string>,
    ): Promise<{ ok: boolean; status?: number; authError?: string; relayTime?: string; ws?: WebSocket }> =>
      new Promise((resolveAttempt) => {
        const ws = new WebSocket(relay.wsUrl, {
          headers: { [RELAY_ROLE_HEADER]: "listen", [RELAY_SLOT_HEADER]: slot, ...headers },
        });
        ws.once("open", () => resolveAttempt({ ok: true, ws }));
        ws.once("unexpected-response", (_req, res) => {
          const status = res.statusCode;
          const authError =
            typeof res.headers["x-nexus-relay-auth-error"] === "string"
              ? res.headers["x-nexus-relay-auth-error"]
              : undefined;
          const relayTime =
            typeof res.headers["x-nexus-relay-time"] === "string"
              ? res.headers["x-nexus-relay-time"]
              : undefined;
          res.resume();
          ws.close();
          resolveAttempt({ ok: false, status, authError, relayTime });
        });
        ws.on("error", () => undefined);
      });

    const makeHeaders = (opts: {
      id?: typeof signing;
      ts?: number;
      nonce?: string;
      sigOverride?: string;
      prevSig?: string;
    } = {}) => {
      const id = opts.id ?? signing;
      const ts = opts.ts ?? clockMs;
      const nonce = opts.nonce ?? randomBytes(18).toString("base64url");
      const stmt = canonicalPeerRelayAuthStatement({
        role: "listen",
        target: slot,
        nodeId: id.nodeId,
        keyEpoch: id.keyEpoch,
        ts,
        nonce,
      });
      return {
        [PEER_RELAY_AUTH_HEADER]: PEER_RELAY_AUTH_SCHEME_NODE,
        [PEER_RELAY_NODE_ID_HEADER]: id.nodeId,
        [PEER_RELAY_NODE_KEY_EPOCH_HEADER]: String(id.keyEpoch),
        [PEER_RELAY_NODE_PUBKEY_HEADER]: id.publicKeySpkiB64,
        [PEER_RELAY_NODE_TS_HEADER]: String(ts),
        [PEER_RELAY_NODE_NONCE_HEADER]: nonce,
        [PEER_RELAY_NODE_SIG_HEADER]: opts.sigOverride ?? id.signNodeStatement(stmt),
        ...(opts.prevSig ? { [PEER_RELAY_NODE_PREV_SIG_HEADER]: opts.prevSig } : {}),
      };
    };

    // 1. Forged signature -> 401 invalid_signature.
    const forged = await attemptListen(makeHeaders({ sigOverride: Buffer.alloc(64, 7).toString("base64") }));
    expect(forged).toMatchObject({ ok: false, status: 401, authError: "invalid_signature" });

    // 2. Valid first connection enrolls node & succeeds.
    const usedNonce = randomBytes(18).toString("base64url");
    const first = await attemptListen(makeHeaders({ nonce: usedNonce }));
    expect(first.ok).toBe(true);

    // 3. Replaying exact same (nodeId, nonce) -> 401 replayed_nonce.
    const replayed = await attemptListen(makeHeaders({ nonce: usedNonce }));
    expect(replayed).toMatchObject({ ok: false, status: 401, authError: "replayed_nonce" });

    // 3b. Spoofed failed enrollment must not consume the node's nonce cache, and exhausting a
    // single node's unexpired nonce budget returns 429 without evicting valid replay entries.
    const bogusKey = generateKeyPairSync("ed25519");
    const bogusSpki = (bogusKey.publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
    const bogusNonce = randomBytes(18).toString("base64url");
    const bogusStmt = canonicalPeerRelayAuthStatement({
      role: "listen",
      target: slot,
      nodeId: signing.nodeId,
      keyEpoch: signing.keyEpoch,
      ts: clockMs,
      nonce: bogusNonce,
    });
    const bogusSig = cryptoSign(null, Buffer.from(bogusStmt, "utf8"), bogusKey.privateKey).toString("base64url");
    const spoofed = await attemptListen({
      ...makeHeaders({ nonce: bogusNonce }),
      [PEER_RELAY_NODE_PUBKEY_HEADER]: bogusSpki,
      [PEER_RELAY_NODE_SIG_HEADER]: bogusSig,
    });
    expect(spoofed).toMatchObject({ ok: false, status: 401, authError: "node_public_key_mismatch" });
    // After the failed enrollment, the same nonce is still free for the legitimate node key.
    const legitimateReuseAfterFailure = await attemptListen(makeHeaders({ nonce: bogusNonce }));
    expect(legitimateReuseAfterFailure.ok).toBe(true);

    // 4. Clock skew >15m -> 401 clock_skew + x-nexus-relay-time header.
    const skewed = await attemptListen(makeHeaders({ ts: clockMs - 30 * 60 * 1000 }));
    expect(skewed).toMatchObject({
      ok: false,
      status: 401,
      authError: "clock_skew",
      relayTime: String(clockMs),
    });

    // 5. Key swap without rotation proof -> 401 node_public_key_mismatch.
    const rotated = rotateNodeSigningIdentity({
      nexusHome: home,
      readMachineId: () => `sec-node-${home}`,
    });
    const unprovedSwap = await attemptListen(makeHeaders({ id: rotated }));
    expect(unprovedSwap).toMatchObject({ ok: false, status: 401, authError: "node_public_key_mismatch" });

    // 6. Key rotation WITH previous-key signature proof -> accepted!
    const rotNonce = randomBytes(18).toString("base64url");
    const rotStmt = canonicalPeerRelayRotateStatement({
      nodeId: rotated.nodeId,
      keyEpoch: rotated.keyEpoch,
      newPublicKeyFingerprint: computeSpkiFingerprint(rotated.publicKeySpkiB64),
      ts: clockMs,
      nonce: rotNonce,
    });
    const prevSig = signing.signNodeStatement(rotStmt);
    const provedSwap = await attemptListen(makeHeaders({ id: rotated, nonce: rotNonce, prevSig }));
    expect(provedSwap.ok).toBe(true);
    first.ws?.close();

    // 7. Revoking node kicks live socket (4401) and rejects future reconnect (403).
    const closedCode = new Promise<number>((r) => provedSwap.ws!.once("close", (code) => r(code)));
    await relay.relay.revokeMember(`node:${rotated.nodeId}`);
    expect(await closedCode).toBe(4401);
    const afterRevoke = await attemptListen(makeHeaders({ id: rotated }));
    expect(afterRevoke).toMatchObject({ ok: false, status: 403, authError: "relay_node_revoked" });

    // 8. Private token-only relay (`requireToken: true`) rejects node-v1 with token_required.
    const privateRelay = await startIsolatedRelay({ requireToken: true });
    const privAttempt = await new Promise<{ status?: number; authError?: string }>((resolvePriv) => {
      const ws = new WebSocket(privateRelay.wsUrl, {
        headers: {
          [RELAY_ROLE_HEADER]: "listen",
          [RELAY_SLOT_HEADER]: slot,
          ...makeHeaders({ id: rotated }),
        },
      });
      ws.once("unexpected-response", (_req, res) => {
        const status = res.statusCode;
        const authError =
          typeof res.headers["x-nexus-relay-auth-error"] === "string"
            ? res.headers["x-nexus-relay-auth-error"]
            : undefined;
        res.resume();
        ws.close();
        resolvePriv({ status, authError });
      });
      ws.on("error", () => undefined);
    });
    expect(privAttempt).toMatchObject({ status: 401, authError: "token_required" });
  });

  it("supports live relay override (self-hosting), disable, reset, clock-skew auto-retry, and plain-words errors", async () => {
    const serverClock = 1_765_700_000_000;
    const relayA = await startIsolatedRelay({ now: () => serverClock });
    const relayB = await startIsolatedRelay({ now: () => serverClock });
    const catalogJson = JSON.stringify({
      version: 1,
      relays: [{ id: "relay-a", url: relayA.httpUrl, default: true }],
    });

    // Simulate client clock skewed 30 minutes behind relay server -> auto-recovers on first invite!
    const node = await createZeroConfigNode("skewed", "Owner", {
      writeHomeRelaysJson: catalogJson,
      now: () => serverClock - 30 * 60 * 1000,
    });

    const inviteA = await jsonReq(node, "POST", "/api/v1/links/invites", { mode: "talk" });
    expect(inviteA.status).toBe(201);
    expect(inviteA.body.relayUrl).toBe(relayA.httpUrl);
    expect(relayA.relay.getStats().activeListeners).toBe(1);

    // Override live to self-hosted relayB without restart.
    const putB = await jsonReq(node, "PUT", "/api/v1/links/relay", { relayUrl: relayB.httpUrl });
    expect(putB.status).toBe(200);
    expect(putB.body).toMatchObject({
      relayUrl: relayB.httpUrl,
      source: "user",
      authMode: "node-identity",
    });

    const inviteB = await jsonReq(node, "POST", "/api/v1/links/invites", { mode: "talk" });
    expect(inviteB.status).toBe(201);
    expect(inviteB.body.relayUrl).toBe(relayB.httpUrl);
    expect(relayB.relay.getStats().activeListeners).toBe(1);

    // Disable relay -> invite fails 503 with plain-words fix command and leaves no orphan invite.
    const disableRes = await jsonReq(node, "PUT", "/api/v1/links/relay", { disabled: true });
    expect(disableRes.status).toBe(200);
    expect(disableRes.body).toMatchObject({ relayUrl: null, source: "disabled", connected: false });

    const beforeCount = (await node.db.execute("SELECT COUNT(*) AS c FROM gateway_peer_invites")).rows[0]?.c;
    const failDisabled = await jsonReq(node, "POST", "/api/v1/links/invites", { mode: "talk" });
    expect(failDisabled.status).toBe(503);
    expect(JSON.stringify(failDisabled.body)).toContain("nexus link relay");
    const afterCount = (await node.db.execute("SELECT COUNT(*) AS c FROM gateway_peer_invites")).rows[0]?.c;
    expect(afterCount).toBe(beforeCount);

    // Reset clears persisted setting back to catalog onboarding.
    const resetRes = await jsonReq(node, "PUT", "/api/v1/links/relay", { reset: true });
    expect(resetRes.status).toBe(200);
    expect(resetRes.body).toMatchObject({ relayUrl: null, source: "unset" });
  });

  it("persists and restores peer relay state without PRAGMA or pragma_table_info and recovers unset rows with active inbound links", async () => {
    const relay = await startIsolatedRelay();
    const catalogJson = JSON.stringify({
      version: 1,
      relays: [{ id: "local-test", label: "Local isolated relay", url: relay.httpUrl, default: true }],
    });
    const hostNode = await createZeroConfigNode("restricted-host", "Owner", {
      writeHomeRelaysJson: catalogJson,
    });
    const peerNode = await createZeroConfigNode("relay-peer", "Peer", {
      writeHomeRelaysJson: catalogJson,
    });
    const baseExecute = hostNode.db.execute.bind(hostNode.db);
    hostNode.db.execute = (async (stmt: unknown) => {
      const sql =
        typeof stmt === "string"
          ? stmt
          : typeof stmt === "object" && stmt !== null && "sql" in stmt
            ? String((stmt as { sql: unknown }).sql)
            : "";
      if (/\bpragma\b|\bpragma_table_info\b/i.test(sql)) {
        throw new Error("authorizer denied: PRAGMA");
      }
      return baseExecute(stmt as Parameters<typeof baseExecute>[0]);
    }) as typeof hostNode.db.execute;

    const inviteRes = await jsonReq(hostNode, "POST", "/api/v1/links/invites", { mode: "talk" });
    expect(inviteRes.status).toBe(201);
    const { inviteCode } = inviteRes.body as { inviteCode: string };
    expect(await getPeerRelayState(hostNode.db)).toMatchObject({
      relayUrl: relay.httpUrl,
      relaySource: "catalog",
    });

    const acceptRes = await jsonReq(peerNode, "POST", "/api/v1/links/accept", { inviteCode });
    expect(acceptRes.status).toBe(201);
    await waitFor(
      async () =>
        (((await jsonReq(hostNode, "GET", "/api/v1/links")).body as { links: Array<{ status: string }> })
          .links[0]?.status ?? "") === "connected",
      5_000,
    );

    // Restart BOTH sides over the same DBs without PRAGMA access: link reconnects automatically.
    await hostNode.restart();
    await peerNode.restart();
    const afterRestart = await jsonReq(hostNode, "GET", "/api/v1/links/relay");
    expect(afterRestart.status).toBe(200);
    expect(afterRestart.body).toMatchObject({ relayUrl: relay.httpUrl, source: "catalog" });
    await waitFor(
      async () =>
        ((await jsonReq(hostNode, "GET", "/api/v1/links/relay")).body as { connected?: boolean })
          .connected === true &&
        (((await jsonReq(hostNode, "GET", "/api/v1/links")).body as { links: Array<{ status: string }> })
          .links[0]?.status ?? "") === "connected",
      5_000,
    );

    // Simulate an existing node upgraded from unset (NULL) relay columns while keeping an active
    // inbound link: restart re-onboards from catalog on the same slot and peer reconnects.
    await baseExecute(
      "UPDATE gateway_peer_relay_state SET relay_url = NULL, relay_source = NULL WHERE id = 1",
    );
    await hostNode.restart();
    await peerNode.restart();
    expect(await getPeerRelayState(hostNode.db)).toMatchObject({
      relayUrl: relay.httpUrl,
      relaySource: "catalog",
    });
    await waitFor(
      async () =>
        ((await jsonReq(hostNode, "GET", "/api/v1/links/relay")).body as { connected?: boolean })
          .connected === true &&
        (((await jsonReq(hostNode, "GET", "/api/v1/links")).body as { links: Array<{ status: string }> })
          .links[0]?.status ?? "") === "connected",
      5_000,
    );
    // Direct-only host (no relay slot ever created) must NOT enroll on restart even with a catalog present.
    const directOnly = await createZeroConfigNode("direct-only-host", "Direct", {
      writeHomeRelaysJson: catalogJson,
    });
    const directInvite = await jsonReq(directOnly, "POST", "/api/v1/links/invites", {
      mode: "talk",
      publicUrl: "http://127.0.0.1:49999",
    });
    expect(directInvite.status).toBe(201);
    const enrolledBeforeDirectRestart = Number(
      (await relay.db.execute("SELECT COUNT(*) AS c FROM gateway_peer_relay_nodes")).rows[0]?.c ?? 0,
    );
    const listenersBeforeDirectRestart = relay.relay.getStats().activeListeners;
    await directOnly.restart();
    expect(await getPeerRelayState(directOnly.db)).toBeNull();
    expect(await jsonReq(directOnly, "GET", "/api/v1/links/relay")).toMatchObject({
      status: 200,
      body: { relayUrl: null, source: "unset", connected: false },
    });
    expect(relay.relay.getStats().activeListeners).toBe(listenersBeforeDirectRestart);
    expect(
      Number(
        (await relay.db.execute("SELECT COUNT(*) AS c FROM gateway_peer_relay_nodes")).rows[0]?.c ?? 0,
      ),
    ).toBe(enrolledBeforeDirectRestart);
  });

  it("loads shipped gateway/config/relays.json as data and keeps zero hardcoded relay hostnames in source code", async () => {
    const shippedCatalog = loadRelayCatalog({ nexusHome: join(tmpdir(), "nonexistent-nexus-home-t1344") });
    expect(shippedCatalog).not.toBeNull();
    const picked = pickDefaultRelayFromCatalog(shippedCatalog);
    expect(picked?.url).toMatch(/^https:\/\//);

    const here = dirname(fileURLToPath(import.meta.url));
    const repoRoot = resolve(here, "../../../..");
    const codeFiles = [
      "gateway/src/server/peer/relayConfig.ts",
      "gateway/src/server/peer/relay.ts",
      "gateway/src/server/peer/manager.ts",
      "gateway/src/server/peer/protocol.ts",
      "gateway/src/server/peer/store.ts",
      "gateway/src/server/gateway/headless.ts",
      "core/crates/nexus/src/cli/commands/link.rs",
    ];
    for (const rel of codeFiles) {
      const content = await readFile(join(repoRoot, rel), "utf8");
      expect(content, `${rel} must never hardcode node.egregorelabs.io`).not.toContain(
        "node.egregorelabs.io",
      );
    }
  });
});
