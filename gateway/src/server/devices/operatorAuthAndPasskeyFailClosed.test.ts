// @vitest-environment node
import { createHash, generateKeyPairSync, randomBytes, sign as cryptoSign } from "node:crypto";
import dgram from "node:dgram";
import dns from "node:dns";
import http, { createServer as createHttpServer, request as httpRequest, type IncomingMessage } from "node:http";
import https, { request as httpsRequest } from "node:https";
import net, { createServer as createNetServer, type AddressInfo, type Socket } from "node:net";
import tls from "node:tls";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket from "ws";

import { attachAguiWsUpgrade } from "@server/agui/ws.mjs";
import type { CommandIntentSender } from "@server/api/http";
import { initSchema } from "@server/conversation/store";
import { createHeadlessGatewayServer } from "@server/gateway/headless";
import { registerHuman } from "@server/identity/human";
import { makeGetLoginHandler, makeLoginHandler } from "@server/httpApi/login";
import { loadOrCreateNodeSigningIdentity } from "@server/peer/nodeIdentity";
import { PeerLinkManager } from "@server/peer/manager";
import { PEER_WS_PATH } from "@server/peer/protocol";
import { createPeerRelayMember } from "@server/peer/store";
import {
  authorizeOriginRemoteSessionCaller,
  registerPeerSessionHandlers,
  syncOwnerCredentialsWithPeer,
} from "@server/peer/sessionProxy";
import { TunnelClient } from "@server/remote/tunnelClient";
import { REMOTE_TUNNEL_WS_PATH } from "@server/remote/tunnelProtocol";
import { TunnelRelay } from "@server/remote/tunnelRelay";
import { GatewayChangeBus } from "@server/store/changeBus";
import { runWithSocketLocality } from "@server/auth/requestIdentity";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { createTestNodeTlsCertManager } from "../../test/testTlsCa";
import { seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { makeDispatch } from "../../routes/api/v1/$";
import {
  canonicalDeviceAuthPayload,
  canonicalEnrollmentProofPayload,
  sha256Buffer,
} from "./crypto";
import { DeviceSessionHub } from "./sessionHub";
import {
  claimDeviceEnrollment,
  isDeviceSessionStillActive,
  issueDeviceEnrollment,
  listOwnerDevices,
  readRemoteAccessPolicy,
  resolveActiveDeviceSession,
  updateRemoteAccessPolicy,
} from "./store";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  vi.restoreAllMocks();
  while (cleanups.length > 0) {
    await Promise.resolve().then(() => cleanups.pop()!()).catch(() => undefined);
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

async function createTempDb(prefix: string): Promise<{ dir: string; db: Client }> {
  const dir = await mkdtemp(join(tmpdir(), prefix));
  tempDirs.push(dir);
  const db = createClient({ url: pathToFileURL(join(dir, "gateway.db")).href });
  cleanups.push(() => db.close());
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  return { dir, db };
}

function generateEs256Passkey(credentialId = `cred_${randomBytes(12).toString("base64url")}`) {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  return {
    credentialId,
    authKind: "webauthn_es256" as const,
    spkiB64,
    fingerprint,
    buildAssertion(opts: {
      challengeB64: string;
      origin: string;
      rpId?: string;
      type?: "webauthn.get" | "webauthn.create";
      flags?: number;
      signCount?: number;
    }) {
      const rpId = opts.rpId ?? new URL(opts.origin).hostname;
      const authData = Buffer.alloc(37);
      sha256Buffer(rpId).copy(authData, 0);
      authData[32] = opts.flags ?? 0x05;
      authData.writeUInt32BE(opts.signCount ?? 1, 33);
      const clientDataJSON = Buffer.from(
        JSON.stringify({
          type: opts.type ?? "webauthn.get",
          challenge: opts.challengeB64,
          origin: opts.origin,
          crossOrigin: false,
        }),
        "utf8",
      );
      const signedData = Buffer.concat([authData, sha256Buffer(clientDataJSON)]);
      const signature = cryptoSign("sha256", signedData, privateKey);
      return {
        authenticatorDataB64: authData.toString("base64url"),
        clientDataJSONB64: clientDataJSON.toString("base64url"),
        signatureB64: signature.toString("base64url"),
        type: opts.type ?? "webauthn.get",
      };
    },
  };
}

function httpOverRelay(options: {
  port: number;
  hostHeader: string;
  caCertPem?: string;
  method?: string;
  path: string;
  headers?: Record<string, string>;
  body?: string;
}): Promise<{ status: number; headers: IncomingMessage["headers"]; body: string }> {
  return new Promise((resolve, reject) => {
    const onResponse = (res: IncomingMessage) => {
      const chunks: Buffer[] = [];
      res.on("data", (c: Buffer) => chunks.push(c));
      res.on("end", () => {
        resolve({
          status: res.statusCode ?? 0,
          headers: res.headers,
          body: Buffer.concat(chunks).toString("utf8"),
        });
      });
      res.on("error", reject);
    };
    const req = options.caCertPem
      ? httpsRequest(
          {
            hostname: "127.0.0.1",
            port: options.port,
            servername: options.hostHeader,
            ca: options.caCertPem,
            method: options.method ?? "GET",
            path: options.path,
            headers: {
              ...options.headers,
              host: options.hostHeader,
            },
          },
          onResponse,
        )
      : httpRequest(
          {
            hostname: "127.0.0.1",
            port: options.port,
            method: options.method ?? "GET",
            path: options.path,
            headers: {
              ...options.headers,
              host: options.hostHeader,
            },
          },
          onResponse,
        );
    req.on("error", reject);
    if (options.body !== undefined) req.write(options.body);
    req.end();
  });
}

function encodeTerminalFrame(kind: number, payload: Buffer): Buffer {
  const header = Buffer.alloc(5);
  header.writeUInt8(kind, 0);
  header.writeUInt32BE(payload.length, 1);
  return Buffer.concat([header, payload]);
}

async function createFakeDaemonSocket(dir: string, tokenHolder: { token: string; bootId: string }) {
  const nexusHome = join(dir, "nexus-home");
  await mkdir(nexusHome, { recursive: true });
  const ipcSockPath = join(nexusHome, "daemon-ipc.sock");
  const ipcToken = `ipc_tok_${tokenHolder.bootId}`;
  let queryCalls = 0;

  const server = createNetServer((conn) => {
    let buf = Buffer.alloc(0);
    conn.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) break;
        const body = buf.subarray(4, 4 + len).toString("utf8");
        buf = buf.subarray(4 + len);
        const req = JSON.parse(body) as {
          version?: number;
          requestId?: string;
          call?: { mode?: string; method?: string };
        };
        let reply: Record<string, unknown>;
        if (req.call?.mode === "query" && req.call.method === "local.operator.token") {
          queryCalls += 1;
          reply = {
            version: 1,
            requestId: req.requestId,
            result: {
              token: tokenHolder.token,
              daemonBootId: tokenHolder.bootId,
              name: "operator",
              project: "default",
            },
          };
        } else {
          reply = {
            version: 1,
            requestId: req.requestId,
            error: { code: -32601, message: "unknown" },
          };
        }
        const payload = Buffer.from(JSON.stringify(reply), "utf8");
        const frame = Buffer.allocUnsafe(4 + payload.length);
        frame.writeUInt32BE(payload.length, 0);
        payload.copy(frame, 4);
        conn.write(frame);
        conn.end();
      }
    });
  });

  await new Promise<void>((resolve) => server.listen(ipcSockPath, resolve));
  cleanups.push(
    () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  );
  await writeFile(
    join(nexusHome, "daemon-ipc-endpoint.json"),
    JSON.stringify({
      version: 1,
      path: ipcSockPath,
      token: ipcToken,
      daemonBootId: tokenHolder.bootId,
      createdAt: Date.now(),
    }),
  );
  return { nexusHome, getQueryCalls: () => queryCalls };
}

async function startFakeTerminalEndpoint(manifestDir: string, sessionId: string) {
  await mkdir(manifestDir, { recursive: true });
  const sockPath = join(manifestDir, `term-${sessionId}.sock`);
  const token = `tok_${sessionId}`;
  const openSockets = new Set<Socket>();

  const netServer = createNetServer((conn) => {
    openSockets.add(conn);
    conn.on("error", () => {});
    conn.on("close", () => openSockets.delete(conn));
    let buf = Buffer.alloc(0);
    let authed = false;
    conn.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 5) {
        const kind = buf.readUInt8(0);
        const len = buf.readUInt32BE(1);
        if (buf.length < 5 + len) break;
        const payload = buf.subarray(5, 5 + len);
        buf = buf.subarray(5 + len);
        if (!authed && kind === 0x01 && payload.toString("utf8") === token) {
          authed = true;
          conn.write(encodeTerminalFrame(0x10, Buffer.from(sessionId, "utf8")));
          conn.write(encodeTerminalFrame(0x11, Buffer.from("pty-ready\r\n", "utf8")));
        }
      }
    });
  });

  await new Promise<void>((resolve) => netServer.listen(sockPath, resolve));
  await writeFile(
    join(manifestDir, `${sessionId.replace(/[/:.]/g, "-")}.json`),
    JSON.stringify({ session_id: sessionId, path: sockPath, token }),
  );
  cleanups.push(async () => {
    for (const s of openSockets) s.destroy();
    await new Promise<void>((resolve) => netServer.close(() => resolve()));
  });
}

function isLoopbackHost(host: string | undefined): boolean {
  if (!host) return true;
  const normalized = host.trim().toLowerCase().replace(/^\[|\]$/g, "");
  return (
    normalized === "localhost" ||
    normalized === "127.0.0.1" ||
    normalized.startsWith("127.") ||
    normalized === "::1" ||
    normalized === "::ffff:127.0.0.1"
  );
}

function extractNetConnectTarget(
  args: unknown[],
): { kind: "unix"; path: string } | { kind: "tcp"; host?: string; port?: number } {
  let first = args[0];
  let second = args[1];
  // Node's net.connect / tls.connect forwards normalized `[options, cb]` to Socket.prototype.connect
  if (Array.isArray(first)) {
    second = first[1];
    first = first[0];
  }
  if (typeof first === "string") {
    return { kind: "unix", path: first };
  }
  if (first && typeof first === "object") {
    const opts = first as { path?: unknown; host?: unknown; port?: unknown };
    if (typeof opts.path === "string") {
      return { kind: "unix", path: opts.path };
    }
    return {
      kind: "tcp",
      host: typeof opts.host === "string" ? opts.host : undefined,
      port: typeof opts.port === "number" ? opts.port : undefined,
    };
  }
  if (typeof first === "number") {
    return {
      kind: "tcp",
      host: typeof second === "string" ? second : undefined,
      port: first,
    };
  }
  return { kind: "tcp" };
}

function installStrictZeroOutboundSpies() {
  const outboundCalls: string[] = [];

  vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    const target = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    let host: string | undefined;
    try {
      host = new URL(target, "http://127.0.0.1").hostname;
    } catch {
      host = target;
    }
    if (!isLoopbackHost(host)) {
      outboundCalls.push(`fetch:${target}`);
      throw new Error(`unexpected outbound fetch: ${target}`);
    }
    outboundCalls.push(`fetch:${target}`);
    throw new Error(`unexpected fetch during offline test: ${target}`);
  });

  const origSocketConnect = net.Socket.prototype.connect;
  vi.spyOn(net.Socket.prototype, "connect").mockImplementation(function (
    this: Socket,
    ...args: unknown[]
  ) {
    const target = extractNetConnectTarget(args);
    if (target.kind === "tcp" && target.host && !isLoopbackHost(target.host)) {
      outboundCalls.push(`net.connect:${target.host}`);
      throw new Error(`unexpected outbound net.connect: ${target.host}`);
    }
    return (origSocketConnect as (...a: unknown[]) => Socket).apply(this, args);
  });

  const origDnsLookup = dns.lookup;
  vi.spyOn(dns, "lookup").mockImplementation(((
    hostname: string,
    ...rest: unknown[]
  ) => {
    if (!isLoopbackHost(hostname)) {
      outboundCalls.push(`dns.lookup:${hostname}`);
      const cb = rest.find((a) => typeof a === "function") as
        | ((err: NodeJS.ErrnoException) => void)
        | undefined;
      const err = new Error(`unexpected outbound dns.lookup: ${hostname}`) as NodeJS.ErrnoException;
      err.code = "ENOTFOUND";
      if (cb) {
        queueMicrotask(() => cb(err));
        return undefined as never;
      }
      throw err;
    }
    return (origDnsLookup as (...a: unknown[]) => unknown)(hostname, ...rest);
  }) as typeof dns.lookup);

  vi.spyOn(dns.promises, "lookup").mockImplementation((async (hostname: string) => {
    if (!isLoopbackHost(hostname)) {
      outboundCalls.push(`dns.promises.lookup:${hostname}`);
      throw new Error(`unexpected outbound dns.promises.lookup: ${hostname}`);
    }
    return { address: "127.0.0.1", family: 4 };
  }) as typeof dns.promises.lookup);

  vi.spyOn(dgram, "createSocket").mockImplementation((() => {
    outboundCalls.push("dgram.createSocket");
    throw new Error("unexpected outbound dgram.createSocket");
  }) as typeof dgram.createSocket);

  const origHttpCreateConn = http.Agent.prototype.createConnection;
  vi.spyOn(http.Agent.prototype, "createConnection").mockImplementation(function (
    this: http.Agent,
    options: http.ClientRequestArgs,
    cb?: (err: Error | null, socket: Socket) => void,
  ) {
    const host = options.host ?? options.hostname ?? undefined;
    if (host && !isLoopbackHost(host)) {
      outboundCalls.push(`http.Agent.createConnection:${host}`);
      throw new Error(`unexpected outbound http connection: ${host}`);
    }
    return (origHttpCreateConn as (...a: unknown[]) => Socket).call(this, options, cb);
  });

  const origHttpsCreateConn = https.Agent.prototype.createConnection;
  vi.spyOn(https.Agent.prototype, "createConnection").mockImplementation(function (
    this: https.Agent,
    options: http.ClientRequestArgs,
    cb?: (err: Error | null, socket: Socket) => void,
  ) {
    const host = options.host ?? options.hostname ?? undefined;
    if (host && !isLoopbackHost(host)) {
      outboundCalls.push(`https.Agent.createConnection:${host}`);
      throw new Error(`unexpected outbound https connection: ${host}`);
    }
    return (origHttpsCreateConn as (...a: unknown[]) => Socket).call(this, options, cb);
  });

  vi.spyOn(http, "request").mockImplementation(((urlOrOpts: unknown) => {
    const rawHost =
      typeof urlOrOpts === "string" || urlOrOpts instanceof URL
        ? new URL(String(urlOrOpts)).hostname
        : ((urlOrOpts as { host?: string; hostname?: string } | undefined)?.hostname ??
          (urlOrOpts as { host?: string } | undefined)?.host);
    outboundCalls.push(`http.request:${rawHost ?? "unknown"}`);
    throw new Error(`unexpected outbound http.request: ${rawHost ?? "unknown"}`);
  }) as typeof http.request);

  vi.spyOn(https, "request").mockImplementation(((urlOrOpts: unknown) => {
    const rawHost =
      typeof urlOrOpts === "string" || urlOrOpts instanceof URL
        ? new URL(String(urlOrOpts)).hostname
        : ((urlOrOpts as { host?: string; hostname?: string } | undefined)?.hostname ??
          (urlOrOpts as { host?: string } | undefined)?.host);
    outboundCalls.push(`https.request:${rawHost ?? "unknown"}`);
    throw new Error(`unexpected outbound https.request: ${rawHost ?? "unknown"}`);
  }) as typeof https.request);

  return outboundCalls;
}

describe("fail-closed operator auth, owner passkey & zero default relay", () => {
  it("(a) fails closed on unauthenticated loopback, removes POST /api/v1/auth/operator-token, and verifies x-nexus-operator-token via daemon IPC", async () => {
    const { dir, db } = await createTempDb("nexus-t1108-a-");
    const tokenHolder = { token: "nx_op_valid_boot1", bootId: "boot_1" };
    const daemon = await createFakeDaemonSocket(dir, tokenHolder);

    const ipcMod = (await import("@server/daemon/ipc")) as Record<string, unknown>;
    expect(typeof ipcMod.verifyDaemonOperatorToken).toBe("function");
    const verifyDaemonOperatorToken = ipcMod.verifyDaemonOperatorToken as (
      token: string,
      opts?: { nexusHome?: string },
    ) => Promise<boolean>;

    // First call queries daemon IPC and caches (bootId, token).
    expect(await verifyDaemonOperatorToken("nx_op_valid_boot1", { nexusHome: daemon.nexusHome })).toBe(true);
    expect(daemon.getQueryCalls()).toBe(1);
    // Repeated match hits cache without another IPC round-trip.
    expect(await verifyDaemonOperatorToken("nx_op_valid_boot1", { nexusHome: daemon.nexusHome })).toBe(true);
    expect(daemon.getQueryCalls()).toBe(1);
    // Mismatch triggers one refresh, still rejects wrong token.
    expect(await verifyDaemonOperatorToken("nx_op_wrong", { nexusHome: daemon.nexusHome })).toBe(false);
    expect(daemon.getQueryCalls()).toBe(2);

    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: (tok: string) =>
        verifyDaemonOperatorToken(tok, { nexusHome: daemon.nexusHome }),
    } as Parameters<typeof makeDispatch>[0]);

    // Unauthenticated loopback must be 401.
    const unauthWhoami = await dispatch(new Request("http://127.0.0.1/api/v1/whoami"));
    expect(unauthWhoami.status).toBe(401);

    // POST /api/v1/auth/operator-token is deleted (404).
    const removedRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/auth/operator-token", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_valid_boot1",
        },
        body: JSON.stringify({ name: "owner", scopes: ["admin:*"] }),
      }),
    );
    expect(removedRes.status).toBe(404);

    // Valid x-nexus-operator-token succeeds on whoami and POST /api/v1/auth/tokens.
    const authedWhoami = await dispatch(
      new Request("http://127.0.0.1/api/v1/whoami", {
        headers: { "x-nexus-operator-token": "nx_op_valid_boot1" },
      }),
    );
    expect(authedWhoami.status).toBe(200);

    const issueScopedRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/auth/tokens", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_valid_boot1",
        },
        body: JSON.stringify({ name: "lens-client", scopes: ["agent:read", "message:read"] }),
      }),
    );
    expect(issueScopedRes.status).toBe(201);
    const issued = (await issueScopedRes.json()) as { accessToken?: string };
    expect(issued.accessToken?.startsWith("nx_at_")).toBe(true);

    // Invalid operator token fails 401; spoofed x-forwarded-for rejects even with valid token.
    const badTokRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/whoami", {
        headers: { "x-nexus-operator-token": "nx_op_invalid" },
      }),
    );
    expect(badTokRes.status).toBe(401);

    const forwardedRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/whoami", {
        headers: {
          "x-nexus-operator-token": "nx_op_valid_boot1",
          "x-forwarded-for": "203.0.113.9",
        },
      }),
    );
    expect([401, 403]).toContain(forwardedRes.status);
  });

  it("(b) supports local-only owner sign-up & discoverable sign-in with zero outbound network calls + multi-passkey + QR owner approval", async () => {
    // Install ALL outbound network spies BEFORE constructing DB/app/TunnelClient/PeerLinkManager.
    const outboundCalls = installStrictZeroOutboundSpies();

    const { dir, db } = await createTempDb("nexus-t1108-b-");
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `t1108-b-${dir}`,
    });
    const opToken = "nx_op_test_owner";
    const hub = new DeviceSessionHub();
    const bus = new GatewayChangeBus();
    const peerLinks = new PeerLinkManager({
      db: () => db,
      localNodeName: "local-b",
      nexusHome: dir,
      machineIdReader: () => `t1108-b-${dir}`,
      changeBus: bus,
    });
    let dispatch!: ReturnType<typeof makeDispatch>;
    const tunnelClient = new TunnelClient({
      db: () => db,
      nodeSigningIdentity: () => signing,
      fetchHandler: (req) => dispatch(req),
    });
    dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      nodeSigningIdentity: () => signing,
      deviceSessionHub: hub,
      tunnelClient: () => tunnelClient,
      peerLinks: () => peerLinks,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok: string) => tok === opToken,
    } as Parameters<typeof makeDispatch>[0]);
    const getLogin = makeGetLoginHandler({
      authMode: "local-operator",
      canonicalDb: () => db,
      remoteAddress: "127.0.0.1",
      verifyLocalOperatorToken: async (tok: string) => tok === opToken,
    } as Parameters<typeof makeGetLoginHandler>[0]);
    cleanups.push(async () => {
      await tunnelClient.stop();
      await peerLinks.stop();
    });
    await tunnelClient.start();
    await peerLinks.start();

    // Pre-enrollment info exposes ownerEnrolled=false, ownerName=null, webAuthnRpId, remoteAccessEnabled, directLoopback, principalType.
    const infoBefore = await dispatch(new Request("http://127.0.0.1/api/v1/device-auth/info"));
    expect(infoBefore.status).toBe(200);
    expect(await infoBefore.json()).toMatchObject({
      ownerEnrolled: false,
      ownerName: null,
      remoteAccessEnabled: false,
    });
    const loginBefore = await getLogin(new Request("http://127.0.0.1/api/login"));
    expect(loginBefore.status).toBe(401);
    expect(await loginBefore.json()).toMatchObject({
      ownerEnrolled: false,
      ownerName: null,
      directLoopback: true,
    });
    const loginOp = await getLogin(
      new Request("http://127.0.0.1/api/login", {
        headers: { "x-nexus-operator-token": opToken },
      }),
    );
    expect(loginOp.status).toBe(200);
    expect(await loginOp.json()).toMatchObject({
      ownerEnrolled: false,
      ownerName: null,
      directLoopback: true,
    });

    // Enable remote access locally first (so WebAuthn rpId is valid for localhost/remote testing) — explicit direct mode.
    const enableRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    expect(enableRes.status).toBe(200);

    // 1. Register first owner passkey via POST /api/v1/devices/owner/challenge + register.
    const passkey1 = generateEs256Passkey("cred_owner_primary");
    const regChgRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/owner/challenge", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({ ownerName: "Owner", label: "MacBook Touch ID" }),
      }),
    );
    expect(regChgRes.status).toBe(200);
    const regChg = (await regChgRes.json()) as {
      challengeId: string;
      challengeB64: string;
      rpId: string;
    };
    const origin = "https://127.0.0.1";
    const regRes1 = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/owner/register", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
          origin,
        },
        body: JSON.stringify({
          challengeId: regChg.challengeId,
          ownerName: "Owner",
          label: "MacBook Touch ID",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: passkey1.spkiB64,
          credentialId: passkey1.credentialId,
          proofAssertion: passkey1.buildAssertion({
            challengeB64: regChg.challengeB64,
            origin,
            rpId: "127.0.0.1",
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(regRes1.status).toBe(201);
    const registered1 = (await regRes1.json()) as {
      device: { deviceId: string; role: string; ownerName: string };
      session?: { token: string };
    };
    expect(registered1.device).toMatchObject({ role: "owner", ownerName: "Owner" });

    // Multi-passkey support: register a second owner passkey for the same owner.
    const passkey2 = generateEs256Passkey("cred_owner_yubikey");
    const regChg2 = (await (
      await dispatch(
        new Request("http://127.0.0.1/api/v1/devices/owner/challenge", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-nexus-operator-token": opToken,
          },
          body: JSON.stringify({ ownerName: "Owner", label: "YubiKey" }),
        }),
      )
    ).json()) as { challengeId: string; challengeB64: string };
    const regRes2 = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/owner/register", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
          origin,
        },
        body: JSON.stringify({
          challengeId: regChg2.challengeId,
          ownerName: "Owner",
          label: "YubiKey",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: passkey2.spkiB64,
          credentialId: passkey2.credentialId,
          proofAssertion: passkey2.buildAssertion({
            challengeB64: regChg2.challengeB64,
            origin,
            rpId: "127.0.0.1",
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(regRes2.status).toBe(201);

    // 2. Discoverable sign-in with { role: "owner" } (NO deviceId supplied) resolves passkey1 by credentialId!
    const authChgRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ role: "owner" }),
      }),
    );
    expect(authChgRes.status).toBe(200);
    const authChg = (await authChgRes.json()) as { challengeId: string; challengeB64: string };

    const verifyRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/device-auth/verify", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          origin,
        },
        body: JSON.stringify({
          challengeId: authChg.challengeId,
          credentialId: passkey1.credentialId,
          keyEpoch: signing.keyEpoch,
          assertion: passkey1.buildAssertion({
            challengeB64: authChg.challengeB64,
            origin,
            rpId: "127.0.0.1",
            type: "webauthn.get",
          }),
        }),
      }),
    );
    expect(verifyRes.status).toBe(200);
    const verified = (await verifyRes.json()) as { token: string; role: string; ownerName: string };
    expect(verified).toMatchObject({ role: "owner", ownerName: "Owner" });

    // Confirm ZERO outbound calls occurred throughout the entire sign-up + sign-in lifecycle.
    expect(outboundCalls).toEqual([]);

    // Confirm whoami reports owner role, Human/Admin, principalType/access, and info reports ownerEnrolled=true.
    const whoamiRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/whoami", {
        headers: { authorization: `Bearer ${verified.token}` },
      }),
    );
    expect(whoamiRes.status).toBe(200);
    expect(await whoamiRes.json()).toMatchObject({
      role: "owner",
      access: "owner",
      kind: "human",
      tier: "admin",
      name: "Owner",
      principalId: `owner:${registered1.device.deviceId}`,
    });

    const infoAfter = await dispatch(new Request("http://127.0.0.1/api/v1/device-auth/info"));
    expect(await infoAfter.json()).toMatchObject({
      ownerEnrolled: true,
      ownerName: "Owner",
      remoteAccessEnabled: true,
    });

    // Grant downgrade on role='owner' must be refused.
    const downgradeRes = await dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${registered1.device.deviceId}/grants`, {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({ scopes: ["read"] }),
      }),
    );
    expect(downgradeRes.status).toBeGreaterThanOrEqual(400);

    // 3. QR pairing approval with { role: "owner", ownerName } creates a role='owner' row too.
    const enrollRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({}),
      }),
    );
    const issuedQr = (await enrollRes.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const phoneKey = generateEs256Passkey("cred_phone_qr_owner");
    const proofPayload = canonicalEnrollmentProofPayload({
      nodeId: signing.nodeId,
      enrollmentCode: issuedQr.pairingCode,
      publicKeyFingerprint: phoneKey.fingerprint,
    });
    const claimRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json", origin },
        body: JSON.stringify({
          pairingCode: issuedQr.pairingCode,
          label: "Owner iPhone QR",
          deviceKind: "phone",
          authKind: "webauthn_es256",
          publicKeySpkiB64: phoneKey.spkiB64,
          credentialId: phoneKey.credentialId,
          proofAssertion: phoneKey.buildAssertion({
            challengeB64: sha256Buffer(proofPayload).toString("base64url"),
            origin,
            rpId: "127.0.0.1",
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(claimRes.status).toBe(202);
    const approveQrRes = await dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issuedQr.enrollmentId}/approve`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({
          confirmationCode: issuedQr.confirmationCode,
          role: "owner",
          ownerName: "Owner",
        }),
      }),
    );
    expect(approveQrRes.status).toBe(200);
    const allDevices = await listOwnerDevices(db);
    const phoneRow = allDevices.find((d) => d.label === "Owner iPhone QR");
    expect(phoneRow).toMatchObject({ role: "owner", ownerName: "Owner", status: "active" });
  });

  it("(c) replicates role=owner P2P across owner nodes and kills live WS/SSE/Terminal streams on everywhere revocation", { timeout: 15_000 }, async () => {
    const setupNode = async (name: string) => {
      const dir = await mkdtemp(join(tmpdir(), `nexus-t1108-c-${name}-`));
      tempDirs.push(dir);
      const db = createClient({ url: pathToFileURL(join(dir, "gw.sqlite")).href });
      await db.execute("PRAGMA busy_timeout = 5000");
      await db.execute("PRAGMA journal_mode = WAL");
      await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
      cleanups.push(() => db.close());
      await seedTestIdentity(db, { agentId: "a_agent", name: "alpha", tier: "agent", metadataJson: '{"ownerSessionId":"local-operator"}', updatedAt: 100 });
      await seedTestRuntime(db, { runtimeId: "r_agent", agentId: "a_agent", sessionId: "s_alpha", harness: "codex", mode: "headless", status: "online", updatedAt: 100 });
      const signing = loadOrCreateNodeSigningIdentity({
        nexusHome: dir,
        readMachineId: () => `machine-${name}-${dir}`,
      });
      const bus = new GatewayChangeBus();
      const hub = new DeviceSessionHub();
      const manager = new PeerLinkManager({
        db: () => db,
        localNodeName: name,
        nexusHome: dir,
        machineIdReader: () => `machine-${name}-${dir}`,
        changeBus: bus,
        allowTalkMode: true,
        pingIntervalMs: 5_000,
        rosterDebounceMs: 15,
      });
      await manager.start();
      const manifestDir = join(dir, "terminal-endpoints");
      await startFakeTerminalEndpoint(manifestDir, "s_alpha");
      const opToken = `nx_op_${name}`;

      const dispatchApi = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "local-operator",
        nodeSigningIdentity: () => signing,
        deviceSessionHub: hub,
        peerLinks: () => manager,
        remoteAddress: "127.0.0.1",
        requireLocalSocket: true,
        verifyLocalOperatorToken: async (tok: string) => tok === opToken,
      } as Parameters<typeof makeDispatch>[0]);

      const server = createHttpServer(async (req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (c: Buffer) => chunks.push(c));
        req.on("end", async () => {
          const url = new URL(req.url ?? "/", `http://127.0.0.1:${(server.address() as AddressInfo).port}`);
          const headers = new Headers();
          for (const [k, v] of Object.entries(req.headers)) {
            if (typeof v === "string") headers.set(k, v);
            else if (Array.isArray(v)) headers.set(k, v.join(", "));
          }
          const abort = new AbortController();
          res.once("close", () => {
            if (!res.writableFinished) abort.abort();
          });
          const bodyBuf = chunks.length > 0 ? Buffer.concat(chunks) : undefined;
          const fetchReq = new Request(url, {
            method: req.method,
            headers,
            signal: abort.signal,
            ...(bodyBuf && req.method !== "GET" && req.method !== "HEAD" ? { body: bodyBuf } : {}),
          });
          const resp = await runWithSocketLocality(
            { remoteAddress: "127.0.0.1", forwarded: false },
            () => dispatchApi(fetchReq),
          );
          res.statusCode = resp.status;
          resp.headers.forEach((val, key) => res.setHeader(key, val));
          res.flushHeaders();
          if (!resp.body) {
            res.end();
            return;
          }
          const reader = resp.body.getReader();
          try {
            while (true) {
              const { value, done } = await reader.read();
              if (done) break;
              if (res.writableEnded || res.destroyed) break;
              res.write(value);
            }
          } finally {
            if (!res.writableEnded) res.end();
          }
        });
      });
      const wsServerRef = await attachAguiWsUpgrade(server, {
        deviceDb: async () => db,
        canonicalDb: async () => db,
        authMode: "local-operator",
        deviceSessionHub: hub,
        peerLinkManager: manager,
        nexusHome: dir,
        fetchHandler: dispatchApi,
      });
      registerPeerSessionHandlers(manager, {
        db: async () => db,
        deviceSessionHub: hub,
        apiV1: async () => new Response("not found", { status: 404 }),
        prompt: async () => new Response("not found", { status: 404 }),
        interrupt: async () => new Response("not found", { status: 404 }),
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const port = (server.address() as AddressInfo).port;
      cleanups.push(async () => {
        await wsServerRef.shutdown();
        await manager.stop();
        server.closeAllConnections?.();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      });
      return { dir, db, signing, manager, hub, port, opToken };
    };

    const nodeA = await setupNode("desk");
    const nodeB = await setupNode("box");

    // Link nodeA <-> nodeB as owner peers via createInvite + acceptInvite.
    const now = Date.now();
    const invite = await nodeB.manager.createInvite({
      node: "desk",
      mode: "owner",
      publicUrl: `http://127.0.0.1:${nodeB.port}`,
    });
    await nodeA.manager.acceptInvite({ inviteCode: invite.inviteCode! });
    await updateRemoteAccessPolicy(nodeA.db, { enabled: true, carrierMode: "direct", actorId: "op", now });
    await updateRemoteAccessPolicy(nodeB.db, { enabled: true, carrierMode: "direct", actorId: "op", now });

    await vi.waitFor(
      async () => {
        expect(nodeA.manager.currentLinkMode("box")).toBe("owner");
        const links = await nodeA.manager.listLinks();
        expect(links.find((l) => l.node === "box")?.status).toBe("connected");
      },
      { timeout: 5_000 },
    );

    // Register owner passkey on Node A via HTTP
    const passkey = generateEs256Passkey("cred_replicated_owner");
    const chgARes = await fetch(`http://127.0.0.1:${nodeA.port}/api/v1/devices/owner/challenge`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-nexus-operator-token": nodeA.opToken,
      },
      body: JSON.stringify({ ownerName: "Owner", label: "Synced Owner Key" }),
    });
    expect(chgARes.status).toBe(200);
    const chgA = (await chgARes.json()) as { challengeId: string; challengeB64: string };
    const regA = await fetch(`http://127.0.0.1:${nodeA.port}/api/v1/devices/owner/register`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-nexus-operator-token": nodeA.opToken,
        origin: `http://127.0.0.1:${nodeA.port}`,
      },
      body: JSON.stringify({
        challengeId: chgA.challengeId,
        ownerName: "Owner",
        label: "Synced Owner Key",
        deviceKind: "browser",
        authKind: "webauthn_es256",
        publicKeySpkiB64: passkey.spkiB64,
        credentialId: passkey.credentialId,
        proofAssertion: passkey.buildAssertion({
          challengeB64: chgA.challengeB64,
          origin: `http://127.0.0.1:${nodeA.port}`,
          rpId: "127.0.0.1",
          type: "webauthn.create",
        }),
      }),
    });
    expect(regA.status).toBe(201);
    const { device: ownerDev } = (await regA.json()) as { device: { deviceId: string } };

    // Explicitly verify P2P sync delivers role='owner' & ownerName='Owner' to Node B.
    await syncOwnerCredentialsWithPeer(
      nodeA.manager,
      "box",
      { name: "owner", node: "desk", kind: "human", tier: "admin" },
      nodeA.db,
      { deviceSessionHub: nodeA.hub },
    );
    const boxDevices = await listOwnerDevices(nodeB.db);
    expect(boxDevices.find((d) => d.deviceId === ownerDev.deviceId)).toMatchObject({
      role: "owner",
      ownerName: "Owner",
      status: "active",
    });

    // Sign in with that replicated owner passkey directly against Node B!
    const chgB = (await (
      await fetch(`http://127.0.0.1:${nodeB.port}/api/v1/device-auth/challenge`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ role: "owner" }),
      })
    ).json()) as { challengeId: string; challengeB64: string };
    const verifyB = await fetch(`http://127.0.0.1:${nodeB.port}/api/v1/device-auth/verify`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        origin: `http://127.0.0.1:${nodeB.port}`,
      },
      body: JSON.stringify({
        challengeId: chgB.challengeId,
        credentialId: passkey.credentialId,
        keyEpoch: nodeB.signing.keyEpoch,
        assertion: passkey.buildAssertion({
          challengeB64: chgB.challengeB64,
          origin: `http://127.0.0.1:${nodeB.port}`,
          rpId: "127.0.0.1",
          type: "webauthn.get",
        }),
      }),
    });
    expect(verifyB.status).toBe(200);
    const { token: boxOwnerToken } = (await verifyB.json()) as { token: string };

    // Open AG-UI WS, SSE /events, AND Terminal WS against Node B using boxOwnerToken.
    const aguiWs = new WebSocket(`ws://127.0.0.1:${nodeB.port}/api/agui/ws`, {
      headers: { authorization: `Bearer ${boxOwnerToken}` },
    });
    const termWs = new WebSocket(`ws://127.0.0.1:${nodeB.port}/api/v1/agent-sessions/s_alpha/terminal`, {
      headers: { authorization: `Bearer ${boxOwnerToken}` },
    });
    await Promise.all([
      new Promise<void>((res, rej) => { aguiWs.once("open", res); aguiWs.once("error", rej); }),
      new Promise<void>((res, rej) => { termWs.once("open", res); termWs.once("error", rej); }),
    ]);

    let sseClosed = false;
    let resolveSseOpen!: () => void;
    const sseOpened = new Promise<void>((res) => { resolveSseOpen = res; });
    const sseReq = httpRequest(
      {
        hostname: "127.0.0.1",
        port: nodeB.port,
        method: "GET",
        path: "/api/v1/agent-sessions/s_alpha/events",
        headers: { authorization: `Bearer ${boxOwnerToken}` },
      },
      (res) => {
        expect(res.statusCode).toBe(200);
        resolveSseOpen();
        res.on("end", () => { sseClosed = true; });
        res.on("close", () => { sseClosed = true; });
        res.resume();
      },
    );
    sseReq.on("error", () => { sseClosed = true; });
    sseReq.end();
    await sseOpened;

    const aguiClosed = new Promise<number>((res) => aguiWs.once("close", (code) => res(code)));
    const termClosed = new Promise<number>((res) => termWs.once("close", (code) => res(code)));

    // Revoke on Node A (default scope: "everywhere") -> broadcasts revocation to Node B -> kills ALL streams!
    const revokeRes = await fetch(
      `http://127.0.0.1:${nodeA.port}/api/v1/devices/${ownerDev.deviceId}/revoke`,
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": nodeA.opToken,
        },
        body: JSON.stringify({ reason: "compromised_laptop" }),
      },
    );
    expect(revokeRes.status).toBe(200);

    await vi.waitFor(async () => {
      const devicesB = await listOwnerDevices(nodeB.db);
      expect(devicesB.find((d) => d.deviceId === ownerDev.deviceId)?.status).toBe("revoked");
    }, { timeout: 5_000 });
    expect(await aguiClosed).toBe(4403);
    expect(await termClosed).toBe(4403);
    await vi.waitFor(() => expect(sseClosed).toBe(true), { timeout: 3_000 });
  });

  it("(d) allows outside owner passkey through tunnelClient, Terminal WS, switch-mode, lifecycle, devices/*, peer/links, sessionProxy while role=device stays 403", { timeout: 15_000 }, async () => {
    const { db: relayDb } = await createTempDb("nexus-t1108-d-relay-");
    const { dir: nodeDir, db: nodeDb } = await createTempDb("nexus-t1108-d-node-");
    await seedTestIdentity(nodeDb, { agentId: "a_triage", name: "triage", tier: "agent", metadataJson: '{"ownerSessionId":"local-operator"}', updatedAt: 100 });
    await seedTestRuntime(nodeDb, { runtimeId: "r_triage", agentId: "a_triage", sessionId: "s_triage", harness: "codex", mode: "headless", status: "online", updatedAt: 100 });
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: nodeDir,
      readMachineId: () => `t1108-d-${nodeDir}`,
    });
    const manifestDir = join(nodeDir, "terminal-endpoints");
    await startFakeTerminalEndpoint(manifestDir, "s_triage");

    const relayPublicUrl = "https://relay.example.test";
    const tunnelRelay = new TunnelRelay({
      db: () => relayDb,
      enabled: true,
      publicUrl: relayPublicUrl,
      relayBaseHost: "relay.example.test",
      sniListenPort: 0,
      sniListenHost: "127.0.0.1",
      heartbeatIntervalMs: 5_000,
      idleTimeoutMs: 30_000,
    });
    await tunnelRelay.start();
    const sniPort = tunnelRelay.sniListenAddress()!.port;

    const relayServer = await createHeadlessGatewayServer(
      {
        aguiObserve: async () => new Response("not found", { status: 404 }),
        apiV1: async () => new Response("not found", { status: 404 }),
        networkMcp: async () => new Response("not found", { status: 404 }),
        webuiApi: async () => new Response("not found", { status: 404 }),
      },
      {
        async startHooks() { return undefined; },
        async startProjection() {},
        async stopProjection() {},
        async stopHooks() {},
        startTunnelRelay: async () => tunnelRelay,
        stopTunnelRelay: async (r) => r?.stop(),
      },
    );
    cleanups.push(() => relayServer.shutdown());
    await new Promise<void>((resolve) => relayServer.listen(0, "127.0.0.1", resolve));
    const relayPort = (relayServer.address() as AddressInfo).port;
    const subdomainHost = `${signing.nodeId}.relay.example.test`;
    const opToken = "nx_op_d_node";
    const hub = new DeviceSessionHub();
    let tunnelClient!: TunnelClient;

    const rawApiDispatch = makeDispatch({
      db: async () => nodeDb,
      canonicalDb: () => nodeDb,
      authMode: "local-operator",
      nodeSigningIdentity: () => signing,
      deviceSessionHub: hub,
      tunnelClient: () => tunnelClient,
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok: string) => tok === opToken,
      daemonQuery: async (method: string) => {
        if (method === "agent.lifecycle" || method === "session.switchMode") {
          return { ok: true, method };
        }
        return { ok: true };
      },
    } as Parameters<typeof makeDispatch>[0]);
    const apiDispatch = (req: Request) =>
      runWithSocketLocality({ remoteAddress: "127.0.0.1", forwarded: false }, () => rawApiDispatch(req));

    const nodeServer = createHttpServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const wsRef = await attachAguiWsUpgrade(nodeServer, {
      deviceDb: async () => nodeDb,
      canonicalDb: async () => nodeDb,
      authMode: "local-operator",
      deviceSessionHub: hub,
      nexusHome: nodeDir,
      fetchHandler: rawApiDispatch,
    });
    cleanups.push(async () => {
      await wsRef.shutdown();
      nodeServer.closeAllConnections?.();
      await new Promise<void>((resolve) => nodeServer.close(() => resolve()));
    });

    const { ca, tlsCertManager } = createTestNodeTlsCertManager(
      join(nodeDir, "remote-tls"),
      signing.nodeId,
      subdomainHost,
    );
    cleanups.push(() => tlsCertManager.close());

    const openRelayWs = (path: string, headers: Record<string, string>) =>
      new WebSocket(`wss://${subdomainHost}${path}`, {
        createConnection: () =>
          tls.connect({
            host: "127.0.0.1",
            port: sniPort,
            servername: subdomainHost,
            ca: ca.caCertPem,
          }),
        headers: { host: subdomainHost, ...headers },
      });

    tunnelClient = new TunnelClient({
      db: () => nodeDb,
      nodeSigningIdentity: () => signing,
      fetchHandler: (req) => rawApiDispatch(req),
      wsUpgradeHandler: (req, socket, head, override) => wsRef.handleTunneledUpgrade(req, socket, head, override),
      tlsCertManager,
      resolveControlWsUrl: () => `ws://127.0.0.1:${relayPort}${REMOTE_TUNNEL_WS_PATH}`,
    });
    tunnelClient.start();
    cleanups.push(() => tunnelClient.stop());

    await apiDispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: relayPublicUrl,
          relayConsentAccepted: true,
        }),
      }),
    );
    await vi.waitFor(() => expect(tunnelClient.getStatus().state).toBe("connected"), { timeout: 5_000 });

    const origin = `https://${subdomainHost}`;

    // Enroll one role='owner' passkey and one role='device' passkey.
    const ownerPasskey = generateEs256Passkey("cred_outside_owner");
    const ownerChg = (await (
      await apiDispatch(
        new Request("http://127.0.0.1/api/v1/devices/owner/challenge", {
          method: "POST",
          headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
          body: JSON.stringify({ ownerName: "Owner", label: "Owner Remote" }),
        }),
      )
    ).json()) as { challengeId: string; challengeB64: string; rpId: string };
    const ownerRegRes = await apiDispatch(
      new Request("http://127.0.0.1/api/v1/devices/owner/register", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken, origin },
        body: JSON.stringify({
          challengeId: ownerChg.challengeId,
          ownerName: "Owner",
          label: "Owner Remote",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: ownerPasskey.spkiB64,
          credentialId: ownerPasskey.credentialId,
          proofAssertion: ownerPasskey.buildAssertion({
            challengeB64: ownerChg.challengeB64,
            origin,
            rpId: ownerChg.rpId,
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(ownerRegRes.status).toBe(201);
    const loginChg = (await (
      await httpOverRelay({
        port: sniPort,
        hostHeader: subdomainHost,
        caCertPem: ca.caCertPem,
        method: "POST",
        path: "/api/v1/device-auth/challenge",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ role: "owner" }),
      })
    )).body;
    const parsedLoginChg = JSON.parse(loginChg) as { challengeId: string; challengeB64: string; webAuthnRpId: string };
    const ownerVerify = await httpOverRelay({
      port: sniPort,
      hostHeader: subdomainHost,
      caCertPem: ca.caCertPem,
      method: "POST",
      path: "/api/v1/device-auth/verify",
      headers: { "content-type": "application/json", origin },
      body: JSON.stringify({
        challengeId: parsedLoginChg.challengeId,
        credentialId: ownerPasskey.credentialId,
        keyEpoch: signing.keyEpoch,
        assertion: ownerPasskey.buildAssertion({
          challengeB64: parsedLoginChg.challengeB64,
          origin,
          rpId: parsedLoginChg.webAuthnRpId,
          type: "webauthn.get",
        }),
      }),
    });
    expect(ownerVerify.status).toBe(200);
    const ownerToken = (JSON.parse(ownerVerify.body) as { token: string }).token;

    // Enroll a role='device' passkey too.
    const devKey = generateEs256Passkey("cred_limited_device");
    const qr = (await (
      await apiDispatch(
        new Request("http://127.0.0.1/api/v1/devices/enrollments", {
          method: "POST",
          headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
          body: JSON.stringify({}),
        }),
      )
    ).json()) as { enrollmentId: string; pairingCode: string; confirmationCode: string };
    const proof = canonicalEnrollmentProofPayload({
      nodeId: signing.nodeId,
      enrollmentCode: qr.pairingCode,
      publicKeyFingerprint: devKey.fingerprint,
    });
    const claimDevRes = await httpOverRelay({
      port: sniPort,
      hostHeader: subdomainHost,
      caCertPem: ca.caCertPem,
      method: "POST",
      path: "/api/v1/device-auth/enroll/claim",
      headers: { "content-type": "application/json", origin },
      body: JSON.stringify({
        pairingCode: qr.pairingCode,
        label: "Shared Tablet",
        deviceKind: "phone",
        authKind: "webauthn_es256",
        publicKeySpkiB64: devKey.spkiB64,
        credentialId: devKey.credentialId,
        proofAssertion: devKey.buildAssertion({
          challengeB64: sha256Buffer(proof).toString("base64url"),
          origin,
          rpId: ownerChg.rpId,
          type: "webauthn.create",
        }),
      }),
    });
    expect(claimDevRes.status).toBe(202);
    const approvedDev = (await (
      await apiDispatch(
        new Request(`http://127.0.0.1/api/v1/devices/enrollments/${qr.enrollmentId}/approve`, {
          method: "POST",
          headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
          body: JSON.stringify({ confirmationCode: qr.confirmationCode }),
        }),
      )
    ).json()) as { device: { deviceId: string } };
    const devChg = JSON.parse(
      (
        await httpOverRelay({
          port: sniPort,
          hostHeader: subdomainHost,
          caCertPem: ca.caCertPem,
          method: "POST",
          path: "/api/v1/device-auth/challenge",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ deviceId: approvedDev.device.deviceId }),
        })
      ).body,
    ) as { challengeId: string; challengeB64: string };
    const devToken = (
      JSON.parse(
        (
          await httpOverRelay({
            port: sniPort,
            hostHeader: subdomainHost,
            caCertPem: ca.caCertPem,
            method: "POST",
            path: "/api/v1/device-auth/verify",
            headers: { "content-type": "application/json", origin },
            body: JSON.stringify({
              deviceId: approvedDev.device.deviceId,
              challengeId: devChg.challengeId,
              keyEpoch: signing.keyEpoch,
              assertion: devKey.buildAssertion({
                challengeB64: devChg.challengeB64,
                origin,
                rpId: ownerChg.rpId,
                type: "webauthn.get",
              }),
            }),
          })
        ).body,
      ) as { token: string }
    ).token;

    // Owner routes SUCCEED with ownerToken and FAIL 403 with devToken!
    const ownerChecks: Array<{ method: string; path: string; body?: string }> = [
      { method: "GET", path: "/api/v1/devices" },
      { method: "GET", path: "/api/v1/links" },
      { method: "POST", path: "/api/v1/sessions/s_triage/switch-mode", body: JSON.stringify({ mode: "headless" }) },
      { method: "POST", path: "/api/v1/agents/a_triage/lifecycle", body: JSON.stringify({ action: "restart" }) },
    ];
    for (const check of ownerChecks) {
      const ownerRes = await httpOverRelay({
        port: sniPort,
        hostHeader: subdomainHost,
        caCertPem: ca.caCertPem,
        method: check.method,
        path: check.path,
        headers: {
          authorization: `Bearer ${ownerToken}`,
          origin,
          ...(check.body ? { "content-type": "application/json" } : {}),
        },
        body: check.body,
      });
      expect(ownerRes.status).not.toBe(401);
      expect(ownerRes.status).not.toBe(403);

      const deviceRes = await httpOverRelay({
        port: sniPort,
        hostHeader: subdomainHost,
        caCertPem: ca.caCertPem,
        method: check.method,
        path: check.path,
        headers: {
          authorization: `Bearer ${devToken}`,
          origin,
          ...(check.body ? { "content-type": "application/json" } : {}),
        },
        body: check.body,
      });
      expect(deviceRes.status).toBe(403);
    }

    // Tunnel/peer internal endpoints stay blocked even for owner!
    for (const blocked of [REMOTE_TUNNEL_WS_PATH, "/api/v1/peer/ws", "/api/v1/peer/relay"]) {
      const blockedWs = await new Promise<number>((resolve) => {
        const ws = openRelayWs(blocked, { authorization: `Bearer ${ownerToken}` });
        ws.once("unexpected-response", (_r, res) => {
          res.resume();
          resolve(res.statusCode ?? 0);
        });
        ws.once("error", () => undefined);
      });
      expect(blockedWs).toBe(403);
    }

    // Terminal WS over tunnel: SUCCEEDS for ownerToken, 403/4403 for devToken!
    const devTermStatus = await new Promise<number>((resolve) => {
      const ws = openRelayWs("/api/v1/agent-sessions/s_triage/terminal", {
        authorization: `Bearer ${devToken}`,
      });
      let settled = false;
      ws.once("unexpected-response", (_r, res) => {
        res.resume();
        if (!settled) {
          settled = true;
          resolve(res.statusCode ?? 0);
        }
      });
      ws.once("close", (code) => {
        if (!settled) {
          settled = true;
          resolve(code);
        }
      });
      ws.once("error", () => undefined);
    });
    expect([403, 4403]).toContain(devTermStatus);

    const ownerTermWs = openRelayWs("/api/v1/agent-sessions/s_triage/terminal", {
      authorization: `Bearer ${ownerToken}`,
    });
    const helloMsg = await new Promise<Record<string, unknown>>((resolve, reject) => {
      ownerTermWs.once("error", reject);
      ownerTermWs.on("message", (d) => {
        const parsed = JSON.parse(String(d)) as Record<string, unknown>;
        if (parsed.t === "hello") resolve(parsed);
      });
    });
    expect(helloMsg).toMatchObject({ t: "hello", sessionId: "s_triage" });
    ownerTermWs.close();

    // sessionProxy authorizeOriginRemoteSessionCaller allows owner passkey caller.
    const whoamiRes = await apiDispatch(
      new Request("http://127.0.0.1/api/v1/whoami", {
        headers: { authorization: `Bearer ${ownerToken}` },
      }),
    );
    expect(whoamiRes.status).toBe(200);
    const ownerCheck = await import("./auth").then(async (authMod) => {
      const resolved = await authMod.resolveDeviceCallerFromToken(nodeDb, ownerToken);
      if (resolved.kind !== "caller") throw new Error("expected caller");
      return authorizeOriginRemoteSessionCaller(resolved.caller, "desk", "session.terminal");
    });
    expect(ownerCheck.ok).toBe(true);
  });

  it("(e) enforces zero default relay, explicit relay consent, zero relay node timestamps, and aggregate /api/v1/relay/status counters", async () => {
    const { db } = await createTempDb("nexus-t1108-e-");
    const opToken = "nx_op_relay_check";
    const tunnelRelay = new TunnelRelay({
      db: () => db,
      enabled: true,
      publicUrl: "https://relay.example.test",
      relayBaseHost: "relay.example.test",
      sniListenPort: 0,
      sniListenHost: "127.0.0.1",
    });
    await tunnelRelay.start();
    cleanups.push(() => tunnelRelay.stop());

    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok: string) => tok === opToken,
    } as Parameters<typeof makeDispatch>[0]);

    // Brand-new untouched computer defaults to carrierMode="relay" with default relay URL, enabled=false, chosenAt=null.
    const initialPolicy = await readRemoteAccessPolicy(db);
    expect(initialPolicy.enabled).toBe(false);
    expect(initialPolicy.carrierMode).toBe("relay");
    expect(initialPolicy.relayUrl).toBeTruthy();
    expect(initialPolicy.chosenAt).toBeNull();

    const getRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        headers: { "x-nexus-operator-token": opToken },
      }),
    );
    expect(getRes.status).toBe(200);
    expect(await getRes.json()).toMatchObject({
      enabled: false,
      carrierMode: "relay",
      relayUrl: initialPolicy.relayUrl,
      defaultRelayUrl: initialPolicy.relayUrl,
      chosenAt: null,
    });

    // Enabling without relayConsentAccepted on default relay mode is rejected (400 relay_consent_required).
    const enableDefaultNoConsent = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(enableDefaultNoConsent.status).toBe(400);

    // Explicitly choosing carrierMode="direct" enables direct mode with relayUrl=null and stamps chosenAt.
    const enableDirect = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    expect(enableDirect.status).toBe(200);
    expect(await enableDirect.json()).toMatchObject({
      enabled: true,
      carrierMode: "direct",
      relayUrl: null,
      defaultRelayUrl: initialPolicy.relayUrl,
    });

    // Setting carrierMode="relay" without relayConsentAccepted=true is rejected (400).
    const noConsent = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.example.test",
        }),
      }),
    );
    expect(noConsent.status).toBe(400);

    // With relayConsentAccepted=true, succeeds and persists relayConsentAt & relayConsentHost.
    const withConsent = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
        body: JSON.stringify({
          enabled: true,
          carrierMode: "relay",
          relayUrl: "https://relay.example.test",
          relayConsentAccepted: true,
        }),
      }),
    );
    expect(withConsent.status).toBe(200);
    const consentBody = (await withConsent.json()) as {
      relayConsentAt?: number | null;
      relayConsentHost?: string | null;
    };
    expect(typeof consentBody.relayConsentAt).toBe("number");
    expect(consentBody.relayConsentHost).toBe("relay.example.test");

    // TunnelRelay pins node with first_seen_at=0, last_seen_at=0 (no timestamps stored!).
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: tempDirs[0]!,
      readMachineId: () => "t1108-e-node",
    });
    const relayServer = await createHeadlessGatewayServer(
      {
        aguiObserve: async () => new Response("not found", { status: 404 }),
        apiV1: async () => new Response("not found", { status: 404 }),
        networkMcp: async () => new Response("not found", { status: 404 }),
        webuiApi: async () => new Response("not found", { status: 404 }),
      },
      {
        async startHooks() { return undefined; },
        async startProjection() {},
        async stopProjection() {},
        async stopHooks() {},
        startTunnelRelay: async () => tunnelRelay,
        stopTunnelRelay: async (r) => r?.stop(),
      },
    );
    cleanups.push(() => relayServer.shutdown());
    await new Promise<void>((resolve) => relayServer.listen(0, "127.0.0.1", resolve));
    const port = (relayServer.address() as AddressInfo).port;

    const clientDb = (await createTempDb("nexus-t1108-e-client-")).db;
    await updateRemoteAccessPolicy(clientDb, {
      enabled: true,
      carrierMode: "relay",
      relayUrl: "https://relay.example.test",
      relayConsentAccepted: true,
      actorId: "op",
    } as Parameters<typeof updateRemoteAccessPolicy>[1]);
    const tc = new TunnelClient({
      db: () => clientDb,
      nodeSigningIdentity: () => signing,
      fetchHandler: async () => new Response("ok", { status: 200 }),
      resolveControlWsUrl: () => `ws://127.0.0.1:${port}${REMOTE_TUNNEL_WS_PATH}`,
    });
    tc.start();
    cleanups.push(() => tc.stop());
    await vi.waitFor(() => expect(tc.getStatus().state).toBe("connected"), { timeout: 4_000 });

    const nodeRow = await db.execute({
      sql: "SELECT first_seen_at, last_seen_at FROM gateway_remote_tunnel_nodes WHERE node_id = ? LIMIT 1",
      args: [signing.nodeId],
    });
    expect(Number(nodeRow.rows[0]?.first_seen_at)).toBe(0);
    expect(Number(nodeRow.rows[0]?.last_seen_at)).toBe(0);

    // Hit relay GET /api/v1/relay/status and check aggregate-only counters exist.
    const statusRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/relay/status", {
        headers: { "x-nexus-operator-token": opToken },
      }),
    );
    expect(statusRes.status).toBe(200);
    const relayStats = (await statusRes.json()) as Record<string, unknown>;
    expect(typeof relayStats.requestsPerMinute).toBe("number");
    expect(typeof relayStats.activeTunnels).toBe("number");
    expect(typeof relayStats.bytesIn).toBe("number");
    expect(typeof relayStats.bytesOut).toBe("number");
    expect(typeof relayStats.refusedCount).toBe("number");
    expect(typeof relayStats.failedCount).toBe("number");
  });

  it("(f) blocks local-operator loopback password signup and password-human cookies on owner/relay-consent/owner-approval routes + enforces owner/revoke & WebAuthn-only owner approval", async () => {
    const { dir, db } = await createTempDb("nexus-t1108-f-");
    await initSchema(db);
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `t1108-f-${dir}`,
    });
    const opToken = "nx_op_p1_2_test";
    const hub = new DeviceSessionHub();
    const commands = {
      submit: vi.fn(async () => ({ sessionId: "s_human_mock", name: "sneaky", token: "t" })),
    } as unknown as CommandIntentSender;

    // 1. Unauthenticated loopback POST /api/login signup MUST be rejected in local-operator mode.
    const localLoginHandler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${Math.random().toString(36).slice(2, 10)}`,
      now: () => Date.now(),
      authMode: "local-operator",
      remoteAddress: "127.0.0.1",
    });
    const localSignupRes = await localLoginHandler(
      new Request("http://127.0.0.1/api/login", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "sneaky-agent", password: "pw" }),
      }),
    );
    expect(localSignupRes.status).toBe(403);
    expect((await localSignupRes.json()) as { code?: string }).toMatchObject({
      code: "signup_disabled",
    });

    // 2. Even if a local password-human session exists in DB, it MUST get 403 on:
    //    - /api/v1/devices/owner/{challenge,register,revoke}
    //    - /api/v1/devices/enrollments/:id/approve with role='owner'
    //    - PUT /api/v1/admin/settings/remote-access (relay consent / remote access mutation)
    const { cookieToken: humanCookie } = await registerHuman(
      { name: "cookie-human", password: "pw" },
      {
        db,
        commands,
        genId: () => `id_h_${Math.random().toString(36).slice(2, 10)}`,
        now: () => Date.now(),
        sessionLocality: "local",
      },
    );

    const dispatchLocalOp = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      nodeSigningIdentity: () => signing,
      deviceSessionHub: hub,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === opToken,
    });
    const dispatchRemoteHuman = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "remote-human",
      nodeSigningIdentity: () => signing,
      deviceSessionHub: hub,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === opToken,
    });

    // Seed remote access enabled + a WebAuthn enrollment claimed so we can test approve(role='owner').
    await updateRemoteAccessPolicy(db, { enabled: true, carrierMode: "direct", actorId: "op", now: Date.now() });
    const issued = await issueDeviceEnrollment(db, { now: Date.now() });
    const webAuthnKey = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
    const spkiB64 = (webAuthnKey.publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
    const fp = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
    const proofPayload = canonicalEnrollmentProofPayload({
      nodeId: signing.nodeId,
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: fp,
    });
    const authData = Buffer.alloc(37);
    sha256Buffer("127.0.0.1").copy(authData, 0);
    authData[32] = 0x05;
    authData.writeUInt32BE(1, 33);
    const clientDataJSON = Buffer.from(
      JSON.stringify({
        type: "webauthn.create",
        challenge: sha256Buffer(proofPayload).toString("base64url"),
        origin: "https://127.0.0.1",
        crossOrigin: false,
      }),
      "utf8",
    );
    const sig = cryptoSign("sha256", Buffer.concat([authData, sha256Buffer(clientDataJSON)]), webAuthnKey.privateKey);
    await claimDeviceEnrollment(db, {
      pairingCode: issued.pairingCode,
      label: "Claimed Passkey",
      deviceKind: "browser",
      authKind: "webauthn_es256",
      publicKeySpkiB64: spkiB64,
      credentialId: "cred_claim_p1_2",
      nodeId: signing.nodeId,
      proofAssertion: {
        authenticatorDataB64: authData.toString("base64url"),
        clientDataJSONB64: clientDataJSON.toString("base64url"),
        signatureB64: sig.toString("base64url"),
        type: "webauthn.create",
      },
      allowedOrigins: ["https://127.0.0.1"],
      now: Date.now(),
    });

    for (const d of [dispatchLocalOp, dispatchRemoteHuman]) {
      const headers = {
        "content-type": "application/json",
        cookie: `nexus_human=${humanCookie}`,
      };
      for (const [method, path, body] of [
        ["POST", "/api/v1/devices/owner/challenge", { ownerName: "Attacker" }],
        [
          "POST",
          "/api/v1/devices/owner/register",
          {
            challengeId: "x",
            ownerName: "Attacker",
            publicKeySpkiB64: spkiB64,
            credentialId: "cred_x",
            proofAssertion: {
              authenticatorDataB64: "x",
              clientDataJSONB64: "x",
              signatureB64: "x",
            },
          },
        ],
        ["POST", "/api/v1/devices/owner/revoke", { scope: "everywhere" }],
        [
          "POST",
          `/api/v1/devices/enrollments/${issued.enrollmentId}/approve`,
          { confirmationCode: issued.confirmationCode, role: "owner" },
        ],
        [
          "PUT",
          "/api/v1/admin/settings/remote-access",
          { enabled: true, carrierMode: "relay", relayUrl: "https://relay.example.test", relayConsentAccepted: true },
        ],
      ] as const) {
        const res = await d(
          new Request(`http://127.0.0.1${path}`, {
            method,
            headers,
            body: JSON.stringify(body),
          }),
        );
        expect(res.status, `${method} ${path} must reject password-human cookie`).toBe(403);
      }
    }

    // 3. Reject ed25519-only enrollment approval with role='owner'.
    const edIssued = await issueDeviceEnrollment(db, { now: Date.now() });
    const edPair = generateKeyPairSync("ed25519");
    const edSpkiB64 = (edPair.publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
    const edFp = sha256Buffer(Buffer.from(edSpkiB64, "base64")).toString("hex");
    const edProof = canonicalEnrollmentProofPayload({
      nodeId: signing.nodeId,
      enrollmentCode: edIssued.pairingCode,
      publicKeyFingerprint: edFp,
    });
    await claimDeviceEnrollment(db, {
      pairingCode: edIssued.pairingCode,
      label: "CLI Ed25519",
      deviceKind: "desktop",
      authKind: "ed25519",
      publicKeySpkiB64: edSpkiB64,
      nodeId: signing.nodeId,
      proofSignatureB64: cryptoSign(null, edProof, edPair.privateKey).toString("base64url"),
      allowedOrigins: ["https://127.0.0.1"],
      now: Date.now(),
    });
    const badOwnerApprove = await dispatchLocalOp(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${edIssued.enrollmentId}/approve`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({ confirmationCode: edIssued.confirmationCode, role: "owner" }),
      }),
    );
    expect(badOwnerApprove.status).toBe(400);

    // 4. Approve WebAuthn enrollment as role='owner', then revoke all owner passkeys via POST /api/v1/devices/owner/revoke.
    const okOwnerApprove = await dispatchLocalOp(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({ confirmationCode: issued.confirmationCode, role: "owner", ownerName: "Owner" }),
      }),
    );
    expect(okOwnerApprove.status).toBe(200);

    const revokeOwnerRes = await dispatchLocalOp(
      new Request("http://127.0.0.1/api/v1/devices/owner/revoke", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
        },
        body: JSON.stringify({ scope: "everywhere" }),
      }),
    );
    expect(revokeOwnerRes.status).toBe(200);
    const revokeBody = (await revokeOwnerRes.json()) as {
      ok: boolean;
      revokedCount: number;
      revokedDeviceIds: string[];
    };
    expect(revokeBody.ok).toBe(true);
    expect(revokeBody.revokedCount).toBe(1);
    const devicesAfter = await listOwnerDevices(db);
    expect(devicesAfter.every((d) => d.role !== "owner" || d.status === "revoked")).toBe(true);
  });

  it("(g) resets legacy pre-Part-B relay policy on migration and refuses unconsented relay dialing on TunnelClient.start()", async () => {
    // Install ALL outbound spies BEFORE DB creation, migration, TunnelClient, or PeerLinkManager.
    const outboundCalls = installStrictZeroOutboundSpies();

    const dir = await mkdtemp(join(tmpdir(), "nexus-t1108-g-"));
    tempDirs.push(dir);
    const db = createClient({ url: pathToFileURL(join(dir, "legacy-gateway.db")).href });
    cleanups.push(() => db.close());

    // Seed a pre-Part-B Gateway DB (with baseline migrations applied, and pre-Part-B remote_access_policy
    // lacking relay_consent_at / relay_consent_host columns) with enabled=1, carrier_mode='relay',
    // relay_url='https://node.egregorelabs.io'.
    await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
    await db.execute("DROP TABLE gateway_remote_access_policy");
    await db.execute(`
      CREATE TABLE gateway_remote_access_policy (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        enabled INTEGER NOT NULL DEFAULT 0,
        carrier_mode TEXT NOT NULL DEFAULT 'none',
        public_url TEXT,
        relay_url TEXT,
        policy_revision INTEGER NOT NULL DEFAULT 1,
        core_sync_pending INTEGER NOT NULL DEFAULT 0,
        last_synced_policy_revision INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0
      )
    `);
    await db.execute(`
      INSERT INTO gateway_remote_access_policy (id, enabled, carrier_mode, public_url, relay_url, policy_revision, updated_at)
      VALUES (1, 1, 'relay', NULL, 'https://node.egregorelabs.io', 3, 1700000000000)
    `);

    await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);

    const migratedPolicy = await readRemoteAccessPolicy(db);
    expect(migratedPolicy.carrierMode).toBe("direct");
    expect(migratedPolicy.relayUrl).toBeNull();
    expect(migratedPolicy.relayConsentAt).toBeNull();

    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `t1108-g-${dir}`,
    });
    const bus = new GatewayChangeBus();
    const peerLinks = new PeerLinkManager({
      db: () => db,
      localNodeName: "legacy-node",
      nexusHome: dir,
      machineIdReader: () => `t1108-g-${dir}`,
      changeBus: bus,
    });
    const tunnelClient = new TunnelClient({
      db: () => db,
      nodeSigningIdentity: () => signing,
      fetchHandler: async () => new Response("not found", { status: 404 }),
    });
    cleanups.push(async () => {
      await tunnelClient.stop();
      await peerLinks.stop();
    });

    await tunnelClient.start();
    await peerLinks.start();
    expect(tunnelClient.getStatus().state).toBe("disabled");
    expect(tunnelClient.getStatus().relayUrl).toBeNull();

    // Even if syncPolicy is called directly with an unconsented or host-mismatched relay policy, TunnelClient NEVER dials.
    tunnelClient.syncPolicy({
      enabled: true,
      carrierMode: "relay",
      publicUrl: null,
      relayUrl: "https://node.egregorelabs.io",
      relayConsentAt: null,
      relayConsentHost: null,
      chosenAt: null,
      policyRevision: 4,
      updatedAt: Date.now(),
    });
    expect(tunnelClient.getStatus().state).toBe("disabled");

    tunnelClient.syncPolicy({
      enabled: true,
      carrierMode: "relay",
      publicUrl: null,
      relayUrl: "https://evil-relay.example.test",
      relayConsentAt: Date.now(),
      relayConsentHost: "relay.example.test",
      chosenAt: Date.now(),
      policyRevision: 5,
      updatedAt: Date.now(),
    });
    expect(tunnelClient.getStatus().state).toBe("disabled");
    expect(outboundCalls).toEqual([]);

    // Verify net.Socket.prototype.connect spy catches normalized `[options, cb]` args too!
    expect(() => {
      const sock = new net.Socket();
      sock.connect([{ host: "node.egregorelabs.io", port: 443 }, () => undefined] as unknown as net.SocketConnectOpts);
    }).toThrow(/unexpected outbound net\.connect/);
    expect(outboundCalls).toEqual(["net.connect:node.egregorelabs.io"]);
  });

  it.each(["sequential", "owner request overlaps revoke", "stream recheck overlaps revoke"] as const)(
    "(%s): revoking another device keeps active owner sessions signed in, while revoking self or toggling remote access off/on invalidates them",
    async (scenario) => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-t1229-"));
    tempDirs.push(dir);
    const db = createClient({ url: pathToFileURL(join(dir, "gateway.db")).href });
    cleanups.push(() => db.close());
    await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
    await initSchema(db);
    const signing = loadOrCreateNodeSigningIdentity({
      nexusHome: dir,
      readMachineId: () => `t1229-${dir}`,
    });
    const hub = new DeviceSessionHub();
    let nowMs = 1_750_000_000_000;

    await updateRemoteAccessPolicy(db, {
      enabled: true,
      carrierMode: "direct",
      publicUrl: "https://desk.example.test",
      actorId: "local-operator",
      now: nowMs,
    });

    const opToken = "nx_op_t1229_test";
    const localDispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      now: () => nowMs,
      nodeSigningIdentity: () => signing,
      deviceSessionHub: hub,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      allowedWebAuthnOrigins: () => ["https://desk.example.test"],
      verifyLocalOperatorToken: async (tok: string) => tok === opToken,
    } as Parameters<typeof makeDispatch>[0]);
    const remoteDispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "remote-human",
      now: () => nowMs,
      nodeSigningIdentity: () => signing,
      deviceSessionHub: hub,
      remoteAddress: "203.0.113.42",
      allowedWebAuthnOrigins: () => ["https://desk.example.test"],
    });

    // 1. Enroll owner passkey on desktop and sign in remotely as owner.
    const ownerPasskey = generateEs256Passkey("cred_owner_t1229");
    const ownerChgRes = await localDispatch(
      new Request("http://127.0.0.1/api/v1/devices/owner/challenge", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": opToken },
        body: JSON.stringify({ ownerName: "Owner" }),
      }),
    );
    expect(ownerChgRes.status).toBe(200);
    const ownerChg = (await ownerChgRes.json()) as { challengeId: string; challengeB64: string };
    const ownerRegRes = await localDispatch(
      new Request("http://127.0.0.1/api/v1/devices/owner/register", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": opToken,
          origin: "https://desk.example.test",
        },
        body: JSON.stringify({
          challengeId: ownerChg.challengeId,
          ownerName: "Owner",
          label: "Owner Phone",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: ownerPasskey.spkiB64,
          credentialId: ownerPasskey.credentialId,
          proofAssertion: ownerPasskey.buildAssertion({
            challengeB64: ownerChg.challengeB64,
            origin: "https://desk.example.test",
            rpId: "desk.example.test",
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(ownerRegRes.status).toBe(201);
    const ownerReg = (await ownerRegRes.json()) as {
      device: { deviceId: string };
      sessionId: string;
      token: string;
    };
    const policyBeforeRevoke = (await readRemoteAccessPolicy(db)).policyRevision;

    // 2. Pair and approve a separate scoped device, and obtain its session token.
    const enrollRes = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/devices/enrollments", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${ownerReg.token}`,
        },
        body: JSON.stringify({}),
      }),
    );
    expect(enrollRes.status).toBe(201);
    const issued = (await enrollRes.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const pairedPasskey = generateEs256Passkey("cred_paired_t1229");
    const proofPayload = canonicalEnrollmentProofPayload({
      nodeId: signing.nodeId,
      enrollmentCode: issued.pairingCode,
      publicKeyFingerprint: pairedPasskey.fingerprint,
    });
    const claimRes = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json", origin: "https://desk.example.test" },
        body: JSON.stringify({
          pairingCode: issued.pairingCode,
          label: "Old Tablet",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: pairedPasskey.spkiB64,
          credentialId: pairedPasskey.credentialId,
          proofAssertion: pairedPasskey.buildAssertion({
            challengeB64: sha256Buffer(proofPayload).toString("base64url"),
            origin: "https://desk.example.test",
            rpId: "desk.example.test",
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(claimRes.status).toBe(202);
    const approveRes = await remoteDispatch(
      new Request(`https://desk.example.test/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${ownerReg.token}`,
        },
        body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
      }),
    );
    expect(approveRes.status).toBe(200);
    const approved = (await approveRes.json()) as { device?: { deviceId: string }; deviceId?: string };
    const pairedDeviceId = approved.device?.deviceId ?? approved.deviceId!;

    const devChgRes = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: pairedDeviceId }),
      }),
    );
    const devChg = (await devChgRes.json()) as { challengeId: string; challengeB64: string };
    const devVerifyRes = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json", origin: "https://desk.example.test" },
        body: JSON.stringify({
          challengeId: devChg.challengeId,
          deviceId: pairedDeviceId,
          keyEpoch: signing.keyEpoch,
          assertion: pairedPasskey.buildAssertion({
            challengeB64: devChg.challengeB64,
            origin: "https://desk.example.test",
            rpId: "desk.example.test",
            type: "webauthn.get",
          }),
        }),
      }),
    );
    expect(devVerifyRes.status).toBe(200);
    const pairedSession = (await devVerifyRes.json()) as { token: string };

    // 3. Owner revokes the paired device from their owner session.
    nowMs += 1000;
    const revokeAnotherDevice = () => remoteDispatch(
      new Request(`https://desk.example.test/api/v1/devices/${pairedDeviceId}/revoke`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${ownerReg.token}`,
        },
        body: JSON.stringify({ reason: "no_longer_needed" }),
      }),
    );
    let revokeResponse: Promise<Response> | undefined;
    const revokeOnce = () => (revokeResponse ??= revokeAnotherDevice());
    const authDb = new Proxy(db, {
      get(target, key) {
        if (key === "execute") {
          const execute: Client["execute"] = async (statement) => {
            const result = await target.execute(statement);
            const sql = typeof statement === "string"
              ? statement
              : "sql" in statement ? statement.sql : "";
            // A normal device revoke may commit while an owner read is in flight.
            // Return all actual DB results unchanged, on either side of the commit.
            if (!revokeResponse && /\bFROM gateway_remote_access_policy\b/i.test(sql)) {
              await revokeOnce();
            }
            return result;
          };
          return execute;
        }
        const value = Reflect.get(target, key, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    let overlappingRead: boolean | undefined;
    if (scenario === "owner request overlaps revoke") {
      overlappingRead = (await resolveActiveDeviceSession(authDb, {
        token: ownerReg.token,
        now: nowMs,
      })).ok;
    } else if (scenario === "stream recheck overlaps revoke") {
      overlappingRead = (await isDeviceSessionStillActive(
        authDb, ownerReg.sessionId, ownerReg.device.deviceId, policyBeforeRevoke, undefined, { now: nowMs },
      )).active;
    }
    const revokeRes = await revokeOnce();
    expect(revokeRes.status).toBe(200);
    const revokeBody = (await revokeRes.json()) as { policyRevision: number };
    expect(revokeBody.policyRevision).toBeGreaterThan(policyBeforeRevoke);

    // The revoked paired device is immediately cut off (401).
    const pairedAfter = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/whoami", {
        headers: { authorization: `Bearer ${pairedSession.token}` },
      }),
    );
    expect(pairedAfter.status).toBe(401);

    // The owner's existing session MUST remain signed in (HTTP + live WS/SSE check)!
    const ownerAfterWhoami = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/whoami", {
        headers: { authorization: `Bearer ${ownerReg.token}` },
      }),
    );
    expect(ownerAfterWhoami.status).toBe(200);
    const ownerAfterDevices = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/devices", {
        headers: { authorization: `Bearer ${ownerReg.token}` },
      }),
    );
    expect(ownerAfterDevices.status).toBe(200);
    const stillActive = await isDeviceSessionStillActive(
      db,
      ownerReg.sessionId,
      ownerReg.device.deviceId,
      policyBeforeRevoke,
      undefined,
      { now: nowMs },
    );
    expect(stillActive.active).toBe(true);
    if (scenario !== "sequential") {
      expect(overlappingRead).toBe(true);
    }

    // 4. Negative control: toggling remote access OFF then back ON MUST still invalidate older owner sessions.
    nowMs += 1000;
    await updateRemoteAccessPolicy(db, {
      enabled: false,
      actorId: "local-operator",
      now: nowMs,
    });
    nowMs += 1000;
    await updateRemoteAccessPolicy(db, {
      enabled: true,
      carrierMode: "direct",
      publicUrl: "https://desk.example.test",
      actorId: "local-operator",
      now: nowMs,
    });
    const ownerAfterPolicyCutover = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/whoami", {
        headers: { authorization: `Bearer ${ownerReg.token}` },
      }),
    );
    expect(ownerAfterPolicyCutover.status).toBe(401);

    // 5. Negative control: signing in fresh as owner and revoking the owner's OWN deviceId MUST sign it out.
    const freshChgRes = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ role: "owner" }),
      }),
    );
    const freshChg = (await freshChgRes.json()) as { challengeId: string; challengeB64: string };
    const freshVerifyRes = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json", origin: "https://desk.example.test" },
        body: JSON.stringify({
          challengeId: freshChg.challengeId,
          credentialId: ownerPasskey.credentialId,
          keyEpoch: signing.keyEpoch,
          assertion: ownerPasskey.buildAssertion({
            challengeB64: freshChg.challengeB64,
            origin: "https://desk.example.test",
            rpId: "desk.example.test",
            type: "webauthn.get",
            signCount: 2,
          }),
        }),
      }),
    );
    expect(freshVerifyRes.status).toBe(200);
    const freshOwner = (await freshVerifyRes.json()) as { token: string };

    // 5a. Non-resurrection control: revoking a device after a policy cutover must NEVER resurrect
    // the older invalidated owner session (ownerReg.token), while keeping freshOwner.token active.
    const enrollRes2 = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/devices/enrollments", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${freshOwner.token}`,
        },
        body: JSON.stringify({}),
      }),
    );
    expect(enrollRes2.status).toBe(201);
    const issued2 = (await enrollRes2.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const pairedPasskey2 = generateEs256Passkey("cred_paired2_t1229");
    const proofPayload2 = canonicalEnrollmentProofPayload({
      nodeId: signing.nodeId,
      enrollmentCode: issued2.pairingCode,
      publicKeyFingerprint: pairedPasskey2.fingerprint,
    });
    const claimRes2 = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json", origin: "https://desk.example.test" },
        body: JSON.stringify({
          pairingCode: issued2.pairingCode,
          label: "Second Tablet",
          deviceKind: "browser",
          authKind: "webauthn_es256",
          publicKeySpkiB64: pairedPasskey2.spkiB64,
          credentialId: pairedPasskey2.credentialId,
          proofAssertion: pairedPasskey2.buildAssertion({
            challengeB64: sha256Buffer(proofPayload2).toString("base64url"),
            origin: "https://desk.example.test",
            rpId: "desk.example.test",
            type: "webauthn.create",
          }),
        }),
      }),
    );
    expect(claimRes2.status).toBe(202);
    const approveRes2 = await remoteDispatch(
      new Request(`https://desk.example.test/api/v1/devices/enrollments/${issued2.enrollmentId}/approve`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${freshOwner.token}`,
        },
        body: JSON.stringify({ confirmationCode: issued2.confirmationCode }),
      }),
    );
    expect(approveRes2.status).toBe(200);
    const approved2 = (await approveRes2.json()) as { device?: { deviceId: string }; deviceId?: string };
    const pairedDeviceId2 = approved2.device?.deviceId ?? approved2.deviceId!;
    const revokeRes2 = await remoteDispatch(
      new Request(`https://desk.example.test/api/v1/devices/${pairedDeviceId2}/revoke`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${freshOwner.token}`,
        },
        body: JSON.stringify({ reason: "cleanup" }),
      }),
    );
    expect(revokeRes2.status).toBe(200);
    const staleOwnerStillRejected = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/whoami", {
        headers: { authorization: `Bearer ${ownerReg.token}` },
      }),
    );
    expect(staleOwnerStillRejected.status).toBe(401);
    const freshOwnerStillValid = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/whoami", {
        headers: { authorization: `Bearer ${freshOwner.token}` },
      }),
    );
    expect(freshOwnerStillValid.status).toBe(200);

    // 5b. Revoking the owner's OWN deviceId MUST sign it out.
    const selfRevoke = await remoteDispatch(
      new Request(`https://desk.example.test/api/v1/devices/${ownerReg.device.deviceId}/revoke`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${freshOwner.token}`,
        },
        body: JSON.stringify({ reason: "self_revoke" }),
      }),
    );
    expect(selfRevoke.status).toBe(200);
    const ownerAfterSelfRevoke = await remoteDispatch(
      new Request("https://desk.example.test/api/v1/whoami", {
        headers: { authorization: `Bearer ${freshOwner.token}` },
      }),
    );
    expect(ownerAfterSelfRevoke.status).toBe(401);
  });
});
