// @vitest-environment node
// TDD for POST /api/login.
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { describe, it, expect, vi, beforeEach } from "vitest";
import { createClient, type Client } from "@libsql/client";

import { initSchema } from "@server/conversation/store";
import type { CommandIntentSender } from "@server/api/http";
import { localOperatorCaller } from "@server/auth/webAuthMode";

// ── helpers ──────────────────────────────────────────────────────────────────

async function makeDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await initSchema(db);
  return db;
}

function makeCommandMock(): CommandIntentSender {
  return {
    submit: vi.fn(async (_kind, request) => ({
      sessionId: "sess_mock_1",
      name: (request as { name?: string }).name ?? "unknown",
      token: "t",
    })) as CommandIntentSender["submit"],
  };
}

// ── We test the handler logic directly, not via HTTP.
// The handler factory is exported for DI; the Route export is framework glue.

import { makeLoginHandler, makeGetLoginHandler } from "./login";
import { currentHuman, registerHuman } from "@server/identity/human";
import { runWithSocketLocality } from "@server/auth/requestIdentity";
import { migrateGatewayStore } from "@server/store/migrations";
import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { canonicalDeviceAuthPayload, canonicalEnrollmentProofPayload, sha256Hex } from "@server/devices/crypto";
import {
  approveDeviceEnrollment,
  claimDeviceEnrollment,
  issueDeviceAuthChallenge,
  issueDeviceEnrollment,
  revokeDevice,
  updateRemoteAccessPolicy,
  verifyDeviceAuthChallenge,
} from "@server/devices/store";
import { seedSignedUpOwner } from "../../test/ownerFixture";

describe("POST /api/login", () => {
  let db: Client;
  let commands: CommandIntentSender;

  beforeEach(async () => {
    db = await makeDb();
    commands = makeCommandMock();
  });

  it("registers and returns Set-Cookie with the token", async () => {
    let idSeq = 0;
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      remoteAddress: "127.0.0.1",
    });

    const req = new Request("http://localhost/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "alex", password: "pw" }),
    });

    const res = await handler(req);
    expect(res.status).toBe(200);

    const body = (await res.json()) as { ok: boolean; csrfToken: string };
    expect(body.ok).toBe(true);
    expect(body.csrfToken).toMatch(/^id_/);

    const cookie = res.headers.get("set-cookie");
    expect(cookie).not.toBeNull();
    expect(cookie).toMatch(/nexus_human=/);
    expect(cookie).toMatch(/nexus_csrf=/);
    expect(cookie).toMatch(/HttpOnly/i);
    expect(cookie).toMatch(/SameSite=Lax/i);
    expect(cookie).toMatch(/Path=\//i);
  });

  it("returns 400 on missing name", async () => {
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => "x",
      now: () => 0,
    });

    const req = new Request("http://localhost/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({}),
    });

    const res = await handler(req);
    expect(res.status).toBe(400);
    const body = (await res.json()) as { error: string };
    expect(body.error).toMatch(/name/i);
  });

  it("returns 400 on missing password", async () => {
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => "x",
      now: () => 0,
    });

    const req = new Request("http://localhost/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "alex" }),
    });

    const res = await handler(req);
    expect(res.status).toBe(400);
    const body = (await res.json()) as { error: string };
    expect(body.error).toMatch(/password/i);
  });

  it("returns 401 when an existing account password is wrong", async () => {
    let idSeq = 0;
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      remoteAddress: "127.0.0.1",
    });

    await handler(new Request("http://localhost/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "alex", password: "pw" }),
    }));

    const res = await handler(new Request("http://localhost/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "alex", password: "wrong" }),
    }));

    expect(res.status).toBe(401);
  });

  it("keeps the immutable human and principal ids across repeated login and rename", async () => {
    let idSeq = 0;
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      remoteAddress: "127.0.0.1",
    });
    const login = (name: string) => handler(new Request("http://localhost/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, password: "pw" }),
    }));

    expect((await login("alex")).status).toBe(200);
    const account = (await db.execute(
      "SELECT human_user_id FROM gateway_human_user WHERE name_key = 'alex'",
    )).rows[0]!;
    await db.execute({
      sql: "UPDATE gateway_human_user SET name_key = ?, name = ? WHERE human_user_id = ?",
      args: ["alex-renamed", "Alex Renamed", String(account.human_user_id)],
    });
    expect((await login("alex-renamed")).status).toBe(200);

    const sessions = await db.execute(
      `SELECT human_user_id, principal_id FROM gateway_human_session
       ORDER BY cookie_token`,
    );
    expect(sessions.rows).toHaveLength(2);
    expect(new Set(sessions.rows.map((row) => String(row.human_user_id)))).toEqual(
      new Set([String(account.human_user_id)]),
    );
    expect(new Set(sessions.rows.map((row) => String(row.principal_id))).size).toBe(1);
    const principals = await db.execute("SELECT COUNT(*) AS n FROM gateway_principals");
    expect(Number(principals.rows[0]!.n)).toBe(1);
  });

  it("returns 400 on blank name", async () => {
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => "x",
      now: () => 0,
    });

    const req = new Request("http://localhost/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "   " }),
    });

    const res = await handler(req);
    expect(res.status).toBe(400);
  });

  it("returns 400 on non-JSON body", async () => {
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => "x",
      now: () => 0,
    });

    const req = new Request("http://localhost/api/login", {
      method: "POST",
      body: "not json",
    });

    const res = await handler(req);
    expect(res.status).toBe(400);
  });

  it("refuses unknown-name signup remotely in remote-human mode with 403 signup_disabled and matches wrong-password response", async () => {
    let idSeq = 0;
    await registerHuman(
      { name: "existing-admin", password: "secret" },
      { db, commands, genId: () => `seed_${++idSeq}`, now: () => 1_000_000 },
    );
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: {},
      remoteAddress: "203.0.113.10",
    });

    const unknownRes = await handler(new Request("https://node.egregorelabs.io/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "stranger", password: "pw" }),
    }));
    expect(unknownRes.status).toBe(403);
    expect(unknownRes.headers.get("set-cookie")).toBeNull();
    const unknownBody = (await unknownRes.json()) as { error: string; code?: string };
    expect(unknownBody.code).toBe("signup_disabled");

    const wrongPwRes = await handler(new Request("https://node.egregorelabs.io/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "existing-admin", password: "wrong" }),
    }));
    expect(wrongPwRes.status).toBe(403);
    expect(wrongPwRes.headers.get("set-cookie")).toBeNull();
    const wrongPwBody = (await wrongPwRes.json()) as { error: string; code?: string };
    expect(wrongPwBody).toEqual(unknownBody);

    const users = await db.execute("SELECT name_key FROM gateway_human_user");
    expect(users.rows.map((r) => String(r.name_key))).toEqual(["existing-admin"]);
  });

  it("allows unknown-name signup on direct loopback without forwarded headers in remote-human mode and marks session_locality local", async () => {
    let idSeq = 0;
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: {},
    });

    const res = await runWithSocketLocality(
      { remoteAddress: "127.0.0.1", forwarded: false },
      () =>
        handler(new Request("http://127.0.0.1:4100/api/login", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ name: "loopback-admin", password: "pw" }),
        })),
    );
    expect(res.status).toBe(200);
    const setCookies = res.headers.getSetCookie();
    const token = setCookies
      .find((c) => c.startsWith("nexus_human="))!
      .split(";")[0]!
      .slice("nexus_human=".length);
    const identity = await currentHuman(token, { db, now: () => 1_000_001 });
    expect(identity).toMatchObject({
      name: "loopback-admin",
      sessionLocality: "local",
    });
  });

  it("refuses unknown-name signup on loopback when forwarded proxy headers are present", async () => {
    let idSeq = 0;
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: {},
    });

    for (const proxyHeader of ["x-forwarded-for", "x-forwarded-proto", "x-forwarded-port", "forwarded"]) {
      const res = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          handler(new Request("http://127.0.0.1:4100/api/login", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              [proxyHeader]: proxyHeader === "x-forwarded-proto" ? "https" : "203.0.113.9",
            },
            body: JSON.stringify({ name: `proxied-${proxyHeader}`, password: "pw" }),
          })),
      );
      expect(res.status).toBe(403);
      expect((await res.json()) as { code?: string }).toMatchObject({ code: "signup_disabled" });
    }
  });

  it("allows unknown-name signup remotely when NEXUS_ALLOW_REMOTE_SIGNUP=1 is set", async () => {
    let idSeq = 0;
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: { NEXUS_ALLOW_REMOTE_SIGNUP: "1" },
      remoteAddress: "203.0.113.10",
    });

    const res = await handler(new Request("https://node.egregorelabs.io/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "remote-allowed", password: "pw" }),
    }));
    expect(res.status).toBe(200);
  });

  it("allows existing user login remotely with correct password while keeping session_locality remote", async () => {
    let idSeq = 0;
    await registerHuman(
      { name: "owner", password: "pw" },
      { db, commands, genId: () => `seed_${++idSeq}`, now: () => 1_000_000 },
    );
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: { NEXUS_PUBLIC_URL: "https://node.egregorelabs.io" },
    });

    const res = await runWithSocketLocality(
      { remoteAddress: "127.0.0.1", forwarded: true },
      () =>
        handler(new Request("http://127.0.0.1:4100/api/login", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-forwarded-for": "203.0.113.42",
            "x-forwarded-proto": "https",
          },
          body: JSON.stringify({ name: "owner", password: "pw" }),
        })),
    );
    expect(res.status).toBe(200);
    const token = res.headers
      .getSetCookie()
      .find((c) => c.startsWith("nexus_human="))!
      .split(";")[0]!
      .slice("nexus_human=".length);
    const identity = await currentHuman(token, { db, now: () => 1_000_001 });
    expect(identity).toMatchObject({
      name: "owner",
      sessionLocality: "remote",
    });
  });

  it("sets Secure on nexus_human and nexus_csrf cookies only when the request itself is https", async () => {
    let idSeq = 0;
    await registerHuman(
      { name: "owner", password: "pw" },
      { db, commands, genId: () => `seed_${++idSeq}`, now: () => 1_000_000 },
    );

    const viaProxy = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `proxy_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: {},
      remoteAddress: "127.0.0.1",
    });
    const proxyRes = await viaProxy(new Request("http://127.0.0.1:4100/api/login", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-forwarded-proto": "https",
      },
      body: JSON.stringify({ name: "owner", password: "pw" }),
    }));
    expect(proxyRes.status).toBe(200);
    const proxyCookies = proxyRes.headers.getSetCookie();
    expect(proxyCookies).toHaveLength(2);
    for (const c of proxyCookies) expect(c).toMatch(/;\s*Secure\b/i);

    const forwardedProtoRes = await viaProxy(new Request("http://127.0.0.1:4100/api/login", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        forwarded: "for=203.0.113.5;proto=https",
      },
      body: JSON.stringify({ name: "owner", password: "pw" }),
    }));
    expect(forwardedProtoRes.status).toBe(200);
    for (const c of forwardedProtoRes.headers.getSetCookie()) expect(c).toMatch(/;\s*Secure\b/i);

    const directHttpsRes = await viaProxy(new Request("https://node.egregorelabs.io/api/login", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "owner", password: "pw" }),
    }));
    expect(directHttpsRes.status).toBe(200);
    for (const c of directHttpsRes.headers.getSetCookie()) expect(c).toMatch(/;\s*Secure\b/i);

    const loopbackHttpWithPublicHttps = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `lb_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: { NEXUS_PUBLIC_URL: "https://node.egregorelabs.io" },
      remoteAddress: "127.0.0.1",
    });
    const loopbackHttpRes = await loopbackHttpWithPublicHttps(
      new Request("http://127.0.0.1:4100/api/login", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "owner", password: "pw" }),
      }),
    );
    expect(loopbackHttpRes.status).toBe(200);
    for (const c of loopbackHttpRes.headers.getSetCookie()) expect(c).not.toMatch(/;\s*Secure\b/i);

    const spoofedHttp = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `http_${++idSeq}`,
      now: () => 1_000_000,
      authMode: "remote-human",
      env: {},
      remoteAddress: "198.51.100.7",
    });
    const spoofedRes = await spoofedHttp(new Request("http://127.0.0.1:4100/api/login", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-forwarded-proto": "https",
      },
      body: JSON.stringify({ name: "owner", password: "pw" }),
    }));
    expect(spoofedRes.status).toBe(200);
    for (const c of spoofedRes.headers.getSetCookie()) expect(c).not.toMatch(/;\s*Secure\b/i);
  });
});

describe("GET /api/login — session check", () => {
  let db: Client;
  let commands: CommandIntentSender;

  beforeEach(async () => {
    db = await makeDb();
    commands = makeCommandMock();
  });

  it("returns 200 with name+project when cookie is valid", async () => {
    // Seed a session
    let seq = 0;
    const humanDeps = {
      db,
      commands,
      genId: () => `id_get_${++seq}`,
      now: () => 1_000_000,
    };
    const { cookieToken } = await registerHuman({ name: "blake", password: "pw" }, humanDeps);

    const handler = makeGetLoginHandler({ db: async () => db, now: () => 1_000_000 });
    const req = new Request("http://localhost/api/login", {
      headers: { cookie: `nexus_human=${cookieToken}` },
    });

    const res = await handler(req);
    expect(res.status).toBe(200);
    const body = (await res.json()) as { name: string; project: string };
    expect(body.name).toBe("blake");
    expect(body.project).toBe("default");
  });

  it("returns 401 in remote mode when no cookie is present", async () => {
    const handler = makeGetLoginHandler({ db: async () => db, authMode: "remote" });
    const req = new Request("http://localhost/api/login");
    const res = await handler(req);
    expect(res.status).toBe(401);
  });

  it("returns 401 in remote mode when cookie token is unknown", async () => {
    const handler = makeGetLoginHandler({ db: async () => db, authMode: "remote" });
    const req = new Request("http://localhost/api/login", {
      headers: { cookie: "nexus_human=bogus_token" },
    });
    const res = await handler(req);
    expect(res.status).toBe(401);
  });

  it("fails closed on unauthenticated direct loopback GET /api/login and succeeds when daemon-verified operator token is presented", async () => {
    const handler = makeGetLoginHandler({
      db: async () => db,
      authMode: "local",
      verifyLocalOperatorToken: async (token) => token === "nx_op_login_test",
    });

    const unauthRes = await runWithSocketLocality(
      { remoteAddress: "127.0.0.1", forwarded: false },
      () => handler(new Request("http://127.0.0.1:4100/api/login")),
    );
    expect(unauthRes.status).toBe(401);
    expect(await unauthRes.json()).toMatchObject({
      error: "not logged in",
      directLoopback: true,
    });

    const authedRes = await runWithSocketLocality(
      { remoteAddress: "127.0.0.1", forwarded: false },
      () =>
        handler(
          new Request("http://127.0.0.1:4100/api/login", {
            headers: { "x-nexus-operator-token": "nx_op_login_test" },
          }),
        ),
    );
    expect(authedRes.status).toBe(200);
    expect(await authedRes.json()).toMatchObject({
      name: localOperatorCaller().name,
      project: "default",
      mode: "local",
      principalType: "human",
      directLoopback: true,
    });
  });

  it("U1: refuses credential-free GET /api/login with 401 directLoopback=false on remote sockets or forwarded proxy headers even in local-operator mode", async () => {
    const handler = makeGetLoginHandler({
      db: async () => db,
      authMode: "local",
      verifyLocalOperatorToken: async (token) => token === "nx_op_login_test",
    });
    const directRes = await runWithSocketLocality(
      { remoteAddress: "127.0.0.1", forwarded: false },
      () =>
        handler(
          new Request("http://127.0.0.1:4100/api/login", {
            headers: { "x-nexus-operator-token": "nx_op_login_test" },
          }),
        ),
    );
    expect(directRes.status).toBe(200);
    expect(await directRes.json()).toMatchObject({
      principalType: "human",
      directLoopback: true,
    });

    // Forwarded proxy headers on loopback -> 401 { error: "not logged in", directLoopback: false }
    for (const headers of [
      { "x-forwarded-for": "203.0.113.9" },
      { forwarded: "for=203.0.113.9;proto=https" },
      { "x-forwarded-host": "node.egregorelabs.io" },
      { "x-forwarded-proto": "https" },
    ] as Record<string, string>[]) {
      const proxiedRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () => handler(new Request("http://127.0.0.1:4100/api/login", { headers })),
      );
      expect(proxiedRes.status).toBe(401);
      expect(await proxiedRes.json()).toEqual({
        error: "not logged in",
        directLoopback: false,
        ownerEnrolled: false,
        ownerName: null,
        remoteAccessEnabled: false,
        webAuthnRpId: null,
        principalType: null,
      });
    }

    // Remote socket without cookies in local-operator mode -> 401 { error: "not logged in", directLoopback: false }
    const unauthLocalModeRemote = makeGetLoginHandler({
      db: async () => db,
      authMode: "local-operator",
      remoteAddress: "203.0.113.99",
    });
    const remoteRes = await unauthLocalModeRemote(new Request("https://node.egregorelabs.io/api/login"));
    expect(remoteRes.status).toBe(401);
    expect(await remoteRes.json()).toEqual({
      error: "not logged in",
      directLoopback: false,
      ownerEnrolled: false,
      ownerName: null,
      remoteAccessEnabled: false,
      webAuthnRpId: null,
      principalType: null,
    });

    const unauthRemote = makeGetLoginHandler({
      db: async () => db,
      authMode: "remote-human",
      remoteAddress: "203.0.113.99",
    });
    const unauthRes = await unauthRemote(new Request("https://node.egregorelabs.io/api/login"));
    expect(unauthRes.status).toBe(401);
    expect(await unauthRes.json()).toEqual({
      error: "not logged in",
      directLoopback: false,
      ownerEnrolled: false,
      ownerName: null,
      remoteAccessEnabled: false,
      webAuthnRpId: null,
      principalType: null,
    });
  });

  it("authenticates active device sessions on GET /api/login and rejects revoked, disabled, or conflicting sessions", async () => {
    const tmpDir = mkdtempSync(join(tmpdir(), "nexus-login-device-"));
    const canonicalDb = createClient({ url: pathToFileURL(join(tmpDir, "gateway.db")).href });
    try {
      await migrateGatewayStore(canonicalDb);
      await seedSignedUpOwner(canonicalDb);
      const now = 1_700_000_000_000;
      await updateRemoteAccessPolicy(canonicalDb, {
        enabled: true,
        carrierMode: "direct",
        now,
      });

      const { publicKey, privateKey } = generateKeyPairSync("ed25519");
      const publicKeySpkiB64 = (
        publicKey.export({ format: "der", type: "spki" }) as Buffer
      ).toString("base64");
      const fingerprint = sha256Hex(Buffer.from(publicKeySpkiB64, "base64"));
      const nodeId = "node-test-login-1";
      const keyEpoch = 1;

      const issued = await issueDeviceEnrollment(canonicalDb, { now });
      const enrollPayload = canonicalEnrollmentProofPayload({
        nodeId,
        enrollmentCode: issued.pairingCode,
        publicKeyFingerprint: fingerprint,
      });
      await claimDeviceEnrollment(canonicalDb, {
        pairingCode: issued.pairingCode,
        label: "Remote Desktop",
        deviceKind: "desktop",
        authKind: "ed25519",
        publicKeySpkiB64,
        nodeId,
        proofSignatureB64: cryptoSign(null, enrollPayload, privateKey).toString("base64url"),
        allowedOrigins: ["https://node.egregorelabs.io"],
        now,
      });
      const approved = await approveDeviceEnrollment(canonicalDb, {
        enrollmentId: issued.enrollmentId,
        confirmationCode: issued.confirmationCode,
        keyEpoch,
        now,
      });

      const ch = await issueDeviceAuthChallenge(canonicalDb, {
        deviceId: approved.device.deviceId,
        nodeId,
        keyEpoch,
        now,
      });
      const authPayload = canonicalDeviceAuthPayload({
        nodeId,
        deviceId: approved.device.deviceId,
        keyEpoch,
        challengeB64: ch.challengeB64,
      });
      const session = await verifyDeviceAuthChallenge(canonicalDb, {
        deviceId: approved.device.deviceId,
        challengeId: ch.challengeId,
        nodeId,
        expectedNodeKeyEpoch: keyEpoch,
        keyEpoch,
        signatureB64: cryptoSign(null, authPayload, privateKey).toString("base64url"),
        allowedOrigins: ["https://node.egregorelabs.io"],
        now,
      });

      let seq = 0;
      const { cookieToken: humanCookie } = await registerHuman(
        { name: "owner", password: "pw" },
        { db, commands, genId: () => `id_conflict_${++seq}`, now: () => now },
      );

      const handler = makeGetLoginHandler({
        db: async () => db,
        canonicalDb: () => canonicalDb,
        authMode: "local-operator",
        now: () => now + 1000,
      });

      // Active device session succeeds with principalType: "device" and devicePrincipal summary.
      const activeRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          handler(
            new Request("https://node.egregorelabs.io/api/login", {
              headers: {
                cookie: `nexus_device_session=${session.token}`,
                "x-forwarded-proto": "https",
              },
            }),
          ),
      );
      expect(activeRes.status).toBe(200);
      expect(await activeRes.json()).toEqual({
        name: "Remote Desktop",
        project: "default",
        role: "device",
        principalType: "device",
        directLoopback: false,
        ownerEnrolled: true,
        ownerName: "Owner",
        remoteAccessEnabled: true,
        webAuthnRpId: null,
        devicePrincipal: {
          deviceId: approved.device.deviceId,
          sessionId: session.sessionId,
          keyEpoch,
          policyRevision: session.policyRevision,
          grantRevision: 1,
          scopes: [],
          resources: {
            agentIds: [],
            threadIds: [],
            projectIds: [],
            operateActions: [],
            denyAgentIds: [],
            denyThreadIds: [],
          },
          operateExpiresAt: null,
        },
      });

      // Conflicting nexus_human + nexus_device_session cookies fail closed with 401.
      const conflictRes = await handler(
        new Request("https://node.egregorelabs.io/api/login", {
          headers: {
            cookie: `nexus_human=${humanCookie}; nexus_device_session=${session.token}`,
          },
        }),
      );
      expect(conflictRes.status).toBe(401);
      expect(await conflictRes.json()).toEqual({
        error: "conflicting credentials",
        directLoopback: false,
        ownerEnrolled: true,
        ownerName: "Owner",
        remoteAccessEnabled: true,
        webAuthnRpId: null,
        principalType: null,
      });

      // Disabling remote access rejects with 403 remote_access_disabled (never falls back to local-operator).
      await updateRemoteAccessPolicy(canonicalDb, {
        enabled: false,
        now: now + 2000,
      });
      const disabledRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          handler(
            new Request("http://127.0.0.1:4100/api/login", {
              headers: { cookie: `nexus_device_session=${session.token}` },
            }),
          ),
      );
      expect(disabledRes.status).toBe(403);
      expect(await disabledRes.json()).toEqual({
        error: "remote access is disabled on this node",
        code: "remote_access_disabled",
        directLoopback: true,
        ownerEnrolled: true,
        ownerName: "Owner",
        remoteAccessEnabled: false,
        webAuthnRpId: null,
        principalType: null,
      });

      // Re-enable remote access, then revoke the device -> 401 device_revoked.
      await updateRemoteAccessPolicy(canonicalDb, {
        enabled: true,
        now: now + 3000,
      });
      await revokeDevice(canonicalDb, {
        deviceId: approved.device.deviceId,
        reason: "lost_laptop",
        now: now + 4000,
      });
      const revokedRes = await handler(
        new Request("https://node.egregorelabs.io/api/login", {
          headers: { cookie: `nexus_device_session=${session.token}` },
        }),
      );
      expect(revokedRes.status).toBe(401);
      expect(await revokedRes.json()).toEqual({
        error: "device session revoked or expired",
        code: "device_revoked",
        directLoopback: false,
        ownerEnrolled: true,
        ownerName: "Owner",
        remoteAccessEnabled: true,
        webAuthnRpId: null,
        principalType: null,
      });
    } finally {
      canonicalDb.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("resolves a human login as a Principal with facet, tier, and scopes", async () => {
    let seq = 0;
    const { cookieToken } = await registerHuman(
      { name: "principal-human", password: "pw" },
      {
        db,
        commands,
        genId: () => `id_principal_${++seq}`,
        now: () => 1_000_000,
      },
    );

    const principal = await currentHuman(cookieToken, { db, now: () => 1_000_001 });

    expect(principal).toMatchObject({
      name: "principal-human",
      project: "default",
      kind: "human",
      tier: "admin",
      credentialFacet: "human",
      scopes: expect.arrayContaining(["message:send", "message:read"]),
    });
  });

  it("allows passwordless loopback POST /api/login with a verified daemon operator token and rejects remote or invalid tokens", async () => {
    let seq = 0;
    const handler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_t1707_${++seq}`,
      now: () => 1_700_000_000_000,
      remoteAddress: "127.0.0.1",
      verifyLocalOperatorToken: async (token) => token === "nx_op_valid_local",
    });

    const okRes = await handler(
      new Request("http://127.0.0.1:4101/api/login", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_valid_local",
        },
        body: JSON.stringify({}),
      }),
    );
    expect(okRes.status).toBe(200);
    const okBody = (await okRes.json()) as { ok: boolean; csrfToken: string; mode?: string };
    expect(okBody.ok).toBe(true);
    expect(okBody.mode).toBe("local-operator");
    expect(okBody.csrfToken).toBeTruthy();
    expect(okRes.headers.get("set-cookie")).toContain("nexus_human=");

    // Second passwordless loopback bootstrap (e.g. new browser tab / cleared cookies) must also succeed.
    const secondOkRes = await handler(
      new Request("http://127.0.0.1:4101/api/login", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_valid_local",
        },
        body: JSON.stringify({}),
      }),
    );
    expect(secondOkRes.status).toBe(200);
    const secondBody = (await secondOkRes.json()) as { ok: boolean; csrfToken: string; mode?: string };
    expect(secondBody.ok).toBe(true);
    expect(secondBody.mode).toBe("local-operator");
    expect(secondOkRes.headers.get("set-cookie")).toContain("nexus_human=");

    const badTokRes = await handler(
      new Request("http://127.0.0.1:4101/api/login", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_invalid",
        },
        body: JSON.stringify({}),
      }),
    );
    expect(badTokRes.status).toBe(401);

    const remoteHandler = makeLoginHandler({
      db: async () => db,
      commands,
      genId: () => `id_t1707_rem_${++seq}`,
      now: () => 1_700_000_000_000,
      remoteAddress: "203.0.113.42",
      verifyLocalOperatorToken: async (token) => token === "nx_op_valid_local",
    });
    const remoteRes = await remoteHandler(
      new Request("https://node.egregorelabs.io/api/login", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_valid_local",
        },
        body: JSON.stringify({ name: "remote-attacker" }),
      }),
    );
    expect(remoteRes.status).toBe(400);
  });
});
