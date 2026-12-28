// Test: cookie→Message Post caller wiring in the /api/v1/$ chokepoint.
// Verifies that a request WITH a valid nexus_human cookie creates a
// command_intents row with human provenance; WITHOUT a valid cookie the message
// write is rejected instead of silently falling back to `operator`.
import { describe, it, expect, vi, beforeEach } from "vitest";
import { spawn } from "node:child_process";
import { createHmac } from "node:crypto";
import { createClient, type Client } from "@libsql/client";

import { initSchema } from "@server/conversation/store";
import { hashClientKey } from "@server/identity/clientKeyHandle";
import { seedDb } from "@drizzle/fixtures/seedDb";
import { registerHuman } from "@server/identity/human";
import { currentBearer, issueBearerToken } from "@server/identity/bearer";
import type { CommandIntentSender, MessagePostSender } from "@server/api/http";
import { AGENT_ATTACH_SCOPE, AGENT_LIFECYCLE_SCOPE } from "@server/auth/principal";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { Kind, Locality, Tier } from "@shared/types";
// The chokepoint must expose a `makeDispatch` factory for DI; we test that.
import { makeDispatch } from "./$";
import { makeLoginHandler } from "../login";
import * as requestIdentity from "@server/auth/requestIdentity";
import { runWithSocketLocality } from "@server/auth/requestIdentity";
import type { PeerLinkManager } from "@server/peer/manager";
import { PeerRelay } from "@server/peer/relay";

vi.mock("node:child_process", async importOriginal => {
  const original = await importOriginal<typeof import("node:child_process")>();
  return { ...original,
    spawn: vi.fn(() => {
      throw new Error("CLI spawn should not be used by Message Post route wiring");
    }),
  };
});

// ── helpers ──────────────────────────────────────────────────────────────────

async function makeDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await initSchema(db);
  return db;
}

it("preserves dotted bearer locality through the stored caller evidence", async () => {
  const db = await makeDb();
  let id = 0;
  const deps = {
    db,
    now: () => 2_000_000,
    genId: () => `external_${++id}`,
    randomSecret: (prefix: string) => `${prefix}_secret_${++id}`,
  };
  const issued = await issueBearerToken(
    {
      actor: {
        name: "outside",
        project: "default",
        kind: Kind.Human,
        locality: Locality.External,
        tier: Tier.Admin,
        scopes: ["message:read"],
      },
      scopes: ["message:read"],
    },
    deps,
  );
  await expect(currentBearer(issued.accessToken, deps)).resolves.toMatchObject({
    kind: Kind.Human,
    locality: Locality.External,
  });
  expect((await db.execute("SELECT json_extract(metadata_json, '$.actor_kind') AS actor_kind FROM gateway_credentials WHERE kind = 'bearer'")).rows[0]?.actor_kind)
    .toBe("external.human");
  db.close();
});

const COMMAND_DDL = `
CREATE TABLE IF NOT EXISTS command_intents (
  command_id        TEXT PRIMARY KEY,
  kind              TEXT NOT NULL,
  status            TEXT NOT NULL,
  project           TEXT NOT NULL,
  caller_name       TEXT NOT NULL,
  caller_session_id TEXT,
  caller_agent_id   TEXT,
  caller_runtime_id TEXT,
  caller_client_key TEXT,
  caller_principal_id TEXT,
  caller_kind       TEXT,
  caller_tier       TEXT,
  idempotency_key   TEXT,
  request_json      TEXT NOT NULL,
  result_json       TEXT,
  error_json        TEXT,
  attempts          INTEGER NOT NULL DEFAULT 0,
  revision          INTEGER NOT NULL DEFAULT 1,
  created_at        INTEGER NOT NULL,
  claimed_at        INTEGER,
  started_at        INTEGER,
  lease_until       INTEGER,
  completed_at      INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_command_intents_idempotency_scope
  ON command_intents(project, kind, COALESCE(caller_client_key, caller_session_id, caller_name), idempotency_key)
  WHERE idempotency_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS command_intent_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  project TEXT NOT NULL,
  session_id TEXT,
  command_id TEXT NOT NULL,
  client_message_id TEXT,
  state TEXT NOT NULL,
  mode TEXT NOT NULL,
  revision INTEGER NOT NULL,
  created_at INTEGER NOT NULL
);
`;

async function makeCommandDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await db.executeMultiple(COMMAND_DDL);
  return db;
}

async function makeCanonicalDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  return db;
}

function makeCommandCapture(): {
  commands: CommandIntentSender;
  calls: Array<{ kind: string; request: unknown }>;
} {
  const calls: Array<{ kind: string; request: unknown }> = [];
  return {
    calls,
    commands: {
      submit: vi.fn(async (kind, request) => {
        calls.push({ kind, request });
        // Return a shape compatible with registerHuman (needs sessionId).
        return {
          sessionId: "sess_mock_chokepoint",
          name: (request as { name?: string })?.name ?? "unknown",
          token: "t",
        };
      }) as CommandIntentSender["submit"],
    },
  };
}

const NOTIFY_HMAC_SECRET = "notify-machine-auth-secret";
const NOTIFY_TIMESTAMP = 1_784_000_000_000;

function signedNotifyRequest(options: {
  rawBody?: string;
  timestamp?: number;
  signature?: string;
  secret?: string;
} = {}): Request {
  const rawBody = options.rawBody ?? JSON.stringify({
    source: "ci",
    topic: "builds",
    payload: { status: "green" },
  });
  const timestamp = options.timestamp ?? NOTIFY_TIMESTAMP;
  const signature = options.signature ?? `sha256=${createHmac(
    "sha256",
    options.secret ?? NOTIFY_HMAC_SECRET,
  ).update(`${timestamp}.${rawBody}`).digest("hex")}`;
  return new Request("http://localhost/api/v1/notify", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-nexus-timestamp": String(timestamp),
      "x-nexus-signature": signature,
    },
    body: rawBody,
  });
}

async function waitForCommand(db: Client) {
  for (let i = 0; i < 50; i++) {
    const res = await db.execute("SELECT * FROM command_intents LIMIT 1");
    if (res.rows[0]) return res.rows[0]!;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("timed out waiting for command_intents row");
}

async function completeCommand(db: Client, commandId: string): Promise<void> {
  await db.execute({
    sql:
      "UPDATE command_intents SET status = 'done', result_json = ?, completed_at = ? " +
      "WHERE command_id = ?",
    args: [JSON.stringify({ messageId: "m_command", fanout: 1 }), 1_000_100, commandId],
  });
}

describe("/api/v1/$ chokepoint — cookie→_caller wiring", () => {
  let db: Client;
  let commandDb: Client;

  beforeEach(async () => {
    db = await makeDb();
    commandDb = await makeCommandDb();
    vi.mocked(spawn).mockClear();
  });

  it("keeps remote-human health public without cookie, bearer, or scopes", async () => {
    const canonicalDb = await makeCanonicalDb();
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
    });

    const res = await dispatch(new Request("http://localhost/api/v1/health"));

    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ status: "ok" });
    expect(spawn).not.toHaveBeenCalled();
  });

  it("exposes live degraded and recovered projection status on GET /api/v1/projection/status and /api/v1/health", async () => {
    const canonicalDb = await makeCanonicalDb();
    let currentStatus = {
      status: "degraded" as "ok" | "degraded",
      lastError: "sqlite_full" as string | null,
      since: 1_700_000_000_000 as number | null,
      throughSeq: 41 as number | null,
      daemonEpoch: "boot-1" as string | null,
      consecutiveFailures: 3,
    };
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      projectionStatus: () => ({ ...currentStatus }),
    });

    const degradedRes = await dispatch(new Request("http://localhost/api/v1/projection/status"));
    expect(degradedRes.status).toBe(200);
    expect(await degradedRes.json()).toEqual({
      status: "degraded",
      lastError: "sqlite_full",
      since: 1_700_000_000_000,
      throughSeq: 41,
      daemonEpoch: "boot-1",
      consecutiveFailures: 3,
    });

    const degradedHealth = await dispatch(new Request("http://localhost/api/v1/health"));
    expect(degradedHealth.status).toBe(200);
    expect(await degradedHealth.json()).toMatchObject({
      status: "ok",
      store: "gateway",
      projection: {
        status: "degraded",
        lastError: "sqlite_full",
        since: 1_700_000_000_000,
        throughSeq: 41,
      },
    });

    currentStatus = {
      status: "ok",
      lastError: null,
      since: null,
      throughSeq: 44,
      daemonEpoch: "boot-1",
      consecutiveFailures: 0,
    };

    const recoveredRes = await dispatch(new Request("http://localhost/api/v1/projection/status"));
    expect(recoveredRes.status).toBe(200);
    expect(await recoveredRes.json()).toEqual({
      status: "ok",
      lastError: null,
      since: null,
      throughSeq: 44,
      daemonEpoch: "boot-1",
      consecutiveFailures: 0,
    });
  });

  it("exposes sanitized short-class hook status on GET /api/v1/hooks/status and /api/v1/health without leaking paths, SQL, or message bodies", async () => {
    const canonicalDb = await makeCanonicalDb();
    let currentHookStatus = {
      status: "degraded" as "ok" | "degraded",
      lastError: "SQLITE_FULL at /home/private/gateway.db running INSERT INTO bus_messages VALUES ('secret-body-text')" as string | null,
      since: 1_700_000_000_000 as number | null,
      consecutiveFailures: 2,
      pendingReceipts: 3,
      abandonedReceipts: 0,
    };
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      hookStatus: () => ({ ...currentHookStatus }),
    });

    const degradedRes = await dispatch(new Request("http://localhost/api/v1/hooks/status"));
    expect(degradedRes.status).toBe(200);
    const degradedBody = await degradedRes.json();
    expect(degradedBody).toEqual({
      status: "degraded",
      lastError: "hook_receipt_error",
      since: 1_700_000_000_000,
      consecutiveFailures: 2,
      pendingReceipts: 3,
      abandonedReceipts: 0,
    });
    const degradedText = JSON.stringify(degradedBody);
    expect(degradedText).not.toContain("/home/private/gateway.db");
    expect(degradedText).not.toContain("INSERT INTO bus_messages");
    expect(degradedText).not.toContain("secret-body-text");

    const healthRes = await dispatch(new Request("http://localhost/api/v1/health"));
    expect(healthRes.status).toBe(200);
    const healthBody = await healthRes.json();
    expect(healthBody).toMatchObject({
      status: "ok",
      store: "gateway",
      hooks: {
        status: "degraded",
        lastError: "hook_receipt_error",
        since: 1_700_000_000_000,
        consecutiveFailures: 2,
        pendingReceipts: 3,
        abandonedReceipts: 0,
      },
    });
    const healthText = JSON.stringify(healthBody);
    expect(healthText).not.toContain("/home/private/gateway.db");
    expect(healthText).not.toContain("INSERT INTO bus_messages");
    expect(healthText).not.toContain("secret-body-text");

    currentHookStatus = {
      status: "ok",
      lastError: null,
      since: null,
      consecutiveFailures: 0,
      pendingReceipts: 0,
      abandonedReceipts: 52,
    };
    const recoveredRes = await dispatch(new Request("http://localhost/api/v1/hooks/status"));
    expect(recoveredRes.status).toBe(200);
    expect(await recoveredRes.json()).toEqual({
      status: "ok",
      lastError: null,
      since: null,
      consecutiveFailures: 0,
      pendingReceipts: 0,
      abandonedReceipts: 52,
    });
  });

  it("never leaks raw sentinels on any unauthenticated status or health endpoint (including 503 store failure)", async () => {
    const sentinel = "SECRET_STATUS_SENTINEL_777";
    const fakePath = "/home/private/.nexus/gateway.db";
    const fakeSql = "SELECT secret_col FROM bus_messages";
    const canonicalDb = await makeCanonicalDb();

    const dispatch200 = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      projectionStatus: () => ({
        status: "degraded",
        lastError: `SQLITE_FULL at ${fakePath} running ${fakeSql} ${sentinel}`,
        since: 1_700_000_000_000,
        throughSeq: 12,
        daemonEpoch: "boot-1",
        consecutiveFailures: 2,
      }),
      hookStatus: () => ({
        status: "degraded",
        lastError: `SQLITE_BUSY at ${fakePath} running ${fakeSql} ${sentinel}`,
        since: 1_700_000_000_000,
        consecutiveFailures: 1,
        pendingReceipts: 1,
      }),
    });

    for (const url of [
      "http://localhost/api/v1/projection/status",
      "http://localhost/api/v1/hooks/status",
      "http://localhost/api/v1/health",
    ]) {
      const res = await dispatch200(new Request(url));
      expect(res.status).toBe(200);
      const text = await res.text();
      expect(text).not.toContain(sentinel);
      expect(text).not.toContain(fakePath);
      expect(text).not.toContain(fakeSql);
    }

    const brokenDb = {
      execute: async () => {
        throw Object.assign(
          new Error(`SQLITE_FULL at ${fakePath} running ${fakeSql} ${sentinel}`),
          { code: "SQLITE_FULL" },
        );
      },
    } as unknown as Client;
    const dispatch503 = makeDispatch({
      db: async () => db,
      canonicalDb: () => brokenDb,
      authMode: "remote",
    });
    const res503 = await dispatch503(new Request("http://localhost/api/v1/health"));
    expect(res503.status).toBe(503);
    const body503 = await res503.json();
    expect(body503).toEqual({
      status: "degraded",
      store: "unreachable",
      detail: "sqlite_full",
    });
    const text503 = JSON.stringify(body503);
    expect(text503).not.toContain(sentinel);
    expect(text503).not.toContain(fakePath);
    expect(text503).not.toContain(fakeSql);
  });

  it("exposes sanitized storage and retention diagnostics on GET /api/v1/health and /api/v1/projection/status without leaking paths or SQL", async () => {
    const sentinel = "STORAGE_SECRET_SENTINEL_888";
    const fakePath = "/home/private/.nexus/gateway.db";
    const fakeSql = "PRAGMA incremental_vacuum(256)";
    const canonicalDb = await makeCanonicalDb();
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      projectionStatus: () => ({
        status: "ok",
        lastError: null,
        since: null,
        throughSeq: 10,
        daemonEpoch: "boot-1",
        consecutiveFailures: 0,
      }),
      storageStatus: () => ({
        storage: {
          dbBytes: 128 * 1024 * 1024,
          freelistBytes: 4 * 1024 * 1024,
          autoVacuum: "incremental",
          reclaimNeedsVacuum: false,
        },
        retention: {
          oldestEventAt: 1_700_000_000_000,
          retentionDays: 7,
          maxRows: 100_000,
          maxBytes: 256 * 1024 * 1024,
          lastPrunedAt: 1_700_000_100_000,
          prunedRowsTotal: 2500,
          reclaimedPagesTotal: 512,
          lastPruneError: `SQLITE_FULL at ${fakePath} running ${fakeSql} ${sentinel}`,
        },
      }),
    });

    for (const url of [
      "http://localhost/api/v1/health",
      "http://localhost/api/v1/projection/status",
    ]) {
      const res = await dispatch(new Request(url));
      expect(res.status).toBe(200);
      const body = await res.json();
      expect(body).toMatchObject({
        storage: {
          dbBytes: 128 * 1024 * 1024,
          freelistBytes: 4 * 1024 * 1024,
          autoVacuum: "incremental",
          reclaimNeedsVacuum: false,
        },
        retention: {
          oldestEventAt: 1_700_000_000_000,
          retentionDays: 7,
          maxRows: 100_000,
          maxBytes: 256 * 1024 * 1024,
          lastPrunedAt: 1_700_000_100_000,
          prunedRowsTotal: 2500,
          reclaimedPagesTotal: 512,
          lastPruneError: "projection_error",
        },
      });
      const text = JSON.stringify(body);
      expect(text).not.toContain(sentinel);
      expect(text).not.toContain(fakePath);
      expect(text).not.toContain(fakeSql);
    }
  });

  it("writes a command intent with human identity when a valid nexus_human cookie is present", async () => {
    // Seed a human session so currentHuman resolves.
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    // Capture the cookie token from registerHuman's return — don't reconstruct it
    // (that would couple this test to registerHuman's internal genId call order).
    const { cookieToken } = await registerHuman({ name: "alice", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_${++idSeq}`,
      now: () => Date.now(),
    });

    const ipcCalls: Array<{ kind: string; request: unknown; caller: unknown; options: unknown }> = [];
    const dispatch = makeDispatch({
      db: async () => db,
      commandIngress: {
        daemonBootId: async () => "boot_v1_chokepoint",
        daemonCommand: async (kind, request, caller, options) => {
          ipcCalls.push({ kind, request, caller, options });
          if (kind === "identity.register") {
            return { sessionId: "sess_mock_chokepoint", agentId: "a_alice" };
          }
          return { messageId: "m_v1", fanout: 1 };
        },
      },
    });

    // POST /api/v1/messages is the real send route in the router's route table.
    const req = new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "idempotency-key": "web:post:backend:client-1",
        cookie: `nexus_human=${cookieToken}`,
      },
      // POST /messages requires: { to: SendTarget, body: string }
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "hello" }),
    });

    const res = await dispatch(req);

    expect(res.status).toBe(201);
    expect(spawn).not.toHaveBeenCalled();
    const sendCall = ipcCalls.find((c) => c.kind === "message.post.send");
    expect(sendCall).toBeDefined();
    expect(sendCall).toMatchObject({
      kind: "message.post.send",
      caller: {
        project: "default",
        name: "alice",
        sessionId: "sess_mock_chokepoint",
        runtimeId: "sess_mock_chokepoint",
        kind: "human",
        locality: "local",
        tier: "admin",
      },
      options: {
        idempotencyKey: "web:post:backend:client-1",
      },
    });
    expect(sendCall?.caller).not.toHaveProperty("agentId");
    const human = await db.execute({ sql: "SELECT client_key FROM gateway_human_user WHERE name = ?", args: ["alice"] });
    const aliceKey = String(human.rows[0]?.client_key);
    expect(aliceKey).toMatch(/^id_/);
    expect((sendCall?.caller as { clientKey?: string }).clientKey).toBe(aliceKey);
    expect(sendCall?.request).toEqual({
      to: { verb: "post", thread: "backend" },
      body: "hello",
      idempotencyKey: "web:post:backend:client-1",
      metadata: { peerTargets: { originThreadId: "", peers: {} } },
    });
  });

  it("rebinds a persisted human before the first post after daemon replacement", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "test-user", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `rebind_id_${++idSeq}`,
      now: () => Date.now(),
    });
    const calls: Array<{ kind: string; request: unknown; caller: unknown }> = [];

    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      commandIngress: {
        daemonBootId: async () => "boot_after_restart",
        daemonCommand: async (kind, request, caller) => {
          calls.push({ kind, request, caller });
          if (kind === "identity.register") {
            return { sessionId: "s_rebound_human", agentId: "a_human_fixture" };
          }
          return { messageId: "m_after_rebind", fanout: 1 };
        },
      },
    });

    const res = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-rebind`,
        "x-nexus-csrf": "csrf-rebind",
      },
      body: JSON.stringify({
        to: { verb: "post", thread: "lens-live-blockers" },
        body: "first post after restart",
      }),
    }));

    expect(res.status).toBe(201);
    expect(calls).toEqual([
      expect.objectContaining({
        kind: "identity.register",
        request: expect.objectContaining({
          name: "test-user",
          clientKey: "rebind_id_1",
          kind: "human",
        }),
      }),
      expect.objectContaining({
        kind: "message.post.send",
        caller: expect.objectContaining({
          sessionId: "s_rebound_human",
          runtimeId: "s_rebound_human",
          clientKey: "rebind_id_1",
          kind: "human",
        }),
      }),
    ]);
    expect(calls[1]!.caller).not.toHaveProperty("agentId");
  });

  it("rejects message sends when there is no cookie", async () => {
    const dispatch = makeDispatch({
      db: async () => db,
      commandIngressDb: () => commandDb,
      authMode: "remote",
    });

    const req = new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "hello" }),
    });

    const res = await dispatch(req);

    expect(res.status).toBe(401);
    expect(spawn).not.toHaveBeenCalled();
  });

  it("authorizes a stable agent-session path by owner agent id and returns its canonical binding", async () => {
    const canonicalDb = await makeCanonicalDb();
    await seedTestIdentity(canonicalDb, {
      agentId: "a_target", name: "current-target", owner: "old-owner-name", role: "agent", tier: "agent",
      metadataJson: '{"ownerAgentId":"a_owner"}',
    });
    await seedTestRuntime(canonicalDb, {
      runtimeId: "r_target", agentId: "a_target", sessionId: "s_target", harness: "codex", mode: "headless", status: "online", updatedAt: 2,
    });
    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "renamed-owner",
          agentId: "a_owner",
          project: "other-project",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["message:read"],
        },
        scopes: ["message:read"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `session_owner_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      now: () => 2_000_000,
    });

    const response = await dispatch(new Request(
      "http://localhost/api/v1/agent-sessions/s_target/events?view=agui",
      { headers: { authorization: `Bearer ${issued.accessToken}` } },
    ));

    expect(response.status).toBe(200);
    expect(response.headers.get("x-nexus-session-id")).toBe("s_target");
    expect(response.headers.get("x-nexus-agent-id")).toBe("a_target");
    expect(response.headers.get("x-nexus-agent-name")).toBe("current-target");
    await response.body?.cancel();
    canonicalDb.close();
  });

  it("warms the exact stable agent when an authorized canonical session lane reconnects", async () => {
    const canonicalDb = await makeCanonicalDb();
    await seedTestIdentity(canonicalDb, {
      agentId: "a_target", name: "current-target", owner: "old-owner-name", role: "agent", tier: "agent",
      metadataJson: '{"ownerAgentId":"a_owner"}',
    });
    await seedTestRuntime(canonicalDb, {
      runtimeId: "r_target", agentId: "a_target", sessionId: "s_target", harness: "codex", mode: "headless", status: "offline", updatedAt: 2,
    });
    const submit = vi.fn(async () => ({ warmed: true }));
    const commands: CommandIntentSender = {
      submit: submit as CommandIntentSender["submit"],
    };
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "local",
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_warm_test",
      commands,
    });

    const response = await dispatch(new Request(
      "http://localhost/api/v1/agent-sessions/s_target/events?view=agui",
      { headers: { "x-nexus-operator-token": "nx_op_warm_test" } },
    ));

    expect(response.status).toBe(200);
    await vi.waitFor(() => expect(submit).toHaveBeenCalledOnce());
    expect(submit).toHaveBeenCalledWith(
      "harness.warm",
      { name: "current-target", agentId: "a_target" },
      localOperatorCaller(),
    );
    await response.body?.cancel();
    canonicalDb.close();
  });

  it("does not let a mutable owner-name match override a different stable owner id", async () => {
    const canonicalDb = await makeCanonicalDb();
    await seedTestIdentity(canonicalDb, {
      agentId: "a_target", name: "current-target", owner: "old-owner-name", role: "agent", tier: "agent",
      metadataJson: '{"ownerAgentId":"a_owner"}',
    });
    await seedTestRuntime(canonicalDb, {
      runtimeId: "r_target", agentId: "a_target", sessionId: "s_target", harness: "codex", mode: "headless", status: "online", updatedAt: 2,
    });
    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "old-owner-name",
          agentId: "a_intruder",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["message:read"],
        },
        scopes: ["message:read"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `session_intruder_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const submit = vi.fn(async () => ({ warmed: true }));
    const commands: CommandIntentSender = {
      submit: submit as CommandIntentSender["submit"],
    };
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      now: () => 2_000_000,
      commands,
    });

    const response = await dispatch(new Request(
      "http://localhost/api/v1/agent-sessions/s_target/events?view=agui",
      { headers: { authorization: `Bearer ${issued.accessToken}` } },
    ));

    expect(response.status).toBe(403);
    await expect(response.json()).resolves.toEqual({
      error: { code: "forbidden", message: "agent session owner required" },
    });
    expect(submit).not.toHaveBeenCalled();
    canonicalDb.close();
  });

  it("authorizes stable delegated access from the canonical Gateway grant snapshot", async () => {
    const canonicalDb = await makeCanonicalDb();
    await seedTestIdentity(canonicalDb, {
      agentId: "a_target",
      name: "current-target",
      owner: "owner",
      role: "agent",
      tier: "agent",
      metadataJson: JSON.stringify({
        ownerAgentId: "a_owner",
        accessGrants: [{
          principalName: "old-delegate-name",
          principalAgentId: "a_delegate",
          principalProject: "stale-project",
          role: "viewer",
        }],
      }),
    });
    await seedTestRuntime(canonicalDb, {
      runtimeId: "r_target", agentId: "a_target", sessionId: "s_target", harness: "codex", mode: "headless", status: "online", updatedAt: 2,
    });
    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "renamed-delegate",
          agentId: "a_delegate",
          project: "other-project",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["message:read"],
        },
        scopes: ["message:read"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `session_delegate_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      now: () => 2_000_000,
    });

    const response = await dispatch(new Request(
      "http://localhost/api/v1/agent-sessions/s_target/events?view=agui",
      { headers: { authorization: `Bearer ${issued.accessToken}` } },
    ));

    expect(response.status).toBe(200);
    expect(response.headers.get("x-nexus-agent-id")).toBe("a_target");
    await response.body?.cancel();
    canonicalDb.close();
  });

  it("authorizes the exact session id before a newer colliding runtime alias", async () => {
    const canonicalDb = await makeCanonicalDb();
    await seedTestIdentity(canonicalDb, {
      agentId: "a_exact_target", name: "exact-target", owner: "old-owner", role: "agent", tier: "agent",
      metadataJson: '{"ownerAgentId":"a_owner"}',
    });
    await seedTestIdentity(canonicalDb, {
      agentId: "a_runtime_alias", name: "runtime-alias", owner: "alias-owner", role: "agent", tier: "agent",
      metadataJson: '{"ownerAgentId":"a_intruder"}',
    });
    await seedTestRuntime(canonicalDb, {
      runtimeId: "r_exact", agentId: "a_exact_target", sessionId: "s_collision", harness: "codex", mode: "headless", status: "online", updatedAt: 2,
    });
    await seedTestRuntime(canonicalDb, {
      runtimeId: "s_collision", agentId: "a_runtime_alias", sessionId: "s_alias", harness: "claude", mode: "headless", status: "online", updatedAt: 99,
    });
    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "renamed-owner",
          agentId: "a_owner",
          project: "other-project",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["message:read"],
        },
        scopes: ["message:read"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `session_collision_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const submit = vi.fn(async () => ({}));
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      now: () => 2_000_000,
      commands: { submit } as CommandIntentSender,
    });

    const response = await dispatch(
      new Request(
        "http://localhost/api/v1/agent-sessions/s_collision/events?view=agui&agentId=a_exact_target&expectedSessionId=s_collision",
      { headers: { authorization: `Bearer ${issued.accessToken}` } },
      ),
    );

    expect(response.status).toBe(200);
    expect(response.headers.get("x-nexus-agent-id")).toBe("a_exact_target");
    expect(submit).not.toHaveBeenCalled();
    await response.body?.cancel();
    for (const [session, agent, expected, status] of [
      ["s_collision", "a_runtime_alias", "s_collision", 404],
      ["r_exact", "a_exact_target", "r_exact", 404],
      ["s_collision", "a_exact_target", "s_other", 400],
    ]) {
      const wrong = await dispatch(
        new Request(
          `http://localhost/api/v1/agent-sessions/${session}/events?agentId=${agent}&expectedSessionId=${expected}`,
      { headers: { authorization: `Bearer ${issued.accessToken}` } },
        ),
      );
      expect(wrong.status).toBe(status);
    }
    expect(submit).not.toHaveBeenCalled();
    canonicalDb.close();
  });

  it("accepts valid signed notifications in remote mode without a human caller", async () => {
    const submit = vi.fn(async () => ({
      notifId: "n_machine_auth",
      routedTo: ["ben"],
      hmacOk: true,
    }));
    const commands: CommandIntentSender = {
      submit: submit as CommandIntentSender["submit"],
    };
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      commands,
      notifyHmacSecret: NOTIFY_HMAC_SECRET,
      now: () => NOTIFY_TIMESTAMP,
    });

    const res = await dispatch(signedNotifyRequest());

    expect(res.status).toBe(201);
    expect(submit).toHaveBeenCalledOnce();
    expect(submit).toHaveBeenCalledWith(
      "notification.notify",
      expect.objectContaining({
        rawBody: expect.stringContaining('"source":"ci"'),
        timestamp: String(NOTIFY_TIMESTAMP),
        signature: expect.stringMatching(/^sha256=[0-9a-f]{64}$/),
      }),
      {
        id: "notification:ci",
        name: "ci",
        project: "default",
        kind: Kind.Notification,
        tier: Tier.Agent,
        credentialFacet: "source",
        scopes: ["source:push"],
        sessionId: "notification:ci",
        runtimeId: "notification:ci",
      },
      {
        idempotencyKey: expect.stringMatching(
          /^notify:1784000000000:[0-9a-f]{64}$/,
        ),
      },
    );
  });

  it("rejects invalid, stale, and disabled signed notification ingress before command submit", async () => {
    const cases: Array<{
      name: string;
      request: Request;
      secret: string;
      now: number;
      status: number;
      message: string;
    }> = [
      {
        name: "invalid signature",
        request: signedNotifyRequest({ signature: `sha256=${"0".repeat(64)}` }),
        secret: NOTIFY_HMAC_SECRET,
        now: NOTIFY_TIMESTAMP,
        status: 401,
        message: "invalid notification signature",
      },
      {
        name: "stale timestamp",
        request: signedNotifyRequest(),
        secret: NOTIFY_HMAC_SECRET,
        now: NOTIFY_TIMESTAMP + 300_001,
        status: 401,
        message: "notification timestamp is outside the freshness window",
      },
      {
        name: "missing secret",
        request: signedNotifyRequest(),
        secret: "",
        now: NOTIFY_TIMESTAMP,
        status: 503,
        message: "notification HMAC secret is not configured",
      },
    ];

    for (const testCase of cases) {
      const submit = vi.fn(async () => ({ ok: true }));
      const commands: CommandIntentSender = {
        submit: submit as CommandIntentSender["submit"],
      };
      const dispatch = makeDispatch({
        db: async () => db,
        authMode: "remote",
        commands,
        notifyHmacSecret: testCase.secret,
        now: () => testCase.now,
      });

      const res = await dispatch(testCase.request);

      expect(res.status, testCase.name).toBe(testCase.status);
      await expect(res.json(), testCase.name).resolves.toMatchObject({
        error: { message: testCase.message },
      });
      expect(submit, testCase.name).not.toHaveBeenCalled();
    }
  });

  it("keeps neighboring message and source-management routes auth and scope gated", async () => {
    const submit = vi.fn(async () => ({ ok: true }));
    const commands: CommandIntentSender = {
      submit: submit as CommandIntentSender["submit"],
    };
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      commands,
      now: () => 2_000_000,
    });

    const unauthenticatedMessage = await dispatch(new Request(
      "http://localhost/api/v1/messages",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          to: { verb: "post", thread: "backend" },
          body: "blocked",
        }),
      },
    ));
    const unauthenticatedSource = await dispatch(new Request(
      "http://localhost/api/v1/sources",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "blocked" }),
      },
    ));

    expect(unauthenticatedMessage.status).toBe(401);
    expect(unauthenticatedSource.status).toBe(401);

    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "source-producer",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["source:push"],
        },
        scopes: ["source:push"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `notify_adjacent_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const scopedSourceManagement = await dispatch(new Request(
      "http://localhost/api/v1/sources",
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${issued.accessToken}`,
        },
        body: JSON.stringify({ name: "blocked" }),
      },
    ));

    expect(scopedSourceManagement.status).toBe(403);
    expect(submit).not.toHaveBeenCalled();
  });

  it("rejects message sends for an unknown/expired cookie token", async () => {
    const dispatch = makeDispatch({
      db: async () => db,
      commandIngressDb: () => commandDb,
      authMode: "remote",
    });

    const req = new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: "nexus_human=not_a_real_token; nexus_csrf=csrf-expired",
        "x-nexus-csrf": "csrf-expired",
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "hello" }),
    });

    const res = await dispatch(req);

    expect(res.status).toBe(401);
    expect(spawn).not.toHaveBeenCalled();
  });

  it("rejects a presented remote human cookie before auth when CSRF proof is absent", async () => {
    const dispatch = makeDispatch({
      db: async () => db,
      commandIngressDb: () => commandDb,
      authMode: "remote",
    });

    const res = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: "nexus_human=not_a_real_token",
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "hello" }),
    }));

    expect(res.status).toBe(403);
    expect(spawn).not.toHaveBeenCalled();
  });

  it("refuses unauthenticated or stale-cookie local-mode message sends (401) and authenticates direct loopback x-nexus-operator-token", async () => {
    const ipcCalls: Array<{ kind: string; caller: unknown }> = [];
    const dispatch = makeDispatch({
      db: async () => db,
      commandIngress: {
        daemonCommand: async (kind, _request, caller) => {
          ipcCalls.push({ kind, caller });
          return { messageId: "m_local", fanout: 1 };
        },
      },
      authMode: "local",
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_msg_test",
    });

    const staleRes = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: "nexus_human=stale-local-cookie",
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "local hello" }),
    }));
    expect(staleRes.status).toBe(401);

    const unauthRes = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "local hello" }),
    }));
    expect(unauthRes.status).toBe(401);

    const req = new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-nexus-operator-token": "nx_op_msg_test",
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "local hello" }),
    });

    const res = await dispatch(req);
    const local = localOperatorCaller();

    expect(res.status).toBe(201);
    expect(ipcCalls).toHaveLength(1);
    expect(ipcCalls[0]).toMatchObject({
      kind: "message.post.send",
      caller: {
        project: "default",
        name: local.name,
        sessionId: "local-operator",
        runtimeId: "local-operator",
        kind: "human",
        locality: "local",
        tier: "admin",
      },
    });
    expect(ipcCalls[0]?.caller).not.toHaveProperty("clientKey");
  });

  it("remote mode requires login even when request headers claim localhost", async () => {
    const dispatch = makeDispatch({
      db: async () => db,
      commandIngressDb: () => commandDb,
      authMode: "remote",
    });

    const req = new Request("http://localhost/api/v1/threads", {
      method: "GET",
      headers: {
        host: "localhost:5173",
        "x-forwarded-for": "127.0.0.1",
      },
    });

    const res = await dispatch(req);

    expect(res.status).toBe(401);
  });

  it("remote cookie-backed mutations require CSRF before reaching Message Post", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "carol", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_csrf_${++idSeq}`,
      now: () => 1_000_000,
    });
    const messagePost: MessagePostSender = {
      send: vi.fn(async () => ({ messageId: "m_should_not_write", fanout: 1 })),
    };
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      messagePost,
    });

    const res = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}`,
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "csrf gap" }),
    }));

    expect(res.status).toBe(403);
    expect(messagePost.send).not.toHaveBeenCalled();
  });

  it("issues scoped REST bearer tokens and uses them as machine Principals without CSRF", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "machine-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_bearer_${++idSeq}`,
      now: () => 1_000_000,
    });
    const messagePost: MessagePostSender = {
      send: vi.fn(async () => ({ messageId: "m_bearer_send", fanout: 1 })),
    };
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      messagePost,
      now: () => 2_000_000,
      genId: () => `bearer_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    const issue = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-1`,
        "x-nexus-csrf": "csrf-1",
      },
      body: JSON.stringify({ scopes: ["message:send"], ttlMs: 60_000 }),
    }));

    expect(issue.status).toBe(201);
    const issued = (await issue.json()) as {
      accessToken: string;
      tokenId: string;
    };
    expect(issued.accessToken).toMatch(/^nx_at_/);

    const send = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${issued.accessToken}`,
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "bearer send" }),
    }));

    expect(send.status).toBe(201);
    expect(messagePost.send).toHaveBeenCalledWith(
      {
        to: { verb: "post", thread: "backend" },
        body: "bearer send",
        metadata: { peerTargets: { originThreadId: "", peers: {} } },
      },
      expect.objectContaining({
        name: "machine-owner",
        credentialFacet: "machine",
        scopes: ["message:send"],
        tokenId: issued.tokenId,
      }),
      undefined,
    );

    const cookieConfused = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${issued.accessToken}`,
        cookie: "nexus_human=stale-cookie; nexus_csrf=stale-csrf",
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "blocked" }),
    }));
    expect(cookieConfused.status).toBe(403);
    expect(messagePost.send).toHaveBeenCalledTimes(1);
  });

  it("denies REST bearer calls that lack the route scope before writing", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "read-only-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_scope_${++idSeq}`,
      now: () => 1_000_000,
    });
    const messagePost: MessagePostSender = {
      send: vi.fn(async () => ({ messageId: "m_should_not_write", fanout: 1 })),
    };
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      messagePost,
      now: () => 2_000_000,
      genId: () => `scope_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    const issue = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-2`,
        "x-nexus-csrf": "csrf-2",
      },
      body: JSON.stringify({ scopes: ["message:read"] }),
    }));
    const issued = (await issue.json()) as { accessToken: string };

    const send = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${issued.accessToken}`,
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "blocked" }),
    }));

    expect(send.status).toBe(403);
    expect(messagePost.send).not.toHaveBeenCalled();
  });

  it("denies admin routes when a bearer has admin scope but only agent tier", async () => {
    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "agent-scope-owner",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["admin:*"],
        },
        scopes: ["admin:*"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `tier_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const commands: CommandIntentSender = {
      submit: vi.fn(async () => ({ ok: true })) as CommandIntentSender["submit"],
    };
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      commands,
      now: () => 2_000_000,
    });

    const res = await dispatch(new Request("http://localhost/api/v1/agents/alice", {
      method: "DELETE",
      headers: { authorization: `Bearer ${issued.accessToken}` },
    }));

    expect(res.status).toBe(403);
    await expect(res.json()).resolves.toEqual({
      error: { code: "forbidden", message: "requires admin tier" },
    });
    expect(commands.submit).not.toHaveBeenCalled();
  });

  it("denies bearer-token issuance when the caller scope is allowed but tier is not admin", async () => {
    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "agent-token-owner",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["message:send", "admin:*"],
        },
        scopes: ["message:send", "admin:*"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `issue_tier_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      now: () => 2_000_000,
    });

    const res = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${issued.accessToken}`,
      },
      body: JSON.stringify({ scopes: ["message:send"] }),
    }));

    expect(res.status).toBe(403);
    await expect(res.json()).resolves.toEqual({
      error: { code: "forbidden", message: "requires admin tier" },
    });
  });

  it("applies REST parity scopes to durable agent read routes", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "agent-reader-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_agent_read_${++idSeq}`,
      now: () => 1_000_000,
    });
    const readDb = await seedDb();
    const dispatch = makeDispatch({
      db: async () => db,
      readDb: async () => readDb,
      authMode: "remote",
      now: () => 2_000_000,
      genId: () => `agent_read_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    const issueRead = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-agent-read`,
        "x-nexus-csrf": "csrf-agent-read",
      },
      body: JSON.stringify({ scopes: ["agent:read"] }),
    }));
    const readBearer = (await issueRead.json()) as { accessToken: string };

    const allowed = await dispatch(new Request("http://localhost/api/v1/agents/ben?project=nexus", {
      headers: { authorization: `Bearer ${readBearer.accessToken}` },
    }));
    expect(allowed.status).toBe(200);
    expect(await allowed.json()).toMatchObject({
      agent: { agentId: "a_ben", name: "ben" },
    });

    const issueMessageRead = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-agent-read`,
        "x-nexus-csrf": "csrf-agent-read",
      },
      body: JSON.stringify({ scopes: ["message:read"] }),
    }));
    const messageReadBearer = (await issueMessageRead.json()) as {
      accessToken: string;
    };
    const denied = await dispatch(new Request("http://localhost/api/v1/agents/ben?project=nexus", {
      headers: { authorization: `Bearer ${messageReadBearer.accessToken}` },
    }));

    expect(denied.status).toBe(403);
  });

  it("requires agent:attach for terminal attach before reaching the router", async () => {
    let idSeq = 0;
    const issued = await issueBearerToken(
      {
        actor: {
          name: "terminal-reader",
          project: "default",
          kind: Kind.Agent,
          tier: Tier.Agent,
          credentialFacet: "machine",
          scopes: ["agent:read"],
        },
        scopes: ["agent:read"],
      },
      {
        db,
        now: () => 2_000_000,
        genId: () => `terminal_${++idSeq}`,
        randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
      },
    );
    const readDb = vi.fn(async () => seedDb());
    const dispatch = makeDispatch({
      db: async () => db,
      readDb,
      authMode: "remote",
      now: () => 2_000_000,
    });

    const res = await dispatch(new Request("http://localhost/api/v1/agents/ben/terminal", {
      headers: { authorization: `Bearer ${issued.accessToken}` },
    }));

    expect(res.status).toBe(403);
    await expect(res.json()).resolves.toEqual({
      error: { code: "forbidden", message: `missing required scope: ${AGENT_ATTACH_SCOPE}` },
    });
    expect(readDb).not.toHaveBeenCalled();
  });

  it("applies REST parity scopes before new write routes dispatch", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "route-scope-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_route_scope_${++idSeq}`,
      now: () => 1_000_000,
    });
    const { commands, calls } = makeCommandCapture();
    const dispatch = makeDispatch({
      db: async () => db,
      commands,
      authMode: "remote",
      now: () => 2_000_000,
      genId: () => `route_scope_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    async function issue(scopes: string[]): Promise<string> {
      const res = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-route-scope`,
          "x-nexus-csrf": "csrf-route-scope",
        },
        body: JSON.stringify({ scopes }),
      }));

    expect(res.status).toBe(201);
      const issued = (await res.json()) as { accessToken: string };
      return issued.accessToken;
    }

    const agentAdmin = await issue(["agent:admin"]);
    const credential = await dispatch(new Request("http://localhost/api/v1/agents/ben/credentials", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${agentAdmin}`,
      },
      body: JSON.stringify({ label: "rest parity" }),
    }));
    expect(credential.status).toBe(201);

    const runtimeRegister = await issue(["runtime:register"]);
    const register = await dispatch(new Request("http://localhost/api/v1/register", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${runtimeRegister}`,
      },
      body: JSON.stringify({
        agentId: "a_ben",
        name: "ben",
        harness: "claude",
        harnessSessionId: "hs_ben",
        project: "nexus",
        clientKey: "ck_ben",
        runtimeCredential: "secret",
        tier: "agent",
      }),
    }));
    expect(register.status).toBe(201);

    const messageSend = await issue(["message:send"]);
    const rename = await dispatch(new Request("http://localhost/api/v1/rename", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${messageSend}`,
      },
      body: JSON.stringify({ name: "new-name" }),
    }));
    expect(rename.status).toBe(200);

    const threadWrite = await issue(["thread:write"]);
    const archive = await dispatch(new Request("http://localhost/api/v1/threads/design/archive", {
      method: "POST",
      headers: {
        authorization: `Bearer ${threadWrite}`,
      },
    }));
    expect(archive.status).toBe(200);

    const removeThread = await dispatch(new Request("http://localhost/api/v1/threads/design", {
      method: "DELETE",
      headers: {
        authorization: `Bearer ${threadWrite}`,
      },
    }));
    expect(removeThread.status).toBe(200);

    const messageRead = await issue(["message:read"]);
    const deniedCredential = await dispatch(new Request("http://localhost/api/v1/agents/ben/credentials", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${messageRead}`,
      },
      body: JSON.stringify({ label: "blocked" }),
    }));

    expect(deniedCredential.status).toBe(403);
    expect(calls.map((call) => call.kind)).toEqual([
      "agent.credential.create",
      "identity.register",
      "identity.rename",
      "thread.archive",
      "thread.delete",
    ]);
  });

  it("mints and refreshes launch authority without granting lifecycle or admin access", async () => {
    const { commands, calls } = makeCommandCapture();
    const dispatch = makeDispatch({
      db: async () => db,
      commands,
      authMode: "local",
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_launch_mint",
    });
    function request(method: string, path: string, body?: object, token?: string, operatorToken?: string) {
      return dispatch(new Request(`http://localhost${path}`, {
        method,
        headers: {
          "content-type": "application/json",
          ...(token ? { authorization: `Bearer ${token}` } : {}),
          ...(operatorToken ? { "x-nexus-operator-token": operatorToken } : {}),
        },
        ...(body ? { body: JSON.stringify(body) } : {}),
      }));
    }
    async function mint(scopes: string[]) {
      const response = await request("POST", "/api/v1/auth/tokens", {
        name: "launch-operator", scopes,
      }, undefined, "nx_op_launch_mint");
      expect(response.status).toBe(201);
      return await response.json() as { accessToken: string; refreshToken: string; scopes: string[] };
    }

    const launch = await mint(["agent:launch"]);
    const lifecycle = await mint(["agent:lifecycle"]);
    expect(launch.scopes).toEqual(["agent:launch"]);
    const body = { kind: "claude", name: "fixture-launch" };
    expect((await request("POST", "/api/v1/agents", body, lifecycle.accessToken)).status).toBe(403);
    expect((await request("DELETE", "/api/v1/agents/a_fixture?delete=1", undefined, launch.accessToken)).status).toBe(403);
    expect((await request("POST", "/api/v1/agents/a_fixture/tier", { tier: "admin" }, launch.accessToken)).status).toBe(403);
    expect((await request("POST", "/api/v1/agents", body, launch.accessToken)).status).toBe(201);

    const refresh = await request("POST", "/api/v1/auth/tokens/refresh", {
      refreshToken: launch.refreshToken, scopes: ["admin:*", "agent:lifecycle"],
    });
    expect(refresh.status).toBe(201);
    const rotated = await refresh.json() as { accessToken: string; scopes: string[] };
    expect(rotated.scopes).toEqual(["agent:launch"]);
    expect((await request("POST", "/api/v1/agents", body, launch.accessToken)).status).toBe(401);
    expect((await request("POST", "/api/v1/agents", body, rotated.accessToken)).status).toBe(201);
    expect(calls.filter((call) => call.kind === "admin.spawn")).toHaveLength(2);
    expect(calls.filter((call) => call.kind !== "admin.spawn")).toEqual([]);
  });

  it("lets an agent:lifecycle credential kill, evict and delete an agent without admin:*", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "lifecycle-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_lifecycle_${++idSeq}`,
      now: () => 1_000_000,
    });
    const { commands, calls } = makeCommandCapture();
    const dispatch = makeDispatch({
      db: async () => db,
      commands,
      authMode: "remote",
      now: () => 2_000_000,
      genId: () => `lifecycle_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    async function issue(scopes: string[]): Promise<string> {
      const res = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-lifecycle`,
          "x-nexus-csrf": "csrf-lifecycle",
        },
        body: JSON.stringify({ scopes }),
      }));
      expect(res.status).toBe(201);
      return ((await res.json()) as { accessToken: string }).accessToken;
    }
    const lifecycle = await issue([AGENT_LIFECYCLE_SCOPE]);
    const control = await issue(["message:read", "message:send", "agent:read", "agent:configure"]);
    const del = (bearer: string, query: string) =>
      dispatch(new Request(`http://localhost/api/v1/agents/a_ben?${query}`, {
        method: "DELETE",
        headers: { authorization: `Bearer ${bearer}` },
      }));

    for (const query of ["delete=1", "evict=1", "kill=1"]) {
      expect((await del(lifecycle, query)).status).toBe(200);
    }
    const denied = await del(control, "delete=1");
    expect(denied.status).toBe(403);
    await expect(denied.json()).resolves.toEqual({
      error: { code: "forbidden", message: `missing required scope: ${AGENT_LIFECYCLE_SCOPE}` },
    });
    // The narrow scope stops at lifecycle: other agent admin routes still need admin:*.
    const tier = await dispatch(new Request("http://localhost/api/v1/agents/a_ben/tier", {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${lifecycle}` },
      body: JSON.stringify({ tier: "admin" }),
    }));
    expect(tier.status).toBe(403);
    expect(calls.map((call) => call.kind)).toEqual(["admin.delete", "admin.evict", "admin.remove"]);
  });

  it("allows authenticated metadata writes without a route scope", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "metadata-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_metadata_${++idSeq}`,
      now: () => 1_000_000,
    });
    const { commands, calls } = makeCommandCapture();
    const dispatch = makeDispatch({
      db: async () => db,
      commands,
      authMode: "remote",
      now: () => 2_000_000,
      genId: () => `metadata_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    const issuedRes = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-metadata`,
        "x-nexus-csrf": "csrf-metadata",
      },
      body: JSON.stringify({ scopes: ["source:push"] }),
    }));
    expect(issuedRes.status).toBe(201);
    const issued = (await issuedRes.json()) as { accessToken: string };

    const patch = await dispatch(new Request("http://localhost/api/v1/messages/m_seed_1/metadata", {
      method: "PATCH",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${issued.accessToken}`,
      },
      body: JSON.stringify({ metadata: { tool: "qa" } }),
    }));

    expect(patch.status).toBe(200);
    expect(calls).toEqual([
      {
        kind: "metadata.set",
        request: { entity: "message", id: "m_seed_1", metadata: { tool: "qa" } },
      },
    ]);

    const unauth = await dispatch(new Request("http://localhost/api/v1/messages/m_seed_1/metadata", {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ metadata: { tool: "qa" } }),
    }));
    expect(unauth.status).toBe(401);
  });

  it("expires REST bearer access tokens by expiresAt", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "expiring-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_expire_${++idSeq}`,
      now: () => 1_000_000,
    });
    let now = 2_000_000;
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      now: () => now,
      genId: () => `expire_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    const issue = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-expire`,
        "x-nexus-csrf": "csrf-expire",
      },
      body: JSON.stringify({ scopes: ["message:read"], ttlMs: 1_000 }),
    }));
    const issued = (await issue.json()) as { accessToken: string };

    now += 1_001;
    const read = await dispatch(new Request("http://localhost/api/v1/threads", {
      headers: { authorization: `Bearer ${issued.accessToken}` },
    }));

    expect(read.status).toBe(401);
  });

  it("refresh rotates bearer tokens and revocation blocks the next bearer call", async () => {
    const { commands: seedCommands } = makeCommandCapture();
    let idSeq = 0;
    const { cookieToken } = await registerHuman({ name: "rotating-owner", password: "pw" }, {
      db,
      commands: seedCommands,
      genId: () => `id_rotate_${++idSeq}`,
      now: () => 1_000_000,
    });
    const messagePost: MessagePostSender = {
      send: vi.fn(async () => ({ messageId: "m_rotated", fanout: 1 })),
    };
    let now = 2_000_000;
    const dispatch = makeDispatch({
      db: async () => db,
      authMode: "remote",
      messagePost,
      now: () => now,
      genId: () => `rotate_${++idSeq}`,
      randomSecret: (prefix) => `${prefix}_secret_${++idSeq}`,
    });

    const issue = await dispatch(new Request("http://localhost/api/v1/auth/tokens", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-3`,
        "x-nexus-csrf": "csrf-3",
      },
      body: JSON.stringify({ scopes: ["message:send"], ttlMs: 60_000 }),
    }));
    const first = (await issue.json()) as {
      accessToken: string;
      refreshToken: string;
      tokenId: string;
    };

    now += 1_000;
    const refreshed = await dispatch(new Request("http://localhost/api/v1/auth/tokens/refresh", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ refreshToken: first.refreshToken }),
    }));

    expect(refreshed.status).toBe(201);
    const second = (await refreshed.json()) as {
      accessToken: string;
      tokenId: string;
    };
    expect(second.accessToken).not.toBe(first.accessToken);

    const oldAccess = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${first.accessToken}`,
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "old" }),
    }));
    expect(oldAccess.status).toBe(401);

    const revoke = await dispatch(new Request(`http://localhost/api/v1/auth/tokens/${second.tokenId}`, {
      method: "DELETE",
      headers: {
        cookie: `nexus_human=${cookieToken}; nexus_csrf=csrf-3`,
        "x-nexus-csrf": "csrf-3",
      },
    }));
    expect(revoke.status).toBe(200);

    const afterRevoke = await dispatch(new Request("http://localhost/api/v1/messages", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${second.accessToken}`,
      },
      body: JSON.stringify({ to: { verb: "post", thread: "backend" }, body: "revoked" }),
    }));
    expect(afterRevoke.status).toBe(401);
  });

  it("forwards ETag header on agent metadata 200 and 412 responses", async () => {
    const canonicalDb = await makeCanonicalDb();
    await seedTestIdentity(canonicalDb, {
      agentId: "a_alpha", name: "alpha", tier: "agent",
      metadataJson: JSON.stringify({ lens: { jobRole: "qa" } }),
      revision: 2,
    });

    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "local",
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_etag_test",
      commands: {
        submit: async () => {
          const { GatewayError } = await import("@server/api/http");
          throw new GatewayError(412, "Agent metadata revision mismatch: expected 1, current 2", {
            code: "precondition_failed",
            currentRevision: 2,
            etag: '"2"',
          });
        },
      },
    });

    const getRes = await dispatch(new Request("http://localhost/api/v1/agents/a_alpha/metadata", {
      headers: { "x-nexus-operator-token": "nx_op_etag_test" },
    }));
    expect(getRes.status).toBe(200);
    expect(getRes.headers.get("etag")).toBe('"2"');
    expect(await getRes.json()).toEqual({
      entity: "agent",
      id: "a_alpha",
      agentId: "a_alpha",
      metadata: { lens: { jobRole: "qa" } },
      revision: 2,
      etag: '"2"',
    });

    const patchRes = await dispatch(
      new Request("http://localhost/api/v1/agents/a_alpha/metadata", {
        method: "PATCH",
        headers: {
          "content-type": "application/json",
          "if-match": '"1"',
          "x-nexus-operator-token": "nx_op_etag_test",
        },
        body: JSON.stringify({ metadata: { lens: { jobRole: "lead" } } }),
      }),
    );
    expect(patchRes.status).toBe(412);
    expect(patchRes.headers.get("etag")).toBe('"2"');
    expect(await patchRes.json()).toEqual({
      error: {
        code: "precondition_failed",
        message: "Agent metadata revision mismatch: expected 1, current 2",
        currentRevision: 2,
        etag: '"2"',
      },
    });

    canonicalDb.close();
  });

  it("restricts /api/v1/links* to local operator or loopback-created local human admin and refuses remote human sessions 403", async () => {
    const canonicalDb = await makeCanonicalDb();
    try {
      const { commands } = makeCommandCapture();
      const peerLinks = () => ({
        localNodeName: "relay",
        localOwnerName: "owner",
        localFingerprint: "fp_relay",
        listLinks: async () => [],
        getActiveSessionPresence: () => false,
        createInvite: async () => ({
          inviteCode: "nxinvite_loopback",
          token: "nxlink_loopback",
          expiresAt: Date.now() + 60_000,
        }),
        inspectInviteToken: async () => ({ status: "invalid" as const }),
      } as unknown as PeerLinkManager);

      const localDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => canonicalDb,
        authMode: "local-operator",
        requireLocalSocket: true,
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_links_test",
        commands,
        peerLinks,
      });

      const unauthLocalRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () => localDispatch(new Request("http://127.0.0.1:4100/api/v1/links")),
      );
      expect(unauthLocalRes.status).toBe(403);

      const localOperatorRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          localDispatch(
            new Request("http://127.0.0.1:4100/api/v1/links", {
              headers: { "x-nexus-operator-token": "nx_op_links_test" },
            }),
          ),
      );
      expect(localOperatorRes.status).toBe(200);

      let seq = 0;
      const loginHandler = makeLoginHandler({
        db: async () => db,
        commands,
        genId: () => `lb_${++seq}`,
        now: () => 2_000_000,
        authMode: "remote-human",
        env: { NEXUS_PUBLIC_URL: "https://node.egregorelabs.io" },
      });

      // 1. Operator SSHed into the relay node bootstraps an admin via direct loopback POST /api/login.
      const loopbackLogin = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          loginHandler(new Request("http://127.0.0.1:4100/api/login", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "owner", password: "relay-admin-pw" }),
          })),
      );
      expect(loopbackLogin.status).toBe(200);
      const loopbackBody = (await loopbackLogin.json()) as { csrfToken: string };
      const loopbackToken = loopbackLogin.headers
        .getSetCookie()
        .find((c) => c.startsWith("nexus_human="))!
        .split(";")[0]!
        .slice("nexus_human=".length);

      const remoteDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => canonicalDb,
        authMode: "remote-human",
        requireLocalSocket: true,
        now: () => 2_000_000,
        commands,
        peerLinks,
      });

      // 2. Loopback-bootstrapped human admin can manage /api/v1/links* over direct loopback.
      const loopbackLinksGet = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/links", {
            headers: { cookie: `nexus_human=${loopbackToken}` },
          })),
      );
      expect(loopbackLinksGet.status).toBe(200);

      const loopbackInvitePost = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/links/invites", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              cookie: `nexus_human=${loopbackToken}; nexus_csrf=${loopbackBody.csrfToken}`,
              "x-nexus-csrf": loopbackBody.csrfToken,
            },
            body: JSON.stringify({ mode: "owner" }),
          })),
      );
      expect(loopbackInvitePost.status).toBe(201);

      // 3. Replaying that loopback session through Traefik (x-forwarded-* present) is refused 403.
      const replayedViaProxy = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/links", {
            headers: {
              cookie: `nexus_human=${loopbackToken}`,
              "x-forwarded-for": "203.0.113.5",
              "x-forwarded-proto": "https",
            },
          })),
      );
      expect(replayedViaProxy.status).toBe(403);

      // 4. A remote human session logged in through Traefik is refused 403 on all /api/v1/links* routes.
      const remoteLogin = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          loginHandler(new Request("http://127.0.0.1:4100/api/login", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-forwarded-for": "203.0.113.5",
              "x-forwarded-proto": "https",
            },
            body: JSON.stringify({ name: "owner", password: "relay-admin-pw" }),
          })),
      );
      expect(remoteLogin.status).toBe(200);
      const remoteLoginBody = (await remoteLogin.json()) as { csrfToken: string };
      const remoteToken = remoteLogin.headers
        .getSetCookie()
        .find((c) => c.startsWith("nexus_human="))!
        .split(";")[0]!
        .slice("nexus_human=".length);

      for (const [method, path, body] of [
        ["GET", "/api/v1/links", undefined],
        ["POST", "/api/v1/links/invites", { mode: "owner" }],
        ["POST", "/api/v1/links/box2/approve", undefined],
        ["POST", "/api/v1/links/box2/refuse", undefined],
        ["POST", "/api/v1/links/box2/rename", { label: "box2-renamed" }],
        ["POST", "/api/v1/links/box2/grants", { subjectKind: "agent", subjectId: "a_1" }],
        ["GET", "/api/v1/links/box2/threads", undefined],
      ] as const) {
        const res = await runWithSocketLocality(
          { remoteAddress: "127.0.0.1", forwarded: true },
          () =>
            remoteDispatch(new Request(`http://127.0.0.1:4100${path}`, {
              method,
              headers: {
                ...(body ? { "content-type": "application/json" } : {}),
                cookie: `nexus_human=${remoteToken}; nexus_csrf=${remoteLoginBody.csrfToken}`,
                "x-nexus-csrf": remoteLoginBody.csrfToken,
                "x-forwarded-for": "203.0.113.5",
                "x-forwarded-proto": "https",
              },
              ...(body ? { body: JSON.stringify(body) } : {}),
            })),
        );
        expect(res.status).toBe(403);
      }

      // Even if a remote-created session cookie is presented directly on loopback, it stays refused 403.
      const remoteCookieOnLoopback = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/links", {
            headers: { cookie: `nexus_human=${remoteToken}` },
          })),
      );
      expect(remoteCookieOnLoopback.status).toBe(403);

      // 5. External human bearer and agent admin bearer are also refused 403, while peer invite-preview stays open.
      const externalHumanBearer = await issueBearerToken(
        {
          actor: {
            name: "remote-bearer",
            project: "default",
            kind: Kind.Human,
            locality: Locality.External,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => Date.now() },
      );
      const externalRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/links", {
            headers: { authorization: `Bearer ${externalHumanBearer.accessToken}` },
          })),
      );
      expect(externalRes.status).toBe(403);

      const agentAdminBearer = await issueBearerToken(
        {
          actor: {
            name: "alpha",
            agentId: "a_alpha",
            project: "default",
            kind: Kind.Agent,
            locality: Locality.Local,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => Date.now() },
      );
      const agentRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/links", {
            headers: { authorization: `Bearer ${agentAdminBearer.accessToken}` },
          })),
      );
      expect(agentRes.status).toBe(403);

      const invitePreviewRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/peer/invite-preview", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              cookie: `nexus_human=${remoteToken}; nexus_csrf=${remoteLoginBody.csrfToken}`,
              "x-nexus-csrf": remoteLoginBody.csrfToken,
              "x-forwarded-for": "203.0.113.5",
            },
            body: JSON.stringify({ token: "nxinvite_invalid", linkProtocolVersion: 2 }),
          })),
      );
      expect(invitePreviewRes.status).toBe(400);
    } finally {
      canonicalDb.close();
    }
  });

  it("restricts /api/v1/relay* to local operator or loopback-created local human admin and refuses remote human sessions 403", async () => {
    const canonicalDb = await makeCanonicalDb();
    const relay = new PeerRelay({ db: () => canonicalDb, enabled: true });
    await relay.start();
    try {
      const { commands } = makeCommandCapture();
      const localDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => canonicalDb,
        authMode: "local-operator",
        requireLocalSocket: true,
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_relay_test",
        commands,
        peerRelay: () => relay,
      });

      const unauthStatusRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () => localDispatch(new Request("http://127.0.0.1:4100/api/v1/relay/status")),
      );
      expect(unauthStatusRes.status).toBe(403);

      const localStatusRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          localDispatch(
            new Request("http://127.0.0.1:4100/api/v1/relay/status", {
              headers: { "x-nexus-operator-token": "nx_op_relay_test" },
            }),
          ),
      );
      expect(localStatusRes.status).toBe(200);

      let seq = 0;
      const loginHandler = makeLoginHandler({
        db: async () => db,
        commands,
        genId: () => `relay_lb_${++seq}`,
        now: () => 2_000_000,
        authMode: "remote-human",
        env: { NEXUS_PUBLIC_URL: "https://node.egregorelabs.io" },
      });

      const loopbackLogin = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          loginHandler(new Request("http://127.0.0.1:4100/api/login", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: "owner", password: "relay-admin-pw" }),
          })),
      );
      expect(loopbackLogin.status).toBe(200);
      const loopbackBody = (await loopbackLogin.json()) as { csrfToken: string };
      const loopbackToken = loopbackLogin.headers
        .getSetCookie()
        .find((c) => c.startsWith("nexus_human="))!
        .split(";")[0]!
        .slice("nexus_human=".length);

      const remoteDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => canonicalDb,
        authMode: "remote-human",
        requireLocalSocket: true,
        now: () => 2_000_000,
        commands,
        peerRelay: () => relay,
      });

      const createRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/relay/members", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              cookie: `nexus_human=${loopbackToken}; nexus_csrf=${loopbackBody.csrfToken}`,
              "x-nexus-csrf": loopbackBody.csrfToken,
            },
            body: JSON.stringify({ label: "laptop" }),
          })),
      );
      expect(createRes.status).toBe(201);
      const created = (await createRes.json()) as { member: { memberId: string } };

      const listRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/relay/members", {
            headers: { cookie: `nexus_human=${loopbackToken}` },
          })),
      );
      expect(listRes.status).toBe(200);

      // Remote-created session via Traefik is refused 403 across all /api/v1/relay* routes,
      // including when replayed directly on loopback.
      const remoteLogin = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: true },
        () =>
          loginHandler(new Request("http://127.0.0.1:4100/api/login", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-forwarded-for": "203.0.113.5",
              "x-forwarded-proto": "https",
            },
            body: JSON.stringify({ name: "owner", password: "relay-admin-pw" }),
          })),
      );
      expect(remoteLogin.status).toBe(200);
      const remoteLoginBody = (await remoteLogin.json()) as { csrfToken: string };
      const remoteToken = remoteLogin.headers
        .getSetCookie()
        .find((c) => c.startsWith("nexus_human="))!
        .split(";")[0]!
        .slice("nexus_human=".length);

      for (const [method, path, body] of [
        ["GET", "/api/v1/relay/members", undefined],
        ["GET", "/api/v1/relay/status", undefined],
        ["POST", "/api/v1/relay/members", { label: "blocked" }],
        ["DELETE", `/api/v1/relay/members/${created.member.memberId}`, undefined],
      ] as const) {
        const proxiedRes = await runWithSocketLocality(
          { remoteAddress: "127.0.0.1", forwarded: true },
          () =>
            remoteDispatch(new Request(`http://127.0.0.1:4100${path}`, {
              method,
              headers: {
                ...(body ? { "content-type": "application/json" } : {}),
                cookie: `nexus_human=${remoteToken}; nexus_csrf=${remoteLoginBody.csrfToken}`,
                "x-nexus-csrf": remoteLoginBody.csrfToken,
                "x-forwarded-for": "203.0.113.5",
                "x-forwarded-proto": "https",
              },
              ...(body ? { body: JSON.stringify(body) } : {}),
            })),
        );
        expect(proxiedRes.status).toBe(403);

        const remoteCookieOnLoopback = await runWithSocketLocality(
          { remoteAddress: "127.0.0.1", forwarded: false },
          () =>
            remoteDispatch(new Request(`http://127.0.0.1:4100${path}`, {
              method,
              headers: {
                ...(body ? { "content-type": "application/json" } : {}),
                cookie: `nexus_human=${remoteToken}; nexus_csrf=${remoteLoginBody.csrfToken}`,
                "x-nexus-csrf": remoteLoginBody.csrfToken,
              },
              ...(body ? { body: JSON.stringify(body) } : {}),
            })),
        );
        expect(remoteCookieOnLoopback.status).toBe(403);
      }

      // External human admin bearer, agent admin bearer, and absent socket provenance are all refused 403.
      const externalHumanBearer = await issueBearerToken(
        {
          actor: {
            name: "remote-bearer",
            project: "default",
            kind: Kind.Human,
            locality: Locality.External,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => Date.now() },
      );
      const externalRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/relay/members", {
            headers: { authorization: `Bearer ${externalHumanBearer.accessToken}` },
          })),
      );
      expect(externalRes.status).toBe(403);

      const agentAdminBearer = await issueBearerToken(
        {
          actor: {
            name: "alpha",
            agentId: "a_alpha",
            project: "default",
            kind: Kind.Agent,
            locality: Locality.Local,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => Date.now() },
      );
      const agentRes = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(new Request("http://127.0.0.1:4100/api/v1/relay/members", {
            headers: { authorization: `Bearer ${agentAdminBearer.accessToken}` },
          })),
      );
      expect(agentRes.status).toBe(403);

      const noSocketRes = await remoteDispatch(
        new Request("http://127.0.0.1:4100/api/v1/relay/members", {
          headers: { cookie: `nexus_human=${loopbackToken}` },
        }),
      );
      expect(noSocketRes.status).toBe(403);
    } finally {
      await relay.stop();
      canonicalDb.close();
    }
  });

  it("refuses Kind.Agent callers without agentId across all five permissions and proxy control routes", async () => {
    const db = await makeDb();
    const canonicalDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(canonicalDb);
    await applyGatewayDurableTestSchema(canonicalDb);
    try {
      const agentBearer = await issueBearerToken(
        {
          actor: {
            name: "agent-without-id",
            project: "default",
            kind: Kind.Agent,
            locality: Locality.Local,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => Date.now() },
      );

      const dispatch = makeDispatch({
        db: async () => db as never,
        canonicalDb: async () => canonicalDb,
        authMode: "remote",
        daemonQuery: vi.fn(async () => ({
          entity: "agent",
          id: "a_target",
          metadata: { autoApprovePermissions: true, proxyEnabled: true },
          revision: 1,
        })) as never,
        commands: {
          submit: vi.fn(async () => ({ entity: "agent", id: "a_target", revision: 2 })),
        } as never,
        hookDecisions: {
          isLive: () => true,
          listAllOpen: () => [],
          list: async () => [],
          subscribe: () => () => undefined,
          respond: async () => ({ status: 200, body: { ok: true } }),
          close: () => undefined,
        },
      });

      const cases: Array<[string, string, string | undefined, string?]> = [
        ["GET", "/api/v1/permissions", undefined, "agents cannot read global pending permissions"],
        ["GET", "/api/v1/agents/a_target/permissions/auto-approve", undefined],
        ["PUT", "/api/v1/agents/a_target/permissions/auto-approve", JSON.stringify({ enabled: false })],
        ["GET", "/api/v1/agents/a_target/proxy", undefined],
        ["PUT", "/api/v1/agents/a_target/proxy", JSON.stringify({ enabled: false })],
      ];

      for (const [method, path, body, expectedMessage] of cases) {
        const res = await runWithSocketLocality(
          { remoteAddress: "127.0.0.1", forwarded: false },
          () =>
            dispatch(
              new Request(`http://127.0.0.1:4100${path}`, {
                method,
                headers: {
                  authorization: `Bearer ${agentBearer.accessToken}`,
                  ...(body ? { "content-type": "application/json" } : {}),
                },
                ...(body ? { body } : {}),
              }),
            ),
        );
        expect(res.status, `${method} ${path} must reject Kind.Agent without agentId`).toBe(403);
        if (expectedMessage) {
          const jsonBody = (await res.json()) as { error?: { message?: string } };
          expect(jsonBody.error?.message).toBe(expectedMessage);
        }
      }
    } finally {
      canonicalDb.close();
    }
  });

  const deviceBackedAgentCases: Array<{
    label: string;
    method: string;
    path: string;
    body?: string;
    expectedMessage: string;
  }> = [
    {
      label: "GET auto-approve refuses Kind.Agent without agentId even with devicePrincipal read access",
      method: "GET",
      path: "/api/v1/agents/a_target/permissions/auto-approve",
      expectedMessage: "cannot read agent auto-approve setting",
    },
    {
      label: "PUT auto-approve refuses Kind.Agent without agentId even with devicePrincipal operate access",
      method: "PUT",
      path: "/api/v1/agents/a_target/permissions/auto-approve",
      body: JSON.stringify({ enabled: false }),
      expectedMessage: "only operator may toggle auto-approve permissions",
    },
    // Defense-in-depth redundancy note for GET/PUT /api/v1/agents/:agentId/proxy:
    // - With devicePrincipal: rejected earlier by devices/auth.ts route allowlist
    //   (`owner device is not permitted to read/invoke ...`).
    // - Without devicePrincipal: rejected by isOperatorControlCaller in
    //   permissions/authorize.ts (isPrivilegedAgent requires agentId, and kind !== Human).
    // The `|| apiReq.caller.kind === Kind.Agent` checks in those two handlers therefore
    // cannot change the HTTP outcome on their own unless the device route allowlist opens
    // proxy routes. These tests pin the active upstream refusal.
    {
      label: "GET proxy refuses Kind.Agent without agentId when devicePrincipal is present",
      method: "GET",
      path: "/api/v1/agents/a_target/proxy",
      expectedMessage: "owner device is not permitted to read /api/v1/agents/a_target/proxy",
    },
    {
      label: "PUT proxy refuses Kind.Agent without agentId when devicePrincipal is present",
      method: "PUT",
      path: "/api/v1/agents/a_target/proxy",
      body: JSON.stringify({ enabled: false }),
      expectedMessage: "owner device is not permitted to invoke PUT /api/v1/agents/a_target/proxy",
    },
  ];

  for (const tc of deviceBackedAgentCases) {
    it(tc.label, async () => {
      const canonicalDb = createClient({ url: ":memory:" });
      await applyGatewayDurableTestSchema(canonicalDb);
      const spy = vi.spyOn(requestIdentity, "resolveGatewayCaller").mockResolvedValue({
        caller: {
          name: "agent-without-id",
          project: "default",
          kind: Kind.Agent,
          locality: Locality.Local,
          tier: Tier.Admin,
          scopes: ["admin:*"],
          devicePrincipal: {
            deviceId: "dev_probe",
            sessionId: "ds_probe",
            keyEpoch: 1,
            policyRevision: 1,
            grantRevision: 1,
            scopes: new Set(["read", "operate"]),
            resources: {
              agentIds: ["a_target"],
              denyAgentIds: [],
              threadIds: [],
              denyThreadIds: [],
              projectIds: [],
            },
            operateExpiresAt: null,
          },
        },
      } as never);
      try {
        const dispatch = makeDispatch({
          db: async () => db as never,
          canonicalDb: async () => canonicalDb,
          authMode: "remote",
          daemonQuery: vi.fn(async () => ({
            entity: "agent",
            id: "a_target",
            metadata: { autoApprovePermissions: true, proxyEnabled: true },
            revision: 1,
          })) as never,
          commands: {
            submit: vi.fn(async () => ({ entity: "agent", id: "a_target", revision: 2 })),
          } as never,
          hookDecisions: {
            isLive: () => true,
            listAllOpen: () => [],
            list: async () => [],
            subscribe: () => () => undefined,
            respond: async () => ({ status: 200, body: { ok: true } }),
            close: () => undefined,
          },
        });
        const res = await runWithSocketLocality(
          { remoteAddress: "127.0.0.1", forwarded: false },
          () =>
            dispatch(
              new Request(`http://127.0.0.1:4100${tc.path}`, {
                method: tc.method,
                headers: tc.body ? { "content-type": "application/json" } : {},
                ...(tc.body ? { body: tc.body } : {}),
              }),
            ),
        );
        expect(res.status).toBe(403);
        const jsonBody = (await res.json()) as { error?: { message?: string } };
        expect(jsonBody.error?.message).toBe(tc.expectedMessage);
      } finally {
        spy.mockRestore();
        canonicalDb.close();
      }
    });
  }
});
