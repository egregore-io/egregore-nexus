// @vitest-environment node
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createHookDecisionsClient } from "./hookDecisionsClient.mjs";
import { handleMemberEvents } from "./stream/memberEvents";
import { GatewayChangeBus } from "./store/changeBus";
import { makeDispatch } from "./httpApi/v1/$";
import { migrateGatewayStore } from "./store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "./store/tests/durableTestSchema";
import { issueBearerToken } from "./identity/bearer";
import { mintCredential } from "./identity/credentials";
import { classifyTunnelHttpRoute } from "./remote/tunnelProtocol";
import { asLocalOperator, testLocalOperatorDeps } from "../test/localOperator";
import { Kind, Locality, Tier } from "../shared/types";

/**
 * Permanent E2E regression guard for global permission routing (isolated stack,
 * never touching `~/.nexus` or `:4100`).
 *
 * Proves that for every harness (`codex`, `agy`, `claude`, `opencode`), when an
 * agent raises a permission request while Lens is on a DIFFERENT screen (Board,
 * another chat, or phone `/lens` — zero per-session subscriber on that agent's
 * chat):
 *  1. The request arrives globally in Needs You / overlay (`subscribeGlobal`),
 *     `GET /api/v1/permissions`, and `GET /api/v1/members/events` SSE.
 *  2. Allow reaches the isolated daemon broker from BOTH desktop operator AND
 *     phone `/lens` (`devicePrincipal` with `message`/`operate` scope).
 *  3. WS/daemon reconnect re-binds live open offers cleanly.
 *  4. Refused `respond` (4xx) is logged and surfaced explicitly.
 *  5. Agent self-toggle on `PUT /api/v1/agents/:agentId/permissions/auto-approve`
 *     is strictly refused with 403.
 */
describe("P0 E2E Regression Guard: Global Permissions Routing Across All Harnesses", () => {
  const cleanups: Array<() => Promise<void> | void> = [];

  afterEach(async () => {
    while (cleanups.length) {
      const fn = cleanups.pop()!;
      await fn();
    }
  });

  async function startIsolatedBroker() {
    const dir = mkdtempSync(join(tmpdir(), "nexus-perm-e2e-guard-"));
    const hookDir = join(dir, "hook-decisions");
    mkdirSync(hookDir, { recursive: true });
    const socketPath = join(hookDir, "hook-decisions.sock");
    const token = "tok-e2e-guard";
    let incarnation = "inc-1";
    const openItems = new Map<string, any>();
    const respondCalls: Array<{ sessionId: string; requestId: string; body: any }> = [];
    const subscribers = new Set<Socket>();
    let seq = 0;

    const server: Server = createServer((sock) => {
      let buf = "";
      sock.on("data", (chunk) => {
        buf += chunk.toString("utf8");
        let idx: number;
        while ((idx = buf.indexOf("\n")) !== -1) {
          const line = buf.slice(0, idx).trim();
          buf = buf.slice(idx + 1);
          if (!line) continue;
          const msg = JSON.parse(line);
          if (msg.token !== token) {
            sock.write(`${JSON.stringify({ ok: false, error: "unauthorized" })}\n`);
            continue;
          }
          if (msg.op === "subscribe") {
            subscribers.add(sock);
            sock.on("close", () => subscribers.delete(sock));
            sock.write(
              `${JSON.stringify({
                t: "acp.requests.snapshot",
                streamIncarnation: incarnation,
                seq: 0,
                items: [...openItems.values()],
              })}\n`,
            );
          } else if (msg.op === "list") {
            const items = [...openItems.values()].filter(
              (item) => !msg.sessionId || item.sessionId === msg.sessionId,
            );
            sock.write(`${JSON.stringify({ items })}\n`);
          } else if (msg.op === "respond") {
            respondCalls.push({
              sessionId: msg.sessionId,
              requestId: msg.requestId,
              body: msg.body,
            });
            const existing = openItems.get(msg.requestId);
            if (!existing) {
              sock.write(
                `${JSON.stringify({
                  status: 404,
                  body: { error: "not_found", message: "request not found" },
                })}\n`,
              );
              continue;
            }
            openItems.delete(msg.requestId);
            seq += 1;
            const settled = {
              t: "acp.request.settled",
              streamIncarnation: incarnation,
              seq,
              requestId: existing.requestId,
              agentId: existing.agentId,
              sessionId: existing.sessionId,
              runtimeId: existing.runtimeId,
              state: "settled",
              resolvedBy: "lens",
              selectedOptionId: msg.body?.outcome?.optionId ?? "allow_once",
              settledAtMs: Date.now(),
            };
            for (const sub of subscribers) {
              sub.write(`${JSON.stringify(settled)}\n`);
            }
            sock.write(
              `${JSON.stringify({
                status: 200,
                body: {
                  requestId: existing.requestId,
                  state: "settled",
                  resolvedBy: "lens",
                  selectedOptionId: settled.selectedOptionId,
                  settledAtMs: settled.settledAtMs,
                },
              })}\n`,
            );
          }
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(socketPath, resolve));
    writeFileSync(
      join(hookDir, "endpoint.json"),
      JSON.stringify({ version: 1, socketPath, token, streamIncarnation: incarnation }),
    );

    cleanups.push(async () => {
      for (const s of subscribers) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      rmSync(dir, { recursive: true, force: true });
    });

    return {
      nexusHome: dir,
      respondCalls,
      emitOpen(item: any) {
        openItems.set(item.requestId, item);
        seq += 1;
        const frame = { t: "acp.request", streamIncarnation: incarnation, seq, ...item };
        for (const sub of subscribers) {
          sub.write(`${JSON.stringify(frame)}\n`);
        }
      },
      simulateReconnect() {
        incarnation = "inc-2";
        writeFileSync(
          join(hookDir, "endpoint.json"),
          JSON.stringify({ version: 1, socketPath, token, streamIncarnation: incarnation }),
        );
        for (const sub of [...subscribers]) {
          sub.destroy();
        }
      },
    };
  }

  it("surfaces requests from codex, agy, claude, and opencode globally with zero open agent chat, allows via desktop & phone devicePrincipal, survives reconnect, logs 4xx refusals, and blocks self-toggle", async () => {
    const broker = await startIsolatedBroker();
    const changeBus = new GatewayChangeBus();
    const client = createHookDecisionsClient({
      nexusHome: broker.nexusHome,
      reconnectBaseMs: 20,
      reconnectMaxMs: 50,
      onGlobalChange: () => changeBus.publish("permissions"),
    });
    cleanups.push(() => client.close());

    // Isolated in-memory Gateway DB (never touches ~/.nexus/gateway.db).
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await applyGatewayDurableTestSchema(db);
    cleanups.push(() => db.close());

    const harnesses = ["codex", "agy", "claude", "opencode"] as const;
    const now = Date.now();
    for (const h of harnesses) {
      await seedTestIdentity(db, {
        agentId: `a_guard_${h}`, name: h, owner: "owner", role: "agent", tier: "agent",
        metadataJson: '{"ownerSessionId":"local-operator"}', updatedAt: now,
      });
      await seedTestRuntime(db, {
        runtimeId: `s_guard_${h}`, agentId: `a_guard_${h}`, sessionId: `s_guard_${h}`,
        harness: h, mode: "headless", status: "online", updatedAt: now,
      });
    }

    // Enable remote access policy so enrolled phone devices authenticate through the real T-1234 verifier.
    await db.execute({
      sql: `INSERT OR REPLACE INTO gateway_remote_access_policy (id, enabled, policy_revision, updated_at)
            VALUES (1, 1, 1, ?)`,
      args: [now],
    });

    // Seed two enrolled owner devices: one phone with read+message+operate, one read-only.
    const resourcesJson = JSON.stringify({
      agentIds: harnesses.map((h) => `a_guard_${h}`),
      threadIds: [],
      projectIds: [],
      denyAgentIds: [],
      denyThreadIds: [],
    });
    const phoneToken = "nx_dev_phone_e2e_guard_token_1234567890";
    const phoneHash = createHash("sha256").update(phoneToken).digest("hex");
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, status, grant_revision, last_synced_grant_revision, resources_json, operate_expires_at, approved_at, created_at)
            VALUES ('dev_phone', 'Owner Phone', 'phone', 'ed25519', 'AAAA', 1, 'device', 'active', 1, 1, ?, ?, ?, ?)`,
      args: [resourcesJson, now + 3_600_000, now, now],
    });
    for (const scope of ["read", "message", "operate"]) {
      await db.execute({
        sql: `INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES ('dev_phone', ?, ?, ?)`,
        args: [scope, now, now],
      });
    }
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
            VALUES ('ds_phone', ?, 'dev_phone', 1, 1, ?, ?, ?, ?)`,
      args: [phoneHash, now + 3_600_000, now, now, now],
    });
    await mintCredential(db, {
      kind: "device",
      principalId: "dev_phone",
      ttlMs: 3_600_000,
      now,
      credentialId: "ds_phone",
      metadata: { device_id: "dev_phone" },
      token: phoneToken,
    });

    const roToken = "nx_dev_ro_e2e_guard_token_1234567890";
    const roHash = createHash("sha256").update(roToken).digest("hex");
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, status, grant_revision, last_synced_grant_revision, resources_json, approved_at, created_at)
            VALUES ('dev_ro', 'Read Only', 'phone', 'ed25519', 'BBBB', 1, 'device', 'active', 1, 1, ?, ?, ?)`,
      args: [resourcesJson, now, now],
    });
    await db.execute({
      sql: `INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES ('dev_ro', 'read', ?, ?)`,
      args: [now, now],
    });
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
            VALUES ('ds_ro', ?, 'dev_ro', 1, 1, ?, ?, ?, ?)`,
      args: [roHash, now + 3_600_000, now, now, now],
    });
    await mintCredential(db, {
      kind: "device",
      principalId: "dev_ro",
      ttlMs: 3_600_000,
      now,
      credentialId: "ds_ro",
      metadata: { device_id: "dev_ro" },
      token: roToken,
    });

    const rawDispatch = makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local-operator",
      remoteAccessEnabled: () => true,
      hookDecisions: client,
      daemonQuery: vi.fn(async () => ({ ok: true })),
    } as Parameters<typeof makeDispatch>[0]);
    const operatorDispatch = asLocalOperator(rawDispatch);

    // Subscribe globally (simulating Lens sitting on Board / another chat / phone /lens —
    // ZERO per-session subscriber on any agent's chat).
    const globalFrames: any[] = [];
    const globalSub = (client as any).subscribeGlobal({
      onSnapshot: (f: any) => globalFrames.push(f),
      onOpen: (f: any) => globalFrames.push(f),
      onSettled: (f: any) => globalFrames.push(f),
      onUnavailable: (f: any) => globalFrames.push(f),
    });
    cleanups.push(() => globalSub.close());

    await expect
      .poll(() => globalFrames.some((f) => f.t === "permissions.snapshot"))
      .toBe(true);

    // Open SSE on /api/v1/members/events to verify global SSE wake.
    const sseAbort = new AbortController();
    cleanups.push(() => sseAbort.abort());
    const sseRes = handleMemberEvents(
      new Request("http://127.0.0.1/api/v1/members/events", { signal: sseAbort.signal }),
      { changeBus, debounceMs: 5, heartbeatIntervalMs: 60_000 },
    );
    const sseReader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    expect(decoder.decode((await sseReader.read()).value)).toContain('"roster.ready"');

    // 1. Every harness raises a permission request while NO agent chat is open.
    for (const harness of harnesses) {
      broker.emitOpen({
        requestId: `req_${harness}_1`,
        method: "session/request_permission",
        agentId: `a_guard_${harness}`,
        sessionId: `s_guard_${harness}`,
        runtimeId: `s_guard_${harness}`,
        harness,
        createdAtMs: Date.now(),
        params: {
          sessionId: `s_guard_${harness}`,
          toolCall: { toolCallId: `tc_${harness}`, title: `Run ${harness} command`, kind: "other", status: "pending" },
          options: [
            { optionId: "allow_once", name: "Allow", kind: "allow_once" },
            { optionId: "decline", name: "Decline", kind: "reject_once" },
          ],
        },
      });
    }

    await expect
      .poll(() => globalFrames.filter((f) => f.t === "permissions.open").length)
      .toBe(4);

    // SSE woke with "permissions" key
    const sseChunk = decoder.decode((await sseReader.read()).value);
    expect(sseChunk).toContain('"roster.changed"');
    expect(sseChunk).toContain('"permissions"');

    // GET /api/v1/permissions returns all 4 harness requests globally
    const listRes = await operatorDispatch(
      new Request("http://127.0.0.1/api/v1/permissions", { method: "GET" }),
    );
    expect(listRes.status).toBe(200);
    const listBody = await listRes.json();
    expect(listBody.items.map((i: any) => i.harness).sort()).toEqual(["agy", "claude", "codex", "opencode"]);

    // 2. Simulate WS/daemon reconnect -> global subscriber re-binds with fresh snapshot of all 4 open requests!
    const snapCountBefore = globalFrames.filter((f) => f.t === "permissions.snapshot").length;
    broker.simulateReconnect();
    await expect
      .poll(() => globalFrames.filter((f) => f.t === "permissions.snapshot").length)
      .toBeGreaterThan(snapCountBefore);
    const latestSnap = [...globalFrames].reverse().find((f) => f.t === "permissions.snapshot");
    expect(latestSnap.items).toHaveLength(4);

    // 3. Desktop operator Allow settles claude request
    const desktopRes = await operatorDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_guard_claude/acp-requests/req_claude_1/respond", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          runtimeId: "s_guard_claude",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow_once" },
        }),
      }),
    );
    expect(desktopRes.status).toBe(200);
    expect(broker.respondCalls.some((c) => c.requestId === "req_claude_1")).toBe(true);

    // 4. Phone `/lens` devicePrincipal (with read+message scope) CAN answer Codex request!
    const phoneRes = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_guard_codex/acp-requests/req_codex_1/respond", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          cookie: `nexus_device_session=${phoneToken}`,
        },
        body: JSON.stringify({
          runtimeId: "s_guard_codex",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow_once" },
        }),
      }),
    );
    expect(phoneRes.status).toBe(200);
    expect(broker.respondCalls.some((c) => c.requestId === "req_codex_1")).toBe(true);

    // 5. Refused 4xx respond (read-only device) is LOGGED and surfaced explicitly
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    const refusedPhoneRes = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_guard_agy/acp-requests/req_agy_1/respond", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          cookie: `nexus_device_session=${roToken}`,
        },
        body: JSON.stringify({
          runtimeId: "s_guard_agy",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow_once" },
        }),
      }),
    );
    expect(refusedPhoneRes.status).toBe(403);
    expect(warnSpy).toHaveBeenCalledWith(
      "[gateway.permissions] respond refused",
      expect.objectContaining({ status: 403, code: "scope_not_granted", requestId: "req_agy_1" }),
    );
    warnSpy.mockRestore();

    // 6. Agent self-toggle on PUT /api/v1/agents/:agentId/permissions/auto-approve is strictly refused 403!
    const agentTok = await issueBearerToken(
      {
        actor: {
          name: "codex",
          agentId: "a_guard_codex",
          sessionId: "s_guard_codex",
          kind: Kind.Agent,
          tier: Tier.Admin,
          locality: Locality.Local,
          project: "default",
          scopes: ["agent:read", "agent:configure", "agent:admin"],
        },
        scopes: ["agent:read", "agent:configure", "agent:admin"],
      },
      { db, now: () => now },
    );
    const selfToggleRes = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/agents/a_guard_codex/permissions/auto-approve", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${agentTok.accessToken}`,
        },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(selfToggleRes.status).toBe(403);

    // 7. Security (runner r1 finding 1): agent bearer CANNOT read GET /api/v1/permissions
    //    or other agents' auto-approve settings; phone devicePrincipal IS filtered to granted agents
    //    and items pass through sanitizeHookRequestItem.
    const agentListRes = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/permissions", {
        method: "GET",
        headers: { authorization: `Bearer ${agentTok.accessToken}` },
      }),
    );
    expect(agentListRes.status).toBe(403);

    const agentGetToggleRes = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/agents/a_guard_claude/permissions/auto-approve", {
        method: "GET",
        headers: { authorization: `Bearer ${agentTok.accessToken}` },
      }),
    );
    expect(agentGetToggleRes.status).toBe(403);

    // Restricted phone granted ONLY a_guard_opencode must see ONLY a_guard_opencode on GET /api/v1/permissions.
    const restrictedToken = "nx_dev_restricted_e2e_guard_1234567890";
    const restrictedHash = createHash("sha256").update(restrictedToken).digest("hex");
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, status, grant_revision, last_synced_grant_revision, resources_json, approved_at, created_at)
            VALUES ('dev_restricted', 'Scoped Phone', 'phone', 'ed25519', 'CCCC', 1, 'device', 'active', 1, 1, ?, ?, ?)`,
      args: [
        JSON.stringify({
          agentIds: ["a_guard_opencode"],
          threadIds: [],
          projectIds: [],
          denyAgentIds: [],
          denyThreadIds: [],
        }),
        now,
        now,
      ],
    });
    await db.execute({
      sql: `INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES ('dev_restricted', 'read', ?, ?)`,
      args: [now, now],
    });
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_seen_at, last_activity_at)
            VALUES ('ds_restricted', ?, 'dev_restricted', 1, 1, ?, ?, ?, ?)`,
      args: [restrictedHash, now + 3_600_000, now, now, now],
    });
    await mintCredential(db, {
      kind: "device",
      principalId: "dev_restricted",
      ttlMs: 3_600_000,
      now,
      credentialId: "ds_restricted",
      metadata: { device_id: "dev_restricted" },
      token: restrictedToken,
    });

    const restrictedListRes = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/permissions", {
        method: "GET",
        headers: { cookie: `nexus_device_session=${restrictedToken}` },
      }),
    );
    expect(restrictedListRes.status).toBe(200);
    const restrictedListBody = await restrictedListRes.json();
    expect(restrictedListBody.items.map((i: any) => i.agentId)).toEqual(["a_guard_opencode"]);

    // Granted phone can read GET /api/v1/agents/:id/permissions/auto-approve, denied for ungranted agent.
    const phoneGetToggleOk = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/agents/a_guard_opencode/permissions/auto-approve", {
        method: "GET",
        headers: { cookie: `nexus_device_session=${restrictedToken}` },
      }),
    );
    expect(phoneGetToggleOk.status).toBe(200);

    const phoneGetToggleDenied = await rawDispatch(
      new Request("http://127.0.0.1/api/v1/agents/a_guard_codex/permissions/auto-approve", {
        method: "GET",
        headers: { cookie: `nexus_device_session=${restrictedToken}` },
      }),
    );
    expect(phoneGetToggleDenied.status).toBe(403);

    // 8. Tunnel routing (runner r1 finding 2): all 4 phone permissions endpoints classify as device_auth.
    expect(classifyTunnelHttpRoute("GET", "/api/v1/permissions")).toBe("device_auth");
    expect(classifyTunnelHttpRoute("GET", "/api/v1/agents/a_guard_codex/permissions/auto-approve")).toBe("device_auth");
    expect(classifyTunnelHttpRoute("PUT", "/api/v1/agents/a_guard_codex/permissions/auto-approve")).toBe("device_auth");
    expect(classifyTunnelHttpRoute("POST", "/api/v1/sessions/s_guard_codex/acp-requests/req_codex_1/respond")).toBe("device_auth");
  });
});
