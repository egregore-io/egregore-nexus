// @vitest-environment node
import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createConnection, createServer as createNetServer, type AddressInfo, type Server as NetServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import {
  HUB_GRANT_PROOF_HEADER,
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
} from "@server/auth/requestIdentity";
import type { ResolvedLocalCaller } from "@server/daemon/ipc";
import { writeGatewayDiscovery } from "@server/gateway/discovery";
import { createHeadlessGatewayServer } from "@server/gateway/headless";
import { makeDispatch } from "@server/httpApi/v1/$";
import { createMcpHubClient } from "@server/mcp/hubClient";
import { createMcpHubDiscovery } from "@server/mcp/hubDiscovery";
import { isSpoofableLocalityHeader } from "@server/remote/tunnelProtocol";
import { GatewayPluginDbError } from "@server/store/pluginDbClient";
import {
  bootstrapGatewayCutoverTestDb,
  seedSharedIdentity,
  seedSharedMessage,
  seedSharedThread,
  seedSharedThreadMember,
} from "@server/read/tests/sharedViewTestSchema";

const THIS_DIR = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(THIS_DIR, "../../../..");

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) await fn().catch(() => {});
  }
});

async function seedCanonicalReadDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await bootstrapGatewayCutoverTestDb(db);
  await seedSharedIdentity(db, { agentId: "a_vector", name: "vector", activeSessionId: "s_vector" });
  await seedSharedIdentity(db, { agentId: "a_triage", name: "triage", activeSessionId: "s_triage" });
  await seedSharedIdentity(db, { agentId: "a_rover", name: "rover", activeSessionId: "s_rover" });
  await seedSharedThread(db, { threadId: "t_design", name: "design" });
  await seedSharedThreadMember(db, { threadId: "t_design", agentId: "a_vector", sessionName: "vector" });
  await seedSharedThreadMember(db, { threadId: "t_design", agentId: "a_triage", sessionName: "triage" });
  await seedSharedMessage(db, {
    messageId: "m_thread_design_1",
    kind: "thread",
    fromName: "triage",
    fromAgentId: "a_triage",
    toName: "design",
    threadId: "t_design",
    summary: "design update",
    body: "design thread body canary-thread",
    createdAt: 1000,
  });
  await seedSharedMessage(db, {
    messageId: "m_archive_dm",
    kind: "dm",
    fromName: "vector",
    fromAgentId: null,
    toName: "triage",
    toAgentId: null,
    summary: "archived legacy dm",
    body: "archived71dm legacy null-agent-id DM",
    createdAt: 900,
  });
  await seedSharedMessage(db, {
    messageId: "m_dm_vector_impostor_triage",
    kind: "dm",
    fromName: "vector",
    fromAgentId: "a_vector",
    toName: "triage",
    toAgentId: "a_impostor",
    summary: "impostor dm",
    body: "must-not-leak same-name foreign-id DM",
    createdAt: 950,
  });
  await seedSharedMessage(db, {
    messageId: "m_dm_vector_triage",
    kind: "dm",
    fromName: "triage",
    fromAgentId: "a_triage",
    toName: "vector",
    toAgentId: "a_vector",
    summary: "dm summary",
    body: "secret-canary DM body for vector",
    createdAt: 1001,
  });
  await seedSharedMessage(db, {
    messageId: "m_dm_triage_rover",
    kind: "dm",
    fromName: "triage",
    fromAgentId: "a_triage",
    toName: "rover",
    toAgentId: "a_rover",
    summary: "private",
    body: "secret-canary private rover DM",
    createdAt: 1002,
  });
  return db;
}

async function callHubIpc(
  socketPath: string,
  method: string,
  params: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  return new Promise((resolvePromise, rejectPromise) => {
    const id = `test-${Math.random().toString(16).slice(2)}`;
    const sock = createConnection(socketPath);
    let buf = "";
    let done = false;
    const finish = (err: Error | null, res?: Record<string, unknown>) => {
      if (done) return;
      done = true;
      sock.destroy();
      if (err) rejectPromise(err);
      else resolvePromise(res!);
    };
    sock.on("connect", () => {
      sock.write(`${JSON.stringify({ id, method, params })}\n`);
    });
    sock.on("data", (chunk) => {
      buf += chunk.toString("utf8");
      const nl = buf.indexOf("\n");
      if (nl === -1) return;
      const parsed = JSON.parse(buf.slice(0, nl)) as {
        id?: string;
        ok?: boolean;
        result?: Record<string, unknown>;
        error?: { message?: string };
      };
      if (!parsed.ok || !parsed.result) {
        finish(new Error(parsed.error?.message ?? "hub ipc error"));
        return;
      }
      finish(null, parsed.result);
    });
    sock.on("error", (err) => finish(err));
  });
}

async function startRealGateway(opts: {
  home: string;
  db: Client;
  hubDiscoveryPath: string;
  localBusToken: string;
  resolveLocalClientKey?: (key: string) => Promise<ResolvedLocalCaller | null>;
}) {
  const mcpHub = createMcpHubClient({
    resolveEndpoint: createMcpHubDiscovery({
      nexusHome: opts.home,
      discoveryPath: opts.hubDiscoveryPath,
    }),
  });
  const dispatch = makeDispatch({
    db: async () => opts.db,
    canonicalDb: () => opts.db,
    authMode: "local",
    requireLocalSocket: true,
    verifyLocalIpcToken: async (token) => token === opts.localBusToken,
    resolveLocalClientKey: opts.resolveLocalClientKey ?? (async () => null),
    mcpHub: () => mcpHub,
  });
  const unavailable = async () => new Response("not found", { status: 404 });
  const server = await createHeadlessGatewayServer(
    {
      apiV1: dispatch,
      aguiObserve: unavailable,
      networkMcp: unavailable,
      webuiApi: unavailable,
    },
    {
      async startHooks() { return undefined; },
      async startProjection() {},
      async stopHooks() {},
      async stopProjection() {},
    },
  );
  await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
  const { port } = server.address() as AddressInfo;
  await writeGatewayDiscovery(
    { home: opts.home, port, authMode: "local", host: "127.0.0.1" },
    { pid: process.pid, randomToken: () => opts.localBusToken },
  );
  return { server, port, url: `http://127.0.0.1:${port}` };
}

async function resolveOrBuildRealHubBinary(): Promise<string> {
  const explicit = process.env.NEXUS_MCP_HUB_BIN?.trim();
  if (explicit) {
    if (!existsSync(explicit)) {
      throw new Error(`NEXUS_MCP_HUB_BIN is set to '${explicit}' but the file does not exist`);
    }
    return explicit;
  }
  const candidates = [
    join(REPO_ROOT, "core/crates/nexus-mcp-hub/target/debug/nexus-mcp-hub"),
    join(REPO_ROOT, "core/crates/nexus-mcp-hub/target/release/nexus-mcp-hub"),
    join(REPO_ROOT, "core/target/debug/nexus-mcp-hub"),
    join(REPO_ROOT, "core/target/release/nexus-mcp-hub"),
  ];
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  const targetDir = await mkdtemp(join(tmpdir(), "nexus-mcp-hub-e2e-target-"));
  cleanups.push(async () => rm(targetDir, { recursive: true, force: true }));
  const manifestPath = join(REPO_ROOT, "core/crates/nexus-mcp-hub/Cargo.toml");
  const build = spawnSync(
    "cargo",
    ["build", "--manifest-path", manifestPath, "--bin", "nexus-mcp-hub"],
    {
      env: { ...process.env, CARGO_TARGET_DIR: targetDir },
      encoding: "utf8",
      timeout: 180_000,
    },
  );
  if (build.status !== 0) {
    throw new Error(
      `failed to build real nexus-mcp-hub binary (exit ${build.status}): ${build.stderr || build.stdout}`,
    );
  }
  const built = join(targetDir, "debug", "nexus-mcp-hub");
  if (!existsSync(built)) {
    throw new Error(`expected built nexus-mcp-hub binary at ${built}`);
  }
  return built;
}

async function waitForHubJson(hubJsonPath: string, timeoutMs = 15_000): Promise<{
  mcpUrl: string;
  ipcSocket: string;
}> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const parsed = JSON.parse(await readFile(hubJsonPath, "utf8")) as {
        ready?: boolean;
        mcpUrl?: string;
        ipcSocket?: string;
      };
      if (parsed.ready && parsed.mcpUrl && parsed.ipcSocket) {
        return { mcpUrl: parsed.mcpUrl, ipcSocket: parsed.ipcSocket };
      }
    } catch {
      // Wait until hub writes ready discovery file.
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`timed out waiting for ${hubJsonPath}`);
}

async function mcpToolCall(
  mcpUrl: string,
  bearer: string,
  name: string,
  argumentsObj: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const res = await fetch(mcpUrl, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: `Bearer ${bearer}`,
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name, arguments: argumentsObj },
    }),
  });
  expect(res.status).toBe(200);
  return (await res.json()) as Record<string, unknown>;
}

describe("Gateway Hub-grant verification for forwarded bus reads", () => {
  it("verifies forwarded proof over hub.sock, rejects raw client keys when Hub denies or is down, and strips header on tunnels", async () => {
    expect(isSpoofableLocalityHeader(HUB_GRANT_PROOF_HEADER)).toBe(true);

    const home = await mkdtemp(join(tmpdir(), "nexus-gw-hub-auth-"));
    cleanups.push(async () => rm(home, { recursive: true, force: true }));

    const db = await seedCanonicalReadDb();
    cleanups.push(async () => db.close());

    // Local Unix hub.sock test server implementing grants.verify_forward + grants.check.
    const stateDir = join(home, "mcp-hub");
    const hubSock = join(stateDir, "hub.sock");
    const hubJsonPath = join(stateDir, "hub.json");
    const adminTokenPath = join(stateDir, "admin.token");
    await import("node:fs/promises").then(async (fs) => {
      await fs.mkdir(stateDir, { recursive: true });
      await fs.writeFile(adminTokenPath, "adm-test-token\n", "utf8");
      await fs.writeFile(
        hubJsonPath,
        JSON.stringify({
          ready: true,
          mcpUrl: "http://127.0.0.1:4102/mcp",
          ipcSocket: hubSock,
          adminTokenPath,
        }),
        "utf8",
      );
    });

    const validProofs = new Map<string, { tool: string; allowed: boolean }>();
    let allowRawReadGrant = true;

    const ipcServer: NetServer = createNetServer((socket) => {
      let buf = "";
      socket.on("data", (chunk) => {
        buf += chunk.toString("utf8");
        const nl = buf.indexOf("\n");
        if (nl === -1) return;
        const req = JSON.parse(buf.slice(0, nl)) as {
          id: string;
          method: string;
          params: Record<string, unknown>;
        };
        if (req.method === "grants.verify_forward") {
          const proof = String(req.params.proof ?? "");
          const tool = String(req.params.tool ?? "");
          const entry = validProofs.get(proof);
          validProofs.delete(proof);
          if (!entry || entry.tool !== tool) {
            socket.write(`${JSON.stringify({ id: req.id, ok: true, result: { valid: false, allowed: false, reason: "invalid_or_expired_proof" } })}\n`);
            return;
          }
          socket.write(`${JSON.stringify({
            id: req.id,
            ok: true,
            result: {
              valid: true,
              allowed: entry.allowed,
              reason: entry.allowed ? "explicit_tool_allow" : "explicit_tool_deny",
              caller: {
                agentId: "a_vector",
                sessionId: "s_vector",
                name: "vector",
                project: "default",
                origin: "local",
                senderKind: "agent",
                tier: "agent",
                clientKey: "ck_vector",
              },
            },
          })}\n`);
          return;
        }
        if (req.method === "grants.check") {
          socket.write(`${JSON.stringify({
            id: req.id,
            ok: true,
            result: {
              allowed: allowRawReadGrant,
              reason: allowRawReadGrant ? "default_allow_local" : "explicit_tool_deny",
              revision: 1,
            },
          })}\n`);
          return;
        }
        socket.write(`${JSON.stringify({ id: req.id, ok: false, error: { code: "invalid", message: "unknown" } })}\n`);
      });
    });
    await new Promise<void>((r) => ipcServer.listen(hubSock, r));
    let ipcClosed = false;
    const closeIpc = async () => {
      if (ipcClosed) return;
      ipcClosed = true;
      await new Promise<void>((r) => ipcServer.close(() => r()));
    };
    cleanups.push(closeIpc);

    const gw = await startRealGateway({
      home,
      db,
      hubDiscoveryPath: hubJsonPath,
      localBusToken: "gw-bus-secret-1",
      resolveLocalClientKey: async (key) =>
        key === "ck_vector"
          ? {
              agentId: "a_vector",
              name: "vector",
              project: "default",
              sessionId: "s_vector",
              kind: "agent",
              locality: "local",
              tier: "agent",
            }
          : null,
    });
    cleanups.push(async () => gw.server.shutdown());

    // 1. Valid Hub-forwarded proof succeeds on history, read, and search; DM isolation enforced.
    validProofs.set("nxgr_hist_1", { tool: "history", allowed: true });
    const histRes = await fetch(`${gw.url}/api/v1/history?with=triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_hist_1",
      },
    });
    expect(histRes.status).toBe(200);
    const histBody = (await histRes.json()) as Array<{ messageId: string; body: string }>;
    expect(histBody.map((r) => r.messageId)).toEqual(["m_archive_dm", "m_dm_vector_triage"]);

    // 2. Replaying the same proof fails closed (401).
    const replayRes = await fetch(`${gw.url}/api/v1/history?with=triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_hist_1",
      },
    });
    expect(replayRes.status).toBe(401);

    // 3. Proof minted for history cannot be used on read (401).
    validProofs.set("nxgr_hist_only", { tool: "history", allowed: true });
    const wrongToolRes = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_hist_only",
      },
    });
    expect(wrongToolRes.status).toBe(401);

    // 4. Proof denied by Hub grant returns 403.
    validProofs.set("nxgr_read_denied", { tool: "read", allowed: false });
    const deniedProofRes = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_read_denied",
      },
    });
    expect(deniedProofRes.status).toBe(403);

    // 5. Proof with mismatched x-nexus-client-key returns 401.
    validProofs.set("nxgr_mismatch", { tool: "read", allowed: true });
    const mismatchRes = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_mismatch",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_other",
      },
    });
    expect(mismatchRes.status).toBe(401);

    // 6. Proof rejected on non-read route (POST /api/v1/messages) and when x-forwarded-for is set.
    validProofs.set("nxgr_post_attempt", { tool: "history", allowed: true });
    const postAttempt = await fetch(`${gw.url}/api/v1/messages`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_post_attempt",
      },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "nope" }),
    });
    expect(postAttempt.status).toBe(401);

    validProofs.set("nxgr_fwd", { tool: "read", allowed: true });
    const forwardedRes = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        "x-forwarded-for": "127.0.0.1",
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_fwd",
      },
    });
    expect(forwardedRes.status).toBe(401);

    // 7. Raw x-nexus-client-key alone (without local IPC token) -> 401.
    const rawKeyAlone = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: { [LOCAL_CLIENT_KEY_HEADER]: "ck_vector" },
    });
    expect(rawKeyAlone.status).toBe(401);

    // 8. Raw x-nexus-client-key + valid localBusToken MUST check Hub's grant: denied -> 403.
    allowRawReadGrant = false;
    const rawKeyDenied = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_vector",
      },
    });
    expect(rawKeyDenied.status).toBe(403);

    // 9. Cross-agent DM isolation + me= override refusal on Hub-verified read.
    validProofs.set("nxgr_other_dm", { tool: "read", allowed: true });
    const otherDmRes = await fetch(`${gw.url}/api/v1/messages/m_dm_triage_rover`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_other_dm",
      },
    });
    expect(otherDmRes.status).toBe(404);

    validProofs.set("nxgr_me_spoof", { tool: "history", allowed: true });
    const meSpoofRes = await fetch(`${gw.url}/api/v1/history?with=triage&me=rover`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_me_spoof",
      },
    });
    expect(meSpoofRes.status).toBe(403);

    // 10. Hub IPC unreachable -> Gateway fails closed with 503 for BOTH proof and raw client key.
    await closeIpc();
    const hubDownProof = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [HUB_GRANT_PROOF_HEADER]: "nxgr_any",
      },
    });
    expect(hubDownProof.status).toBe(503);

    const hubDownRawKey = await fetch(`${gw.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "gw-bus-secret-1",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_vector",
      },
    });
    expect(hubDownRawKey.status).toBe(503);
  });

  it("runs real nexus-mcp-hub binary against real Headless Gateway end-to-end (read/history/search, lazy gateway.json refresh, grant revocation)", async () => {
    const hubBin = await resolveOrBuildRealHubBinary();

    const home = await mkdtemp(join(tmpdir(), "nexus-real-hub-gw-"));
    cleanups.push(async () => rm(home, { recursive: true, force: true }));

    const stateDir = join(home, "mcp-hub");
    const hubJsonPath = join(stateDir, "hub.json");

    // Spawn the REAL nexus-mcp-hub binary BEFORE gateway.json exists (proving lazy discovery).
    const hubProc: ChildProcess = spawn(
      hubBin,
      ["run", "--bind", "127.0.0.1:0", "--nexus-home", home, "--state-dir", stateDir, "--no-playwright"],
      {
        env: { ...process.env, NEXUS_HOME: home },
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    let hubStderr = "";
    hubProc.stderr?.on("data", (d) => {
      hubStderr += d.toString("utf8");
    });
    let hubStopped = false;
    const stopHub = async () => {
      if (hubStopped) return;
      hubStopped = true;
      hubProc.kill("SIGTERM");
      await new Promise<void>((r) => {
        const t = setTimeout(() => {
          hubProc.kill("SIGKILL");
          r();
        }, 3000);
        hubProc.once("exit", () => {
          clearTimeout(t);
          r();
        });
      });
    };
    cleanups.push(stopHub);

    const { mcpUrl, ipcSocket } = await waitForHubJson(hubJsonPath);

    // Reject stored sha256: digests on tokens.issue fail-closed (only plaintext client keys work on daemon IPC).
    await expect(
      callHubIpc(ipcSocket, "tokens.issue", {
        agentId: "a_vector",
        sessionId: "s_vector",
        incarnationId: "inc_vector_hashed",
        name: "vector",
        project: "default",
        role: "agent",
        clientKey: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      }),
    ).rejects.toThrow(/sha256:/);

    // Issue real agent token on real Hub over hub.sock.
    const issued = await callHubIpc(ipcSocket, "tokens.issue", {
      agentId: "a_vector",
      sessionId: "s_vector",
      incarnationId: "inc_vector_real",
      name: "vector",
      project: "default",
      role: "agent",
      clientKey: "ck_vector",
    });
    const bearer = String(issued.token ?? "");
    expect(bearer.startsWith("nxmcp_")).toBe(true);

    // 1. Before Gateway boots, Hub lazily checks gateway.json and fails cleanly.
    const beforeGw = await mcpToolCall(mcpUrl, bearer, "history", { with: "triage" });
    expect(String((beforeGw.error as { message?: string } | undefined)?.message ?? "")).toContain("gateway.json");

    // 2. Boot REAL Headless Gateway #1 backed by real SQLite canonical read DB.
    const db = await seedCanonicalReadDb();
    cleanups.push(async () => db.close());
    const resolveKey = async (key: string): Promise<ResolvedLocalCaller | null> =>
      key === "ck_vector"
        ? {
            agentId: "a_vector",
            name: "vector",
            project: "default",
            sessionId: "s_vector",
            kind: "agent",
            locality: "local",
            tier: "agent",
          }
        : null;
    const gw1 = await startRealGateway({
      home,
      db,
      hubDiscoveryPath: hubJsonPath,
      localBusToken: "real-gw-bus-tok-1",
      resolveLocalClientKey: resolveKey,
    });
    let gw1Closed = false;
    const closeGw1 = async () => {
      if (gw1Closed) return;
      gw1Closed = true;
      await gw1.server.shutdown();
    };
    cleanups.push(closeGw1);

    // 3. Real Hub -> Real Gateway: DM history (including legacy .70 null-agentId archived DM,
    //    excluding same-name foreign-agentId decoy), thread history, read, and search.
    const dmHist = await mcpToolCall(mcpUrl, bearer, "history", { with: "triage", limit: 10 });
    const dmEntries = ((dmHist.result as { structuredContent?: { entries?: Array<{ messageId: string; body: string }> } })?.structuredContent?.entries) ?? [];
    expect(dmEntries.map((e) => e.messageId)).toEqual(["m_archive_dm", "m_dm_vector_triage"]);
    expect(dmEntries[0]?.body).toBe("archived71dm legacy null-agent-id DM");
    expect(dmEntries[1]?.body).toBe("secret-canary DM body for vector");

    const archiveSearch = await mcpToolCall(mcpUrl, bearer, "search", {
      query: "archived71dm",
      with: "triage",
      limit: 10,
    });
    const archiveHits = ((archiveSearch.result as { structuredContent?: { hits?: Array<{ messageId: string }> } })?.structuredContent?.hits) ?? [];
    expect(archiveHits.map((h) => h.messageId)).toEqual(["m_archive_dm"]);

    const threadHist = await mcpToolCall(mcpUrl, bearer, "history", { thread: "design", limit: 10 });
    const threadEntries = ((threadHist.result as { structuredContent?: { entries?: Array<{ messageId: string }> } })?.structuredContent?.entries) ?? [];
    expect(threadEntries).toHaveLength(1);
    expect(threadEntries[0]?.messageId).toBe("m_thread_design_1");

    const readOwn = await mcpToolCall(mcpUrl, bearer, "read", { id: "m_dm_vector_triage" });
    const readMsg = (readOwn.result as { structuredContent?: { id?: string; body?: string } })?.structuredContent;
    expect(readMsg?.id).toBe("m_dm_vector_triage");
    expect(readMsg?.body).toBe("secret-canary DM body for vector");

    const readOther = await mcpToolCall(mcpUrl, bearer, "read", { id: "m_dm_triage_rover" });
    expect(readOther.error).toBeDefined();

    const searchRes = await mcpToolCall(mcpUrl, bearer, "search", {
      query: "secret-canary",
      mode: "fts",
      with: "triage",
    });
    const hits = ((searchRes.result as { structuredContent?: { hits?: Array<{ messageId: string }> } })?.structuredContent?.hits) ?? [];
    expect(hits.map((h) => h.messageId)).toEqual(["m_dm_vector_triage"]);

    // 3b. Concurrent search burst (8 parallel calls across DM + thread + archive) all succeed with zero -32000.
    const burstResults = await Promise.all([
      mcpToolCall(mcpUrl, bearer, "search", { query: "canary-thread", mode: "fts", thread: "design" }),
      mcpToolCall(mcpUrl, bearer, "search", { query: "archived71dm", mode: "fts", with: "triage" }),
      mcpToolCall(mcpUrl, bearer, "search", { query: "secret-canary", mode: "fts", with: "triage" }),
      mcpToolCall(mcpUrl, bearer, "search", { query: "canary-thread", mode: "fts" }),
      mcpToolCall(mcpUrl, bearer, "search", { query: "archived71dm", mode: "fts", with: "triage" }),
      mcpToolCall(mcpUrl, bearer, "search", { query: "canary-thread", mode: "fts", thread: "design" }),
      mcpToolCall(mcpUrl, bearer, "search", { query: "secret-canary", mode: "fts", with: "triage" }),
      mcpToolCall(mcpUrl, bearer, "search", { query: "canary-thread", mode: "fts" }),
    ]);
    for (const r of burstResults) {
      expect(r.error).toBeUndefined();
      const burstHits = ((r.result as { structuredContent?: { hits?: Array<{ messageId: string }> } })?.structuredContent?.hits) ?? [];
      expect(burstHits.length).toBeGreaterThanOrEqual(1);
    }

    // 3c. Transient GatewayPluginDbError("rate_limited") maps to HTTP 503 (not opaque 500)
    //     and Hub automatically retries once with a fresh proof and recovers with 200 OK.
    let failNextDbRead = false;
    const flakyDb = new Proxy(db, {
      get(target, prop, receiver) {
        if (prop === "execute") {
          return async (...args: Parameters<Client["execute"]>) => {
            if (failNextDbRead) {
              failNextDbRead = false;
              throw new GatewayPluginDbError("rate_limited", "plugin 'gateway' concurrent read limit exceeded");
            }
            return target.execute(...args);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const gwFlaky = await startRealGateway({
      home,
      db: flakyDb,
      hubDiscoveryPath: hubJsonPath,
      localBusToken: "real-gw-bus-tok-flaky",
      resolveLocalClientKey: resolveKey,
    });
    let gwFlakyClosed = false;
    const closeGwFlaky = async () => {
      if (gwFlakyClosed) return;
      gwFlakyClosed = true;
      await gwFlaky.server.shutdown();
    };
    cleanups.push(closeGwFlaky);
    // Shut down gw1 and warm Hub discovery onto gwFlaky, then inject one transient rate_limited read.
    await closeGw1();
    const warmFlaky = await mcpToolCall(mcpUrl, bearer, "read", { id: "m_thread_design_1" });
    expect(warmFlaky.error).toBeUndefined();

    failNextDbRead = true;
    const recoveredSearch = await mcpToolCall(mcpUrl, bearer, "search", {
      query: "canary-thread",
      mode: "fts",
      thread: "design",
    });
    expect(recoveredSearch.error).toBeUndefined();
    expect(failNextDbRead).toBe(false);
    const recoveredHits = ((recoveredSearch.result as { structuredContent?: { hits?: Array<{ messageId: string }> } })?.structuredContent?.hits) ?? [];
    expect(recoveredHits.map((h) => h.messageId)).toEqual(["m_thread_design_1"]);
    await closeGwFlaky();

    // 4. Restart REAL Gateway onto a new port + rotated localBusToken -> Hub lazily re-reads
    //    gateway.json on connection failure (zero timers) and succeeds on retry.
    const gw2 = await startRealGateway({
      home,
      db,
      hubDiscoveryPath: hubJsonPath,
      localBusToken: "real-gw-bus-tok-2",
      resolveLocalClientKey: resolveKey,
    });
    cleanups.push(async () => gw2.server.shutdown());

    const afterRestart = await mcpToolCall(mcpUrl, bearer, "history", { with: "triage" });
    const afterEntries = ((afterRestart.result as { structuredContent?: { entries?: Array<{ messageId: string }> } })?.structuredContent?.entries) ?? [];
    expect(afterEntries.map((e) => e.messageId)).toEqual(["m_archive_dm", "m_dm_vector_triage"]);

    // 5. Revoke nexus_bus/read grant on REAL Hub -> BOTH Hub MCP and direct Gateway raw client key fail closed!
    await callHubIpc(ipcSocket, "grants.set", {
      agentId: "a_vector",
      target: "nexus_bus/read",
      effect: "deny",
      actor: "operator:e2e",
    });
    const deniedViaHub = await mcpToolCall(mcpUrl, bearer, "read", { id: "m_dm_vector_triage" });
    expect((deniedViaHub.error as { code?: number })?.code).toBe(-32003);

    const deniedDirectRawKey = await fetch(`${gw2.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "real-gw-bus-tok-2",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_vector",
      },
    });
    expect(deniedDirectRawKey.status).toBe(403);

    // 6. Stop REAL Hub -> Gateway fails closed (503) on direct raw client key and proof headers.
    await stopHub();
    const afterHubDown = await fetch(`${gw2.url}/api/v1/messages/m_dm_vector_triage`, {
      headers: {
        [LOCAL_IPC_TOKEN_HEADER]: "real-gw-bus-tok-2",
        [LOCAL_CLIENT_KEY_HEADER]: "ck_vector",
      },
    });
    expect(afterHubDown.status).toBe(503);
    expect(hubStderr).not.toContain("ck_vector");
    expect(hubStderr).not.toContain("nxgr_");
  }, 200_000);
});
