// @vitest-environment node
import { execFile, spawnSync } from "node:child_process";
import { promisify } from "node:util";
const execFileAsync = promisify(execFile);
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import {
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
  LOCAL_OPERATOR_TOKEN_HEADER,
} from "@server/auth/requestIdentity";
import { writeGatewayDiscovery } from "@server/gateway/discovery";
import { createHeadlessGatewayServer } from "@server/gateway/headless";
import { makeDispatch } from "@server/httpApi/v1/$";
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

function resolveOrBuildNexusBinary(): string {
  const explicit = process.env.NEXUS_BIN?.trim();
  if (explicit && existsSync(explicit)) return explicit;
  const candidates = [
    join(REPO_ROOT, "core/target/debug/nexus"),
    join(REPO_ROOT, "core/target/release/nexus"),
  ];
  if (process.env.CARGO_TARGET_DIR?.trim()) {
    candidates.unshift(
      join(process.env.CARGO_TARGET_DIR.trim(), "debug/nexus"),
      join(process.env.CARGO_TARGET_DIR.trim(), "release/nexus"),
    );
  }
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  const build = spawnSync(
    "cargo",
    ["build", "--manifest-path", join(REPO_ROOT, "core/Cargo.toml"), "-p", "egregore-nexus", "--bin", "nexus"],
    { encoding: "utf8", timeout: 180_000 },
  );
  if (build.status !== 0) {
    throw new Error(`failed to build nexus binary: ${build.stderr || build.stdout}`);
  }
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  throw new Error("built nexus binary not found");
}

function encodeIpcFrame(payload: unknown): Buffer {
  const json = Buffer.from(JSON.stringify(payload), "utf8");
  const header = Buffer.allocUnsafe(4);
  header.writeUInt32BE(json.length, 0);
  return Buffer.concat([header, json]);
}

async function startMockDaemonIpc(opts: {
  home: string;
  operatorSecret: string;
  originProof: string;
}): Promise<void> {
  const socketPath = join(opts.home, "daemon-ipc.sock");
  const endpointPath = join(opts.home, "daemon-ipc-endpoint.json");
  const token = "ipc-test-tok";
  await writeFile(
    endpointPath,
    JSON.stringify({
      version: 1,
      path: socketPath,
      token,
      daemonBootId: "boot_cli_msg_auth_test",
    }),
    { mode: 0o600 },
  );

  const server = createNetServer((socket) => {
    let buf = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) break;
        const raw = buf.subarray(4, 4 + len).toString("utf8");
        buf = buf.subarray(4 + len);
        const wire = JSON.parse(raw) as {
          request?: {
            requestId?: string;
            call?: { mode?: string; method?: string };
          };
        };
        const req = wire.request ?? {};
        const method = req.call?.method;
        const requestId = req.requestId ?? "req_1";
        let result: Record<string, unknown> = {};
        if (method === "local.operator.token") {
          result = {
            token: opts.operatorSecret,
            daemonBootId: "boot_cli_msg_auth_test",
            name: "operator",
            project: "default",
          };
        } else if (method === "local.send.originProof") {
          result = { originProof: opts.originProof };
        }
        socket.write(
          encodeIpcFrame({
            version: 1,
            requestId,
            result,
            error: null,
          }),
        );
      }
    });
  });

  await new Promise<void>((resolveListen, rejectListen) => {
    server.once("error", rejectListen);
    server.listen(socketPath, () => {
      server.off("error", rejectListen);
      resolveListen();
    });
  });
  cleanups.push(
    () =>
      new Promise<void>((resolveClose) => {
        server.close(() => resolveClose());
      }),
  );
}

describe("CLI msg post and history against real Gateway auth", () => {
  it("authenticates operator post, plugin post, and agent history without mixed-credential or unauthenticated failures", async () => {
    const nexusBin = resolveOrBuildNexusBinary();
    const home = await mkdtemp(join(tmpdir(), "nexus-cli-msg-auth-"));
    cleanups.push(() => rm(home, { recursive: true, force: true }));

    const operatorSecret = "nx_op_cli_msg_auth_test";
    const localBusToken = "gw_bus_cli_msg_auth_test";
    const pluginOriginProof = "proof_plugin_diary_1";
    await startMockDaemonIpc({
      home,
      operatorSecret,
      originProof: pluginOriginProof,
    });

    const db = createClient({ url: ":memory:" });
    cleanups.push(async () => db.close());
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, { agentId: "a_alpha", name: "alpha", activeSessionId: "s_alpha" });
    await seedSharedIdentity(db, { agentId: "a_bravo", name: "bravo", activeSessionId: "s_bravo" });
    await seedSharedThread(db, { threadId: "t_general", name: "general" });
    await seedSharedThreadMember(db, { threadId: "t_general", agentId: "a_alpha", sessionName: "alpha" });
    await seedSharedMessage(db, {
      messageId: "m_dm_bravo_alpha",
      kind: "dm",
      fromName: "bravo",
      fromAgentId: "a_bravo",
      toName: "alpha",
      toAgentId: "a_alpha",
      body: "dm history canary",
      createdAt: 1000,
    });

    const recordedPosts: Array<{ kind: string; request: unknown; caller: unknown }> = [];
    const recordedHttp: Array<{
      method: string;
      path: string;
      me: string | null;
      opHeader: string | null;
      ipcHeader: string | null;
      clientKeyHeader: string | null;
      status: number;
    }> = [];

    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "local",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === operatorSecret,
      verifyLocalIpcToken: async (tok) => tok === localBusToken,
      resolveLocalClientKey: async (key) =>
        key === "ck_alpha"
          ? {
              agentId: "a_alpha",
              name: "alpha",
              project: "default",
              sessionId: "s_alpha",
              kind: "agent",
              locality: "local",
              tier: "agent",
            }
          : null,
      checkHubToolGrant: async (agentId, providerId, toolId) => {
        if (agentId === "a_alpha" && providerId === "nexus_bus" && toolId === "history") {
          return { allowed: true };
        }
        return { allowed: false, reason: "unexpected grant check" };
      },
      commandIngress: {
        daemonCommand: async (kind, request, caller) => {
          recordedPosts.push({ kind, request, caller });
          return { messageId: `m_post_${recordedPosts.length}`, fanout: 1 };
        },
      },
    });

    const recordingDispatch = async (request: Request): Promise<Response> => {
      const response = await dispatch(request);
      const url = new URL(request.url);
      recordedHttp.push({
        method: request.method,
        path: url.pathname,
        me: url.searchParams.get("me"),
        opHeader: request.headers.get(LOCAL_OPERATOR_TOKEN_HEADER),
        ipcHeader: request.headers.get(LOCAL_IPC_TOKEN_HEADER),
        clientKeyHeader: request.headers.get(LOCAL_CLIENT_KEY_HEADER),
        status: response.status,
      });
      return response;
    };

    const unavailable = async () => new Response("not found", { status: 404 });
    const server = await createHeadlessGatewayServer(
      {
        apiV1: recordingDispatch,
        aguiObserve: unavailable,
        networkMcp: unavailable,
        webuiApi: unavailable,
      },
      {
        async startHooks() {
          return undefined;
        },
        async startProjection() {},
        async stopHooks() {},
        async stopProjection() {},
      },
    );
    cleanups.push(() => server.shutdown());

    await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
    const { port } = server.address() as AddressInfo;
    await writeGatewayDiscovery(
      { home, port, authMode: "local", host: "127.0.0.1" },
      { pid: process.pid, randomToken: () => localBusToken },
    );

    const baseEnv = {
      PATH: process.env.PATH ?? "",
      HOME: home,
      NEXUS_HOME: home,
      NEXUS_NO_AUTOSTART: "1",
    };

    const gatewayUrl = `http://127.0.0.1:${port}`;

    // 1. Mixed local-IPC + operator headers are rejected 401 by real Gateway auth.
    const mixedRes = await fetch(`${gatewayUrl}/api/v1/messages`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        [LOCAL_OPERATOR_TOKEN_HEADER]: operatorSecret,
        [LOCAL_IPC_TOKEN_HEADER]: localBusToken,
      },
      body: JSON.stringify({ to: { verb: "post", thread: "general" }, body: "mixed rejected" }),
    });
    expect(mixedRes.status).toBe(401);

    // 2. Single operator credential succeeds for operator post and plugin post (with originProof).
    const opPostRes = await fetch(`${gatewayUrl}/api/v1/messages`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        [LOCAL_OPERATOR_TOKEN_HEADER]: operatorSecret,
      },
      body: JSON.stringify({ to: { verb: "post", thread: "general" }, body: "hello from operator" }),
    });
    expect(opPostRes.status).toBe(201);

    const pluginPostRes = await fetch(`${gatewayUrl}/api/v1/messages`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        [LOCAL_OPERATOR_TOKEN_HEADER]: operatorSecret,
      },
      body: JSON.stringify({
        to: { verb: "post", thread: "general" },
        body: "hello from plugin",
        originProof: pluginOriginProof,
      }),
    });
    expect(pluginPostRes.status).toBe(201);

    // 3. Real `nexus` CLI binary running as an agent posts and reads history against the real Gateway.
    const runCli = async (args: string[], env: NodeJS.ProcessEnv) => {
      try {
        const { stdout, stderr } = await execFileAsync(nexusBin, args, {
          env,
          encoding: "utf8",
          timeout: 15_000,
        });
        return { status: 0, stdout, stderr };
      } catch (err: unknown) {
        const e = err as { code?: number | null; stdout?: string; stderr?: string };
        return { status: e.code ?? 1, stdout: e.stdout ?? "", stderr: e.stderr ?? String(err) };
      }
    };

    const agentPost = await runCli(
      ["msg", "post", "general", "-m", "hello from agent", "--json"],
      {
        ...baseEnv,
        NEXUS_NAME: "alpha",
        NEXUS_CLIENT_KEY: "ck_alpha",
      },
    );
    expect(agentPost.status, `agent post stderr: ${agentPost.stderr}`).toBe(0);

    const agentHistory = await runCli(
      ["msg", "history", "--with", "bravo", "--json"],
      {
        ...baseEnv,
        NEXUS_NAME: "alpha",
        NEXUS_CLIENT_KEY: "ck_alpha",
      },
    );
    expect(agentHistory.status, `agent history stderr: ${agentHistory.stderr}`).toBe(0);
    const parsedHistory = JSON.parse(agentHistory.stdout) as {
      entries: Array<{ from: string; body: string }>;
    };
    expect(parsedHistory.entries.map((e) => e.body)).toEqual(["dm history canary"]);

    expect(recordedHttp).toHaveLength(5);
    expect(recordedHttp[0]).toMatchObject({
      method: "POST",
      path: "/api/v1/messages",
      opHeader: operatorSecret,
      ipcHeader: localBusToken,
      status: 401,
    });
    expect(recordedHttp[1]).toMatchObject({
      method: "POST",
      path: "/api/v1/messages",
      opHeader: operatorSecret,
      ipcHeader: null,
      clientKeyHeader: null,
      status: 201,
    });
    expect(recordedHttp[2]).toMatchObject({
      method: "POST",
      path: "/api/v1/messages",
      opHeader: operatorSecret,
      ipcHeader: null,
      clientKeyHeader: null,
      status: 201,
    });
    expect(recordedPosts).toHaveLength(3);
    expect(recordedPosts[0]?.request).not.toHaveProperty("originProof");
    expect(recordedPosts[1]?.request).toMatchObject({ originProof: pluginOriginProof });
    expect(recordedHttp[3]).toMatchObject({
      method: "POST",
      path: "/api/v1/messages",
      opHeader: null,
      ipcHeader: localBusToken,
      clientKeyHeader: "ck_alpha",
      status: 201,
    });
    expect(recordedHttp[4]).toMatchObject({
      method: "GET",
      path: "/api/v1/history",
      me: null,
      opHeader: null,
      ipcHeader: localBusToken,
      clientKeyHeader: "ck_alpha",
      status: 200,
    });
  }, 60_000);
});
