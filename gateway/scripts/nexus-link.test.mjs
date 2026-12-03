import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { runCli } from "./nexus-link.mjs";

const SCRIPT_PATH = fileURLToPath(new URL("./nexus-link.mjs", import.meta.url));

function createCapture() {
  let out = "";
  let err = "";
  return {
    stdout: {
      write(chunk) {
        out += String(chunk);
      },
    },
    stderr: {
      write(chunk) {
        err += String(chunk);
      },
    },
    get out() {
      return out;
    },
    get err() {
      return err;
    },
  };
}

async function withStubGateway(handler, fn) {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    let rawBody = "";
    for await (const chunk of req) {
      rawBody += chunk;
    }
    let body;
    if (rawBody) {
      try {
        body = JSON.parse(rawBody);
      } catch {
        body = rawBody;
      }
    }
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const entry = {
      method: req.method,
      path: url.pathname,
      search: url.search,
      headers: req.headers,
      body,
    };
    requests.push(entry);

    const reply = await handler(entry);
    const status = reply?.status ?? 200;
    const payload = reply?.body ?? {};
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(payload));
  });

  await new Promise((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
  const address = server.address();
  const baseUrl = `http://127.0.0.1:${address.port}`;

  const home = mkdtempSync(join(tmpdir(), "nexus-link-test-"));
  writeFileSync(
    join(home, "gateway.json"),
    JSON.stringify({
      instanceId: "inst_test",
      url: baseUrl,
      port: address.port,
      authMode: "local",
      pid: process.pid,
      boundAt: Date.now(),
      localBusToken: "SECRET_LOCAL_BUS_TOKEN_DO_NOT_LEAK",
    }),
  );

  try {
    await fn({ baseUrl, home, requests, env: { NEXUS_HOME: home } });
  } finally {
    await new Promise((resolveClose) => server.close(resolveClose));
    rmSync(home, { recursive: true, force: true });
  }
}

async function runWithHome(args, env) {
  const cap = createCapture();
  const code = await runCli(args, {
    stdout: cap.stdout,
    stderr: cap.stderr,
    env,
  });
  return { code, stdout: cap.out, stderr: cap.err };
}

test("help works globally and for every subcommand with exit code 0", async () => {
  const top = await runWithHome(["--help"], {});
  assert.equal(top.code, 0);
  assert.match(top.stdout, /Usage: nexus-link/);

  for (const cmd of [
    "invite",
    "accept",
    "list",
    "show",
    "approve",
    "refuse",
    "grant",
    "revoke",
    "share",
    "unshare",
    "invites",
    "invite-revoke",
    "remove",
  ]) {
    const res = await runWithHome([cmd, "--help"], {});
    assert.equal(res.code, 0, `${cmd} --help should exit 0`);
    assert.match(res.stdout, new RegExp(`nexus-link ${cmd}`));
  }
});

test("subprocess execution supports --help and usage exit code 1", async () => {
  const runProc = (args) =>
    new Promise((resolveProc, rejectProc) => {
      const child = spawn(process.execPath, [SCRIPT_PATH, ...args], {
        env: { PATH: process.env.PATH ?? "" },
        stdio: ["ignore", "pipe", "pipe"],
      });
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (d) => {
        stdout += d;
      });
      child.stderr.on("data", (d) => {
        stderr += d;
      });
      child.on("error", rejectProc);
      child.on("close", (code) => resolveProc({ code, stdout, stderr }));
    });

  const helpRes = await runProc(["--help"]);
  assert.equal(helpRes.code, 0);
  assert.match(helpRes.stdout, /Usage: nexus-link/);

  const badRes = await runProc(["unknown-subcommand"]);
  assert.equal(badRes.code, 1);
  assert.match(badRes.stderr, /Unknown command/);
});

test("invite resolves agent name, sends exact body, prints inviteCode/expiry/mode, and never sends local-IPC headers", async () => {
  await withStubGateway(
    (req) => {
      if (req.method === "GET" && req.path === "/api/v1/members") {
        return {
          body: [
            { name: "claude", agentId: "a_remote_claude", remote: true, kind: "trusted.agent" },
            { name: "claude", agentId: "a_earl_claude", remote: false, kind: "local.agent" },
          ],
        };
      }
      if (req.method === "POST" && req.path === "/api/v1/links/invites") {
        return {
          status: 201,
          body: {
            localNode: "earl",
            token: "nxinv_secret_token_1234567890",
            inviteCode: "nxinvite_encoded_code_here",
            invite: {
              inviteId: "inv_1",
              node: "milan",
              mode: "talk",
              expiresAt: Date.now() + 900_000,
              grants: [
                { subjectKind: "agent", subjectId: "a_earl_claude" },
                { subjectKind: "thread", subjectId: "ops" },
              ],
            },
          },
        };
      }
      return { status: 404, body: { error: { code: "not_found", message: "unexpected" } } };
    },
    async ({ env, requests }) => {
      const res = await runWithHome(
        [
          "invite",
          "--mode",
          "talk",
          "--node",
          "milan",
          "--grant",
          "agent:claude",
          "--grant",
          "thread:ops",
          "--ttl",
          "15m",
          "--public-url",
          "https://earl.ts.net:4100",
        ],
        env,
      );
      assert.equal(res.code, 0, res.stderr);
      assert.match(res.stdout, /nxinvite_encoded_code_here/);
      assert.match(res.stdout, /Mode:\s+talk/);
      assert.match(res.stdout, /Expires:/);
      assert.doesNotMatch(res.stdout, /SECRET_LOCAL_BUS_TOKEN_DO_NOT_LEAK/);

      assert.equal(requests.length, 2);
      assert.equal(requests[0].path, "/api/v1/members");
      assert.equal(requests[0].search, "?includeOffline=true");
      assert.equal(requests[1].method, "POST");
      assert.equal(requests[1].path, "/api/v1/links/invites");
      assert.deepEqual(requests[1].body, {
        node: "milan",
        mode: "talk",
        expiresInMs: 900_000,
        publicUrl: "https://earl.ts.net:4100",
        grants: [
          { subjectKind: "agent", subjectId: "a_earl_claude" },
          { subjectKind: "thread", subjectId: "ops" },
        ],
      });
      for (const req of requests) {
        assert.equal(req.headers["x-nexus-local-ipc-token"], undefined);
        assert.equal(req.headers["x-nexus-client-key"], undefined);
      }
    },
  );
});

test("invite prints token and hint when inviteCode is absent", async () => {
  await withStubGateway(
    () => ({
      status: 201,
      body: {
        localNode: "earl",
        token: "nxinv_only_token_1234567890",
        invite: {
          inviteId: "inv_2",
          node: "*",
          mode: "talk",
          expiresAt: Date.now() + 60_000,
          grants: [],
        },
      },
    }),
    async ({ env }) => {
      const res = await runWithHome(["invite", "--mode", "talk"], env);
      assert.equal(res.code, 0);
      assert.match(res.stdout, /nxinv_only_token_1234567890/);
      assert.match(res.stdout, /Hint:.*public-url/i);
    },
  );
});

test("accept, approve, refuse, grant, revoke, share, unshare, invites, invite-revoke, remove hit exact routes and bodies", async () => {
  await withStubGateway(
    (req) => {
      if (req.method === "GET" && req.path === "/api/v1/members") {
        return {
          body: [{ name: "milan-bot", agentId: "a_milan_bot", kind: "local.agent" }],
        };
      }
      if (req.method === "POST" && req.path === "/api/v1/links/accept") {
        return {
          status: 201,
          body: {
            localNode: "milan",
            link: {
              node: "earl",
              mode: "talk",
              direction: "outbound",
              approvalState: "pending",
              status: "connecting",
              url: "https://relay.example.com/earl#slot_secret_abc",
            },
          },
        };
      }
      if (req.method === "POST" && req.path === "/api/v1/links/milan/approve") {
        return {
          body: {
            ok: true,
            link: {
              node: "milan",
              mode: "talk",
              direction: "inbound",
              approvalState: "approved",
              status: "connected",
            },
          },
        };
      }
      if (req.method === "POST" && req.path === "/api/v1/links/milan/refuse") {
        return {
          body: {
            ok: true,
            link: {
              node: "milan",
              mode: "talk",
              direction: "inbound",
              approvalState: "refused",
              status: "disconnected",
            },
          },
        };
      }
      if (req.method === "POST" && req.path === "/api/v1/links/earl/grants") {
        return {
          status: 201,
          body: { grant: { node: "earl", ...req.body } },
        };
      }
      if (req.method === "DELETE" && req.path === "/api/v1/links/earl/grants") {
        return { body: { ok: true, node: "earl", revokedCount: 2 } };
      }
      if (req.method === "DELETE" && req.path === "/api/v1/links/earl/grants/agent/a_milan_bot") {
        return { body: { ok: true, node: "earl", subjectKind: "agent", subjectId: "a_milan_bot" } };
      }
      if (req.method === "DELETE" && req.path === "/api/v1/links/earl/grants/thread/ops") {
        return { body: { ok: true, node: "earl", subjectKind: "thread", subjectId: "ops" } };
      }
      if (req.method === "POST" && req.path === "/api/v1/links/milan/threads") {
        return {
          status: 201,
          body: { ok: true, node: "milan", thread: req.body.thread, shared: true },
        };
      }
      if (req.method === "DELETE" && req.path === "/api/v1/links/milan/threads/ops") {
        return { body: { ok: true, node: "milan", thread: "ops", shared: false } };
      }
      if (req.method === "GET" && req.path === "/api/v1/links/invites") {
        return {
          body: {
            node: "earl",
            invites: [
              {
                inviteId: "inv_99",
                node: "milan",
                mode: "talk",
                status: "active",
                expiresAt: Date.now() + 60_000,
                grants: [{ subjectKind: "agent", subjectId: "a_earl_claude" }],
              },
            ],
          },
        };
      }
      if (req.method === "DELETE" && req.path === "/api/v1/links/invites/inv_99") {
        return { body: { ok: true, inviteId: "inv_99" } };
      }
      if (req.method === "DELETE" && req.path === "/api/v1/links/milan") {
        return { body: { ok: true, node: "milan" } };
      }
      return { status: 404, body: { error: { code: "not_found", message: "not found" } } };
    },
    async ({ env, requests }) => {
      const acceptRes = await runWithHome(["accept", "nxinvite_payload"], env);
      assert.equal(acceptRes.code, 0);
      assert.match(acceptRes.stdout, /#…/);
      assert.doesNotMatch(acceptRes.stdout, /slot_secret_abc/);

      assert.equal((await runWithHome(["approve", "milan"], env)).code, 0);
      assert.equal((await runWithHome(["refuse", "milan"], env)).code, 0);

      const grantByName = await runWithHome(
        ["grant", "earl", "agent", "milan-bot", "--cap", "dm,session.read"],
        env,
      );
      assert.equal(grantByName.code, 0);

      const grantById = await runWithHome(["grant", "earl", "agent", "a_direct_123"], env);
      assert.equal(grantById.code, 0);

      const grantThread = await runWithHome(["grant", "earl", "thread", "ops"], env);
      assert.equal(grantThread.code, 0);

      assert.equal((await runWithHome(["revoke", "earl"], env)).code, 0);
      assert.equal((await runWithHome(["revoke", "earl", "agent", "milan-bot"], env)).code, 0);
      assert.equal((await runWithHome(["revoke", "earl", "thread", "ops"], env)).code, 0);

      assert.equal((await runWithHome(["share", "milan", "ops"], env)).code, 0);
      assert.equal((await runWithHome(["unshare", "milan", "ops"], env)).code, 0);

      const invitesRes = await runWithHome(["invites"], env);
      assert.equal(invitesRes.code, 0);
      assert.match(invitesRes.stdout, /inv_99/);

      assert.equal((await runWithHome(["invite-revoke", "inv_99"], env)).code, 0);
      assert.equal((await runWithHome(["remove", "milan"], env)).code, 0);

      assert.deepEqual(
        requests.map((r) => `${r.method} ${r.path}`),
        [
          "POST /api/v1/links/accept",
          "POST /api/v1/links/milan/approve",
          "POST /api/v1/links/milan/refuse",
          "GET /api/v1/members",
          "POST /api/v1/links/earl/grants",
          "POST /api/v1/links/earl/grants",
          "POST /api/v1/links/earl/grants",
          "DELETE /api/v1/links/earl/grants",
          "GET /api/v1/members",
          "DELETE /api/v1/links/earl/grants/agent/a_milan_bot",
          "DELETE /api/v1/links/earl/grants/thread/ops",
          "POST /api/v1/links/milan/threads",
          "DELETE /api/v1/links/milan/threads/ops",
          "GET /api/v1/links/invites",
          "DELETE /api/v1/links/invites/inv_99",
          "DELETE /api/v1/links/milan",
        ],
      );

      assert.deepEqual(requests[0].body, { inviteCode: "nxinvite_payload" });
      assert.deepEqual(requests[4].body, {
        subjectKind: "agent",
        subjectId: "a_milan_bot",
        capabilities: ["dm", "session.read"],
      });
      assert.deepEqual(requests[5].body, {
        subjectKind: "agent",
        subjectId: "a_direct_123",
      });
      assert.deepEqual(requests[6].body, {
        subjectKind: "thread",
        subjectId: "ops",
      });
      assert.deepEqual(requests[11].body, { thread: "ops" });
    },
  );
});

test("list and show mask relay slots/fragments and support --json raw output", async () => {
  await withStubGateway(
    (req) => {
      if (req.method === "GET" && req.path === "/api/v1/links") {
        return {
          body: {
            node: "earl",
            ownerName: "Earl",
            fingerprint: "nxk_123456",
            links: [
              {
                node: "milan",
                mode: "talk",
                direction: "inbound",
                approvalState: "approved",
                status: "connected",
                url: "https://relay.example.com/ws?slot=supersecret#fragment_slot_99",
              },
            ],
          },
        };
      }
      if (req.method === "GET" && req.path === "/api/v1/links/milan") {
        return {
          body: {
            link: {
              node: "milan",
              mode: "talk",
              direction: "inbound",
              approvalState: "approved",
              status: "connected",
              url: "https://relay.example.com/ws#relay-cap-xyz",
            },
            grants: [{ subjectKind: "agent", subjectId: "a_earl", capabilities: ["dm"] }],
            sharedThreads: [{ threadName: "ops" }],
            remoteAgents: [{ qualifiedName: "bot@milan", presence: "online" }],
          },
        };
      }
      return { status: 404, body: {} };
    },
    async ({ env }) => {
      const listRes = await runWithHome(["list"], env);
      assert.equal(listRes.code, 0);
      assert.match(listRes.stdout, /NODE\s+MODE\s+DIRECTION\s+APPROVAL\s+CONNECTED\s+URL/);
      assert.match(listRes.stdout, /milan\s+talk\s+inbound\s+approved\s+yes\s+https:\/\/relay\.example\.com\/ws\?slot=…#…/);
      assert.doesNotMatch(listRes.stdout, /supersecret|fragment_slot_99/);

      const showRes = await runWithHome(["show", "milan"], env);
      assert.equal(showRes.code, 0);
      assert.match(showRes.stdout, /https:\/\/relay\.example\.com\/ws#…/);
      assert.doesNotMatch(showRes.stdout, /relay-cap-xyz/);
      assert.match(showRes.stdout, /bot@milan/);

      const jsonRes = await runWithHome(["--json", "list"], env);
      assert.equal(jsonRes.code, 0);
      const parsed = JSON.parse(jsonRes.stdout);
      assert.equal(parsed.node, "earl");
      assert.equal(parsed.links[0].node, "milan");
    },
  );
});

test("refuses non-loopback gateway.json URLs before making any HTTP call", async () => {
  const home = mkdtempSync(join(tmpdir(), "nexus-link-nonloopback-"));
  try {
    for (const badUrl of [
      "https://example.com:4100",
      "http://192.168.1.50:4100",
      "http://milan.tailnet.ts.net:4100",
    ]) {
      writeFileSync(
        join(home, "gateway.json"),
        JSON.stringify({ url: badUrl, port: 4100, authMode: "local" }),
      );
      const res = await runWithHome(["list"], { NEXUS_HOME: home });
      assert.equal(res.code, 1);
      assert.match(res.stderr, /refusing non-loopback/i);
    }
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
});

test("401/403 prints clear auth guidance and supports --cookie-file and NEXUS_LINK_COOKIE with x-nexus-csrf", async () => {
  await withStubGateway(
    (req) => {
      if (
        req.headers.cookie?.includes("nexus_human=sess_tok") &&
        (req.method === "GET" || req.headers["x-nexus-csrf"] === "csrf_tok")
      ) {
        return {
          body: { ok: true, node: "milan" },
        };
      }
      return {
        status: 401,
        body: { error: { code: "unauthorized", message: "not logged in" } },
      };
    },
    async ({ home, env, requests }) => {
      const unauthRes = await runWithHome(["list"], env);
      assert.equal(unauthRes.code, 2);
      assert.match(unauthRes.stderr, /HTTP 401 \(unauthorized\): not logged in/);
      assert.match(unauthRes.stderr, /local auth mode/i);
      assert.match(unauthRes.stderr, /--cookie-file/);
      assert.match(unauthRes.stderr, /NEXUS_LINK_COOKIE/);

      const cookieFile = join(home, "cookies.txt");
      writeFileSync(cookieFile, "nexus_human=sess_tok; nexus_csrf=csrf_tok\n");

      const withFile = await runWithHome(["--cookie-file", cookieFile, "approve", "milan"], env);
      assert.equal(withFile.code, 0, withFile.stderr);
      assert.equal(requests.at(-1).headers.cookie, "nexus_human=sess_tok; nexus_csrf=csrf_tok");
      assert.equal(requests.at(-1).headers["x-nexus-csrf"], "csrf_tok");

      const withEnv = await runWithHome(["remove", "milan"], {
        ...env,
        NEXUS_LINK_COOKIE: "nexus_human=sess_tok; nexus_csrf=csrf_tok",
      });
      assert.equal(withEnv.code, 0, withEnv.stderr);
      assert.equal(requests.at(-1).headers["x-nexus-csrf"], "csrf_tok");
    },
  );
});

test("returns exit code 1 on usage errors and exit code 2 on HTTP errors", async () => {
  await withStubGateway(
    () => ({
      status: 409,
      body: { error: { code: "link_refused", message: "peer link milan was refused" } },
    }),
    async ({ env }) => {
      const badTtl = await runWithHome(["invite", "--ttl", "bogus"], env);
      assert.equal(badTtl.code, 1);

      const missingNode = await runWithHome(["show"], env);
      assert.equal(missingNode.code, 1);

      const httpErr = await runWithHome(["approve", "milan"], env);
      assert.equal(httpErr.code, 2);
      assert.match(httpErr.stderr, /HTTP 409 \(link_refused\): peer link milan was refused/);
    },
  );
});
