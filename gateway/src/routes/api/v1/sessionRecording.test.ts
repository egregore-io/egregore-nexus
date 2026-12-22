// @vitest-environment node
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { createClient } from "@libsql/client";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { issueBearerToken } from "@server/identity/bearer";
import { Kind, Tier } from "@shared/types";
import type { CommandIntentSender } from "@server/api/http";
import { RecordingError } from "@server/recording/config";
import { createDirectRecordingReader } from "@server/recording/directReader";
import type { RecordingReader } from "@server/recording/registry";
import { makeDispatch } from "./$";

async function recordingDatabase(status: "online" | "stopped") {
  const db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
  await db.batch([
    `INSERT INTO identities_directory_v1 VALUES ('a_fixture','fixture','agent','online','s_fixture',1)`,
    `INSERT INTO identities_metadata_v1 VALUES ('a_fixture','{"ownerAgentId":"a_owner"}',1,1)`,
    `INSERT INTO core_shared_runtime_status_v1 (runtime_id,agent_id,session_id,harness,mode,status,updated_at)
      VALUES ('r_fixture','a_fixture','s_fixture','claude','headed','${status}',1)`,
    `INSERT INTO core_shared_sessions_v1 (session_id,agent_id,project,name,harness,presence,active)
      VALUES ('s_fixture','a_fixture','default','fixture','claude','${status}',${status === "online" ? 1 : 0})`,
  ], "write");
  return db;
}

async function fixture() {
  const db = await recordingDatabase("stopped");
  const submit = vi.fn(async () => ({}));
  const history = vi.fn(async () => ({ records: [], has_before: false, has_after: false }));
  const status = vi.fn(async () => ({ state: "error", error: "writer_failed" }));
  const recording = vi.fn((): RecordingReader | undefined => ({ gateway: "http://127.0.0.1:4100", history, status }));
  const dispatch = makeDispatch({ db: async () => db, canonicalDb: () => db, authMode: "remote", commands: { submit } as CommandIntentSender, recording });
  async function token(owner = "a_owner", scopes: Array<"message:read" | "agent:read"> = ["message:read"]) {
    return (await issueBearerToken({ actor: { name: "reader", agentId: owner, project: "default", kind: Kind.Agent, tier: Tier.Agent, scopes, credentialFacet: "machine" }, scopes }, { db, now: Date.now })).accessToken;
  }
  return { db, dispatch, history, status, submit, token, recording };
}
const path = "/api/v1/agent-sessions/s_fixture";
const exact = "agentId=a_fixture&expectedSessionId=s_fixture";

describe("authorized recording/history reads", () => {
  it("reads stopped exact sessions through owner ACL without warm/input effects", async () => {
    const f = await fixture();
    try {
      const authorization = `Bearer ${await f.token()}`;
      for (const suffix of [`recording?${exact}`, `history?${exact}&limit=80`]) {
        const response = await f.dispatch(new Request(`http://local${path}/${suffix}`, { headers: { authorization } }));
        expect(response.status).toBe(200);
        expect(response.headers.get("x-nexus-agent-id")).toBe("a_fixture");
        expect(response.headers.get("x-nexus-session-id")).toBe("s_fixture");
      }
      expect(f.history).toHaveBeenCalledWith({ gateway: "http://127.0.0.1:4100", agentId: "a_fixture", sessionId: "s_fixture" }, { cursor: null, direction: "before", limit: 80 }, expect.any(AbortSignal));
      expect(f.submit).not.toHaveBeenCalled();
    } finally { f.db.close(); }
  });
  it("rejects unauthenticated, wrong-scope, foreign, missing-exact and oversized reads before invoking workers", async () => {
    const f = await fixture();
    try {
      for (const [query, token, expected, authorized] of [
        [exact, null, 401], [exact, await f.token("a_owner", ["agent:read"]), 403],
        [exact, await f.token("a_intruder"), 403], ["agentId=a_fixture", await f.token(), 400],
        [exact.replace("a_fixture", "a_other"), await f.token(), 404],
        [`${exact}&limit=201`, await f.token(), 400, true],
        [`${exact}&limit=1&limit=2`, await f.token(), 400, true],
        [`${exact}&cursor=${"x".repeat(4097)}`, await f.token(), 400, true],
      ] as const) {
        const response = await f.dispatch(new Request(`http://local${path}/history?${query}`, { headers: token ? { authorization: `Bearer ${token}` } : {} }));
        expect(response.status).toBe(expected);
        expect(response.headers.get("x-nexus-agent-id")).toBe(authorized ? "a_fixture" : null);
        expect(response.headers.get("x-nexus-session-id")).toBe(authorized ? "s_fixture" : null);
        expect(response.headers.get("x-nexus-agent-name")).toBe(authorized ? "fixture" : null);
      }
      expect(f.history).not.toHaveBeenCalled(); expect(f.status).not.toHaveBeenCalled(); expect(f.submit).not.toHaveBeenCalled();
    } finally { f.db.close(); }
  });
  it("binds authorized unavailable and failed reads, with a safe typed 400 for an invalid cursor", async () => {
    const f = await fixture();
    try {
      const authorization = `Bearer ${await f.token()}`;
      f.history.mockRejectedValueOnce(new RecordingError("invalid_cursor"));
      const invalid = await f.dispatch(new Request(`http://local${path}/history?${exact}&cursor=stale_cursor`, { headers: { authorization } }));
      expect(invalid.status).toBe(400);
      expect(await invalid.json()).toEqual({ error: { code: "invalid_cursor", message: "recording read unavailable" } });
      expect(invalid.headers.get("x-nexus-agent-id")).toBe("a_fixture");
      expect(invalid.headers.get("x-nexus-session-id")).toBe("s_fixture");
      for (const unavailable of [false, true]) {
        if (unavailable) f.recording.mockReturnValue(undefined);
        else {
          f.history.mockRejectedValue(new Error("PRIVATE_NATIVE_DETAIL"));
          f.status.mockRejectedValue(new RecordingError("recording_worker_closed"));
        }
        for (const route of ["recording", "history"]) {
          const response = await f.dispatch(new Request(`http://local${path}/${route}?${exact}`, { headers: { authorization } }));
          expect(response.status).toBe(503);
          expect(response.headers.get("x-nexus-agent-id")).toBe("a_fixture");
          expect(response.headers.get("x-nexus-session-id")).toBe("s_fixture");
          expect(await response.text()).not.toContain("PRIVATE_NATIVE_DETAIL");
        }
      }
      expect(f.submit).not.toHaveBeenCalled();
    } finally { f.db.close(); }
  });

  it("8.3.53.1: returns HTTP 200 on hook history stamped with u64 created_at_ns (~1.8e18) as wire-safe string + ms", async () => {
    const stampNs = "1797552352586952924";
    const expectedMs = 1797552352586;
    const recorderRoot = process.env.PACT_RECORDER_ROOT;
    const recorder = resolve(recorderRoot || resolve(__dirname, "../../../../.."), "integrations/pact-recorder");
    const recorderSrc = resolve(recorder, "src");
    const dir = mkdtempSync(join(tmpdir(), "gw-history-u64-ns-"));
    const root = join(dir, "recordings");
    mkdirSync(root, { mode: 0o700 });
    const fakePy = join(dir, "python");
    writeFileSync(fakePy, "#!/bin/sh\nexit 1\n", { mode: 0o700 });

    const pyScript = [
      "import json, sys",
      `sys.path.insert(0, ${JSON.stringify(recorderSrc)})`,
      "from nexus_pact_recorder import hook_codec",
      "from nexus_pact_recorder.pipeline_codec import normalize_wire_row",
      `STAMP = ${stampNs}`,
      "for line in sys.stdin:",
      "    req = json.loads(line)",
      "    b = req['binding']",
      "    ev = {'protocol': 'nexus.agent-hook/v1', 'invocationId': 'inv_u64_1', 'binding': {'agentId': b['agentId'], 'runtimeId': b['sessionId'], 'sessionId': b['sessionId']}, 'document': {'kind': 'text', 'data': {'text': 'hello from 8.3.53.1'}}}",
      "    recs = hook_codec.encode_records(b, ev, 'hook-v1')",
      "    stamped = [{**r, 'created_at_ns': STAMP} for r in recs]",
      "    hook_codec.decode_records(stamped, b)",
      "    row = normalize_wire_row({'branch_id': 'main', 'revision': 1, 'ordinal': 0, 'transaction_id': 'tx_1', 'record': stamped[0]})",
      "    res = {'version': 1, 'binding': b, 'recordingId': hook_codec.recording_identity(b), 'nativeVersion': {'fileIdentity': 'file_u64_1', 'branchId': 'main', 'revision': 1}, 'records': [row], 'before': None, 'after': None, 'has_before': False, 'has_after': False}",
      "    sys.stdout.write(json.dumps({'version': 1, 'request_id': req['request_id'], 'ok': True, 'result': res}, separators=(',', ':')) + '\\n')",
      "    sys.stdout.flush()",
    ].join("\n");

    // Keep exercising the Gateway wire contract on a core-only checkout.
    // An explicitly supplied recorder must run its real encoder.
    const wireWorker = `
      const lines = require("node:readline").createInterface({ input: process.stdin });
      lines.on("line", line => {
        const req = JSON.parse(line);
        const record = { created_at_ns: "${stampNs}", created_at_ms: ${expectedMs},
          payload: { event: { document: { data: { text: "hello from 8.3.53.1" } } } } };
        const result = { version: 1, binding: req.binding, recordingId: "rec_fixture",
          nativeVersion: { fileIdentity: "file_u64_1", branchId: "main", revision: 1 },
          records: [{ branch_id: "main", revision: 1, ordinal: 0, transaction_id: "tx_1", record }],
          before: null, after: null, has_before: false, has_after: false };
        console.log(JSON.stringify({ version: 1, request_id: req.request_id, ok: true, result }));
      });
    `;
    const reader = await createDirectRecordingReader(
      { python: fakePy, root, gatewayUrl: "http://127.0.0.1:4100" },
      { identity: "pact", generation: "hook-v1" },
      async (b) => ({ binding: b, state: "active", error: null }),
      {
        mode: "hook",
        worker: {
          requestMs: 5_000,
          closeMs: 1_000,
          spawn: ((_cmd: string, _args: string[], opts: object) =>
            recorderRoot || existsSync(recorder)
              ? spawn("python3", ["-u", "-c", pyScript], opts)
              : spawn(process.execPath, ["-e", wireWorker], opts)) as typeof spawn,
        },
      },
    );

    const db = await recordingDatabase("online");
    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      authMode: "remote",
      commands: { submit: vi.fn(async () => ({})) } as CommandIntentSender,
      recording: () => reader,
    });
    const token = (
      await issueBearerToken(
        {
          actor: {
            name: "reader",
            agentId: "a_owner",
            project: "default",
            kind: Kind.Agent,
            tier: Tier.Agent,
            scopes: ["message:read"],
            credentialFacet: "machine",
          },
          scopes: ["message:read"],
        },
        { db, now: Date.now },
      )
    ).accessToken;

    try {
      const response = await dispatch(
        new Request(`http://local${path}/history?${exact}&limit=80`, {
          headers: { authorization: `Bearer ${token}` },
        }),
      );
      expect(response.status).toBe(200);
      const rawText = await response.text();
      expect(rawText).toContain(`"created_at_ns":"${stampNs}"`);
      expect(rawText).not.toContain(`"created_at_ns":${stampNs}`);
      const body = JSON.parse(rawText) as {
        records: Array<{ record: { created_at_ns: unknown; created_at_ms: unknown; payload: { event: { document: { data: { text: string } } } } } }>;
      };
      expect(body.records).toHaveLength(1);
      expect(body.records[0]!.record.created_at_ns).toBe(stampNs);
      expect(body.records[0]!.record.created_at_ms).toBe(expectedMs);
      expect(Number.isSafeInteger(body.records[0]!.record.created_at_ms)).toBe(true);
      expect(body.records[0]!.record.payload.event.document.data.text).toBe("hello from 8.3.53.1");
    } finally {
      await reader.close();
      db.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
