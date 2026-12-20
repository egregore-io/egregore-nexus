// @vitest-environment node
import { it, expect } from "vitest";
import { createClient } from "@libsql/client";
import { createServer } from "node:http";
import { spawn, execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdtemp, access, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { resolve, join } from "node:path";
import { migrateGatewayStore } from "../store/migrations";
import { applyDomain2DurableTestSchema } from "../../test/domain2DurableTestDb";
import { issueBearerToken } from "../identity/bearer";
import { Kind, Tier } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { createSessionAcpBackend } from "./session";

// Non-NEXUS test knobs survive the suite's intentional removal of live Nexus gateway_credentials.
const enabled = !!process.env.ACP_PROOF_CORE_FIXTURE && !!process.env.ACP_PROOF_FAKE_HARNESS && !!process.env.ACP_PROOF_PYTHON;
it.skipIf(!enabled)("real Core IPC and native ACP through Gateway and both SDK wrappers", async () => {
  const home = await mkdtemp(join(tmpdir(), "nexus-acp-connected-"));
  const db = createClient({ url: ":memory:" });
  let output = "";
  const core = spawn(process.env.ACP_PROOF_CORE_FIXTURE!, ["disposable_core_endpoint_fixture", "--ignored", "--nocapture"], {
    env: { ...process.env, NEXUS_ACP_FIXTURE_HOME: home, NEXUS_ACP_FIXTURE_HARNESS: process.env.ACP_PROOF_FAKE_HARNESS },
    stdio: ["ignore", "pipe", "pipe"],
  });
  core.stdout.on("data", chunk => { output += chunk; }); core.stderr.on("data", chunk => { output += chunk; });
  const exit = new Promise<number | null>((resolveExit, reject) => { core.once("error", reject); core.once("exit", resolveExit); });
  let server: ReturnType<typeof createServer> | undefined;
  try {
    for (let attempt = 0; ; attempt++) {
      if (core.exitCode !== null || attempt >= 200) throw new Error(`Core fixture did not become ready: ${output}`);
      try { await access(join(home, "daemon-ipc-endpoint.json")); break; } catch { await new Promise(r => setTimeout(r, 25)); }
    }
    await migrateGatewayStore(db);
    await applyDomain2DurableTestSchema(db);
    await db.batch([
      `INSERT INTO identities (agent_id,name,role,tier,metadata_json,updated_at) VALUES ('agent-config','config','default','agent','{}',1)`,
      `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,status,updated_at) VALUES ('runtime-config','agent-config','runtime-config','fake-config','headless','online',1)`,
    ], "write");
    const actor = { name: "config", project: "demo", sessionId: "runtime-config", runtimeId: "runtime-config", agentId: "agent-config",
      clientKey: "config-key", kind: Kind.Agent, tier: Tier.Agent, scopes: ["agent:read", "agent:configure"], credentialFacet: "machine" as const };
    const token = (await issueBearerToken({ actor, scopes: actor.scopes }, { db, now: Date.now })).accessToken;
    const dispatch = makeDispatch({ db: async () => db, canonicalDb: () => db, authMode: "remote", sessionAcp: createSessionAcpBackend({ nexusHome: home }) });
    server = createServer(async (req, res) => {
      try {
        const chunks: Buffer[] = []; for await (const chunk of req) chunks.push(Buffer.from(chunk));
        const response = await dispatch(new Request(`http://localhost${req.url}`, { method: req.method, headers: req.headers as Record<string, string>,
          ...(chunks.length ? { body: Buffer.concat(chunks) } : {}) }));
        res.writeHead(response.status, Object.fromEntries(response.headers)); res.end(Buffer.from(await response.arrayBuffer()));
      } catch { res.writeHead(500); res.end(); }
    });
    await new Promise<void>(r => server!.listen(0, "127.0.0.1", r));
    const address = server.address() as import("node:net").AddressInfo;
    const url = `http://127.0.0.1:${address.port}`;
    // Import only our repository-local wrapper; no provider gateway_credentials or client bootstrap.
    const { Client } = await import("../../../../sdk/javascript/src/index.mjs");
    const client = new Client(url, token);
    try {
      const acp = client.sessions.bind("agent-config", "runtime-config").acp;
      const state = await acp.state();
      expect(state.binding).toEqual({ agentId: "agent-config", runtimeId: "runtime-config", sessionId: "runtime-config" });
      expect(state.session!.sessionId).toBe("native-proof");
      expect(state.session!.configOptions).toMatchObject([{ options: [{ group: "g" }] }]);
      expect(state.session!.models).toMatchObject({ currentModelId: "legacy-read-only" });
      const changed = await acp.setConfigOption("flavor", "b");
      expect(changed.configOptions).toMatchObject([{ currentValue: "b" }]); expect(changed).toMatchObject({ _meta: { nativeResponse: true } });
      expect((await acp.state()).session!.configOptions).toEqual(changed.configOptions);
    } finally { client.close(); }
    const python = await promisify(execFile)(process.env.ACP_PROOF_PYTHON!, ["-c", `
import asyncio, os
from egregore.nexus import Client
async def main():
    async with Client(os.environ['PROOF_GATEWAY'], os.environ['PROOF_TOKEN']) as client:
        acp = client.sessions.bind('agent-config', 'runtime-config').acp
        state = await acp.state()
        assert state['session']['sessionId'] == 'native-proof'
        assert state['session']['configOptions'][0]['currentValue'] == 'b'
        result = await acp.set_config_option('flavor', 'b')
        assert result['_meta']['nativeResponse'] is True
        assert (await acp.state())['session']['configOptions'] == result['configOptions']
asyncio.run(main())
print('python-native-gateway-pass')
`], { env: { ...process.env, PYTHONPATH: resolve("../sdk/python/src"), PROOF_GATEWAY: url, PROOF_TOKEN: token }, timeout: 10_000 });
    expect(python.stdout.trim()).toBe("python-native-gateway-pass");
  } finally {
    if (server) await new Promise<void>(r => { server!.close(() => r()); server!.closeAllConnections(); });
    await writeFile(join(home, "stop"), "stop");
    const timer = setTimeout(() => core.kill("SIGTERM"), 3000);
    try { expect(await exit).toBe(0); } finally { clearTimeout(timer); db.close(); await rm(home, { recursive: true, force: true }); }
  }
}, 30_000);
