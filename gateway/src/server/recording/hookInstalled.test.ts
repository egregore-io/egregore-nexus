// @vitest-environment node
import { spawn, execFileSync, type ChildProcessWithoutNullStreams } from "node:child_process";
import { mkdtemp, rm, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { createManifestDaemonPushConnection } from "../agui/daemonPushRelay.mjs";
import { createHookRecordingService } from "./hookService";

// Explicit disposable artifacts only. These names intentionally avoid NEXUS_:
// the ordinary test setup clears ambient product configuration.
const python = process.env.HOOK_TEST_PYTHON;
const binary = process.env.HOOK_TEST_CORE_BIN;
const lensSource = process.env.HOOK_TEST_LENS_SOURCE;
const lensPython = process.env.HOOK_TEST_LENS_PYTHON;
const gateway = "http://127.0.0.1:43927";
const binding = { gateway, agentId: "a_agent_hook", sessionId: "s_agent_hook" };
const project = String.raw`
import importlib.abc, importlib.util, json, sys
assert sys.flags.isolated == 1
class RejectRuntime(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pactree', 'nexus_pact_recorder'} or (fullname + '.').startswith('egregore.nexus.'):
            raise AssertionError('Lens is a read-only projection, not a recorder')
sys.meta_path.insert(0, RejectRuntime())
spec = importlib.util.spec_from_file_location('lens_hook_projection', sys.argv[1])
module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
request = json.load(sys.stdin)
print(json.dumps(module.project_history(request['page'], request['binding']), ensure_ascii=False))
`;

describe.skipIf(!python || !binary || !lensSource || !lensPython)("actual Core hook → installed SDK/PACT → Lens", () => {
  it("records with Lens absent across Core restart and recorder-service reopen without a cursor or resume", async () => {
    execFileSync(python!, ["-I", "-c", String.raw`
import pathlib, sys, pactree, egregore.nexus, nexus_pact_recorder
for module in (pactree, egregore.nexus, nexus_pact_recorder):
    assert pathlib.Path(module.__file__).is_relative_to(sys.prefix)
assert sys.flags.isolated == 1
`], { timeout: 10_000 });
    const roots: string[] = [];
    const children: ChildProcessWithoutNullStreams[] = [];
    let connection: ReturnType<typeof createManifestDaemonPushConnection>;
    let service: Awaited<ReturnType<typeof createHookRecordingService>> | undefined;
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-recording-")); roots.push(root);
    const config = { python: python!, root, gatewayUrl: gateway };
    async function core() {
      const directory = await mkdtemp(join(tmpdir(), "nexus-agent-hook-")); roots.push(directory);
      const child = spawn(binary!, ["gateway_hook_fixture", "--ignored", "--exact", "--nocapture"], {
        env: { PATH: process.env.PATH, NEXUS_AGENT_HOOK_FIXTURE_ROOT: directory }, stdio: "pipe",
      }); children.push(child);
      let output = ""; let diagnostic = "";
      child.stdout.on("data", data => { output += data.toString(); });
      child.stderr.on("data", data => { diagnostic += data.toString(); });
      const count = (op: string) => output.split('\n').filter(line => line.startsWith("HOOK_FIXTURE:") && JSON.parse(line.slice(13)).op === op).length;
      await vi.waitFor(() => {
        if (child.exitCode !== null) throw new Error(`Core fixture exited ${child.exitCode}: ${diagnostic}`);
        expect(count("ready")).toBe(1);
      }, { timeout: 10_000 });
      return { directory, async emit(document: { kind: string; data: unknown }) {
        const before = count("emitted"); child.stdin.write(JSON.stringify({ op: "emit", ...document }) + "\n");
        await vi.waitFor(() => expect(count("emitted")).toBe(before + 1), { timeout: 5000 });
      }, async stop() {
        child.stdin.end('{"op":"stop"}\n');
        await vi.waitFor(() => expect(child.exitCode).toBe(0), { timeout: 10_000 });
      } };
    }
    const read = () => service!.history(binding, { cursor: null, direction: "before", limit: 20 }) as Promise<any>;
    const awaitRevision = async (revision: number) => {
      let page: any;
      await vi.waitFor(async () => { page = await read(); expect(page.nativeVersion?.revision).toBe(revision); }, { timeout: 20_000, interval: 100 });
      // The reader can observe native publication just before the SDK callback
      // reply reaches Gateway; health must wait for that real completion.
      await vi.waitFor(async () => expect(await service!.status(binding)).toMatchObject({ mode: "hook", state: "active", error: null }));
      return page;
    };
    const documents = [
      { kind: "tool_call", data: { id: "", status: null, output: "", input: { text: "你好 🪷", nil: null } } },
      { kind: "text", data: { text: "x".repeat(700 * 1024) + "λ🪷", empty: "", nil: null } },
      { kind: "plan", data: { text: "exact plan delta", metadata: null } },
      { kind: "turn_end", data: { status: "failed", error: null, errorDetails: { message: "provider fact" } } },
    ];
    try {
      const first = await core(); process.env.NEXUS_HOME = first.directory;
      connection = createManifestDaemonPushConnection()!;
      service = await createHookRecordingService(config, gateway, connection);
      await vi.waitFor(async () => expect(await service!.status(binding)).toMatchObject({ state: "waiting" }), { timeout: 5000 });
      await first.emit(documents[0]!); const initial = await awaitRevision(1);
      await first.emit(documents[1]!); await awaitRevision(2);

      // Actual Core process restart while the Gateway service and writer remain.
      await first.stop();
      await vi.waitFor(async () => expect(await service!.status(binding)).toMatchObject({ state: "unavailable" }));
      const second = await core();
      await writeFile(join(first.directory, "gateway-stream-endpoint.json"), await readFile(join(second.directory, "gateway-stream-endpoint.json")));
      await vi.waitFor(async () => expect(await service!.status(binding)).toMatchObject({ state: "waiting" }), { timeout: 10_000 });
      await second.emit(documents[2]!); await awaitRevision(3);

      // Gateway-owned recorder shutdown joins its child/fence; a fresh service
      // reopens only this hook-native target. No SDK stream/cursor is involved.
      await service.stop(); service = undefined; connection.close();
      process.env.NEXUS_HOME = second.directory; connection = createManifestDaemonPushConnection()!;
      service = await createHookRecordingService(config, gateway, connection);
      await vi.waitFor(async () => expect(await service!.status(binding)).toMatchObject({ state: "waiting" }), { timeout: 5000 });
      await second.emit(documents[3]!); const page = await awaitRevision(4);
      expect(page.nativeVersion.fileIdentity).toBe(initial.nativeVersion.fileIdentity);
      expect(page.records).toHaveLength(4);
      const events = page.records.map((entry: any) => entry.hook ?? entry.record.payload.event);
      expect(events.map((event: any) => event.document)).toEqual(documents);
      expect(new Set(events.map((event: any) => event.invocationId)).size).toBe(4);
      for (const event of events) {
        expect(event).toEqual({ protocol: "nexus.agent-hook/v1", invocationId: expect.any(String),
          binding: { agentId: binding.agentId, runtimeId: binding.sessionId, sessionId: binding.sessionId }, document: event.document });
      }
      expect(page.records[1].hook.document).toEqual(documents[1]); // actual chunk reconstruction
      const lens = JSON.parse(execFileSync(lensPython!, ["-I", "-B", "-c", project, lensSource!], {
        input: JSON.stringify({ page, binding }), encoding: "utf8", maxBuffer: 24 * 1024 * 1024, timeout: 15_000,
      }));
      expect(lens.events).toHaveLength(4);
      expect(lens.head).toEqual({ root_id: page.nativeVersion.fileIdentity, revision: 4 });
      for (const [index, row] of lens.events.entries()) {
        expect(row.role).toBe("evidence"); expect(row.id).toMatch(/^nexus-hook:v1:/);
        expect(row.evidence.label).toContain("Core storage and outcome not inferred");
        expect(row.evidence.entry).toEqual(page.records[index]);
        expect(JSON.parse(row.text.slice(row.text.indexOf("\n") + 1))).toEqual(events[index]);
      }
      await service.stop(); service = undefined; connection.close(); await second.stop();
    } finally {
      await service?.stop(); connection?.close();
      for (const child of children) if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL"); await new Promise<void>(resolve => child.once("close", () => resolve()));
      }
      await Promise.all(roots.map(path => rm(path, { recursive: true, force: true })));
      delete process.env.NEXUS_HOME;
    }
  }, 60_000);
});
