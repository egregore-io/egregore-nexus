// @vitest-environment node
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { CoreProcessingDispositionKind, type PreparedProcessing } from "@shared/types";
import { prepareProcessing } from "../hooks/processingAdapter";
import type { ProcessingHandoff } from "../hooks/processingTypes";
import { createRecordingDestination } from "./destination";
import { RecorderProcess } from "./worker";

const python = process.env.NEXUS_DIRECT_RECORDER_TEST_PYTHON;
const lensPython = process.env.NEXUS_DIRECT_LENS_PYTHON;
const lensSource = process.env.NEXUS_DIRECT_LENS_SOURCE;
const fixtureSha = "27502f6f928576ff226be0c7b807237daaf01a7cc0e96297ce68a7350f034c33";
type Document = { kind: string; data: Record<string, unknown> };
type Fixtures = { protocol: string; valid: { name: string; document: Document; replacement?: Document }[];
  invalidDocuments: Document[]; invalidReplacements: { original: Document; replacement: Document }[] };
const binding = { gateway: "http://127.0.0.1:43217", agentId: "producer-agent", sessionId: "producer-session" };
const destination = { identity: "producer-recording", generation: "producer-v1" };

const projectScript = String.raw`
import importlib.abc, importlib.util, json, sys
assert sys.flags.isolated == 1
class NoStorage(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pactree', 'nexus_pact_recorder'} or (fullname + '.').startswith('egregore.nexus.'):
            raise AssertionError('projection must not import storage or SDK')
sys.meta_path.insert(0, NoStorage())
spec = importlib.util.spec_from_file_location('producer_projection', sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
request = json.load(sys.stdin)
print(json.dumps(module.project_history(request['page'], request['binding']), ensure_ascii=False, allow_nan=False))
`;

async function fixtures(): Promise<Fixtures> {
  const bytes = await readFile(new URL("../../../../core/crates/nexus-contracts/fixtures/processing.producers.v1.json", import.meta.url));
  expect(createHash("sha256").update(bytes).digest("hex")).toBe(fixtureSha);
  const value = JSON.parse(bytes.toString()) as Fixtures;
  expect([value.valid.length, value.valid.filter(item => item.replacement).length,
    value.invalidDocuments.length, value.invalidReplacements.length]).toEqual([13, 5, 10, 19]);
  return value;
}

async function handoff(id: string, document: Document, replacement?: Document): Promise<ProcessingHandoff> {
  const prepared = await prepareProcessing({ protocol: "nexus.processing/v1", requestId: id,
    invocationId: id, generation: "program-v1", event: "agent.output",
    binding: { agentId: binding.agentId, runtimeId: "producer-runtime", sessionId: binding.sessionId }, document },
  replacement ? async request => ({ protocol: request.protocol, requestId: request.requestId,
    invocationId: request.invocationId, generation: request.generation,
    result: { action: "replace", document: replacement } }) : null);
  return wrap(prepared);
}
function wrap(prepared: PreparedProcessing): ProcessingHandoff {
  return { protocol: "nexus.processing.handoff/v1", handoffId: `handoff-${prepared.invocationId}`,
    invocationId: prepared.invocationId, generation: prepared.generation, event: prepared.event,
    binding: prepared.binding, preparedDigest: prepared.preparedDigest, prepared,
    // Synthetic Core disposition, not an attached Core or a native receipt.
    core: { kind: CoreProcessingDispositionKind.Stored, receipt: { fixture: true } }, destination };
}
function project(page: unknown): any {
  return JSON.parse(execFileSync(lensPython!, ["-I", "-B", "-c", projectScript, lensSource!], {
    input: JSON.stringify({ page, binding }), encoding: "utf8", maxBuffer: 16 * 1024 * 1024, timeout: 15_000,
    stdio: ["pipe", "pipe", "pipe"],
  }));
}
async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try { return await Promise.race([promise, new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("owned fixture shutdown timed out")), 10_000);
  })]); } finally { clearTimeout(timer); }
}

describe.skipIf(!python || !lensPython || !lensSource)("installed direct producer compatibility", () => {
  it("preserves all producer forms and replacements through native commit/reopen/retry and Lens", async () => {
    const fixture = await fixtures();
    execFileSync(python!, ["-I", "-c", "import importlib.util,pathlib,sys,nexus_pact_recorder; assert pathlib.Path(nexus_pact_recorder.__file__).is_relative_to(sys.prefix); assert (importlib.util.find_spec('egregore') is None or importlib.util.find_spec('egregore.nexus') is None)"], { timeout: 10_000 });
    const root = await mkdtemp(join(tmpdir(), "nexus-producer-roundtrip-"));
    const config = { python: python!, root, gatewayUrl: binding.gateway };
    let executor: Awaited<ReturnType<typeof createRecordingDestination>> | undefined;
    const readers = new Set<RecorderProcess>();
    let failure: unknown;
    try {
      const payloads: ProcessingHandoff[] = [];
      for (const item of fixture.valid) {
        payloads.push(await handoff(item.name, item.document));
        if (item.replacement) payloads.push(await handoff(`${item.name}-replaced`, item.document, item.replacement));
      }
      // Exercise chunked Plan (both representations), partial ToolCall and TurnEnd,
      // retaining metadata unchanged rather than widening native format/thresholds.
      for (const name of ["plan-text", "plan-both", "tool-empty-output", "turn-failure"]) {
        const item = fixture.valid.find(value => value.name === name)!;
        const document = structuredClone(item.document);
        document.data.largeMetadata = "λ🦀".repeat(40_000);
        const replacement = item.replacement ? structuredClone(item.replacement) : undefined;
        if (replacement) replacement.data.largeMetadata = document.data.largeMetadata;
        payloads.push(await handoff(`${name}-chunked`, document, replacement));
      }
      executor = await createRecordingDestination(config, destination, { maxChildren: 1 });
      for (const payload of payloads) await executor.execute(payload, { signal: new AbortController().signal });
      await executor.close(); executor = undefined;
      executor = await createRecordingDestination(config, destination, { maxChildren: 1 });
      for (const payload of payloads) await executor.execute(payload, { signal: new AbortController().signal });
      await executor.close(); executor = undefined;

      const reader = new RecorderProcess(config, true, { module: "pipeline_service" }); readers.add(reader);
      const page = await reader.request("history", { binding, destination,
        query: { cursor: null, direction: "before", limit: 100 } }) as any;
      await reader.close(); readers.delete(reader);
      expect(page.nativeVersion.revision).toBe(payloads.length);
      expect(page.records).toHaveLength(payloads.length);
      expect(new Set(page.records.map((row: any) => row.transaction_id)).size).toBe(payloads.length);
      const projected = project(page);
      expect(projected.events).toHaveLength(payloads.length);
      for (const [index, payload] of payloads.entries()) {
        const entry = page.records[index];
        expect(entry.revision).toBe(index + 1);
        expect(entry.processing ?? entry.record.payload.handoff).toEqual(payload);
        expect(entry.record.payload.encoding).toBe(index < 18 ? undefined : "json-text");
        const row = projected.events[index];
        expect(row.evidence.entry).toEqual(entry);
        expect(JSON.parse(row.text.slice(row.text.indexOf("\n") + 1))).toEqual(payload);
        expect(row.role).toBe("evidence"); expect(row.tool).toBeNull();
        expect(row).not.toHaveProperty("turnActive"); expect(row).not.toHaveProperty("queue");
      }
    } catch (error) { failure = error; }
    const cleanup = await bounded(Promise.allSettled([
      Promise.resolve().then(() => executor?.close()), ...[...readers].map(reader => reader.terminate()),
    ])).catch(error => [{ status: "rejected" as const, reason: error }]);
    const errors = cleanup.flatMap(result => result.status === "rejected" ? [result.reason] : []);
    if (errors.length) throw new AggregateError([...(failure ? [failure] : []), ...errors], `fixture retained at ${root}`);
    await rm(root, { recursive: true, force: true });
    if (failure) throw failure;
  }, 120_000);

  it("rejects invalid producer and metadata/presence variants with no native advancement or Lens projection", async () => {
    const fixture = await fixtures();
    const root = await mkdtemp(join(tmpdir(), "nexus-producer-refusal-"));
    const config = { python: python!, root, gatewayUrl: binding.gateway };
    const owned = new Set<RecorderProcess>();
    let failure: unknown;
    try {
      const baseline = await handoff("baseline", { kind: "text", data: { text: "baseline" } });
      const start = async () => {
        const worker = new RecorderProcess(config, false, { module: "pipeline_service" }); owned.add(worker);
        await worker.request("open", { binding, destination }); return worker;
      };
      let worker = await start();
      await worker.request("process", { handoff: baseline });
      const initial = await worker.request("status") as any;
      expect(initial.receipt.version.revision).toBe("1");
      expect(initial.receipt.checkpoint).toBeNull();
      const page = await worker.request("history", { query: { cursor: null, direction: "before", limit: 1 } }) as any;
      await worker.close(); owned.delete(worker);
      const invalid: ProcessingHandoff[] = [];
      for (const [index, document] of fixture.invalidDocuments.entries()) {
        const value = await handoff(`invalid-document-${index}`, { kind: "text", data: { text: "baseline" } });
        value.prepared.originalDocument = structuredClone(document) as any;
        value.prepared.resolution.document = structuredClone(document) as any;
        invalid.push(value);
      }
      for (const [index, variant] of fixture.invalidReplacements.entries()) {
        const value = await handoff(`negative-${index}`, variant.original);
        value.prepared.handlerApplied = true;
        value.prepared.resolution.document = structuredClone(variant.replacement) as any;
        invalid.push(value);
      }
      for (const value of invalid) {
        // Bypass TS admission deliberately to exercise the installed Python gate.
        worker = await start();
        await expect(worker.request("process", { handoff: value })).rejects.toMatchObject({ code: "invalid_request" });
        const status = await worker.request("status") as any;
        expect(status.receipt).toEqual(initial.receipt);
        expect(status.state).toBe("error");
        expect(await worker.request("history", { query: { cursor: null, direction: "before", limit: 1 } })).toEqual(page);
        await worker.close(); owned.delete(worker);
        const tampered = structuredClone(page);
        tampered.records[0].record.payload.handoff = value;
        expect(() => project(tampered)).toThrow();
      }
    } catch (error) { failure = error; }
    const cleanup = await bounded(Promise.allSettled([...owned].map(worker => worker.terminate())))
      .catch(error => [{ status: "rejected" as const, reason: error }]);
    const errors = cleanup.flatMap(result => result.status === "rejected" ? [result.reason] : []);
    if (errors.length) throw new AggregateError([...(failure ? [failure] : []), ...errors], `fixture retained at ${root}`);
    await rm(root, { recursive: true, force: true });
    if (failure) throw failure;
  }, 120_000);
});
