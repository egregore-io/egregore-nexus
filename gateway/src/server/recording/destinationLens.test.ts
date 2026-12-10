// @vitest-environment node
import { execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { describe, expect, it } from "vitest";
import { CoreProcessingDispositionKind, type PreparedProcessing } from "@shared/types";
import { prepareProcessing } from "../hooks/processingAdapter";
import type { ProcessingHandoff } from "../hooks/processingTypes";
import { createRecordingDestination } from "./destination";
import { RecorderProcess } from "./worker";

const recorderPython = process.env.NEXUS_DIRECT_RECORDER_TEST_PYTHON;
const lensPython = process.env.NEXUS_DIRECT_LENS_PYTHON;
const lensSource = process.env.NEXUS_DIRECT_LENS_SOURCE;

// An explicit in-process TS integration with isolated installed recorder and
// Lens projection children. This is not Core/HTTP deployment or live history
// qualification. All three opt-in paths are required; none is inferred.
const projectInLens = String.raw`
import importlib.abc, importlib.util, json, pathlib, sys
assert sys.flags.isolated == 1
class RefuseBackendImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pactree', 'nexus_pact_recorder'} or (fullname + '.').startswith('egregore.nexus.'):
            raise AssertionError('Lens projection must not import native storage or the SDK')
sys.meta_path.insert(0, RefuseBackendImports())
source = pathlib.Path(sys.argv[1])
assert source.is_absolute() and source.is_file()
spec = importlib.util.spec_from_file_location('qualified_gateway_recording', source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
request = json.load(sys.stdin)
result = module.project_history(request['page'], request['binding'])
assert not any(name.split('.')[0] in {'pactree', 'nexus_pact_recorder'} or (name + '.').startswith('egregore.nexus.') for name in sys.modules)
print(json.dumps(result, ensure_ascii=False, allow_nan=False, separators=(',', ':')))
`;

describe.skipIf(!recorderPython || !lensPython || !lensSource)(
  "installed direct recorder -> native read-only page -> isolated Lens projection", () => {
    it("preserves full small/chunked handoffs, original versus resolved evidence, and native commit order", async () => {
      for (const path of [recorderPython!, lensPython!, lensSource!]) expect(isAbsolute(path)).toBe(true);
      execFileSync(recorderPython!, ["-I", "-c", String.raw`
import importlib.util, pathlib, sys, nexus_pact_recorder
assert sys.flags.isolated == 1
assert pathlib.Path(nexus_pact_recorder.__file__).is_relative_to(sys.prefix)
assert (importlib.util.find_spec('egregore') is None or importlib.util.find_spec('egregore.nexus') is None)
`], { timeout: 30_000 });

      const root = await mkdtemp(join(tmpdir(), "nexus-direct-lens-"));
      const config = { python: recorderPython!, root, gatewayUrl: "http://127.0.0.1:43129" };
      const destination = { identity: "pact-lens-qualification", generation: "native-v1" };
      const binding = { gateway: config.gatewayUrl, agentId: "agent-fixture", sessionId: "session-fixture" };
      const runtimeBinding = { agentId: binding.agentId, runtimeId: "runtime-fixture", sessionId: binding.sessionId };
      let executor: Awaited<ReturnType<typeof createRecordingDestination>> | undefined;

      const handoff = (prepared: PreparedProcessing): ProcessingHandoff => ({
        protocol: "nexus.processing.handoff/v1", handoffId: `handoff-${prepared.invocationId}`,
        invocationId: prepared.invocationId, generation: prepared.generation, event: prepared.event,
        binding: prepared.binding, preparedDigest: prepared.preparedDigest, prepared,
        // Synthetic Core-owned disposition evidence, never a native PACT receipt.
        core: { kind: prepared.resolution.action === "reject_input" ? CoreProcessingDispositionKind.Rejected
          : prepared.event === "agent.output" ? CoreProcessingDispositionKind.Stored : CoreProcessingDispositionKind.NativeAccepted,
        receipt: { fixture: true, invocationId: prepared.invocationId, empty: "", nil: null } },
        destination,
      });
      const history = async () => {
        const reader = new RecorderProcess(config, true, { module: "pipeline_service" });
        try {
          return await reader.request("history", { binding, destination,
            query: { cursor: null, direction: "before", limit: 10 } }) as any;
        } finally { await reader.close(); }
      };
      const project = (page: unknown) => JSON.parse(execFileSync(lensPython!, ["-I", "-c", projectInLens, lensSource!], {
        input: JSON.stringify({ page, binding }), encoding: "utf8", maxBuffer: 16 * 1024 * 1024, timeout: 30_000,
      }));

      try {
        const request = { protocol: "nexus.processing/v1", requestId: "attempt", generation: "program-v1",
          event: "agent.output", binding: runtimeBinding };
        const small = handoff(await prepareProcessing({ ...request, invocationId: "small",
          document: { kind: "tool_call", data: { id: "tool-fixture", tool: "shell", title: "", input: { text: "你好 🪷" },
            output: null, image: { type: "image", url: "data:image/png;base64,AA==" },
            metadata: { empty: "", nil: null, flags: [true, false], parts: [] } } } }, null));
        const large = handoff(await prepareProcessing({ ...request, invocationId: "large",
          document: { kind: "text", data: { text: "x".repeat(300 * 1024) + "λ🪷", empty: "", nil: null } } }, null));
        expect(Buffer.byteLength(JSON.stringify(large))).toBeGreaterThan(600 * 1024);
        expect(Buffer.byteLength(JSON.stringify(large))).toBeLessThan(700 * 1024);
        const transformed = handoff(await prepareProcessing({ ...request, invocationId: "transformed",
          document: { kind: "thinking", data: { text: "原文 💭", empty: "", nil: null } } }, async incoming => ({
          protocol: incoming.protocol, requestId: incoming.requestId, invocationId: incoming.invocationId,
          generation: incoming.generation, result: { action: "replace",
            document: { ...incoming.document, data: { ...incoming.document.data, text: "resolved 🦀" } } },
        })));
        const rejected = handoff(await prepareProcessing({ ...request, event: "agent.input", invocationId: "rejected",
          document: { kind: "text", purpose: "prompt", data: { text: "", nil: null } } }, async incoming => ({
          protocol: incoming.protocol, requestId: incoming.requestId, invocationId: incoming.invocationId,
          generation: incoming.generation, result: { action: "reject_input", reason: "fixture-policy" },
        })));
        const payloads = [small, large, transformed, rejected];
        executor = await createRecordingDestination(config, destination);
        for (const payload of payloads) await executor.execute(payload, { signal: new AbortController().signal });
        await executor.close(); executor = undefined;

        const page = await history();
        expect(page.nativeVersion.revision).toBe(4);
        expect(page.records.map((entry: any) => entry.revision)).toEqual([1, 2, 3, 4]);
        expect(new Set(page.records.map((entry: any) => entry.transaction_id)).size).toBe(4);
        expect(new Set(page.records.map((entry: any) => entry.record.record_id)).size).toBe(4);
        expect(page.records[0].ordinal).toBe(0);
        expect(page.records[1].ordinal).toBeGreaterThan(0);
        expect(page.records[1].record.payload.encoding).toBe("json-text");
        expect(page.records[1].record.payload).not.toHaveProperty("handoff");
        expect(page.records[1].processing).toEqual(large);

        const projected = project(page);
        expect(projected.head).toEqual({ root_id: page.nativeVersion.fileIdentity, revision: 4 });
        expect(projected.events).toHaveLength(payloads.length);
        expect(new Set(projected.events.map((event: any) => event.id)).size).toBe(payloads.length);
        for (const [index, payload] of payloads.entries()) {
          const event = projected.events[index];
          expect(event.id).toMatch(/^nexus-processing:v1:/);
          expect(event.role).toBe("evidence");
          expect(event.messageId).toBeNull();
          expect(event.evidence.binding).toEqual(binding);
          expect(event.evidence.nativeVersion).toEqual(page.nativeVersion);
          expect(event.evidence.entry).toEqual(page.records[index]);
          const complete = event.evidence.entry.processing ?? event.evidence.entry.record.payload.handoff;
          expect(complete).toEqual(payload);
          expect(JSON.parse(event.text.slice(event.text.indexOf("\n") + 1))).toEqual(payload);
        }
        expect(transformed.prepared.originalDocument.data.text).toBe("原文 💭");
        expect(transformed.prepared.resolution.document.data.text).toBe("resolved 🦀");
        expect(rejected.core.kind).toBe("rejected");
        expect(rejected.prepared.resolution.document).toEqual(rejected.prepared.originalDocument);
        expect(await history()).toEqual(page);
        expect(project(page)).toEqual(projected);
      } finally {
        await executor?.close();
        await rm(root, { recursive: true, force: true });
      }
    }, 60_000);
  },
);
