import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execFileSync } from "node:child_process";
import { describe, expect, it } from "vitest";
import { CoreProcessingDispositionKind } from "@shared/types";
import { prepareProcessing } from "../hooks/processingAdapter";
import type { ProcessingHandoff } from "../hooks/processingTypes";
import { createRecordingDestination } from "./destination";
import { createDirectRecordingReader, type DirectRecordingReader } from "./directReader";

// Explicit installed-package qualification; missing native environment is a skip,
// never a claim that source imports exercised an isolated (-I) installed worker.
const python = process.env.NEXUS_DIRECT_RECORDER_TEST_PYTHON;
describe.skipIf(!python)("installed direct destination, native storage and readback", () => {
  it("records without SDK/Client, joins, reopens and retries without another native commit", async () => {
    execFileSync(python!, ["-I", "-c", "import importlib.util; assert (importlib.util.find_spec('egregore') is None or importlib.util.find_spec('egregore.nexus') is None)"]);
    const root = await mkdtemp(join(tmpdir(), "nexus-direct-native-"));
    const config = { python: python!, root, gatewayUrl: "http://127.0.0.1:43119" };
    const destination = { identity: "pact-native", generation: "qualified-test-v1" };
    const binding = { gateway: config.gatewayUrl, agentId: "agent-test", sessionId: "session-test" };
    const request = { protocol: "nexus.processing/v1" as const, requestId: "request-test",
      invocationId: "work-test", generation: "program-v1", event: "agent.output" as const,
      binding: { agentId: binding.agentId, runtimeId: "runtime-test", sessionId: binding.sessionId },
      document: { kind: "tool_call" as const, data: { id: "tool-test", tool: "shell", input: { text: "你好" }, output: "", nullable: null } } };
    const prepared = await prepareProcessing(request, null);
    const payload: ProcessingHandoff = { protocol: "nexus.processing.handoff/v1", handoffId: "handoff-test",
      invocationId: prepared.invocationId, generation: prepared.generation, event: prepared.event,
      binding: prepared.binding, preparedDigest: prepared.preparedDigest, prepared,
      core: { kind: CoreProcessingDispositionKind.Stored, receipt: { occurrence: "core-test" } }, destination };
    let executor: Awaited<ReturnType<typeof createRecordingDestination>> | undefined;
    let reader: DirectRecordingReader | undefined;
    const history = async () => {
      return await reader!.history(binding, { cursor: null, direction: "before", limit: 2 }) as any;
    };
    try {
      // Explicit test health provider. This is not a real P3/daemon health proof.
      reader = await createDirectRecordingReader(config, destination,
        exact => ({ binding: exact, state: "waiting", error: null }));
      expect(await reader.status(binding)).toEqual({ version: 1, mode: "direct", binding,
        destination, state: "waiting", error: null });
      executor = await createRecordingDestination(config, destination);
      await executor.execute(payload, { signal: new AbortController().signal });
      const first = await history();
      expect(first.nativeVersion.revision).toBe(1);
      expect(first.records[0].record.payload.handoff).toEqual(payload);
      await executor.close(); executor = undefined;
      executor = await createRecordingDestination(config, destination);
      await executor.execute(payload, { signal: new AbortController().signal });
      expect(await history()).toEqual(first);

      // A formerly >512KiB source is retained whole, not base64 or a preview.
      const largePrepared = await prepareProcessing({ ...request, requestId: "large", invocationId: "large",
        document: { kind: "text", data: { text: "λ".repeat(350000), empty: "", nil: null } } }, null);
      const large: ProcessingHandoff = { ...payload, handoffId: "large", invocationId: "large",
        prepared: largePrepared, preparedDigest: largePrepared.preparedDigest };
      await executor.execute(large, { signal: new AbortController().signal });
      const page = await history();
      expect(page.nativeVersion.revision).toBe(2);
      expect(page.records[1].processing).toEqual(large);
      expect(page.records[1].record.payload.encoding).toBe("json-text");
      expect(page.records[1].ordinal).toBeGreaterThan(0);
    } finally {
      await executor?.close();
      await reader?.close();
      await rm(root, { recursive: true, force: true });
    }
  }, 30000);
});
