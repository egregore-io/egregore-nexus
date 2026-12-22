import { existsSync, readFileSync } from "node:fs";
import { basename, dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { AgentUpdateKind } from "@shared/types";
import { agentHookRequest } from "../hooks/agentEventHook";
import { parseProcessingRequest, prepareProcessing, ProcessingAdapterError } from "../hooks/processingAdapter";
import { ALLOWED_EVENT_KINDS, RECORDING_EVENT_KINDS, RECORDING_EVENT_KIND_SPECS } from "./eventKinds";

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "../../../..");
const CANONICAL_CONTRACT_PATH = resolve(
  REPO_ROOT,
  "core/crates/nexus-contracts/contracts/recording_event_kinds.json",
);
const PYTHON_SDK_CONTRACT_PATH = resolve(
  REPO_ROOT,
  "sdk/python/src/egregore/nexus/hooks/recording_event_kinds.json",
);
const recorderRoot = process.env.PACT_RECORDER_ROOT;
const recorder = resolve(recorderRoot || REPO_ROOT, "integrations/pact-recorder");
const PACT_RECORDER_CONTRACT_PATH = resolve(
  recorder, "src/nexus_pact_recorder", basename(CANONICAL_CONTRACT_PATH),
);

interface ContractFile {
  schema: string;
  version: number;
  kinds: Record<string, {
    shape: string;
    editableFields: string[];
    allowedInInput: boolean;
    readonly: boolean;
  }>;
  samples: Record<string, { kind: string; data: Record<string, unknown> }>;
}

describe("shared recording event-kind contract", () => {
  const canonicalBytes = readFileSync(CANONICAL_CONTRACT_PATH);
  const contract = JSON.parse(canonicalBytes.toString("utf8")) as ContractFile;

  it("keeps canonical JSON byte-for-byte identical across Rust contracts and Python SDK", () => {
    expect(contract.schema).toBe("nexus.recording.event-kinds/v1");
    expect(contract.version).toBe(1);
    expect(readFileSync(PYTHON_SDK_CONTRACT_PATH).equals(canonicalBytes)).toBe(true);
  });

  it.skipIf(!recorderRoot && !existsSync(recorder))("checks the optional recorder checkout against the canonical contract", () => {
    expect(readFileSync(PACT_RECORDER_CONTRACT_PATH).equals(canonicalBytes)).toBe(true);
  });

  it("matches AgentUpdateKind, ALLOWED_EVENT_KINDS, and Gateway specs 1:1", () => {
    const contractKinds = Object.keys(contract.kinds).sort();
    const sampleKinds = Object.keys(contract.samples).sort();
    const enumKinds = Object.values(AgentUpdateKind).sort();
    const registryKinds = [...RECORDING_EVENT_KINDS].sort();
    const allowedKinds = [...ALLOWED_EVENT_KINDS].sort();

    expect(sampleKinds).toEqual(contractKinds);
    expect(enumKinds).toEqual(contractKinds);
    expect(registryKinds).toEqual(contractKinds);
    expect(allowedKinds).toEqual(contractKinds);

    for (const kind of contractKinds) {
      const spec = RECORDING_EVENT_KIND_SPECS[kind as AgentUpdateKind];
      expect(spec).toEqual(contract.kinds[kind]);
    }
  });

  it("accepts every canonical sample through parseProcessingRequest and agentHookRequest", async () => {
    const binding = { agentId: "a_contract", runtimeId: "r_contract", sessionId: "s_contract" };

    for (const [kind, sample] of Object.entries(contract.samples)) {
      expect(sample.kind).toBe(kind);
      const processingReq = {
        protocol: "nexus.processing/v1",
        requestId: `req_${kind}`,
        invocationId: `inv_${kind}`,
        generation: "gen_contract",
        event: "agent.output",
        binding,
        document: sample,
      };
      expect(parseProcessingRequest(processingReq).document.kind).toBe(kind);

      const hookEvent = {
        protocol: "nexus.agent-hook/v1",
        invocationId: `hook_${kind}`,
        binding,
        document: sample,
      };
      expect(agentHookRequest(hookEvent, "gen_contract").document.kind).toBe(kind);

      // Passthrough preparation succeeds for every contract kind.
      const prepared = await prepareProcessing(processingReq, null);
      expect(prepared.originalDocument.kind).toBe(kind);

      // Mutating an undeclared field is always rejected (including readonly kinds).
      const mutated = structuredClone(sample);
      mutated.data.undeclaredContractField = "bad";
      await expect(
        prepareProcessing(processingReq, async req => ({
          protocol: req.protocol,
          requestId: req.requestId,
          invocationId: req.invocationId,
          generation: req.generation,
          result: { action: "replace", document: mutated },
        })),
      ).rejects.toThrow(ProcessingAdapterError);
    }
  });

  it("rejects unregistered event kinds in ALLOWED_EVENT_KINDS, parseProcessingRequest, and agentHookRequest", () => {
    const unknown = "unregistered_future_kind";
    expect(ALLOWED_EVENT_KINDS.has(unknown)).toBe(false);

    const binding = { agentId: "a_contract", runtimeId: "r_contract", sessionId: "s_contract" };
    expect(() =>
      parseProcessingRequest({
        protocol: "nexus.processing/v1",
        requestId: "req_bad",
        invocationId: "inv_bad",
        generation: "gen_contract",
        event: "agent.output",
        binding,
        document: { kind: unknown, data: {} },
      }),
    ).toThrow(ProcessingAdapterError);

    expect(() =>
      agentHookRequest(
        {
          protocol: "nexus.agent-hook/v1",
          invocationId: "hook_bad",
          binding,
          document: { kind: unknown, data: {} },
        },
        "gen_contract",
      ),
    ).toThrow(ProcessingAdapterError);
  });
});
