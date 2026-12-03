import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import {
  parseProcessingRequest, prepareProcessing, processThenWrite, validateProcessingFinish,
  ProcessingAdapterError,
  validatePreparedProcessing,
} from "./processingAdapter";

function fixture(): any {
  return JSON.parse(readFileSync(resolve(dirname(fileURLToPath(import.meta.url)),
    "../../../../core/crates/nexus-contracts/fixtures/processing.v1.json"), "utf8"));
}

it("strictly revalidates durable preparation booleans, resolution, routing and digest", async () => {
  const prepared = await prepareProcessing(fixture(), null);
  expect(validatePreparedProcessing(prepared)).toEqual(prepared);
  for (const bad of [{ ...prepared, handlerApplied: 0 }, { ...prepared, preparedDigest: "0".repeat(64) },
    { ...prepared, resolution: { ...prepared.resolution, action: "unknown" } },
    { ...prepared, binding: { ...prepared.binding, agentId: 1 } }]) {
    expect(() => validatePreparedProcessing(bad)).toThrow(ProcessingAdapterError);
  }
});

function reply(request: any, result: unknown): any {
  return { protocol: request.protocol, requestId: request.requestId, invocationId: request.invocationId,
    generation: request.generation, result };
}

type ProducerDocument = { kind: string; data: Record<string, unknown> };
type ProducerFixture = {
  protocol: string;
  valid: { name: string; document: ProducerDocument; replacement?: ProducerDocument }[];
  invalidDocuments: ProducerDocument[];
  invalidReplacements: { original: ProducerDocument; replacement: ProducerDocument }[];
};

function producers(): ProducerFixture {
  return JSON.parse(readFileSync(resolve(dirname(fileURLToPath(import.meta.url)),
    "../../../../core/crates/nexus-contracts/fixtures/processing.producers.v1.json"), "utf8"));
}

describe("supported producer shapes", () => {
  it.each(producers().valid)("preserves $name and edits only its existing content", async (value) => {
    const req = fixture(); req.document = value.document;
    for (const handler of [null, async (event: any) => reply(event, { action: "continue" }),
      async (event: any) => reply(event, { action: "replace", document: value.document })]) {
      const prepared = await prepareProcessing(req, handler);
      expect(prepared.originalDocument).toEqual(value.document);
      expect(prepared.resolution.document).toEqual(value.document);
      expect(prepared.handlerApplied).toBe(handler !== null);
      expect(validatePreparedProcessing(prepared)).toEqual(prepared);
    }
    if (value.replacement) {
      const prepared = await prepareProcessing(req, async event => reply(event, { action: "replace", document: value.replacement }));
      expect(prepared.originalDocument).toEqual(value.document);
      expect(prepared.resolution.document).toEqual(value.replacement);
      expect(validatePreparedProcessing(prepared)).toEqual(prepared);
      const forged = { ...prepared, handlerApplied: false };
      expect(() => validatePreparedProcessing(forged)).toThrow(expect.objectContaining({ code: "invalid_result" }));
    }
    expect(req.document).toEqual(value.document);
  });

  it.each(producers().invalidDocuments)("rejects wrong present producer types %j", document => {
    const req = fixture(); req.document = document;
    expect(() => parseProcessingRequest(req)).toThrow(ProcessingAdapterError);
  });

  it("keeps Nexus binding tokens strict and producer metadata portable", () => {
    for (const bad of ["", " \n", "source\u007f"]) {
      for (const key of ["agentId", "runtimeId", "sessionId"]) {
        const req = fixture(); req.document = { kind: "tool_call", data: { id: "", tool: "" } };
        req.binding[key] = bad;
        expect(() => parseProcessingRequest(req)).toThrow(ProcessingAdapterError);
      }
    }
    for (const value of producers().valid) {
      const req = fixture(); req.document = structuredClone(value.document); req.document.data.unsafe = 9007199254740992;
      expect(() => parseProcessingRequest(req)).toThrow(ProcessingAdapterError);
    }
  });

  it.each(producers().invalidReplacements)("rejects producer field presence or metadata changes %j", async value => {
    const req = fixture(); req.document = value.original;
    parseProcessingRequest(req);
    await expect(prepareProcessing(req, async event => reply(event, { action: "replace", document: value.replacement })))
      .rejects.toMatchObject({ code: "invalid_result" });
  });
});

describe("direct local processing seam", () => {
  it("consumes the shared Rust fixture without losing empty text, null or image content", () => {
    expect(parseProcessingRequest(fixture())).toEqual(fixture());
  });

  it("passes the handler result to the writer, never the raw value", async () => {
    const calls: string[] = [];
    const req = fixture();
    const result = await processThenWrite(req, async (event) => {
      calls.push("process");
      const document = structuredClone(event.document);
      document.data.text = "processed:🦀";
      return reply(event, { action: "replace", document });
    }, async (prepared) => {
      calls.push("write");
      expect(prepared.resolution.document.data.text).toBe("processed:🦀");
      expect(prepared.originalDocument.data.text).toBe("");
      return "verified-by-destination";
    });
    expect(calls).toEqual(["process", "write"]);
    expect(result).toBe("verified-by-destination");
    expect(req).toEqual(fixture());
  });

  it("does not invoke the destination while the handler is still running", async () => {
    const req = fixture();
    let release!: (value: unknown) => void;
    const blocked = new Promise<unknown>((resolve) => { release = resolve; });
    let writes = 0;
    const run = processThenWrite(req, async () => blocked, async () => { writes++; });
    await Promise.resolve();
    expect(writes).toBe(0);
    release(reply(req, { action: "continue" }));
    await run;
    expect(writes).toBe(1);
  });

  it("uses the identity path with no handler, with no stream client or worker", async () => {
    const req = fixture();
    const prepared = await prepareProcessing(req, null);
    expect(prepared.handlerApplied).toBe(false);
    expect(prepared.resolution.document).toEqual(req.document);
    expect(prepared.originalDocument).toEqual(req.document);
    expect(prepared.preparedDigest).toMatch(/^[a-f0-9]{64}$/);
  });

  it.each([false, true])("preserves a valid 5-MiB event through preparation (handler=%s)", async (configured) => {
    const req = fixture(); req.document.data.text = "x".repeat(5 * 1024 * 1024);
    const prepared = await prepareProcessing(req, configured ? async (event) => reply(event, { action: "continue" }) : null);
    expect(prepared.originalDocument).toEqual(req.document);
    expect(prepared.resolution.document).toEqual(req.document);
    expect(Buffer.byteLength(JSON.stringify(prepared)) + 1).toBeLessThanOrEqual(2 * 8 * 1024 * 1024 + 64 * 1024);
  });

  it("admits the maximum request including UTF-8 newline and bounds the complete prepared frame", async () => {
    const req = fixture();
    req.document.data.text = "x".repeat(8 * 1024 * 1024 - Buffer.byteLength(JSON.stringify(req)) - 1);
    expect(Buffer.byteLength(JSON.stringify(req)) + 1).toBe(8 * 1024 * 1024);
    const prepared = await prepareProcessing(req, null);
    expect(prepared.resolution.document).toEqual(req.document);
    expect(Buffer.byteLength(JSON.stringify(prepared)) + 1).toBeLessThanOrEqual(2 * 8 * 1024 * 1024 + 64 * 1024);
    req.document.data.text += "x";
    expect(() => parseProcessingRequest(req)).toThrow();
  });

  it.each([9007199254740992, -9007199254740992, -0])("rejects nonportable numeric metadata %s before processing", async (value) => {
    const req = fixture(); req.document.data.number = value;
    let writes = 0;
    await expect(processThenWrite(req, null, async () => { writes++; })).rejects.toMatchObject({ code: "invalid_request" });
    expect(writes).toBe(0);
  });

  it("shares depth admission and portable numeric controls across the prepared representation", async () => {
    for (const value of [9007199254740991, -9007199254740991, 0, 0.125]) {
      const req = fixture(); req.document.data.number = value;
      expect((await prepareProcessing(req, null)).originalDocument.data.number).toBe(value);
    }
    const req = fixture();
    let nested: unknown = null;
    for (let i = 0; i < 61; i++) nested = [nested];
    req.document.data.nested = nested; // leaf at request depth 64, prepared depth 65
    expect((await prepareProcessing(req, null)).originalDocument).toEqual(req.document);
    req.document.data.nested = [nested];
    expect(() => parseProcessingRequest(req)).toThrow();
  });

  it("freezes caller and handler inputs across the async boundary", async () => {
    const req = fixture();
    let release!: () => void;
    const blocked = new Promise<void>((resolve) => { release = resolve; });
    const run = prepareProcessing(req, async (event) => {
      event.binding.agentId = "forged";
      event.document.data.text = "changed-in-place";
      await blocked;
      return reply(fixture(), { action: "continue" });
    });
    req.document.data.text = "later-caller-change";
    release();
    const prepared = await run;
    expect(prepared.binding.agentId).toBe("a_fixture");
    expect(prepared.resolution.document.data.text).toBe("");
  });

  it.each(["requestId", "invocationId", "generation", "protocol"])("rejects a wrong %s before writing", async (field) => {
    let writes = 0;
    await expect(processThenWrite(fixture(), async (event) => {
      const res = reply(event, { action: "continue" }); res[field] = "wrong"; return res;
    }, async () => { writes++; })).rejects.toBeDefined();
    expect(writes).toBe(0);
  });

  it.each([
    null, {}, { action: "drop" }, { action: "continue", receipt: { revision: 10 } },
    { action: "continue", binding: { agentId: "forged" } },
  ])("rejects malformed/privileged handler results %j with zero writes", async (result) => {
    let writes = 0;
    await expect(processThenWrite(fixture(), async (event) => reply(event, result),
      async () => { writes++; })).rejects.toMatchObject({ code: "invalid_result" });
    expect(writes).toBe(0);
  });

  it("does not expose user source or handler exception secrets", async () => {
    const req = fixture(); req.document.data.text = "secret-value";
    let writes = 0;
    await expect(processThenWrite(req, async () => { throw new Error("secret-value"); },
      async () => { writes++; })).rejects.toMatchObject({ message: "local processing unavailable", code: "unavailable", retryable: true });
    expect(writes).toBe(0);
  });

  it.each(["backpressure", "invalid_result", "identity_mismatch"] as const)("preserves trusted runner failure %s rather than retrying all failures", async (code) => {
    const failure = new ProcessingAdapterError(code);
    await expect(prepareProcessing(fixture(), async () => { throw failure; })).rejects.toBe(failure);
  });

  it("counts complete UTF-8 frames and never previews an oversized structured request", async () => {
    const req = fixture(); req.document.data.text = "🦀".repeat(2 * 1024 * 1024);
    let calls = 0;
    await expect(prepareProcessing(req, async () => { calls++; })).rejects.toMatchObject({ code: "invalid_request" });
    expect(calls).toBe(0);
  });

  it("does not label destination uncertainty as a handler failure or reinvoke it", async () => {
    let calls = 0;
    const uncertainty = new Error("destination-uncertain");
    await expect(processThenWrite(fixture(), async (event) => { calls++; return reply(event, { action: "continue" }); },
      async () => { throw uncertainty; })).rejects.toBe(uncertainty);
    expect(calls).toBe(1);
  });

  it.each(["kind", "purpose", "sourceMetadata"])("rejects immutable document change %s", async (field) => {
    await expect(prepareProcessing(fixture(), async (event) => {
      const document = structuredClone(event.document);
      if (field === "kind") document.kind = "thinking" as any;
      if (field === "purpose") document.purpose = "prompt" as any;
      if (field === "sourceMetadata") delete document.data.image;
      return reply(event, { action: "replace", document });
    })).rejects.toMatchObject({ code: "invalid_result" });
  });

  it("rejects an output drop but supports input rejection without injection", async () => {
    const reject = async (event: any) => reply(event, { action: "reject_input", reason: "blocked" });
    await expect(prepareProcessing(fixture(), reject)).rejects.toMatchObject({ code: "invalid_result" });
    const req = fixture(); req.event = "agent.input"; req.document.purpose = "initial_prompt";
    let writes = 0;
    await expect(processThenWrite(req, reject, async () => { writes++; })).rejects.toMatchObject({ code: "input_rejected", retryable: false });
    expect(writes).toBe(0);
  });

  it.each([
    { kind: "plan", data: { entries: [] } },
    { kind: "commands", data: { commands: [] } },
    { kind: "tool_call", data: { id: "tool1", tool: "read", status: "failed", output: "", input: {}, locations: null } },
    { kind: "thinking", data: { text: "", provenance: "observed" } },
    { kind: "turn_end", data: {} },
  ])("preserves full structured %j without preview conversion", async (document) => {
    const req = fixture(); req.document = document;
    expect((await prepareProcessing(req, null)).resolution.document).toEqual(document);
  });

  it.each(["id", "tool", "status"])("cannot forge tool %s", async (field) => {
    const req = fixture(); req.document = { kind: "tool_call", data: { id: "t1", tool: "read", status: "failed", output: "" } };
    await expect(prepareProcessing(req, async (event) => {
      const document = structuredClone(event.document); document.data[field] = "forged";
      return reply(event, { action: "replace", document });
    })).rejects.toMatchObject({ code: "invalid_result" });
  });

  it("does not invent missing tool output or rewrite command capabilities", async () => {
    for (const document of [{ kind: "tool_call", data: { id: "t1", tool: "read" } }, { kind: "commands", data: { commands: [] } }]) {
      const req = fixture(); req.document = document;
      await expect(prepareProcessing(req, async (event) => {
        const replacement = structuredClone(event.document);
        if (replacement.kind === "tool_call") replacement.data.output = "invented";
        else replacement.data.commands = [{ name: "forged" }];
        return reply(event, { action: "replace", document: replacement });
      })).rejects.toMatchObject({ code: "invalid_result" });
    }
  });

  it("digest binds source, final content, exact binding and generation, not IPC attempt", async () => {
    const first = await prepareProcessing(fixture(), null);
    const attempt = fixture(); attempt.requestId = "attempt_2";
    expect((await prepareProcessing(attempt, null)).preparedDigest).toBe(first.preparedDigest);
    for (const field of ["binding", "generation", "document"]) {
      const changed = fixture();
      if (field === "binding") changed.binding.sessionId = "s_other";
      if (field === "generation") changed.generation = "g_other";
      if (field === "document") changed.document.data.text = "other";
      expect((await prepareProcessing(changed, null)).preparedDigest).not.toBe(first.preparedDigest);
    }
  });

  it("validates finish against prepared identity without calling the handler again", async () => {
    let calls = 0;
    const prepared = await prepareProcessing(fixture(), async (event) => { calls++; return reply(event, { action: "continue" }); });
    const finish = { protocol: "nexus.processing/v1", requestId: "finish_1", invocationId: prepared.invocationId,
      generation: prepared.generation, binding: prepared.binding, preparedDigest: prepared.preparedDigest,
      core: { kind: "stored", receipt: { workId: prepared.invocationId } } };
    expect(validateProcessingFinish(prepared, finish)).toEqual(finish);
    for (const changed of [
      { ...finish, preparedDigest: "0".repeat(64) },
      { ...finish, binding: { ...finish.binding, sessionId: "s_other" } },
      { ...finish, core: { kind: "native_accepted", receipt: { accepted: true } } },
      { ...finish, core: { kind: "stored", receipt: {} } },
    ]) expect(() => validateProcessingFinish(prepared, changed)).toThrow();
    expect(calls).toBe(1);
  });

  it.each(["unknown", "nullPurpose", "badText", "badInput", "booleanId"])("rejects malformed source %s before invoking the handler", async (caseName) => {
    const req = fixture();
    if (caseName === "unknown") req.binding.admin = true;
    if (caseName === "nullPurpose") req.document.purpose = null;
    if (caseName === "badText") req.document.data.text = null;
    if (caseName === "badInput") req.event = "agent.input";
    if (caseName === "booleanId") req.requestId = true;
    let calls = 0;
    await expect(prepareProcessing(req, async () => { calls++; })).rejects.toMatchObject({ code: "invalid_request" });
    expect(calls).toBe(0);
  });
});
