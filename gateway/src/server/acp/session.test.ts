// @vitest-environment node
import { expect, it } from "vitest";
import { parseSessionAcpState, projectSessionModels, QUEUE_MODEL_SWITCH } from "./session";

const binding = { agentId: "a", sessionId: "s" };
const state = { version: 1, binding: { agentId: "a", runtimeId: "s", sessionId: "s" }, backend: "acp", revision: 0, initialize: null, session: null, methods: [] };

it("accepts the additive current native-connection field as a string, null or absent", () => {
  expect(parseSessionAcpState({ ...state, nativeConnection: "b_0123456789abcdef0123456789abcdef" }, binding).nativeConnection).toBe("b_0123456789abcdef0123456789abcdef");
  expect(parseSessionAcpState({ ...state, nativeConnection: null }, binding).nativeConnection).toBeNull();
  expect(parseSessionAcpState(state, binding).nativeConnection).toBeUndefined();
  for (const nativeConnection of ["", 7, {}, "x".repeat(257)]) expect(() => parseSessionAcpState({ ...state, nativeConnection }, binding)).toThrow();
});

it("projects uniform effortAvailability, resolvedModelId, description and reportedActive.choiceId for headed Claude, Codex, Hermes and unavailable probes", () => {
  const claudeCatalog = {
    source: "claude.cli.initialize",
    effortAvailability: "available" as const,
    globalDefaultRisk: true,
    options: [
      {
        modelId: "default",
        name: "Default (recommended)",
        description: "Opus 4.6",
        resolvedModelId: "claude-opus-4-6",
        alias: true,
        efforts: ["low", "medium", "high", "xhigh", "max"],
        effortAvailability: "available" as const,
      },
      {
        modelId: "haiku",
        name: "Haiku 4.5",
        resolvedModelId: "claude-haiku-4-5-20251001",
        alias: true,
        efforts: [],
        effortAvailability: "unsupported" as const,
      },
    ],
  };
  const claudeReported = {
    kind: "configured" as const,
    modelId: "claude-opus-4-6",
    effort: "xhigh",
    choiceId: "default",
    source: "claude.statusline",
    observedAt: 1700000000000,
    nativeSessionId: "root-claude",
  };
  const claude = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "headed",
    nativeSessionId: "root-claude",
    methods: [QUEUE_MODEL_SWITCH],
    modelCatalog: claudeCatalog,
    reportedActive: claudeReported,
  }, binding));
  expect(claude.availability).toBe("available");
  expect(claude.effortAvailability).toBe("available");
  expect(claude.modelCatalog).toEqual(claudeCatalog);
  expect(claude.reportedActive).toEqual(claudeReported);

  const codex = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "headed",
    nativeSessionId: "thread-1",
    methods: [QUEUE_MODEL_SWITCH],
    modelCatalog: {
      source: "codex.appserver.model/list",
      effortAvailability: "available",
      options: [
        { modelId: "gpt-5", name: "GPT-5", efforts: ["low", "high"], effortAvailability: "available" },
        { modelId: "gpt-4o", name: "GPT-4o", efforts: [], effortAvailability: "unsupported" },
      ],
    },
  }, binding));
  expect(codex.availability).toBe("available");
  expect(codex.effortAvailability).toBe("available");
  expect(codex.modelCatalog?.options[1]?.effortAvailability).toBe("unsupported");

  const hermes = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "headed",
    nativeSessionId: "hermes-1",
    methods: [QUEUE_MODEL_SWITCH],
    modelCatalog: {
      source: "hermes.gateway.model_catalog",
      effortAvailability: "available",
      options: [
        { modelId: "custom-local/my-model", name: "my-model", efforts: [], effortAvailability: "unavailable" },
        { modelId: "openai/o3", name: "o3", efforts: ["low", "medium", "high"], effortAvailability: "available" },
      ],
    },
  }, binding));
  expect(hermes.availability).toBe("available");
  expect(hermes.effortAvailability).toBe("available");
  expect(hermes.modelCatalog?.options[0]).toMatchObject({ efforts: [], effortAvailability: "unavailable" });

  const claudeUnavailableCatalog = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "headed",
    nativeSessionId: "root-claude",
    methods: [],
    reason: "native_model_catalog_unavailable",
    modelCatalog: null,
    reportedActive: {
      kind: "configured",
      modelId: "claude-opus-4-6",
      effort: "high",
      source: "claude.statusline",
      observedAt: 1700000000001,
    },
  }, binding));
  expect(claudeUnavailableCatalog.availability).toBe("unavailable");
  expect(claudeUnavailableCatalog.effortAvailability).toBe("unavailable");
  expect(claudeUnavailableCatalog.reason).toBe("native_model_catalog_unavailable");
  expect(claudeUnavailableCatalog.reportedActive).toMatchObject({ modelId: "claude-opus-4-6", effort: "high" });

  const noEffortMetadata = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "headed",
    nativeSessionId: "root-claude",
    methods: [QUEUE_MODEL_SWITCH],
    modelCatalog: {
      source: "claude.cli.initialize",
      effortAvailability: "unavailable",
      effortReason: "native_effort_metadata_unavailable",
      options: [{ modelId: "default", name: "Default", efforts: [], effortAvailability: "unsupported" }],
    },
  }, binding));
  expect(noEffortMetadata.availability).toBe("available");
  expect(noEffortMetadata.effortAvailability).toBe("unavailable");
  expect(noEffortMetadata.modelCatalog?.effortReason).toBe("native_effort_metadata_unavailable");

  const unavailableEffortLevels = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "headed",
    nativeSessionId: "root-claude",
    methods: [QUEUE_MODEL_SWITCH],
    modelCatalog: {
      source: "claude.cli.initialize",
      effortAvailability: "unavailable",
      effortReason: "native_effort_levels_unavailable",
      options: [
        { modelId: "claude-custom-v2", name: "Custom Model v2", efforts: [], effortAvailability: "unavailable" },
        { modelId: "haiku", name: "Haiku 4.5", efforts: [], effortAvailability: "unsupported" },
      ],
    },
  }, binding));
  expect(unavailableEffortLevels.availability).toBe("available");
  expect(unavailableEffortLevels.effortAvailability).toBe("unavailable");
  expect(unavailableEffortLevels.modelCatalog?.effortReason).toBe("native_effort_levels_unavailable");
  expect(unavailableEffortLevels.modelCatalog?.options[0]).toMatchObject({ efforts: [], effortAvailability: "unavailable" });
  expect(unavailableEffortLevels.modelCatalog?.options[1]).toMatchObject({ efforts: [], effortAvailability: "unsupported" });
});

it("derives headless ACP effortAvailability from thought_level configOptions and rejects invalid metadata", () => {
  const withThoughtLevel = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "acp",
    session: {
      sessionId: "acp-1",
      configOptions: [
        { id: "model", category: "model", currentValue: "claude-opus-4-6", options: [] },
        { id: "thought_level", category: "thought_level", currentValue: "high", options: [] },
      ],
    },
  }, binding));
  expect(withThoughtLevel.availability).toBe("available");
  expect(withThoughtLevel.effortAvailability).toBe("available");

  const withoutThoughtLevel = projectSessionModels(parseSessionAcpState({
    ...state,
    backend: "acp",
    session: {
      sessionId: "acp-1",
      configOptions: [
        { id: "model", category: "model", currentValue: "claude-opus-4-6", options: [] },
      ],
    },
  }, binding));
  expect(withoutThoughtLevel.availability).toBe("available");
  expect(withoutThoughtLevel.effortAvailability).toBe("unavailable");

  expect(() => parseSessionAcpState({
    ...state,
    backend: "headed",
    modelCatalog: { source: "claude.cli.initialize", effortAvailability: "bogus", options: [] },
  }, binding)).toThrow();
  expect(() => parseSessionAcpState({
    ...state,
    backend: "headed",
    reportedActive: { kind: "configured", modelId: "m", source: "claude.statusline", observedAt: 1, choiceId: "" },
  }, binding)).toThrow();
});

it("prefers stored configured model over responseReported for claude.transcript and antigravity.transcript", () => {
  const binding = { agentId: "a1", runtimeId: "r1", sessionId: "r1" };
  const baseState = {
    version: 1 as const,
    binding,
    backend: "headed" as const,
    revision: 1,
    initialize: null,
    session: null,
    methods: [],
    nativeSessionId: "root-1",
    reportedActive: null,
  };
  const projected = projectSessionModels(parseSessionAcpState(baseState, binding), {
    report: {
      backend: "antigravity.transcript",
      observerActive: true,
      reportRevision: 2,
      configured: {
        status: "observed",
        capability: "supported",
        observation: {
          modelId: "gemini-4-neon",
          source: "antigravity.statusline",
          observedAt: 200,
          nativeSessionId: "root-1",
        },
      },
      turnSelected: { status: "unknown", capability: "unverified" },
      responseReported: {
        status: "observed",
        capability: "supported",
        observation: {
          modelId: "gemini-4-hydrogen-low",
          source: "antigravity.transcript.planner",
          observedAt: 201,
          nativeSessionId: "root-1",
        },
      },
    } as never,
  });
  expect(projected.reportedActive).toMatchObject({
    kind: "configured",
    modelId: "gemini-4-neon",
    source: "antigravity.statusline",
  });
});
