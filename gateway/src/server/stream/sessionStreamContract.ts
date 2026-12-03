import { AgentUpdateKind } from "@shared/types";

/** Public discovery for the exact, non-waking retained Nexus SSE profile. */
export const canonicalSessionEventsCapability = {
  version: 1,
  path: "/api/v1/agent-sessions/{sessionId}/events",
  transport: "sse",
  view: "nexus",
  replay: "retained-current-boot",
  exactBindingRequired: true,
  wakesAgent: false,
  progress: "client-confirmed",
  serverAck: false,
  childLanes: false,
} as const;

const string = { type: "string", minLength: 1 };
const cursor = { ...string, description: "Opaque current-boot source cursor. Do not convert it to another lane's sequence." };
const object = (properties: Record<string, unknown>, required = Object.keys(properties)) => ({
  type: "object", properties, required,
});

const source = object({
  type: { const: "CUSTOM" },
  name: { const: "nexus.recording.source" },
  value: object({
    version: { const: 1 }, mode: { const: "retained-agent" }, sessionId: string, daemonBootId: string,
  }),
});

// The native event vocabulary remains Rust-owned; use its generated runtime enum.
const event = object({
  cursor, epoch: string,
  event: object({
    type: { const: "agent.update" }, sessionId: string,
    kind: { type: "string", enum: Object.values(AgentUpdateKind) },
    data: {
      ...object({ streamEventId: { type: "integer", minimum: 1, maximum: Number.MAX_SAFE_INTEGER } }),
      additionalProperties: true,
      description: "Canonical kind-specific fields are preserved, including structured tool input and empty output.",
    },
  }),
});
const gap = object({ cursor, epoch: string, event: object({ type: { const: "resync" }, reason: string }) });
const streamError = object({ type: { const: "stream.error" }, message: { type: "string" } });
const errorBody = object({ error: object({ code: { type: ["string", "integer"] }, message: { type: "string" } }) });
const errorResponse = (description: string) => ({
  description, content: { "application/json": { schema: errorBody } },
});

export const sessionStreamSecuritySchemes = {
  bearerAuth: { type: "http", scheme: "bearer" },
  gatewaySession: { type: "apiKey", in: "cookie", name: "nexus_human" },
} as const;

/** Documents the SDK's selected profile; legacy fanout/AG-UI/terminal queries remain available. */
export const canonicalSessionEventsOperation = {
  operationId: "agent_session_events",
  description: "Exact read-only canonical retained SSE. This profile never warms an agent. "
    + "Replay is bounded/current-boot, not durable history. Source proof precedes activity; a gap may precede proof. "
    + "Each data message is one schema item, not a finalized turn. Heartbeat comments carry no data. "
    + "The client confirms consumed progress locally; there is no server stream-ack operation.",
  security: [{ bearerAuth: [] }, { gatewaySession: [] }],
  parameters: [
    { name: "sessionId", in: "path", required: true, schema: string },
    { name: "agentId", in: "query", required: true, schema: string },
    { name: "expectedSessionId", in: "query", required: true, schema: string,
      description: "Must equal the path sessionId. The agent/session pair must be authorized and materialized." },
    { name: "view", in: "query", required: true, schema: { const: "nexus" } },
    { name: "replay", in: "query", required: true, schema: { const: "retained" } },
    { name: "after", in: "query", required: false, schema: cursor,
      description: "Resume strictly after the confirmed anchor. Missing anchor/boot change is an explicit resync, not tail adoption." },
  ],
  responses: {
    200: {
      description: "SSE source, canonical activity, gap or stream error. EOF is not agent completion.",
      headers: {
        "x-nexus-agent-id": { schema: string, description: "Verified agent binding; must match the requested agentId." },
        "x-nexus-session-id": { schema: string, description: "Verified session binding; must match the requested sessionId." },
      },
      content: { "text/event-stream": { schema: { oneOf: [source, event, gap, streamError] } } },
    },
    400: errorResponse("Invalid or conflicting exact binding/replay parameters"),
    401: errorResponse("Missing or expired authentication"),
    403: errorResponse("Caller cannot observe this exact session"),
    404: errorResponse("Exact agent/session is not materialized; never automatically revived"),
    503: errorResponse("Canonical session projection unavailable"),
  },
};
