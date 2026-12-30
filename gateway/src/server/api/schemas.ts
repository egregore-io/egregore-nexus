// Zod request schemas for the public HTTP API. Built to be CONSISTENT with the
// generated contract DTOs (`@shared/types` / `contracts.gen.ts`) — they validate
// the untrusted external body/params and parse them into exactly the shape the
// matching daemon command expects. They are validators only: no business logic.
//
// `z.infer<typeof X>` is structurally assignable to the contract DTO; the handler
// layer asserts that with a `satisfies`-style cast at the call site so a drift
// between a schema and its contract DTO is a compile error.
import { z } from "zod";

import {
  StatusState,
  ChannelOp,
  Tier,
  Kind,
  AgentAccessRole,
  AutoReplyMode,
  LaunchGrantEffect,
  RecoveryDesired,
  RecoveryStatus,
} from "@shared/types";
import { EMPTY_MESSAGE_BODY, hasMessageBody, isClientMessageId } from "@server/messagePost/validate";

// ── enums (mirror the contract string enums) ──────────────────────────────────
const harnessSchema = z
  .string()
  .regex(/^[a-z][a-z0-9_-]{0,63}$/, "invalid harness id");
const statusStateSchema = z.nativeEnum(StatusState);
const channelOpSchema = z.nativeEnum(ChannelOp);
const tierSchema = z.nativeEnum(Tier);
const kindSchema = z.nativeEnum(Kind);
const agentAccessRoleSchema = z.nativeEnum(AgentAccessRole);

// ── SendTarget (internally-tagged union on `verb`) ────────────────────────────
export const sendTargetSchema = z
  .discriminatedUnion("verb", [
    z.object({
      verb: z.literal("dm"),
      name: z.string().min(1).optional(),
      agentId: z.string().min(1).optional(),
    }),
    z.object({ verb: z.literal("post"), thread: z.string().min(1) }),
    z.object({ verb: z.literal("publish"), topic: z.string().min(1) }),
    z.object({ verb: z.literal("reply"), messageId: z.string().min(1).optional() }),
  ])
  .superRefine((target, context) => {
    if (target.verb === "dm" && !target.name && !target.agentId) {
      context.addIssue({
        code: z.ZodIssueCode.custom,
        message: "dm target requires name or agentId",
      });
    }
  });

/** An SDK route: exact kind, ID and computer. Translated once in the Gateway, never by name. */
export const routeTargetSchema = z.object({
  verb: z.literal("route"),
  kind: z.enum(["person", "agent", "thread", "group", "topic"]),
  id: z.string().min(1).max(256),
  nodeId: z.string().uuid().optional(),
}).strict();

// ── writes / ops (POST/DELETE bodies -> daemon command params) ────────────────

/** POST /notify → notify */
export const notifySchema = z.object({
  source: z.string().min(1),
  topic: z.string().min(1).optional(),
  // Opaque producer payload (contract: `any`). Required field, any JSON value.
  payload: z.unknown(),
});

/** POST /notifications → one explicitly targeted notification. */
export const notifyTargetSchema = z.discriminatedUnion("kind", [
  z.object({ kind: z.literal("auto"), value: z.string().min(1) }),
  z.object({ kind: z.literal("agent"), agentId: z.string().min(1) }),
  z.object({ kind: z.literal("name"), name: z.string().min(1) }),
  z.object({ kind: z.literal("group"), group: z.string().min(1) }),
  z.object({ kind: z.literal("thread"), thread: z.string().min(1) }),
]);

export const notifySendSchema = z.object({
  target: notifyTargetSchema,
  source: z.string().min(1).optional(),
  body: z.string().refine(hasMessageBody, EMPTY_MESSAGE_BODY),
  idempotencyKey: z.string().min(1).optional(),
});

const RELAY_THREAD_RE = /^[TD]-[1-9][0-9]*\/TH-[1-9][0-9]*$/;

/** Relay provenance metadata sent on Action Board comment DMs (`T-1734` / `T-1732`). */
export const messageRelayMetadataSchema = z
  .object({
    source: z.literal("action-board"),
    thread: z.string().min(1).max(64).regex(RELAY_THREAD_RE, "invalid relay thread ref"),
    author: z
      .string()
      .min(1)
      .max(256)
      .refine((v) => v.trim().length > 0, "relay author must not be blank"),
  })
  .strict();

/** Optional voice-dictation context attached by Lens voice send (`T-1734`). */
export const messageVoiceContextSchema = z
  .object({
    before: z.string().max(1024).default(""),
    selection: z.string().max(1024).default(""),
    after: z.string().max(1024).default(""),
    cue: z.literal("sorry").default("sorry"),
  })
  .strict();

/** Allowed caller-supplied metadata on `POST /messages` (strictly excludes daemon-owned keys). */
export const sendMetadataSchema = z
  .object({
    relay: messageRelayMetadataSchema.optional(),
    origin: z.literal("voice").optional(),
    voiceContext: messageVoiceContextSchema.optional(),
  })
  .strict()
  .superRefine((val, ctx) => {
    const hasOrigin = val.origin !== undefined;
    const hasVoiceContext = val.voiceContext !== undefined;
    if (hasOrigin !== hasVoiceContext) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "metadata.origin and metadata.voiceContext must be provided together",
      });
    }
    if (val.relay === undefined && !hasOrigin) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: "metadata must include relay or voice fields",
      });
    }
  });

/** How many messages one reply can answer, as in Nexus (`MAX_ANSWERED_MESSAGES`). */
const MAX_ANSWERED_MESSAGES = 1024;

/** POST /messages → send */
export const sendSchema = z.object({
  to: sendTargetSchema,
  summary: z.string().optional(),
  body: z.string().refine(hasMessageBody, EMPTY_MESSAGE_BODY),
  mention: z.array(z.string()).optional(),
  metadata: sendMetadataSchema.optional(),
  idempotencyKey: z.string().min(1).optional(),
  clientMessageId: z.string().refine(isClientMessageId, "invalid clientMessageId").optional(),
  autoReply: z.boolean().optional(),
  expectedThreadId: z.string().min(1).optional(),
  /** The messages this one answers; Nexus keeps those of the same conversation. Of too many, the
   * newest count: the reply itself is never refused for it. */
  answers: z.array(z.string().min(1)).transform((ids) => ids.slice(-MAX_ANSWERED_MESSAGES)).optional(),
  /** Given out by Nexus; shows it which plugin the message comes from. */
  originProof: z.string().min(1).max(100).optional(),
});

/** POST /messages to a route: the same request with the route as its target. */
export const routeSendSchema = sendSchema.extend({ to: routeTargetSchema });

/** PATCH /{entity}/:id/metadata -> metadata.set. */
export const metadataSchema = z.object({
  metadata: z.unknown(),
  expectedRevision: z.number().int().nonnegative().optional(),
  expected_revision: z.number().int().nonnegative().optional(),
  replace: z.boolean().optional(),
});

const LAUNCH_MCP_SERVER_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const LAUNCH_SKILL_NAME_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const LAUNCH_HUB_GRANT_TARGET_RE = /^(\*|[A-Za-z0-9_-]{1,64}(\/[A-Za-z0-9_-]{1,64})?)$/;
const MAX_LAUNCH_SETTINGS_BYTES = 64 * 1024;
const MAX_LAUNCH_SETTINGS_DEPTH = 64;
const MAX_LAUNCH_SKILL_BYTES = 64 * 1024;
const MAX_LAUNCH_INSTRUCTIONS_BYTES = 64 * 1024;
const LAUNCH_INSTRUCTIONS_SHA_RE = /^[0-9a-fA-F]{1,64}$/;
const NO_CONTROL_CHARS_RE = /^[^\u0000-\u001f\u007f-\u009f]+$/;

function hasNoNulAndBoundedDepth(val: unknown, depth: number): boolean {
  if (depth > MAX_LAUNCH_SETTINGS_DEPTH) return false;
  if (Array.isArray(val)) {
    return val.every((item) => hasNoNulAndBoundedDepth(item, depth + 1));
  }
  if (val && typeof val === "object") {
    for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
      if (k.includes("\0") || !hasNoNulAndBoundedDepth(v, depth + 1)) return false;
    }
  }
  return true;
}

function validStringMap(map: Record<string, string>): boolean {
  for (const [k, v] of Object.entries(map)) {
    if (!k.trim() || k.includes("\0") || v.includes("\0")) return false;
  }
  return true;
}

export const launchMcpServerSpecSchema = z.discriminatedUnion("type", [
  z.object({
    type: z.literal("stdio"),
    command: z.string().trim().min(1).refine((v) => !v.includes("\0"), "invalid command"),
    args: z
      .array(z.string().refine((v) => !v.includes("\0"), "arg must not contain NUL"))
      .max(64)
      .optional(),
    env: z
      .record(z.string(), z.string())
      .refine(validStringMap, "env keys must be non-empty and values must not contain NUL")
      .optional(),
  }).strict(),
  z.object({
    type: z.literal("http"),
    url: z.string().trim().refine(
      (v) => (v.startsWith("http://") || v.startsWith("https://")) && !v.includes("\0"),
      "must be an http(s) URL",
    ),
    headers: z
      .record(z.string(), z.string())
      .refine(validStringMap, "header keys must be non-empty and values must not contain NUL")
      .optional(),
  }).strict(),
]);

export const launchHubGrantSchema = z.object({
  target: z.string().trim().regex(LAUNCH_HUB_GRANT_TARGET_RE, "invalid hub grant target"),
  effect: z.nativeEnum(LaunchGrantEffect),
}).strict();

export const launchSkillSpecSchema = z.object({
  name: z
    .string()
    .regex(LAUNCH_SKILL_NAME_RE, "invalid skill name")
    .refine((name) => name !== "nexus-bus", 'skill name "nexus-bus" is reserved'),
  content: z.string().refine(
    (content) => Buffer.byteLength(content, "utf8") <= MAX_LAUNCH_SKILL_BYTES,
    "skill content exceeds 64 KiB limit",
  ),
}).strict();

export const launchStandingInstructionsSchema = z.object({
  text: z
    .string()
    .refine((v) => v.trim().length > 0, "launchConfig.instructions.text must not be empty")
    .refine((v) => !v.includes("\0"), "launchConfig.instructions.text must not contain NUL")
    .refine(
      (v) => Buffer.byteLength(v, "utf8") <= MAX_LAUNCH_INSTRUCTIONS_BYTES,
      "launchConfig.instructions.text exceeds 64 KiB limit",
    ),
  sha256: z
    .string()
    .regex(LAUNCH_INSTRUCTIONS_SHA_RE, "launchConfig.instructions.sha256 must be 1..=64 hex chars")
    .optional(),
  roleId: z
    .string()
    .trim()
    .min(1)
    .max(128)
    .regex(NO_CONTROL_CHARS_RE, "invalid roleId")
    .optional(),
  projectId: z
    .string()
    .trim()
    .min(1)
    .max(128)
    .regex(NO_CONTROL_CHARS_RE, "invalid projectId")
    .optional(),
  versionTag: z
    .string()
    .trim()
    .min(1)
    .max(160)
    .regex(NO_CONTROL_CHARS_RE, "invalid versionTag")
    .optional(),
}).strict();

export const launchConfigSchema = z.object({
  version: z.literal(1),
  settings: z
    .record(z.string(), z.unknown())
    .refine(
      (val) => hasNoNulAndBoundedDepth(val, 1),
      "launchConfig.settings exceeds depth 64 or contains NUL key",
    )
    .refine(
      (val) => Buffer.byteLength(JSON.stringify(val), "utf8") <= MAX_LAUNCH_SETTINGS_BYTES,
      "launchConfig.settings exceeds 64 KiB limit",
    )
    .optional(),
  mcpServers: z
    .record(z.string(), launchMcpServerSpecSchema)
    .refine(
      (map) => Object.keys(map).length <= 32,
      "launchConfig.mcpServers exceeds 32 entries",
    )
    .refine(
      (map) =>
        Object.keys(map).every(
          (name) =>
            LAUNCH_MCP_SERVER_NAME_RE.test(name) &&
            name.toLowerCase() !== "nexus-bus" &&
            name.toLowerCase().replace(/-/g, "_") !== "nexus_bus",
        ),
      "invalid or reserved mcpServers entry name",
    )
    .optional(),
  hubGrants: z.array(launchHubGrantSchema).max(64).optional(),
  skills: z
    .array(launchSkillSpecSchema)
    .max(32)
    .refine(
      (list) => new Set(list.map((s) => s.name)).size === list.length,
      "duplicate skill names are not allowed",
    )
    .optional(),
  instructions: launchStandingInstructionsSchema.optional(),
}).strict();

/** POST /agents → launch (admin.spawn) */
export const spawnSchema = z.object({
  kind: harnessSchema,
  name: z.string().min(1).optional(),
  cwd: z.string().optional(),
  headless: z.boolean().optional(),
  initialPrompt: z.string().optional(),
  autoReply: z.nativeEnum(AutoReplyMode).optional(),
  launchConfig: launchConfigSchema.optional(),
  model: z.string().min(1).optional(),
  effort: z.string().min(1).optional(),
  returnWhenStarting: z.boolean().optional(),
}).strict();

/** Exact opaque lifecycle identifier: no surrounding space, separators or control characters. */
export const lifecycleExactIdSchema = z.string().min(1).max(256)
  .refine((value) => value !== "." && value !== ".." && value.trim() === value
    && !/[\s/\\\u0000-\u001f\u007f-\u009f]/.test(value), "invalid exact lifecycle identifier");

/** Explicit operator actions and a separately fenced, single-attempt recovery. */
export const agentLifecycleSchema = z.discriminatedUnion("action", [
  z.object({
    sessionId: lifecycleExactIdSchema,
    action: z.literal("stop"),
  }).strict(),
  z.object({
    sessionId: lifecycleExactIdSchema,
    action: z.enum(["restart", "resume"]),
    launchConfig: launchConfigSchema.optional(),
  }).strict(),
  z.object({
    sessionId: lifecycleExactIdSchema,
    action: z.literal("recover"),
    expectedRevision: z.number().int().positive().max(Number.MAX_SAFE_INTEGER - 1),
  }).strict(),
]);

/** Closed daemon evidence; private counters, ownership tokens and diagnostics stay private. */
export const recoverySnapshotSchema = z.object({
  agentId: lifecycleExactIdSchema,
  sessionId: lifecycleExactIdSchema,
  revision: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER - 1),
  desired: z.nativeEnum(RecoveryDesired),
  status: z.nativeEnum(RecoveryStatus),
  resumable: z.boolean(),
}).strict();

/** GET /agents/:id/lifecycle/:commandId?sessionId= */
export const agentLifecycleStatusQuerySchema = z.object({
  sessionId: lifecycleExactIdSchema,
}).strict();

/** PUT /agents/:id/launch-config → applyLaunchConfig (updates or clears role launch artifacts). */
export const applyLaunchConfigSchema = z.object({
  sessionId: lifecycleExactIdSchema,
  launchConfig: launchConfigSchema.nullable().optional(),
}).strict();

/** POST /agents/:id/tier → admin.grantTier (name comes from the path param). */
export const grantTierSchema = z.object({
  tier: tierSchema,
});

/** POST /agents/:id/access → agent.grantAccess (name comes from the path param). */
export const agentAccessGrantSchema = z.object({
  principal: z.string().min(1),
  project: z.string().min(1).optional(),
  role: agentAccessRoleSchema,
});

/** POST /agents/:id/owner → agent.transferOwner (name comes from the path param). */
export const agentOwnerTransferSchema = z.object({
  owner: z.string().min(1),
  project: z.string().min(1).optional(),
});

/** POST /agents/:id/credentials → agent.credential.create. */
export const agentCredentialCreateSchema = z.object({
  label: z.string().min(1).optional(),
  purpose: z.string().min(1).optional(),
  scopes: z.array(z.string().min(1)).optional(),
});

/** POST /rename → identity.rename. */
export const renameSchema = z.object({
  name: z.string().min(1),
});

/** POST /threads -> thread.create */
export const createThreadSchema = z.object({
  name: z.string().min(1),
  members: z.array(z.string()).optional(),
});

/** PATCH /threads/:name -> thread.rename (current name comes from the path). */
export const renameThreadSchema = z.object({
  name: z.string().min(1),
});

/** POST /threads/:name/members -> thread.add_member (thread name comes from the path). */
export const addThreadMemberSchema = z.object({
  member: z.string().min(1),
});

/** POST /status → status */
export const statusSchema = z.object({
  state: statusStateSchema.optional(),
  work: z.string().optional(),
});

/** POST /topics/:name/subscribe → subscribe (topic from the path param) */
export const subscribeSchema = z.object({
  group: z.string().optional(),
});

/** POST /inbox/consume → consume */
export const consumeSchema = z.object({
  timeoutMs: z.number().int().nonnegative().optional(),
  max: z.number().int().positive().optional(),
});

/** POST /inbox/ack → ack */
export const ackSchema = z.object({
  messageId: z.string().min(1),
});

/** POST /inbox/ack-threads → ackThreads */
export const ackThreadsSchema = z.object({
  messageIds: z.array(z.string().min(1)),
});

/** POST /register → register */
export const registerSchema = z.object({
  agentId: z.string().min(1).optional(),
  name: z.string().min(1),
  harness: harnessSchema,
  harnessSessionId: z.string().min(1),
  project: z.string().min(1),
  clientKey: z.string().min(1),
  runtimeCredential: z.string().min(1).optional(),
  tier: tierSchema,
  kind: kindSchema.optional(),
  role: z.string().optional(),
  cwd: z.string().optional(),
});

/** POST /system-identities/:name/ensure → local.system.ensure, then the Gateway script credential (T-1234). */
export const systemIdentityEnsureSchema = z.object({
  fingerprint: z.object({
    path: z.string().min(1).max(4096),
    sha256: z.string().regex(/^[0-9a-f]{64}$/, "sha256 must be 64 lowercase hex characters"),
  }).strict(),
}).strict();

/** PUT /auth/identity-policy → local.auth.identity_policy.set (T-1241 Slice 3, Lens/operator-only). */
export const identityPolicyPatchSchema = z.object({
  enforceProcessAncestry: z.boolean().optional(),
  enforceSessionKeyProof: z.boolean().optional(),
  enforceOperatorTty: z.boolean().optional(),
  enforceProvenanceKind: z.boolean().optional(),
}).strict().refine(
  (v) => Object.keys(v).length > 0,
  { message: "identity policy patch must specify at least one enforcement switch" },
);

/** POST /admin/channel → admin.channel */
export const channelSchema = z.object({
  op: channelOpSchema,
  topic: z.string().min(1),
  source: z.string().optional(),
});

/** POST /admin/route → admin.route (ad-hoc one-shot forward) */
export const routeForwardSchema = z.object({
  notif: z.string().min(1),
  to: z.string().min(1),
});

/** POST /admin/monitor → admin.monitor */
export const monitorSchema = z.object({
  follow: z.boolean(),
  scope: z.string().optional(),
});

/** POST /admin/transport/secrets — the value is carried only in the request body. */
export const transportSecretSchema = z.object({
  key: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/),
  value: z.string().min(1),
});

/** POST /routing-rules → route (standing rule; at least one of source/topic). */
export const routeRuleSchema = z
  .object({
    source: z.string().min(1).optional(),
    topic: z.string().min(1).optional(),
    to: z.string().min(1),
  })
  .refine((r) => r.source !== undefined || r.topic !== undefined, {
    message: "a route rule needs at least one of `source` or `topic`",
  });

/** POST /sources — register a new notification source. */
export const sourceRegisterSchema = z.object({
  name: z.string().min(1),
  topic: z.string().min(1).optional(),
});

/** POST /sources/:name/push — the raw body parsed as JSON (validated after HMAC). */
export const sourcePushSchema = z.object({
  summary: z.string().optional(),
  body: z.string().min(1),
  meta: z.unknown().optional(),
});

// ── PUT /admin/settings/agent-memory ──────────────────────────────────────────

const MIN_FINITE_MEMORY_BYTES = 16n * 1024n * 1024n;
const U64_MAX = 18446744073709551615n;
const I64_MAX = 9223372036854775807n;
const MIN_TASKS_MAX = 1;
const MAX_TASKS_MAX = 1_000_000;
const MAX_HARNESS_OVERRIDES = 32;
const MAX_AGENT_OVERRIDES = 256;
const MAX_ENV_ENTRIES_PER_PROFILE = 64;
const MAX_ENV_VAL_BYTES = 4096;

const MEMORY_SUFFIXES: ReadonlyArray<readonly [string, bigint]> = [
  ["TiB", 1024n ** 4n],
  ["GiB", 1024n ** 3n],
  ["MiB", 1024n ** 2n],
  ["KiB", 1024n],
  ["T", 1024n ** 4n],
  ["G", 1024n ** 3n],
  ["M", 1024n ** 2n],
  ["K", 1024n],
];

const GO_MEM_LIMIT_SUFFIXES: ReadonlyArray<readonly [string, bigint]> = [
  ["TiB", 1024n ** 4n],
  ["GiB", 1024n ** 3n],
  ["MiB", 1024n ** 2n],
  ["KiB", 1024n],
  ["B", 1n],
];

const RESERVED_ENV_PREFIXES = ["NEXUS_", "CODEX_", "DYLD_"] as const;
const RESERVED_ENV_EXACT = new Set([
  "CLAUDE_CONFIG_DIR",
  "CLAUDE_CODE_SESSION_ID",
  "HERMES_HOME",
  "OPENCODE_HOME",
  "OPENCODE_CONFIG_DIR",
  "PATH",
  "HOME",
  "USER",
  "LOGNAME",
  "SHELL",
  "LD_PRELOAD",
  "LD_LIBRARY_PATH",
  "DBUS_SESSION_BUS_ADDRESS",
  "XDG_RUNTIME_DIR",
  "TERM",
  "COLORTERM",
  "NO_COLOR",
]);

const HARNESS_MEMORY_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
export const AGENT_MEMORY_ID_RE = /^[a-zA-Z0-9_-]{1,256}$/;
const ENV_KEY_RE = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;

/**
 * Parse a systemd memory limit string (`"2G"`, `"1500MiB"`, `"1.5G"`, `"16777216"`, `"infinity"`).
 * Returns `null` for `"infinity"` and a `bigint` byte count (>= 16 MiB, <= u64::MAX) for finite limits.
 */
export function parseSystemdMemoryBytes(raw: string): bigint | null {
  if (!raw) {
    throw new Error("memory limit must not be empty");
  }
  if (raw.trim() !== raw || /[\s\p{Cc}=,/]/u.test(raw)) {
    throw new Error("memory limit contains disallowed whitespace or control/separator characters");
  }
  if (raw === "infinity") {
    return null;
  }

  let numStr = raw;
  let multiplier = 1n;
  let allowDecimal = false;
  for (const [suffix, mult] of MEMORY_SUFFIXES) {
    if (raw.endsWith(suffix)) {
      numStr = raw.slice(0, raw.length - suffix.length);
      multiplier = mult;
      allowDecimal = true;
      break;
    }
  }

  if (!numStr) {
    throw new Error(`invalid memory limit ${JSON.stringify(raw)}: missing numeric value`);
  }

  const dotIdx = numStr.indexOf(".");
  let wholeStr = numStr;
  let fracStr: string | undefined;
  if (dotIdx !== -1) {
    if (!allowDecimal) {
      throw new Error(
        `invalid memory limit ${JSON.stringify(raw)}: fractional bytes require a unit suffix (K/M/G/T)`,
      );
    }
    wholeStr = numStr.slice(0, dotIdx);
    fracStr = numStr.slice(dotIdx + 1);
    if (
      !wholeStr ||
      !fracStr ||
      fracStr.length > 3 ||
      !/^\d+$/.test(wholeStr) ||
      !/^\d+$/.test(fracStr)
    ) {
      throw new Error(`invalid memory limit ${JSON.stringify(raw)}`);
    }
  } else {
    if (!/^\d+$/.test(numStr)) {
      throw new Error(`invalid memory limit ${JSON.stringify(raw)}`);
    }
    if (!allowDecimal && numStr.startsWith("0")) {
      throw new Error(`invalid byte memory limit ${JSON.stringify(raw)}`);
    }
  }

  const whole = BigInt(wholeStr);
  const frac = fracStr !== undefined ? BigInt(fracStr) : 0n;
  const scale = fracStr !== undefined ? 10n ** BigInt(fracStr.length) : 1n;
  const bytes = ((whole * scale + frac) * multiplier) / scale;
  if (bytes === 0n) {
    throw new Error(`memory limit ${JSON.stringify(raw)} must be greater than zero`);
  }
  if (bytes > U64_MAX) {
    throw new Error(`memory limit ${JSON.stringify(raw)} exceeds u64::MAX`);
  }
  if (bytes < MIN_FINITE_MEMORY_BYTES) {
    throw new Error(
      `memory limit ${JSON.stringify(raw)} is below minimum ${MIN_FINITE_MEMORY_BYTES} bytes (16 MiB)`,
    );
  }
  return bytes;
}

export function validateLaunchEnvEntry(key: string, val: string): string | undefined {
  if (!ENV_KEY_RE.test(key)) {
    return `environment variable name ${JSON.stringify(key)} must match ^[A-Za-z_][A-Za-z0-9_]{0,127}$`;
  }
  const upper = key.toUpperCase();
  if (RESERVED_ENV_PREFIXES.some((p) => upper.startsWith(p)) || RESERVED_ENV_EXACT.has(upper)) {
    return `environment variable ${JSON.stringify(key)} is reserved by Nexus`;
  }
  if (Buffer.byteLength(val, "utf8") > MAX_ENV_VAL_BYTES) {
    return `environment variable ${JSON.stringify(key)} value exceeds ${MAX_ENV_VAL_BYTES} bytes`;
  }
  if (/[\0\r\n]/.test(val)) {
    return `environment variable ${JSON.stringify(key)} value must not contain NUL or newline characters`;
  }
  return undefined;
}

/**
 * Parse a Go `GOMEMLIMIT` string using Go's `runtime/string.go::parseByteCount` grammar
 * (`^\d+(B|KiB|MiB|GiB|TiB)?$`, strictly case-sensitive units) bounded to positive signed
 * 64-bit integer range (`1n..=9223372036854775807n`, i.e., `1..=i64::MAX`).
 */
export function parseGoMemLimitBytes(raw: string): bigint {
  if (!raw) {
    throw new Error("agyGoMemLimit must not be empty");
  }

  let numStr = raw;
  let multiplier = 1n;
  for (const [suffix, mult] of GO_MEM_LIMIT_SUFFIXES) {
    if (raw.endsWith(suffix)) {
      numStr = raw.slice(0, raw.length - suffix.length);
      multiplier = mult;
      break;
    }
  }

  if (!numStr || !/^[0-9]+$/.test(numStr)) {
    throw new Error(
      `invalid Go GOMEMLIMIT ${JSON.stringify(raw)}: expected positive integer bytes or integer with B/KiB/MiB/GiB/TiB suffix`,
    );
  }

  const count = BigInt(numStr);
  if (count === 0n) {
    throw new Error(`Go GOMEMLIMIT ${JSON.stringify(raw)} must be greater than zero`);
  }

  const bytes = count * multiplier;
  if (bytes > I64_MAX) {
    throw new Error(
      `Go GOMEMLIMIT ${JSON.stringify(raw)} overflows signed 64-bit integer range (1..=${I64_MAX})`,
    );
  }
  return bytes;
}

export function validateAgyGoMemLimit(raw: string): string | undefined {
  const envErr = validateLaunchEnvEntry("GOMEMLIMIT", raw);
  if (envErr) return envErr;
  if (raw === "infinity") {
    return 'agyGoMemLimit does not accept "infinity"; use mode "none" to disable limits';
  }
  try {
    parseGoMemLimitBytes(raw);
    return undefined;
  } catch (err) {
    return err instanceof Error ? err.message : String(err);
  }
}

const memoryLimitSchema = z.string().superRefine((val, ctx) => {
  try {
    parseSystemdMemoryBytes(val);
  } catch (err) {
    ctx.addIssue({
      code: z.ZodIssueCode.custom,
      message: err instanceof Error ? err.message : String(err),
    });
  }
});

const tasksMaxSchema = z.number().int().min(MIN_TASKS_MAX).max(MAX_TASKS_MAX);

const agyGoMemLimitSchema = z.string().superRefine((val, ctx) => {
  const err = validateAgyGoMemLimit(val);
  if (err) {
    ctx.addIssue({
      code: z.ZodIssueCode.custom,
      message: err,
    });
  }
});

const agentMemoryModeSchema = z.enum(["inherit", "custom", "none"]);

const globalMemorySettingsSchema = z
  .object({
    memoryHigh: memoryLimitSchema.nullable().optional(),
    memoryMax: memoryLimitSchema.nullable().optional(),
    tasksMax: tasksMaxSchema.nullable().optional(),
    agyGoMemLimit: agyGoMemLimitSchema.nullable().optional(),
  })
  .strict();

const memoryProfileOverrideSchema = z
  .object({
    mode: agentMemoryModeSchema.nullable().optional(),
    memoryHigh: memoryLimitSchema.nullable().optional(),
    memoryMax: memoryLimitSchema.nullable().optional(),
    tasksMax: tasksMaxSchema.nullable().optional(),
    agyGoMemLimit: agyGoMemLimitSchema.nullable().optional(),
    env: z.record(z.string(), z.string()).optional(),
  })
  .strict();

type ParsedLimit = { present: true; bytes: bigint | null } | { present: false };

function parseLimitOpt(raw: string | null | undefined): ParsedLimit | "invalid" {
  if (raw === undefined || raw === null) return { present: false };
  try {
    return { present: true, bytes: parseSystemdMemoryBytes(raw) };
  } catch {
    return "invalid";
  }
}

function hasCustomOverrideFields(ov: z.infer<typeof memoryProfileOverrideSchema>): boolean {
  return (
    ov.memoryHigh != null ||
    ov.memoryMax != null ||
    ov.tasksMax != null ||
    ov.agyGoMemLimit != null ||
    (ov.env !== undefined && Object.keys(ov.env).length > 0)
  );
}

function validateOverrideScope(
  scope: "harnesses" | "agents",
  id: string,
  ov: z.infer<typeof memoryProfileOverrideSchema>,
  globalHigh: ParsedLimit,
  globalMax: ParsedLimit,
  ctx: z.RefinementCtx,
) {
  const idRe = scope === "harnesses" ? HARNESS_MEMORY_ID_RE : AGENT_MEMORY_ID_RE;
  if (!idRe.test(id)) {
    ctx.addIssue({
      code: z.ZodIssueCode.custom,
      path: [scope, id],
      message:
        scope === "harnesses"
          ? `harness id ${JSON.stringify(id)} must match ^[a-z0-9][a-z0-9_-]{0,63}$`
          : `agent id ${JSON.stringify(id)} must match ^[a-zA-Z0-9_-]{1,256}$`,
    });
  }

  if (scope === "harnesses" && (ov.mode === "inherit" || ov.mode === "none")) {
    ctx.addIssue({
      code: z.ZodIssueCode.custom,
      path: [scope, id, "mode"],
      message: `${scope}.${id}: mode ${JSON.stringify(ov.mode)} is only supported for per-agent overrides`,
    });
    return;
  }

  if (scope === "agents" && (ov.mode === "inherit" || ov.mode === "none")) {
    if (hasCustomOverrideFields(ov)) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: [scope, id, "mode"],
        message: `${scope}.${id}: mode ${JSON.stringify(ov.mode)} cannot set memoryHigh, memoryMax, tasksMax, agyGoMemLimit, or env`,
      });
    }
    return;
  }

  const ownHigh = parseLimitOpt(ov.memoryHigh);
  const ownMax = parseLimitOpt(ov.memoryMax);
  if (ownHigh !== "invalid" && ownMax !== "invalid") {
    if (
      ownHigh.present &&
      ownMax.present &&
      ownHigh.bytes !== null &&
      ownMax.bytes !== null &&
      ownHigh.bytes > ownMax.bytes
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: [scope, id, "memoryHigh"],
        message: `${scope}.${id}: memoryHigh must be <= memoryMax`,
      });
    } else {
      const effHigh = ownHigh.present ? ownHigh : globalHigh;
      const effMax = ownMax.present ? ownMax : globalMax;
      if (
        effHigh.present &&
        effMax.present &&
        effHigh.bytes !== null &&
        effMax.bytes !== null &&
        effHigh.bytes > effMax.bytes
      ) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: [scope, id, "memoryHigh"],
          message: `${scope}.${id}: effective memoryHigh must be <= effective memoryMax`,
        });
      }
    }
  }

  if (ov.agyGoMemLimit != null && ov.env && ov.env.GOMEMLIMIT !== undefined) {
    if (ov.env.GOMEMLIMIT !== ov.agyGoMemLimit) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: [scope, id, "agyGoMemLimit"],
        message: `${scope}.${id}: agyGoMemLimit (${ov.agyGoMemLimit}) conflicts with env.GOMEMLIMIT (${ov.env.GOMEMLIMIT})`,
      });
    }
  }

  if (ov.env) {
    const entries = Object.entries(ov.env);
    if (entries.length > MAX_ENV_ENTRIES_PER_PROFILE) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: [scope, id, "env"],
        message: `${scope}.${id}.env exceeds maximum of ${MAX_ENV_ENTRIES_PER_PROFILE} entries`,
      });
    }
    for (const [k, v] of entries) {
      const err = validateLaunchEnvEntry(k, v);
      if (err) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: [scope, id, "env", k],
          message: err,
        });
      }
    }
  }
}

/** PUT /admin/settings/agent-memory/agents/:agentId → local.settings.agentMemory.setAgent */
export const agentMemoryAgentOverrideSchema = z
  .object({
    mode: agentMemoryModeSchema.optional(),
    memoryHigh: memoryLimitSchema.nullable().optional(),
    memoryMax: memoryLimitSchema.nullable().optional(),
    tasksMax: tasksMaxSchema.nullable().optional(),
    agyGoMemLimit: agyGoMemLimitSchema.nullable().optional(),
    env: z.record(z.string(), z.string()).optional(),
  })
  .strict()
  .superRefine((ov, ctx) => {
    const mode = ov.mode ?? "custom";
    if (mode === "inherit" || mode === "none") {
      if (hasCustomOverrideFields(ov)) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ["mode"],
          message: `mode ${JSON.stringify(mode)} cannot set memoryHigh, memoryMax, tasksMax, agyGoMemLimit, or env`,
        });
      }
      return;
    }

    const ownHigh = parseLimitOpt(ov.memoryHigh);
    const ownMax = parseLimitOpt(ov.memoryMax);
    if (
      ownHigh !== "invalid" &&
      ownMax !== "invalid" &&
      ownHigh.present &&
      ownMax.present &&
      ownHigh.bytes !== null &&
      ownMax.bytes !== null &&
      ownHigh.bytes > ownMax.bytes
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ["memoryHigh"],
        message: "memoryHigh must be <= memoryMax",
      });
    }

    if (ov.agyGoMemLimit != null && ov.env && ov.env.GOMEMLIMIT !== undefined) {
      if (ov.env.GOMEMLIMIT !== ov.agyGoMemLimit) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ["agyGoMemLimit"],
          message: `agyGoMemLimit (${ov.agyGoMemLimit}) conflicts with env.GOMEMLIMIT (${ov.env.GOMEMLIMIT})`,
        });
      }
    }

    if (ov.env) {
      const entries = Object.entries(ov.env);
      if (entries.length > MAX_ENV_ENTRIES_PER_PROFILE) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ["env"],
          message: `env exceeds maximum of ${MAX_ENV_ENTRIES_PER_PROFILE} entries`,
        });
      }
      for (const [k, v] of entries) {
        const err = validateLaunchEnvEntry(k, v);
        if (err) {
          ctx.addIssue({
            code: z.ZodIssueCode.custom,
            path: ["env", k],
            message: err,
          });
        }
      }
    }
  });

/** PUT /admin/settings/agent-memory → local.settings.agentMemory.set */
export const agentMemorySettingsSchema = z
  .object({
    global: globalMemorySettingsSchema.optional(),
    harnesses: z.record(z.string(), memoryProfileOverrideSchema).optional(),
    agents: z.record(z.string(), memoryProfileOverrideSchema).optional(),
    defaults: z.record(z.string(), z.unknown()).nullish(),
    applyPolicy: z.literal("next_natural_restart").nullish(),
  })
  .strict()
  .superRefine((data, ctx) => {
    const rawGlobalHigh = data.global?.memoryHigh === undefined ? "2G" : data.global.memoryHigh;
    const rawGlobalMax = data.global?.memoryMax === undefined ? "3G" : data.global.memoryMax;
    const globalHigh = parseLimitOpt(rawGlobalHigh);
    const globalMax = parseLimitOpt(rawGlobalMax);

    if (globalHigh === "invalid" || globalMax === "invalid") {
      return;
    }

    if (
      globalHigh.present &&
      globalMax.present &&
      globalHigh.bytes !== null &&
      globalMax.bytes !== null &&
      globalHigh.bytes > globalMax.bytes
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ["global", "memoryHigh"],
        message: "global memoryHigh must be <= memoryMax",
      });
    }

    if (data.harnesses) {
      const harnessEntries = Object.entries(data.harnesses);
      if (harnessEntries.length > MAX_HARNESS_OVERRIDES) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ["harnesses"],
          message: `harnesses exceeds maximum of ${MAX_HARNESS_OVERRIDES} entries`,
        });
      }
      for (const [id, ov] of harnessEntries) {
        validateOverrideScope("harnesses", id, ov, globalHigh, globalMax, ctx);
      }
    }

    if (data.agents) {
      const agentEntries = Object.entries(data.agents);
      if (agentEntries.length > MAX_AGENT_OVERRIDES) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ["agents"],
          message: `agents exceeds maximum of ${MAX_AGENT_OVERRIDES} entries`,
        });
      }
      for (const [id, ov] of agentEntries) {
        validateOverrideScope("agents", id, ov, globalHigh, globalMax, ctx);
      }
    }
  });

export const peerLinkUpsertSchema = z
  .object({
    node: z
      .string()
      .trim()
      .toLowerCase()
      .regex(/^[a-z0-9][a-z0-9._-]{0,63}$/, "node must be a valid lowercase slug"),
    label: z
      .string()
      .trim()
      .toLowerCase()
      .regex(/^[a-z0-9][a-z0-9._-]{0,63}$/, "label must be a valid lowercase slug")
      .optional(),
    url: z.string().trim().min(1).optional(),
    token: z.string().trim().min(16, "pairing token must be at least 16 characters").optional(),
    mode: z.enum(["owner", "talk"]).optional(),
  })
  .strict()
  .superRefine((data, ctx) => {
    if (data.url && !data.token) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ["token"],
        message: "outbound peer links require a pairing token",
      });
    }
  });

export const peerInviteCreateSchema = z
  .object({
    node: z
      .string()
      .trim()
      .toLowerCase()
      .regex(/^[a-z0-9][a-z0-9._-]{0,63}$/, "node must be a valid lowercase slug")
      .optional(),
    mode: z.enum(["owner", "talk"]).optional(),
    visibility: z.string().max(16_384).optional(),
    ownerName: z.string().trim().min(1).max(128).optional(),
    expiresInMs: z.number().int().min(1_000).max(7 * 24 * 60 * 60 * 1000).optional(),
    publicUrl: z.string().trim().min(1).optional(),
  })
  .strict();

export const peerInvitePreviewSchema = z
  .object({
    inviteCode: z.string().trim().min(1),
    probeRemote: z.boolean().optional(),
  })
  .strict();

export const peerInviteInspectSchema = z
  .object({
    token: z.string().trim().min(1).max(512),
    linkProtocolVersion: z.number().int().min(1).optional(),
  })
  .strict();

export const peerInviteAcceptSchema = z
  .object({
    inviteCode: z.string().trim().min(1).optional(),
    node: z
      .string()
      .trim()
      .toLowerCase()
      .regex(/^[a-z0-9][a-z0-9._-]{0,63}$/, "node must be a valid lowercase slug")
      .optional(),
    label: z
      .string()
      .trim()
      .toLowerCase()
      .regex(/^[a-z0-9][a-z0-9._-]{0,63}$/, "label must be a valid lowercase slug")
      .optional(),
    url: z.string().trim().min(1).optional(),
    token: z.string().trim().min(16).optional(),
    mode: z.enum(["owner", "talk"]).optional(),
    visibility: z.string().max(16_384).optional(),
  })
  .strict()
  .superRefine((data, ctx) => {
    if (!data.inviteCode && (!data.node || !data.url || !data.token)) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ["inviteCode"],
        message: "inviteCode or (node, url, token) is required",
      });
    }
  });

export const peerLinkModeSchema = z
  .object({
    mode: z.enum(["owner", "talk"]),
  })
  .strict();

export const peerLinkRenameSchema = z
  .object({
    label: z
      .string()
      .trim()
      .toLowerCase()
      .regex(/^[a-z0-9][a-z0-9._-]{0,63}$/, "label must be a valid lowercase slug"),
  })
  .strict();

/** Either replace the whole setting (`visibility`) or change an explicit list (`add`/`remove`). */
export const peerLinkVisibilitySchema = z
  .object({
    visibility: z.string().max(16_384).optional(),
    add: z.string().max(16_384).optional(),
    remove: z.string().max(16_384).optional(),
  })
  .strict()
  .refine(
    (body) => (body.visibility !== undefined) !== (body.add !== undefined || body.remove !== undefined),
    { message: "send either visibility, or add and/or remove" },
  );

export const peerSharedThreadSchema = z
  .object({
    thread: z.string().trim().min(1, "thread name is required").max(128),
  })
  .strict();

export const peerRelayMemberCreateSchema = z
  .object({
    label: z.string().trim().min(1, "label is required").max(128),
  })
  .strict();

export const peerLinkRelayUpdateSchema = z
  .object({
    relayUrl: z.string().max(2048).nullable().optional(),
    disabled: z.boolean().optional(),
    reset: z.boolean().optional(),
  })
  .strict();

// Inferred output types (used by handlers for typed command-intent params).
export type PeerLinkUpsertBody = z.infer<typeof peerLinkUpsertSchema>;
export type PeerInviteCreateBody = z.infer<typeof peerInviteCreateSchema>;
export type PeerInviteAcceptBody = z.infer<typeof peerInviteAcceptSchema>;
export type PeerSharedThreadBody = z.infer<typeof peerSharedThreadSchema>;
export type PeerRelayMemberCreateBody = z.infer<typeof peerRelayMemberCreateSchema>;
export type SourceRegisterBody = z.infer<typeof sourceRegisterSchema>;
export type SourcePushBody = z.infer<typeof sourcePushSchema>;
export type NotifyBody = z.infer<typeof notifySchema>;
export type SendBody = z.infer<typeof sendSchema>;
export type SpawnBody = z.infer<typeof spawnSchema>;
export type GrantTierBody = z.infer<typeof grantTierSchema>;
export type AgentAccessGrantBody = z.infer<typeof agentAccessGrantSchema>;
export type AgentOwnerTransferBody = z.infer<typeof agentOwnerTransferSchema>;
export type AgentCredentialCreateBody = z.infer<typeof agentCredentialCreateSchema>;
export type RenameBody = z.infer<typeof renameSchema>;
export type CreateThreadBody = z.infer<typeof createThreadSchema>;
export type RenameThreadBody = z.infer<typeof renameThreadSchema>;
export type StatusBody = z.infer<typeof statusSchema>;
export type SubscribeBody = z.infer<typeof subscribeSchema>;
export type ConsumeBody = z.infer<typeof consumeSchema>;
export type AckBody = z.infer<typeof ackSchema>;
export type AckThreadsBody = z.infer<typeof ackThreadsSchema>;
export type RegisterBody = z.infer<typeof registerSchema>;
export type ChannelBody = z.infer<typeof channelSchema>;
export type RouteForwardBody = z.infer<typeof routeForwardSchema>;
export type MonitorBody = z.infer<typeof monitorSchema>;
export type RouteRuleBody = z.infer<typeof routeRuleSchema>;
export type AgentMemorySettingsBody = z.infer<typeof agentMemorySettingsSchema>;
export type AgentMemoryAgentOverrideBody = z.infer<typeof agentMemoryAgentOverrideSchema>;

// ── MCP access-control list (`/mcp/acl`) ─────────────────────────────────────
// Allow/deny entries over the Gateway's MCP hub proxy. Grammar mirrors the hub's ids
// (nexus-mcp-hub types.rs: provider `^[a-z][a-z0-9_]{0,31}$`, tool `^[A-Za-z0-9_-]{1,64}$`
// without `__`, wire name `<provider>__<tool>` at most 64 chars).
export const MCP_ACL_MAX_ENTRIES = 1000;
export const MCP_ACL_MAX_GROUPS = 100;
export const MCP_ACL_MAX_GROUP_MEMBERS = 500;
export const MCP_ACL_MAX_NOTE_CHARS = 500;
export const MCP_ACL_AGENT_ID_PATTERN = /^a_[A-Za-z0-9_.-]{1,126}$/;
export const MCP_ACL_PRINCIPAL_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;
export const MCP_ACL_ROLE_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
export const MCP_ACL_GROUP_NAME_PATTERN = /^[a-z][a-z0-9_-]{0,63}$/;
export const MCP_ACL_TOOL_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
const MCP_ACL_PROVIDER_ID_PATTERN = /^[a-z][a-z0-9_]{0,31}$/;
const MCP_ACL_PROVIDER_PREFIX_PATTERN = /^[a-z][a-z0-9_]{0,31}\*$/;
const MCP_ACL_MAX_WIRE_TOOL_NAME = 64;
/** Built-in groups: every local agent, and every local Admin-tier Principal. */
export const MCP_ACL_BUILTIN_GROUPS = ["@local-agents", "@operators"] as const;

export type McpAclResourceKind = "all" | "provider" | "provider_prefix" | "provider_tools" | "tool";

/** Classify an ACL resource string; `null` when it does not match the grammar. */
export function mcpAclResourceKind(resource: string): McpAclResourceKind | null {
  if (resource === "*") return "all";
  const sep = resource.indexOf("__");
  if (sep < 0) {
    // Hub provider ids may not contain the `__` namespace separator in a wire name.
    if (MCP_ACL_PROVIDER_ID_PATTERN.test(resource)) return "provider";
    if (MCP_ACL_PROVIDER_PREFIX_PATTERN.test(resource)) return "provider_prefix";
    return null;
  }
  const provider = resource.slice(0, sep);
  const tool = resource.slice(sep + 2);
  if (!MCP_ACL_PROVIDER_ID_PATTERN.test(provider)) return null;
  if (tool === "*") return "provider_tools";
  if (!MCP_ACL_TOOL_ID_PATTERN.test(tool) || tool.includes("__")) return null;
  if (resource.length > MCP_ACL_MAX_WIRE_TOOL_NAME) return null;
  return "tool";
}

/** `agent:<a_id>` or `principal:<id>`: the subjects a user-defined group may list. */
function mcpAclMemberError(member: string): string | undefined {
  if (member.startsWith("agent:")) {
    return MCP_ACL_AGENT_ID_PATTERN.test(member.slice(6)) ? undefined : "agent id must be a stable a_* id";
  }
  if (member.startsWith("principal:")) {
    return MCP_ACL_PRINCIPAL_ID_PATTERN.test(member.slice(10)) ? undefined : "invalid principal id";
  }
  return "group members must be agent:<agentId> or principal:<principalId>";
}

const mcpAclActionSchema = z.enum(["list", "call", "provide"]);

const mcpAclEntrySchema = z
  .object({
    subject: z.string().min(1).max(200),
    resource: z.string().min(1).max(200),
    actions: z.array(mcpAclActionSchema).min(1).max(3),
    effect: z.enum(["allow", "deny"]).optional(),
    note: z.string().max(MCP_ACL_MAX_NOTE_CHARS).optional(),
  })
  .strict();

export const mcpAclDocumentSchema = z
  .object({
    version: z.literal(1),
    groups: z.record(z.string(), z.array(z.string().max(200)).max(MCP_ACL_MAX_GROUP_MEMBERS)).default({}),
    entries: z.array(mcpAclEntrySchema).max(MCP_ACL_MAX_ENTRIES),
  })
  .strict()
  .superRefine((doc, ctx) => {
    const groupNames = Object.keys(doc.groups);
    if (groupNames.length > MCP_ACL_MAX_GROUPS) {
      ctx.addIssue({ code: "custom", path: ["groups"], message: `at most ${MCP_ACL_MAX_GROUPS} groups` });
    }
    for (const name of groupNames) {
      if (name.startsWith("@")) {
        ctx.addIssue({ code: "custom", path: ["groups", name], message: "built-in group names (@…) cannot be defined or redefined" });
        continue;
      }
      if (!MCP_ACL_GROUP_NAME_PATTERN.test(name)) {
        ctx.addIssue({ code: "custom", path: ["groups", name], message: "group name must match ^[a-z][a-z0-9_-]{0,63}$" });
      }
      const members = doc.groups[name]!;
      members.forEach((member, i) => {
        const error = mcpAclMemberError(member);
        if (error) ctx.addIssue({ code: "custom", path: ["groups", name, i], message: error });
      });
      if (new Set(members).size !== members.length) {
        ctx.addIssue({ code: "custom", path: ["groups", name], message: "duplicate group member" });
      }
    }
    doc.entries.forEach((entry, i) => {
      const subjectError = mcpAclSubjectError(entry.subject, doc.groups);
      if (subjectError) ctx.addIssue({ code: "custom", path: ["entries", i, "subject"], message: subjectError });
      const kind = mcpAclResourceKind(entry.resource);
      if (!kind) {
        ctx.addIssue({
          code: "custom",
          path: ["entries", i, "resource"],
          message: "resource must be *, <provider>, <provider-prefix>*, <provider>__* or <provider>__<tool>",
        });
      } else if ((kind === "tool" || kind === "provider_tools") && entry.actions.includes("provide")) {
        ctx.addIssue({
          code: "custom",
          path: ["entries", i, "actions"],
          message: "provide applies to providers (*, <provider>, <provider-prefix>*), not to tool resources",
        });
      }
      if (new Set(entry.actions).size !== entry.actions.length) {
        ctx.addIssue({ code: "custom", path: ["entries", i, "actions"], message: "duplicate action" });
      }
    });
  });

function mcpAclSubjectError(subject: string, groups: Record<string, string[]>): string | undefined {
  if (subject === "*") return "a bare * subject is not allowed; name agents, principals, roles or groups";
  if (subject.startsWith("group:")) {
    const name = subject.slice(6);
    if ((MCP_ACL_BUILTIN_GROUPS as readonly string[]).includes(name)) return undefined;
    if (name.startsWith("@")) return `unknown built-in group '${name}'`;
    return Object.prototype.hasOwnProperty.call(groups, name) ? undefined : `group '${name}' is not defined in groups`;
  }
  if (subject.startsWith("role:")) {
    return MCP_ACL_ROLE_ID_PATTERN.test(subject.slice(5)) ? undefined : "role id must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$";
  }
  if (subject.startsWith("agent:") || subject.startsWith("principal:")) return mcpAclMemberError(subject);
  return "subject must be agent:<agentId>, principal:<principalId>, role:<roleId> or group:<name>";
}

/** PUT /mcp/acl — compare-and-set on the stored revision. */
export const mcpAclPutSchema = z
  .object({
    expectedRevision: z.number().int().min(0),
    acl: mcpAclDocumentSchema,
  })
  .strict();

/** POST /mcp/acl/preview — a proposed document and/or role switches; nothing is stored. */
export const mcpAclPreviewSchema = z
  .object({
    acl: mcpAclDocumentSchema.optional(),
    roles: z
      .record(
        z.string().regex(MCP_ACL_AGENT_ID_PATTERN, "agent id must be a stable a_* id"),
        z.string().regex(MCP_ACL_ROLE_ID_PATTERN, "role id must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$").nullable(),
      )
      .optional(),
  })
  .strict()
  .superRefine((body, ctx) => {
    if (!body.acl && !body.roles) ctx.addIssue({ code: "custom", path: [], message: "give acl, roles or both" });
    if (body.roles && Object.keys(body.roles).length > MCP_ACL_MAX_ENTRIES) {
      ctx.addIssue({ code: "custom", path: ["roles"], message: `at most ${MCP_ACL_MAX_ENTRIES} role overrides` });
    }
  });

export type McpAclDocumentBody = z.infer<typeof mcpAclDocumentSchema>;

// ── Nexus-owned MCP Hub grants (`/mcp/grants`, T-921) ─────────────────────────

/** POST /mcp/grants/grant or /mcp/grants/revoke — thin pass-through to Nexus daemon. */
export const mcpGrantSetSchema = z
  .object({
    agent: z.string().trim().min(1).max(128),
    target: z.string().trim().min(1).max(160),
    note: z.string().max(256).optional(),
    expectedRevision: z.number().int().min(0).optional(),
  })
  .strict();

/** POST /mcp/grants/reset — thin pass-through to Nexus daemon. */
export const mcpGrantResetSchema = z
  .object({
    agent: z.string().trim().min(1).max(128),
    target: z.string().trim().min(1).max(160).optional(),
    expectedRevision: z.number().int().min(0).optional(),
  })
  .strict();

/** POST /mcp/grants/global — enable or disable a provider or single tool globally at the Hub. */
export const mcpGrantSetGlobalSchema = z
  .object({
    target: z.string().trim().min(1).max(160),
    enabled: z.boolean(),
    note: z.string().max(256).optional(),
    expectedRevision: z.number().int().min(0).optional(),
  })
  .strict();

/** POST /mcp/grants/migrate-authority — snapshot + import role/launchConfig grants into Hub. */
export const mcpGrantMigrateAuthoritySchema = z
  .object({
    externalGrants: z
      .array(
        z
          .object({
            agent: z.string().trim().min(1).max(128),
            target: z.string().trim().min(1).max(160),
            effect: z.enum(["allow", "deny"]),
            source: z.string().trim().min(1).max(128).optional(),
          })
          .strict(),
      )
      .max(2000)
      .optional(),
  })
  .strict();

/** POST /notifications/read — mark one or more feed items as read (T-1524). */
export const notificationsReadBodySchema = z
  .object({
    ids: z.array(z.string().trim().min(1).max(256)).min(1).max(200),
  })
  .strict();
