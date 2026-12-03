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
} from "@shared/types";
import { EMPTY_MESSAGE_BODY, hasMessageBody } from "@server/messagePost/validate";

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

/** POST /messages → send */
export const sendSchema = z.object({
  to: sendTargetSchema,
  summary: z.string().optional(),
  body: z.string().refine(hasMessageBody, EMPTY_MESSAGE_BODY),
  mention: z.array(z.string()).optional(),
  idempotencyKey: z.string().min(1).optional(),
});

/** PATCH /{entity}/:id/metadata -> metadata.set. */
export const metadataSchema = z.object({
  metadata: z.unknown(),
  expectedRevision: z.number().int().nonnegative().optional(),
  expected_revision: z.number().int().nonnegative().optional(),
  replace: z.boolean().optional(),
});

/** POST /agents → launch (admin.spawn) */
export const spawnSchema = z.object({
  kind: harnessSchema,
  name: z.string().min(1).optional(),
  cwd: z.string().optional(),
  headless: z.boolean().optional(),
  initialPrompt: z.string().optional(),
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
const AGENT_MEMORY_ID_RE = /^[a-zA-Z0-9_-]{1,128}$/;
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

const globalMemorySettingsSchema = z
  .object({
    memoryHigh: memoryLimitSchema.nullable().optional(),
    memoryMax: memoryLimitSchema.nullable().optional(),
  })
  .strict();

const memoryProfileOverrideSchema = z
  .object({
    memoryHigh: memoryLimitSchema.nullable().optional(),
    memoryMax: memoryLimitSchema.nullable().optional(),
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
          : `agent id ${JSON.stringify(id)} must match ^[a-zA-Z0-9_-]{1,128}$`,
    });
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

const peerGrantCapabilitySchema = z.enum([
  "session.read",
  "session.prompt",
  "session.interrupt",
  "dm",
  "thread.read",
  "thread.post",
  "thread.manage",
]);

export const peerLinkUpsertSchema = z
  .object({
    node: z
      .string()
      .trim()
      .toLowerCase()
      .regex(/^[a-z0-9][a-z0-9._-]{0,63}$/, "node must be a valid lowercase slug"),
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
    ownerName: z.string().trim().min(1).max(128).optional(),
    expiresInMs: z.number().int().min(1_000).max(7 * 24 * 60 * 60 * 1000).optional(),
    publicUrl: z.string().trim().min(1).optional(),
    grants: z
      .array(
        z
          .object({
            subjectKind: z.enum(["agent", "thread"]),
            subjectId: z.string().trim().min(1).max(256),
            capabilities: z.array(peerGrantCapabilitySchema).max(16).optional(),
          })
          .strict(),
      )
      .max(64)
      .optional(),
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
    url: z.string().trim().min(1).optional(),
    token: z.string().trim().min(16).optional(),
    mode: z.enum(["owner", "talk"]).optional(),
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

export const peerGrantUpsertSchema = z
  .object({
    subjectKind: z.enum(["agent", "thread"]),
    subjectId: z.string().trim().min(1).max(256),
    capabilities: z.array(peerGrantCapabilitySchema).max(16).optional(),
  })
  .strict();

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

// Inferred output types (used by handlers for typed command-intent params).
export type PeerLinkUpsertBody = z.infer<typeof peerLinkUpsertSchema>;
export type PeerInviteCreateBody = z.infer<typeof peerInviteCreateSchema>;
export type PeerInviteAcceptBody = z.infer<typeof peerInviteAcceptSchema>;
export type PeerGrantUpsertBody = z.infer<typeof peerGrantUpsertSchema>;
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
