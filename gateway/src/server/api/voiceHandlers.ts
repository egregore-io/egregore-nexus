/**
 * Gateway HTTP handler for `POST /api/v1/voice/cleanup`.
 *
 * Strictly restricted to authenticated human / local operator callers (agents —
 * including `Tier::Admin` privileged agents — are refused with 403). Provider
 * credentials stay strictly inside Gateway and never reach Lens.
 */
import { z } from "zod";
import { Kind } from "@shared/types";
import { authorize, isHumanOperator, isPrivilegedAgent } from "@server/permissions/authorize";
import { isOwnerPasskeyCaller } from "@server/devices/auth";
import {
  MAX_VOICE_TRANSCRIPT_LENGTH,
  runVoiceCleanup,
} from "@server/voice/cleanup";
import {
  GatewayError,
  ValidationError,
  ok,
  type Handler,
  type HandlerCtx,
} from "./http";

const VoiceCleanupContextSchema = z
  .object({
    before: z.string().max(4_096).optional(),
    selection: z.string().max(4_096).optional(),
    after: z.string().max(4_096).optional(),
    cue: z.string().max(128).optional(),
  })
  .strict()
  .optional();

const VoiceCleanupBodySchema = z
  .object({
    transcript: z
      .string()
      .max(MAX_VOICE_TRANSCRIPT_LENGTH, `transcript exceeds ${MAX_VOICE_TRANSCRIPT_LENGTH} characters`)
      .refine((value) => value.trim().length > 0, "transcript must not be empty"),
    context: VoiceCleanupContextSchema,
  })
  .strict();

function requireHumanVoiceCleanupCaller(ctx: HandlerCtx): void {
  const caller = ctx.req.caller;
  if (!caller) {
    throw new GatewayError(401, "authentication required");
  }
  if (isPrivilegedAgent(caller) || caller.kind === Kind.Agent || caller.agentId !== undefined) {
    throw new GatewayError(403, "agent callers cannot invoke voice cleanup");
  }
  if (isHumanOperator(caller) || isOwnerPasskeyCaller(caller) || authorize(caller, "admin").allow) {
    return;
  }
  throw new GatewayError(403, "human operator authority required for voice cleanup");
}

export const postVoiceCleanup: Handler = async (ctx) => {
  requireHumanVoiceCleanupCaller(ctx);
  const parsed = VoiceCleanupBodySchema.safeParse(ctx.req.body);
  if (!parsed.success) {
    throw new ValidationError(
      parsed.error.issues[0]?.message ?? "invalid voice cleanup request",
    );
  }
  const runner = ctx.deps.voiceCleanup ?? runVoiceCleanup;
  const result = await runner({
    transcript: parsed.data.transcript,
    ...(parsed.data.context ? { context: parsed.data.context } : {}),
  });
  return ok(result);
};
