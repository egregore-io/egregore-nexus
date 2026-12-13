#!/usr/bin/env node
/**
 * Gateway `before_send` local-command entrypoint for the voice transcript
 * cleanup SDK userland hook.
 *
 * Reads one `nexus.hooks/v1` invocation JSON from stdin, runs the T-898
 * registered `bus` / `alter` / `local` / `fail_open` hook, and writes one
 * `HookProgramResult` JSON to stdout.
 */
import { HookRegistry, createHookVerdictReceipt } from '../../../sdk/javascript/src/hooks.mjs';
import {
  DEFAULT_VOICE_CLEANUP_TIMEOUT_MS,
  VOICE_CLEANUP_HOOK_ID,
  registerVoiceCleanupHook,
  resolveCodexMiniModel,
} from './voice-cleanup.mjs';

function readPositiveInt(value, fallback, max) {
  const parsed = Number.parseInt(String(value ?? ''), 10);
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > max) return fallback;
  return parsed;
}

async function readStdin() {
  const chunks = [];
  for await (const chunk of process.stdin) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

async function main() {
  const model = resolveCodexMiniModel(process.env.VOICE_CLEANUP_MODEL || null, process.env);
  const timeoutMs = readPositiveInt(
    process.env.VOICE_CLEANUP_TIMEOUT_MS,
    DEFAULT_VOICE_CLEANUP_TIMEOUT_MS,
    25_000,
  );
  const codexBin = process.env.VOICE_CLEANUP_CODEX_BIN || 'codex';

  const registry = new HookRegistry();
  const registration = registerVoiceCleanupHook(registry, {
    hookId: VOICE_CLEANUP_HOOK_ID,
    model,
    timeoutMs,
    codexBin,
    env: process.env,
  });

  try {
    const rawStdin = await readStdin();
    const invocation = JSON.parse(rawStdin);
    const result = await registration.callback(invocation);
    process.stdout.write(JSON.stringify(result));
  } catch {
    // Fail open: never block or drop a user message on unexpected hook error.
    const receipt = createHookVerdictReceipt({
      hookId: VOICE_CLEANUP_HOOK_ID,
      layer: 'bus',
      tier: 'alter',
      block: 'local',
      decision: 'pass',
      synthetic: false,
      reasonCode: 'hook_error',
      metadata: { model },
    });
    process.stdout.write(
      JSON.stringify({
        action: 'continue',
        metadata: {
          voiceCleanup: {
            status: 'fallback',
            reason: 'hook_error',
            model,
            receipt,
          },
        },
      }),
    );
  }
}

await main();
