#!/usr/bin/env node
/**
 * Gateway `after_receipt` local-command entrypoint for the deterministic
 * Action Board attribution userland hook (§10).
 *
 * Non-blocking, fail-open, zero LLM calls.
 */
import { HookRegistry } from '../../../sdk/javascript/src/hooks.mjs';
import {
  ACTION_BOARD_ATTRIBUTION_HOOK_ID,
  defaultSpoolDir,
  registerActionBoardAttributionHook,
} from './action-board-attribution.mjs';

async function readStdin() {
  const chunks = [];
  for await (const chunk of process.stdin) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

async function main() {
  const registry = new HookRegistry();
  const registration = registerActionBoardAttributionHook(registry, {
    hookId: ACTION_BOARD_ATTRIBUTION_HOOK_ID,
    spoolDir: defaultSpoolDir(process.env),
    env: process.env,
  });

  try {
    const raw = await readStdin();
    const invocation = JSON.parse(raw);
    const result = await registration.callback(invocation);
    process.stdout.write(JSON.stringify(result));
  } catch {
    process.stdout.write(
      JSON.stringify({
        action: 'continue',
        metadata: {
          actionBoardAttribution: { observed: false, reason: 'hook_error' },
        },
      }),
    );
  }
}

await main();
