#!/usr/bin/env node
import {
  appendEnvelopeToSpool,
  defaultSpoolDir,
  normalizeBusInvocation,
  normalizeToolCallEvent,
} from './action-board-attribution.mjs';

const MAX_STDIN_BYTES = 256 * 1024;

async function readStdin() {
  const chunks = [];
  let total = 0;
  for await (const chunk of process.stdin) {
    const buf = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
    total += buf.length;
    if (total > MAX_STDIN_BYTES) {
      throw new Error('stdin_exceeds_limit');
    }
    chunks.push(buf);
  }
  return Buffer.concat(chunks).toString('utf8');
}

async function main() {
  const spoolDir = defaultSpoolDir(process.env);
  try {
    const raw = await readStdin();
    const invocation = JSON.parse(raw);
    if (invocation && typeof invocation === 'object' && invocation.event === 'tool_calls') {
      const { envelope, reminder } = normalizeToolCallEvent(invocation);
      if (envelope) {
        appendEnvelopeToSpool(envelope, spoolDir);
      }
      process.stdout.write(
        JSON.stringify({
          action: 'continue',
          metadata: {
            actionBoardAttribution: {
              observed: Boolean(envelope),
              ...(envelope ? { eventId: envelope.eventId, kind: envelope.kind } : {}),
              ...(reminder ? { reminder } : {}),
            },
          },
        }),
      );
      return;
    }
    const envelope = normalizeBusInvocation(invocation);
    if (envelope) {
      appendEnvelopeToSpool(envelope, spoolDir);
    }
    process.stdout.write(
      JSON.stringify({
        action: 'continue',
        metadata: {
          actionBoardAttribution: {
            observed: Boolean(envelope),
            ...(envelope ? { eventId: envelope.eventId, kind: envelope.kind } : {}),
          },
        },
      }),
    );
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
