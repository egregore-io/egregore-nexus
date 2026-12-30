#!/usr/bin/env node
// Minimal headed TUI stand-in for interactive PTY harnesses (claude, agy).
// Fires SessionStart at boot, then on real stdin prompts runs the full hook + transcript +
// reply cycle (UserPromptSubmit/PreInvocation -> user+assistant JSONL -> Stop -> composer ready).
// Zero network, zero real logins.

import { spawn, spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

const args = process.argv.slice(2);
const harness = process.env.STANDIN_HARNESS || 'tui';
const loadDelayMs = Number(process.env.STANDIN_LOAD_DELAY_MS || '0');
const journalPath = process.env.STANDIN_JOURNAL || '';

const HARNESS_VERSIONS = {
  agy: '1.6.4',
  claude: '2.1.205',
  codex: '0.100.0',
  opencode: '2.4.1',
};

if (args.includes('--version') || args.includes('-V') || args.includes('-v')) {
  process.stdout.write(`${HARNESS_VERSIONS[harness] || '1.6.0'}\n`);
  process.exit(0);
}

if (args.includes('--help') || args.includes('-h')) {
  process.stdout.write(`Usage: ${harness} [options]\n`);
  process.exit(0);
}

// Non-secret synthetic login status probe responses (prevents 5s probe hangs).
if (args[0] === 'login') {
  record('login_probe', { args, home: process.env.HOME || '' });
  if (harness === 'agy' && (process.env.HOME || '') === '/work') {
    process.stdout.write('Not logged in\n');
    process.exit(1);
  }
  process.stdout.write('Signed in as standin@example.invalid\n');
  process.exit(0);
}
if (args[0] === 'auth') {
  process.stdout.write('{"loggedIn":true,"email":"standin@example.invalid"}\n');
  process.exit(0);
}

function record(event, detail = {}) {
  if (!journalPath) return;
  try {
    fs.appendFileSync(
      journalPath,
      JSON.stringify({
        ts: Date.now(),
        harness,
        mode: 'headed',
        pid: process.pid,
        event,
        home: process.env.HOME || '',
        claudeConfigDir: process.env.CLAUDE_CONFIG_DIR || '',
        nexusSessionId: process.env.NEXUS_SESSION_ID || '',
        nexusName: process.env.NEXUS_NAME || '',
        ...detail,
      }) + '\n',
    );
  } catch {}
}

function argValue(flag) {
  for (let i = 0; i < args.length; i++) {
    if (args[i] === flag && args[i + 1]) return args[i + 1];
    if (args[i].startsWith(`${flag}=`)) return args[i].slice(flag.length + 1);
  }
  return '';
}

function readAppendSystemPromptEvidence() {
  const filePath = argValue('--append-system-prompt-file');
  if (filePath && fs.existsSync(filePath)) {
    try {
      const text = fs.readFileSync(filePath, 'utf8');
      return [
        {
          source: 'claude_append_system_prompt_file',
          path: filePath,
          bytes: Buffer.byteLength(text, 'utf8'),
          head: text.slice(0, 120),
          tail: text.slice(-120),
        },
      ];
    } catch {}
  }
  const inline = argValue('--append-system-prompt');
  if (inline) {
    return [
      {
        source: 'claude_append_system_prompt',
        bytes: Buffer.byteLength(inline, 'utf8'),
        head: inline.slice(0, 120),
        tail: inline.slice(-120),
      },
    ];
  }
  return [];
}

function findHookCommand(eventName) {
  const settingsPath = argValue('--settings');
  if (settingsPath && fs.existsSync(settingsPath)) {
    try {
      const cfg = JSON.parse(fs.readFileSync(settingsPath, 'utf8'));
      const groups = cfg?.hooks?.[eventName];
      if (Array.isArray(groups)) {
        for (const g of groups) {
          if (typeof g?.command === 'string') return g.command;
          if (Array.isArray(g?.hooks)) {
            for (const h of g.hooks) {
              if (typeof h?.command === 'string') return h.command;
            }
          }
        }
      }
    } catch {}
  }

  const searchRoots = [];
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--add-dir' && args[i + 1]) {
      searchRoots.push(path.join(args[i + 1], '.agents', 'plugins'));
    } else if (args[i].startsWith('--add-dir=')) {
      searchRoots.push(path.join(args[i].slice('--add-dir='.length), '.agents', 'plugins'));
    }
  }
  const nexusHome = process.env.NEXUS_HOME || '';
  const ownSid = process.env.NEXUS_SESSION_ID || '';
  if (nexusHome && ownSid) {
    searchRoots.push(path.join(nexusHome, 'antigravity-sessions', ownSid, 'plugin-workspace', '.agents', 'plugins'));
  }
  searchRoots.push(
    path.join(process.cwd(), '.agents', 'plugins'),
    path.join(process.cwd(), '.antigravity', 'plugins'),
    path.join(process.cwd(), '.gemini', 'extensions'),
  );

  const candidates = [];
  for (const base of searchRoots) {
    if (fs.existsSync(base)) {
      try {
        for (const ent of fs.readdirSync(base)) {
          for (const hf of [
            path.join(base, ent, 'hooks.json'),
            path.join(base, ent, 'hooks', 'hooks.json'),
          ]) {
            if (fs.existsSync(hf)) candidates.push(hf);
          }
        }
      } catch {}
    }
  }
  for (const hf of candidates) {
    try {
      const raw = JSON.parse(fs.readFileSync(hf, 'utf8'));
      const roots = [raw?.hooks, raw];
      for (const r of roots) {
        if (!r || typeof r !== 'object') continue;
        const direct = r[eventName];
        if (Array.isArray(direct)) {
          for (const entry of direct) {
            if (typeof entry?.command === 'string') return entry.command;
          }
        }
        for (const val of Object.values(r)) {
          if (val && typeof val === 'object' && Array.isArray(val[eventName])) {
            for (const entry of val[eventName]) {
              if (typeof entry?.command === 'string') return entry.command;
            }
          }
        }
      }
    } catch {}
  }
  return '';
}

function fireHook(eventName, payload, nativeId) {
  const hookCmd = findHookCommand(eventName);
  if (!hookCmd) {
    if (eventName === 'SessionStart') record('hook_missing');
    return null;
  }
  const res = spawnSync('/bin/sh', ['-c', hookCmd], {
    input: JSON.stringify(payload),
    encoding: 'utf8',
    timeout: 5000,
    stdio: ['pipe', 'pipe', 'pipe'],
    env: process.env,
  });
  record(`hook_${eventName.toLowerCase()}`, { nativeId, rc: res.status });
  return res.status;
}

function ensureTranscriptPath(nativeId) {
  let transcriptPath = '';
  if (harness === 'agy') {
    const brainDir = path.join(process.env.HOME || '/work', '.gemini', 'antigravity-cli', 'brain', nativeId);
    fs.mkdirSync(brainDir, { recursive: true });
    transcriptPath = path.join(brainDir, 'transcript_full.jsonl');
    if (!fs.existsSync(transcriptPath)) {
      fs.writeFileSync(transcriptPath, `${JSON.stringify({ type: 'session_start', conversation_id: nativeId })}\n`);
    }
  } else {
    const claudeDir = process.env.CLAUDE_CONFIG_DIR || path.join(process.env.HOME || '/work', '.claude');
    const projDir = path.join(claudeDir, 'projects', 'standin');
    fs.mkdirSync(projDir, { recursive: true });
    transcriptPath = path.join(projDir, `${nativeId}.jsonl`);
    if (!fs.existsSync(transcriptPath)) {
      fs.writeFileSync(transcriptPath, `${JSON.stringify({ type: 'system', sessionId: nativeId })}\n`);
    }
  }
  return transcriptPath;
}

async function main() {
  const existingId =
    argValue('--resume') ||
    argValue('--session-id') ||
    argValue('--conversation') ||
    crypto.randomUUID();

  const instrEvidence = readAppendSystemPromptEvidence();
  record('start', { argv: args, nativeId: existingId, instructions: instrEvidence });
  if (instrEvidence.length > 0) {
    record('instructions_received', { nativeId: existingId, instructions: instrEvidence });
  }

  if (loadDelayMs > 0) {
    await new Promise((r) => setTimeout(r, loadDelayMs));
  }

  const transcriptPath = ensureTranscriptPath(existingId);

  const rule = '─'.repeat(40);
  const promptGlyph = harness === 'claude' ? '❯ ' : '> ';
  let lastBanner = `[standin-${harness}-headed] ready (${existingId})`;
  let lineBuf = '';
  // Continue monotonic step/turn numbering across restarts & resumes of the same transcript.
  let turnCount = 0;
  try {
    const existingLines = fs.readFileSync(transcriptPath, 'utf8').split('\n').filter(Boolean);
    turnCount = existingLines.length;
  } catch {}
  let lastParentUuid = null;
  let inPaste = false;
  let activeTurn = null;

  const renderComposer = (banner = lastBanner, draft = lineBuf) => {
    lastBanner = banner;
    const visibleDraft = draft.replace(/[\r\n]+/g, ' ').trimEnd();
    const col = 3 + visibleDraft.length;
    process.stdout.write(
      `\x1b[2J\x1b[H${banner}\r\n${rule}\r\n${promptGlyph}${visibleDraft}\r\n${rule}\x1b[3;${col}H`,
    );
  };

  // Enter raw mode and draw the composer BEFORE firing SessionStart (spawnSync uses piped stdio,
  // never touching the TTY) so the composer is already painted and readable the instant Nexus
  // observes SessionStart and marks the headed session online.
  if (process.stdin.isTTY && typeof process.stdin.setRawMode === 'function') {
    try {
      process.stdin.setRawMode(true);
    } catch {}
  }
  renderComposer(lastBanner, '');

  // Fire ONLY SessionStart at boot; real prompts drive UserPromptSubmit/PreInvocation + Stop.
  if (harness === 'agy') {
    fireHook(
      'SessionStart',
      {
        hook_event_name: 'SessionStart',
        conversation_id: existingId,
        conversationId: existingId,
        rootConversationId: existingId,
        session_id: existingId,
        transcript_path: transcriptPath,
        transcriptPath,
        cwd: process.cwd(),
      },
      existingId,
    );
  } else {
    fireHook(
      'SessionStart',
      {
        hook_event_name: 'SessionStart',
        session_id: existingId,
        transcript_path: transcriptPath,
        cwd: process.cwd(),
      },
      existingId,
    );
  }
  renderComposer(lastBanner, '');

  function handlePrompt(promptText) {
    const text = promptText.trim();
    if (!text) {
      renderComposer(lastBanner, '');
      return;
    }
    turnCount += 1;
    const thisTurn = turnCount;
    const reply = `standin-tui-ack:${text.slice(0, 120)}`;
    // Clear the composer immediately on Enter, then wait 80ms before firing the submit hook
    // and appending the user transcript row so Nexus finishes clearing awaiting_enter and our
    // millisecond-precision ISO timestamp is strictly newer than Rust's registered_at_ns.
    renderComposer(lastBanner, '');

    setTimeout(() => {
      const nowIso = new Date().toISOString();
      record('prompt', { nativeId: existingId, turn: thisTurn, text: text.slice(0, 200), reply });

      if (harness === 'agy') {
        fireHook(
          'PreInvocation',
          {
            hook_event_name: 'PreInvocation',
            conversation_id: existingId,
            conversationId: existingId,
            rootConversationId: existingId,
            session_id: existingId,
            transcript_path: transcriptPath,
            transcriptPath,
            invocationNum: 0,
            initialNumSteps: thisTurn * 2 - 2,
            lastUserInput: text,
            cwd: process.cwd(),
          },
          existingId,
        );

        const userRow = {
          type: 'USER_INPUT',
          step_index: thisTurn * 2 - 1,
          content: `<USER_REQUEST>\n${text}\n</USER_REQUEST>`,
          created_at: nowIso,
        };
        fs.appendFileSync(transcriptPath, `${JSON.stringify(userRow)}\n`);

        const agyTurn = {
          kind: 'agy',
          text,
          timers: [],
          settled: false,
          stepBase: thisTurn * 2,
          stepOffset: 0,
        };
        activeTurn = agyTurn;

        const scheduleAgy = (delayMs, fn) => {
          const t = setTimeout(() => {
            if (activeTurn !== agyTurn || agyTurn.settled) return;
            fn();
          }, delayMs);
          agyTurn.timers.push(t);
        };

        const appendAgyAssistant = (contentText) => {
          const row = {
            type: 'PLANNER_RESPONSE',
            step_index: agyTurn.stepBase + agyTurn.stepOffset,
            model: 'standin-default',
            content: contentText,
            created_at: new Date().toISOString(),
          };
          agyTurn.stepOffset += 1;
          fs.appendFileSync(transcriptPath, `${JSON.stringify(row)}\n`);
        };

        const finishAgyTurn = (bannerText) => {
          agyTurn.settled = true;
          if (activeTurn === agyTurn) activeTurn = null;
          fireHook(
            'Stop',
            {
              hook_event_name: 'Stop',
              conversation_id: existingId,
              conversationId: existingId,
              rootConversationId: existingId,
              session_id: existingId,
              transcript_path: transcriptPath,
              transcriptPath,
              invocationNum: 0,
              lastUserInput: text,
              fullyIdle: true,
              cwd: process.cwd(),
            },
            existingId,
          );
          renderComposer(bannerText, '');
        };

        const agyHold = text.match(/\[bridge-hold:([A-Za-z0-9_-]+)(?::(\d+))?\]/);
        const agyBg = text.match(/\[spawn-bg:([A-Za-z0-9_-]+)\]/);
        const agyDraft = text.match(/\[enter-draft:([^\]]+)\]/);
        const agyStreamTool = text.match(/\[bridge-stream-tool:([A-Za-z0-9_-]+)\]/);
        const agySelfStart = text.match(/\[bridge-self-start:([A-Za-z0-9_-]+)\]/);
        const agySelfRestart = text.match(/\[self-restart:([A-Za-z0-9_-]+)(?::(now))?\]/);

        if (agySelfRestart) {
          const target = agySelfRestart[1];
          const isNow = agySelfRestart[2] === 'now';
          scheduleAgy(60, () => {
            const cli = process.env.NEXUS_CLI || 'nexus';
            const args = ['restart', target];
            if (isNow) args.push('--now');
            args.push('--json');
            const res = spawnSync(cli, args, {
              encoding: 'utf8',
              timeout: 15_000,
              env: process.env,
            });
            record('self_restart_called', {
              target,
              now: isNow,
              status: res.status ?? 1,
              stdout: (res.stdout || '').trim().slice(0, 400),
              stderr: (res.stderr || '').trim().slice(0, 300),
              pid: process.pid,
            });
            appendAgyAssistant(`self-restart-ack:${target}:${res.status ?? 1}`);
            finishAgyTurn(`self-restart-ack:${target}:${res.status ?? 1}`);
          });
          return;
        }

        if (agyDraft) {
          const draftText = agyDraft[1];
          scheduleAgy(60, () => {
            appendAgyAssistant(`draft-ready`);
            record('draft_entered', { nativeId: existingId, draftText });
            finishAgyTurn(`draft-ready`);
            lineBuf = draftText;
            renderComposer(lastBanner, draftText);
          });
          return;
        }

        if (agyBg) {
          const tag = agyBg[1];
          const bg = spawn('sleep', ['120'], {
            env: { ...process.env, NEXUS_BG_TAG: tag },
            stdio: 'ignore',
          });
          bg.unref();
          record('bg_spawned', { tag, childPid: bg.pid, pid: process.pid, nativeId: existingId });
          scheduleAgy(80, () => {
            appendAgyAssistant(`bg-ready:${tag}`);
            finishAgyTurn(`bg-ready:${tag}`);
          });
          return;
        }

        if (agyHold) {
          const tok = agyHold[1];
          const holdMs = Math.max(200, Number(agyHold[2] || '30000'));
          scheduleAgy(120, () => {
            appendAgyAssistant(`hold-start:${tok} `);
          });
          scheduleAgy(holdMs, () => {
            appendAgyAssistant(`hold-done:${tok}`);
            finishAgyTurn(`hold-done:${tok}`);
          });
          return;
        }

        if (agyStreamTool) {
          const tok = agyStreamTool[1];
          scheduleAgy(120, () => {
            appendAgyAssistant(`live-chunk-a:${tok} `);
          });
          scheduleAgy(340, () => {
            const finalText = `live-chunk-b:${tok} answer:${tok}`;
            appendAgyAssistant(finalText);
            finishAgyTurn(finalText);
          });
          return;
        }

        if (agySelfStart) {
          const tok = agySelfStart[1];
          scheduleAgy(120, () => {
            appendAgyAssistant(`self-trigger-ack:${tok}`);
            finishAgyTurn(`self-trigger-ack:${tok}`);
            setTimeout(() => {
              turnCount += 1;
              record('self_started', { nativeId: existingId, token: tok });
              const selfText = `self-piece-1:${tok} self-piece-2:${tok} self-piece-3:${tok} self-answer:${tok}`;
              const row = {
                type: 'PLANNER_RESPONSE',
                step_index: turnCount * 2,
                model: 'standin-default',
                content: selfText,
                created_at: new Date().toISOString(),
              };
              fs.appendFileSync(transcriptPath, `${JSON.stringify(row)}\n`);
              fireHook(
                'Stop',
                {
                  hook_event_name: 'Stop',
                  conversation_id: existingId,
                  conversationId: existingId,
                  rootConversationId: existingId,
                  session_id: existingId,
                  transcript_path: transcriptPath,
                  transcriptPath,
                  invocationNum: 0,
                  lastUserInput: '',
                  fullyIdle: true,
                  cwd: process.cwd(),
                },
                existingId,
              );
              renderComposer(selfText, '');
            }, 250);
          });
          return;
        }

        scheduleAgy(650, () => {
          appendAgyAssistant(reply);
          finishAgyTurn(reply);
        });
        return;
      }

      const promptId = `prompt_${crypto.randomBytes(6).toString('hex')}`;
      const userUuid = crypto.randomUUID();

      fireHook(
        'UserPromptSubmit',
        {
          hook_event_name: 'UserPromptSubmit',
          session_id: existingId,
          prompt_id: promptId,
          prompt: text,
          transcript_path: transcriptPath,
          cwd: process.cwd(),
        },
        existingId,
      );

      const userRow = {
        type: 'user',
        isSidechain: false,
        uuid: userUuid,
        parentUuid: lastParentUuid,
        sessionId: existingId,
        promptId,
        timestamp: nowIso,
        message: { role: 'user', content: text },
      };
      lastParentUuid = userUuid;
      fs.appendFileSync(transcriptPath, `${JSON.stringify(userRow)}\n`);

      const turn = {
        promptId,
        timers: [],
        openToolUseId: null,
        lastAssistantMsgId: null,
        settled: false,
      };
      activeTurn = turn;

      const scheduleTurn = (delayMs, fn) => {
        const t = setTimeout(() => {
          if (activeTurn !== turn || turn.settled) return;
          fn();
        }, delayMs);
        turn.timers.push(t);
      };

      const appendAssistant = (contentBlocks, stopReason = null) => {
        const uuid = crypto.randomUUID();
        const msgId = `msg_${crypto.randomBytes(6).toString('hex')}`;
        const row = {
          type: 'assistant',
          isSidechain: false,
          uuid,
          parentUuid: lastParentUuid,
          sessionId: existingId,
          timestamp: new Date().toISOString(),
          message: {
            id: msgId,
            type: 'message',
            role: 'assistant',
            model: 'standin-claude',
            content: contentBlocks,
            stop_reason: stopReason,
          },
        };
        lastParentUuid = uuid;
        turn.lastAssistantMsgId = msgId;
        fs.appendFileSync(transcriptPath, `${JSON.stringify(row)}\n`);
        return { uuid, msgId };
      };

      const appendToolResult = (toolUseId, contentText, isError = false) => {
        const uuid = crypto.randomUUID();
        const row = {
          type: 'user',
          isSidechain: false,
          uuid,
          parentUuid: lastParentUuid,
          sessionId: existingId,
          timestamp: new Date().toISOString(),
          message: {
            role: 'user',
            content: [
              {
                type: 'tool_result',
                tool_use_id: toolUseId,
                content: contentText,
                is_error: isError,
              },
            ],
          },
        };
        lastParentUuid = uuid;
        fs.appendFileSync(transcriptPath, `${JSON.stringify(row)}\n`);
      };

      const finishClaudeTurn = (bannerText) => {
        turn.settled = true;
        if (activeTurn === turn) activeTurn = null;
        fireHook(
          'Stop',
          {
            hook_event_name: 'Stop',
            session_id: existingId,
            transcript_path: transcriptPath,
            cwd: process.cwd(),
          },
          existingId,
        );
        renderComposer(bannerText, '');
      };

      const streamToolMatch = text.match(/\[bridge-stream-tool:([A-Za-z0-9_-]+)\]/);
      const holdMatch = text.match(/\[bridge-hold:([A-Za-z0-9_-]+)(?::(\d+))?\]/);
      const bgMatch = text.match(/\[spawn-bg:([A-Za-z0-9_-]+)\]/);
      const draftMatch = text.match(/\[enter-draft:([^\]]+)\]/);
      const pacedMatch = text.match(/\[bridge-paced:(\d+):(\d+):([A-Za-z0-9_-]+)\]/);
      const selfStartMatch = text.match(/\[bridge-self-start:([A-Za-z0-9_-]+)\]/);
      const selfRestartMatch = text.match(/\[self-restart:([A-Za-z0-9_-]+)(?::(now))?\]/);

      if (selfRestartMatch) {
        const target = selfRestartMatch[1];
        const isNow = selfRestartMatch[2] === 'now';
        scheduleTurn(60, () => {
          const cli = process.env.NEXUS_CLI || 'nexus';
          const args = ['restart', target];
          if (isNow) args.push('--now');
          args.push('--json');
          const res = spawnSync(cli, args, {
            encoding: 'utf8',
            timeout: 15_000,
            env: process.env,
          });
          record('self_restart_called', {
            target,
            now: isNow,
            status: res.status ?? 1,
            stdout: (res.stdout || '').trim().slice(0, 400),
            stderr: (res.stderr || '').trim().slice(0, 300),
            pid: process.pid,
          });
          appendAssistant([{ type: 'text', text: `self-restart-ack:${target}:${res.status ?? 1}` }], 'end_turn');
          finishClaudeTurn(`self-restart-ack:${target}:${res.status ?? 1}`);
        });
        return;
      }

      if (selfStartMatch) {
        const tok = selfStartMatch[1];
        scheduleTurn(120, () => {
          appendAssistant([{ type: 'text', text: `self-trigger-ack:${tok}` }], 'end_turn');
          finishClaudeTurn(`self-trigger-ack:${tok}`);
          setTimeout(() => {
            record('self_started', { nativeId: existingId, token: tok });
            const selfText = `self-piece-1:${tok} self-piece-2:${tok} self-piece-3:${tok} self-answer:${tok}`;
            appendAssistant([{ type: 'text', text: selfText }], 'end_turn');
            fireHook(
              'Stop',
              {
                hook_event_name: 'Stop',
                session_id: existingId,
                transcript_path: transcriptPath,
                cwd: process.cwd(),
              },
              existingId,
            );
            renderComposer(selfText, '');
          }, 250);
        });
        return;
      }

      if (streamToolMatch) {
        const tok = streamToolMatch[1];
        const toolUseId = `toolu_${tok}`;
        scheduleTurn(120, () => {
          turn.openToolUseId = toolUseId;
          appendAssistant(
            [
              { type: 'text', text: `live-chunk-a:${tok} ` },
              { type: 'tool_use', id: toolUseId, name: 'Read', input: { file_path: 'notes.txt' } },
            ],
            'tool_use',
          );
          fireHook(
            'PreToolUse',
            {
              hook_event_name: 'PreToolUse',
              session_id: existingId,
              tool_name: 'Read',
              tool_use_id: toolUseId,
              tool_input: { file_path: 'notes.txt' },
              transcript_path: transcriptPath,
              cwd: process.cwd(),
            },
            existingId,
          );
        });
        scheduleTurn(340, () => {
          turn.openToolUseId = null;
          appendToolResult(toolUseId, `tool-out:${tok}`, false);
          fireHook(
            'PostToolUse',
            {
              hook_event_name: 'PostToolUse',
              session_id: existingId,
              tool_name: 'Read',
              tool_use_id: toolUseId,
              tool_input: { file_path: 'notes.txt' },
              output: `tool-out:${tok}`,
              tool_response: { content: `tool-out:${tok}` },
              transcript_path: transcriptPath,
              cwd: process.cwd(),
            },
            existingId,
          );
        });
        scheduleTurn(560, () => {
          const finalText = `live-chunk-b:${tok} answer:${tok}`;
          appendAssistant([{ type: 'text', text: finalText }], 'end_turn');
          finishClaudeTurn(finalText);
        });
        return;
      }

      if (draftMatch) {
        const draftText = draftMatch[1];
        scheduleTurn(60, () => {
          appendAssistant([{ type: 'text', text: 'draft-ready' }], 'end_turn');
          record('draft_entered', { nativeId: existingId, draftText });
          finishClaudeTurn('draft-ready');
          lineBuf = draftText;
          renderComposer(lastBanner, draftText);
        });
        return;
      }

      if (bgMatch) {
        const tag = bgMatch[1];
        const bg = spawn('sleep', ['120'], {
          env: { ...process.env, NEXUS_BG_TAG: tag },
          stdio: 'ignore',
        });
        bg.unref();
        record('bg_spawned', { tag, childPid: bg.pid, pid: process.pid, nativeId: existingId });
        scheduleTurn(80, () => {
          appendAssistant([{ type: 'text', text: `bg-ready:${tag}` }], 'end_turn');
          finishClaudeTurn(`bg-ready:${tag}`);
        });
        return;
      }

      if (holdMatch) {
        const tok = holdMatch[1];
        const holdMs = Math.max(200, Number(holdMatch[2] || '30000'));
        const toolUseId = `toolu_hold_${tok}`;
        scheduleTurn(120, () => {
          turn.openToolUseId = toolUseId;
          appendAssistant(
            [
              { type: 'text', text: `hold-start:${tok} ` },
              { type: 'tool_use', id: toolUseId, name: 'Bash', input: { command: 'sleep 30' } },
            ],
            'tool_use',
          );
          fireHook(
            'PreToolUse',
            {
              hook_event_name: 'PreToolUse',
              session_id: existingId,
              tool_name: 'Bash',
              tool_use_id: toolUseId,
              tool_input: { command: 'sleep 30' },
              transcript_path: transcriptPath,
              cwd: process.cwd(),
            },
            existingId,
          );
        });
        scheduleTurn(holdMs, () => {
          turn.openToolUseId = null;
          appendToolResult(toolUseId, `hold-timeout:${tok}`, false);
          appendAssistant([{ type: 'text', text: `hold-done:${tok}` }], 'end_turn');
          finishClaudeTurn(`hold-done:${tok}`);
        });
        return;
      }

      if (pacedMatch) {
        const count = Math.min(20, Math.max(2, Number(pacedMatch[1])));
        const intervalMs = Math.min(2_000, Math.max(80, Number(pacedMatch[2])));
        const tok = pacedMatch[3];
        const toolUseId = `toolu_paced_${tok}`;
        let offset = 120;
        for (let i = 1; i <= count; i++) {
          const idx = i;
          if (idx === 2) {
            scheduleTurn(offset, () => {
              turn.openToolUseId = toolUseId;
              appendAssistant(
                [
                  { type: 'text', text: `piece-${idx}:${tok} ` },
                  { type: 'tool_use', id: toolUseId, name: 'Read', input: { file_path: 'notes.txt' } },
                ],
                'tool_use',
              );
              fireHook(
                'PreToolUse',
                {
                  hook_event_name: 'PreToolUse',
                  session_id: existingId,
                  tool_name: 'Read',
                  tool_use_id: toolUseId,
                  tool_input: { file_path: 'notes.txt' },
                  transcript_path: transcriptPath,
                  cwd: process.cwd(),
                },
                existingId,
              );
            });
            scheduleTurn(offset + Math.max(80, Math.floor(intervalMs / 2)), () => {
              turn.openToolUseId = null;
              appendToolResult(toolUseId, `tool-out:${tok}`, false);
              fireHook(
                'PostToolUse',
                {
                  hook_event_name: 'PostToolUse',
                  session_id: existingId,
                  tool_name: 'Read',
                  tool_use_id: toolUseId,
                  tool_input: { file_path: 'notes.txt' },
                  output: `tool-out:${tok}`,
                  tool_response: { content: `tool-out:${tok}` },
                  transcript_path: transcriptPath,
                  cwd: process.cwd(),
                },
                existingId,
              );
            });
          } else {
            scheduleTurn(offset, () => {
              appendAssistant([{ type: 'text', text: `piece-${idx}:${tok} ` }], null);
            });
          }
          offset += intervalMs;
        }
        scheduleTurn(offset, () => {
          appendAssistant([{ type: 'text', text: `answer:${tok}` }], 'end_turn');
          finishClaudeTurn(`answer:${tok}`);
        });
        return;
      }

      scheduleTurn(650, () => {
        appendAssistant([{ type: 'text', text: reply }], 'end_turn');
        finishClaudeTurn(reply);
      });
    }, 80);
  }

  function interruptActiveTurn() {
    if (!activeTurn || activeTurn.settled) return;
    if (harness === 'agy') {
      const turn = activeTurn;
      turn.settled = true;
      activeTurn = null;
      for (const t of turn.timers) clearTimeout(t);
      // Mirror real Antigravity CLI: Escape cancels the active turn and returns to the idle
      // composer without emitting a Stop hook event.
      record('interrupted', { nativeId: existingId });
      renderComposer(lastBanner, '');
      return;
    }
    if (harness !== 'claude') return;
    const turn = activeTurn;
    turn.settled = true;
    activeTurn = null;
    for (const t of turn.timers) clearTimeout(t);
    if (turn.openToolUseId) {
      const trUuid = crypto.randomUUID();
      fs.appendFileSync(
        transcriptPath,
        `${JSON.stringify({
          type: 'user',
          isSidechain: false,
          uuid: trUuid,
          parentUuid: lastParentUuid,
          sessionId: existingId,
          timestamp: new Date().toISOString(),
          message: {
            role: 'user',
            content: [
              {
                type: 'tool_result',
                tool_use_id: turn.openToolUseId,
                content: 'User rejected tool use',
                is_error: true,
              },
            ],
          },
        })}\n`,
      );
      lastParentUuid = trUuid;
    }
    const intUuid = crypto.randomUUID();
    const interruptedRow = {
      type: 'user',
      isSidechain: false,
      rowSource: 'harness',
      uuid: intUuid,
      parentUuid: lastParentUuid || crypto.randomUUID(),
      sessionId: existingId,
      promptId: turn.promptId,
      interruptedMessageId: turn.lastAssistantMsgId || `msg_int_${crypto.randomBytes(4).toString('hex')}`,
      timestamp: new Date().toISOString(),
      message: {
        role: 'user',
        content: [{ type: 'text', text: '[Request interrupted by user for tool use]' }],
      },
    };
    lastParentUuid = intUuid;
    fs.appendFileSync(transcriptPath, `${JSON.stringify(interruptedRow)}\n`);
    record('interrupted', { nativeId: existingId, promptId: turn.promptId });
    renderComposer(lastBanner, '');
  }

  const timer = setInterval(() => {}, 30_000);
  const shutdown = () => {
    clearInterval(timer);
    record('stop', { nativeId: existingId });
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  process.on('SIGHUP', shutdown);

  process.stdin.resume();
  process.stdin.on('data', (chunk) => {
    const raw = chunk.toString('utf8');
    // Parse bracketed paste markers (\x1b[200~ ... \x1b[201~) BEFORE stripping ANSI so newlines
    // embedded inside a bracketed paste remain draft text instead of prematurely submitting.
    let i = 0;
    let dirty = false;
    while (i < raw.length) {
      if (raw.startsWith('\x1b[200~', i)) {
        inPaste = true;
        i += 6;
        continue;
      }
      if (raw.startsWith('\x1b[201~', i)) {
        inPaste = false;
        i += 6;
        continue;
      }
      if (raw[i] === '\x1b') {
        const csi = raw.slice(i).match(/^\x1b\[[0-9;?]*[ -/]*[@-~]/);
        if (csi) {
          i += csi[0].length;
          continue;
        }
        const osc = raw.slice(i).match(/^\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)/);
        if (osc) {
          i += osc[0].length;
          continue;
        }
        // Standalone Escape interrupts an active headed turn (matches Claude Code and Antigravity TUI).
        if (!inPaste) {
          interruptActiveTurn();
        }
        i += 1;
        continue;
      }
      const ch = raw[i];
      i += 1;
      if (!inPaste && (ch === '\x03' || ch === '\x15')) {
        lineBuf = '';
        dirty = true;
      } else if (!inPaste && (ch === '\r' || ch === '\n')) {
        const submitted = lineBuf;
        lineBuf = '';
        dirty = false;
        handlePrompt(submitted);
      } else if (!inPaste && (ch === '\x7f' || ch === '\b')) {
        lineBuf = lineBuf.slice(0, -1);
        dirty = true;
      } else if (inPaste && (ch === '\r' || ch === '\n')) {
        // Keep pasted newline as whitespace inside the draft; wait for real Enter outside paste.
        lineBuf += ' ';
        dirty = true;
      } else if (ch >= ' ' || ch === '\t') {
        lineBuf += ch;
        dirty = true;
      }
    }
    if (dirty) {
      renderComposer(lastBanner, lineBuf);
    }
  });
}

main().catch((err) => {
  process.stderr.write(`standin-tui error: ${err?.message || err}\n`);
  process.exit(1);
});
