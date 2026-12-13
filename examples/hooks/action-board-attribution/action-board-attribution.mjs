/**
 * §10 Deterministic Action Board attribution userland hook (Nexus SDK T-898).
 *
 * - Zero LLM calls anywhere.
 * - Zero product logic in Nexus core: runs strictly as a userland T-898
 *   `bus` / `observe` / `local` / `fail_open` hook (and exports deterministic
 *   `tool_calls` observe + R1 annotate helpers).
 * - Pre-storage secret redaction strips Authorization/Bearer/Cookie headers,
 *   known token prefixes, CLI/env secret flags, URL query secrets, and PEM
 *   private keys, and caps command strings at 240 chars.
 */
import { createHash } from 'node:crypto';
import { closeSync, constants as fsConstants, lstatSync, mkdirSync, openSync, writeSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

export const ACTION_BOARD_ATTRIBUTION_HOOK_ID = 'action-board-attribution';
export const MAX_COMMAND_CHARS = 240;

const VALID_BRANCH_RE =
  /^(feat|fix|refactor|test|docs|chore|perf|rc)\/t\d+-[a-z0-9._-]+-[a-z0-9._-]+$/;

const PEM_BLOCK_RE =
  /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----/gi;
const HEADER_SECRET_RE = /\b(Authorization|Cookie|Set-Cookie)\s*:\s*([^\r\n"']+)/gi;
const BEARER_RE = /\bBearer\s+[A-Za-z0-9._~+/=-]{6,}/gi;
const TOKEN_PREFIX_RE =
  /\b(?:sk-[A-Za-z0-9_-]{8,}|nx_[A-Za-z0-9_-]{8,}|ghp_[A-Za-z0-9]{12,}|gho_[A-Za-z0-9]{12,}|xoxb-[A-Za-z0-9-]{8,}|xoxp-[A-Za-z0-9-]{8,}|AIza[A-Za-z0-9_-]{16,})/g;
const CLI_SECRET_FLAG_RE =
  /(--(?:token|password|passwd|secret|api[-_]?key|auth[-_]?token))(\s*=\s*|\s+)(\S+)/gi;
const ENV_SECRET_RE =
  /\b([A-Z0-9_]*(?:TOKEN|SECRET|PASSWORD|PASSWD|API_KEY|PRIVATE_KEY|AUTH_KEY|COOKIE)[A-Z0-9_]*)=([^\s"']+|"[^"]*"|'[^']*')/gi;
const QUERY_SECRET_RE =
  /([?&](?:token|key|sig|signature|secret|apikey|api_key|access_token)=)([^&\s"']+)/gi;

export const R1_BRANCH_NAMING_TEXT =
  'Naming tip: use <type>/t<id>-<slug>-<agent> (e.g. fix/t1234-short-slug-vega) so Action Board auto-links your branch and commits.';

export function redactSecrets(text, maxLen = MAX_COMMAND_CHARS) {
  if (typeof text !== 'string' || !text) return '';
  let out = text
    .replace(PEM_BLOCK_RE, '[REDACTED_PEM]')
    .replace(HEADER_SECRET_RE, (_, name) => `${name}: [REDACTED]`)
    .replace(BEARER_RE, 'Bearer [REDACTED]')
    .replace(TOKEN_PREFIX_RE, '[REDACTED_TOKEN]')
    .replace(CLI_SECRET_FLAG_RE, (_, flag, sep) => `${flag}${sep}[REDACTED]`)
    .replace(ENV_SECRET_RE, (_, key) => `${key}=[REDACTED]`)
    .replace(QUERY_SECRET_RE, (_, prefix) => `${prefix}[REDACTED]`)
    .replace(/\s+/g, ' ')
    .trim();
  if (typeof maxLen === 'number' && maxLen > 0 && out.length > maxLen) {
    out = `${out.slice(0, Math.max(1, maxLen - 1)).trimEnd()}…`;
  }
  return out;
}

export function isValidBranchName(branch) {
  return typeof branch === 'string' && VALID_BRANCH_RE.test(branch.trim());
}

export function evaluateR1BranchNaming(branch) {
  if (!branch || isValidBranchName(branch)) return null;
  return {
    trigger: 'R1',
    tier: 'annotate',
    text: R1_BRANCH_NAMING_TEXT,
  };
}

function parseSingleGitSegment(segment, stdout = '', cwd = '') {
  if (typeof segment !== 'string' || !segment.includes('git')) return null;
  const tokens = segment.match(/(?:[^\s"']+|"[^"]*"|'[^']*')+/g) || [];
  const cleanTokens = tokens.map((t) =>
    (t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'"))
      ? t.slice(1, -1)
      : t,
  );
  const gitIdx = cleanTokens.findIndex((t) => t === 'git' || t.endsWith('/git'));
  if (gitIdx === -1) return null;

  let i = gitIdx + 1;
  while (i < cleanTokens.length) {
    const tok = cleanTokens[i];
    if (tok === '-C' || tok === '--git-dir' || tok === '--work-tree' || tok === '-c') {
      i += 2;
      continue;
    }
    if (tok.startsWith('-')) {
      i += 1;
      continue;
    }
    break;
  }
  if (i >= cleanTokens.length) return null;
  const sub = cleanTokens[i];
  const rest = cleanTokens.slice(i + 1);

  if (sub === 'worktree' && rest[0] === 'add') {
    const args = rest.slice(1);
    let branch = '';
    let worktree = '';
    for (let j = 0; j < args.length; j += 1) {
      if ((args[j] === '-b' || args[j] === '-B') && j + 1 < args.length) {
        branch = args[j + 1];
        j += 1;
        continue;
      }
      if (args[j].startsWith('-')) continue;
      if (!worktree) worktree = args[j];
    }
    return { kind: 'git.worktree', branch, worktree: worktree || cwd };
  }

  if (sub === 'checkout' || sub === 'switch') {
    const flag = sub === 'checkout' ? '-b' : '-c';
    for (let j = 0; j < rest.length; j += 1) {
      if ((rest[j] === flag || rest[j] === flag.toUpperCase()) && j + 1 < rest.length) {
        return { kind: 'git.branch', branch: rest[j + 1], worktree: cwd };
      }
    }
    return null;
  }

  if (sub === 'branch') {
    const skipFlags = new Set(['-d', '-D', '-a', '-r', '--list', '--show-current']);
    if (rest.some((t) => skipFlags.has(t))) return null;
    const pos = rest.find((t) => !t.startsWith('-'));
    return pos ? { kind: 'git.branch', branch: pos, worktree: cwd } : null;
  }

  if (sub === 'commit') {
    let commitSubject = '';
    for (let j = 0; j < rest.length; j += 1) {
      if ((rest[j] === '-m' || rest[j] === '--message') && j + 1 < rest.length) {
        commitSubject = rest[j + 1].split('\n')[0].trim();
        break;
      }
      if (rest[j].startsWith('--message=')) {
        commitSubject = rest[j].slice('--message='.length).split('\n')[0].trim();
        break;
      }
    }
    let commitSha = '';
    let branch = '';
    const m = /\[([^\s\]]+)\s+([0-9a-f]{7,40})\]\s*(.*)/.exec(stdout || '');
    if (m) {
      branch = m[1];
      commitSha = m[2];
      if (!commitSubject && m[3]) commitSubject = m[3].trim();
    }
    return { kind: 'git.commit', branch, commitSha, commitSubject };
  }

  if (sub === 'merge' || sub === 'cherry-pick') {
    const mergedRef = rest.find((t) => !t.startsWith('-')) || '';
    const shaM = /\b[0-9a-f]{7,40}\b/.exec(stdout || '');
    return { kind: 'git.merge', mergedRef, commitSha: shaM ? shaM[0] : '' };
  }

  return null;
}

export function parseGitCommand(command, stdout = '', cwd = '') {
  if (typeof command !== 'string' || !command.includes('git')) return null;
  // Unwrap shell wrapper invocations like `/usr/bin/zsh -lc "..."` or `/bin/bash -c '...'`
  let unwrapped = command.trim();
  const shellWrap = /^(?:\/\S+\/)?(?:ba|z|da)?sh\s+-[a-zA-Z]*c\s+(["'])([\s\S]*)\1$/.exec(unwrapped);
  if (shellWrap) {
    unwrapped = shellWrap[2].replace(/\\"/g, '"').replace(/\\'/g, "'");
  }
  // Split compound shell commands (&&, ||, ;, newline) so `git add ... && git commit -m ...`
  // still classifies as git.commit instead of stopping at `git add`.
  const segments = unwrapped.split(/\s*(?:&&|\|\||;|\r?\n)\s*/);
  for (const seg of segments) {
    const parsed = parseSingleGitSegment(seg, stdout, cwd);
    if (parsed) return parsed;
  }
  return null;
}

function sha256Hex(input) {
  return createHash('sha256').update(String(input)).digest('hex');
}

export function normalizeBusInvocation(invocation) {
  if (!invocation || typeof invocation !== 'object') return null;
  const msg = invocation.message && typeof invocation.message === 'object' ? invocation.message : {};
  const from = String(msg.from || invocation.from || '').trim();
  const body = typeof msg.body === 'string' ? msg.body : '';
  const receiver = String(msg.to || msg.receiver || invocation.agentId || '').trim();
  const tsMs = Number.isFinite(Number(invocation.timestampMs))
    ? Number(invocation.timestampMs)
    : Date.now();

  if (from === 'build-queue' && body.trim().startsWith('{')) {
    try {
      const parsed = JSON.parse(body);
      if (parsed && typeof parsed === 'object' && typeof parsed.jobId === 'string') {
        const state = String(parsed.state || 'unknown');
        const statusMap = {
          queued: 'queued',
          running: 'running',
          succeeded: 'passed',
          failed: 'failed',
          cancelled: 'cancelled',
        };
        const result = parsed.result && typeof parsed.result === 'object' ? parsed.result : {};
        const sha = typeof result.sourceSha === 'string' ? result.sourceSha : '';
        const testTotals =
          result.testTotals && typeof result.testTotals === 'object'
            ? {
                passed: Number(result.testTotals.passed || 0),
                failed: Number(result.testTotals.failed || 0),
              }
            : undefined;
        const idemKey = `sha256:${sha256Hex(`ext.build_queue:${parsed.jobId}:${state}`)}`;
        const envelope = {
          schemaVersion: 1,
          eventId: `evt_bq_${sha256Hex(`${parsed.jobId}:${state}`).slice(0, 16)}`,
          idempotencyKey: idemKey,
          timestampMs: tsMs,
          source: 'ext.build_queue',
          agentId: receiver,
          sessionId: String(invocation.sessionId || receiver || ''),
          harness: null,
          cwd: '',
          kind: 'build.run',
          exitCode: state === 'succeeded' ? 0 : state === 'failed' ? 1 : null,
          durationMs: null,
          payload: {
            runId: parsed.jobId,
            backend: String(parsed.backend || 'colab'),
            status: statusMap[state] || 'unknown',
            ...(sha ? { commitSha: sha } : {}),
            ...(Array.isArray(parsed.tickets) ? { tickets: parsed.tickets } : {}),
            ...(testTotals ? { testTotals } : {}),
          },
        };
        return envelope;
      }
    } catch {
      return null;
    }
  }

  return null;
}

const FILE_WRITE_TOOLS = new Set([
  'write_file',
  'edit_file',
  'write',
  'edit',
  'multi_edit',
  'multiedit',
  'apply_patch',
  'create_file',
  'notebook_edit',
  'replace_file_content',
  'multi_replace_file_content',
  'write_to_file',
]);

const SHELL_EXEC_TOOLS = new Set([
  'run_command',
  'bash',
  'shell',
  'exec_command',
  'execute_command',
  'terminal',
  'sh',
  'command',
]);

export function normalizeToolCallEvent(event) {
  if (!event || typeof event !== 'object') return { envelope: null, reminder: null };
  const tsMs = Number.isFinite(Number(event.timestampMs)) ? Number(event.timestampMs) : Date.now();
  const agentId = String(event.agentName || event.agentId || '');
  const sessionId = String(event.sessionId || '');
  const rawInput = event.input && typeof event.input === 'object' ? event.input : {};
  const rawOutput = event.output && typeof event.output === 'object' ? event.output : {};
  const rawPayload = event.payload && typeof event.payload === 'object' ? event.payload : {};
  const cwd = String(event.cwd || rawInput.cwd || rawPayload.cwd || '');
  const exitCode =
    typeof event.exitCode === 'number'
      ? event.exitCode
      : typeof rawOutput.exitCode === 'number'
        ? rawOutput.exitCode
        : 0;
  const durationMs = typeof event.durationMs === 'number' ? event.durationMs : 0;

  const toolName = String(event.tool || '').trim().toLowerCase();
  const rawCommand =
    typeof rawPayload.command === 'string' && rawPayload.command
      ? rawPayload.command
      : typeof rawInput.command === 'string' && rawInput.command
        ? rawInput.command
        : '';
  const rawPath =
    typeof rawPayload.path === 'string' && rawPayload.path
      ? rawPayload.path
      : typeof rawInput.path === 'string' && rawInput.path
        ? rawInput.path
        : '';
  const rawStdout =
    typeof rawPayload.stdout === 'string' && rawPayload.stdout
      ? rawPayload.stdout
      : typeof rawOutput.summary === 'string' && rawOutput.summary
        ? rawOutput.summary
        : '';

  // For Gateway `tool_calls` events (where `event.kind` is not pre-classified),
  // ignore read-only / non-mutating tools so we only spool git, shell, and file writes.
  let kind = typeof event.kind === 'string' && event.kind ? String(event.kind) : '';
  if (!kind) {
    if (FILE_WRITE_TOOLS.has(toolName) && rawPath) {
      kind = 'file.write';
    } else if (rawCommand && (SHELL_EXEC_TOOLS.has(toolName) || !toolName || rawCommand.includes('git'))) {
      kind = 'cmd.exec';
    } else {
      return { envelope: null, reminder: null };
    }
  }

  const payload = {};
  if (rawPath) {
    payload.path = redactSecrets(rawPath, MAX_COMMAND_CHARS);
  }
  if (rawCommand) {
    const parsedGit = parseGitCommand(rawCommand, rawStdout, cwd);
    if (parsedGit) {
      kind = parsedGit.kind;
      if (parsedGit.branch) payload.branch = parsedGit.branch;
      if (parsedGit.worktree) payload.worktree = parsedGit.worktree;
      if (parsedGit.commitSha) payload.commitSha = parsedGit.commitSha;
      if (parsedGit.commitSubject) {
        payload.commitSubject = redactSecrets(parsedGit.commitSubject, MAX_COMMAND_CHARS);
      }
      if (parsedGit.mergedRef) payload.mergedRef = parsedGit.mergedRef;
    }
    payload.command = redactSecrets(rawCommand, MAX_COMMAND_CHARS);
  }
  if (rawPayload.testTotals && typeof rawPayload.testTotals === 'object') {
    payload.testTotals = {
      passed: Number(rawPayload.testTotals.passed || 0),
      failed: Number(rawPayload.testTotals.failed || 0),
    };
  }

  const toolCallId = String(
    event.toolCallId ||
      sha256Hex(`${sessionId}:${kind}:${tsMs}:${payload.command || payload.path || ''}`).slice(0, 16),
  );
  const envelope = {
    schemaVersion: 1,
    eventId: `evt_tc_${sha256Hex(`${sessionId}:${toolCallId}`).slice(0, 16)}`,
    idempotencyKey: `sha256:${sha256Hex(`nexus.tool_calls:${sessionId}:${toolCallId}`)}`,
    timestampMs: tsMs,
    source: 'nexus.tool_calls',
    agentId,
    sessionId,
    harness: event.harness || null,
    cwd,
    kind,
    exitCode,
    durationMs,
    payload,
  };

  let reminder = null;
  if ((kind === 'git.worktree' || kind === 'git.branch') && exitCode === 0 && payload.branch) {
    reminder = evaluateR1BranchNaming(payload.branch);
  }
  return { envelope, reminder };
}

export function defaultSpoolDir(env = process.env) {
  if (env.LENS_ATTRIBUTION_SPOOL_DIR && env.LENS_ATTRIBUTION_SPOOL_DIR.trim()) {
    return env.LENS_ATTRIBUTION_SPOOL_DIR.trim();
  }
  const home = env.HOME || homedir();
  return join(home, '.local', 'state', 'lens', 'attribution-spool');
}

export function appendEnvelopeToSpool(envelope, spoolDir = defaultSpoolDir()) {
  if (!envelope || typeof envelope !== 'object') return false;
  let fd = null;
  try {
    mkdirSync(spoolDir, { recursive: true, mode: 0o700 });
    const dirStat = lstatSync(spoolDir);
    if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) return false;
    const eventsPath = join(spoolDir, 'events.jsonl');
    const flags =
      fsConstants.O_WRONLY |
      fsConstants.O_APPEND |
      fsConstants.O_CREAT |
      (fsConstants.O_NOFOLLOW || 0);
    fd = openSync(eventsPath, flags, 0o600);
    writeSync(fd, `${JSON.stringify(envelope)}\n`, null, 'utf8');
    return true;
  } catch {
    return false;
  } finally {
    if (fd !== null) {
      try {
        closeSync(fd);
      } catch {
        // ignore close failure
      }
    }
  }
}

export function registerActionBoardAttributionHook(registry, options = {}) {
  const hookId = options.hookId || ACTION_BOARD_ATTRIBUTION_HOOK_ID;
  const spoolDir = options.spoolDir || defaultSpoolDir(options.env || process.env);

  return registry.register(
    {
      id: hookId,
      layer: 'bus',
      tier: 'observe',
      onFailure: 'fail_open',
    },
    async (invocation) => {
      const envelope = normalizeBusInvocation(invocation);
      if (envelope) {
        appendEnvelopeToSpool(envelope, spoolDir);
      }
      return {
        action: 'continue',
        metadata: {
          actionBoardAttribution: {
            observed: Boolean(envelope),
            ...(envelope ? { eventId: envelope.eventId, kind: envelope.kind } : {}),
          },
        },
      };
    },
  );
}
