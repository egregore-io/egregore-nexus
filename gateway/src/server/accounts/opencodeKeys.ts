/**
 * OpenCode BYOK (user-supplied API key) verification and credential management.
 *
 * Design invariants:
 * - Key verification performs one lightweight, zero-token metadata/auth call against
 *   a hardcoded HTTPS vendor endpoint (no user-supplied URLs, no redirect following,
 *   bounded timeout and response size) and returns one of five structured verdicts:
 *   `works`, `refused`, `expired`, `no_credit`, or `not_reached`.
 * - Listing, saving, and removing delegate to OpenCode's own CLI (`opencode auth list`,
 *   `opencode auth import`, `opencode auth logout`) so OpenCode's native store
 *   (`opencode.db` in OpenCode 2.4+ and legacy `auth.json` migration) stays authoritative
 *   and standalone terminal sessions see the exact same credentials immediately.
 * - API keys are piped only over stdin (never argv, never URLs, never logs) and are
 *   never returned by any read endpoint or error message.
 */
import { randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { GatewayError, ValidationError } from "@server/api/http";
import { sanitizeLoginError } from "./loginManager";

export type OpenCodeKeyProviderId =
  | "opencode"
  | "openai"
  | "anthropic"
  | "google"
  | "openrouter";

export type OpenCodeKeyCheckVerdict =
  | "works"
  | "refused"
  | "expired"
  | "no_credit"
  | "not_reached";

export type OpenCodeCredentialKind = "api_key" | "oauth" | "other";

export interface OpenCodeKeyProviderSpec {
  readonly id: OpenCodeKeyProviderId;
  readonly label: string;
  readonly checkUrl: string;
  readonly buildHeaders: (apiKey: string) => Record<string, string>;
}

export interface OpenCodeKeyCheckResult {
  providerId: OpenCodeKeyProviderId;
  verdict: OpenCodeKeyCheckVerdict;
  message: string;
  checkedAt: string;
  httpStatus?: number;
}

export interface OpenCodeStoredCredentialView {
  id: string;
  label: string;
  method: string;
  kind: OpenCodeCredentialKind;
}

export interface OpenCodeProviderKeyStatus {
  providerId: string;
  label: string;
  configured: boolean;
  hasApiKey: boolean;
  hasOAuth: boolean;
  credentials: OpenCodeStoredCredentialView[];
}

export interface OpenCodeKeysListResult {
  providers: OpenCodeProviderKeyStatus[];
  otherIntegrations: OpenCodeProviderKeyStatus[];
}

export interface OpenCodeSaveKeyResult {
  saved: boolean;
  credentialId?: string;
  check: OpenCodeKeyCheckResult;
  providers?: OpenCodeProviderKeyStatus[];
  otherIntegrations?: OpenCodeProviderKeyStatus[];
}

export interface OpenCodeRemoveKeyResult {
  removed: boolean;
  removedIds: string[];
  providers: OpenCodeProviderKeyStatus[];
  otherIntegrations: OpenCodeProviderKeyStatus[];
}

export interface OpenCodeCommandResult {
  code: number | null;
  stdout: string;
  stderr: string;
}

export type OpenCodeCommandRunner = (opts: {
  binPath: string;
  args: string[];
  stdin?: string;
  env: NodeJS.ProcessEnv;
  timeoutMs: number;
}) => Promise<OpenCodeCommandResult>;

export type OpenCodeKeyFetch = typeof fetch;

export interface OpenCodeKeyManagerOptions {
  env?: NodeJS.ProcessEnv;
  fetchImpl?: OpenCodeKeyFetch;
  commandRunner?: OpenCodeCommandRunner;
  resolveBinary?: (env: NodeJS.ProcessEnv) => string | null;
  checkTimeoutMs?: number;
  cliTimeoutMs?: number;
  now?: () => Date;
  idGenerator?: () => string;
}

const DEFAULT_CHECK_TIMEOUT_MS = 10_000;
const DEFAULT_CLI_TIMEOUT_MS = 15_000;
const MAX_KEY_LENGTH = 4096;
const MAX_CHECK_BODY_BYTES = 16 * 1024;
const MAX_CLI_OUTPUT_BYTES = 256 * 1024;

export const OPENCODE_KEY_PROVIDERS: readonly OpenCodeKeyProviderSpec[] = [
  {
    id: "opencode",
    label: "OpenCode",
    checkUrl: "https://opencode.ai/zen/v1/models",
    buildHeaders: (apiKey) => ({
      Authorization: `Bearer ${apiKey}`,
      Accept: "application/json",
    }),
  },
  {
    id: "openai",
    label: "OpenAI",
    checkUrl: "https://api.openai.com/v1/models",
    buildHeaders: (apiKey) => ({
      Authorization: `Bearer ${apiKey}`,
      Accept: "application/json",
    }),
  },
  {
    id: "anthropic",
    label: "Anthropic",
    checkUrl: "https://api.anthropic.com/v1/models",
    buildHeaders: (apiKey) => ({
      "x-api-key": apiKey,
      "anthropic-version": "2023-06-01",
      Accept: "application/json",
    }),
  },
  {
    id: "google",
    label: "Google",
    checkUrl: "https://generativelanguage.googleapis.com/v1beta/models?pageSize=1",
    buildHeaders: (apiKey) => ({
      "x-goog-api-key": apiKey,
      Accept: "application/json",
    }),
  },
  {
    id: "openrouter",
    label: "OpenRouter",
    checkUrl: "https://openrouter.ai/api/v1/auth/key",
    buildHeaders: (apiKey) => ({
      Authorization: `Bearer ${apiKey}`,
      Accept: "application/json",
    }),
  },
];

const INTEGRATION_ID_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const CREDENTIAL_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

const EXPIRED_RE =
  /\b(expired|key_expired|token_expired|api_key_expired|credential_expired|revoked_expired)\b|has expired|is expired/i;

const NO_CREDIT_RE =
  /\b(insufficient_quota|no_credit|out_of_credit|credit_balance|billing_hard_limit|spend_limit|budget_exceeded|payment_required|quota_exceeded)\b|credit balance is too low|insufficient credit|out of credit|exceeded your current quota|billing.*limit|add credits/i;

export function getOpenCodeKeyProviderSpec(raw: string): OpenCodeKeyProviderSpec {
  const normalized = raw.trim().toLowerCase();
  const found = OPENCODE_KEY_PROVIDERS.find((p) => p.id === normalized);
  if (!found) {
    throw new ValidationError(`unsupported OpenCode API key provider '${normalized}'`);
  }
  return found;
}

export function validateOpenCodeIntegrationId(raw: string): string {
  const normalized = raw.trim().toLowerCase();
  if (!INTEGRATION_ID_RE.test(normalized)) {
    throw new ValidationError("invalid OpenCode provider identifier");
  }
  return normalized;
}

export function validateOpenCodeCredentialId(raw: string): string {
  const trimmed = raw.trim();
  if (!CREDENTIAL_ID_RE.test(trimmed)) {
    throw new ValidationError("invalid OpenCode credential identifier");
  }
  return trimmed;
}

export function validateApiKeyInput(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new ValidationError("API key must not be empty");
  }
  if (trimmed.length > MAX_KEY_LENGTH) {
    throw new ValidationError(`API key exceeds maximum length (${MAX_KEY_LENGTH})`);
  }
  if (/[\r\n\x00-\x1f\x7f]/.test(trimmed)) {
    throw new ValidationError("API key must be a single line without control characters");
  }
  return trimmed;
}

function classifyCredentialMethod(method: string): OpenCodeCredentialKind {
  const lower = method.trim().toLowerCase();
  if (lower === "key" || lower === "api" || lower === "api_key" || lower === "api-key") {
    return "api_key";
  }
  if (
    lower === "device" ||
    lower === "oauth" ||
    lower.includes("browser") ||
    lower.includes("headless") ||
    lower.includes("token-sharing") ||
    lower.includes("chatgpt")
  ) {
    return "oauth";
  }
  return "other";
}

function isExecutableFile(candidate: string, platform: NodeJS.Platform = process.platform): boolean {
  try {
    const st = fs.statSync(candidate);
    if (!st.isFile()) return false;
    if (platform !== "win32") {
      fs.accessSync(candidate, fs.constants.X_OK);
    }
    return true;
  } catch {
    return false;
  }
}

export function resolveOpenCodeBinary(
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
  existsCheck: (candidate: string) => boolean = (p) => isExecutableFile(p, platform),
): string | null {
  const pathMod = platform === "win32" ? path.win32 : path.posix;
  const pathDelim = platform === "win32" ? ";" : ":";
  const override = (env.NEXUS_ACCOUNTS_OPENCODE_BIN || env.NEXUS_OPENCODE_BIN)?.trim();

  if (override) {
    if (pathMod.isAbsolute(override)) {
      return existsCheck(override) ? override : null;
    }
    const pathEnv = env.PATH ?? env.Path ?? "";
    for (const dir of pathEnv.split(pathDelim).filter(Boolean)) {
      const full = pathMod.join(dir, override);
      if (existsCheck(full)) return full;
    }
    return null;
  }

  const home = env.HOME || env.USERPROFILE || os.homedir();
  const pathEnv = env.PATH ?? env.Path ?? "";
  const pathDirs = pathEnv.split(pathDelim).filter(Boolean);

  if (platform === "win32") {
    const appData = env.APPDATA?.trim();
    const localAppData = env.LOCALAPPDATA?.trim();
    const userProfile = env.USERPROFILE?.trim() || home;
    const programData = env.ProgramData?.trim() || env.PROGRAMDATA?.trim() || "C:\\ProgramData";
    const scoop = env.SCOOP?.trim();
    const scoopGlobal = env.SCOOP_GLOBAL?.trim();
    const choco = env.ChocolateyInstall?.trim() || env.CHOCOLATEYINSTALL?.trim();

    const dirs: string[] = [...pathDirs];
    if (appData) {
      dirs.push(
        pathMod.join(appData, "npm", "node_modules", "@opencode", "cli", "bin"),
        pathMod.join(appData, "npm", "node_modules", "opencode-ai", "bin"),
        pathMod.join(appData, "npm"),
      );
    }
    if (localAppData) {
      dirs.push(
        pathMod.join(localAppData, "Programs", "opencode"),
        pathMod.join(localAppData, "Programs", "opencode", "bin"),
      );
    }
    if (scoop) dirs.push(pathMod.join(scoop, "shims"));
    if (userProfile) dirs.push(pathMod.join(userProfile, "scoop", "shims"));
    if (scoopGlobal) dirs.push(pathMod.join(scoopGlobal, "shims"));
    dirs.push(pathMod.join(programData, "scoop", "shims"));
    if (choco) dirs.push(pathMod.join(choco, "bin"));
    dirs.push(pathMod.join(programData, "chocolatey", "bin"));
    if (userProfile) {
      dirs.push(
        pathMod.join(userProfile, ".opencode", "bin"),
        pathMod.join(userProfile, ".local", "bin"),
        pathMod.join(userProfile, ".bun", "bin"),
      );
    }

    const dedupedDirs: string[] = [];
    const seen = new Set<string>();
    for (const dir of dirs) {
      const key = dir.toLowerCase();
      if (!dir || seen.has(key)) continue;
      seen.add(key);
      dedupedDirs.push(dir);
    }

    // Pass 1: prefer native .exe binaries everywhere (including npm's unpacked CLI binary) before .cmd shims.
    for (const dir of dedupedDirs) {
      const exe = pathMod.join(dir, "opencode.exe");
      if (existsCheck(exe)) return exe;
      // Also check npm-style nested native binaries adjacent to any npm bin dir on PATH.
      const nestedCli = pathMod.join(dir, "node_modules", "@opencode", "cli", "bin", "opencode.exe");
      if (existsCheck(nestedCli)) return nestedCli;
      const nestedPkg = pathMod.join(dir, "node_modules", "opencode-ai", "bin", "opencode.exe");
      if (existsCheck(nestedPkg)) return nestedPkg;
    }

    // Pass 2: fall back to .cmd / .bat / extensionless wrappers.
    for (const dir of dedupedDirs) {
      for (const name of ["opencode.cmd", "opencode.bat", "opencode"]) {
        const full = pathMod.join(dir, name);
        if (existsCheck(full)) return full;
      }
    }
    return null;
  }

  const dirs = [
    ...pathDirs,
    pathMod.join(home, ".opencode", "bin"),
    pathMod.join(home, ".local", "bin"),
    pathMod.join(home, ".bun", "bin"),
  ];
  const seen = new Set<string>();
  for (const dir of dirs) {
    if (!dir || seen.has(dir)) continue;
    seen.add(dir);
    const full = pathMod.join(dir, "opencode");
    if (existsCheck(full)) return full;
  }
  return null;
}

async function readBoundedText(res: Response, maxBytes: number): Promise<string> {
  if (!res.body) {
    try {
      const text = await res.text();
      return text.slice(0, maxBytes);
    } catch {
      return "";
    }
  }
  const reader = res.body.getReader();
  const chunks: Uint8Array[] = [];
  let received = 0;
  try {
    while (received < maxBytes) {
      const { done, value } = await reader.read();
      if (done || !value) break;
      const take = Math.min(value.byteLength, maxBytes - received);
      chunks.push(take === value.byteLength ? value : value.subarray(0, take));
      received += take;
    }
  } catch {
    // Best-effort read of error payload.
  } finally {
    await reader.cancel().catch(() => undefined);
  }
  return Buffer.concat(chunks.map((c) => Buffer.from(c))).toString("utf8");
}

function extractErrorSignalText(rawBody: string): string {
  const trimmed = rawBody.trim();
  if (!trimmed) return "";
  try {
    const parsed = JSON.parse(trimmed) as Record<string, unknown>;
    const parts: string[] = [];
    const visit = (node: unknown, depth: number) => {
      if (depth > 3 || !node || typeof node !== "object") return;
      const rec = node as Record<string, unknown>;
      for (const field of ["code", "type", "status", "reason", "message", "detail"]) {
        const val = rec[field];
        if (typeof val === "string" && val.trim()) {
          parts.push(val.trim());
        }
      }
      if (rec.error && typeof rec.error === "object") {
        visit(rec.error, depth + 1);
      }
      if (Array.isArray(rec.details)) {
        for (const item of rec.details.slice(0, 4)) {
          visit(item, depth + 1);
        }
      }
    };
    visit(parsed, 0);
    if (parts.length > 0) return parts.join(" ");
  } catch {
    // Non-JSON error body; inspect bounded plain text.
  }
  return trimmed.slice(0, 1024);
}

function openRouterHasNoCredit(rawBody: string): boolean {
  try {
    const parsed = JSON.parse(rawBody) as { data?: Record<string, unknown> };
    const data = parsed?.data;
    if (!data || typeof data !== "object") return false;
    const limit = data.limit;
    const remaining = data.limit_remaining;
    if (typeof limit === "number" && limit > 0 && typeof remaining === "number" && remaining <= 0) {
      return true;
    }
  } catch {
    // Ignore malformed payload.
  }
  return false;
}

function verdictMessage(
  label: string,
  verdict: OpenCodeKeyCheckVerdict,
): string {
  switch (verdict) {
    case "works":
      return `${label} API key verified.`;
    case "refused":
      return `${label} refused this API key. Check that the key is complete and active.`;
    case "expired":
      return `This ${label} API key has expired. Create a new key and try again.`;
    case "no_credit":
      return `${label} accepted the key, but the account has no remaining credit or quota.`;
    case "not_reached":
      return `Could not reach ${label} to verify the key. Check your network and try again.`;
  }
}

export function classifyProviderCheckResponse(
  spec: OpenCodeKeyProviderSpec,
  status: number,
  rawBody: string,
  checkedAt: string,
): OpenCodeKeyCheckResult {
  let verdict: OpenCodeKeyCheckVerdict;

  if (status >= 200 && status < 300) {
    if (spec.id === "openrouter" && openRouterHasNoCredit(rawBody)) {
      verdict = "no_credit";
    } else {
      verdict = "works";
    }
  } else if (status === 402) {
    verdict = "no_credit";
  } else if (status === 429) {
    const signal = extractErrorSignalText(rawBody);
    verdict = NO_CREDIT_RE.test(signal) ? "no_credit" : "not_reached";
  } else if (status === 401 || status === 403 || status === 400) {
    const signal = extractErrorSignalText(rawBody);
    if (EXPIRED_RE.test(signal)) {
      verdict = "expired";
    } else if (NO_CREDIT_RE.test(signal)) {
      verdict = "no_credit";
    } else {
      verdict = "refused";
    }
  } else {
    // 3xx redirects (never followed with credentials), 5xx upstream outages, or other non-auth codes.
    verdict = "not_reached";
  }

  return {
    providerId: spec.id,
    verdict,
    message: verdictMessage(spec.label, verdict),
    checkedAt,
    httpStatus: status,
  };
}

function quoteWinCmdToken(token: string): string {
  // Wrap in double quotes and double any embedded quotes for cmd.exe /d /s /c.
  const escaped = token.replace(/"/g, '""');
  return `"${escaped}"`;
}

export function buildOpenCodeSpawnSpec(
  binPath: string,
  args: string[],
  platform: NodeJS.Platform = process.platform,
): { command: string; spawnArgs: string[]; windowsVerbatimArguments: boolean } {
  const isWinCmd = platform === "win32" && /\.(cmd|bat)$/i.test(binPath);
  if (!isWinCmd) {
    return { command: binPath, spawnArgs: args, windowsVerbatimArguments: false };
  }
  // cmd.exe /d /s /c strips the outermost pair of quotes when inner quotes exist,
  // so wrapping the quoted executable + quoted args preserves spaces in paths.
  const commandLine = `"${[binPath, ...args].map(quoteWinCmdToken).join(" ")}"`;
  return {
    command: "cmd.exe",
    spawnArgs: ["/d", "/s", "/c", commandLine],
    windowsVerbatimArguments: true,
  };
}

export async function runOpenCodeCommand(opts: {
  binPath: string;
  args: string[];
  stdin?: string;
  env: NodeJS.ProcessEnv;
  timeoutMs: number;
}): Promise<OpenCodeCommandResult> {
  const { command, spawnArgs, windowsVerbatimArguments } = buildOpenCodeSpawnSpec(
    opts.binPath,
    opts.args,
  );

  return new Promise<OpenCodeCommandResult>((resolve, reject) => {
    const child = spawn(command, spawnArgs, {
      env: opts.env,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
      windowsVerbatimArguments,
    });

    child.stdin?.on("error", () => undefined);

    let stdout = "";
    let stderr = "";
    const appendOut = (chunk: Buffer) => {
      if (stdout.length >= MAX_CLI_OUTPUT_BYTES) return;
      stdout += chunk.toString("utf8").slice(0, MAX_CLI_OUTPUT_BYTES - stdout.length);
    };
    const appendErr = (chunk: Buffer) => {
      if (stderr.length >= MAX_CLI_OUTPUT_BYTES) return;
      stderr += chunk.toString("utf8").slice(0, MAX_CLI_OUTPUT_BYTES - stderr.length);
    };
    child.stdout?.on("data", appendOut);
    child.stderr?.on("data", appendErr);

    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      try {
        child.kill("SIGTERM");
      } catch {
        // Ignore already-exited child.
      }
      reject(new GatewayError(504, "OpenCode command timed out"));
    }, opts.timeoutMs);
    timer.unref?.();

    child.on("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(new GatewayError(502, sanitizeLoginError(`failed launching OpenCode: ${err.message}`)));
    });

    child.on("close", (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });

    const stdin = child.stdin;
    if (stdin && !stdin.destroyed && !stdin.writableEnded && stdin.writable) {
      if (opts.stdin !== undefined) {
        stdin.write(opts.stdin);
      }
      stdin.end();
    }
  });
}

interface RawOpenCodeConnection {
  type?: unknown;
  id?: unknown;
  label?: unknown;
  method?: unknown;
}

interface RawOpenCodeIntegration {
  id?: unknown;
  name?: unknown;
  connections?: unknown;
}

export function parseOpenCodeAuthListJson(rawStdout: string): OpenCodeKeysListResult {
  const trimmed = rawStdout.trim();
  let parsed: unknown = [];
  if (trimmed) {
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      throw new GatewayError(502, "OpenCode returned invalid JSON from auth list");
    }
  }
  if (!Array.isArray(parsed)) {
    throw new GatewayError(502, "OpenCode auth list returned unexpected shape");
  }

  const byId = new Map<string, { name: string; credentials: OpenCodeStoredCredentialView[] }>();
  for (const item of parsed as RawOpenCodeIntegration[]) {
    if (!item || typeof item !== "object") continue;
    const rawId = typeof item.id === "string" ? item.id.trim().toLowerCase() : "";
    if (!rawId) continue;
    const rawName =
      typeof item.name === "string" && item.name.trim() ? item.name.trim() : rawId;
    const rawConns = Array.isArray(item.connections)
      ? (item.connections as RawOpenCodeConnection[])
      : [];
    const creds: OpenCodeStoredCredentialView[] = [];
    for (const conn of rawConns) {
      if (!conn || typeof conn !== "object") continue;
      if (conn.type !== undefined && conn.type !== "credential") continue;
      const cid = typeof conn.id === "string" ? conn.id.trim() : "";
      if (!cid) continue;
      const method = typeof conn.method === "string" && conn.method.trim() ? conn.method.trim() : "unknown";
      const label = typeof conn.label === "string" && conn.label.trim() ? conn.label.trim() : rawName;
      // Never retain any unexpected extra fields from CLI output.
      creds.push({
        id: cid,
        label,
        method,
        kind: classifyCredentialMethod(method),
      });
    }
    const existing = byId.get(rawId);
    if (existing) {
      existing.credentials.push(...creds);
    } else {
      byId.set(rawId, { name: rawName, credentials: creds });
    }
  }

  const toStatus = (
    providerId: string,
    defaultLabel: string,
    entry?: { name: string; credentials: OpenCodeStoredCredentialView[] },
  ): OpenCodeProviderKeyStatus => {
    const credentials = entry?.credentials ?? [];
    const hasApiKey = credentials.some((c) => c.kind === "api_key");
    const hasOAuth = credentials.some((c) => c.kind === "oauth");
    return {
      providerId,
      label: entry?.name || defaultLabel,
      configured: credentials.length > 0,
      hasApiKey,
      hasOAuth,
      credentials,
    };
  };

  const knownIds = new Set<string>(OPENCODE_KEY_PROVIDERS.map((p) => p.id));
  const providers = OPENCODE_KEY_PROVIDERS.map((spec) =>
    toStatus(spec.id, spec.label, byId.get(spec.id)),
  );

  const otherIntegrations: OpenCodeProviderKeyStatus[] = [];
  for (const [id, entry] of [...byId.entries()].sort(([a], [b]) => a.localeCompare(b))) {
    if (knownIds.has(id)) continue;
    if (entry.credentials.length === 0) continue;
    otherIntegrations.push(toStatus(id, entry.name, entry));
  }

  return { providers, otherIntegrations };
}

export class OpenCodeKeyManager {
  private readonly env: NodeJS.ProcessEnv;
  private readonly fetchImpl: OpenCodeKeyFetch;
  private readonly commandRunner: OpenCodeCommandRunner;
  private readonly resolveBinary: (env: NodeJS.ProcessEnv) => string | null;
  private readonly checkTimeoutMs: number;
  private readonly cliTimeoutMs: number;
  private readonly now: () => Date;
  private readonly idGenerator: () => string;
  private lockTail: Promise<void> = Promise.resolve();

  constructor(opts: OpenCodeKeyManagerOptions = {}) {
    this.env = opts.env ?? process.env;
    this.fetchImpl = opts.fetchImpl ?? globalThis.fetch;
    this.commandRunner = opts.commandRunner ?? runOpenCodeCommand;
    this.resolveBinary = opts.resolveBinary ?? resolveOpenCodeBinary;
    this.checkTimeoutMs = opts.checkTimeoutMs ?? DEFAULT_CHECK_TIMEOUT_MS;
    this.cliTimeoutMs = opts.cliTimeoutMs ?? DEFAULT_CLI_TIMEOUT_MS;
    this.now = opts.now ?? (() => new Date());
    this.idGenerator =
      opts.idGenerator ?? (() => `cred_${randomBytes(12).toString("hex")}`);
  }

  private withMutationLock<T>(fn: () => Promise<T>): Promise<T> {
    const prev = this.lockTail;
    let release!: () => void;
    this.lockTail = new Promise<void>((resolve) => {
      release = resolve;
    });
    return prev
      .catch(() => undefined)
      .then(fn)
      .finally(() => release());
  }

  private requireOpenCodeBinary(): string {
    const binPath = this.resolveBinary(this.env);
    if (!binPath) {
      throw new GatewayError(
        409,
        "opencode_not_installed: OpenCode is not installed on this machine",
      );
    }
    return binPath;
  }

  private buildOpenCodeEnv(): NodeJS.ProcessEnv {
    const childEnv: NodeJS.ProcessEnv = { ...this.env };
    // Never leak Nexus internal env variables into OpenCode.
    for (const key of Object.keys(childEnv)) {
      if (key.startsWith("NEXUS_")) {
        delete childEnv[key];
      }
    }
    childEnv.NO_COLOR = "1";
    return childEnv;
  }

  async checkKey(providerId: string, rawApiKey: string): Promise<OpenCodeKeyCheckResult> {
    const spec = getOpenCodeKeyProviderSpec(providerId);
    const apiKey = validateApiKeyInput(rawApiKey);
    const checkedAt = this.now().toISOString();

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.checkTimeoutMs);
    timer.unref?.();

    try {
      const res = await this.fetchImpl(spec.checkUrl, {
        method: "GET",
        headers: spec.buildHeaders(apiKey),
        redirect: "manual",
        signal: controller.signal,
      });
      const rawBody = await readBoundedText(res, MAX_CHECK_BODY_BYTES);
      return classifyProviderCheckResponse(spec, res.status, rawBody, checkedAt);
    } catch {
      return {
        providerId: spec.id,
        verdict: "not_reached",
        message: verdictMessage(spec.label, "not_reached"),
        checkedAt,
      };
    } finally {
      clearTimeout(timer);
    }
  }

  async listKeys(): Promise<OpenCodeKeysListResult> {
    const binPath = this.requireOpenCodeBinary();
    const res = await this.commandRunner({
      binPath,
      args: ["auth", "list", "--format", "json", "--standalone"],
      env: this.buildOpenCodeEnv(),
      timeoutMs: this.cliTimeoutMs,
    });
    if (res.code !== 0) {
      throw new GatewayError(
        502,
        sanitizeLoginError(res.stderr || res.stdout || "OpenCode failed to list credentials"),
      );
    }
    return parseOpenCodeAuthListJson(res.stdout);
  }

  async saveKey(providerId: string, rawApiKey: string): Promise<OpenCodeSaveKeyResult> {
    const spec = getOpenCodeKeyProviderSpec(providerId);
    const apiKey = validateApiKeyInput(rawApiKey);

    // Run real verification before acquiring the local store lock or touching OpenCode.
    const check = await this.checkKey(spec.id, apiKey);
    if (check.verdict !== "works") {
      return { saved: false, check };
    }

    return this.withMutationLock(async () => {
      const binPath = this.requireOpenCodeBinary();
      const childEnv = this.buildOpenCodeEnv();

      const before = await this.listKeys();
      const existingProvider = before.providers.find((p) => p.providerId === spec.id);
      const oldApiKeyIds = (existingProvider?.credentials ?? [])
        .filter((c) => c.kind === "api_key")
        .map((c) => c.id);

      const newCredId = this.idGenerator();
      const importPayload = JSON.stringify([
        {
          id: newCredId,
          integrationID: spec.id,
          label: spec.label,
          active: true,
          value: {
            type: "key",
            key: apiKey,
          },
        },
      ]);

      const importRes = await this.commandRunner({
        binPath,
        args: ["auth", "import", "--standalone"],
        stdin: importPayload,
        env: childEnv,
        timeoutMs: this.cliTimeoutMs,
      });

      if (importRes.code !== 0) {
        const safeErr = (importRes.stderr || importRes.stdout || "OpenCode failed to save API key")
          .split(apiKey)
          .join("[REDACTED]");
        throw new GatewayError(502, sanitizeLoginError(safeErr));
      }

      // Remove only superseded API-key credentials for this provider; never touch OAuth entries.
      for (const oldId of oldApiKeyIds) {
        if (oldId === newCredId) continue;
        let safeOldId: string;
        try {
          safeOldId = validateOpenCodeCredentialId(oldId);
        } catch {
          continue;
        }
        await this.commandRunner({
          binPath,
          args: ["auth", "logout", spec.id, safeOldId, "--standalone"],
          env: childEnv,
          timeoutMs: this.cliTimeoutMs,
        }).catch(() => undefined);
      }

      const after = await this.listKeys();
      return {
        saved: true,
        credentialId: newCredId,
        check,
        providers: after.providers,
        otherIntegrations: after.otherIntegrations,
      };
    });
  }

  async removeKey(
    rawProviderId: string,
    opts: { credentialId?: string; includeOAuth?: boolean } = {},
  ): Promise<OpenCodeRemoveKeyResult> {
    const providerId = validateOpenCodeIntegrationId(rawProviderId);
    const targetCredId =
      opts.credentialId !== undefined ? validateOpenCodeCredentialId(opts.credentialId) : undefined;
    const includeOAuth = opts.includeOAuth === true;

    return this.withMutationLock(async () => {
      const binPath = this.requireOpenCodeBinary();
      const childEnv = this.buildOpenCodeEnv();

      const before = await this.listKeys();
      const entry =
        before.providers.find((p) => p.providerId === providerId) ??
        before.otherIntegrations.find((p) => p.providerId === providerId);
      const creds = entry?.credentials ?? [];

      let toRemove: OpenCodeStoredCredentialView[] = [];
      if (targetCredId) {
        const match = creds.find((c) => c.id === targetCredId);
        if (!match) {
          throw new GatewayError(404, `credential '${targetCredId}' not found for '${providerId}'`);
        }
        if (match.kind !== "api_key" && !includeOAuth) {
          throw new GatewayError(
            409,
            `credential '${targetCredId}' is not an API key; pass includeOAuth to remove an OAuth sign-in`,
          );
        }
        toRemove = [match];
      } else {
        const apiKeys = creds.filter((c) => c.kind === "api_key");
        if (apiKeys.length > 0) {
          toRemove = apiKeys;
        } else if (creds.length > 0 && !includeOAuth) {
          throw new GatewayError(
            409,
            `'${providerId}' has no API key (only OAuth/account sign-in); pass credentialId with includeOAuth to remove it`,
          );
        } else if (creds.length > 0 && includeOAuth) {
          toRemove = creds;
        }
      }

      if (toRemove.length === 0) {
        return {
          removed: false,
          removedIds: [],
          providers: before.providers,
          otherIntegrations: before.otherIntegrations,
        };
      }

      const removedIds: string[] = [];
      for (const cred of toRemove) {
        const safeCredId = validateOpenCodeCredentialId(cred.id);
        const res = await this.commandRunner({
          binPath,
          args: ["auth", "logout", providerId, safeCredId, "--standalone"],
          env: childEnv,
          timeoutMs: this.cliTimeoutMs,
        });
        if (res.code !== 0) {
          throw new GatewayError(
            502,
            sanitizeLoginError(
              res.stderr || res.stdout || `OpenCode failed to remove credential '${safeCredId}'`,
            ),
          );
        }
        removedIds.push(safeCredId);
      }

      const after = await this.listKeys();
      return {
        removed: removedIds.length > 0,
        removedIds,
        providers: after.providers,
        otherIntegrations: after.otherIntegrations,
      };
    });
  }
}

let defaultOpenCodeKeyManager: OpenCodeKeyManager | null = null;

export function getDefaultOpenCodeKeyManager(): OpenCodeKeyManager {
  if (!defaultOpenCodeKeyManager) {
    defaultOpenCodeKeyManager = new OpenCodeKeyManager();
  }
  return defaultOpenCodeKeyManager;
}
