/**
 * Operator-initiated vendor CLI account sign-in supervisor (T-1811).
 *
 * Security invariants:
 * - Vendor sign-in only: spawns each harness's own CLI login command inside its
 *   isolated account profile env (never reads, stores, or logs tokens/cookies/credentials).
 * - Browser capture uses a private 0700 temp shim directory so the vendor CLI never
 *   double-opens a browser and Gateway returns only a strictly allowlisted https:// URL
 *   for Lens to open in the operator's own browser via openExternal.
 * - Raw CLI stdout/stderr is never returned verbatim or logged; errors are redacted.
 * - Abandoned newly-staged pending_signin accounts are purged on cancel/failure/expiry;
 *   existing accounts being re-signed are never deleted.
 */
import { randomBytes } from "node:crypto";
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { Client } from "@libsql/client";
import { GatewayError, ValidationError } from "@server/api/http";
import { gatewayChangeBus } from "@server/store/changeBus";
import type { AccountsProviderPort, AccountView, PreparedLogin } from "./provider";
import { buildOpenCodeSpawnSpec, resolveOpenCodeBinary } from "./opencodeKeys";

export type LoginHarness = "claude" | "codex" | "antigravity" | "opencode" | "hermes";
export type LoginMode = "browser" | "device_code" | "terminal";
export type LoginState = "pending" | "succeeded" | "failed" | "expired" | "cancelled";

export interface LoginHarnessDescriptor {
  harness: LoginHarness;
  label: string;
  modes: LoginMode[];
  defaultMode: LoginMode;
}

export interface LoginSessionSnapshot {
  loginId: string;
  state: LoginState;
  harness: LoginHarness;
  mode: LoginMode;
  accountId: string;
  accountLabel?: string;
  expectedHandle?: string | null;
  account?: AccountView;
  url?: string;
  userCode?: string;
  argv?: string[];
  commandDisplay?: string;
  expiresAt: string;
  error?: string;
}

export interface StartLoginRequest {
  harness: string;
  label?: string;
  accountId?: string;
  proxyUrl?: string | null;
  preferDeviceCode?: boolean;
}

export interface StartLoginResponse extends LoginSessionSnapshot {
  ok: true;
}

interface HarnessCatalogEntry {
  harness: LoginHarness;
  label: string;
  binEnv: string;
  defaultBin: string;
  modes: LoginMode[];
  defaultMode: LoginMode;
}

const HARNESS_CATALOG: readonly HarnessCatalogEntry[] = [
  {
    harness: "claude",
    label: "Claude",
    binEnv: "NEXUS_ACCOUNTS_CLAUDE_BIN",
    defaultBin: "claude",
    modes: ["browser"],
    defaultMode: "browser",
  },
  {
    harness: "codex",
    label: "Codex",
    binEnv: "NEXUS_ACCOUNTS_CODEX_BIN",
    defaultBin: "codex",
    modes: ["browser", "device_code"],
    defaultMode: "browser",
  },
  {
    harness: "antigravity",
    label: "Antigravity",
    binEnv: "NEXUS_ACCOUNTS_AGY_BIN",
    defaultBin: "agy",
    modes: ["browser"],
    defaultMode: "browser",
  },
  {
    harness: "opencode",
    label: "OpenCode",
    binEnv: "NEXUS_ACCOUNTS_OPENCODE_BIN",
    defaultBin: "opencode",
    modes: ["device_code", "terminal"],
    defaultMode: "device_code",
  },
  {
    harness: "hermes",
    label: "Hermes",
    binEnv: "NEXUS_ACCOUNTS_HERMES_BIN",
    defaultBin: "hermes",
    modes: ["terminal"],
    defaultMode: "terminal",
  },
];

const DEFAULT_LOGIN_TTL_MS = 15 * 60 * 1000;
const DEFAULT_CAPTURE_TIMEOUT_MS = 12_000;
const TERMINAL_RETENTION_MS = 10 * 60 * 1000;
const MAX_PENDING_SESSIONS = 8;
const MAX_OUTPUT_BUFFER_BYTES = 32 * 1024;

const FORBIDDEN_URL_PATTERNS = [
  "access_token=",
  "refresh_token=",
  "id_token=",
  "api_key=",
  "apikey=",
  "client_secret=",
  "password=",
  "secret=",
  "authorization=",
  "bearer=",
  "sk-ant-",
  "sk-proj-",
];

export function canonicalLoginHarness(raw: string): LoginHarness | null {
  switch (raw.trim().toLowerCase()) {
    case "claude":
    case "claude-code":
      return "claude";
    case "codex":
      return "codex";
    case "antigravity":
    case "agy":
      return "antigravity";
    case "opencode":
      return "opencode";
    case "hermes":
      return "hermes";
    default:
      return null;
  }
}

/**
 * Syntactic-only validation for an optional outbound CLI proxy URL (T-1811).
 * Permits http://, https://, socks5://, socks5h:// with non-empty host and optional port;
 * refuses embedded user:pass@ credentials so proxy secrets are never stored or logged.
 */
export function validateProxyUrl(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed || trimmed.length > 512) {
    throw new ValidationError("proxyUrl must be 1..=512 characters");
  }
  if (/[\x00-\x1f\x7f\s]/.test(trimmed)) {
    throw new ValidationError("proxyUrl must not contain whitespace or control characters");
  }
  const sep = trimmed.indexOf("://");
  if (sep <= 0) {
    throw new ValidationError(
      "proxyUrl must include scheme (http://, https://, socks5://, or socks5h://)",
    );
  }
  const scheme = trimmed.slice(0, sep).toLowerCase();
  if (!["http", "https", "socks5", "socks5h"].includes(scheme)) {
    throw new ValidationError(
      `unsupported proxyUrl scheme '${trimmed.slice(0, sep)}' (expected http, https, socks5, or socks5h)`,
    );
  }
  const rest = trimmed.slice(sep + 3);
  const authority = rest.split(/[/?#]/, 1)[0] ?? "";
  if (!authority) {
    throw new ValidationError("proxyUrl must include a non-empty host");
  }
  if (authority.includes("@")) {
    throw new ValidationError("proxyUrl must not embed credentials (user:pass@)");
  }
  let host: string;
  let portStr: string | undefined;
  if (authority.startsWith("[")) {
    const closeIdx = authority.indexOf("]");
    if (closeIdx <= 1) {
      throw new ValidationError("proxyUrl has invalid IPv6 host");
    }
    host = authority.slice(1, closeIdx);
    const tail = authority.slice(closeIdx + 1);
    if (tail.length > 0) {
      if (!tail.startsWith(":")) {
        throw new ValidationError("proxyUrl has invalid characters after IPv6 host");
      }
      portStr = tail.slice(1);
    }
  } else {
    const lastColon = authority.lastIndexOf(":");
    if (lastColon !== -1) {
      host = authority.slice(0, lastColon);
      if (host.includes(":")) {
        throw new ValidationError("proxyUrl IPv6 hosts must be wrapped in brackets");
      }
      portStr = authority.slice(lastColon + 1);
    } else {
      host = authority;
    }
  }
  if (!host) {
    throw new ValidationError("proxyUrl host must not be empty");
  }
  if (portStr !== undefined) {
    if (!/^\d+$/.test(portStr)) {
      throw new ValidationError(`proxyUrl has invalid port '${portStr}'`);
    }
    const port = Number.parseInt(portStr, 10);
    if (!Number.isFinite(port) || port < 1 || port > 65535) {
      throw new ValidationError("proxyUrl port must be between 1 and 65535");
    }
  }
  return `${scheme}://${rest}`;
}

const ANSI_ESCAPE_RE = /\x1b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))/g;

export function stripAnsiEscapeCodes(text: string): string {
  return text.replace(ANSI_ESCAPE_RE, "");
}

const URL_WRAPPER_CHAR_RE = /^[()[\]<>"',;.]$/;

function trimSignInUrlToken(raw: string): string {
  let s = raw;
  for (;;) {
    const before = s;
    if (s.startsWith('\\"') || s.startsWith('^"')) {
      s = s.slice(2);
    } else if (s.length > 0 && URL_WRAPPER_CHAR_RE.test(s[0]!)) {
      s = s.slice(1);
    }
    if (s.endsWith('\\"') || s.endsWith('^"')) {
      s = s.slice(0, -2);
    } else if (s.length > 0 && URL_WRAPPER_CHAR_RE.test(s[s.length - 1]!)) {
      s = s.slice(0, -1);
    }
    if (s === before) break;
  }
  return s;
}

function normalizeCmdUrlEscapes(raw: string): string {
  // Pass 1: unescape cmd.exe caret-escaped URL/shell metacharacters (^&, ^%, ^=, ^(, ^)).
  const caretClean = raw.replace(/\^([&%=()])/g, "$1");
  // Pass 2: collapse cmd.exe doubled percent escapes (%%HH where HH are ASCII hex digits -> %HH).
  return caretClean.replace(/%%([0-9A-Fa-f]{2})/g, "%$1");
}

function percentDecodeOnce(input: string): string {
  return input.replace(/%([0-9A-Fa-f]{2})/g, (_m, hex: string) =>
    String.fromCharCode(Number.parseInt(hex, 16)),
  );
}

function hasExplicitDefaultPort(raw: string, protocol: string): boolean {
  const sep = raw.indexOf("://");
  if (sep < 0) return false;
  const authority = raw.slice(sep + 3).split(/[/?#]/, 1)[0] ?? "";
  if (protocol === "http:") return authority.endsWith(":80");
  if (protocol === "https:") return authority.endsWith(":443");
  return false;
}

function isLoopbackCallbackUrl(raw: string): boolean {
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    return false;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return false;
  if (parsed.username || parsed.password) return false;
  const hasValidPort =
    parsed.port !== ""
      ? Number.parseInt(parsed.port, 10) >= 1 && Number.parseInt(parsed.port, 10) <= 65535
      : hasExplicitDefaultPort(raw, parsed.protocol);
  if (!hasValidPort) return false;
  const host = parsed.hostname.toLowerCase();
  return host === "localhost" || host === "127.0.0.1" || host === "[::1]" || host === "::1";
}

function hasLocalhostRedirectUri(parsed: URL): boolean {
  const values = parsed.searchParams.getAll("redirect_uri");
  if (values.length === 0) return false;
  return values.every((val) => isLoopbackCallbackUrl(val));
}

export function extractSafeSignInUrl(text: string, harness?: LoginHarness): string | null {
  const tokens = stripAnsiEscapeCodes(text).split(/\s+/);
  for (const raw of tokens) {
    const cleaned = normalizeCmdUrlEscapes(trimSignInUrlToken(raw));
    if (!cleaned.startsWith("https://") || cleaned.length <= "https://a.b".length) {
      continue;
    }
    if (
      cleaned.length > 2048 ||
      cleaned.includes("\\") ||
      cleaned.includes("^") ||
      /[\x00-\x1f\x7f]/.test(cleaned)
    ) {
      continue;
    }
    const lowerRaw = cleaned.toLowerCase();
    const decoded1 = percentDecodeOnce(cleaned).toLowerCase();
    const decoded2 = percentDecodeOnce(decoded1).toLowerCase();
    if (
      FORBIDDEN_URL_PATTERNS.some(
        (pat) => lowerRaw.includes(pat) || decoded1.includes(pat) || decoded2.includes(pat),
      )
    ) {
      continue;
    }
    let parsed: URL;
    try {
      parsed = new URL(cleaned);
      if (parsed.protocol !== "https:" || !parsed.hostname) continue;
      if (parsed.username || parsed.password || parsed.port === "0") continue;
    } catch {
      continue;
    }
    if (harness === "claude" && !hasLocalhostRedirectUri(parsed)) {
      continue;
    }
    return cleaned;
  }
  return null;
}

export function extractDeviceCode(text: string): string | null {
  const plain = stripAnsiEscapeCodes(text);
  // First check explicit device-verification URL query parameters (e.g. OpenCode's
  // `https://opencode.ai/console/device?user_code=ABCD-EFGH`).
  const queryMatch = plain.match(/[?&]user_code=([A-Z0-9]{4,5}-[A-Z0-9]{4,5})\b/i);
  if (queryMatch?.[1]) {
    const candidate = queryMatch[1].toUpperCase();
    if (/[A-Z]/.test(candidate)) {
      return candidate;
    }
  }
  const lower = plain.toLowerCase();
  const hasContext = ["code", "enter", "device", "verify", "activation", "one-time"].some((w) =>
    lower.includes(w),
  );
  if (!hasContext) return null;
  const matches = plain.match(/\b[A-Z0-9]{4,5}-[A-Z0-9]{4,5}\b/g);
  if (!matches) return null;
  for (const candidate of matches) {
    // Reject obvious non-code tokens like years/versions (all digits on left + right is still allowed
    // since Codex emits codes like 7615-T58A5, so require at least one ASCII uppercase letter).
    if (/[A-Z]/.test(candidate)) {
      return candidate;
    }
  }
  return null;
}

export function sanitizeLoginError(raw: string): string {
  const redacted = stripAnsiEscapeCodes(raw)
    .replace(/\bBearer\s+[A-Za-z0-9._\-+/=]{8,}/gi, "Bearer [REDACTED]")
    .replace(/\bsk-(?:ant|proj|live|test)?-[A-Za-z0-9_\-]{8,}/gi, "[REDACTED]")
    .replace(/\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{6,}/g, "[REDACTED]")
    .replace(
      /([?&](?:access_token|refresh_token|id_token|api_key|apikey|client_secret|password|secret|token)=)[^&\s]+/gi,
      "$1[REDACTED]",
    )
    .replace(/[\r\n]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (!redacted) return "sign-in failed";
  return redacted.length > 240 ? `${redacted.slice(0, 237)}...` : redacted;
}

/** Why a vendor sign-in ended without success, in words a person can act on. */
export function describeSignInEnd(
  harness: LoginHarness,
  output: string,
  code: number | null,
  signal: NodeJS.Signals | null,
): string {
  const label = HARNESS_CATALOG.find((h) => h.harness === harness)?.label ?? harness;
  const lines = stripAnsiEscapeCodes(output).split(/\r?\n/).map((line) => line.trim());
  const reported = lines.filter((line) => /^(error|failed)\b/i.test(line)).pop();
  if (reported && /access_denied/i.test(reported)) {
    return `The ${label} sign-in was declined in the browser. Start the sign-in again.`;
  }
  if (reported && /timed? ?out|deadline exceeded/i.test(reported)) {
    return `${label} stopped waiting for the browser. Start the sign-in again.`;
  }
  const detail =
    reported?.replace(/^error:\s*/i, "").replace(/\S+@\S+/g, "[address]") ??
    (signal ? `the program was stopped (${signal})` : `the program ended with code ${code ?? "unknown"}`);
  return `The ${label} sign-in ended before it was complete: ${detail}. Start the sign-in again.`;
}

function isExecutableFile(
  candidate: string,
  platform: NodeJS.Platform = process.platform,
): boolean {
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

export function resolveHarnessBinary(
  harness: LoginHarness,
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): string | null {
  if (harness === "opencode") {
    return resolveOpenCodeBinary(env, platform);
  }
  const entry = HARNESS_CATALOG.find((h) => h.harness === harness);
  if (!entry) return null;
  const override = findEnvValue(env, entry.binEnv, platform)?.trim();
  if (override) {
    const isAbs = platform === "win32" ? path.win32.isAbsolute(override) || path.posix.isAbsolute(override) : path.isAbsolute(override);
    if (isAbs) {
      return isExecutableFile(override, platform) ? override : null;
    }
    return resolveOnPath(override, env, platform);
  }
  return resolveOnPath(entry.defaultBin, env, platform);
}

function findEnvValue(
  env: NodeJS.ProcessEnv,
  wanted: string,
  platform: NodeJS.Platform,
): string | undefined {
  if (platform !== "win32") {
    return env[wanted];
  }
  const lower = wanted.toLowerCase();
  for (const [key, val] of Object.entries(env)) {
    if (key.toLowerCase() === lower) {
      return val;
    }
  }
  return undefined;
}

function resolveOnPath(
  binName: string,
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform = process.platform,
): string | null {
  const pathDelim = platform === "win32" ? ";" : ":";
  const pathEnv = findEnvValue(env, "PATH", platform) ?? "";
  const home =
    findEnvValue(env, "HOME", platform) ||
    findEnvValue(env, "USERPROFILE", platform) ||
    os.homedir();
  const dirs = [
    ...pathEnv
      .split(pathDelim)
      .map((s) => (platform === "win32" ? s.trim().replace(/^"+|"+$/g, "") : s))
      .filter(Boolean),
    path.join(home, ".local", "bin"),
    path.join(home, ".bun", "bin"),
  ];
  if (platform === "win32") {
    const appData = findEnvValue(env, "APPDATA", platform)?.trim();
    if (appData) {
      dirs.push(path.join(appData, "npm"));
    }
  }
  const seen = new Set<string>();
  for (const dir of dirs) {
    const dedupeKey = platform === "win32" ? dir.toLowerCase() : dir;
    if (seen.has(dedupeKey)) continue;
    seen.add(dedupeKey);
    if (platform === "win32") {
      for (const ext of ["exe", "cmd", "bat"]) {
        const withExt = path.join(dir, `${binName}.${ext}`);
        if (isExecutableFile(withExt, platform)) {
          return withExt;
        }
      }
    }
    const full = path.join(dir, binName);
    if (isExecutableFile(full, platform)) {
      return full;
    }
  }
  return null;
}

/**
 * Discover harnesses registered and installed on this node for the Add Account picker (T-1811).
 * Uninstalled or unregistered harnesses (e.g. unused Hermes) are omitted entirely.
 */
export async function discoverRegisteredLoginHarnesses(opts: {
  provider: AccountsProviderPort;
  canonicalDb?: () => Client | Promise<Client>;
  env?: NodeJS.ProcessEnv;
}): Promise<LoginHarnessDescriptor[]> {
  const env = opts.env ?? process.env;
  const installed = HARNESS_CATALOG.filter((h) => resolveHarnessBinary(h.harness, env) !== null);
  if (installed.length === 0) return [];

  const registered = new Set<LoginHarness>();

  const envRegistered = env.NEXUS_REGISTERED_HARNESSES?.trim();
  if (envRegistered) {
    for (const raw of envRegistered.split(",")) {
      const c = canonicalLoginHarness(raw);
      if (c) registered.add(c);
    }
  }

  if (opts.canonicalDb) {
    try {
      const db = await opts.canonicalDb();
      const rs = await db.execute(
        "SELECT DISTINCT harness FROM core_shared_runtime_status_v1 WHERE harness IS NOT NULL AND harness != ''",
      );
      for (const row of rs.rows) {
        const raw = typeof row.harness === "string" ? row.harness : String(row[0] ?? "");
        const c = canonicalLoginHarness(raw);
        if (c) registered.add(c);
      }
    } catch {
      // Ignore if canonicalDb is absent or lacks runtime_descriptors in minimal test setups.
    }
  }

  try {
    const listed = await opts.provider.listAccounts();
    for (const acc of listed.accounts) {
      if (acc.status === "active") {
        const c = canonicalLoginHarness(acc.harness);
        if (c) registered.add(c);
      }
    }
  } catch {
    // Best-effort: if accounts list fails, fall back cleanly below.
  }

  // Filter strictly to registered harnesses when the node has any registered/active harnesses;
  // on a brand-new empty node (zero runtimes and zero active accounts), expose installed harnesses.
  const visible =
    registered.size > 0
      ? installed.filter((h) => registered.has(h.harness))
      : installed;

  return visible.map((h) => ({
    harness: h.harness,
    label: h.label,
    modes: [...h.modes],
    defaultMode: h.defaultMode,
  }));
}

interface InternalLoginSession {
  loginId: string;
  harness: LoginHarness;
  mode: LoginMode;
  accountId: string;
  created: boolean;
  initialAuthRevision: number;
  state: LoginState;
  accountLabel?: string;
  expectedHandle?: string | null;
  account?: AccountView;
  url?: string;
  userCode?: string;
  argv?: string[];
  commandDisplay?: string;
  expiresAtMs: number;
  expiresAt: string;
  finishedAtMs?: number;
  error?: string;
  child?: ChildProcess;
  shimDir?: string;
  ttlTimer?: ReturnType<typeof setTimeout>;
  provider: AccountsProviderPort;
}

export interface AccountLoginManagerOptions {
  ttlMs?: number;
  captureTimeoutMs?: number;
  env?: NodeJS.ProcessEnv;
  platform?: NodeJS.Platform;
}

export class AccountLoginManager {
  private readonly sessions = new Map<string, InternalLoginSession>();
  private readonly ttlMs: number;
  private readonly captureTimeoutMs: number;
  private readonly env: NodeJS.ProcessEnv;
  private readonly platform: NodeJS.Platform;

  constructor(opts: AccountLoginManagerOptions = {}) {
    this.ttlMs = opts.ttlMs ?? DEFAULT_LOGIN_TTL_MS;
    this.captureTimeoutMs = opts.captureTimeoutMs ?? DEFAULT_CAPTURE_TIMEOUT_MS;
    this.env = opts.env ?? process.env;
    this.platform = opts.platform ?? process.platform;
  }

  async start(
    provider: AccountsProviderPort,
    req: StartLoginRequest,
  ): Promise<StartLoginResponse> {
    this.pruneExpiredTerminalSessions();

    const harness = canonicalLoginHarness(req.harness);
    if (!harness) {
      throw new ValidationError(
        `unsupported harness '${req.harness}' (expected claude, codex, antigravity, opencode, or hermes)`,
      );
    }

    const cleanProxy =
      req.proxyUrl === undefined
        ? undefined
        : req.proxyUrl === null || req.proxyUrl.trim() === ""
          ? null
          : validateProxyUrl(req.proxyUrl);

    if (!provider.prepareLogin || !provider.completeLogin || !provider.abortPendingLogin) {
      throw new GatewayError(503, "installed accounts provider does not support login flows");
    }

    const binPath = resolveHarnessBinary(harness, this.env, this.platform);
    if (!binPath) {
      throw new GatewayError(400, `${harness} CLI is not installed on this node`);
    }

    const pendingCount = [...this.sessions.values()].filter((s) => s.state === "pending").length;
    if (pendingCount >= MAX_PENDING_SESSIONS) {
      throw new GatewayError(429, "too many concurrent account sign-in flows in progress");
    }

    // Cancel any prior pending login targeting the exact same existing accountId.
    if (req.accountId) {
      for (const existing of this.sessions.values()) {
        if (existing.state === "pending" && existing.accountId === req.accountId) {
          await this.cancel(existing.loginId);
        }
      }
    }

    const prepared = await provider.prepareLogin({
      harness,
      label: req.label,
      accountId: req.accountId,
      proxyUrl: cleanProxy,
    });

    const loginId = `login_${randomBytes(12).toString("hex")}`;
    const expiresAtMs = Date.now() + this.ttlMs;
    const expiresAt = new Date(expiresAtMs).toISOString();

    if (harness === "hermes") {
      const cliSubcommand = provider.getCliSubcommand?.()?.trim() ?? "";
      if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(cliSubcommand)) {
        throw new GatewayError(
          503,
          "enabled accounts provider does not declare a valid CLI subcommand for terminal sign-in",
        );
      }
      const argv = ["nexus", cliSubcommand, "signin", prepared.account.id];
      const session: InternalLoginSession = {
        loginId,
        harness,
        mode: "terminal",
        accountId: prepared.account.id,
        created: prepared.created,
        initialAuthRevision: prepared.account.authRevision,
        state: "pending",
        accountLabel: prepared.account.label,
        expectedHandle: prepared.account.expectedHandle ?? null,
        argv,
        commandDisplay: argv.join(" "),
        expiresAtMs,
        expiresAt,
        provider,
      };
      this.armTtlTimer(session);
      this.sessions.set(loginId, session);
      return { ok: true, ...this.toSnapshot(session) };
    }

    // Headed browser or device_code flow for claude, codex, antigravity, and opencode.
    const wantDeviceCode =
      harness === "opencode" || (harness === "codex" && Boolean(req.preferDeviceCode));
    try {
      const launched = await this.launchVendorFlowWithFallback(
        provider,
        loginId,
        harness,
        binPath,
        prepared,
        wantDeviceCode,
        expiresAtMs,
        expiresAt,
      );
      this.armTtlTimer(launched);
      this.sessions.set(loginId, launched);
      return { ok: true, ...this.toSnapshot(launched) };
    } catch (err) {
      if (prepared.created) {
        await provider.abortPendingLogin(prepared.account.id).catch(() => undefined);
      }
      throw err;
    }
  }

  async getStatus(loginId: string): Promise<LoginSessionSnapshot> {
    this.pruneExpiredTerminalSessions();
    const session = this.sessions.get(loginId);
    if (!session) {
      throw new GatewayError(404, `login session '${loginId}' not found`);
    }

    if (session.state === "pending" && Date.now() >= session.expiresAtMs) {
      await this.expireSession(session);
      return this.toSnapshot(session);
    }

    if (session.state === "pending" && session.mode === "terminal") {
      try {
        const detail = await session.provider.getAccount(session.accountId);
        const becameActive =
          detail.status === "active" &&
          (session.created || detail.authRevision > session.initialAuthRevision);
        if (becameActive) {
          this.clearTtlTimer(session);
          session.state = "succeeded";
          session.account = detail;
          session.accountLabel = detail.label;
          session.expectedHandle = detail.expectedHandle ?? null;
          session.finishedAtMs = Date.now();
          gatewayChangeBus.publish("account-roster");
        }
      } catch {
        // Keep pending while terminal flow is still in progress.
      }
    }

    return this.toSnapshot(session);
  }

  async cancel(loginId: string): Promise<LoginSessionSnapshot> {
    const session = this.sessions.get(loginId);
    if (!session) {
      throw new GatewayError(404, `login session '${loginId}' not found`);
    }
    if (session.state === "pending") {
      this.clearTtlTimer(session);
      session.state = "cancelled";
      session.error = "The sign-in was cancelled.";
      session.finishedAtMs = Date.now();
      this.terminateChild(session);
      this.cleanupShimDir(session);
      if (session.created && session.provider.abortPendingLogin) {
        await session.provider.abortPendingLogin(session.accountId).catch(() => undefined);
      }
    }
    return this.toSnapshot(session);
  }

  isSigningIn(accountId: string): boolean {
    this.pruneExpiredTerminalSessions();
    const now = Date.now();
    for (const session of this.sessions.values()) {
      if (
        session.accountId === accountId &&
        session.state === "pending" &&
        now < session.expiresAtMs
      ) {
        return true;
      }
    }
    return false;
  }

  async disposeAll(): Promise<void> {
    const pending = [...this.sessions.values()];
    for (const s of pending) {
      this.clearTtlTimer(s);
      this.terminateChild(s);
      this.cleanupShimDir(s);
    }
    this.sessions.clear();
  }

  private async launchVendorFlowWithFallback(
    provider: AccountsProviderPort,
    loginId: string,
    harness: LoginHarness,
    binPath: string,
    prepared: PreparedLogin,
    wantDeviceCode: boolean,
    expiresAtMs: number,
    expiresAt: string,
  ): Promise<InternalLoginSession> {
    if (harness === "codex" && !wantDeviceCode) {
      try {
        return await this.spawnAndCaptureVendorFlow(
          provider,
          loginId,
          harness,
          binPath,
          ["login"],
          "browser",
          prepared,
          expiresAtMs,
          expiresAt,
        );
      } catch (err) {
        const msg = err instanceof Error ? err.message.toLowerCase() : "";
        const portBusy =
          msg.includes("1455") ||
          msg.includes("address already in use") ||
          msg.includes("eaddrinuse") ||
          msg.includes("bind");
        if (!portBusy) throw err;
        return this.spawnAndCaptureVendorFlow(
          provider,
          loginId,
          harness,
          binPath,
          ["login", "--device-auth"],
          "device_code",
          prepared,
          expiresAtMs,
          expiresAt,
        );
      }
    }

    const args =
      harness === "claude"
        ? ["auth", "login"]
        : harness === "codex"
          ? ["login", "--device-auth"]
          : harness === "opencode"
            ? ["auth", "login", "opencode", "--method", "device", "--standalone"]
            : ["login"];
    const mode: LoginMode = wantDeviceCode ? "device_code" : "browser";
    return this.spawnAndCaptureVendorFlow(
      provider,
      loginId,
      harness,
      binPath,
      args,
      mode,
      prepared,
      expiresAtMs,
      expiresAt,
    );
  }

  private async spawnAndCaptureVendorFlow(
    provider: AccountsProviderPort,
    loginId: string,
    harness: LoginHarness,
    binPath: string,
    args: string[],
    mode: LoginMode,
    prepared: PreparedLogin,
    expiresAtMs: number,
    expiresAt: string,
  ): Promise<InternalLoginSession> {
    const { shimDir, captureScript } = createBrowserCaptureShim(this.platform);
    const capturedUrlFile = path.join(shimDir, "captured-url.txt");

    const childEnv = this.buildScrubbedLoginEnv(
      harness,
      prepared,
      shimDir,
      captureScript,
    );

    const session: InternalLoginSession = {
      loginId,
      harness,
      mode,
      accountId: prepared.account.id,
      created: prepared.created,
      initialAuthRevision: prepared.account.authRevision,
      state: "pending",
      accountLabel: prepared.account.label,
      expectedHandle: prepared.account.expectedHandle ?? null,
      expiresAtMs,
      expiresAt,
      shimDir,
      provider,
    };

    const spawnSpec = buildOpenCodeSpawnSpec(binPath, args, this.platform);
    const child = spawn(spawnSpec.command, spawnSpec.spawnArgs, {
      env: childEnv,
      stdio: ["ignore", "pipe", "pipe"],
      detached: this.platform !== "win32",
      windowsHide: true,
      windowsVerbatimArguments: spawnSpec.windowsVerbatimArguments,
    });
    session.child = child;

    let outputBuf = "";
    const appendOutput = (chunk: Buffer) => {
      if (outputBuf.length >= MAX_OUTPUT_BUFFER_BYTES) return;
      const slice = chunk.toString("utf8");
      outputBuf += slice.slice(0, MAX_OUTPUT_BUFFER_BYTES - outputBuf.length);
    };

    return new Promise<InternalLoginSession>((resolve, reject) => {
      let settledStart = false;
      let captureTimer: ReturnType<typeof setTimeout> | undefined;
      let shimPoll: ReturnType<typeof setInterval> | undefined;

      const clearStartWatches = () => {
        if (captureTimer) clearTimeout(captureTimer);
        if (shimPoll) clearInterval(shimPoll);
        captureTimer = undefined;
        shimPoll = undefined;
      };

      const checkReady = () => {
        if (settledStart) return;
        let capturedUrl = session.url;
        if (!capturedUrl) {
          try {
            if (fs.existsSync(capturedUrlFile)) {
              const rawFile = fs.readFileSync(capturedUrlFile, "utf8");
              if (rawFile.endsWith("\n")) {
                capturedUrl = extractSafeSignInUrl(rawFile, harness) ?? undefined;
              }
            }
          } catch {
            // Ignore transient shim read errors.
          }
        }
        if (!capturedUrl) {
          // Only finished lines: the output can arrive cut in the middle of the address.
          const finished = outputBuf.slice(0, outputBuf.lastIndexOf("\n") + 1);
          capturedUrl = extractSafeSignInUrl(finished, harness) ?? undefined;
        }
        if (capturedUrl) {
          session.url = capturedUrl;
        }

        if (mode === "device_code") {
          const code =
            session.userCode ??
            extractDeviceCode(outputBuf) ??
            (session.url ? extractDeviceCode(session.url) : null) ??
            undefined;
          if (code) session.userCode = code;
          if (session.url && session.userCode) {
            settledStart = true;
            clearStartWatches();
            resolve(session);
          }
          return;
        }

        if (session.url) {
          settledStart = true;
          clearStartWatches();
          resolve(session);
        }
      };

      child.stdout?.on("data", (chunk: Buffer) => {
        appendOutput(chunk);
        checkReady();
      });
      child.stderr?.on("data", (chunk: Buffer) => {
        appendOutput(chunk);
        checkReady();
      });

      shimPoll = setInterval(checkReady, 100);
      shimPoll.unref?.();

      captureTimer = setTimeout(() => {
        if (settledStart) return;
        settledStart = true;
        clearStartWatches();
        let rawCaptured = "";
        try {
          if (fs.existsSync(capturedUrlFile)) {
            rawCaptured = fs.readFileSync(capturedUrlFile, "utf8");
          }
        } catch {
          // Ignore transient read error on timeout.
        }
        const sawNonLocalClaudeUrl =
          harness === "claude" &&
          (extractSafeSignInUrl(rawCaptured) !== null || extractSafeSignInUrl(outputBuf) !== null);
        session.state = "failed";
        this.terminateChild(session);
        this.cleanupShimDir(session);
        const secs = Math.round(this.captureTimeoutMs / 1000);
        const detail =
          mode === "device_code"
            ? `${harness} login did not emit a device sign-in URL and code within ${secs}s`
            : harness === "claude" && sawNonLocalClaudeUrl
              ? `Claude sign-in did not open a local callback address within ${secs}s (only a manual paste-code link was shown). Start the sign-in again.`
              : harness === "claude"
                ? `Claude sign-in did not provide a local callback address within ${secs}s. Start the sign-in again.`
                : `${harness} login did not emit a sign-in URL within ${secs}s`;
        reject(new GatewayError(502, detail));
      }, this.captureTimeoutMs);
      captureTimer.unref?.();

      child.on("error", (err) => {
        if (!settledStart) {
          settledStart = true;
          clearStartWatches();
          session.state = "failed";
          this.cleanupShimDir(session);
          reject(new GatewayError(502, sanitizeLoginError(`failed launching ${harness} login: ${err.message}`)));
          return;
        }
        if (session.state === "pending") {
          void this.failPendingSession(session, `sign-in process error: ${err.message}`);
        }
      });

      child.on("close", (code, signal) => {
        if (!settledStart) {
          settledStart = true;
          clearStartWatches();
          this.cleanupShimDir(session);
          if (code === 0) {
            // CLI exited 0 immediately (e.g., already signed in inside this home) -> verify cleanly.
            void this.completeAfterExit(session)
              .then(() => resolve(session))
              .catch((err) => reject(err));
            return;
          }
          const summary = sanitizeLoginError(
            outputBuf || `${harness} login exited with status ${code ?? signal ?? "unknown"}`,
          );
          reject(new GatewayError(502, summary));
          return;
        }

        if (session.state !== "pending") {
          this.cleanupShimDir(session);
          return;
        }
        if (code === 0) {
          void this.completeAfterExit(session);
        } else {
          const reason = describeSignInEnd(harness, outputBuf, code, signal);
          void this.failPendingSession(session, reason);
        }
      });
    });
  }

  private async completeAfterExit(session: InternalLoginSession): Promise<void> {
    this.clearTtlTimer(session);
    this.cleanupShimDir(session);
    if (session.state !== "pending") return;
    try {
      if (!session.provider.completeLogin) {
        throw new Error("accounts provider missing completeLogin");
      }
      const account = await session.provider.completeLogin(session.accountId);
      if (session.state !== "pending") return;
      session.state = "succeeded";
      session.account = account;
      session.accountLabel = account.label;
      session.expectedHandle = account.expectedHandle ?? null;
      session.finishedAtMs = Date.now();
      gatewayChangeBus.publish("account-roster");
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      await this.failPendingSession(session, msg.replace(/^probe failed: /, ""));
    }
  }

  private async failPendingSession(session: InternalLoginSession, reason: string): Promise<void> {
    if (session.state !== "pending") return;
    this.clearTtlTimer(session);
    session.state = "failed";
    session.error = sanitizeLoginError(reason);
    session.finishedAtMs = Date.now();
    this.terminateChild(session);
    this.cleanupShimDir(session);
    if (session.created && session.provider.abortPendingLogin) {
      await session.provider.abortPendingLogin(session.accountId).catch(() => undefined);
    }
  }

  private async expireSession(session: InternalLoginSession): Promise<void> {
    if (session.state !== "pending") return;
    this.clearTtlTimer(session);
    session.state = "expired";
    session.error = "The sign-in was not finished in time. Start the sign-in again.";
    session.finishedAtMs = Date.now();
    this.terminateChild(session);
    this.cleanupShimDir(session);
    if (session.created && session.provider.abortPendingLogin) {
      await session.provider.abortPendingLogin(session.accountId).catch(() => undefined);
    }
  }

  private armTtlTimer(session: InternalLoginSession): void {
    const delay = Math.max(50, session.expiresAtMs - Date.now());
    session.ttlTimer = setTimeout(() => {
      void this.expireSession(session);
    }, delay);
    session.ttlTimer.unref?.();
  }

  private clearTtlTimer(session: InternalLoginSession): void {
    if (session.ttlTimer) {
      clearTimeout(session.ttlTimer);
      session.ttlTimer = undefined;
    }
  }

  private buildScrubbedLoginEnv(
    harness: LoginHarness,
    prepared: PreparedLogin,
    shimDir: string,
    captureScript: string,
  ): NodeJS.ProcessEnv {
    return buildScrubbedLoginEnv({
      sourceEnv: this.env,
      harness,
      prepared,
      shimDir,
      captureScript,
      platform: this.platform,
    });
  }

  private terminateChild(session: InternalLoginSession): void {
    const child = session.child;
    session.child = undefined;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const pid = child.pid;
    if (pid && process.platform === "win32") {
      try {
        const killer = spawn("taskkill", ["/PID", String(pid), "/T", "/F"], {
          detached: false,
          stdio: "ignore",
          windowsHide: true,
        });
        killer.on("error", () => {
          try {
            child.kill();
          } catch {
            // Process already exited.
          }
        });
        killer.unref();
      } catch {
        try {
          child.kill();
        } catch {
          // Process already exited.
        }
      }
      return;
    }
    try {
      if (pid) {
        process.kill(-pid, "SIGTERM");
      } else {
        child.kill("SIGTERM");
      }
    } catch {
      try {
        child.kill("SIGTERM");
      } catch {
        // Process already exited.
      }
    }
    const forceKill = setTimeout(() => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      try {
        if (pid) {
          process.kill(-pid, "SIGKILL");
        } else {
          child.kill("SIGKILL");
        }
      } catch {
        // Already exited.
      }
    }, 500);
    forceKill.unref?.();
  }

  private cleanupShimDir(session: InternalLoginSession): void {
    const dir = session.shimDir;
    session.shimDir = undefined;
    if (!dir) return;
    try {
      fs.rmSync(dir, { recursive: true, force: true });
    } catch {
      // Best-effort cleanup of temp shim dir.
    }
  }

  private pruneExpiredTerminalSessions(): void {
    const now = Date.now();
    for (const [id, session] of this.sessions.entries()) {
      if (
        session.state !== "pending" &&
        session.finishedAtMs !== undefined &&
        now - session.finishedAtMs > TERMINAL_RETENTION_MS
      ) {
        this.sessions.delete(id);
      }
    }
  }

  private toSnapshot(session: InternalLoginSession): LoginSessionSnapshot {
    const snap: LoginSessionSnapshot = {
      loginId: session.loginId,
      state: session.state,
      harness: session.harness,
      mode: session.mode,
      accountId: session.accountId,
      expiresAt: session.expiresAt,
    };
    if (session.accountLabel !== undefined) snap.accountLabel = session.accountLabel;
    if (session.expectedHandle !== undefined) snap.expectedHandle = session.expectedHandle;
    if (session.account !== undefined) snap.account = session.account;
    if (session.url !== undefined) snap.url = session.url;
    if (session.userCode !== undefined) snap.userCode = session.userCode;
    if (session.argv !== undefined) snap.argv = session.argv;
    if (session.commandDisplay !== undefined) snap.commandDisplay = session.commandDisplay;
    if (session.error !== undefined) snap.error = session.error;
    return snap;
  }
}

const WINDOWS_REQUIRED_ENV_KEYS = [
  "SystemRoot",
  "SYSTEMROOT",
  "ComSpec",
  "COMSPEC",
  "PATHEXT",
  "TEMP",
  "TMP",
  "USERPROFILE",
  "APPDATA",
  "LOCALAPPDATA",
  "HOMEDRIVE",
  "HOMEPATH",
  "ProgramData",
  "PROGRAMDATA",
  "WINDIR",
  "OS",
  "NUMBER_OF_PROCESSORS",
  "PROCESSOR_ARCHITECTURE",
  "SSL_CERT_FILE",
  "SSL_CERT_DIR",
] as const;

const XDG_ENV_KEYS = [
  "XDG_DATA_HOME",
  "XDG_CONFIG_HOME",
  "XDG_CACHE_HOME",
  "XDG_STATE_HOME",
] as const;

export const WINDOWS_BROWSER_CAPTURE_CMD =
  "@echo off\r\n" +
  "setlocal DisableDelayedExpansion\r\n" +
  'set "OUT=%~dp0captured-url.txt"\r\n' +
  "setlocal EnableDelayedExpansion\r\n" +
  'set "LINE=!CMDCMDLINE!"\r\n' +
  'if defined LINE if not "!LINE:https://=!"=="!LINE!" goto got_cmd\r\n' +
  "endlocal\r\n" +
  ":loop\r\n" +
  'if "%~1"=="" goto done\r\n' +
  'set "ARG=%~1"\r\n' +
  "setlocal EnableDelayedExpansion\r\n" +
  '>> "!OUT!" echo(!ARG!\r\n' +
  "endlocal\r\n" +
  "shift\r\n" +
  "goto loop\r\n" +
  ":got_cmd\r\n" +
  'set "LINE=!LINE:^&=&!"\r\n' +
  '>> "!OUT!" echo(!LINE!\r\n' +
  "endlocal\r\n" +
  ":done\r\n" +
  "exit /b 0\r\n";

export function createBrowserCaptureShim(
  platform: NodeJS.Platform = process.platform,
): { shimDir: string; captureScript: string } {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-login-shim-"));
  if (platform !== "win32") {
    fs.chmodSync(dir, 0o700);
  }
  if (platform === "win32") {
    const captureScript = path.join(dir, "capture-browser.cmd");
    fs.writeFileSync(captureScript, WINDOWS_BROWSER_CAPTURE_CMD, { mode: 0o700 });
    return { shimDir: dir, captureScript };
  }
  const outFile = path.join(dir, "captured-url.txt");
  const captureScript = path.join(dir, "capture-browser.sh");
  const scriptBody = `#!/bin/sh\nprintf '%s\\n' "$@" > ${JSON.stringify(outFile)}\nexit 0\n`;
  fs.writeFileSync(captureScript, scriptBody, { mode: 0o700 });
  for (const alias of ["xdg-open", "open"]) {
    const aliasPath = path.join(dir, alias);
    fs.writeFileSync(
      aliasPath,
      `#!/bin/sh\nexec ${JSON.stringify(captureScript)} "$@"\n`,
      { mode: 0o700 },
    );
  }
  return { shimDir: dir, captureScript };
}

export function buildScrubbedLoginEnv(opts: {
  sourceEnv: NodeJS.ProcessEnv;
  harness: LoginHarness;
  prepared: PreparedLogin;
  shimDir: string;
  captureScript: string;
  platform?: NodeJS.Platform;
}): NodeJS.ProcessEnv {
  const { sourceEnv, harness, prepared, shimDir, captureScript } = opts;
  const platform = opts.platform ?? process.platform;
  const pathDelim = platform === "win32" ? ";" : ":";
  const pathMod = platform === "win32" ? path.win32 : path.posix;
  const basePath =
    sourceEnv.PATH ??
    sourceEnv.Path ??
    (platform === "win32" ? "" : "/usr/local/bin:/usr/bin:/bin");
  const hostHome =
    prepared.hostHome || sourceEnv.HOME || sourceEnv.USERPROFILE || os.homedir();

  const env: NodeJS.ProcessEnv = {
    PATH: basePath ? `${shimDir}${pathDelim}${basePath}` : shimDir,
    HOME: hostHome,
    BROWSER: captureScript,
    AGY_CLI_DISABLE_AUTO_UPDATE: "1",
  };

  if (platform === "win32") {
    for (const key of WINDOWS_REQUIRED_ENV_KEYS) {
      const val = sourceEnv[key];
      if (val !== undefined && val !== "") {
        env[key] = val;
      }
    }
    if (!env.USERPROFILE) {
      env.USERPROFILE = hostHome;
    }
  }

  for (const key of XDG_ENV_KEYS) {
    const val = sourceEnv[key];
    if (val !== undefined && val !== "") {
      env[key] = val;
    }
  }

  if (sourceEnv.SSH_AUTH_SOCK) env.SSH_AUTH_SOCK = sourceEnv.SSH_AUTH_SOCK;
  if (sourceEnv.GIT_CONFIG_GLOBAL) {
    env.GIT_CONFIG_GLOBAL = sourceEnv.GIT_CONFIG_GLOBAL;
  } else {
    const hostGit = pathMod.join(hostHome, ".gitconfig");
    try {
      if (fs.statSync(hostGit).isFile()) env.GIT_CONFIG_GLOBAL = hostGit;
    } catch {
      // Optional host gitconfig.
    }
  }
  if (sourceEnv.DISPLAY) env.DISPLAY = sourceEnv.DISPLAY;
  if (sourceEnv.WAYLAND_DISPLAY) env.WAYLAND_DISPLAY = sourceEnv.WAYLAND_DISPLAY;
  if (harness === "antigravity" && !env.DISPLAY && !env.WAYLAND_DISPLAY) {
    // Ensure agy chooses localhost OAuth callback mode instead of manual stdin code paste.
    env.DISPLAY = ":0";
  }
  for (const k of prepared.envUnset) {
    delete env[k];
  }
  for (const [k, v] of Object.entries(prepared.envOverrides)) {
    if (!k.startsWith("NEXUS_")) {
      env[k] = v;
    }
  }
  if (prepared.account.proxyUrl) {
    env.HTTPS_PROXY = prepared.account.proxyUrl;
    env.HTTP_PROXY = prepared.account.proxyUrl;
    env.ALL_PROXY = prepared.account.proxyUrl;
    const existingNoProxy = sourceEnv.NO_PROXY ?? sourceEnv.no_proxy ?? "";
    const parts = existingNoProxy
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    for (const loopback of ["127.0.0.1", "localhost", "::1"]) {
      if (!parts.some((p) => p.toLowerCase() === loopback)) {
        parts.push(loopback);
      }
    }
    const noProxy = parts.join(",");
    env.NO_PROXY = noProxy;
    env.no_proxy = noProxy;
  }
  return env;
}

let defaultLoginManager: AccountLoginManager | undefined;

export function getDefaultAccountLoginManager(): AccountLoginManager {
  if (!defaultLoginManager) {
    defaultLoginManager = new AccountLoginManager();
  }
  return defaultLoginManager;
}
