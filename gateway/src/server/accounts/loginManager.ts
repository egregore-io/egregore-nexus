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
    modes: ["terminal"],
    defaultMode: "terminal",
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

export function extractSafeSignInUrl(text: string): string | null {
  const tokens = stripAnsiEscapeCodes(text).split(/\s+/);
  for (const raw of tokens) {
    const cleaned = raw.replace(/^[()[\]<>"',;.]+|[()[\]<>"',;.]+$/g, "");
    if (!cleaned.startsWith("https://") || cleaned.length <= "https://a.b".length) {
      continue;
    }
    if (cleaned.length > 2048 || /[\x00-\x1f\x7f]/.test(cleaned)) {
      continue;
    }
    const lower = cleaned.toLowerCase();
    if (FORBIDDEN_URL_PATTERNS.some((pat) => lower.includes(pat))) {
      continue;
    }
    try {
      const parsed = new URL(cleaned);
      if (parsed.protocol !== "https:" || !parsed.hostname) continue;
      if (parsed.username || parsed.password) continue;
    } catch {
      continue;
    }
    return cleaned;
  }
  return null;
}

export function extractDeviceCode(text: string): string | null {
  const plain = stripAnsiEscapeCodes(text);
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

function isExecutableFile(candidate: string): boolean {
  try {
    const st = fs.statSync(candidate);
    if (!st.isFile()) return false;
    fs.accessSync(candidate, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

export function resolveHarnessBinary(
  harness: LoginHarness,
  env: NodeJS.ProcessEnv = process.env,
): string | null {
  const entry = HARNESS_CATALOG.find((h) => h.harness === harness);
  if (!entry) return null;
  const override = env[entry.binEnv]?.trim();
  if (override) {
    if (path.isAbsolute(override)) {
      return isExecutableFile(override) ? override : null;
    }
    return resolveOnPath(override, env);
  }
  return resolveOnPath(entry.defaultBin, env);
}

function resolveOnPath(binName: string, env: NodeJS.ProcessEnv): string | null {
  const pathEnv = env.PATH ?? "";
  const home = env.HOME ?? os.homedir();
  const dirs = [
    ...pathEnv.split(path.delimiter).filter(Boolean),
    path.join(home, ".local", "bin"),
    path.join(home, ".bun", "bin"),
  ];
  const seen = new Set<string>();
  for (const dir of dirs) {
    if (seen.has(dir)) continue;
    seen.add(dir);
    const full = path.join(dir, binName);
    if (isExecutableFile(full)) {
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
}

export class AccountLoginManager {
  private readonly sessions = new Map<string, InternalLoginSession>();
  private readonly ttlMs: number;
  private readonly captureTimeoutMs: number;
  private readonly env: NodeJS.ProcessEnv;

  constructor(opts: AccountLoginManagerOptions = {}) {
    this.ttlMs = opts.ttlMs ?? DEFAULT_LOGIN_TTL_MS;
    this.captureTimeoutMs = opts.captureTimeoutMs ?? DEFAULT_CAPTURE_TIMEOUT_MS;
    this.env = opts.env ?? process.env;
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

    const binPath = resolveHarnessBinary(harness, this.env);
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

    if (harness === "opencode" || harness === "hermes") {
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

    // Headed browser or device_code flow for claude, codex, antigravity.
    const wantDeviceCode = harness === "codex" && Boolean(req.preferDeviceCode);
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
      session.finishedAtMs = Date.now();
      this.terminateChild(session);
      this.cleanupShimDir(session);
      if (session.created && session.provider.abortPendingLogin) {
        await session.provider.abortPendingLogin(session.accountId).catch(() => undefined);
      }
    }
    return this.toSnapshot(session);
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
    const shimDir = this.createBrowserCaptureShim();
    const capturedUrlFile = path.join(shimDir, "captured-url.txt");
    const captureScript = path.join(shimDir, "capture-browser.sh");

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

    const child = spawn(binPath, args, {
      env: childEnv,
      stdio: ["ignore", "pipe", "pipe"],
      detached: process.platform !== "win32",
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
              capturedUrl = extractSafeSignInUrl(rawFile) ?? undefined;
            }
          } catch {
            // Ignore transient shim read errors.
          }
        }
        if (!capturedUrl) {
          capturedUrl = extractSafeSignInUrl(outputBuf) ?? undefined;
        }
        if (capturedUrl) {
          session.url = capturedUrl;
        }

        if (mode === "device_code") {
          const code = session.userCode ?? extractDeviceCode(outputBuf) ?? undefined;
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
        session.state = "failed";
        this.terminateChild(session);
        this.cleanupShimDir(session);
        const detail =
          mode === "device_code"
            ? `${harness} login did not emit a device sign-in URL and code within ${Math.round(this.captureTimeoutMs / 1000)}s`
            : `${harness} login did not emit a sign-in URL within ${Math.round(this.captureTimeoutMs / 1000)}s`;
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
          const reason = signal
            ? `${harness} login terminated (${signal})`
            : `${harness} login did not complete (exit ${code ?? "unknown"})`;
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
      await this.failPendingSession(session, `sign-in verification failed: ${msg}`);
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
    session.error = "sign-in timed out before completion";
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

  private createBrowserCaptureShim(): string {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-login-shim-"));
    fs.chmodSync(dir, 0o700);
    const outFile = path.join(dir, "captured-url.txt");
    const captureScript = path.join(dir, "capture-browser.sh");
    const scriptBody = `#!/bin/sh\nprintf '%s\\n' "$1" > ${JSON.stringify(outFile)}\nexit 0\n`;
    fs.writeFileSync(captureScript, scriptBody, { mode: 0o700 });
    for (const alias of ["xdg-open", "open"]) {
      const aliasPath = path.join(dir, alias);
      fs.writeFileSync(
        aliasPath,
        `#!/bin/sh\nexec ${JSON.stringify(captureScript)} "$@"\n`,
        { mode: 0o700 },
      );
    }
    return dir;
  }

  private buildScrubbedLoginEnv(
    harness: LoginHarness,
    prepared: PreparedLogin,
    shimDir: string,
    captureScript: string,
  ): NodeJS.ProcessEnv {
    const basePath = this.env.PATH ?? "/usr/local/bin:/usr/bin:/bin";
    const hostHome = prepared.hostHome || this.env.HOME || os.homedir();
    const env: NodeJS.ProcessEnv = {
      PATH: `${shimDir}${path.delimiter}${basePath}`,
      HOME: hostHome,
      BROWSER: captureScript,
      AGY_CLI_DISABLE_AUTO_UPDATE: "1",
    };
    if (this.env.SSH_AUTH_SOCK) env.SSH_AUTH_SOCK = this.env.SSH_AUTH_SOCK;
    if (this.env.GIT_CONFIG_GLOBAL) {
      env.GIT_CONFIG_GLOBAL = this.env.GIT_CONFIG_GLOBAL;
    } else {
      const hostGit = path.join(hostHome, ".gitconfig");
      try {
        if (fs.statSync(hostGit).isFile()) env.GIT_CONFIG_GLOBAL = hostGit;
      } catch {
        // Optional host gitconfig.
      }
    }
    if (this.env.DISPLAY) env.DISPLAY = this.env.DISPLAY;
    if (this.env.WAYLAND_DISPLAY) env.WAYLAND_DISPLAY = this.env.WAYLAND_DISPLAY;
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
      const existingNoProxy = this.env.NO_PROXY ?? this.env.no_proxy ?? "";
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

  private terminateChild(session: InternalLoginSession): void {
    const child = session.child;
    session.child = undefined;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const pid = child.pid;
    try {
      if (pid && process.platform !== "win32") {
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
        if (pid && process.platform !== "win32") {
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

let defaultLoginManager: AccountLoginManager | undefined;

export function getDefaultAccountLoginManager(): AccountLoginManager {
  if (!defaultLoginManager) {
    defaultLoginManager = new AccountLoginManager();
  }
  return defaultLoginManager;
}
