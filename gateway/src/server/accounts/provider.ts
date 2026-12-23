/**
 * Neutral, provider-agnostic Gateway adapter for any installed `accounts.provider` plugin
 * and the official `identities` plugin (T-1310 §8.1 & §9.3).
 *
 * Never hardcodes or names any third-party accounts plugin. Discovers the active plugin
 * dynamically from `$NEXUS_HOME/plugins/registry.json`, verifies binary integrity (`lstat`,
 * no symlinks, regular executable, non-group/world-writable, exact SHA-256 match against
 * `manifest.files`), and runs `providerProtocol.accountsV1` with scrubbed env, bounded
 * timeouts, and strict Zod output validation.
 */
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { z } from "zod";
import { GatewayError } from "@server/api/http";
import { emitGatewayLog, truncateStderrTail } from "../logging/nexusLogsDb";
import {
  findEnabledPluginByCapability,
  type StoredPluginRecord,
} from "../registry/pluginLookup";

export const ACCOUNTS_PROVIDER_CAPABILITY = "accounts.provider";
export const IDENTITIES_CARRIER_CAPABILITY = "identities.carrier";
const SAFE_CLI_SUBCOMMAND_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const MAX_OUTPUT_BYTES = 256 * 1024;
const DEFAULT_RPC_TIMEOUT_MS = 5_000;
const REFRESH_USAGE_TIMEOUT_MS = 15_000;

export interface AccountsProviderCapabilitySurface {
  available: boolean;
  providerId?: string;
  version: 1;
}

export const AllowanceWindowSchema = z.object({
  label: z.string().min(1).max(64),
  weekly: z.boolean().optional().default(false),
  percentLeft: z.number().min(0).max(100).nullable(),
  resetsAt: z.string().nullable().optional(),
});

export type AllowanceWindow = z.infer<typeof AllowanceWindowSchema>;

const AttachedIdentityViewSchema = z.object({
  agentId: z.string().min(1).max(128),
  name: z.string().min(1).max(128).optional(),
  presence: z.string().max(64).optional(),
});

const AccountUsageViewSchema = z.object({
  windows: z.array(AllowanceWindowSchema).default([]),
  observedAt: z.string().nullable().optional(),
  stale: z.boolean().optional().default(false),
});

export const AccountViewSchema = z.object({
  id: z.string().min(1).max(128),
  harness: z.string().min(1).max(32),
  label: z.string().min(1).max(64),
  profileMode: z.enum(["host_default", "isolated"]),
  expectedHandle: z.string().max(254).nullable().optional(),
  proxyUrl: z.string().max(512).nullable().optional(),
  status: z.enum([
    "pending_signin",
    "active",
    "disabled",
    "archived",
    "missing_local",
    "provider_disabled",
  ]),
  signinHint: z.string().max(256).nullable().optional(),
  configVersion: z.number().int().nonnegative().default(0),
  configDrifted: z.boolean().default(false),
  authRevision: z.number().int().nonnegative().default(0),
  lastVerifiedAt: z.string().nullable().optional(),
  attachedIdentities: z.array(AttachedIdentityViewSchema).default([]),
  usage: AccountUsageViewSchema.default({ windows: [], stale: false }),
});

export const AccountDetailViewSchema = AccountViewSchema.extend({
  configManifest: z
    .object({
      version: z.number().int().nonnegative(),
      manifestSha256: z.string().nullable().optional(),
      files: z.record(z.string(), z.string()).default({}),
    })
    .nullable()
    .optional(),
});

export type AccountView = z.infer<typeof AccountViewSchema>;
export type AccountDetailView = z.infer<typeof AccountDetailViewSchema>;

const AccountsListResultSchema = z.object({
  accounts: z.array(AccountViewSchema),
});

const IdentityAttachResultSchema = z.object({
  agentId: z.string().min(1),
  byHarness: z.record(z.string(), z.string()),
  version: z.number().int().nonnegative(),
});

export type IdentityAttachResult = z.infer<typeof IdentityAttachResultSchema>;

export const PreparedLoginSchema = z.object({
  account: AccountViewSchema,
  created: z.boolean(),
  profileMode: z.enum(["host_default", "isolated"]),
  envOverrides: z.record(z.string(), z.string()).default({}),
  envUnset: z.array(z.string()).default([]),
  hostHome: z.string().min(1),
});

export type PreparedLogin = z.infer<typeof PreparedLoginSchema>;

const AbortPendingLoginResultSchema = z.object({
  purged: z.boolean(),
});

export interface PrepareLoginParams {
  harness: string;
  label?: string;
  accountId?: string;
  proxyUrl?: string | null;
}

/** Injectable Gateway accounts provider port (real plugin registry by default; mockable in tests). */
export interface AccountsProviderPort {
  capability(): AccountsProviderCapabilitySurface;
  /** Declared CLI subcommand for the enabled accounts.provider plugin (e.g. from registry manifest). */
  getCliSubcommand?(): string;
  listAccounts(): Promise<{ accounts: AccountView[]; providerAvailable: boolean }>;
  getAccount(id: string): Promise<AccountDetailView>;
  renameAccount(id: string, label: string): Promise<AccountView>;
  pauseAccount(id: string): Promise<AccountView>;
  resumeAccount(id: string): Promise<AccountView>;
  refreshUsage(id: string): Promise<AccountView>;
  recordObservedUsage?(
    id: string,
    windows: AllowanceWindow[],
    observedAt: string,
  ): Promise<AccountView>;
  attachIdentityAccount(
    agentId: string,
    accountId: string,
    replace?: boolean,
  ): Promise<IdentityAttachResult>;
  detachIdentityAccount(agentId: string, harness: string): Promise<IdentityAttachResult>;
  setAccountProxy?(id: string, proxyUrl: string | null): Promise<AccountView>;
  prepareLogin?(params: PrepareLoginParams): Promise<PreparedLogin>;
  completeLogin?(id: string): Promise<AccountView>;
  abortPendingLogin?(id: string): Promise<{ purged: boolean }>;
}

export function resolveNexusHome(override?: string): string {
  const fromOverride = override?.trim();
  if (fromOverride) return path.resolve(fromOverride);
  const fromEnv = process.env.NEXUS_HOME?.trim();
  if (fromEnv) return path.resolve(fromEnv);
  return path.join(os.homedir(), ".nexus");
}

export interface IdentitiesBinaryResolutionOptions {
  entryHints?: string[];
  env?: NodeJS.ProcessEnv;
}

/**
 * Resolve the enabled identities plugin binary strictly via `$NEXUS_HOME/plugins/registry.json`
 * (SHA-256 verified against the installed manifest; no outside-registry binary scanning).
 */
export function resolveIdentitiesBinary(
  nexusHome: string,
  _options?: IdentitiesBinaryResolutionOptions,
): string {
  const record = findEnabledPluginByCapability(nexusHome, IDENTITIES_CARRIER_CAPABILITY);
  if (record) {
    return verifyPluginBinary(nexusHome, record);
  }
  throw new GatewayError(
    503,
    `No enabled plugin providing '${IDENTITIES_CARRIER_CAPABILITY}' is installed — run 'nexus plugins add <identities-pkg>'`,
  );
}

/**
 * Verify that `record`'s binary lives strictly inside `$NEXUS_HOME/plugins/<id>/`, has no
 * symlink components, is a regular executable owned by current UID (or root), is not
 * group/world-writable, and matches `manifest.files[manifest.binary]` SHA-256.
 */
export function verifyPluginBinary(nexusHome: string, record: StoredPluginRecord): string {
  const pluginsRoot = fs.realpathSync(path.join(nexusHome, "plugins"));
  const expectedDir = path.join(pluginsRoot, record.id);
  const dirStat = fs.lstatSync(expectedDir);
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    throw new GatewayError(503, `plugin '${record.id}' install directory is invalid`);
  }
  if (typeof process.getuid === "function") {
    const uid = process.getuid();
    if (dirStat.uid !== uid && dirStat.uid !== 0) {
      throw new GatewayError(503, `plugin '${record.id}' install directory has unexpected owner`);
    }
    if ((dirStat.mode & 0o022) !== 0) {
      throw new GatewayError(503, `plugin '${record.id}' install directory is group/world-writable`);
    }
  }

  const relBin = record.manifest.binary?.trim() ?? "";
  if (!relBin || path.isAbsolute(relBin) || relBin.includes("..") || relBin.includes("\\")) {
    throw new GatewayError(503, `plugin '${record.id}' declares unsafe binary path`);
  }
  const expectedSha = record.manifest.files?.[relBin];
  if (!expectedSha || !/^[0-9a-fA-F]{64}$/.test(expectedSha)) {
    throw new GatewayError(503, `plugin '${record.id}' binary missing SHA-256 manifest pin`);
  }

  // Walk every component from expectedDir to binary with lstat to reject symlinks.
  const segments = relBin.split("/").filter(Boolean);
  let cur = expectedDir;
  for (let i = 0; i < segments.length; i++) {
    cur = path.join(cur, segments[i]!);
    const st = fs.lstatSync(cur);
    if (st.isSymbolicLink()) {
      throw new GatewayError(503, `refusing symlink component in plugin '${record.id}' binary path`);
    }
    if (i < segments.length - 1) {
      if (!st.isDirectory()) {
        throw new GatewayError(503, `invalid directory component in plugin '${record.id}'`);
      }
      if (typeof process.getuid === "function" && (st.mode & 0o022) !== 0) {
        throw new GatewayError(503, `plugin '${record.id}' directory is group/world-writable`);
      }
    } else {
      if (!st.isFile()) {
        throw new GatewayError(503, `plugin '${record.id}' binary is not a regular file`);
      }
      if (typeof process.getuid === "function") {
        const uid = process.getuid();
        if (st.uid !== uid && st.uid !== 0) {
          throw new GatewayError(503, `plugin '${record.id}' binary has unexpected owner`);
        }
        if ((st.mode & 0o022) !== 0) {
          throw new GatewayError(503, `plugin '${record.id}' binary is group/world-writable`);
        }
        if ((st.mode & 0o111) === 0) {
          throw new GatewayError(503, `plugin '${record.id}' binary is not executable`);
        }
      }
    }
  }

  const realBin = fs.realpathSync(cur);
  if (!realBin.startsWith(expectedDir + path.sep)) {
    throw new GatewayError(503, `plugin '${record.id}' binary escaped plugin directory`);
  }

  const bytes = fs.readFileSync(realBin);
  const actualSha = createHash("sha256").update(bytes).digest("hex");
  if (actualSha.toLowerCase() !== expectedSha.toLowerCase()) {
    throw new GatewayError(503, `plugin '${record.id}' binary failed SHA-256 integrity check`);
  }
  return realBin;
}

function scrubbedPluginEnv(nexusHome: string): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {
    NEXUS_HOME: nexusHome,
    PATH: process.env.PATH ?? "/usr/local/bin:/usr/bin:/bin",
    HOME: process.env.HOME ?? os.homedir(),
  };
  if (process.env.NEXUS_BIN?.trim()) env.NEXUS_BIN = process.env.NEXUS_BIN.trim();
  if (process.env.NEXUS_GATEWAY_URL?.trim()) {
    env.NEXUS_GATEWAY_URL = process.env.NEXUS_GATEWAY_URL.trim();
  }
  return env;
}

function classifyPluginErrorStatus(message: string): number {
  const lower = message.toLowerCase();
  if (lower.includes("operator_key_unavailable")) return 503;
  if (lower.includes("not found")) return 404;
  if (
    lower.includes("already exists") ||
    lower.includes("already has") ||
    lower.includes("conflict")
  ) {
    return 409;
  }
  if (
    lower.includes("unauthorized") ||
    lower.includes("refused inside agent session") ||
    lower.includes("forbidden")
  ) {
    return 403;
  }
  if (
    lower.includes("invalid") ||
    lower.includes("unsupported") ||
    lower.includes("must not be empty") ||
    lower.includes("refusing to attach") ||
    lower.includes("cannot infer")
  ) {
    return 400;
  }
  return 502;
}

function extractStructuredPluginError(
  rawErr: string,
): { status: number; message: string } | null {
  if (!rawErr) return null;
  try {
    const parsed = JSON.parse(rawErr) as {
      error?: string | { code?: number; message?: string };
    };
    if (typeof parsed?.error === "string") {
      const message = parsed.error.trim().slice(0, 300);
      if (message) {
        return { status: classifyPluginErrorStatus(message), message };
      }
    } else if (parsed?.error && typeof parsed.error === "object" && typeof parsed.error.message === "string") {
      const message = parsed.error.message.trim().slice(0, 300);
      if (message) {
        const status =
          parsed.error.code === 404
            ? 404
            : parsed.error.code === 409
              ? 409
              : parsed.error.code === 400
                ? 400
                : parsed.error.code === 403
                  ? 403
                  : parsed.error.code === 503
                    ? 503
                    : classifyPluginErrorStatus(message);
        return { status, message };
      }
    }
  } catch {
    // SAFE-IGNORE: non-JSON plugin output falls through to plain-text error formatting
  }
  return null;
}

function execBoundedJsonRpc(
  binary: string,
  args: string[],
  stdinPayload: string | undefined,
  nexusHome: string,
  timeoutMs: number,
): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const child = spawn(binary, args, {
      env: scrubbedPluginEnv(nexusHome),
      stdio: ["pipe", "pipe", "pipe"],
    });

    const stdoutChunks: Buffer[] = [];
    const stderrChunks: Buffer[] = [];
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let settled = false;

    const finish = (err: GatewayError | null, value?: unknown) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (err) reject(err);
      else resolve(value);
    };

    const timer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // SAFE-IGNORE: plugin subprocess may have already exited before timeout SIGKILL
      }
      finish(new GatewayError(504, `plugin command timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    child.stdout.on("data", (chunk: Buffer) => {
      stdoutBytes += chunk.length;
      if (stdoutBytes > MAX_OUTPUT_BYTES) {
        try {
          child.kill("SIGKILL");
        } catch {
          // SAFE-IGNORE: plugin subprocess may have already exited before output-limit SIGKILL
        }
        finish(new GatewayError(502, "plugin response exceeded 256 KiB output limit"));
        return;
      }
      stdoutChunks.push(chunk);
    });

    child.stderr.on("data", (chunk: Buffer) => {
      stderrBytes += chunk.length;
      if (stderrBytes <= MAX_OUTPUT_BYTES) {
        stderrChunks.push(chunk);
      }
    });

    child.on("error", (err) => {
      finish(new GatewayError(503, `failed to spawn plugin binary: ${err.message}`));
    });

    child.on("close", (code, signal) => {
      if (settled) return;
      const stdoutText = Buffer.concat(stdoutChunks).toString("utf8").trim();
      const stderrText = Buffer.concat(stderrChunks).toString("utf8").trim();
      if (code !== 0) {
        // Try parsing structured error from stdout/stderr without leaking raw secrets.
        const rawErr = stdoutText || stderrText;
        const structuredErr = extractStructuredPluginError(rawErr);
        const fallbackLine =
          (stderrText || stdoutText).split("\n")[0]?.trim().slice(0, 200) || `exit status ${code}`;
        emitGatewayLog({
          level: "warn",
          event: "plugin.http.error",
          summary: `plugin subprocess exited with code=${code ?? "null"} signal=${signal ?? "none"}`,
          outcome: "fail",
          error: {
            kind: "plugin_subprocess_exit",
            message: structuredErr?.message ?? fallbackLine,
            exit_code: code,
            signal,
            stderr_tail: truncateStderrTail(stderrText || stdoutText),
          },
          data: {
            command: args[0] ?? "plugin",
          },
        });
        if (rawErr.includes("operator_key_unavailable")) {
          finish(
            new GatewayError(
              503,
              "operator_key_unavailable: operator key is locked or absent on this host",
            ),
          );
          return;
        }
        if (structuredErr) {
          finish(new GatewayError(structuredErr.status, structuredErr.message));
          return;
        }
        finish(new GatewayError(502, `plugin error: ${fallbackLine}`));
        return;
      }
      if (!stdoutText) {
        finish(new GatewayError(502, "plugin returned empty JSON output"));
        return;
      }
      try {
        finish(null, JSON.parse(stdoutText));
      } catch {
        finish(new GatewayError(502, "plugin returned invalid JSON output"));
      }
    });

    if (stdinPayload !== undefined) {
      child.stdin.write(stdinPayload);
    }
    child.stdin.end();
  });
}

/** Production plugin-backed `AccountsProviderPort` reading `$NEXUS_HOME/plugins/registry.json`. */
export function createPluginAccountsProvider(
  nexusHomeOverride?: string,
  identitiesOptions?: IdentitiesBinaryResolutionOptions,
): AccountsProviderPort {
  const home = () => resolveNexusHome(nexusHomeOverride);

  const requireActiveAccountsProvider = () => {
    const nexusHome = home();
    const record = findEnabledPluginByCapability(nexusHome, ACCOUNTS_PROVIDER_CAPABILITY);
    if (!record) {
      throw new GatewayError(
        503,
        "No accounts plugin installed — install an accounts plugin with 'nexus plugins add <source>'",
      );
    }
    const binary = verifyPluginBinary(nexusHome, record);
    const rpcCmd = record.manifest.providerProtocol?.accountsV1?.command ?? ["provider-rpc"];
    return { nexusHome, record, binary, rpcCmd };
  };

  const callAccountsRpc = async <T>(
    method: string,
    params: Record<string, unknown>,
    schema: z.ZodType<T>,
    timeoutMs = DEFAULT_RPC_TIMEOUT_MS,
  ): Promise<T> => {
    const { nexusHome, binary, rpcCmd } = requireActiveAccountsProvider();
    const payload = JSON.stringify({ method, params });
    const raw = await execBoundedJsonRpc(binary, rpcCmd, payload, nexusHome, timeoutMs);
    // Unwrap `{ result: ... }` envelope if returned by provider-rpc.
    const unwrapped =
      raw && typeof raw === "object" && "result" in (raw as Record<string, unknown>)
        ? (raw as { result: unknown }).result
        : raw;
    const parsed = schema.safeParse(unwrapped);
    if (!parsed.success) {
      throw new GatewayError(
        502,
        `accounts provider returned invalid schema for '${method}'`,
      );
    }
    return parsed.data;
  };

  const callIdentitiesPlugin = async (
    args: string[],
  ): Promise<IdentityAttachResult> => {
    const nexusHome = home();
    const binary = resolveIdentitiesBinary(nexusHome, identitiesOptions);
    const raw = await execBoundedJsonRpc(binary, args, undefined, nexusHome, DEFAULT_RPC_TIMEOUT_MS);
    const parsed = IdentityAttachResultSchema.safeParse(raw);
    if (!parsed.success) {
      throw new GatewayError(502, "identities plugin returned invalid attachment result");
    }
    return parsed.data;
  };

  return {
    capability(): AccountsProviderCapabilitySurface {
      const record = findEnabledPluginByCapability(home(), ACCOUNTS_PROVIDER_CAPABILITY);
      if (!record) {
        return { available: false, version: 1 };
      }
      return { available: true, providerId: record.id, version: 1 };
    },

    getCliSubcommand(): string {
      const record = findEnabledPluginByCapability(home(), ACCOUNTS_PROVIDER_CAPABILITY);
      const raw = record?.manifest.cliSubcommand?.trim() ?? "";
      return SAFE_CLI_SUBCOMMAND_RE.test(raw) ? raw : "";
    },

    async listAccounts() {
      const record = findEnabledPluginByCapability(home(), ACCOUNTS_PROVIDER_CAPABILITY);
      if (!record) {
        return { accounts: [], providerAvailable: false };
      }
      const data = await callAccountsRpc("accounts.list", {}, AccountsListResultSchema);
      return { accounts: data.accounts, providerAvailable: true };
    },

    async getAccount(id: string) {
      return callAccountsRpc("accounts.get", { id }, AccountDetailViewSchema);
    },

    async renameAccount(id: string, label: string) {
      return callAccountsRpc("accounts.rename", { id, label }, AccountViewSchema);
    },

    async pauseAccount(id: string) {
      return callAccountsRpc("accounts.pause", { id }, AccountViewSchema);
    },

    async resumeAccount(id: string) {
      return callAccountsRpc("accounts.resume", { id }, AccountViewSchema);
    },

    async refreshUsage(id: string) {
      return callAccountsRpc(
        "accounts.refreshUsage",
        { id },
        AccountViewSchema,
        REFRESH_USAGE_TIMEOUT_MS,
      );
    },

    async recordObservedUsage(id: string, windows: AllowanceWindow[], observedAt: string) {
      return callAccountsRpc(
        "accounts.recordObservedUsage",
        { id, windows, observedAt },
        AccountViewSchema,
        DEFAULT_RPC_TIMEOUT_MS,
      );
    },

    async attachIdentityAccount(agentId: string, accountId: string, replace = false) {
      const args = ["attach-account", "--json"];
      if (replace) args.push("--replace");
      args.push("--", agentId, accountId);
      return callIdentitiesPlugin(args);
    },

    async detachIdentityAccount(agentId: string, harness: string) {
      return callIdentitiesPlugin([
        "detach-account",
        "--harness",
        harness,
        "--json",
        "--",
        agentId,
      ]);
    },

    async setAccountProxy(id: string, proxyUrl: string | null) {
      return callAccountsRpc(
        "accounts.setProxy",
        { id, proxyUrl },
        AccountViewSchema,
        DEFAULT_RPC_TIMEOUT_MS,
      );
    },

    async prepareLogin(params: PrepareLoginParams) {
      const rpcParams: Record<string, unknown> = { harness: params.harness };
      if (params.label !== undefined) rpcParams.label = params.label;
      if (params.accountId !== undefined) rpcParams.accountId = params.accountId;
      if (params.proxyUrl !== undefined) rpcParams.proxyUrl = params.proxyUrl;
      return callAccountsRpc(
        "accounts.prepareLogin",
        rpcParams,
        PreparedLoginSchema,
        DEFAULT_RPC_TIMEOUT_MS,
      );
    },

    async completeLogin(id: string) {
      return callAccountsRpc(
        "accounts.completeLogin",
        { id },
        AccountViewSchema,
        REFRESH_USAGE_TIMEOUT_MS,
      );
    },

    async abortPendingLogin(id: string) {
      return callAccountsRpc(
        "accounts.abortPendingLogin",
        { id },
        AbortPendingLoginResultSchema,
        DEFAULT_RPC_TIMEOUT_MS,
      );
    },
  };
}
