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

export const ACCOUNTS_PROVIDER_CAPABILITY = "accounts.provider";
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

interface StoredPluginManifest {
  schemaVersion: number;
  id: string;
  package: string;
  version: string;
  binary: string;
  capabilities?: string[];
  files?: Record<string, string>;
  providerProtocol?: {
    accountsV1?: {
      command?: string[];
    };
  };
}

interface StoredPluginRecord {
  id: string;
  state: "installed" | "enabled" | "disabled";
  installDir: string;
  manifest: StoredPluginManifest;
}

interface StoredPluginRegistry {
  schemaVersion: number;
  plugins?: Record<string, StoredPluginRecord>;
}

/** Injectable Gateway accounts provider port (real plugin registry by default; mockable in tests). */
export interface AccountsProviderPort {
  capability(): AccountsProviderCapabilitySurface;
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
}

export function resolveNexusHome(override?: string): string {
  const fromOverride = override?.trim();
  if (fromOverride) return path.resolve(fromOverride);
  const fromEnv = process.env.NEXUS_HOME?.trim();
  if (fromEnv) return path.resolve(fromEnv);
  return path.join(os.homedir(), ".nexus");
}

function readRegistry(nexusHome: string): StoredPluginRegistry | null {
  const regPath = path.join(nexusHome, "plugins", "registry.json");
  try {
    const stat = fs.lstatSync(regPath);
    if (stat.isSymbolicLink() || !stat.isFile()) return null;
    const raw = fs.readFileSync(regPath, "utf8");
    const parsed = JSON.parse(raw) as StoredPluginRegistry;
    if (!parsed || typeof parsed !== "object" || parsed.schemaVersion !== 1) return null;
    return parsed;
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
      emitGatewayLog({
        level: "warn",
        event: "plugin.http.error",
        summary: `failed to read plugin registry at ${regPath}`,
        outcome: "fail",
        error: {
          kind: "registry_read_error",
          message: err instanceof Error ? err.message : String(err),
        },
      });
    }
    return null;
  }
}

function findEnabledPluginByCapability(
  nexusHome: string,
  capability: string,
): StoredPluginRecord | null {
  const reg = readRegistry(nexusHome);
  if (!reg?.plugins) return null;
  for (const record of Object.values(reg.plugins)) {
    if (
      record &&
      record.state === "enabled" &&
      Array.isArray(record.manifest?.capabilities) &&
      record.manifest.capabilities.includes(capability)
    ) {
      return record;
    }
  }
  return null;
}

function findEnabledPluginById(nexusHome: string, id: string): StoredPluginRecord | null {
  const reg = readRegistry(nexusHome);
  const record = reg?.plugins?.[id];
  if (!record || record.state !== "enabled") return null;
  return record;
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
      if ((st.mode & 0o022) !== 0) {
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

async function execBoundedJsonRpc(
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
        // ignore
      }
      finish(new GatewayError(504, `plugin command timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    child.stdout.on("data", (chunk: Buffer) => {
      stdoutBytes += chunk.length;
      if (stdoutBytes > MAX_OUTPUT_BYTES) {
        try {
          child.kill("SIGKILL");
        } catch {
          // ignore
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
        emitGatewayLog({
          level: "warn",
          event: "plugin.http.error",
          summary: `plugin subprocess exited with code=${code ?? "null"} signal=${signal ?? "none"}`,
          outcome: "fail",
          error: {
            kind: "plugin_subprocess_exit",
            message: stderrText.split("\n")[0]?.slice(0, 200) || `exit status ${code}`,
            exit_code: code,
            signal,
            stderr_tail: truncateStderrTail(stderrText),
          },
          data: {
            command: args[0] ?? "plugin",
          },
        });
        // Try parsing structured error from stdout/stderr without leaking raw secrets.
        const rawErr = stdoutText || stderrText;
        if (rawErr.includes("operator_key_unavailable")) {
          finish(
            new GatewayError(
              503,
              "operator_key_unavailable: operator key is locked or absent on this host",
            ),
          );
          return;
        }
        try {
          const parsed = JSON.parse(rawErr) as { error?: { code?: number; message?: string } };
          if (parsed?.error?.message) {
            const status =
              parsed.error.code === 404
                ? 404
                : parsed.error.code === 409
                  ? 409
                  : parsed.error.code === 400
                    ? 400
                    : parsed.error.code === 503
                      ? 503
                      : 502;
            finish(new GatewayError(status, parsed.error.message));
            return;
          }
        } catch {
          // fall through
        }
        const shortMsg = stderrText.split("\n")[0]?.slice(0, 200) || `exit status ${code}`;
        finish(new GatewayError(502, `plugin error: ${shortMsg}`));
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
export function createPluginAccountsProvider(nexusHomeOverride?: string): AccountsProviderPort {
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

  const callAccountsV1 = async <T>(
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
    const record = findEnabledPluginById(nexusHome, "identities");
    if (!record) {
      throw new GatewayError(
        503,
        "Official 'identities' plugin is not installed or enabled — run 'nexus plugins add <identities-pkg>'",
      );
    }
    const binary = verifyPluginBinary(nexusHome, record);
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

    async listAccounts() {
      const record = findEnabledPluginByCapability(home(), ACCOUNTS_PROVIDER_CAPABILITY);
      if (!record) {
        return { accounts: [], providerAvailable: false };
      }
      const data = await callAccountsV1("accounts.list", {}, AccountsListResultSchema);
      return { accounts: data.accounts, providerAvailable: true };
    },

    async getAccount(id: string) {
      return callAccountsV1("accounts.get", { id }, AccountDetailViewSchema);
    },

    async renameAccount(id: string, label: string) {
      return callAccountsV1("accounts.rename", { id, label }, AccountViewSchema);
    },

    async pauseAccount(id: string) {
      return callAccountsV1("accounts.pause", { id }, AccountViewSchema);
    },

    async resumeAccount(id: string) {
      return callAccountsV1("accounts.resume", { id }, AccountViewSchema);
    },

    async refreshUsage(id: string) {
      return callAccountsV1(
        "accounts.refreshUsage",
        { id },
        AccountViewSchema,
        REFRESH_USAGE_TIMEOUT_MS,
      );
    },

    async recordObservedUsage(id: string, windows: AllowanceWindow[], observedAt: string) {
      return callAccountsV1(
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
  };
}
