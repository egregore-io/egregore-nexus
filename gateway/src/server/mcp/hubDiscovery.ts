// Locates the per-machine MCP hub's control endpoint for the Gateway.
//
// Seam (same as the daemon's launcher in core/crates/nexus/src/daemon/mcp_hub_client.rs):
//   1. Env override: `NEXUS_MCP_HUB_URL` (hub control base URL, e.g. http://127.0.0.1:4102)
//      plus `NEXUS_MCP_HUB_ADMIN_TOKEN_FILE` (path of the hub admin token file).
//   2. Otherwise the hub's discovery record `$NEXUS_HOME/mcp-hub/hub.json`
//      (`adminBaseUrl`, `adminTokenPath`, `ready`), written by `nexus mcp-hub run`.
//
// The admin token is read from its file on every resolution so a restarted hub (new token)
// is picked up without restarting the Gateway. The token value is never logged and never
// leaves this process except as the hub's own Authorization header.
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, isAbsolute, join, resolve } from "node:path";
import {
  findEnabledPluginByCapability,
  resolvePluginStateDir,
} from "../registry/pluginLookup";

export const MCP_HUB_DISCOVERY_FILE_ENV = "NEXUS_MCP_HUB_DISCOVERY_FILE";
export const MCP_HUB_CAPABILITY = "mcp.hub";

export interface McpHubEndpoint {
  /** Loopback MCP base URL, without a trailing slash (e.g. `http://127.0.0.1:4102`). */
  baseUrl: string;
  /** Hub admin bearer token (retained temporarily for `/providers/*` dynamic providers). Secret: never log. */
  adminToken: string;
  /** Plugin IPC Unix domain socket (`<state_dir>/hub.sock`) for control calls such as `tokens.issue`. */
  ipcSocket?: string;
}

/** Returns the hub endpoint, or `null` when no hub is configured/discoverable. */
export type McpHubEndpointResolver = () => Promise<McpHubEndpoint | null>;

export const MCP_HUB_URL_ENV = "NEXUS_MCP_HUB_URL";
export const MCP_HUB_ADMIN_TOKEN_FILE_ENV = "NEXUS_MCP_HUB_ADMIN_TOKEN_FILE";
const MAX_SMALL_FILE_BYTES = 64 * 1024;

/** True only for `http://` loopback URLs (127.0.0.1, localhost, [::1]) with no userinfo. */
export function isLoopbackHttpUrl(raw: string): boolean {
  if (!raw || /[\s\u0000-\u001f\u007f]/.test(raw)) return false;
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    return false;
  }
  if (url.protocol !== "http:") return false;
  if (url.username || url.password) return false;
  return url.hostname === "127.0.0.1" || url.hostname === "localhost" || url.hostname === "[::1]";
}

function normalizeBaseUrl(raw: string): string | null {
  if (!isLoopbackHttpUrl(raw)) return null;
  const url = new URL(raw);
  let path = url.pathname.replace(/\/+$/, "");
  if (path.endsWith("/mcp")) path = path.slice(0, -"/mcp".length);
  return `${url.protocol}//${url.host}${path}`;
}

async function readSmallFile(path: string): Promise<string | null> {
  try {
    const raw = await readFile(path, "utf8");
    return raw.length > MAX_SMALL_FILE_BYTES ? null : raw;
  } catch {
    return null;
  }
}

async function readAdminToken(path: string): Promise<string | null> {
  const raw = await readSmallFile(path);
  if (raw === null) return null;
  const token = raw.trim();
  if (!token || /[\u0000-\u001f\u007f\s]/.test(token)) return null;
  return token;
}

export interface DiscoveryOptions {
  env?: NodeJS.ProcessEnv;
  /** Overrides `$NEXUS_HOME`; defaults to the env value or `~/.nexus`. */
  nexusHome?: string;
  /** Explicit path to the hub discovery file (bypasses plugin registry lookup). */
  discoveryPath?: string;
  /** Optional diagnostic callback invoked when registry-based hub discovery fails closed. */
  onDiagnostic?: (event: {
    event: string;
    reason: string;
    capability: string;
    nexusHome: string;
    pluginId?: string;
  }) => void;
}

function warnDiscoveryUnavailable(
  options: DiscoveryOptions,
  details: { reason: string; nexusHome: string; pluginId?: string },
): void {
  const payload = {
    component: "gateway.mcp",
    level: "warn",
    event: "gateway.mcp_hub.discovery_unavailable",
    capability: MCP_HUB_CAPABILITY,
    ...details,
  };
  if (options.onDiagnostic) {
    options.onDiagnostic(payload);
    return;
  }
  process.stderr.write(`${JSON.stringify(payload)}\n`);
}

/** Build the production resolver over env override -> registered `mcp.hub` plugin stateDir. */
export function createMcpHubDiscovery(options: DiscoveryOptions = {}): McpHubEndpointResolver {
  return async () => {
    const env = options.env ?? process.env;
    const overrideUrl = env[MCP_HUB_URL_ENV]?.trim();
    const overrideTokenFile = env[MCP_HUB_ADMIN_TOKEN_FILE_ENV]?.trim();
    if (overrideUrl || overrideTokenFile) {
      if (!overrideUrl || !overrideTokenFile) return null;
      const baseUrl = normalizeBaseUrl(overrideUrl);
      const adminToken = baseUrl ? await readAdminToken(overrideTokenFile) : null;
      return baseUrl && adminToken ? { baseUrl, adminToken } : null;
    }

    const home = options.nexusHome ?? (env.NEXUS_HOME?.trim() || join(homedir(), ".nexus"));
    let discoveryPath = options.discoveryPath?.trim() || env[MCP_HUB_DISCOVERY_FILE_ENV]?.trim() || "";
    if (!discoveryPath) {
      const plugin = findEnabledPluginByCapability(home, MCP_HUB_CAPABILITY);
      if (!plugin) {
        warnDiscoveryUnavailable(options, {
          reason: "no_enabled_plugin_with_capability",
          nexusHome: home,
        });
        return null;
      }
      const stateDir = resolvePluginStateDir(home, plugin);
      if (!stateDir) {
        warnDiscoveryUnavailable(options, {
          reason: "invalid_or_null_state_dir",
          nexusHome: home,
          pluginId: plugin.id,
        });
        return null;
      }
      discoveryPath = join(stateDir, "hub.json");
    }
    const raw = await readSmallFile(discoveryPath);
    if (raw === null) return null;
    let doc: Record<string, unknown>;
    try {
      const parsed: unknown = JSON.parse(raw);
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
      doc = parsed as Record<string, unknown>;
    } catch {
      return null;
    }
    if (doc.ready === false) return null;
    const rawUrl =
      typeof doc.adminBaseUrl === "string" && doc.adminBaseUrl.trim()
        ? doc.adminBaseUrl
        : typeof doc.mcpUrl === "string"
          ? doc.mcpUrl
          : "";
    const baseUrl = rawUrl ? normalizeBaseUrl(rawUrl) : null;
    if (!baseUrl) return null;
    const tokenPathRaw = typeof doc.adminTokenPath === "string" ? doc.adminTokenPath.trim() : "";
    if (!tokenPathRaw) return null;
    const tokenPath = isAbsolute(tokenPathRaw) ? tokenPathRaw : join(dirname(discoveryPath), tokenPathRaw);
    const adminToken = await readAdminToken(tokenPath);
    if (!adminToken) return null;
    let ipcSocket: string | undefined;
    if (typeof doc.ipcSocket === "string" && doc.ipcSocket.trim()) {
      const stateDir = resolve(dirname(discoveryPath));
      ipcSocket = resolveHubIpcEndpoint(stateDir, doc.ipcSocket.trim());
    }
    return ipcSocket ? { baseUrl, adminToken, ipcSocket } : { baseUrl, adminToken };
  };
}

const WIN32_HUB_PIPE_RE = /^\\\\\.\\pipe\\nexus-mcp-hub-ipc-[0-9a-f]{16}$/i;

/**
 * Validate `ipcSocket` from `hub.json`: Unix paths must remain inside `stateDir`;
 * on Windows, also accept the deterministic local Hub named pipe.
 */
export function resolveHubIpcEndpoint(
  stateDir: string,
  rawIpcSocket: string,
  platform: NodeJS.Platform = process.platform,
): string | undefined {
  const trimmed = rawIpcSocket.trim();
  if (!trimmed) return undefined;
  if (trimmed.startsWith("\\\\")) {
    return platform === "win32" && WIN32_HUB_PIPE_RE.test(trimmed) ? trimmed : undefined;
  }
  const normalizedStateDir = resolve(stateDir);
  const candidate = resolve(normalizedStateDir, trimmed);
  if (candidate.startsWith(`${normalizedStateDir}/`) || candidate.startsWith(`${normalizedStateDir}\\`)) {
    return candidate;
  }
  return undefined;
}
