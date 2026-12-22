import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { resolveNexusHome } from "../peer/nodeIdentity";

export interface RelayRoleConfig {
  enabled: boolean;
  publicUrl?: string;
  sniPort?: number;
  requireToken: boolean;
}

interface ParsedTomlRelayRole {
  enabled?: boolean;
  publicUrl?: string;
  sniPort?: number;
  requireToken?: boolean;
}

function parseBoolEnv(raw: string | undefined): boolean | undefined {
  if (raw === undefined) return undefined;
  const trimmed = raw.trim().toLowerCase();
  if (trimmed === "1" || trimmed === "true") return true;
  if (trimmed === "0" || trimmed === "false") return false;
  return undefined;
}

function parsePort(raw: string | number | undefined, label: string): number | undefined {
  if (raw === undefined) return undefined;
  const text = String(raw).trim();
  if (!text) return undefined;
  const num = Number(text);
  if (!Number.isInteger(num) || num < 1 || num > 65535) {
    throw new Error(`invalid ${label}: ${text}`);
  }
  return num;
}

/**
 * Parse the `[roles.relay]` table from `~/.nexus/nexus.toml` without adding a TOML runtime
 * dependency. Ignores comments and other sections.
 */
export function parseRelayRoleFromToml(toml: string): ParsedTomlRelayRole {
  const out: ParsedTomlRelayRole = {};
  let inSection = false;
  for (const rawLine of toml.split(/\r?\n/)) {
    const stripped = rawLine.replace(/#.*$/, "").trim();
    if (!stripped) continue;
    if (stripped.startsWith("[") && stripped.endsWith("]")) {
      const header = stripped.slice(1, -1).trim();
      inSection = header === "roles.relay";
      continue;
    }
    if (!inSection) continue;
    const eq = stripped.indexOf("=");
    if (eq <= 0) continue;
    const key = stripped.slice(0, eq).trim();
    const rawVal = stripped.slice(eq + 1).trim();
    if (key === "enabled") {
      if (rawVal === "true") out.enabled = true;
      else if (rawVal === "false") out.enabled = false;
    } else if (key === "require_token") {
      if (rawVal === "true") out.requireToken = true;
      else if (rawVal === "false") out.requireToken = false;
    } else if (key === "public_url") {
      const m = rawVal.match(/^"(.*)"$/) ?? rawVal.match(/^'(.*)'$/);
      const val = (m ? m[1] : rawVal).trim();
      if (val) out.publicUrl = val;
    } else if (key === "sni_port") {
      out.sniPort = parsePort(rawVal, "roles.relay.sni_port");
    }
  }
  return out;
}

/**
 * Resolve the opt-in Nexus node relay role from `${NEXUS_HOME}/nexus.toml` (`[roles.relay]`)
 * with explicit environment overrides (`NEXUS_ROLE_RELAY`, `NEXUS_PEER_RELAY`,
 * `NEXUS_REMOTE_TUNNEL`, `NEXUS_PUBLIC_URL`, `NEXUS_REMOTE_TUNNEL_SNI_PORT`,
 * `NEXUS_REMOTE_TUNNEL_REQUIRE_TOKEN`).
 */
export function resolveRelayRoleConfig(
  env: NodeJS.ProcessEnv = process.env,
  nexusHome: string = resolveNexusHome(),
): RelayRoleConfig {
  let fileCfg: ParsedTomlRelayRole = {};
  const tomlPath = join(nexusHome, "nexus.toml");
  if (existsSync(tomlPath)) {
    try {
      fileCfg = parseRelayRoleFromToml(readFileSync(tomlPath, "utf8"));
    } catch (err) {
      if (err instanceof Error && err.message.startsWith("invalid roles.relay.")) {
        throw err;
      }
    }
  }

  const envRole = parseBoolEnv(env.NEXUS_ROLE_RELAY);
  const envPeer = parseBoolEnv(env.NEXUS_PEER_RELAY);
  const envTunnel = parseBoolEnv(env.NEXUS_REMOTE_TUNNEL);
  const enabled =
    envRole !== undefined
      ? envRole
      : envPeer !== undefined || envTunnel !== undefined
        ? Boolean(envPeer || envTunnel)
        : Boolean(fileCfg.enabled);

  const publicUrl = env.NEXUS_PUBLIC_URL?.trim() || fileCfg.publicUrl || undefined;
  const sniPort =
    parsePort(env.NEXUS_REMOTE_TUNNEL_SNI_PORT, "NEXUS_REMOTE_TUNNEL_SNI_PORT") ??
    fileCfg.sniPort;
  const envRequireToken =
    parseBoolEnv(env.NEXUS_REMOTE_TUNNEL_REQUIRE_TOKEN) ??
    parseBoolEnv(env.NEXUS_PEER_RELAY_REQUIRE_TOKEN);
  const requireToken = envRequireToken ?? Boolean(fileCfg.requireToken);

  return { enabled, publicUrl, sniPort, requireToken };
}
