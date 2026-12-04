import { homedir } from "node:os";
import { join } from "node:path";

export interface GatewayStoreConfig {
  url: string;
}

export type ParsedLocalGatewayStoreUrl =
  | { kind: "memory" }
  | { kind: "file"; path: string };

export class GatewayStoreConfigError extends Error {
  override readonly name = "GatewayStoreConfigError";
}

const URI_RE =
  /^(?<scheme>[A-Za-z][A-Za-z.+-]*):(?:\/\/(?<authority>[^/?#]*))?(?<path>[^?#]*)(?:\?(?<query>[^#]*))?(?:#(?<fragment>.*))?$/su;
const AUTHORITY_RE =
  /^(?:(?<username>[^:]*)(?::(?<password>.*))?@)?(?:(?<host>[^:[\]]*)|(?:\[(?<host_br>[^[\]]*)\]))(?::(?<port>[0-9]*))?$/su;

function percentDecodeOnce(text: string): string {
  try {
    return decodeURIComponent(text);
  } catch {
    throw new GatewayStoreConfigError("NEXUS_GATEWAY_DB URL component has invalid percent encoding");
  }
}

function validateQuery(query: string, isInMemory: boolean): void {
  for (const sequence of query.split("&")) {
    if (!sequence) continue;
    const splitIdx = sequence.indexOf("=");
    const rawKey = splitIdx < 0 ? sequence : sequence.slice(0, splitIdx);
    const rawValue = splitIdx < 0 ? "" : sequence.slice(splitIdx + 1);
    const key = percentDecodeOnce(rawKey.replaceAll("+", " "));
    const value = percentDecodeOnce(rawValue.replaceAll("+", " "));
    if (isInMemory) {
      if (key !== "cache" || (value !== "shared" && value !== "private")) {
        throw new GatewayStoreConfigError(
          `NEXUS_GATEWAY_DB unsupported in-memory query parameter ${JSON.stringify(key)}`,
        );
      }
      continue;
    }
    if (key === "tls") {
      if (value !== "0" && value !== "1") {
        throw new GatewayStoreConfigError(
          `NEXUS_GATEWAY_DB invalid value for tls query parameter: ${JSON.stringify(value)}`,
        );
      }
      continue;
    }
    if (key === "authToken") continue;
    throw new GatewayStoreConfigError(
      `NEXUS_GATEWAY_DB unsupported query parameter ${JSON.stringify(key)}`,
    );
  }
}

/**
 * Parse a local Gateway store URL using the same RFC 3986 + single-pass percent-decoding
 * rules as `@libsql/core` (`parseUri`/`expandConfig`) and `@libsql/client` (`sqlite3`).
 * Fails closed on malformed or unsupported forms so guard, mkdir, and driver agree on the
 * exact opened path.
 */
export function parseLocalGatewayStoreUrl(url: string): ParsedLocalGatewayStoreUrl {
  const effective = url === ":memory:" ? "file::memory:" : url;
  const match = URI_RE.exec(effective);
  if (!match?.groups) {
    throw new GatewayStoreConfigError(`NEXUS_GATEWAY_DB is not a valid local file: URL`);
  }
  const scheme = match.groups.scheme!.toLowerCase();
  if (scheme !== "file") {
    throw new GatewayStoreConfigError(
      "NEXUS_GATEWAY_DB must be a local file: URL for this release",
    );
  }
  if (match.groups.fragment !== undefined) {
    throw new GatewayStoreConfigError("NEXUS_GATEWAY_DB file: URL fragments are not supported");
  }
  if (match.groups.authority !== undefined) {
    const authMatch = AUTHORITY_RE.exec(match.groups.authority);
    if (!authMatch?.groups) {
      throw new GatewayStoreConfigError("NEXUS_GATEWAY_DB file: URL authority is invalid");
    }
    if (authMatch.groups.username !== undefined) {
      throw new GatewayStoreConfigError(
        "NEXUS_GATEWAY_DB file: URL cannot include username or password",
      );
    }
    if (authMatch.groups.port !== undefined) {
      throw new GatewayStoreConfigError("NEXUS_GATEWAY_DB file: URL cannot include a port");
    }
    const host = percentDecodeOnce(
      authMatch.groups.host_br ?? authMatch.groups.host ?? "",
    ).toLowerCase();
    if (host !== "" && host !== "localhost") {
      throw new GatewayStoreConfigError(
        `NEXUS_GATEWAY_DB file: URL host must be empty or localhost, got ${JSON.stringify(host)}`,
      );
    }
  }

  const decodedPath = percentDecodeOnce(match.groups.path ?? "");
  if (!decodedPath) {
    throw new GatewayStoreConfigError("NEXUS_GATEWAY_DB file: URL must include a path");
  }
  if (decodedPath.includes("\0")) {
    throw new GatewayStoreConfigError("NEXUS_GATEWAY_DB file: URL path cannot contain NUL bytes");
  }

  const isInMemory = decodedPath === ":memory:" && match.groups.authority === undefined;
  if (match.groups.query !== undefined) {
    validateQuery(match.groups.query, isInMemory);
  }
  return isInMemory ? { kind: "memory" } : { kind: "file", path: decodedPath };
}

/**
 * Opt-in ACP context aliases (`NEXUS_ACP_CONTEXT_ALIASES=1`, default off). Read once by each
 * Gateway bootstrap. Off: no alias store initialization, no descriptor request to Core, and
 * `_nexus/context/resolve` is forwarded like any other unknown method. On: every ACP channel
 * open asks Core for private context descriptors and REQUIRES a Core that carries the
 * context-descriptor seam; an older Core fails the channel closed with "context aliases
 * unsupported by this Core" (no reopen without the field). The `_nexus/context/alias`
 * notification is best-effort discovery only, never durable completion; a lost notification
 * means that client has no alias, and there is no alias recovery or listing.
 */
export function gatewayAcpContextAliasesEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return env.NEXUS_ACP_CONTEXT_ALIASES === "1";
}

function expandHomePath(path: string, home: string): string {
  if (path === "~") return home;
  if (path.startsWith("~/")) return join(home, path.slice(2));
  return path;
}

/** Resolve the Gateway-owned canonical database. Network libSQL is outside the local cutoff. */
export function gatewayStoreConfig(
  env: NodeJS.ProcessEnv = process.env,
  home: string = homedir(),
): GatewayStoreConfig {
  const configured = env.NEXUS_GATEWAY_DB?.trim() || env.NEXUS_WEBCONSOLE_DB?.trim();
  const nexusHome = env.NEXUS_HOME?.trim();
  const defaultDir = nexusHome ? expandHomePath(nexusHome, home) : join(home, ".nexus");
  const raw = configured || `file:${join(defaultDir, "gateway.db")}`;
  if (!/^file:/i.test(raw)) {
    throw new GatewayStoreConfigError(
      "NEXUS_GATEWAY_DB must be a local file: URL for this release",
    );
  }

  const rest = raw.slice("file:".length);
  if (!rest) {
    throw new GatewayStoreConfigError("NEXUS_GATEWAY_DB file: URL must include a path");
  }
  const url = `file:${expandHomePath(rest, home)}`;
  parseLocalGatewayStoreUrl(url);
  return { url };
}
