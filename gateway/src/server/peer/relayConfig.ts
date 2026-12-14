import { existsSync, readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parse as parseToml } from "smol-toml";

import { resolveNexusHome } from "./nodeIdentity";
import { resolveRelayControlWsUrl } from "./protocol";

/**
 * Data-driven peer relay catalog & node setting resolution.
 *
 * Design invariant: NEVER hardcode any relay hostname or URL in source code.
 * Default relay choices are supplied strictly as external JSON data
 * (`<NEXUS_HOME>/relays.json` or the package-shipped `config/relays.json`),
 * picked once at first onboarding and persisted as a node setting that operators
 * can inspect, override (self-host), or disable.
 */

export const RELAY_CATALOG_FILENAME = "relays.json";
const DISABLED_TOKENS = new Set(["none", "off", "disabled", "false"]);

export interface RelayCatalogEntry {
  id: string;
  label?: string;
  url: string;
  default?: boolean;
}

export interface RelayCatalog {
  version: 1;
  relays: RelayCatalogEntry[];
  sourcePath: string;
}

export interface PeerTomlConfig {
  relayUrl?: string | null;
  relayDisabled?: boolean;
  allowTalkLinks?: boolean;
}

export function isRelayDisableSentinel(raw: string | null | undefined): boolean {
  if (typeof raw !== "string") return false;
  return DISABLED_TOKENS.has(raw.trim().toLowerCase());
}

/** Normalize and validate a peer relay base URL (`http(s)` or `ws(s)`, no credentials or fragment). */
export function normalizePeerRelayBaseUrl(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new Error("peer relay URL cannot be empty");
  }
  // Validates protocol, absence of embedded credentials, and absence of fragment.
  resolveRelayControlWsUrl(trimmed);
  const parsed = new URL(trimmed);
  parsed.search = "";
  parsed.hash = "";
  return parsed.toString().replace(/\/+$/, "");
}

/**
 * Resolve candidate paths for the shipped `config/relays.json` data file relative to
 * the running Gateway bundle (`dist-gateway/headless.mjs`) or source tree (`src/server/peer/`).
 */
export function defaultShippedRelayCatalogPaths(): string[] {
  let here: string;
  try {
    here = dirname(fileURLToPath(import.meta.url));
  } catch {
    here = process.cwd();
  }
  const candidates = [
    // Bundled package: <pkg>/dist-gateway/headless.mjs -> <pkg>/config/relays.json
    resolve(here, "..", "config", RELAY_CATALOG_FILENAME),
    // Source tree: <pkg>/src/server/peer/relayConfig.ts -> <pkg>/config/relays.json
    resolve(here, "..", "..", "..", "config", RELAY_CATALOG_FILENAME),
    // Fallback relative to cwd when executed from gateway root
    resolve(process.cwd(), "config", RELAY_CATALOG_FILENAME),
    resolve(process.cwd(), "gateway", "config", RELAY_CATALOG_FILENAME),
  ];
  return [...new Set(candidates)];
}

/** Read and validate a `relays.json` data file. Returns `null` if absent or unreadable. */
export function readRelayCatalogFile(filePath: string): RelayCatalog | null {
  if (!filePath || !existsSync(filePath)) return null;
  let raw: string;
  try {
    raw = readFileSync(filePath, "utf8");
  } catch {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const obj = parsed as { version?: unknown; relays?: unknown };
  if (obj.version !== 1 || !Array.isArray(obj.relays)) return null;

  const relays: RelayCatalogEntry[] = [];
  for (const item of obj.relays) {
    if (!item || typeof item !== "object" || Array.isArray(item)) continue;
    const rec = item as Record<string, unknown>;
    const id = typeof rec.id === "string" ? rec.id.trim() : "";
    const rawUrl = typeof rec.url === "string" ? rec.url.trim() : "";
    if (!id || !rawUrl) continue;
    let url: string;
    try {
      url = normalizePeerRelayBaseUrl(rawUrl);
    } catch {
      continue;
    }
    const label = typeof rec.label === "string" && rec.label.trim() ? rec.label.trim() : undefined;
    relays.push({
      id,
      ...(label ? { label } : {}),
      url,
      ...(rec.default === true ? { default: true } : {}),
    });
  }
  if (relays.length === 0) return null;
  return { version: 1, relays, sourcePath: filePath };
}

/**
 * Load the active relay catalog data file in priority order:
 * 1. Explicit `options.catalogPath`
 * 2. `NEXUS_PEER_RELAY_CATALOG` env override (if set to a non-empty path; `"none"`/`"off"` disables)
 * 3. `<nexusHome>/relays.json` (user/org/self-hosted catalog)
 * 4. Shipped `config/relays.json` data file (unless `options.includeShippedDefault === false`)
 */
export function loadRelayCatalog(options: {
  nexusHome?: string;
  catalogPath?: string | null;
  includeShippedDefault?: boolean;
  env?: NodeJS.ProcessEnv;
} = {}): RelayCatalog | null {
  const env = options.env ?? process.env;
  if (options.catalogPath === null) return null;
  if (typeof options.catalogPath === "string" && options.catalogPath.trim()) {
    if (isRelayDisableSentinel(options.catalogPath)) return null;
    return readRelayCatalogFile(options.catalogPath.trim());
  }

  const envCatalog = env.NEXUS_PEER_RELAY_CATALOG?.trim();
  if (envCatalog) {
    if (isRelayDisableSentinel(envCatalog)) return null;
    return readRelayCatalogFile(envCatalog);
  }

  const home = options.nexusHome?.trim() || resolveNexusHome(env);
  const homeCatalog = readRelayCatalogFile(join(home, RELAY_CATALOG_FILENAME));
  if (homeCatalog) return homeCatalog;

  if (options.includeShippedDefault === false) {
    return null;
  }

  for (const candidate of defaultShippedRelayCatalogPaths()) {
    const shipped = readRelayCatalogFile(candidate);
    if (shipped) return shipped;
  }
  return null;
}

/** Pick the default relay entry from a loaded catalog (first `default: true`, else first entry). */
export function pickDefaultRelayFromCatalog(catalog: RelayCatalog | null): RelayCatalogEntry | null {
  if (!catalog || catalog.relays.length === 0) return null;
  return catalog.relays.find((entry) => entry.default === true) ?? catalog.relays[0] ?? null;
}

/** Read `[peer]` settings from `<nexusHome>/nexus.toml` if present. */
export function readPeerTomlConfig(
  nexusHome?: string,
  env: NodeJS.ProcessEnv = process.env,
): PeerTomlConfig {
  const home = nexusHome?.trim() || resolveNexusHome(env);
  const tomlPath = join(home, "nexus.toml");
  if (!existsSync(tomlPath)) return {};
  let raw: string;
  try {
    raw = readFileSync(tomlPath, "utf8");
  } catch {
    return {};
  }
  let doc: unknown;
  try {
    doc = parseToml(raw);
  } catch {
    return {};
  }
  if (!doc || typeof doc !== "object" || Array.isArray(doc)) return {};
  const peer = (doc as Record<string, unknown>).peer;
  if (!peer || typeof peer !== "object" || Array.isArray(peer)) return {};
  const peerObj = peer as Record<string, unknown>;

  const out: PeerTomlConfig = {};
  if (typeof peerObj.allow_talk_links === "boolean") {
    out.allowTalkLinks = peerObj.allow_talk_links;
  }
  if (typeof peerObj.relay_url === "string") {
    const trimmed = peerObj.relay_url.trim();
    if (!trimmed || isRelayDisableSentinel(trimmed)) {
      out.relayDisabled = true;
      out.relayUrl = null;
    } else {
      try {
        out.relayUrl = normalizePeerRelayBaseUrl(trimmed);
      } catch {
        // Ignore malformed toml entry; surfaced cleanly when validated.
      }
    }
  }
  return out;
}

/**
 * Resolve whether Talk-mode links are allowed for the headless production Gateway.
 * Enabled by default for zero-config adoption; explicit opt-out via
 * `NEXUS_ALLOW_TALK_LINKS=0` or `[peer].allow_talk_links = false` in `nexus.toml`.
 */
export function resolveHeadlessAllowTalkLinks(
  nexusHome?: string,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  const toml = readPeerTomlConfig(nexusHome, env);
  if (typeof toml.allowTalkLinks === "boolean") {
    return toml.allowTalkLinks;
  }
  const envVal = env.NEXUS_ALLOW_TALK_LINKS?.trim().toLowerCase();
  if (envVal === "0" || envVal === "false" || envVal === "no" || envVal === "off") {
    return false;
  }
  return true;
}
