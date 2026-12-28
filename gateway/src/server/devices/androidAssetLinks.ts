import { lstatSync, readdirSync, readFileSync, realpathSync } from "node:fs";
import { homedir } from "node:os";
import { isAbsolute, join } from "node:path";

export interface AndroidAppLinkEntry {
  readonly packageName: string;
  readonly sha256CertFingerprint: string;
  readonly relations?: readonly string[];
}

export interface AndroidAssetLinksStatement {
  readonly relation: readonly string[];
  readonly target: {
    readonly namespace: "android_app";
    readonly package_name: string;
    readonly sha256_cert_fingerprints: readonly string[];
  };
}

export interface ResolveAndroidAppLinksOptions {
  readonly env?: NodeJS.ProcessEnv;
  readonly nexusHome?: string;
  readonly explicitEntries?: readonly AndroidAppLinkEntry[];
}

export const ANDROID_ASSET_LINKS_PATH = "/.well-known/assetlinks.json";
export const ANDROID_APP_LINKS_ENV = "NEXUS_ANDROID_APP_LINKS";
export const ANDROID_APP_LINKS_DIR_ENV = "NEXUS_ANDROID_APP_LINKS_DIR";
export const ANDROID_APP_LINKS_SUBDIR = "android-app-links.d";

export const DEFAULT_ANDROID_ASSET_LINK_RELATIONS: readonly string[] = Object.freeze([
  "delegate_permission/common.get_login_creds",
]);

export const ALLOWED_ANDROID_ASSET_LINK_RELATIONS: ReadonlySet<string> = new Set([
  "delegate_permission/common.get_login_creds",
  "delegate_permission/common.handle_all_urls",
]);

const ANDROID_PACKAGE_NAME_RE = /^[a-zA-Z][a-zA-Z0-9_]*(\.[a-zA-Z][a-zA-Z0-9_]*)+$/;
const SHA256_CERT_FINGERPRINT_RE = /^([0-9A-Fa-f]{2}:){31}[0-9A-Fa-f]{2}$/;
const ANDROID_APK_KEY_HASH_ORIGIN_RE = /^android:apk-key-hash:[A-Za-z0-9_-]{43}$/;
const MAX_REGISTRATION_FILES = 32;
const MAX_REGISTRATION_FILE_BYTES = 64 * 1024;

export function isValidAndroidPackageName(raw: string): boolean {
  if (typeof raw !== "string") return false;
  const trimmed = raw.trim();
  if (trimmed !== raw || trimmed.length === 0 || trimmed.length > 255) return false;
  return ANDROID_PACKAGE_NAME_RE.test(trimmed);
}

export function normalizeSha256CertFingerprint(raw: string): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (trimmed !== raw || !SHA256_CERT_FINGERPRINT_RE.test(trimmed)) {
    return null;
  }
  return trimmed.toUpperCase();
}

export function sha256CertFingerprintToAndroidOrigin(fingerprint: string): string | null {
  const normalized = normalizeSha256CertFingerprint(fingerprint);
  if (!normalized) return null;
  const rawBytes = Buffer.from(normalized.replace(/:/g, ""), "hex");
  if (rawBytes.length !== 32) return null;
  const origin = `android:apk-key-hash:${rawBytes.toString("base64url")}`;
  return ANDROID_APK_KEY_HASH_ORIGIN_RE.test(origin) ? origin : null;
}

export function isValidAndroidApkKeyHashOrigin(origin: string): boolean {
  return typeof origin === "string" && ANDROID_APK_KEY_HASH_ORIGIN_RE.test(origin);
}

function normalizeAndroidAssetLinkRelations(raw: unknown): readonly string[] | null {
  if (raw === undefined) {
    return DEFAULT_ANDROID_ASSET_LINK_RELATIONS;
  }
  if (!Array.isArray(raw) || raw.length === 0) return null;
  const deduped = new Set<string>();
  for (const item of raw) {
    if (typeof item !== "string" || !ALLOWED_ANDROID_ASSET_LINK_RELATIONS.has(item)) {
      return null;
    }
    deduped.add(item);
  }
  return [...deduped];
}

function normalizeAndroidAppLinkEntry(raw: unknown): AndroidAppLinkEntry | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const candidate = raw as {
    packageName?: unknown;
    sha256CertFingerprint?: unknown;
    relations?: unknown;
  };
  if (typeof candidate.packageName !== "string" || !isValidAndroidPackageName(candidate.packageName)) {
    return null;
  }
  if (typeof candidate.sha256CertFingerprint !== "string") {
    return null;
  }
  const normalizedFingerprint = normalizeSha256CertFingerprint(candidate.sha256CertFingerprint);
  if (!normalizedFingerprint) return null;
  const normalizedRelations = normalizeAndroidAssetLinkRelations(candidate.relations);
  if (!normalizedRelations) return null;
  return {
    packageName: candidate.packageName,
    sha256CertFingerprint: normalizedFingerprint,
    relations: normalizedRelations,
  };
}

function parseEntryList(rawJson: string): AndroidAppLinkEntry[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawJson);
  } catch {
    return [];
  }
  const items = Array.isArray(parsed) ? parsed : [parsed];
  const out: AndroidAppLinkEntry[] = [];
  for (const item of items) {
    const valid = normalizeAndroidAppLinkEntry(item);
    if (valid) out.push(valid);
  }
  return out;
}

function dedupeEntries(entries: readonly AndroidAppLinkEntry[]): readonly AndroidAppLinkEntry[] {
  const seen = new Set<string>();
  const out: AndroidAppLinkEntry[] = [];
  for (const entry of entries) {
    const relations = entry.relations ?? DEFAULT_ANDROID_ASSET_LINK_RELATIONS;
    const key = `${entry.packageName}\0${entry.sha256CertFingerprint}\0${relations.join(",")}`;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push({
      packageName: entry.packageName,
      sha256CertFingerprint: entry.sha256CertFingerprint,
      relations,
    });
  }
  return out;
}

function resolveRegistrationDir(env: NodeJS.ProcessEnv, nexusHome?: string): string | null {
  const explicitDir = env[ANDROID_APP_LINKS_DIR_ENV]?.trim();
  if (explicitDir) {
    return isAbsolute(explicitDir) ? explicitDir : null;
  }
  const home = nexusHome?.trim() || env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
  if (!home || !isAbsolute(home)) return null;
  return join(home, ANDROID_APP_LINKS_SUBDIR);
}

function readRegistrationDirEntries(dirPath: string): AndroidAppLinkEntry[] {
  const uid = process.getuid?.();
  let dirStat;
  let canonicalDir: string;
  try {
    dirStat = lstatSync(dirPath);
    canonicalDir = realpathSync(dirPath);
  } catch {
    return [];
  }
  if (!dirStat.isDirectory() || canonicalDir !== dirPath) return [];
  const posix = process.platform !== "win32";
  if (posix && uid !== undefined && dirStat.uid !== uid) return [];
  // Require owner-only permissions (no group/other access) on the registration directory.
  if (posix && (dirStat.mode & 0o077) !== 0) return [];

  let names: string[];
  try {
    names = readdirSync(dirPath)
      .filter((name) => name.endsWith(".json") && !name.startsWith("."))
      .sort()
      .slice(0, MAX_REGISTRATION_FILES);
  } catch {
    return [];
  }

  const out: AndroidAppLinkEntry[] = [];
  for (const name of names) {
    const filePath = join(dirPath, name);
    let fileStat;
    let canonicalFile: string;
    try {
      fileStat = lstatSync(filePath);
      canonicalFile = realpathSync(filePath);
    } catch {
      continue;
    }
    if (!fileStat.isFile() || canonicalFile !== filePath) continue;
    if (posix && uid !== undefined && fileStat.uid !== uid) continue;
    if (posix && (fileStat.mode & 0o077) !== 0) continue;
    if (fileStat.size <= 0 || fileStat.size > MAX_REGISTRATION_FILE_BYTES) continue;

    try {
      const raw = readFileSync(filePath, "utf8");
      out.push(...parseEntryList(raw));
    } catch {
      // Fail closed: skip unreadable files.
    }
  }
  return out;
}

/**
 * Resolve configured Android app associations.
 * Empty by default (neutral broker: no hard-coded app entries).
 *
 * Associations may be supplied via:
 *  - explicit `explicitEntries` (programmatic/test injection),
 *  - `NEXUS_ANDROID_APP_LINKS` JSON array in env (relay & operator config),
 *  - owner-only (`0700`/`0600`) JSON files under `<nexusHome>/android-app-links.d/`
 *    registered by local opt-in services when enabled.
 */
export function resolveConfiguredAndroidAppLinks(
  options: ResolveAndroidAppLinksOptions = {},
): readonly AndroidAppLinkEntry[] {
  if (options.explicitEntries !== undefined) {
    const normalized: AndroidAppLinkEntry[] = [];
    for (const entry of options.explicitEntries) {
      const valid = normalizeAndroidAppLinkEntry(entry);
      if (valid) normalized.push(valid);
    }
    return dedupeEntries(normalized);
  }

  const env = options.env ?? process.env;
  const entries: AndroidAppLinkEntry[] = [];

  const rawEnv = env[ANDROID_APP_LINKS_ENV]?.trim();
  if (rawEnv) {
    entries.push(...parseEntryList(rawEnv));
  }

  const regDir = resolveRegistrationDir(env, options.nexusHome);
  if (regDir) {
    entries.push(...readRegistrationDirEntries(regDir));
  }

  return dedupeEntries(entries);
}

export function resolveAllowedAndroidWebAuthnOrigins(
  options: ResolveAndroidAppLinksOptions = {},
): readonly string[] {
  const origins = new Set<string>();
  for (const entry of resolveConfiguredAndroidAppLinks(options)) {
    const origin = sha256CertFingerprintToAndroidOrigin(entry.sha256CertFingerprint);
    if (origin) origins.add(origin);
  }
  return [...origins];
}

export function buildAndroidAssetLinksDocument(
  entries: readonly AndroidAppLinkEntry[],
): readonly AndroidAssetLinksStatement[] {
  return entries.map((entry) => ({
    relation: [...(entry.relations ?? DEFAULT_ANDROID_ASSET_LINK_RELATIONS)],
    target: {
      namespace: "android_app",
      package_name: entry.packageName,
      sha256_cert_fingerprints: [entry.sha256CertFingerprint],
    },
  }));
}

/**
 * Build the `/.well-known/assetlinks.json` HTTP response when associations are
 * configured, or `null` when the configured list is empty so callers fall
 * through unchanged.
 */
export function serveAndroidAssetLinks(
  method: string,
  entries: readonly AndroidAppLinkEntry[],
): Response | null {
  if (entries.length === 0) {
    return null;
  }

  const bodyText = `${JSON.stringify(buildAndroidAssetLinksDocument(entries), null, 2)}\n`;
  const bodyBytes = Buffer.from(bodyText, "utf8");
  const headers = new Headers({
    "content-type": "application/json",
    "content-length": String(bodyBytes.byteLength),
    "cache-control": "public, max-age=300",
  });

  if (method.toUpperCase() === "HEAD") {
    return new Response(null, { status: 200, headers });
  }
  return new Response(new Uint8Array(bodyBytes), { status: 200, headers });
}
