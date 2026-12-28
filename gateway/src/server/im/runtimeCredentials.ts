// Runtime credential resolution for IM accounts without SecretStore (SDK 1.0, T-898).
// Credentials live only in the operator's environment or a user-owned 0600 file; Nexus never
// stores, logs, or persists them in gateway.db.
import { closeSync, constants, fstatSync, openSync, readSync } from "node:fs";
import { isAbsolute } from "node:path";

import type { ImAccount } from "./accounts";

const MAX_CREDENTIALS_FILE_BYTES = 32 * 1024;
const MAX_CONFIG_DEPTH = 32;
const ENV_NAME_RE = /^[A-Z][A-Z0-9_]{0,63}$/;
const CRED_KEY_RE = /^[A-Za-z][A-Za-z0-9_]{0,63}$/;

// Normalized (lowercase, stripped of '_' and '-') key fragments that indicate inline secrets.
const FORBIDDEN_KEY_FRAGMENTS = [
  "token",
  "secret",
  "password",
  "passwd",
  "apikey",
  "credential",
  "privatekey",
];

// Top-level config keys that reference external credential sources rather than inline secret values.
const ALLOWED_TOP_LEVEL_CREDENTIAL_REFS = new Set(["credentialEnv", "credentialsFile"]);

export interface ResolvedRuntimeCredentials {
  ok: true;
  credentials: Record<string, string>;
}

export interface FailedRuntimeCredentials {
  ok: false;
  reason: string;
}

export type RuntimeCredentialsResult = ResolvedRuntimeCredentials | FailedRuntimeCredentials;

function isSecretLikeKey(key: string): boolean {
  const normalized = key.toLowerCase().replace(/[_-]/g, "");
  return FORBIDDEN_KEY_FRAGMENTS.some((frag) => normalized.includes(frag));
}

function validateCredentialEnvMap(value: unknown): void {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("config.credentialEnv must be an object mapping credential keys to env var names");
  }
  for (const [k, varName] of Object.entries(value as Record<string, unknown>)) {
    if (!CRED_KEY_RE.test(k) || typeof varName !== "string" || !ENV_NAME_RE.test(varName)) {
      throw new Error(
        `config.credentialEnv.${k} must be a valid environment variable name (never an inline token value)`,
      );
    }
  }
}

function walkAssertNoInlineSecrets(value: unknown, path: string, depth: number): void {
  if (depth > MAX_CONFIG_DEPTH) {
    throw new Error(`config nesting exceeds maximum depth (${MAX_CONFIG_DEPTH})`);
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i += 1) {
      walkAssertNoInlineSecrets(value[i], `${path}[${i}]`, depth + 1);
    }
    return;
  }
  if (!value || typeof value !== "object") return;

  for (const [key, child] of Object.entries(value as Record<string, unknown>)) {
    const childPath = path ? `${path}.${key}` : key;
    if (depth === 0 && ALLOWED_TOP_LEVEL_CREDENTIAL_REFS.has(key)) {
      if (key === "credentialEnv") {
        validateCredentialEnvMap(child);
      } else if (key === "credentialsFile") {
        if (typeof child !== "string" || !child.trim()) {
          throw new Error("config.credentialsFile must be a non-empty file path string");
        }
      }
      continue;
    }
    if (isSecretLikeKey(key)) {
      throw new Error(
        `config.${childPath} is forbidden: Nexus 1.0 never stores IM tokens in gateway.db; use credentialEnv or credentialsFile`,
      );
    }
    walkAssertNoInlineSecrets(child, childPath, depth + 1);
  }
}

/** Recursively & case-insensitively refuse plaintext secret keys in im_accounts.config_json. */
export function assertNoInlineSecretsInConfig(config: Record<string, unknown>): void {
  if (!config || typeof config !== "object" || Array.isArray(config)) {
    throw new Error("config must be a plain object");
  }
  walkAssertNoInlineSecrets(config, "", 0);
}

function walkRedact(value: unknown, depth: number): unknown {
  if (depth > MAX_CONFIG_DEPTH) return "[REDACTED]";
  if (Array.isArray(value)) {
    return value.map((item) => walkRedact(item, depth + 1));
  }
  if (!value || typeof value !== "object") return value;
  const out: Record<string, unknown> = {};
  for (const [key, child] of Object.entries(value as Record<string, unknown>)) {
    if (depth === 0 && ALLOWED_TOP_LEVEL_CREDENTIAL_REFS.has(key)) {
      if (key === "credentialEnv") {
        try {
          validateCredentialEnvMap(child);
          out[key] = { ...(child as Record<string, string>) };
        } catch {
          out[key] = "[REDACTED]";
        }
      } else {
        out[key] = typeof child === "string" ? child : "[REDACTED]";
      }
      continue;
    }
    if (isSecretLikeKey(key)) {
      out[key] = "[REDACTED]";
      continue;
    }
    out[key] = walkRedact(child, depth + 1);
  }
  return out;
}

/** Defense-in-depth redactor for publicAccount() responses. */
export function redactConfigForOutput(config: Record<string, unknown>): Record<string, unknown> {
  if (!config || typeof config !== "object" || Array.isArray(config)) return {};
  return walkRedact(config, 0) as Record<string, unknown>;
}

function readBoundedFdUtf8(fd: number, maxBytes: number): { ok: true; text: string } | { ok: false; reason: string } {
  const chunks: Buffer[] = [];
  let total = 0;
  const scratch = Buffer.allocUnsafe(Math.min(8192, maxBytes + 1));
  while (true) {
    const remaining = maxBytes + 1 - total;
    const toRead = Math.min(scratch.length, remaining);
    const n = readSync(fd, scratch, 0, toRead, null);
    if (n === 0) break;
    total += n;
    if (total > maxBytes) {
      return { ok: false, reason: "credentials_file_too_large" };
    }
    chunks.push(Buffer.from(scratch.subarray(0, n)));
  }
  return { ok: true, text: Buffer.concat(chunks, total).toString("utf8") };
}

export function resolveAccountRuntimeCredentials(
  account: Pick<ImAccount, "adapter" | "provider" | "config">,
  env: NodeJS.ProcessEnv = process.env,
): RuntimeCredentialsResult {
  const cfg = account.config ?? {};
  const filePath = cfg.credentialsFile;
  if (filePath !== undefined) {
    if (typeof filePath !== "string" || !filePath.trim() || !isAbsolute(filePath)) {
      return { ok: false, reason: "credentials_file_invalid" };
    }
    let fd: number | undefined;
    try {
      const openFlags = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0);
      fd = openSync(filePath, openFlags);
      const st = fstatSync(fd);
      if (!st.isFile()) {
        return { ok: false, reason: "credentials_file_invalid" };
      }
      if (process.platform !== "win32" && (st.mode & 0o077) !== 0) {
        return { ok: false, reason: "credentials_file_insecure" };
      }
      if (process.platform !== "win32" && typeof process.getuid === "function" && st.uid !== process.getuid()) {
        return { ok: false, reason: "credentials_file_owner_mismatch" };
      }
      if (st.size > MAX_CREDENTIALS_FILE_BYTES) {
        return { ok: false, reason: "credentials_file_too_large" };
      }
      const readRes = readBoundedFdUtf8(fd, MAX_CREDENTIALS_FILE_BYTES);
      if (!readRes.ok) return readRes;
      const parsed: unknown = JSON.parse(readRes.text);
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        return { ok: false, reason: "credentials_file_malformed" };
      }
      const credentials: Record<string, string> = {};
      for (const [k, v] of Object.entries(parsed as Record<string, unknown>)) {
        if (!CRED_KEY_RE.test(k) || typeof v !== "string") continue;
        const trimmed = v.trim();
        if (trimmed) credentials[k] = trimmed;
      }
      return { ok: true, credentials };
    } catch (error) {
      const code = (error as NodeJS.ErrnoException | undefined)?.code;
      if (code === "ELOOP") {
        return { ok: false, reason: "credentials_file_invalid" };
      }
      return { ok: false, reason: "credentials_file_unreadable" };
    } finally {
      if (fd !== undefined) {
        try {
          closeSync(fd);
        } catch {
          // ignore close errors
        }
      }
    }
  }

  const envMapRaw = cfg.credentialEnv;
  const envMap: Record<string, string> = {};
  if (envMapRaw !== undefined) {
    if (!envMapRaw || typeof envMapRaw !== "object" || Array.isArray(envMapRaw)) {
      return { ok: false, reason: "credential_env_invalid" };
    }
    for (const [k, varName] of Object.entries(envMapRaw as Record<string, unknown>)) {
      if (!CRED_KEY_RE.test(k) || typeof varName !== "string" || !ENV_NAME_RE.test(varName)) {
        return { ok: false, reason: "credential_env_invalid" };
      }
      envMap[k] = varName;
    }
  } else if (account.adapter === "slack" || account.provider === "slack") {
    envMap.botToken = "SLACK_BOT_TOKEN";
    envMap.appToken = "SLACK_APP_TOKEN";
  }

  const credentials: Record<string, string> = {};
  for (const [k, varName] of Object.entries(envMap)) {
    const val = env[varName];
    if (typeof val === "string" && val.trim()) {
      credentials[k] = val.trim();
    }
  }
  return { ok: true, credentials };
}
