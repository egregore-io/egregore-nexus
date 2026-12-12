// Runtime credential resolution for IM accounts without SecretStore (SDK 1.0, T-898).
// Credentials live only in the operator's environment or a user-owned 0600 file; Nexus never
// stores, logs, or persists them in gateway.db.
import { lstatSync, readFileSync } from "node:fs";
import { isAbsolute } from "node:path";

import type { ImAccount } from "./accounts";

const MAX_CREDENTIALS_FILE_BYTES = 32 * 1024;
const ENV_NAME_RE = /^[A-Z][A-Z0-9_]{0,63}$/;
const CRED_KEY_RE = /^[A-Za-z][A-Za-z0-9_]{0,63}$/;
const FORBIDDEN_CONFIG_KEYS = new Set([
  "botToken",
  "appToken",
  "token",
  "secret",
  "password",
  "credentials",
  "apiKey",
  "api_key",
  "bot_token",
  "app_token",
]);

export interface ResolvedRuntimeCredentials {
  ok: true;
  credentials: Record<string, string>;
}

export interface FailedRuntimeCredentials {
  ok: false;
  reason: string;
}

export type RuntimeCredentialsResult = ResolvedRuntimeCredentials | FailedRuntimeCredentials;

/** Refuse plaintext token keys in im_accounts.config_json so secrets never land in gateway.db. */
export function assertNoInlineSecretsInConfig(config: Record<string, unknown>): void {
  for (const key of Object.keys(config)) {
    if (FORBIDDEN_CONFIG_KEYS.has(key)) {
      throw new Error(
        `config.${key} is forbidden: Nexus 1.0 never stores IM tokens in gateway.db; use credentialEnv or credentialsFile`,
      );
    }
  }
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
    try {
      const st = lstatSync(filePath);
      if (st.isSymbolicLink() || !st.isFile()) {
        return { ok: false, reason: "credentials_file_invalid" };
      }
      if ((st.mode & 0o077) !== 0) {
        return { ok: false, reason: "credentials_file_insecure" };
      }
      if (st.size > MAX_CREDENTIALS_FILE_BYTES) {
        return { ok: false, reason: "credentials_file_too_large" };
      }
      const parsed: unknown = JSON.parse(readFileSync(filePath, "utf8"));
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
    } catch {
      return { ok: false, reason: "credentials_file_unreadable" };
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
