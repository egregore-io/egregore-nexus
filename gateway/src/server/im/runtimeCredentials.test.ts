import { chmodSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import {
  assertNoInlineSecretsInConfig,
  redactConfigForOutput,
  resolveAccountRuntimeCredentials,
} from "./runtimeCredentials";
import { createClient } from "@libsql/client";
import { migrateGatewayStore } from "@server/store/migrations";
import { createImAccount, setImAccountConfig } from "./accounts";

const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

describe("IM runtime credentials (no SecretStore in 1.0)", () => {
  it("refuses plaintext secret keys in account config (recursive and case-insensitive)", () => {
    for (const key of ["botToken", "appToken", "token", "secret", "password", "credentials"]) {
      expect(() => assertNoInlineSecretsInConfig({ [key]: "xoxb-secret" })).toThrow(/forbidden/);
    }
    // Runner HOLD repros: mixed-case top-level, nested object, nested array, and malformed credentialEnv
    expect(() => assertNoInlineSecretsInConfig({ BotToken: "xoxb-secret" })).toThrow(/forbidden/);
    expect(() => assertNoInlineSecretsInConfig({ nested: { botToken: "xoxb-secret" } })).toThrow(/forbidden/);
    expect(() => assertNoInlineSecretsInConfig({ items: [{ apiKey: "sk-secret" }] })).toThrow(/forbidden/);
    expect(() => assertNoInlineSecretsInConfig({ credentialEnv: { botToken: "xoxb-not-an-env-name" } })).toThrow(/credentialEnv/);
    expect(() => assertNoInlineSecretsInConfig({ mirrorThreads: true, credentialEnv: { botToken: "MY_BOT" } })).not.toThrow();
  });

  it("resolves Slack tokens from default env vars when unset in config", () => {
    const res = resolveAccountRuntimeCredentials(
      { adapter: "slack", provider: "slack", config: {} },
      { SLACK_BOT_TOKEN: "xoxb-1", SLACK_APP_TOKEN: "xapp-2" },
    );
    expect(res).toEqual({ ok: true, credentials: { botToken: "xoxb-1", appToken: "xapp-2" } });
  });

  it("resolves explicit credentialEnv mappings and rejects invalid env names", () => {
    const okRes = resolveAccountRuntimeCredentials(
      { adapter: "custom", provider: "custom", config: { credentialEnv: { apiToken: "CUSTOM_TOKEN" } } },
      { CUSTOM_TOKEN: "tok-123" },
    );
    expect(okRes).toEqual({ ok: true, credentials: { apiToken: "tok-123" } });

    const badRes = resolveAccountRuntimeCredentials(
      { adapter: "custom", provider: "custom", config: { credentialEnv: { apiToken: "bad-name" } } },
      {},
    );
    expect(badRes).toEqual({ ok: false, reason: "credential_env_invalid" });
  });

  it("reads 0600 credentialsFile and rejects symlinks, relative paths, and world-readable files", () => {
    const dir = mkdtempSync(join(tmpdir(), "nexus-im-creds-"));
    dirs.push(dir);
    const credFile = join(dir, "slack.json");
    writeFileSync(credFile, JSON.stringify({ botToken: "xoxb-file", appToken: "xapp-file" }), { mode: 0o600 });
    chmodSync(credFile, 0o600);

    expect(
      resolveAccountRuntimeCredentials({ adapter: "slack", provider: "slack", config: { credentialsFile: credFile } }, {}),
    ).toEqual({ ok: true, credentials: { botToken: "xoxb-file", appToken: "xapp-file" } });

    // World/group-readable fails closed
    chmodSync(credFile, 0o644);
    expect(
      resolveAccountRuntimeCredentials({ adapter: "slack", provider: "slack", config: { credentialsFile: credFile } }, {}),
    ).toEqual({ ok: false, reason: "credentials_file_insecure" });

    // Symlink fails closed
    chmodSync(credFile, 0o600);
    const link = join(dir, "link.json");
    symlinkSync(credFile, link);
    expect(
      resolveAccountRuntimeCredentials({ adapter: "slack", provider: "slack", config: { credentialsFile: link } }, {}),
    ).toEqual({ ok: false, reason: "credentials_file_invalid" });

    // Relative path fails closed
    expect(
      resolveAccountRuntimeCredentials({ adapter: "slack", provider: "slack", config: { credentialsFile: "relative.json" } }, {}),
    ).toEqual({ ok: false, reason: "credentials_file_invalid" });

    // Oversized file (> 32 KiB) fails closed via bounded fd read
    const bigFile = join(dir, "big.json");
    writeFileSync(bigFile, JSON.stringify({ botToken: "x".repeat(40 * 1024) }), { mode: 0o600 });
    chmodSync(bigFile, 0o600);
    expect(
      resolveAccountRuntimeCredentials({ adapter: "slack", provider: "slack", config: { credentialsFile: bigFile } }, {}),
    ).toEqual({ ok: false, reason: "credentials_file_too_large" });
  });

  it("enforces recursive inline-secret guard in accounts.ts createImAccount and setImAccountConfig, and redacts on output", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      for (const badConfig of [
        { BotToken: "xoxb-secret" },
        { nested: { botToken: "xoxb-secret" } },
        { items: [{ apiKey: "sk-secret" }] },
      ]) {
        await expect(
          createImAccount(db, {
            accountId: "bad",
            adapter: "slack",
            provider: "slack",
            agentId: "a_1",
            agentName: "bot",
            config: badConfig,
          }),
        ).rejects.toThrow(/forbidden/);
      }
      await createImAccount(db, {
        accountId: "good",
        adapter: "slack",
        provider: "slack",
        agentId: "a_1",
        agentName: "bot",
        config: { mirrorThreads: true, credentialEnv: { botToken: "SLACK_BOT_TOKEN" } },
      });
      await expect(
        setImAccountConfig(db, "good", { nested: { apiKey: "sk-secret" } }),
      ).rejects.toThrow(/forbidden/);

      const redacted = redactConfigForOutput({
        mirrorThreads: true,
        credentialEnv: { botToken: "SLACK_BOT_TOKEN" },
        nested: { botToken: "xoxb-leak" },
        items: [{ apiKey: "sk-leak" }],
      });
      expect(JSON.stringify(redacted)).not.toContain("xoxb-leak");
      expect(JSON.stringify(redacted)).not.toContain("sk-leak");
      expect(redacted.credentialEnv).toEqual({ botToken: "SLACK_BOT_TOKEN" });
    } finally {
      db.close();
    }
  });
});
