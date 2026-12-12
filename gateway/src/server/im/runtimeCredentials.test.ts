import { chmodSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import {
  assertNoInlineSecretsInConfig,
  resolveAccountRuntimeCredentials,
} from "./runtimeCredentials";

const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

describe("IM runtime credentials (no SecretStore in 1.0)", () => {
  it("refuses plaintext secret keys in account config", () => {
    for (const key of ["botToken", "appToken", "token", "secret", "password", "credentials"]) {
      expect(() => assertNoInlineSecretsInConfig({ [key]: "xoxb-secret" })).toThrow(/forbidden/);
    }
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
  });
});
