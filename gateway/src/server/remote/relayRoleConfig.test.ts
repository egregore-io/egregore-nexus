import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { parseRelayRoleFromToml, resolveRelayRoleConfig } from "./relayRoleConfig";

describe("relayRoleConfig", () => {
  it("defaults disabled when neither nexus.toml nor env opts in", () => {
    const dir = mkdtempSync(join(tmpdir(), "nexus-relay-role-"));
    try {
      const cfg = resolveRelayRoleConfig({}, dir);
      expect(cfg).toEqual({
        enabled: false,
        publicUrl: undefined,
        sniPort: undefined,
        requireToken: false,
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("enables the relay role from [roles.relay] in nexus.toml", () => {
    const dir = mkdtempSync(join(tmpdir(), "nexus-relay-role-"));
    try {
      writeFileSync(
        join(dir, "nexus.toml"),
        [
          "[peer]",
          "allow_talk_links = true",
          "",
          "[roles.relay]",
          "enabled = true",
          'public_url = "https://node.egregorelabs.io"',
          "sni_port = 4443",
          "require_token = true",
        ].join("\n"),
      );
      const cfg = resolveRelayRoleConfig({}, dir);
      expect(cfg).toEqual({
        enabled: true,
        publicUrl: "https://node.egregorelabs.io",
        sniPort: 4443,
        requireToken: true,
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("lets explicit env overrides disable or override [roles.relay]", () => {
    const dir = mkdtempSync(join(tmpdir(), "nexus-relay-role-"));
    try {
      writeFileSync(
        join(dir, "nexus.toml"),
        "[roles.relay]\nenabled = true\nsni_port = 4443\n",
      );
      expect(resolveRelayRoleConfig({ NEXUS_ROLE_RELAY: "0" }, dir).enabled).toBe(false);
      expect(resolveRelayRoleConfig({ NEXUS_PEER_RELAY: "0" }, dir).enabled).toBe(false);
      const overridden = resolveRelayRoleConfig(
        {
          NEXUS_ROLE_RELAY: "1",
          NEXUS_PUBLIC_URL: "https://custom.example.com",
          NEXUS_REMOTE_TUNNEL_SNI_PORT: "8443",
        },
        dir,
      );
      expect(overridden).toEqual({
        enabled: true,
        publicUrl: "https://custom.example.com",
        sniPort: 8443,
        requireToken: false,
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("rejects out-of-range sni_port in nexus.toml", () => {
    expect(() =>
      parseRelayRoleFromToml("[roles.relay]\nenabled = true\nsni_port = 70000\n"),
    ).toThrow(/invalid roles\.relay\.sni_port/);
  });
});
