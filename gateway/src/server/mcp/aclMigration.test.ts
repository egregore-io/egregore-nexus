// @vitest-environment node
import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";
import { Tier } from "@shared/types";
import { DEFAULT_MCP_ACL, type McpAclDocument, type McpKnownAgent } from "./acl";
import {
  extractLegacyGatewayMcpAclGrants,
  translateLegacyMcpAclDocToHubGrants,
} from "./aclMigration";

const AGENTS: McpKnownAgent[] = [
  { agentId: "a_alice", name: "alice", tier: Tier.Agent, role: "builder" },
  { agentId: "a_bravo", name: "bravo", tier: Tier.Agent, role: "reviewer" },
  { agentId: "a_carol", name: "carol", tier: Tier.Agent },
];

describe("gateway_mcp_acl -> Hub migration parity", () => {
  it("returns empty grants for untouched default ACL", () => {
    expect(translateLegacyMcpAclDocToHubGrants(DEFAULT_MCP_ACL, AGENTS)).toEqual([]);
  });

  it("translates agent, role, group, and tool/provider/wildcard entries with deny-wins deduplication", () => {
    const doc: McpAclDocument = {
      version: 1,
      groups: {
        qa: ["agent:a_carol"],
      },
      entries: [
        { subject: "role:builder", resource: "playwright", actions: ["list", "call"] },
        { subject: "agent:a_alice", resource: "playwright__browser_click", actions: ["call"], effect: "deny" },
        { subject: "agent:a_alice", resource: "playwright__browser_click", actions: ["call"], effect: "allow" },
        { subject: "group:qa", resource: "demo__*", actions: ["call"] },
        { subject: "agent:a_bravo", resource: "de*", actions: ["call"] },
        { subject: "agent:a_external_unlisted", resource: "chrome_devtools__eval", actions: ["call"] },
        // provide-only entry should not produce a call/list grant
        { subject: "agent:a_bravo", resource: "solo", actions: ["provide"] },
      ],
    };

    const grants = translateLegacyMcpAclDocToHubGrants(doc, AGENTS, ["demo__echo", "dev__run"]);
    expect(grants).toEqual([
      { agent: "a_alice", target: "playwright", effect: "allow", source: "gateway_mcp_acl" },
      { agent: "a_alice", target: "playwright/browser_click", effect: "deny", source: "gateway_mcp_acl" },
      { agent: "a_bravo", target: "demo", effect: "allow", source: "gateway_mcp_acl" },
      { agent: "a_bravo", target: "dev", effect: "allow", source: "gateway_mcp_acl" },
      { agent: "a_carol", target: "demo", effect: "allow", source: "gateway_mcp_acl" },
      { agent: "a_external_unlisted", target: "chrome_devtools/eval", effect: "allow", source: "gateway_mcp_acl" },
    ]);
  });

  it("reads upgraded gateway_mcp_acl table, falls back to identities_mcp_acl_v1, and fails soft when absent", async () => {
    // 1. Neither table present -> []
    const emptyDb = createClient({ url: ":memory:" });
    try {
      expect(await extractLegacyGatewayMcpAclGrants({
        db: () => emptyDb,
        knownAgents: async () => AGENTS,
      })).toEqual([]);
    } finally {
      emptyDb.close();
    }

    // 2. Legacy gateway_mcp_acl present -> extracted
    const upgradedDb = createClient({ url: ":memory:" });
    try {
      await upgradedDb.execute(`
        CREATE TABLE gateway_mcp_acl (
          id BIGINT PRIMARY KEY,
          revision BIGINT NOT NULL,
          doc_json TEXT NOT NULL,
          updated_at BIGINT NOT NULL,
          updated_by TEXT NOT NULL
        )
      `);
      const doc: McpAclDocument = {
        version: 1,
        groups: {},
        entries: [{ subject: "role:builder", resource: "jira__search", actions: ["call"] }],
      };
      await upgradedDb.execute({
        sql: "INSERT INTO gateway_mcp_acl VALUES (1, 2, ?, 100, 'h_owner')",
        args: [JSON.stringify(doc)],
      });
      expect(await extractLegacyGatewayMcpAclGrants({
        db: () => upgradedDb,
        knownAgents: async () => AGENTS,
      })).toEqual([
        { agent: "a_alice", target: "jira/search", effect: "allow", source: "gateway_mcp_acl" },
      ]);
    } finally {
      upgradedDb.close();
    }

    // 3. Only identities_mcp_acl_v1 view present -> extracted cleanly
    const viewDb = createClient({ url: ":memory:" });
    try {
      await viewDb.execute(`
        CREATE TABLE identities_mcp_acl_v1 (
          id BIGINT PRIMARY KEY,
          revision BIGINT NOT NULL,
          doc_json TEXT NOT NULL,
          updated_at BIGINT NOT NULL,
          updated_by TEXT NOT NULL
        )
      `);
      const doc: McpAclDocument = {
        version: 1,
        groups: {},
        entries: [{ subject: "agent:a_bravo", resource: "memory", actions: ["call"], effect: "deny" }],
      };
      await viewDb.execute({
        sql: "INSERT INTO identities_mcp_acl_v1 VALUES (1, 1, ?, 100, 'h_owner')",
        args: [JSON.stringify(doc)],
      });
      expect(await extractLegacyGatewayMcpAclGrants({
        db: () => viewDb,
        knownAgents: async () => AGENTS,
      })).toEqual([
        { agent: "a_bravo", target: "memory", effect: "deny", source: "gateway_mcp_acl" },
      ]);
    } finally {
      viewDb.close();
    }
  });
});
