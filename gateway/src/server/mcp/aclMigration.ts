// One-time migration parity helper carrying any persisted legacy `gateway_mcp_acl` or
// `identities_mcp_acl_v1` policy grants into the Nexus MCP Hub via `grants.migrate_authority`
// so nobody loses access when `gateway_mcp_acl` is retired.
import type { Client } from "@libsql/client";
import { Kind, Locality } from "@shared/types";
import {
  DEFAULT_MCP_ACL,
  mcpAclSubjectMatches,
  parseStoredMcpAcl,
  type McpAclDocument,
  type McpAclSubjectFacts,
  type McpKnownAgent,
} from "./acl";
import { PROVIDER_ID_PATTERN } from "./hubClient";

export interface LegacyAclMigrationGrant {
  agent: string;
  target: string;
  effect: "allow" | "deny";
  source: string;
}

const DEFAULT_ACL_SERIALIZED = JSON.stringify(DEFAULT_MCP_ACL);

function resolveHubTargetsForAclResource(resource: string, hubToolNames?: string[]): string[] {
  const trimmed = resource.trim();
  if (!trimmed) return [];
  if (trimmed === "*") return ["*"];
  if (trimmed.endsWith("__*")) {
    const provider = trimmed.slice(0, -3);
    return PROVIDER_ID_PATTERN.test(provider) ? [provider] : [];
  }
  if (trimmed.includes("__")) {
    const parts = trimmed.split("__");
    if (parts.length !== 2) return [];
    const [provider, tool] = parts;
    if (!provider || !tool || !PROVIDER_ID_PATTERN.test(provider)) return [];
    return [`${provider}/${tool}`];
  }
  if (trimmed.endsWith("*")) {
    const prefix = trimmed.slice(0, -1);
    if (!hubToolNames?.length) return [];
    const matchedProviders = new Set<string>();
    for (const name of hubToolNames) {
      const sep = name.indexOf("__");
      if (sep <= 0) continue;
      const provider = name.slice(0, sep);
      if (provider.startsWith(prefix) && PROVIDER_ID_PATTERN.test(provider)) {
        matchedProviders.add(provider);
      }
    }
    return [...matchedProviders].sort();
  }
  return PROVIDER_ID_PATTERN.test(trimmed) ? [trimmed] : [];
}

/**
 * Translate a legacy `McpAclDocument` into Hub `externalGrants` with deny-wins deduplication so
 * every local agent's pre-retirement `gateway_mcp_acl` allowances and denials carry cleanly into
 * Hub `grants.migrate_authority`.
 */
export function translateLegacyMcpAclDocToHubGrants(
  doc: McpAclDocument,
  knownAgents: McpKnownAgent[],
  hubToolNames?: string[],
): LegacyAclMigrationGrant[] {
  if (JSON.stringify(doc) === DEFAULT_ACL_SERIALIZED) {
    return [];
  }
  // Map `(agentId, target) -> effect`; deny always wins over allow on duplicate pairs.
  const resolved = new Map<string, LegacyAclMigrationGrant>();
  const record = (agent: string, target: string, effect: "allow" | "deny") => {
    const key = `${agent}\0${target}`;
    const existing = resolved.get(key);
    if (existing && existing.effect === "deny") return;
    resolved.set(key, { agent, target, effect, source: "gateway_mcp_acl" });
  };

  for (const entry of doc.entries) {
    const coversCallOrList =
      entry.actions.includes("call") || entry.actions.includes("list");
    if (!coversCallOrList) continue;
    const targets = resolveHubTargetsForAclResource(entry.resource, hubToolNames);
    if (targets.length === 0) continue;
    const effect: "allow" | "deny" = entry.effect === "deny" ? "deny" : "allow";

    if (entry.subject.startsWith("agent:")) {
      const agentId = entry.subject.slice("agent:".length).trim();
      if (!agentId) continue;
      for (const target of targets) {
        record(agentId, target, effect);
      }
      continue;
    }

    for (const agent of knownAgents) {
      const facts: McpAclSubjectFacts = {
        agentId: agent.agentId,
        kind: Kind.Agent,
        locality: Locality.Local,
        tier: agent.tier,
        ...(agent.role ? { role: agent.role } : {}),
      };
      if (!mcpAclSubjectMatches(doc, entry.subject, facts)) continue;
      for (const target of targets) {
        record(agent.agentId, target, effect);
      }
    }
  }

  return [...resolved.values()].sort((a, b) =>
    a.agent.localeCompare(b.agent) || a.target.localeCompare(b.target),
  );
}

/**
 * Best-effort read of any persisted legacy MCP ACL document during `migrate-authority`.
 * Checks `gateway_mcp_acl` (if still present on an upgraded DB) and falls back to the declared
 * optional `identities_mcp_acl_v1` view; returns `null` cleanly when neither exists.
 */
export async function readLegacyMcpAclDocBestEffort(
  db: Client,
): Promise<McpAclDocument | null> {
  for (const table of ["gateway_mcp_acl", "identities_mcp_acl_v1"] as const) {
    try {
      const res = await db.execute(
        `SELECT doc_json FROM ${table} WHERE id = 1 LIMIT 1`,
      );
      const raw = res.rows[0]?.doc_json;
      if (typeof raw === "string" && raw.trim().length > 0) {
        return parseStoredMcpAcl(raw);
      }
    } catch {
      // Table/view absent or retired — continue cleanly.
    }
  }
  return null;
}

/**
 * Extract legacy `gateway_mcp_acl` / `identities_mcp_acl_v1` grants ready to pass as
 * `externalGrants` into Hub `grants.migrate_authority`. Never throws on absent legacy tables.
 */
export async function extractLegacyGatewayMcpAclGrants(options: {
  db?: () => Promise<Client> | Client;
  knownAgents?: () => Promise<McpKnownAgent[]>;
  hubToolNames?: string[];
}): Promise<LegacyAclMigrationGrant[]> {
  if (!options.db) return [];
  let client: Client;
  try {
    client = await options.db();
  } catch {
    return [];
  }
  const doc = await readLegacyMcpAclDocBestEffort(client);
  if (!doc) return [];
  let agents: McpKnownAgent[] = [];
  if (options.knownAgents) {
    try {
      agents = await options.knownAgents();
    } catch {
      agents = [];
    }
  }
  return translateLegacyMcpAclDocToHubGrants(doc, agents, options.hubToolNames);
}
