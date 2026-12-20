import { lstatSync, readFileSync } from "node:fs";
import { join } from "node:path";

/**
 * Capabilities that MUST be backed by an enabled plugin in
 * `$NEXUS_HOME/plugins/registry.json` (with a valid non-null `stateDir`)
 * before shipping a build that removes outside-registry binary/discovery scanning.
 */
export const REQUIRED_REGISTRY_CAPABILITIES = Object.freeze([
  "identities.carrier",
  "mcp.hub",
]);

const SAFE_STATE_DIR_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

function hasValidStateDir(record) {
  const raw =
    record?.stateDir !== undefined ? record.stateDir : record?.manifest?.stateDir;
  if (typeof raw !== "string") return false;
  const trimmed = raw.trim();
  return Boolean(trimmed && SAFE_STATE_DIR_RE.test(trimmed) && trimmed !== "." && trimmed !== "..");
}

export function checkRegisteredPluginCapabilities(
  nexusHome,
  requiredCapabilities = REQUIRED_REGISTRY_CAPABILITIES,
) {
  const registryPath = join(nexusHome, "plugins", "registry.json");
  let parsed = null;
  let readError = null;
  try {
    const stat = lstatSync(registryPath);
    if (stat.isSymbolicLink() || !stat.isFile()) {
      readError = "registry.json is not a regular file";
    } else {
      const candidate = JSON.parse(readFileSync(registryPath, "utf8"));
      if (!candidate || typeof candidate !== "object" || candidate.schemaVersion !== 1) {
        readError = "registry.json has missing or unsupported schemaVersion";
      } else {
        parsed = candidate;
      }
    }
  } catch (err) {
    readError = err?.code === "ENOENT" ? "registry.json not found" : (err?.message || String(err));
  }

  const enabledByCapability = new Map();
  if (parsed?.plugins && typeof parsed.plugins === "object") {
    for (const record of Object.values(parsed.plugins)) {
      if (!record || record.state !== "enabled") continue;
      if (!hasValidStateDir(record)) continue;
      const caps = record.manifest?.capabilities;
      if (!Array.isArray(caps)) continue;
      for (const cap of caps) {
        if (typeof cap === "string" && cap && !enabledByCapability.has(cap)) {
          enabledByCapability.set(cap, record.id || "unknown");
        }
      }
    }
  }

  const missing = requiredCapabilities.filter((cap) => !enabledByCapability.has(cap));
  return {
    ok: readError === null && missing.length === 0,
    registryPath,
    readError,
    missing,
    resolved: Object.fromEntries(
      requiredCapabilities
        .filter((cap) => enabledByCapability.has(cap))
        .map((cap) => [cap, enabledByCapability.get(cap)]),
    ),
  };
}

export function assertRegisteredPluginCapabilities(
  nexusHome,
  requiredCapabilities = REQUIRED_REGISTRY_CAPABILITIES,
) {
  const result = checkRegisteredPluginCapabilities(nexusHome, requiredCapabilities);
  if (!result.ok) {
    const detail = result.readError
      ? `${result.readError} (${result.registryPath})`
      : `missing enabled capabilities [${result.missing.join(", ")}] in ${result.registryPath}`;
    throw new Error(
      `Plugin registry ship gate failed: ${detail}. Register and enable plugins providing [${requiredCapabilities.join(", ")}] with valid stateDir before shipping a build without outside-registry scanning.`,
    );
  }
  return result;
}
