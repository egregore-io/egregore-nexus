// Session handles (T-1234): the daemon stores a client key as `sha256:<hex>`, never as plaintext.
// The Gateway reads the daemon's tables directly, so every comparison against a stored key goes
// through here and mirrors core/crates/nexus-store/src/client_key.rs.
import { createHash } from "node:crypto";

const STORED_PREFIX = "sha256:";

export function isStoredClientKey(value: string): boolean {
  return value.startsWith(STORED_PREFIX);
}

/** Hash a presented key. Always hashes: a value that already looks hashed is hashed again. */
export function hashClientKey(presented: string): string {
  return `${STORED_PREFIX}${createHash("sha256").update(presented).digest("hex")}`;
}

/** Value to persist: a stored form is kept, plaintext is hashed. */
export function storedClientKey(value: string): string {
  return isStoredClientKey(value) ? value : hashClientKey(value);
}

/** Column forms a presented key can be stored as: its hash, and plaintext for pre-migration rows. */
export function clientKeyLookupForms(presented: string): [string, string | null] {
  return [hashClientKey(presented), isStoredClientKey(presented) ? null : presented];
}

/** Does this stored value belong to this presented key. */
export function clientKeyMatches(stored: string | null | undefined, presented: string): boolean {
  if (stored == null) return false;
  const [hashed, legacy] = clientKeyLookupForms(presented);
  return stored === hashed || (legacy !== null && stored === legacy);
}
