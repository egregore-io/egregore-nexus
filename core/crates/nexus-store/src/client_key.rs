//! Session handles: a client key is a bearer handle that only exists in plaintext in the harness
//! environment (`NEXUS_CLIENT_KEY`) and in daemon memory. The store keeps `sha256:<hex>` of it.
//!
//! Every write goes through [`to_stored`] and every lookup of an externally presented key goes
//! through [`lookup_forms`] / [`matches`]; those are the only places that decide how a stored value
//! and a presented value relate.
//!
//! * A presented key is ALWAYS hashed. A value that already looks like `sha256:...` is hashed again,
//!   so reading the database never yields a usable credential.
//! * Writes are idempotent for already-hashed values, so daemon-internal pass-through of a value
//!   that came out of the store (resurrection capsule, command-intent caller copy) stays stable.
//! * Rows written before the hashing migration still hold plaintext. They resolve until the
//!   migration (run on every `Store::migrate`) hashes them in place.
//! * The daemon may remember the plaintext of keys it has seen in this process only
//!   ([`remember`]/[`recover`]) so daemon-internal calls on an agent's behalf keep working. The
//!   vault is memory only and is empty after a restart.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use nexus_common::hash_runtime_credential;

/// Prefix that marks a stored (hashed) handle and distinguishes it from legacy plaintext.
pub const STORED_PREFIX: &str = "sha256:";

/// Whether `value` is already in stored (hashed) form.
pub fn is_stored(value: &str) -> bool {
    value.starts_with(STORED_PREFIX)
}

/// Hash a presented plaintext key. Always hashes, never recognises an already-hashed value.
pub fn hash(plaintext: &str) -> String {
    hash_runtime_credential(plaintext)
}

/// Value to persist for `value`: stored forms are kept, plaintext is hashed and remembered.
pub fn to_stored(value: &str) -> String {
    if is_stored(value) {
        value.to_string()
    } else {
        remember(value);
        hash(value)
    }
}

/// Column forms a presented key can be stored as: its hash, plus the plaintext itself for rows
/// that predate the migration. A presented value that carries the stored prefix never matches as
/// plaintext, otherwise a leaked hash would authenticate.
pub fn lookup_forms(presented: &str) -> (String, Option<String>) {
    let legacy = if is_stored(presented) {
        // `col = NULL` is never true, so a hash-shaped presentation matches nothing as plaintext.
        None
    } else {
        Some(presented.to_string())
    };
    (hash(presented), legacy)
}

/// One comparison for "does this stored value belong to this presented key".
pub fn matches(stored: &str, presented: &str) -> bool {
    let (hashed, legacy) = lookup_forms(presented);
    stored == hashed || legacy.is_some_and(|legacy| stored == legacy)
}

/// Compare two values that both came out of the store (or both are presented plaintext).
pub fn same_handle(a: &str, b: &str) -> bool {
    to_stored_no_remember(a) == to_stored_no_remember(b)
}

fn to_stored_no_remember(value: &str) -> String {
    if is_stored(value) {
        value.to_string()
    } else {
        hash(value)
    }
}

fn vault() -> &'static Mutex<HashMap<String, String>> {
    static VAULT: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    VAULT.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Remember a plaintext handle for this process only.
pub fn remember(plaintext: &str) {
    if plaintext.is_empty() || is_stored(plaintext) {
        return;
    }
    if let Ok(mut vault) = vault().lock() {
        vault.insert(hash(plaintext), plaintext.to_string());
    }
}

/// The plaintext for a stored handle, if this process has seen it. Plaintext (legacy) input is
/// returned unchanged.
pub fn recover(stored: &str) -> Option<String> {
    if !is_stored(stored) {
        return Some(stored.to_string());
    }
    vault().lock().ok()?.get(stored).cloned()
}

/// Drop a remembered handle (rotation, revocation).
pub fn forget(stored: &str) {
    if let Ok(mut vault) = vault().lock() {
        vault.remove(stored);
    }
}
