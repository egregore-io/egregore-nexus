//! Validation and parsing helpers for Gateway-delegated peer caller identities.
//!
//! Gateway emits immutable link-scoped `peer:<link_namespace>:<id>` session and principal
//! identifiers (either `lnk_<uuid>` for fresh links or legacy `<original_label>` for backfilled
//! links) while `caller.name` carries `<sender>@<current_label>` so link renames update display
//! attribution without breaking immutable identity or durable retry equivalence.

/// Validate an immutable peer link namespace token (`lnk_<uuid>` or legacy node label).
pub fn is_valid_peer_namespace(namespace: &str) -> bool {
    !namespace.is_empty()
        && namespace.len() <= 128
        && namespace.as_bytes()[0].is_ascii_alphanumeric()
        && namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Validate a human-readable peer link label (`<node>` in `<sender>@<node>`).
pub fn is_valid_peer_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 64
        && label.as_bytes()[0].is_ascii_alphanumeric()
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Parse a qualified delegated peer display name `<sender>@<label>`.
pub fn parse_qualified_peer_name(raw: &str) -> Option<(&str, &str)> {
    let (sender, label) = raw.rsplit_once('@')?;
    if sender.trim().is_empty() || sender.bytes().any(|b| b.is_ascii_control()) {
        return None;
    }
    if !is_valid_peer_label(label) {
        return None;
    }
    Some((sender, label))
}

/// Parse a `peer:<namespace>:<id>` principal or session identifier.
pub fn parse_peer_identity(raw: &str) -> Option<(&str, &str)> {
    let rest = raw.strip_prefix("peer:")?;
    let (namespace, id) = rest.split_once(':')?;
    if !is_valid_peer_namespace(namespace)
        || id.is_empty()
        || id
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return None;
    }
    Some((namespace, id))
}
