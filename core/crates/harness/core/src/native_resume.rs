//! Harness-neutral inputs and outputs for exact native runtime resurrection.
//!
//! Concrete harnesses interpret native keys and decide how to resume them. The daemon supplies
//! evidence for one selected runtime, verifies Nexus ownership, and executes the returned plan.

use crate::HarnessError;

/// Native identity evidence scoped to the existing runtime selected by the caller.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NativeResumeEvidence<'a> {
    /// Explicit requested native key; a constraint, never independent ownership evidence.
    pub requested_key: Option<&'a str>,
    /// Durable native binding belonging to this exact runtime.
    pub binding_key: Option<&'a str>,
    /// Native key in the runtime's persistent resurrection capsule.
    pub capsule_key: Option<&'a str>,
    /// Native key observed in this runtime's current transport sidecar or ready result.
    pub observed_key: Option<&'a str>,
    /// Compatibility native key on the runtime's legacy session row.
    pub legacy_key: Option<&'a str>,
}

/// Select an opaque native key from evidence already scoped to one Nexus runtime.
///
/// This validates agreement, not Nexus ownership or vendor-specific key grammar. A requested
/// key constrains stored evidence and can never establish a conversation by itself. Present
/// malformed evidence (including keys over 1024 bytes) is rejected even when another source
/// supplies a usable key; silently
/// dropping it could hide a damaged or contradictory resurrection capsule. Errors omit keys.
pub fn select_exact_native_resume_key<'a>(
    evidence: NativeResumeEvidence<'a>,
) -> Result<&'a str, HarnessError> {
    let validate = |source: &str, key: &str| {
        let reason = if key.is_empty() {
            Some("empty")
        } else if key.len() > 1024 {
            Some("exceeds 1024 bytes")
        } else if key.chars().any(char::is_control) {
            Some("contains control characters")
        } else if key.chars().any(char::is_whitespace) {
            Some("contains whitespace")
        } else {
            None
        };
        match reason {
            Some(reason) => Err(HarnessError::InvalidResume(format!(
                "invalid {source} native session id: {reason}"
            ))),
            None => Ok(()),
        }
    };
    if let Some(requested) = evidence.requested_key {
        validate("requested", requested)?;
    }
    let mut selected = None;
    for (source, key) in [
        ("binding", evidence.binding_key),
        ("capsule", evidence.capsule_key),
        ("observed", evidence.observed_key),
        ("legacy", evidence.legacy_key),
    ] {
        let Some(key) = key else { continue };
        validate(source, key)?;
        if selected.is_some_and(|selected| selected != key) {
            return Err(HarnessError::InvalidResume(
                "conflicting stored native session ids".into(),
            ));
        }
        selected = Some(key);
    }
    let native_key = selected
        .ok_or_else(|| HarnessError::InvalidResume("missing stored native session id".into()))?;
    if evidence
        .requested_key
        .is_some_and(|requested| requested != native_key)
    {
        return Err(HarnessError::InvalidResume(
            "requested native session differs from the runtime's stored session".into(),
        ));
    }
    Ok(native_key)
}

/// Native storage scope required to find the selected conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeResumeStore {
    /// Reuse the selected runtime's original launch-local native store.
    OriginalRuntime,
    /// Use the harness's default native store.
    Default,
}

/// Validated native resume operation, independent of process or database implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeResumePlan {
    /// Exact opaque native identity selected by the harness policy.
    pub native_key: String,
    /// Native argument tail required to resume that identity.
    pub argv: Vec<String>,
    /// Storage scope the caller must preserve when executing this plan.
    pub store: NativeResumeStore,
}
