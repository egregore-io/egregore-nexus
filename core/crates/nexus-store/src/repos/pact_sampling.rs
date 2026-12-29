//! T-1868 9A2: Pre-sweep deterministic PACT evidence sampler for imported history.
//!
//! Before the first cleanup, sample up to 100 imported messages older than 14 days in deterministic
//! key order spread across the eligible range, match each candidate against `delivery.pact.recorded`
//! and/or proxy `input_seen` evidence, count each message at most once even if both paths match,
//! treat ambiguous links or lookup errors as `unverified`, and emit structured warning counts with
//! fixed static failure categories (never logging arbitrary error text or message payloads). Gaps
//! and lookup errors never block sweep or cutover.

use libsql::params;
use nexus_common::NexusError;

use crate::error::store_err;
use crate::repos::sessions::{get_opt_text, get_text};
use crate::state::Store;

/// Maximum number of imported messages sampled per migration verification pass.
pub const PACT_SAMPLE_MAX: usize = 100;
/// Eligibility threshold (14 days in milliseconds) per 9A2 spec.
pub const PACT_ELIGIBLE_AGE_MS: i64 = 14 * 24 * 3_600_000;
/// `daemon_state` key prefix recording completed pre-sweep PACT samples per migration ID.
pub const PACT_SAMPLED_STATE_PREFIX: &str = "t1868.pact_sampled.";

/// One eligible imported message candidate selected for PACT evidence lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PactSampleCandidate {
    pub message_id: String,
    pub recipient_agent_id: Option<String>,
    pub timestamp_ms: i64,
}

/// Result of checking a single evidence source (`delivery.pact.recorded` or proxy `input_seen`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceMatch {
    Matched,
    Missing,
    Ambiguous,
}

/// Closed set of lookup failure categories logged on warnings so arbitrary upstream error strings
/// or payload fragments can never enter structured logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceLookupError {
    Unavailable,
    Timeout,
    StoreError,
    InvalidResponse,
}

impl EvidenceLookupError {
    pub const fn category(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::Timeout => "timeout",
            Self::StoreError => "store_error",
            Self::InvalidResponse => "invalid_response",
        }
    }

    /// Classify an arbitrary raw error message into a fixed category, discarding all raw text so
    /// sensitive payloads or tokens embedded in upstream errors can never be logged.
    pub fn classify_raw(raw: &str) -> Self {
        let lower = raw.to_ascii_lowercase();
        if lower.contains("timeout") || lower.contains("timed out") || lower.contains("deadline") {
            Self::Timeout
        } else if lower.contains("unavailable")
            || lower.contains("not running")
            || lower.contains("connection refused")
            || lower.contains("disconnected")
        {
            Self::Unavailable
        } else if lower.contains("invalid")
            || lower.contains("parse")
            || lower.contains("malformed")
        {
            Self::InvalidResponse
        } else {
            Self::StoreError
        }
    }
}

/// Combined outcome for a sampled message across both evidence sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PactEvidenceStatus {
    Verified {
        pact_recorded: bool,
        proxy_input_seen: bool,
    },
    Missing,
    Unverified,
}

/// Structured counts emitted for every sampling pass (including empty cohorts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PactSampleReport {
    pub migration_id: String,
    pub eligible: usize,
    pub sampled: usize,
    pub verified: usize,
    pub missing: usize,
    pub unverified: usize,
}

/// Deterministically spread `max_samples` indices across `0..total` in ascending key order,
/// always covering the first and last eligible keys when `total > 1 && max_samples > 1`.
pub fn select_spread_indices(total: usize, max_samples: usize) -> Vec<usize> {
    if total == 0 || max_samples == 0 {
        return Vec::new();
    }
    if total <= max_samples {
        return (0..total).collect();
    }
    if max_samples == 1 {
        return vec![0];
    }
    let last = total - 1;
    let steps = max_samples - 1;
    (0..max_samples).map(|i| (i * last) / steps).collect()
}

/// Combine `delivery.pact.recorded` and proxy `input_seen` lookup outcomes for one message.
///
/// - Any ambiguous link resolves to `Unverified`.
/// - If either source unambiguously matches (and neither is ambiguous), resolves to `Verified`
///   (counted once even when both match).
/// - If neither matches and at least one errored, resolves to `Unverified`.
/// - If both cleanly report `Missing`, resolves to `Missing`.
pub fn evaluate_evidence(
    pact_recorded: Result<EvidenceMatch, EvidenceLookupError>,
    proxy_input_seen: Result<EvidenceMatch, EvidenceLookupError>,
) -> PactEvidenceStatus {
    let any_ambiguous = matches!(pact_recorded, Ok(EvidenceMatch::Ambiguous))
        || matches!(proxy_input_seen, Ok(EvidenceMatch::Ambiguous));
    if any_ambiguous {
        return PactEvidenceStatus::Unverified;
    }
    let pact_ok = matches!(pact_recorded, Ok(EvidenceMatch::Matched));
    let proxy_ok = matches!(proxy_input_seen, Ok(EvidenceMatch::Matched));
    if pact_ok || proxy_ok {
        return PactEvidenceStatus::Verified {
            pact_recorded: pact_ok,
            proxy_input_seen: proxy_ok,
        };
    }
    if pact_recorded.is_err() || proxy_input_seen.is_err() {
        return PactEvidenceStatus::Unverified;
    }
    PactEvidenceStatus::Missing
}

/// Load eligible imported messages older than 14 days for `migration_id` in deterministic key order
/// (`message_id ASC`), deduplicated so each message is counted at most once even if it appears in
/// both `core_thread_messages` and `core_delivery_receipts`.
pub async fn load_eligible_candidates(
    store: &Store,
    migration_id: &str,
    now_ms: i64,
) -> Result<Vec<PactSampleCandidate>, NexusError> {
    let cutoff = now_ms.saturating_sub(PACT_ELIGIBLE_AGE_MS);
    let conn = store.identity_conn();
    let mut rows = conn
        .query(
            "SELECT l.message_id,
                    MIN(CASE WHEN l.recipient_key != '' THEN l.recipient_key END) AS recipient_key,
                    MIN(COALESCE(t.created_at, r.settled_at)) AS ts
             FROM core_history_imports l
             LEFT JOIN core_thread_messages t
               ON l.dataset = 'core_thread_messages' AND t.message_id = l.message_id
             LEFT JOIN core_delivery_receipts r
               ON l.dataset = 'core_delivery_receipts'
              AND r.message_id = l.message_id
              AND r.recipient_agent_id = l.recipient_key
             WHERE l.migration_id = ?1
               AND COALESCE(t.created_at, r.settled_at) IS NOT NULL
               AND COALESCE(t.created_at, r.settled_at) <= ?2
             GROUP BY l.message_id
             ORDER BY l.message_id ASC",
            params![migration_id, cutoff],
        )
        .await
        .map_err(store_err)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        out.push(PactSampleCandidate {
            message_id: get_text(&row, 0)?,
            recipient_agent_id: get_opt_text(&row, 1)?,
            timestamp_ms: row.get::<i64>(2).map_err(store_err)?,
        });
    }
    Ok(out)
}

/// Run the pre-sweep PACT evidence check for `migration_id`.
///
/// Always logs `migration_id`, `eligible`, `sampled`, `verified`, `missing`, and `unverified`
/// (including empty cohorts) without logging any message payloads or arbitrary lookup error text.
/// Lookup failures log only fixed static `failure_category` codes and never block sweep or cutover.
pub async fn sample_imported_cohort<F>(
    store: &Store,
    migration_id: &str,
    now_ms: i64,
    max_samples: usize,
    mut lookup: F,
) -> Result<PactSampleReport, NexusError>
where
    F: FnMut(
        &PactSampleCandidate,
    ) -> (
        Result<EvidenceMatch, EvidenceLookupError>,
        Result<EvidenceMatch, EvidenceLookupError>,
    ),
{
    let eligible_rows = load_eligible_candidates(store, migration_id, now_ms).await?;
    let indices = select_spread_indices(eligible_rows.len(), max_samples.min(PACT_SAMPLE_MAX));
    let mut verified = 0usize;
    let mut missing = 0usize;
    let mut unverified = 0usize;
    for idx in &indices {
        let candidate = &eligible_rows[*idx];
        let (pact_res, proxy_res) = lookup(candidate);
        if let Err(err) = pact_res {
            tracing::warn!(
                target: "nexus_store::history",
                migration_id,
                source = "delivery.pact.recorded",
                failure_category = err.category(),
                "history.pact_sample.lookup_failed"
            );
        }
        if let Err(err) = proxy_res {
            tracing::warn!(
                target: "nexus_store::history",
                migration_id,
                source = "proxy.input_seen",
                failure_category = err.category(),
                "history.pact_sample.lookup_failed"
            );
        }
        match evaluate_evidence(pact_res, proxy_res) {
            PactEvidenceStatus::Verified { .. } => verified += 1,
            PactEvidenceStatus::Missing => missing += 1,
            PactEvidenceStatus::Unverified => unverified += 1,
        }
    }
    let report = PactSampleReport {
        migration_id: migration_id.to_string(),
        eligible: eligible_rows.len(),
        sampled: indices.len(),
        verified,
        missing,
        unverified,
    };
    if report.missing > 0 || report.unverified > 0 {
        tracing::warn!(
            target: "nexus_store::history",
            migration_id = %report.migration_id,
            eligible = report.eligible,
            sampled = report.sampled,
            verified = report.verified,
            missing = report.missing,
            unverified = report.unverified,
            "history.pact_sample.completed_with_gaps"
        );
    } else {
        tracing::info!(
            target: "nexus_store::history",
            migration_id = %report.migration_id,
            eligible = report.eligible,
            sampled = report.sampled,
            verified = report.verified,
            missing = report.missing,
            unverified = report.unverified,
            "history.pact_sample.completed"
        );
    }
    Ok(report)
}

async fn resolve_real_session_owners(
    store: &Store,
    session_id: &str,
) -> Result<std::collections::HashSet<String>, EvidenceLookupError> {
    let mut owners = std::collections::HashSet::new();

    // 1. Real session rows (`sessions.session_id -> agent_id`).
    let mut sess_rows = store
        .conn
        .query(
            "SELECT agent_id FROM sessions WHERE session_id = ?1 AND agent_id IS NOT NULL",
            params![session_id],
        )
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
    while let Some(row) = sess_rows
        .next()
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
    {
        let agent_id: String = row
            .get(0)
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        if !agent_id.trim().is_empty() {
            owners.insert(agent_id);
        }
    }

    // 2. Durable active session bindings resolved via authoritative SessionBindings repo
    //    (preserves multi-owner ambiguity detection and runtime_id != session_id attribution).
    let bindings = crate::repos::SessionBindings::new(store)
        .list()
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
    for binding in bindings {
        if binding.active_session_id.as_deref() == Some(session_id)
            && !binding.agent_id.trim().is_empty()
        {
            owners.insert(binding.agent_id);
        }
    }

    // 3. Initial prompt delivery session records (`initial_prompt_deliveries.session_id -> agent_id`) in identity store.
    let mut init_rows = store
        .identity_conn()
        .query(
            "SELECT agent_id FROM initial_prompt_deliveries WHERE session_id = ?1",
            params![session_id],
        )
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
    while let Some(row) = init_rows
        .next()
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
    {
        let agent_id: String = row
            .get(0)
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        if !agent_id.trim().is_empty() {
            owners.insert(agent_id);
        }
    }

    Ok(owners)
}

async fn resolve_recipient_names(
    store: &Store,
    recipient: &str,
) -> Result<std::collections::HashSet<String>, EvidenceLookupError> {
    let mut allowed = std::collections::HashSet::new();
    allowed.insert(recipient.to_string());

    let mut agent_rows = store
        .identity_conn()
        .query(
            "SELECT name FROM agents WHERE agent_id = ?1 AND name IS NOT NULL",
            params![recipient],
        )
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
    while let Some(row) = agent_rows
        .next()
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
    {
        let name: String = row
            .get(0)
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        if !name.trim().is_empty() {
            allowed.insert(name);
        }
    }

    let mut sess_rows = store
        .conn
        .query(
            "SELECT name FROM sessions WHERE agent_id = ?1 AND name IS NOT NULL",
            params![recipient],
        )
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
    while let Some(row) = sess_rows
        .next()
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
    {
        let name: String = row
            .get(0)
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        if !name.trim().is_empty() {
            allowed.insert(name);
        }
    }

    Ok(allowed)
}

async fn name_belongs_to_other_agent(
    store: &Store,
    name: &str,
    recipient: &str,
) -> Result<bool, EvidenceLookupError> {
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT agent_id FROM agents WHERE name = ?1 AND agent_id != ?2 LIMIT 1",
            params![name, recipient],
        )
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
    Ok(rows
        .next()
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
        .is_some())
}

async fn lookup_single_evidence_path(
    store: &Store,
    candidate: &PactSampleCandidate,
    receipt_stages: &[&str],
    event_kinds: &[&str],
) -> Result<EvidenceMatch, EvidenceLookupError> {
    let conn = store.identity_conn();

    // 1. Check durable core_delivery_receipts for a delivered receipt at the target stage.
    let stage_placeholders = (0..receipt_stages.len())
        .map(|i| format!("?{}", i + 2))
        .collect::<Vec<_>>()
        .join(", ");
    let mut receipt_matched = 0usize;
    if let Some(ref recipient) = candidate.recipient_agent_id {
        let sql = format!(
            "SELECT COUNT(*) FROM core_delivery_receipts
             WHERE message_id = ?1
               AND recipient_agent_id = ?{}
               AND delivered_at IS NOT NULL
               AND stage IN ({stage_placeholders})",
            receipt_stages.len() + 2
        );
        let mut p: Vec<libsql::Value> = Vec::with_capacity(receipt_stages.len() + 2);
        p.push(libsql::Value::Text(candidate.message_id.clone()));
        for st in receipt_stages {
            p.push(libsql::Value::Text((*st).to_string()));
        }
        p.push(libsql::Value::Text(recipient.clone()));
        let mut rows = conn
            .query(&sql, libsql::params_from_iter(p))
            .await
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        if let Some(row) = rows
            .next()
            .await
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
        {
            receipt_matched = row
                .get::<i64>(0)
                .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
                .max(0) as usize;
        }
    } else {
        let sql = format!(
            "SELECT COUNT(DISTINCT recipient_agent_id) FROM core_delivery_receipts
             WHERE message_id = ?1
               AND delivered_at IS NOT NULL
               AND stage IN ({stage_placeholders})"
        );
        let mut p: Vec<libsql::Value> = Vec::with_capacity(receipt_stages.len() + 1);
        p.push(libsql::Value::Text(candidate.message_id.clone()));
        for st in receipt_stages {
            p.push(libsql::Value::Text((*st).to_string()));
        }
        let mut rows = conn
            .query(&sql, libsql::params_from_iter(p))
            .await
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        if let Some(row) = rows
            .next()
            .await
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
        {
            let distinct = row
                .get::<i64>(0)
                .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
                .max(0) as usize;
            if distinct > 1 {
                return Ok(EvidenceMatch::Ambiguous);
            }
            receipt_matched = distinct;
        }
    }
    if receipt_matched > 0 {
        return Ok(EvidenceMatch::Matched);
    }

    // 2. Fallback check against durable developer_events (real session resolution, strict
    // contradiction rejection as Ambiguous, zero swallowed lookup errors).
    let kind_placeholders = (0..event_kinds.len())
        .map(|i| format!("?{}", i + 2))
        .collect::<Vec<_>>()
        .join(", ");
    let ev_sql = format!(
        "SELECT session_id, agent_name FROM developer_events
         WHERE message_id = ?1 AND kind IN ({kind_placeholders})"
    );
    let mut ev_params: Vec<libsql::Value> = Vec::with_capacity(event_kinds.len() + 1);
    ev_params.push(libsql::Value::Text(candidate.message_id.clone()));
    for k in event_kinds {
        ev_params.push(libsql::Value::Text((*k).to_string()));
    }
    let mut ev_rows = store
        .conn
        .query(&ev_sql, libsql::params_from_iter(ev_params))
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
    let mut ev_pairs: Vec<(Option<String>, Option<String>)> = Vec::new();
    while let Some(row) = ev_rows
        .next()
        .await
        .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?
    {
        let sess = row
            .get::<Option<String>>(0)
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        let aname = row
            .get::<Option<String>>(1)
            .map_err(|e| EvidenceLookupError::classify_raw(&e.to_string()))?;
        ev_pairs.push((sess, aname));
    }
    if ev_pairs.is_empty() {
        return Ok(EvidenceMatch::Missing);
    }

    if let Some(ref recipient) = candidate.recipient_agent_id {
        let allowed_names = resolve_recipient_names(store, recipient).await?;

        let mut matched_recipient = false;
        let mut saw_contradiction = false;
        let mut saw_unattributed = false;
        for (raw_sess, raw_name) in &ev_pairs {
            let sess = raw_sess.as_deref().map(str::trim).filter(|s| !s.is_empty());
            let aname = raw_name.as_deref().map(str::trim).filter(|n| !n.is_empty());
            match (sess, aname) {
                (Some(s), Some(n)) => {
                    let owners = resolve_real_session_owners(store, s).await?;
                    let sess_only_recipient = owners.len() == 1 && owners.contains(recipient);
                    let sess_includes_recipient = owners.contains(recipient);
                    let name_matches = allowed_names.contains(n);
                    if sess_only_recipient && name_matches {
                        matched_recipient = true;
                    } else if sess_includes_recipient || name_matches {
                        // Contradictory evidence: either name matches recipient while session
                        // belongs to another agent / is unresolved (e.g. a bare runtime_id), or
                        // session belongs to recipient while agent_name names a different agent.
                        saw_contradiction = true;
                    }
                }
                (Some(s), None) => {
                    let owners = resolve_real_session_owners(store, s).await?;
                    if owners.len() == 1 && owners.contains(recipient) {
                        matched_recipient = true;
                    } else if owners.contains(recipient) {
                        saw_contradiction = true;
                    } else if owners.is_empty() {
                        saw_unattributed = true;
                    }
                }
                (None, Some(n)) => {
                    if allowed_names.contains(n) {
                        if name_belongs_to_other_agent(store, n, recipient).await? {
                            saw_contradiction = true;
                        } else {
                            matched_recipient = true;
                        }
                    }
                }
                (None, None) => {
                    saw_unattributed = true;
                }
            }
        }
        if saw_contradiction {
            return Ok(EvidenceMatch::Ambiguous);
        }
        if matched_recipient {
            return Ok(EvidenceMatch::Matched);
        }
        if saw_unattributed {
            return Ok(EvidenceMatch::Ambiguous);
        }
        return Ok(EvidenceMatch::Missing);
    }

    let mut distinct_targets = std::collections::HashSet::new();
    for (raw_sess, raw_name) in &ev_pairs {
        let sess = raw_sess.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let aname = raw_name.as_deref().map(str::trim).filter(|n| !n.is_empty());
        match (sess, aname) {
            (Some(s), maybe_name) => {
                let owners = resolve_real_session_owners(store, s).await?;
                if owners.len() != 1 {
                    return Ok(EvidenceMatch::Ambiguous);
                }
                let owner = owners.iter().next().unwrap();
                if let Some(n) = maybe_name {
                    let owner_names = resolve_recipient_names(store, owner).await?;
                    if !owner_names.contains(n) {
                        return Ok(EvidenceMatch::Ambiguous);
                    }
                }
                distinct_targets.insert(owner.clone());
            }
            (None, Some(n)) => {
                distinct_targets.insert(n.to_string());
            }
            (None, None) => return Ok(EvidenceMatch::Ambiguous),
        }
    }
    if distinct_targets.len() != 1 {
        return Ok(EvidenceMatch::Ambiguous);
    }
    Ok(EvidenceMatch::Matched)
}

/// Resolve both 9A2 evidence paths (`delivery.pact.recorded` and proxy `input_seen`) against
/// local store state for one sampled imported message candidate.
pub async fn lookup_store_evidence(
    store: &Store,
    candidate: &PactSampleCandidate,
) -> (
    Result<EvidenceMatch, EvidenceLookupError>,
    Result<EvidenceMatch, EvidenceLookupError>,
) {
    let pact = lookup_single_evidence_path(
        store,
        candidate,
        &["pact_recorded", "delivery.pact.recorded"],
        &["delivery.pact.recorded", "pact_recorded"],
    )
    .await;
    let proxy = lookup_single_evidence_path(
        store,
        candidate,
        &["proxy", "input_seen", "delivery.proxy.input_seen"],
        &[
            "delivery.proxy.input_seen",
            "proxy.input_seen",
            "input_seen",
        ],
    )
    .await;
    (pact, proxy)
}

/// Sample one imported cohort using local store evidence (`delivery.pact.recorded` + proxy `input_seen`).
pub async fn sample_imported_cohort_with_store_evidence(
    store: &Store,
    migration_id: &str,
    now_ms: i64,
    max_samples: usize,
) -> Result<PactSampleReport, NexusError> {
    let eligible_rows = load_eligible_candidates(store, migration_id, now_ms).await?;
    let indices = select_spread_indices(eligible_rows.len(), max_samples.min(PACT_SAMPLE_MAX));
    let mut precomputed = Vec::with_capacity(indices.len());
    for idx in &indices {
        let candidate = &eligible_rows[*idx];
        precomputed.push((
            candidate.message_id.clone(),
            lookup_store_evidence(store, candidate).await,
        ));
    }
    let mut cursor = 0usize;
    sample_imported_cohort(store, migration_id, now_ms, max_samples, |candidate| {
        if let Some((mid, res)) = precomputed.get(cursor) {
            if mid == &candidate.message_id {
                cursor += 1;
                return *res;
            }
        }
        (
            Err(EvidenceLookupError::StoreError),
            Err(EvidenceLookupError::StoreError),
        )
    })
    .await
}

/// Run pre-sweep PACT sampling for every imported `migration_id` in `core_history_imports` that
/// has not yet been sampled before the first cleanup sweep, recording a compact payload-free
/// summary marker in `daemon_state` (`t1868.pact_sampled.<migration_id>`).
pub async fn run_presweep_pact_samples_if_needed(
    store: &Store,
    now_ms: i64,
) -> Result<Vec<PactSampleReport>, NexusError> {
    let conn = store.identity_conn();
    let mut rows = conn
        .query(
            "SELECT DISTINCT h.migration_id
             FROM core_history_imports h
             LEFT JOIN daemon_state s
               ON s.key = (?1 || h.migration_id)
             WHERE s.key IS NULL
             ORDER BY h.migration_id ASC",
            params![PACT_SAMPLED_STATE_PREFIX],
        )
        .await
        .map_err(store_err)?;

    let mut pending_ids = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        pending_ids.push(get_text(&row, 0)?);
    }

    let mut reports = Vec::with_capacity(pending_ids.len());
    for migration_id in pending_ids {
        let report = sample_imported_cohort_with_store_evidence(
            store,
            &migration_id,
            now_ms,
            PACT_SAMPLE_MAX,
        )
        .await?;
        let marker_key = format!("{PACT_SAMPLED_STATE_PREFIX}{migration_id}");
        let summary_json = serde_json::json!({
            "migration_id": report.migration_id,
            "eligible": report.eligible,
            "sampled": report.sampled,
            "verified": report.verified,
            "missing": report.missing,
            "unverified": report.unverified,
            "sampled_at": now_ms,
        })
        .to_string();
        conn.execute(
            "INSERT INTO daemon_state (key, value, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            params![marker_key, summary_json, now_ms],
        )
        .await
        .map_err(store_err)?;
        reports.push(report);
    }
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_store::DaemonStore;
    use crate::repos::thread_import::{Archive, Dataset};
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    struct CaptureLogs(Arc<Mutex<Vec<String>>>);

    struct FieldBuf(String);
    impl Visit for FieldBuf {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.push_str(&format!("{}={:?} ", field.name(), value));
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.push_str(&format!("{}={} ", field.name(), value));
        }
    }

    impl Subscriber for CaptureLogs {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _span: &Id, _values: &Record<'_>) {}
        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut buf = FieldBuf(String::new());
            event.record(&mut buf);
            self.0.lock().unwrap().push(buf.0);
        }
        fn enter(&self, _span: &Id) {}
        fn exit(&self, _span: &Id) {}
    }

    #[test]
    fn spread_indices_cover_full_range_deterministically() {
        assert_eq!(select_spread_indices(0, 100), Vec::<usize>::new());
        assert_eq!(select_spread_indices(5, 100), vec![0, 1, 2, 3, 4]);
        let spread = select_spread_indices(250, 100);
        assert_eq!(spread.len(), 100);
        assert_eq!(spread[0], 0);
        assert_eq!(*spread.last().unwrap(), 249);
        assert!(spread.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn evidence_combines_dual_paths_and_flags_ambiguity_as_unverified() {
        assert_eq!(
            evaluate_evidence(Ok(EvidenceMatch::Matched), Ok(EvidenceMatch::Matched)),
            PactEvidenceStatus::Verified {
                pact_recorded: true,
                proxy_input_seen: true
            }
        );
        assert_eq!(
            evaluate_evidence(Ok(EvidenceMatch::Matched), Ok(EvidenceMatch::Missing)),
            PactEvidenceStatus::Verified {
                pact_recorded: true,
                proxy_input_seen: false
            }
        );
        assert_eq!(
            evaluate_evidence(Ok(EvidenceMatch::Missing), Ok(EvidenceMatch::Matched)),
            PactEvidenceStatus::Verified {
                pact_recorded: false,
                proxy_input_seen: true
            }
        );
        assert_eq!(
            evaluate_evidence(Ok(EvidenceMatch::Missing), Ok(EvidenceMatch::Missing)),
            PactEvidenceStatus::Missing
        );
        assert_eq!(
            evaluate_evidence(Ok(EvidenceMatch::Matched), Ok(EvidenceMatch::Ambiguous)),
            PactEvidenceStatus::Unverified
        );
        assert_eq!(
            evaluate_evidence(
                Err(EvidenceLookupError::Timeout),
                Ok(EvidenceMatch::Missing)
            ),
            PactEvidenceStatus::Unverified
        );
    }

    #[tokio::test]
    async fn pact_sampling_handles_dual_paths_missing_ambiguous_empty_and_redacts_sentinels() {
        let now_ms = 20 * 24 * 3_600_000_i64;
        let old_ts = now_ms - PACT_ELIGIBLE_AGE_MS - 1_000;
        let fresh_ts = now_ms - 1_000;
        let body_sentinel = "SECRET_BODY_SENTINEL_77412";
        let error_sentinel = "SECRET_LOOKUP_ERR_SENTINEL_99123";

        let gw_db = libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let gw = gw_db.connect().unwrap();
        gw.execute_batch(&format!(
            "CREATE TABLE bus_messages(message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json);
             INSERT INTO bus_messages VALUES
               ('m1','thread','a','ag_a',NULL,NULL,'th1',NULL,NULL,'{body_sentinel}','{{}}',{old_ts},'{{}}','[]'),
               ('m2','thread','a','ag_a',NULL,NULL,'th1',NULL,NULL,'old2','{{}}',{old_ts},'{{}}','[]'),
               ('m3','thread','a','ag_a',NULL,NULL,'th1',NULL,NULL,'old3','{{}}',{old_ts},'{{}}','[]'),
               ('m4','thread','a','ag_a',NULL,NULL,'th1',NULL,NULL,'old4','{{}}',{old_ts},'{{}}','[]'),
               ('m5','thread','a','ag_a',NULL,NULL,'th1',NULL,NULL,'fresh','{{}}',{fresh_ts},'{{}}','[]');
             CREATE TABLE delivery_outcomes(message_id,recipient_agent_id,state,settled_at);
             INSERT INTO delivery_outcomes VALUES
               ('m1','ag_b','delivered',{old_ts}),
               ('m2','ag_b','delivered',{old_ts});"
        ))
        .await
        .unwrap();

        let daemon = DaemonStore::open(":memory:").await.unwrap();
        let store = daemon.compatibility_store();

        // Empty cohort first -> succeeds cleanly with zero counts.
        let empty = sample_imported_cohort(&store, "mig-empty", now_ms, 100, |_| {
            panic!("empty cohort must not invoke lookup")
        })
        .await
        .unwrap();
        assert_eq!(
            empty,
            PactSampleReport {
                migration_id: "mig-empty".into(),
                eligible: 0,
                sampled: 0,
                verified: 0,
                missing: 0,
                unverified: 0,
            }
        );

        // Import threads + receipts into staged core store.
        Archive::gateway(&gw, Dataset::Threads)
            .await
            .unwrap()
            .import(&store, "mig-1")
            .await
            .unwrap();
        Archive::gateway(&gw, Dataset::Receipts)
            .await
            .unwrap()
            .import(&store, "mig-1")
            .await
            .unwrap();

        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let subscriber = CaptureLogs(captured.clone());
        let dispatch = tracing::Dispatch::new(subscriber);
        let _guard = tracing::dispatcher::set_default(&dispatch);

        // m1: both paths match (counted once!)
        // m2: only proxy input_seen matches
        // m3: lookup error carrying raw secret sentinel -> classified to fixed category, unverified
        // m4: ambiguous link -> unverified
        // m5: <14 days old -> excluded from eligible set
        let report = sample_imported_cohort(&store, "mig-1", now_ms, 100, |c| {
            match c.message_id.as_str() {
                "m1" => (Ok(EvidenceMatch::Matched), Ok(EvidenceMatch::Matched)),
                "m2" => (Ok(EvidenceMatch::Missing), Ok(EvidenceMatch::Matched)),
                "m3" => (
                    Err(EvidenceLookupError::classify_raw(&format!(
                        "rpc timeout while fetching {error_sentinel}"
                    ))),
                    Ok(EvidenceMatch::Missing),
                ),
                "m4" => (Ok(EvidenceMatch::Ambiguous), Ok(EvidenceMatch::Missing)),
                other => panic!("unexpected candidate {other}"),
            }
        })
        .await
        .unwrap();
        assert_eq!(
            report,
            PactSampleReport {
                migration_id: "mig-1".into(),
                eligible: 4,
                sampled: 4,
                verified: 2,
                missing: 0,
                unverified: 2,
            }
        );

        let logs = captured.lock().unwrap();
        assert!(
            logs.iter().any(|l| l.contains("failure_category=timeout")),
            "expected fixed static failure_category=timeout in logs, got: {:?}",
            *logs
        );
        for line in logs.iter() {
            assert!(
                !line.contains(error_sentinel),
                "raw lookup error sentinel leaked into logs: {line}"
            );
            assert!(
                !line.contains(body_sentinel),
                "message body sentinel leaked into logs: {line}"
            );
        }
    }

    #[tokio::test]
    async fn store_evidence_resolves_real_sessions_rejects_contradictions_and_surfaces_lookup_errors(
    ) {
        let daemon = DaemonStore::open(":memory:").await.unwrap();
        let store = daemon.compatibility_store();
        let now_ms = 20 * 24 * 60 * 60 * 1000;
        let old_ms = 1_000;

        // Seed two agents: ag_alice ("alice") and ag_bravo ("bravo").
        store
            .identity_conn()
            .execute(
                "INSERT INTO agents (agent_id, project, name, created_at)
                 VALUES ('ag_alice', 'default', 'alice', ?1),
                        ('ag_bravo', 'default', 'bravo', ?1)",
                params![old_ms],
            )
            .await
            .unwrap();
        // Seed an agent_runtimes row for ag_alice whose runtime_id ('rt_only') is NOT a real session!
        store
            .identity_conn()
            .execute(
                "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at)
                 VALUES ('rt_only', 'ag_alice', 'codex', 1, ?1)",
                params![old_ms],
            )
            .await
            .unwrap();
        // Seed REAL sessions: 's_alice' -> ag_alice, 's_bravo' -> ag_bravo.
        store
            .conn
            .execute(
                "INSERT INTO sessions (session_id, agent_id, name, project, created_at)
                 VALUES ('s_alice', 'ag_alice', 'alice', 'default', ?1),
                        ('s_bravo', 'ag_bravo', 'bravo', 'default', ?1)",
                params![old_ms],
            )
            .await
            .unwrap();
        // Also seed a durable session_bindings row ('s_alice_bound' -> ag_alice).
        store
            .identity_conn()
            .execute(
                "INSERT INTO session_bindings (agent_id, active_session_id, status, updated_at)
                 VALUES ('ag_alice', 's_alice_bound', 'active', ?1)",
                params![old_ms],
            )
            .await
            .unwrap();

        // 1. Real session + matching name -> Matched!
        store
            .conn
            .execute(
                "INSERT INTO developer_events (topic, seq, kind, message_id, agent_name, session_id, created_at)
                 VALUES ('delivery', 1, 'delivery.proxy.input_seen', 'm_real_sess', 'alice', 's_alice', ?1),
                        ('delivery', 2, 'delivery.proxy.input_seen', 'm_bound_sess', NULL, 's_alice_bound', ?1),
                        -- 2. Bare runtime_id (NOT a real session) MUST NOT be treated as session_id!
                        ('delivery', 3, 'delivery.proxy.input_seen', 'm_runtime_only', NULL, 'rt_only', ?1),
                        -- 3. Matching agent_name ('alice') with CONFLICTING session ('s_bravo') -> Ambiguous!
                        ('delivery', 4, 'delivery.proxy.input_seen', 'm_conflict_name_wins_bug', 'alice', 's_bravo', ?1),
                        -- 4. Matching session ('s_alice') with CONFLICTING agent_name ('bravo') -> Ambiguous!
                        ('delivery', 5, 'delivery.proxy.input_seen', 'm_conflict_sess_vs_name', 'bravo', 's_alice', ?1),
                        -- 5. Matching agent_name ('alice') with unresolved/runtime_id session -> Ambiguous!
                        ('delivery', 6, 'delivery.proxy.input_seen', 'm_name_with_runtime_id', 'alice', 'rt_only', ?1)",
                params![old_ms],
            )
            .await
            .unwrap();

        let mk = |mid: &str| PactSampleCandidate {
            message_id: mid.into(),
            recipient_agent_id: Some("ag_alice".into()),
            timestamp_ms: old_ms,
        };

        let (_, p1) = lookup_store_evidence(&store, &mk("m_real_sess")).await;
        assert_eq!(p1, Ok(EvidenceMatch::Matched));

        let (_, p2) = lookup_store_evidence(&store, &mk("m_bound_sess")).await;
        assert_eq!(p2, Ok(EvidenceMatch::Matched));

        let (_, p3) = lookup_store_evidence(&store, &mk("m_runtime_only")).await;
        assert_eq!(
            p3,
            Ok(EvidenceMatch::Ambiguous),
            "runtime_id must not be trusted as a real session_id"
        );

        let (_, p4) = lookup_store_evidence(&store, &mk("m_conflict_name_wins_bug")).await;
        assert_eq!(
            p4,
            Ok(EvidenceMatch::Ambiguous),
            "matching agent_name with conflicting session must be Ambiguous"
        );
        assert_eq!(
            evaluate_evidence(Ok(EvidenceMatch::Missing), p4),
            PactEvidenceStatus::Unverified
        );

        let (_, p5) = lookup_store_evidence(&store, &mk("m_conflict_sess_vs_name")).await;
        assert_eq!(
            p5,
            Ok(EvidenceMatch::Ambiguous),
            "matching session with conflicting agent_name must be Ambiguous"
        );

        let (_, p6) = lookup_store_evidence(&store, &mk("m_name_with_runtime_id")).await;
        assert_eq!(
            p6,
            Ok(EvidenceMatch::Ambiguous),
            "matching agent_name with unresolved session_id must be Ambiguous"
        );

        // 6. Lookup error on sessions table MUST NOT be swallowed -> Err -> Unverified!
        store.conn.execute("DROP TABLE sessions", ()).await.unwrap();
        let (pact_err, proxy_err) = lookup_store_evidence(&store, &mk("m_real_sess")).await;
        assert_eq!(pact_err, Ok(EvidenceMatch::Missing));
        assert!(
            proxy_err.is_err(),
            "sessions lookup error must propagate as Err (never swallowed), got: {:?}",
            proxy_err
        );
        assert_eq!(
            evaluate_evidence(pact_err, proxy_err),
            PactEvidenceStatus::Unverified
        );
        let _ = now_ms;
    }
}
