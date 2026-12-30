//! Body-free join between accepted operator writes and model input sightings.
use super::DeliveryConfirmationTracker;
use crate::daemon::{proxy_control::events::ProxyDeliveryEvent, AppState};
use nexus_common::input_receipt::{record_ids, InputId};
use nexus_harness_core::wire::{
    classify_scanned_request, RequestKind, RequestPromptScanner, ScannedRequestPrompts,
};
use nexus_store::{
    repos::{CommandIntents, DaemonState},
    Store,
};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::{Arc, Weak};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Correlation {
    Fifo,
    SingleClaude,
    ExplicitOnly,
}

pub(super) struct Dispatch {
    pub(super) session: String,
    agent: Option<String>,
    pub(super) id: String,
    written: i64,
    binding: Option<String>,
    fence: u64,
    mode: Correlation,
    digest: Option<String>,
    /// Trimmed text kept in memory only for raw-request delivery matching. Never logged.
    needle: Option<String>,
    /// Embedded bus/message IDs carried in the dispatched text (e.g. `<nexus id="m_...">`).
    embedded_ids: Vec<String>,
    pub(super) command: String,
    attempt: i64,
    store: Weak<Store>,
}

/// Bounded per-`(session, binding, fence)` seen-prompt prefix history across conversation branches
/// so proxy matching consumes strictly NEW user-authored occurrences on the same branch without
/// clock comparisons or interference from side/helper calls.
const MAX_BRANCHES_PER_SESSION: usize = 4;

#[derive(Default)]
pub(super) struct SessionBranchHistory {
    primary_root: Option<String>,
    primary_system_head_sha256: Option<String>,
    branches: Vec<(String, Vec<String>)>,
}

/// One pending dispatch confirmed by a forwarded proxied model request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MatchedRequestDispatch {
    pub client_message_id: String,
    pub sent_at_ms: i64,
    pub message_index: usize,
    pub slot_index: usize,
}

fn extract_slot_ids(text: &str) -> HashSet<String> {
    record_ids(text)
        .into_iter()
        .map(|InputId::Bus(id)| id.to_owned())
        .collect()
}

fn extract_dispatch_envelope_ids(text: &str) -> Vec<String> {
    if !text.trim_start().starts_with("<nexus") {
        return Vec::new();
    }
    let mut ids: Vec<String> = extract_slot_ids(text).into_iter().collect();
    ids.sort();
    ids
}

fn normalize_text(text: &str) -> String {
    text.split(['\r', '\n'])
        .map(|line| {
            line.split([' ', '\t', '\u{a0}'])
                .filter(|word| !word.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

// Same line-preserving normalization as nexus-proxy. Never log either side of this comparison.
pub(super) fn fingerprint(text: &str) -> Option<String> {
    let normalized = normalize_text(text);
    (!normalized.is_empty()).then(|| format!("{:x}", Sha256::digest(normalized.as_bytes())))
}

/// Minimum normalized length for substring matching inside a user message turn.
/// Shorter prompts (`"ok"`, `"yes"`, `"1"`) must match the entire latest user message or a
/// standalone line inside it so unrelated prose/tool schemas never false-confirm delivery.
const SHORT_NEEDLE_EXACT_THRESHOLD: usize = 16;

fn normalized_text_matches_needle(norm_haystack: &str, norm_needle: &str) -> bool {
    if norm_needle.is_empty() || norm_haystack.is_empty() {
        return false;
    }
    if norm_haystack == norm_needle {
        return true;
    }
    if norm_needle.len() < SHORT_NEEDLE_EXACT_THRESHOLD {
        // Short prompts (`"ok"`, `"yes"`, `"1"`) must match the whole latest user message or a
        // standalone line inside it, never an incidental substring.
        return norm_haystack.lines().any(|line| line.trim() == norm_needle);
    }
    norm_haystack.contains(norm_needle)
}

/// Check whether `needle` appears as a user-authored prompt in the latest user turn of a model
/// request body (including Claude mid-turn queued-message `<system-reminder>` blocks inside
/// `tool_result` or sibling `text` blocks). Never logs either side.
pub(crate) fn request_contains_text(body: &[u8], needle: &str) -> bool {
    let trimmed = needle.trim();
    if trimmed.is_empty() || body.is_empty() {
        return false;
    }
    let norm_needle = normalize_text(trimmed);
    if norm_needle.is_empty() {
        return false;
    }

    let first_non_ws = body.iter().copied().find(|b| !b.is_ascii_whitespace());
    if matches!(first_non_ws, Some(b'{') | Some(b'[')) {
        let scanned = RequestPromptScanner::scan_all(body);
        if !scanned.complete || scanned.malformed || scanned.prompts.is_empty() {
            return false;
        }
        let last_msg_idx = scanned.prompts.last().map(|p| p.message_index);
        return scanned
            .prompts
            .iter()
            .filter(|p| Some(p.message_index) == last_msg_idx)
            .any(|p| {
                let norm_slot = normalize_text(&p.text);
                normalized_text_matches_needle(&norm_slot, &norm_needle)
            });
    }

    let text = String::from_utf8_lossy(body);
    let norm_body = normalize_text(&text);
    normalized_text_matches_needle(&norm_body, &norm_needle)
}

impl Dispatch {
    pub(super) fn sent_at_ms(&self) -> i64 {
        self.written
    }

    fn matches(&self, event: &ProxyDeliveryEvent, binding: Option<&str>, fence: u64) -> bool {
        self.mode != Correlation::ExplicitOnly
            && self.fence == fence
            && binding.is_some()
            && self.binding.as_deref() == binding
            && event.session_id.as_deref() == Some(self.session.as_str())
            && event
                .agent_id
                .as_ref()
                .is_none_or(|a| Some(a) == self.agent.as_ref())
            && event.ts.is_some_and(|ts| ts >= self.written)
            && self.digest.is_some()
            && self.digest == event.user_text_sha256
    }

    pub(super) async fn settle(self) {
        let Some(store) = self.store.upgrade() else {
            return;
        };
        let result = serde_json::json!({"delivered": true, "sessionId": self.session, "clientMessageId": self.id});
        let updated = CommandIntents::new(&store)
            .confirm_prompt_delivered(&self.command, self.attempt, &result.to_string())
            .await;
        tracing::info!(target:"nexus::delivery", event="delivery.dispatch.settle", trace_id=%self.command,
            session_id=%self.session, client_message_id=%self.id, attempt=self.attempt,
            outcome=?updated, "reconciled durable prompt receipt");
    }
}

impl DeliveryConfirmationTracker {
    // The proxy may observe the write before the ACP caller resumes. Dropping the
    // sender on every exit (including cancellation) wakes only that session.
    pub(crate) fn begin_acceptance(&self, session: &str) -> tokio::sync::watch::Sender<()> {
        let (tx, rx) = tokio::sync::watch::channel(());
        let mut accepting = self.accepting.lock().unwrap_or_else(|e| e.into_inner());
        accepting.retain(|_, r| r.has_changed().is_ok());
        accepting.insert(session.to_owned(), rx);
        tx
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn register_dispatch(
        &self,
        state: &AppState,
        session: &str,
        agent: Option<&str>,
        id: Option<&str>,
        claim: Option<&(String, i64)>,
        text: &str,
        written: i64,
        binding: Option<&str>,
        mode: Correlation,
        fence: u64,
    ) {
        let (Some(id), Some((command, attempt))) = (id.filter(|s| !s.is_empty()), claim) else {
            return;
        };
        let dispatch = Dispatch {
            session: session.into(),
            agent: agent.map(str::to_owned),
            id: id.into(),
            written,
            binding: binding.map(str::to_owned),
            fence,
            mode,
            digest: (mode != Correlation::ExplicitOnly)
                .then(|| fingerprint(text))
                .flatten(),
            needle: (mode != Correlation::ExplicitOnly)
                .then(|| {
                    let t = text.trim();
                    (!t.is_empty()).then(|| t.to_owned())
                })
                .flatten(),
            embedded_ids: extract_dispatch_envelope_ids(text),
            command: command.clone(),
            attempt: *attempt,
            store: Arc::downgrade(&state.store),
        };
        {
            let mut pending = self.dispatches.lock().unwrap_or_else(|e| e.into_inner());
            // Registered once before typing and once when the harness took it over.
            let event = if pending
                .iter()
                .any(|d| d.command == *command && d.attempt == *attempt)
            {
                "delivery.dispatch.accepted"
            } else {
                "delivery.dispatch.expected"
            };
            tracing::info!(target:"nexus::delivery", event, trace_id=%command,
                session_id=session,client_message_id=id,?mode,attempt=*attempt,"operator prompt dispatch");
            if !self.was_confirmed(session, id) {
                pending.retain(|d| !(d.session == session && d.id == id));
                if pending.len() >= super::MAX_CONFIRMED_DEDUPE {
                    pending.pop_front();
                }
                pending.push_back(dispatch);
                return;
            }
        }
        dispatch.settle().await;
    }

    pub(crate) fn retire_dispatch(&self, command: &str, attempt: i64, reason: &'static str) {
        let mut pending = self.dispatches.lock().unwrap_or_else(|e| e.into_inner());
        let before = pending.len();
        pending.retain(|d| d.command != command || d.attempt != attempt);
        if before != pending.len() {
            tracing::info!(target:"nexus::delivery",event="delivery.dispatch.retired",trace_id=command,attempt,reason,"retired prompt dispatch");
        }
    }

    pub(crate) fn was_confirmed(&self, session: &str, id: &str) -> bool {
        self.confirmed_source(session, id).is_some()
    }

    // One sighting can retire at most one dispatch, even when consecutive
    // messages have identical text and IPC retries after a lost acknowledgement.
    fn reserve_sighting(&self, session: &str, ts: i64) -> bool {
        let Ok(mut sessions) = self.proxy_positions.lock() else {
            return false;
        };
        if sessions.len() >= super::MAX_TRACKED_SESSIONS && !sessions.contains_key(session) {
            sessions.clear();
        }
        let position = sessions.entry(session.to_owned()).or_default();
        if position
            .last_inferred_at
            .is_some_and(|previous| previous >= ts)
        {
            return false;
        }
        position.last_inferred_at = Some(ts);
        true
    }

    pub(crate) async fn proxy_message_id(
        &self,
        state: &AppState,
        session: &str,
        event: &ProxyDeliveryEvent,
    ) -> Option<String> {
        let correlate_started = std::time::Instant::now();
        let explicit = event
            .client_message_id
            .as_deref()
            .filter(|s| !s.trim().is_empty());
        if explicit.is_none() && event.user_text_sha256.is_some() {
            let rx = self
                .accepting
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(session)
                .cloned();
            if let Some(mut rx) = rx {
                // Never block the control lane on a stuck transport.
                let _ =
                    tokio::time::timeout(std::time::Duration::from_millis(100), rx.changed()).await;
            }
        }
        let binding = DaemonState::new(&state.store).runtime_binding_epoch(session).await
            .map_err(|error| tracing::warn!(target:"nexus::delivery",event="delivery.proxy.binding_unavailable",session_id=session,%error,"skipping inferred receipt")).ok();
        let agent_name = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&nexus_contracts::SessionId(session.to_owned()))
            .await
            .ok()
            .flatten()
            .and_then(|row| row.name)
            .unwrap_or_else(|| session.to_owned());
        let fence = state.stop_fence().epoch(session);
        // The harness repeats its last input with every request of a turn. Only a sighting of a
        // new input may confirm a message.
        let new_input = event.user_text_sha256.as_deref().is_none_or(|digest| {
            self.sight_typed(
                session,
                digest,
                event.native_position.as_ref().and_then(|at| at.index),
            )
        });
        let mut pending = self.dispatches.lock().unwrap_or_else(|e| e.into_inner());
        let before = pending.len();
        pending.retain(|d| {
            d.session != session
                || (d.fence == fence
                    && binding
                        .as_ref()
                        .is_none_or(|b| d.binding.as_ref() == Some(b))
                    && !self.was_confirmed(session, &d.id))
        });
        if before != pending.len() {
            tracing::info!(target:"nexus::delivery",event="delivery.dispatch.pruned",session_id=session,removed=before-pending.len(),"discarded stale dispatches");
        }
        let mut candidates = pending.iter().filter(|d| {
            binding.is_some() && d.session == session && d.mode != Correlation::ExplicitOnly
        });
        // A queued Claude prompt has no ordering guarantee, but its words say which one it is:
        // the oldest message with exactly these. Without a position in the conversation a second
        // message with the same words looks like the first one repeated: then only a lone one
        // is certain.
        let has_position = event
            .native_position
            .as_ref()
            .is_some_and(|at| at.index.is_some());
        let mut same_words = pending.iter().filter(|d| {
            d.mode == Correlation::SingleClaude
                && new_input
                && d.matches(event, binding.as_deref(), fence)
        });
        let head = same_words
            .next()
            .filter(|_| has_position || same_words.next().is_none())
            .or_else(|| {
                candidates
                    .next()
                    .filter(|d| d.mode == Correlation::Fifo || candidates.next().is_none())
            });
        let trace = event
            .trace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| head.map(|d| d.command.as_str()).filter(|s| !s.trim().is_empty()))
            .map(str::to_owned)
            .unwrap_or_else(nexus_common::new_trace_id);
        if let (Some(id), Some(d)) = (explicit, head) {
            if id != d.id {
                tracing::warn!(target:"nexus::delivery",event="delivery.proxy.id_mismatch",trace_id=%trace,
                    agent=%agent_name, session_id=session, client_message_id=id, oldest_client_message_id=%d.id,"proxy id takes precedence");
            }
        }
        let resolved = explicit.or_else(|| {
            head.filter(|d| new_input && d.matches(event, binding.as_deref(), fence))
                .filter(|_| {
                    event
                        .ts
                        .is_some_and(|ts| self.reserve_sighting(session, ts))
                })
                .map(|d| d.id.as_str())
        });
        let match_kind = match (explicit, resolved, head.map(|d| d.mode)) {
            (Some(_), _, _) => "id",
            (_, None, _) => "await_id",
            (_, _, Some(Correlation::SingleClaude)) => "single_claude",
            _ => "fifo_text",
        };
        let outcome = if resolved.is_some() { "ok" } else { "held" };
        let duration_ms = correlate_started.elapsed().as_millis() as u64;
        tracing::info!(target:"nexus::delivery",event="delivery.proxy.correlate",trace_id=%trace,
            agent=%agent_name, session_id=session, client_message_id=resolved.unwrap_or(""),
            outcome, match_kind, duration_ms,
            "matched proxy input against dispatch head");
        resolved.map(str::to_owned)
    }

    /// Match all strictly NEW user-authored prompts in a forwarded, classified model request
    /// against pending dispatches for `session`, without using clock comparisons:
    /// 1. Classify request (`Chat` vs `Helper`/`Compaction`/`Suggestion`/`Check`); non-chat
    ///    requests never steal pending dispatches or alter the main conversation branch baseline.
    /// 2. Compare structured user-authored prompt slots against the previous request on the same
    ///    conversation branch (keyed by root prompt fingerprint under `(session, binding, fence)`),
    ///    so repeated history contributes zero and two new identical sends count twice.
    /// 3. Match embedded IDs first, then new text occurrences in send order (oldest unconfirmed
    ///    dispatch first), allowing multiple messages (both `SingleClaude` and `Fifo`) to settle
    ///    from one request.
    pub(crate) async fn match_scanned_request_prompts(
        &self,
        state: &AppState,
        session: &str,
        path: &str,
        headers: &[(String, String)],
        scanned: &ScannedRequestPrompts,
    ) -> Vec<MatchedRequestDispatch> {
        if scanned.malformed || !scanned.complete || scanned.prompts.is_empty() {
            return Vec::new();
        }
        if classify_scanned_request(path, headers, scanned) != RequestKind::Chat {
            return Vec::new();
        }

        // Synchronization bound only (limits waiting for an in-flight acceptance write, never a
        // clock comparison on message timestamps).
        let rx = self
            .accepting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(session)
            .cloned();
        if let Some(mut rx) = rx {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(100), rx.changed()).await;
        }

        let Some(binding) = DaemonState::new(&state.store)
            .runtime_binding_epoch(session)
            .await
            .ok()
        else {
            return Vec::new();
        };
        let fence = state.stop_fence().epoch(session);

        // Build ordered (prompt, fingerprint) list for non-empty user-authored slots.
        let mut slots: Vec<(&nexus_harness_core::wire::ScannedUserPrompt, String)> =
            Vec::with_capacity(scanned.prompts.len());
        for p in &scanned.prompts {
            if let Some(fp) = fingerprint(&p.text) {
                slots.push((p, fp));
            }
        }
        if slots.is_empty() {
            return Vec::new();
        }

        let root_fp = slots[0].1.clone();
        let all_fps: Vec<String> = slots.iter().map(|(_, fp)| fp.clone()).collect();
        let is_compaction_continuation = slots[0]
            .0
            .text
            .to_ascii_lowercase()
            .contains("this session is being continued from a previous conversation");

        let mut pending = self.dispatches.lock().unwrap_or_else(|e| e.into_inner());
        pending.retain(|d| {
            d.session != session
                || (d.fence == fence
                    && d.binding.as_deref() == Some(binding.as_str())
                    && !self.was_confirmed(session, &d.id))
        });

        let branch_key = format!("{session}\0{binding}\0{fence}");
        let new_start_idx = {
            let mut histories = self
                .branch_history
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if histories.len() >= super::MAX_TRACKED_SESSIONS
                && !histories.contains_key(&branch_key)
            {
                histories.clear();
            }
            let hist = histories.entry(branch_key).or_default();

            // Foreign-root helper guard: if a main conversation root is already established with a
            // system prompt fingerprint, and this request arrives with a DIFFERENT root AND a
            // DIFFERENT system prompt (not a compaction continuation) and carries no embedded ID
            // matching a pending dispatch, treat it as a helper/subagent call even if it uses the
            // exact same model as the main agent.
            if let Some(ref primary_root) = hist.primary_root {
                if *primary_root != root_fp && !is_compaction_continuation {
                    let foreign_system = hist.primary_system_head_sha256.is_some()
                        && scanned.system_head_sha256.is_some()
                        && hist.primary_system_head_sha256 != scanned.system_head_sha256;
                    if foreign_system {
                        let carries_pending_id = slots.iter().any(|(slot, _)| {
                            let sids = extract_slot_ids(&slot.text);
                            !sids.is_empty()
                                && pending.iter().any(|d| {
                                    d.session == session
                                        && d.mode != Correlation::ExplicitOnly
                                        && (sids.contains(&d.id)
                                            || (!d.embedded_ids.is_empty()
                                                && d.embedded_ids
                                                    .iter()
                                                    .all(|eid| sids.contains(eid))))
                                })
                        });
                        if !carries_pending_id {
                            return Vec::new();
                        }
                    }
                }
            }

            if hist.primary_root.is_none() || is_compaction_continuation {
                hist.primary_root = Some(root_fp.clone());
                if scanned.system_head_sha256.is_some() {
                    hist.primary_system_head_sha256 = scanned.system_head_sha256.clone();
                }
            } else if hist.primary_root.as_deref() == Some(root_fp.as_str())
                && hist.primary_system_head_sha256.is_none()
                && scanned.system_head_sha256.is_some()
            {
                hist.primary_system_head_sha256 = scanned.system_head_sha256.clone();
            }

            if let Some(pos) = hist.branches.iter().position(|(r, _)| r == &root_fp) {
                let prev = &hist.branches[pos].1;
                // Out-of-order retry or repeated request with no new user prompts: never regress
                // the stored branch length and report zero new prompts.
                if all_fps.len() <= prev.len() && prev.starts_with(&all_fps) {
                    return Vec::new();
                }
                let lcp = prev
                    .iter()
                    .zip(all_fps.iter())
                    .take_while(|(a, b)| a == b)
                    .count();
                let (_, entry_fps) = hist.branches.remove(pos);
                let _ = entry_fps;
                hist.branches.push((root_fp, all_fps));
                lcp
            } else {
                if hist.branches.len() >= MAX_BRANCHES_PER_SESSION {
                    hist.branches.remove(0);
                }
                hist.branches.push((root_fp, all_fps));
                // Cold baseline (first request seen on this branch after daemon start or resume):
                // only slots in the latest user message can be new in THIS request, so an older
                // history turn (e.g. "ok" from 10 turns ago) never false-confirms a pending send
                // when the latest user message is a bare tool_result without the new prompt yet.
                match scanned.last_user_message_index {
                    Some(last_idx) => slots
                        .iter()
                        .position(|(slot, _)| slot.message_index == last_idx)
                        .unwrap_or(slots.len()),
                    None => 0,
                }
            }
        };

        let new_slots = &slots[new_start_idx..];
        if new_slots.is_empty() {
            return Vec::new();
        }

        let mut matched: Vec<MatchedRequestDispatch> = Vec::new();
        let mut used_dispatch_indices: HashSet<usize> = HashSet::new();
        let mut slot_consumed_by_id: Vec<bool> = vec![false; new_slots.len()];

        // Pass 1: Embedded IDs first (exact client ID or bus envelope IDs carried in the new slot).
        for (slot_pos, (slot, _)) in new_slots.iter().enumerate() {
            let slot_ids = extract_slot_ids(&slot.text);
            if slot_ids.is_empty() {
                continue;
            }
            for (d_idx, d) in pending.iter().enumerate() {
                if used_dispatch_indices.contains(&d_idx)
                    || d.session != session
                    || d.mode == Correlation::ExplicitOnly
                    || d.fence != fence
                    || d.binding.as_deref() != Some(binding.as_str())
                {
                    continue;
                }
                let id_matches = slot_ids.contains(&d.id)
                    || (!d.embedded_ids.is_empty()
                        && d.embedded_ids.iter().all(|eid| slot_ids.contains(eid)));
                if id_matches {
                    used_dispatch_indices.insert(d_idx);
                    slot_consumed_by_id[slot_pos] = true;
                    matched.push(MatchedRequestDispatch {
                        client_message_id: d.id.clone(),
                        sent_at_ms: d.written,
                        message_index: slot.message_index,
                        slot_index: slot.slot_index,
                    });
                }
            }
        }

        // Pass 2: Remaining new user-authored prompt occurrences matched in send order (oldest
        // unconfirmed dispatch first). Each new occurrence consumes at most one dispatch so the
        // same text sent twice counts twice while a single occurrence settles only the oldest.
        for (slot_pos, (slot, _)) in new_slots.iter().enumerate() {
            if slot_consumed_by_id[slot_pos] {
                continue;
            }
            let norm_slot = normalize_text(&slot.text);
            if norm_slot.is_empty() {
                continue;
            }
            if let Some((d_idx, d)) = pending.iter().enumerate().find(|(d_idx, d)| {
                if used_dispatch_indices.contains(d_idx)
                    || d.session != session
                    || d.mode == Correlation::ExplicitOnly
                    || d.fence != fence
                    || d.binding.as_deref() != Some(binding.as_str())
                    || !d.embedded_ids.is_empty()
                {
                    return false;
                }
                let Some(needle) = d.needle.as_deref() else {
                    return false;
                };
                let norm_needle = normalize_text(needle);
                normalized_text_matches_needle(&norm_slot, &norm_needle)
            }) {
                used_dispatch_indices.insert(d_idx);
                matched.push(MatchedRequestDispatch {
                    client_message_id: d.id.clone(),
                    sent_at_ms: d.written,
                    message_index: slot.message_index,
                    slot_index: slot.slot_index,
                });
            }
        }

        drop(pending);
        for item in &matched {
            self.mark_typed_in_request_for_id(session, &item.client_message_id);
        }

        matched
    }

    /// Match raw request body bytes against pending dispatches for `session` (retained helper
    /// backed by the same streaming prompt scanner and sequence-based per-branch correlation).
    #[allow(dead_code)]
    pub(crate) async fn match_request_body_text(
        &self,
        state: &AppState,
        session: &str,
        body: &[u8],
        _ts: i64,
    ) -> Option<String> {
        if body.is_empty() {
            return None;
        }
        let scanned = RequestPromptScanner::scan_all(body);
        self.match_scanned_request_prompts(state, session, "/v1/messages", &[], &scanned)
            .await
            .into_iter()
            .next()
            .map(|m| m.client_message_id)
    }
}

#[cfg(test)]
mod tests {
    use super::request_contains_text;
    use serde_json::json;

    #[test]
    fn short_prompts_never_false_confirm_against_system_tools_or_prose() {
        let req = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-20250514",
            "max_tokens": 1024,
            "system": "Always confirm status ok and yes for step 1.",
            "tools": [{ "name": "confirm_ok", "description": "Returns yes or 1" }],
            "messages": [
                { "role": "user", "content": "ok" },
                { "role": "assistant", "content": "yes 1" },
                { "role": "user", "content": "Please check the workbook yesterday for item 100." }
            ]
        }))
        .unwrap();

        assert!(!request_contains_text(&req, "ok"));
        assert!(!request_contains_text(&req, "yes"));
        assert!(!request_contains_text(&req, "1"));

        // Partial JSON streaming chunk must wait instead of raw-scanning system prompt.
        assert!(!request_contains_text(br#"{"system":"ok yes 1","messages":["#, "ok"));
    }

    #[test]
    fn short_prompts_confirm_when_they_are_the_latest_user_turn() {
        let anthropic = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-20250514",
            "messages": [
                { "role": "user", "content": "Earlier message" },
                { "role": "assistant", "content": "Proceed?" },
                { "role": "user", "content": [{ "type": "text", "text": "yes" }] }
            ]
        }))
        .unwrap();
        assert!(request_contains_text(&anthropic, "yes"));
        assert!(!request_contains_text(&anthropic, "ok"));

        let openai_responses = serde_json::to_vec(&json!({
            "instructions": "ok yes 1",
            "input": [
                { "role": "user", "content": [{ "type": "input_text", "text": "1" }] }
            ]
        }))
        .unwrap();
        assert!(request_contains_text(&openai_responses, "1"));
        assert!(!request_contains_text(&openai_responses, "ok"));

        let google = serde_json::to_vec(&json!({
            "contents": [
                { "role": "user", "parts": [{ "text": "ok" }] }
            ]
        }))
        .unwrap();
        assert!(request_contains_text(&google, "ok"));
    }
}
