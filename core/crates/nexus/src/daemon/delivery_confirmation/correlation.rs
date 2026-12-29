//! Body-free join between accepted operator writes and model input sightings.
use super::DeliveryConfirmationTracker;
use crate::daemon::{proxy_control::events::ProxyDeliveryEvent, AppState};
use nexus_store::{
    repos::{CommandIntents, DaemonState},
    Store,
};
use sha2::{Digest, Sha256};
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
    pub(super) command: String,
    attempt: i64,
    store: Weak<Store>,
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

fn flatten_json_text(val: &serde_json::Value) -> String {
    match val {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(items) => {
            let mut parts = Vec::new();
            for item in items {
                if let Some(s) = item.as_str() {
                    parts.push(s.to_string());
                } else if let Some(obj) = item.as_object() {
                    if let Some(t) = obj
                        .get("text")
                        .or_else(|| obj.get("input_text"))
                        .and_then(serde_json::Value::as_str)
                    {
                        parts.push(t.to_string());
                    }
                }
            }
            parts.join("\n")
        }
        serde_json::Value::Object(obj) => obj
            .get("text")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_string(),
        _ => String::new(),
    }
}

/// Extract ONLY the latest user-role message text from a JSON model request payload
/// (Anthropic `/v1/messages`, OpenAI Chat `/chat/completions`, OpenAI Responses `/responses`,
/// Google `:generateContent`, or generic `{prompt|message|text}` test payloads).
/// Never inspects `system`, `instructions`, `tools`, JSON keys, or prior turns.
fn extract_latest_user_message_text(val: &serde_json::Value) -> Option<String> {
    let obj = val.as_object()?;
    if let Some(msgs) = obj.get("messages").and_then(serde_json::Value::as_array) {
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m.get("role").and_then(serde_json::Value::as_str) == Some("user"))?;
        let text = last_user
            .get("content")
            .map(flatten_json_text)
            .unwrap_or_default();
        return (!text.trim().is_empty()).then_some(text);
    }
    if let Some(input) = obj.get("input") {
        if let Some(s) = input.as_str() {
            return (!s.trim().is_empty()).then(|| s.to_string());
        }
        if let Some(items) = input.as_array() {
            let last_user = items.iter().rev().find(|item| {
                let role = item.get("role").and_then(serde_json::Value::as_str);
                role == Some("user")
                    || (role.is_none()
                        && item
                            .get("type")
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|t| t == "input_text"))
            })?;
            let text = last_user
                .get("content")
                .map(flatten_json_text)
                .or_else(|| {
                    last_user
                        .get("text")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                })
                .unwrap_or_default();
            return (!text.trim().is_empty()).then_some(text);
        }
    }
    let contents = obj
        .get("contents")
        .or_else(|| obj.get("request").and_then(|r| r.get("contents")))
        .and_then(serde_json::Value::as_array);
    if let Some(items) = contents {
        let last_user = items.iter().rev().find(|item| {
            item.get("role")
                .and_then(serde_json::Value::as_str)
                .is_none_or(|r| r == "user")
        })?;
        let text = last_user
            .get("parts")
            .map(flatten_json_text)
            .unwrap_or_default();
        return (!text.trim().is_empty()).then_some(text);
    }
    for key in ["prompt", "message", "text"] {
        if let Some(s) = obj.get(key).and_then(serde_json::Value::as_str) {
            if !s.trim().is_empty() {
                return Some(s.to_string());
            }
        }
    }
    None
}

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

/// Check whether `needle` appears as the latest user message in a model request body.
/// Never logs either side.
pub(crate) fn request_contains_text(body: &[u8], needle: &str) -> bool {
    let trimmed = needle.trim();
    if trimmed.is_empty() || body.is_empty() {
        return false;
    }
    let norm_needle = normalize_text(trimmed);
    if norm_needle.is_empty() {
        return false;
    }

    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(body) {
        let Some(latest_user) = extract_latest_user_message_text(&val) else {
            return false;
        };
        let norm_user = normalize_text(&latest_user);
        return normalized_text_matches_needle(&norm_user, &norm_needle);
    }

    // If the bytes begin like a JSON document that is still streaming / incomplete, wait until
    // the full JSON arrives rather than scanning raw JSON keys/system prompts.
    let first_non_ws = body.iter().copied().find(|b| !b.is_ascii_whitespace());
    if matches!(first_non_ws, Some(b'{') | Some(b'[')) {
        return false;
    }

    let text = String::from_utf8_lossy(body);
    let norm_body = normalize_text(&text);
    normalized_text_matches_needle(&norm_body, &norm_needle)
}

impl Dispatch {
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
            .or_else(|| {
                head.map(|d| d.command.as_str())
                    .filter(|s| !s.trim().is_empty())
            })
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

    /// Match raw request body bytes against the unambiguous head pending dispatch for `session`
    /// by checking whether the dispatched message text appears in the request.
    pub(crate) async fn match_request_body_text(
        &self,
        state: &AppState,
        session: &str,
        body: &[u8],
        ts: i64,
    ) -> Option<String> {
        if body.is_empty() {
            return None;
        }
        let rx = self
            .accepting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(session)
            .cloned();
        if let Some(mut rx) = rx {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(100), rx.changed()).await;
        }
        let binding = DaemonState::new(&state.store)
            .runtime_binding_epoch(session)
            .await
            .ok();
        let fence = state.stop_fence().epoch(session);
        let mut pending = self.dispatches.lock().unwrap_or_else(|e| e.into_inner());
        pending.retain(|d| {
            d.session != session
                || (d.fence == fence
                    && binding
                        .as_ref()
                        .is_none_or(|b| d.binding.as_ref() == Some(b))
                    && !self.was_confirmed(session, &d.id))
        });
        let mut candidates = pending.iter().filter(|d| {
            binding.is_some() && d.session == session && d.mode != Correlation::ExplicitOnly
        });
        let head = candidates
            .next()
            .filter(|d| d.mode == Correlation::Fifo || candidates.next().is_none())?;
        if head.fence != fence || head.binding != binding || ts < head.written {
            return None;
        }
        let needle = head.needle.as_deref()?;
        if !request_contains_text(body, needle) {
            return None;
        }
        if !self.reserve_sighting(session, ts) {
            return None;
        }
        Some(head.id.clone())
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
        assert!(!request_contains_text(
            br#"{"system":"ok yes 1","messages":["#,
            "ok"
        ));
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
