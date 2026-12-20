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
    pub(super) command: String,
    attempt: i64,
    store: Weak<Store>,
}

// Same line-preserving normalization as nexus-proxy. Never log either side of this comparison.
fn fingerprint(text: &str) -> Option<String> {
    let normalized = text
        .split(['\r', '\n'])
        .map(|line| {
            line.split([' ', '\t', '\u{a0}'])
                .filter(|word| !word.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    (!normalized.is_empty()).then(|| format!("{:x}", Sha256::digest(normalized.as_bytes())))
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
            command: command.clone(),
            attempt: *attempt,
            store: Arc::downgrade(&state.store),
        };
        tracing::info!(target:"nexus::delivery", event="delivery.dispatch.accepted", trace_id=%command,
            session_id=session,client_message_id=id,?mode,attempt=*attempt,"operator prompt handed to harness");
        {
            let mut pending = self.dispatches.lock().unwrap_or_else(|e| e.into_inner());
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
        self.confirmed_keys
            .lock()
            .is_ok_and(|set| set.contains(&format!("{session}\0{id}")))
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
        // A queued Claude prompt has no ordering guarantee. Infer only when unambiguous.
        let head = candidates
            .next()
            .filter(|d| d.mode == Correlation::Fifo || candidates.next().is_none());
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
            head.filter(|d| d.matches(event, binding.as_deref(), fence))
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
}
