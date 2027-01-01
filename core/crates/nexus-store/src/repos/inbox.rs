//! The `in_flight` repo — the transient per-recipient delivery state machine
//! (`pending → notified → injecting → delivered → acked`, backend §2.1), plus the terminal `error`
//! dead-letter branch. `injecting` is the durable one-attempt claim immediately before crossing the
//! external harness boundary; app-server/ACP acceptance alone does not prove delivery. Terminal
//! errors are never automatically re-drained, and an `injecting` row found after restart becomes
//! `delivery_outcome_unknown`. The durable unknown record is separate from dead letters.
//!
//! Rows carry both the concrete runtime session that was rung and, when known, the stable agent id.
//! Drains therefore accept either the exact live session snapshot or the current active runtime for
//! the stable agent. This preserves runtime replacement without hiding freshly addressed DM/thread
//! rows when the compatibility `agent_runtimes` row lags behind the still-live `sessions` row.

use std::collections::HashSet;

use libsql::params;

use nexus_common::{new_message_id, now, NexusError};
use nexus_contracts::ids::{MessageId, SessionId};
use nexus_contracts::message::Message;
use nexus_contracts::{DeliveryTiming, GatewayProjectionEffect, GatewayProjectionKind};

use crate::error::{store_err, store_msg};
use crate::repos::messages::Messages;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::repos::{AgentRuntimes, Agents, DeliveryObligations, Sessions};
use crate::state::{Store, WriteTxn};

const DEFAULT_DLQ_LIMIT: u32 = 50;
const MAX_DLQ_LIMIT: u32 = 500;
const DLQ_PREVIEW_CHARS: usize = 80;
pub const DELIVERY_TIMEOUT_REASON: &str = "delivery_timeout";
/// Default TTL before an undelivered bus message (DM, thread post, notification) moves to the DLQ
/// (24 hours; configurable via `NEXUS_DELIVERY_TTL_MS`).
pub const DELIVERY_TIMEOUT_TTL_MS: i64 = 24 * 60 * 60 * 1_000;
/// Default TTL before an undelivered session chat prompt or steer moves to the DLQ
/// (1 hour; configurable via `NEXUS_PROMPT_STEER_DLQ_TTL_MS`).
pub const PROMPT_STEER_DLQ_TTL_MS: i64 = 60 * 60 * 1_000;
/// Non-terminal `in_flight.error_code` recorded when pre-entry delivery is deferred (for example,
/// waiting on composer focus, active human typing, or an open dialog). Rows carrying this marker
/// stay queued in `notified`, surface their waiting reason, and are never dead-lettered by
/// delivery timeout sweeps (T-1856).
pub const DELIVERY_WAITING_ERROR_CODE: &str = "delivery_waiting";
// The per-send TTL is fixed at destination admission. Requeue resets the admission
// clock, not the immutable history timestamp. Older messages retain the daemon
// retention policy and the existing ambiguous-outcome fence for native writes.
const AGENT_DEADLINE: &str = "CASE
    WHEN json_type(m.metadata_json,'$.busEnvelope.payload') = 'text'
     AND json_type(m.metadata_json,'$.busEnvelope.ttlMs') = 'integer'
     AND json_extract(m.metadata_json,'$.busEnvelope.ttlMs') > 0
    THEN COALESCE(json_extract(m.metadata_json,'$.busEnvelope.acceptedAt'),m.created_at)
       + json_extract(m.metadata_json,'$.busEnvelope.ttlMs')
    END";
pub const TARGET_DEAD_ERROR_CODE: &str = "target_dead";
pub const TARGET_UNREACHABLE_ERROR_CODE: &str = "target_unreachable";
pub const PROVIDER_LIMIT_ERROR_CODE: &str = "provider_limit";
pub const OPERATOR_ACTION_ERROR_CODE: &str = "operator_action";
pub const PROVIDER_ERROR_CODE: &str = "provider_error";
pub const CONTRACT_ERROR_CODE: &str = "contract_error";
pub const COMPLETION_TIMEOUT_ERROR_CODE: &str = "completion_timeout";
pub const DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE: &str = "delivery_outcome_unknown";

const MAX_DELIVERY_ERROR_REASON_CHARS: usize = 300;
const MAX_DELIVERY_ERROR_CODE_CHARS: usize = 64;

fn sanitize_bounded_error_text(raw: &str, max_chars: usize) -> Option<String> {
    let mut cleaned = String::new();
    let mut prev_space = true;
    for ch in raw.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_space {
                cleaned.push(' ');
                prev_space = true;
            }
        } else {
            cleaned.push(ch);
            prev_space = false;
        }
    }
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.chars().count() <= max_chars {
        return Some(trimmed.to_string());
    }
    let mut bounded: String = trimmed
        .chars()
        .take(max_chars.saturating_sub(1))
        .collect();
    bounded.push('…');
    Some(bounded)
}

fn bounded_delivery_error_json(code: &str, reason: &str) -> Option<String> {
    let clean_reason = sanitize_bounded_error_text(reason, MAX_DELIVERY_ERROR_REASON_CHARS);
    let clean_code = sanitize_bounded_error_text(code, MAX_DELIVERY_ERROR_CODE_CHARS);
    match (clean_code, clean_reason) {
        (Some(code), Some(reason)) => Some(
            serde_json::json!({
                "code": code,
                "reason": reason,
            })
            .to_string(),
        ),
        (None, Some(reason)) => Some(
            serde_json::json!({
                "reason": reason,
            })
            .to_string(),
        ),
        (Some(code), None) if code != DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE => Some(
            serde_json::json!({
                "code": code,
            })
            .to_string(),
        ),
        _ => None,
    }
}

/// Filters for operator dead-letter scans and batch mutations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeadLetterFilter {
    pub target: Option<String>,
    pub since: Option<i64>,
    pub limit: u32,
}

/// A single operator-visible dead-letter row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetterEntry {
    pub in_flight_id: String,
    pub message_id: MessageId,
    pub sender: String,
    pub recipient_name: Option<String>,
    pub recipient_agent_id: Option<String>,
    pub recipient_session: Option<SessionId>,
    pub created_at: i64,
    pub dead_lettered_at: Option<i64>,
    /// Number of external harness attempts already made for this recipient row.
    pub attempt_count: u32,
    /// Stable machine-readable terminal class such as `provider_error`.
    pub error_code: Option<String>,
    pub error_reason: Option<String>,
    /// Structured terminal evidence retained for explicit operator retry decisions.
    pub error_details: Option<serde_json::Value>,
    pub body_preview: String,
}

/// Dead-letter status summary for daemon status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeadLetterSummary {
    pub count: u64,
    pub oldest_created_at: Option<i64>,
}

/// Selector for requeue/purge mutations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeadLetterSelector {
    InFlightId(String),
    Filter(DeadLetterFilter),
}

/// One row settled as `target_dead` during boot reconciliation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootDeadLetteredRow {
    pub in_flight_id: String,
    pub message_id: MessageId,
    pub recipient_session: Option<SessionId>,
}

/// Result of a dead-letter mutation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeadLetterMutation {
    pub count: u64,
    pub in_flight_ids: Vec<String>,
}

/// Payload for recording a non-bus undeliverable item (session prompt/steer or orphaned initial
/// prompt) into the existing dead-letter queue (`messages` + `in_flight`).
#[derive(Debug, Clone)]
pub struct NewDeadLetterRecord {
    pub in_flight_id: String,
    pub message_id: String,
    pub from_name: String,
    pub recipient_name: Option<String>,
    pub recipient_session: String,
    pub recipient_agent_id: Option<String>,
    pub sender_session_id: Option<String>,
    pub project: String,
    pub summary: String,
    pub body: String,
    pub idempotency_key: Option<String>,
    pub metadata_json: Option<String>,
    pub created_at_ms: i64,
    pub dead_lettered_at_ms: i64,
    pub attempt_count: i64,
    pub error_code: String,
    pub error_reason: String,
    pub error_details_json: String,
}

/// One unresolved recipient for a committed message. The stable agent id is authoritative when
/// present; the concrete session remains the compatibility/revive lookup for legacy rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageDeliveryTarget {
    pub recipient_session: Option<SessionId>,
    pub recipient_agent_id: Option<String>,
}

/// One unsettled recipient row paired with its canonical message and explicit scheduling policy.
#[derive(Debug, Clone, PartialEq)]
pub struct TimedMessage {
    pub in_flight_id: String,
    pub message: Message,
    pub timing: DeliveryTiming,
}

/// Persistence for the `in_flight` delivery queue.
pub struct Inbox<'a> {
    store: &'a Store,
}

fn delivery_effect_from_row(row: &libsql::Row) -> Result<GatewayProjectionEffect, NexusError> {
    let in_flight_id = get_text(row, 0)?;
    let message_id = get_text(row, 1)?;
    let state = get_text(row, 4)?;
    let attempt_count = get_opt_int(row, 5)?.unwrap_or(0).max(0);
    let delivered_at = get_opt_int(row, 6)?;
    let acked_at = get_opt_int(row, 7)?;
    let failed_at = get_opt_int(row, 8)?;
    let error_code = get_opt_text(row, 9)?;
    let projected_state =
        if state == "error" && error_code.as_deref() == Some(DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE) {
            "unknown".to_string()
        } else {
            state
        };
    let occurred_at = acked_at.or(delivered_at).or(failed_at).unwrap_or_else(now);
    let error_details = get_opt_text(row, 11)?.map(|raw| {
        serde_json::from_str::<serde_json::Value>(&raw)
            .unwrap_or_else(|_| serde_json::json!({ "unparsed": raw }))
    });
    Ok(GatewayProjectionEffect {
        event_id: format!("delivery:{in_flight_id}:{attempt_count}:{projected_state}"),
        occurred_at,
        kind: GatewayProjectionKind::DeliverySettled,
        payload: serde_json::json!({
            "inFlightId": in_flight_id,
            "messageId": message_id,
            "recipientSessionId": get_opt_text(row, 2)?,
            "recipientAgentId": get_opt_text(row, 3)?,
            "state": projected_state,
            "attempt": attempt_count,
            "deliveredAt": delivered_at,
            "ackedAt": acked_at,
            "failedAt": failed_at,
            "errorCode": error_code,
            "errorReason": get_opt_text(row, 10)?,
            "errorDetails": error_details,
        }),
    })
}

impl<'a> Inbox<'a> {
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        Inbox { store }
    }

    /// Recipients that still need a live drain for one committed message. Terminal and already
    /// injecting rows are excluded so an idempotent command replay cannot create a second attempt.
    pub async fn delivery_targets_for_message(
        &self,
        message: &MessageId,
    ) -> Result<Vec<MessageDeliveryTarget>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT recipient_session, recipient_agent_id FROM in_flight \
                 WHERE message_id = ?1 AND state IN ('pending', 'notified') \
                 ORDER BY in_flight_id",
                params![message.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let mut targets = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            targets.push(MessageDeliveryTarget {
                recipient_session: get_opt_text(&row, 0)?.map(SessionId),
                recipient_agent_id: get_opt_text(&row, 1)?,
            });
        }
        Ok(targets)
    }

    /// Write one `pending` in_flight row for `recipient` for an existing `message`. Idempotent on
    /// `(message_id, recipient)` (the UNIQUE index): a re-enqueue is a no-op. When the runtime is
    /// already bound to a stable agent, the stable recipient column is populated too.
    pub async fn enqueue(
        &self,
        message: &MessageId,
        recipient: &SessionId,
    ) -> Result<(), NexusError> {
        self.enqueue_with_timing(message, recipient, DeliveryTiming::default())
            .await
    }

    /// Write one pending recipient edge with an explicit delivery timing. An idempotent re-enqueue
    /// never rewrites the original policy.
    pub async fn enqueue_with_timing(
        &self,
        message: &MessageId,
        recipient: &SessionId,
        timing: DeliveryTiming,
    ) -> Result<(), NexusError> {
        let in_flight_id = new_message_id().0; // a fresh opaque id (prefixed)
        let recipient_agent_id = self.agent_id_for_runtime(recipient).await?;
        self.store
            .conn
            .execute(
                "INSERT OR IGNORE INTO in_flight (in_flight_id, message_id, recipient_session, \
                 recipient_agent_id, state, delivery_timing) \
                 VALUES (?1, ?2, ?3, ?4, 'pending', ?5)",
                params![
                    in_flight_id,
                    message.0.clone(),
                    recipient.0.clone(),
                    recipient_agent_id,
                    timing.as_str()
                ],
            )
            .await
            .map_err(store_err)?;
        self.store.events().inbox_enqueued().signal();
        Ok(())
    }

    /// Write one `pending` row for a stable recipient. If the agent currently has an active
    /// runtime, the legacy `recipient_session` column is filled for old drainers as well.
    pub async fn enqueue_for_agent(
        &self,
        message: &MessageId,
        recipient_agent_id: &str,
    ) -> Result<(), NexusError> {
        self.enqueue_for_agent_with_timing(message, recipient_agent_id, DeliveryTiming::default())
            .await
    }

    pub async fn enqueue_for_agent_with_timing(
        &self,
        message: &MessageId,
        recipient_agent_id: &str,
        timing: DeliveryTiming,
    ) -> Result<(), NexusError> {
        let in_flight_id = new_message_id().0;
        let recipient_session = AgentRuntimes::new(self.store)
            .active_for_agent(recipient_agent_id)
            .await?
            .map(|runtime| runtime.runtime_id);
        self.store
            .conn
            .execute(
                "INSERT OR IGNORE INTO in_flight (in_flight_id, message_id, recipient_session, \
                 recipient_agent_id, state, delivery_timing) \
                 VALUES (?1, ?2, ?3, ?4, 'pending', ?5)",
                params![
                    in_flight_id,
                    message.0.clone(),
                    recipient_session,
                    recipient_agent_id,
                    timing.as_str()
                ],
            )
            .await
            .map_err(store_err)?;
        self.store.events().inbox_enqueued().signal();
        Ok(())
    }

    /// The recipient's pending+notified queue (not yet delivered/acked), oldest first, capped at
    /// `limit`. Returns each in_flight id paired with the full durable [`Message`].
    pub async fn pending_for(
        &self,
        recipient: &SessionId,
        _project: &str,
        limit: u32,
    ) -> Result<Vec<(String, Message)>, NexusError> {
        Ok(self
            .pending_timed_for(recipient, _project, limit)
            .await?
            .into_iter()
            .map(|row| (row.in_flight_id, row.message))
            .collect())
    }

    pub async fn pending_timed_for(
        &self,
        recipient: &SessionId,
        _project: &str,
        limit: u32,
    ) -> Result<Vec<TimedMessage>, NexusError> {
        self.queued_timed_for(recipient, limit, true).await
    }

    /// The exact rows already included in a recipient's latest notification boundary.
    ///
    /// Agent injection uses this narrower view after [`mark_notified`](Self::mark_notified).
    /// A row committed between that notification statement and this read remains `pending` for
    /// the next boundary instead of entering a batch that cannot be claimed atomically.
    pub async fn notified_for(
        &self,
        recipient: &SessionId,
        _project: &str,
        limit: u32,
    ) -> Result<Vec<(String, Message)>, NexusError> {
        Ok(self
            .notified_timed_for(recipient, _project, limit)
            .await?
            .into_iter()
            .map(|row| (row.in_flight_id, row.message))
            .collect())
    }

    pub async fn notified_timed_for(
        &self,
        recipient: &SessionId,
        _project: &str,
        limit: u32,
    ) -> Result<Vec<TimedMessage>, NexusError> {
        self.queued_timed_for(recipient, limit, false).await
    }

    async fn queued_timed_for(
        &self,
        recipient: &SessionId,
        limit: u32,
        include_pending: bool,
    ) -> Result<Vec<TimedMessage>, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        if self
            .runtime_is_superseded(recipient, agent_id.as_deref())
            .await?
        {
            return Ok(Vec::new());
        }
        let eligible_states = if include_pending {
            "('pending','notified')"
        } else {
            "('notified')"
        };
        let mut rows = self
            .store
            .conn
            .query(
                &format!(
                    "SELECT f.in_flight_id, m.message_id, m.from_name, m.kind, m.thread_id, m.topic, \
                 m.summary, m.body, m.provenance, m.project, m.created_at, f.delivery_timing, \
                 m.metadata_json \
                 FROM in_flight f JOIN messages m ON m.message_id = f.message_id \
                 WHERE ((f.recipient_session = ?1 AND EXISTS ( \
                   SELECT 1 FROM sessions s WHERE s.session_id = ?1 \
                   AND s.presence <> 'offline' LIMIT 1)) \
                 OR (f.recipient_agent_id IS NULL AND f.recipient_session = ?1) \
                 OR (?3 IS NOT NULL AND f.recipient_agent_id = ?3)) \
                 AND f.state IN {eligible_states} \
                 AND (COALESCE(f.error_code, '') = 'delivery_waiting' \
                      OR COALESCE(({AGENT_DEADLINE}) > ?4, 1)) \
                 ORDER BY m.created_at ASC LIMIT ?2"
                ),
                params![recipient.0.clone(), limit as i64, agent_id, now()],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let in_flight_id = crate::repos::sessions::get_text(&row, 0)?;
            let msg = Messages::row_to_message_joined_with_metadata(&row, Some(12))?;
            let timing_wire = crate::repos::sessions::get_text(&row, 11)?;
            let timing = DeliveryTiming::from_str(&timing_wire).ok_or_else(|| {
                NexusError::Store(format!(
                    "invalid in_flight delivery_timing value {timing_wire:?}"
                ))
            })?;
            out.push(TimedMessage {
                in_flight_id,
                message: msg,
                timing,
            });
        }
        Ok(out)
    }

    /// Transition pending rows for a recipient to `notified` (the bell has rung).
    pub async fn mark_notified(&self, recipient: &SessionId) -> Result<(), NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        if self
            .runtime_is_superseded(recipient, agent_id.as_deref())
            .await?
        {
            return Ok(());
        }
        self.store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'notified' \
                 WHERE state = 'pending' AND ((recipient_session = ?1 AND EXISTS ( \
                   SELECT 1 FROM sessions s WHERE s.session_id = ?1 \
                   AND s.presence <> 'offline' LIMIT 1)) \
                 OR (recipient_agent_id IS NULL \
                 AND recipient_session = ?1) OR (?2 IS NOT NULL AND recipient_agent_id = ?2))",
                params![recipient.0.clone(), agent_id],
            )
            .await
            .map_err(store_err)?;
        Ok(())
    }

    /// Durably claim the one permitted automatic injection attempt.
    ///
    /// Only a `notified` row is eligible. The returned affected-row count is the settlement truth:
    /// zero means the row was stale, already attempted, or belongs to another recipient.
    pub async fn mark_injecting(
        &self,
        message: &MessageId,
        recipient: &SessionId,
    ) -> Result<u64, NexusError> {
        self.mark_batch_injecting(std::slice::from_ref(message), recipient)
            .await
    }

    /// Atomically claim one complete notification batch before crossing the harness boundary.
    ///
    /// The statement changes either every requested row or none. In particular, a newly enqueued
    /// `pending` row can never cause the earlier `notified` prefix to be partially claimed and
    /// subsequently dead-lettered even though no harness injection occurred.
    pub async fn mark_batch_injecting(
        &self,
        messages: &[MessageId],
        recipient: &SessionId,
    ) -> Result<u64, NexusError> {
        if messages.is_empty() {
            return Ok(0);
        }
        let ids = messages
            .iter()
            .map(|message| message.0.as_str())
            .collect::<HashSet<_>>();
        if ids.len() != messages.len() {
            return Ok(0);
        }
        let ids_json = serde_json::to_string(&ids).map_err(store_msg)?;
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        let expected = messages.len().min(i64::MAX as usize) as i64;
        let changed = self
            .store
            .conn
            .execute(
                &format!(
                    "UPDATE in_flight SET state = 'injecting', \
                 recipient_session = COALESCE(recipient_session, ?2), \
                 attempt_count = attempt_count + 1, attempt_started_at = ?3, failed_at = NULL, \
                 error_code = CASE WHEN error_code = 'delivery_waiting' THEN 'delivery_waiting' ELSE NULL END, \
                 error_reason = CASE WHEN error_code = 'delivery_waiting' THEN error_reason ELSE NULL END, \
                 error_details_json = NULL, \
                 delivered_at = NULL, acked_at = NULL \
                 WHERE message_id IN (SELECT value FROM json_each(?1)) \
                   AND state = 'notified' \
                   AND (recipient_session = ?2 OR (?4 IS NOT NULL AND recipient_agent_id = ?4)) \
                   AND (SELECT COUNT(*) FROM in_flight candidate \
                        JOIN messages m ON m.message_id = candidate.message_id \
                        WHERE candidate.message_id IN (SELECT value FROM json_each(?1)) \
                          AND candidate.state = 'notified' \
                          AND (COALESCE(candidate.error_code, '') = 'delivery_waiting' \
                               OR COALESCE(({AGENT_DEADLINE}) > ?3, 1)) \
                          AND (candidate.recipient_session = ?2 OR \
                               (?4 IS NOT NULL AND candidate.recipient_agent_id = ?4))) = ?5"
                ),
                params![
                    ids_json.as_str(),
                    recipient.0.clone(),
                    now(),
                    agent_id.as_deref(),
                    expected
                ],
            )
            .await
            .map_err(store_err)?;
        if changed > 0 && self.store.has_split_authority() {
            if let Err(error) = DeliveryObligations::new(self.store)
                .mark_injecting(&ids_json, &recipient.0, agent_id.as_deref())
                .await
            {
                // No external call was admitted. Put back only this claim.
                for id in messages {
                    self.restore_deferred_pre_entry(id, recipient).await?;
                }
                return Err(error);
            }
        }
        Ok(changed)
    }

    /// Restore a native-steer claim after the harness explicitly rejected it because the active
    /// turn ended before context admission.
    ///
    /// This transition is deliberately narrower than a general retry: only the exact recipient's
    /// current `injecting` row is eligible, and callers may use it only for the
    /// `ACTIVE_TURN_REQUIRED` precondition response. That response proves the external harness did
    /// not accept the payload, so returning it to `notified` cannot duplicate model context. The
    /// attempt counter remains as audit evidence that Nexus crossed the RPC boundary.
    pub async fn restore_rejected_steer(
        &self,
        message: &MessageId,
        recipient: &SessionId,
    ) -> Result<u64, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        if self.store.has_split_authority() {
            DeliveryObligations::new(self.store)
                .restore_not_submitted(&message.0, &recipient.0)
                .await?;
        }
        self.store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'notified', attempt_started_at = NULL, \
                 delivered_at = NULL, acked_at = NULL, failed_at = NULL, error_code = NULL, \
                 error_reason = NULL, error_details_json = NULL \
                 WHERE message_id = ?1 AND state = 'injecting' \
                 AND (recipient_session = ?2 OR (?3 IS NOT NULL AND recipient_agent_id = ?3))",
                params![message.0.clone(), recipient.0.clone(), agent_id],
            )
            .await
            .map_err(store_err)
    }

    /// Return an `injecting` row to `notified` ONLY when pre-entry delivery was explicitly
    /// deferred before any payload was submitted to the harness (for example, active human typing,
    /// an uncertain/unreadable headed composer, or pending Codex launch-config reconciliation).
    /// Post-submit errors must NEVER call this. Undoes the pre-entry claim attempt increment so
    /// deferred retries do not inflate `attempt_count`.
    pub async fn restore_deferred_pre_entry(
        &self,
        message: &MessageId,
        recipient: &SessionId,
    ) -> Result<u64, NexusError> {
        self.restore_deferred_pre_entry_with_reason(message, recipient, None)
            .await
    }

    /// Return an `injecting` row to `notified` after a pre-entry deferral, optionally recording
    /// a visible waiting reason (`error_code = 'delivery_waiting'`, `error_reason = <reason>`)
    /// so the message remains queued, surfaces why it is waiting, and is exempt from
    /// `delivery_timeout` dead-lettering (T-1856).
    pub async fn restore_deferred_pre_entry_with_reason(
        &self,
        message: &MessageId,
        recipient: &SessionId,
        waiting_reason: Option<&str>,
    ) -> Result<u64, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        if self.store.has_split_authority() {
            DeliveryObligations::new(self.store)
                .restore_deferred_pre_entry(&message.0, &recipient.0)
                .await?;
        }
        let cleaned_reason = waiting_reason
            .map(str::trim)
            .filter(|reason| !reason.is_empty())
            .map(|reason| reason.chars().take(512).collect::<String>());
        let waiting_code = cleaned_reason
            .as_ref()
            .map(|_| DELIVERY_WAITING_ERROR_CODE.to_string());
        self.store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'notified', \
                 attempt_count = CASE WHEN attempt_count > 0 THEN attempt_count - 1 ELSE 0 END, \
                 attempt_started_at = NULL, delivered_at = NULL, acked_at = NULL, \
                 failed_at = NULL, error_code = ?4, error_reason = ?5, \
                 error_details_json = NULL \
                 WHERE message_id = ?1 AND state = 'injecting' \
                 AND (recipient_session = ?2 OR (?3 IS NOT NULL AND recipient_agent_id = ?3))",
                params![
                    message.0.clone(),
                    recipient.0.clone(),
                    agent_id,
                    waiting_code,
                    cleaned_reason
                ],
            )
            .await
            .map_err(store_err)
    }

    /// Mark a successful model turn delivered after a durable `injecting` claim.
    ///
    /// The affected-row count is authoritative; callers must emit delivery events only for one
    /// changed row. Acceptance at the external harness boundary is not sufficient.
    pub async fn mark_delivered(
        &self,
        message: &MessageId,
        recipient: &SessionId,
    ) -> Result<u64, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        let changed = self
            .store
            .conn
            .execute(
                &format!("UPDATE in_flight SET state = 'delivered', delivered_at = ?3, acked_at = NULL, \
                 failed_at = NULL, error_code = NULL, error_reason = NULL, \
                 error_details_json = NULL \
                 WHERE message_id = ?1 AND state = 'injecting' \
                 AND (COALESCE(in_flight.error_code, '') = 'delivery_waiting' \
                      OR NOT EXISTS (SELECT 1 FROM messages m WHERE m.message_id = ?1 \
                                     AND ({AGENT_DEADLINE}) <= ?3)) \
                 AND (recipient_session = ?2 OR (?4 IS NOT NULL AND recipient_agent_id = ?4))"),
                params![message.0.clone(), recipient.0.clone(), now(), agent_id],
            )
            .await
            .map_err(store_err)?;
        if changed > 0 && self.store.has_split_authority() {
            // The outbox retires the exact durable obligation and records its
            // receipt in one commit, including during replay after interruption.
            super::thread_history::flush(self.store).await;
        }
        Ok(changed)
    }

    /// Mark the exact messages rendered by one authenticated human session as delivered.
    ///
    /// Human browser reads do not cross a harness injection boundary, so their eligible states are
    /// `pending` and `notified` rather than `injecting`. The session predicate is the authority
    /// boundary and the JSON id set keeps the whole visible page in one daemon-owned statement.
    pub async fn mark_human_read_delivered(
        &self,
        recipient_session: &str,
        message_ids: &[MessageId],
        delivered_at: i64,
    ) -> Result<u64, NexusError> {
        let session = recipient_session.trim();
        if session.is_empty() {
            return Ok(0);
        }
        let ids = message_ids
            .iter()
            .map(|message| message.0.trim())
            .filter(|message| !message.is_empty())
            .collect::<HashSet<_>>();
        if ids.is_empty() {
            return Ok(0);
        }
        let ids_json = serde_json::to_string(&ids).map_err(store_msg)?;
        let changed = self.store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'delivered', \
                 delivered_at = COALESCE(delivered_at, ?3) \
                 WHERE recipient_session = ?1 \
                   AND message_id IN (SELECT value FROM json_each(?2)) \
                   AND state IN ('pending', 'notified')",
                params![session, ids_json, delivered_at],
            )
            .await
            .map_err(store_err)?;
        if changed > 0 {
            super::thread_history::flush(self.store).await;
        }
        Ok(changed)
    }

    /// Dead-letter one row to the terminal `error` state: a turn whose harness completion never
    /// arrived. Mirrors [`mark_delivered`](Self::mark_delivered) but sets `state = 'error'` and
    /// leaves `delivered_at`/`acked_at` untouched (NULL). The `error` row is never re-drained (it is
    /// outside the `pending`/`notified` drain set) and never counted as delivered — so a lost
    /// completion is neither falsely-delivered nor storm-re-injected on every future bell.
    pub async fn mark_delivery_failed(
        &self,
        message: &MessageId,
        recipient: &SessionId,
    ) -> Result<u64, NexusError> {
        self.mark_delivery_failed_with_reason(message, recipient, "turn completion timeout")
            .await
    }

    /// Dead-letter one row with an operator-visible reason.
    pub async fn mark_delivery_failed_with_reason(
        &self,
        message: &MessageId,
        recipient: &SessionId,
        reason: &str,
    ) -> Result<u64, NexusError> {
        self.mark_delivery_error(
            message,
            recipient,
            COMPLETION_TIMEOUT_ERROR_CODE,
            reason,
            None,
        )
        .await
    }

    /// Record a terminal machine-readable delivery failure.
    ///
    /// `pending` is accepted so a known dead or unreachable target can be recorded without
    /// inventing an external attempt. `notified` and `injecting` cover wake and provider failures.
    /// Terminal/delivered rows are immutable until an explicit dead-letter requeue.
    pub async fn mark_delivery_error(
        &self,
        message: &MessageId,
        recipient: &SessionId,
        code: &str,
        reason: &str,
        details_json: Option<&str>,
    ) -> Result<u64, NexusError> {
        if code == DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE {
            self.audit_unknown(message, recipient, reason).await?;
        }
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        let failed_at = now();
        let changed = self
            .store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'error', failed_at = ?3, error_code = ?4, \
                 error_reason = ?5, error_details_json = ?6, delivered_at = NULL, acked_at = NULL \
                 WHERE message_id = ?1 AND state IN ('pending','notified','injecting') \
                 AND (recipient_session = ?2 OR (?7 IS NOT NULL AND recipient_agent_id = ?7))",
                params![
                    message.0.clone(),
                    recipient.0.clone(),
                    failed_at,
                    code,
                    reason,
                    details_json,
                    agent_id.clone()
                ],
            )
            .await
            .map_err(store_err)?;
        if changed > 0 && self.store.has_split_authority() {
            let obligation_state = if code == DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE {
                "unknown"
            } else {
                "error"
            };
            let error_json = bounded_delivery_error_json(code, reason);
            DeliveryObligations::new(self.store)
                .record_delivery_error_for_runtime(
                    &message.0,
                    &recipient.0,
                    agent_id.as_deref(),
                    obligation_state,
                    error_json.as_deref(),
                    failed_at,
                )
                .await?;
        }
        Ok(changed)
    }

    async fn audit_unknown(
        &self,
        message: &MessageId,
        recipient: &SessionId,
        reason: &str,
    ) -> Result<(), NexusError> {
        let harness = AgentRuntimes::new(self.store)
            .find_by_runtime_id(&recipient.0)
            .await?
            .map(|row| row.harness);
        let harness = match harness {
            Some(harness) => harness,
            None => Sessions::new(self.store)
                .find_by_session_id(recipient)
                .await?
                .and_then(|row| row.agent)
                .unwrap_or_else(|| "unknown".into()),
        };
        crate::repos::daemon_state::record_delivery_unknown(
            self.store,
            &message.0,
            &recipient.0,
            &harness,
            reason,
        )
        .await
    }

    async fn agent_id_for_runtime(
        &self,
        recipient: &SessionId,
    ) -> Result<Option<String>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id FROM session_bindings WHERE active_session_id = ?1 LIMIT 1",
                params![recipient.0.clone()],
            )
            .await
            .map_err(store_err)?;
        if let Some(row) = rows.next().await.map_err(store_err)? {
            return Ok(Some(row.get(0).map_err(store_err)?));
        }
        drop(rows);
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id FROM agent_runtimes WHERE runtime_id = ?1 LIMIT 1",
                params![recipient.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(row.get(0).map_err(store_err)?))
    }

    async fn runtime_is_superseded(
        &self,
        recipient: &SessionId,
        agent_id: Option<&str>,
    ) -> Result<bool, NexusError> {
        let Some(agent_id) = agent_id else {
            return Ok(false);
        };
        if let Some(binding) = crate::repos::SessionBindings::new(self.store)
            .get(agent_id)
            .await?
        {
            return Ok(binding.status == crate::repos::SessionBindingStatus::Archived
                || binding
                    .active_session_id
                    .as_deref()
                    .is_some_and(|sid| sid != recipient.0));
        }
        Ok(AgentRuntimes::new(self.store)
            .active_for_agent(agent_id)
            .await?
            .is_some_and(|runtime| runtime.runtime_id != recipient.0))
    }

    /// Rebind pending/notified volatile `in_flight` rows for `agent_id` onto a newly attached session.
    pub async fn rebind_pending_for_agent(
        &self,
        agent_id: &str,
        session: &SessionId,
    ) -> Result<u64, NexusError> {
        self.store
            .conn
            .execute(
                "UPDATE in_flight SET recipient_session = ?2
                 WHERE recipient_agent_id = ?1
                   AND state IN ('pending', 'notified')",
                params![agent_id, session.0.clone()],
            )
            .await
            .map_err(store_err)
    }

    /// Dead-letter volatile `in_flight` rows for an archived agent identity.
    pub async fn mark_archived_for_agent(
        &self,
        agent_id: &str,
        now_ms: i64,
    ) -> Result<u64, NexusError> {
        self.store
            .conn
            .execute(
                "UPDATE in_flight
                 SET state = 'error',
                     failed_at = ?2,
                     error_code = 'recipient_archived',
                     error_reason = 'recipient identity is archived'
                 WHERE recipient_agent_id = ?1
                   AND state IN ('pending', 'notified', 'injecting')",
                params![agent_id, now_ms],
            )
            .await
            .map_err(store_err)
    }

    /// Snapshot unsettled volatile `in_flight` rows for an agent/runtime about to be purged
    /// so the caller can project `delivery.settled` (`errorCode = "recipient_purged"`) after
    /// the purge commits, even on single-store daemons without `delivery_obligations`.
    pub async fn unsettled_for_purge(
        &self,
        session: &SessionId,
        agent_id: Option<&str>,
    ) -> Result<Vec<crate::repos::PurgedDeliveryObligation>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT in_flight_id, message_id, recipient_session, recipient_agent_id, attempt_count
                 FROM in_flight
                 WHERE state IN ('pending', 'notified', 'injecting')
                   AND (recipient_session = ?1
                     OR (?2 IS NOT NULL AND recipient_agent_id = ?2))
                 ORDER BY rowid",
                params![session.0.as_str(), agent_id],
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            let in_flight_id: String = get_text(&row, 0)?;
            let message_id: String = match get_opt_text(&row, 1)? {
                Some(id) if !id.is_empty() => id,
                _ => continue,
            };
            let recipient_session = get_opt_text(&row, 2)?;
            let recipient_agent_id = get_opt_text(&row, 3)?
                .or_else(|| agent_id.map(str::to_owned))
                .or_else(|| recipient_session.clone())
                .unwrap_or_else(|| session.0.clone());
            let attempt = get_opt_int(&row, 4)?.unwrap_or(0);
            out.push(crate::repos::PurgedDeliveryObligation {
                in_flight_id: Some(in_flight_id),
                message_id,
                recipient_agent_id,
                recipient_runtime_id: recipient_session,
                attempt,
            });
        }
        Ok(out)
    }

    /// Build the terminal Gateway delivery fact for one already-settled recipient row.
    ///
    /// `in_flight_id` plus the completed attempt number and terminal state form the stable
    /// idempotency key. Re-reading the same effect after reclaim therefore cannot duplicate the
    /// Gateway row, while an explicit operator requeue creates a new attempt revision.
    pub async fn gateway_delivery_effect(
        &self,
        message: &MessageId,
        recipient: &SessionId,
    ) -> Result<Option<GatewayProjectionEffect>, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT in_flight_id, message_id, recipient_session, recipient_agent_id, state, \
                 attempt_count, delivered_at, acked_at, failed_at, error_code, error_reason, \
                 error_details_json FROM in_flight WHERE message_id = ?1 \
                 AND (recipient_session = ?2 OR (?3 IS NOT NULL AND recipient_agent_id = ?3)) \
                 AND state IN ('delivered','acked','error') \
                 ORDER BY rowid DESC LIMIT 1",
                params![message.0.clone(), recipient.0.clone(), agent_id],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        Ok(Some(delivery_effect_from_row(&row)?))
    }

    /// Build all terminal facts for a recipient after a bulk lifecycle settlement.
    pub async fn gateway_delivery_effects_for_recipient(
        &self,
        recipient: &SessionId,
    ) -> Result<Vec<GatewayProjectionEffect>, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT in_flight_id, message_id, recipient_session, recipient_agent_id, state, \
                 attempt_count, delivered_at, acked_at, failed_at, error_code, error_reason, \
                 error_details_json FROM in_flight WHERE (recipient_session = ?1 OR \
                 (?2 IS NOT NULL AND recipient_agent_id = ?2)) \
                 AND state IN ('delivered','acked','error') \
                 ORDER BY rowid",
                params![recipient.0.clone(), agent_id],
            )
            .await
            .map_err(store_err)?;
        let mut effects = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            effects.push(delivery_effect_from_row(&row)?);
        }
        Ok(effects)
    }

    /// Read committed terminal facts by exact mutation identity, including recipients that have
    /// no registered runtime. This does not synthesize ACKs or alter settlement/requeue state.
    pub async fn gateway_delivery_effects_for_ids(
        &self,
        in_flight_ids: &[String],
    ) -> Result<Vec<GatewayProjectionEffect>, NexusError> {
        let mut effects = Vec::new();
        for ids in in_flight_ids.chunks(MAX_DLQ_LIMIT as usize) {
            let ids_json =
                serde_json::to_string(ids).map_err(|error| NexusError::Store(error.to_string()))?;
            let mut rows = self.store.conn.query(
                "SELECT in_flight_id, message_id, recipient_session, recipient_agent_id, state, \
                 attempt_count, delivered_at, acked_at, failed_at, error_code, error_reason, \
                 error_details_json FROM in_flight WHERE in_flight_id IN \
                 (SELECT value FROM json_each(?1)) \
                 AND state IN ('delivered','acked','error') \
                 ORDER BY rowid",
                params![ids_json],
            ).await.map_err(store_err)?;
            while let Some(row) = rows.next().await.map_err(store_err)? {
                effects.push(delivery_effect_from_row(&row)?);
            }
        }
        Ok(effects)
    }

    /// Drop ONLY the exact projected recipient `in_flight` row matching `effect` (`inFlightId`,
    /// `messageId`, `attempt`, and terminal `state`), then delete the parent `messages` row only
    /// when zero `in_flight` rows remain for that message.
    ///
    /// Scoped cleanup prevents one recipient's projection on a shared thread/topic broadcast from
    /// erasing a sibling recipient's unprojected terminal row, and the exact attempt/state guard
    /// prevents discarding a concurrently requeued retry.
    pub async fn discard_projected_delivery_effect(
        &self,
        effect: &GatewayProjectionEffect,
    ) -> Result<bool, NexusError> {
        if !self.store.has_split_authority()
            || effect.kind != GatewayProjectionKind::DeliverySettled
        {
            return Ok(false);
        }
        let Some(in_flight_id) = effect.payload.get("inFlightId").and_then(|v| v.as_str()) else {
            return Ok(false);
        };
        let Some(message_id) = effect.payload.get("messageId").and_then(|v| v.as_str()) else {
            return Ok(false);
        };
        let Some(attempt) = effect.payload.get("attempt").and_then(|v| v.as_i64()) else {
            return Ok(false);
        };
        let Some(projected_state) = effect.payload.get("state").and_then(|v| v.as_str()) else {
            return Ok(false);
        };
        if !matches!(projected_state, "delivered" | "acked" | "error" | "unknown") {
            return Ok(false);
        }

        let txn = self
            .store
            .begin_write_txn("discard_projected_delivery_row")
            .await?;
        let result = async {
            // Hold the queue while durable history, delivery proof, or quarantined evidence is outstanding.
            let mut held = txn.query(
                "SELECT 1 FROM history_outbox WHERE message_id=?1
                 UNION ALL SELECT 1 FROM history_outbox_quarantine WHERE message_id=?1
                 UNION ALL SELECT 1 FROM messages WHERE message_id=?1 AND kind='dm' AND ?2=0
                 LIMIT 1",
                params![message_id, i64::from(self.store.delivery_retention().dm_cleanup_on_delivery)],
            ).await?;
            if held.next().await.map_err(store_err)?.is_some() {
                return Ok(false);
            }
            drop(held);
            let changed = if projected_state == "unknown" {
                txn.execute(
                    "DELETE FROM in_flight \
                     WHERE in_flight_id = ?1 \
                       AND message_id = ?2 \
                       AND attempt_count = ?3 \
                       AND state = 'error' \
                       AND error_code = ?4",
                    params![
                        in_flight_id,
                        message_id,
                        attempt,
                        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
                    ],
                )
                .await?
            } else {
                txn.execute(
                    "DELETE FROM in_flight \
                     WHERE in_flight_id = ?1 \
                       AND message_id = ?2 \
                       AND attempt_count = ?3 \
                       AND state = ?4 \
                       AND state IN ('delivered','acked','error') \
                       AND (?4 != 'error' OR error_code IS NOT ?5)",
                    params![
                        in_flight_id,
                        message_id,
                        attempt,
                        projected_state,
                        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
                    ],
                )
                .await?
            };
            if changed == 0 {
                return Ok(false);
            }
            txn.execute(
                "INSERT OR IGNORE INTO settled_message_hook_metadata \
                   (message_id, metadata_json, settled_at, merged_at) \
                 SELECT message_id, COALESCE(metadata_json, '{}'), ?2, NULL \
                 FROM messages WHERE message_id = ?1 \
                   AND NOT EXISTS (SELECT 1 FROM in_flight WHERE message_id = ?1)",
                params![message_id, now()],
            )
            .await?;
            txn.execute(
                "DELETE FROM messages WHERE message_id = ?1 \
                 AND NOT EXISTS (SELECT 1 FROM in_flight WHERE message_id = ?1)",
                params![message_id],
            )
            .await?;
            Ok(true)
        }
        .await;
        match result {
            Ok(discarded) => {
                txn.commit().await?;
                Ok(discarded)
            }
            Err(error) => {
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Drop the boot-scoped rich message and recipient attempt rows once every recipient is
    /// terminal and the caller has copied the settlement into the Gateway projection backlog.
    /// Legacy single-store callers retain their historical rows for compatibility.
    pub async fn discard_settled_message_if_complete(
        &self,
        message: &MessageId,
    ) -> Result<bool, NexusError> {
        if !self.store.has_split_authority() {
            return Ok(false);
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT COUNT(*), \
                   SUM(CASE WHEN state IN ('delivered','acked','error') THEN 0 ELSE 1 END) \
                 FROM in_flight WHERE message_id = ?1",
                params![message.0.clone()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(false);
        };
        let total = get_opt_int(&row, 0)?.unwrap_or_default();
        let unsettled = get_opt_int(&row, 1)?.unwrap_or_default();
        drop(rows);
        if total == 0 || unsettled != 0 {
            return Ok(false);
        }

        let txn = self
            .store
            .begin_write_txn("discard_settled_message")
            .await?;
        let result = async {
            // Hold the queue while durable history, delivery proof, or quarantined evidence is outstanding.
            let mut held = txn.query(
                "SELECT 1 FROM history_outbox WHERE message_id=?1
                 UNION ALL SELECT 1 FROM history_outbox_quarantine WHERE message_id=?1
                 UNION ALL SELECT 1 FROM messages WHERE message_id=?1 AND kind='dm' AND ?2=0
                 LIMIT 1",
                params![message.0.as_str(), i64::from(self.store.delivery_retention().dm_cleanup_on_delivery)],
            ).await?;
            if held.next().await.map_err(store_err)?.is_some() {
                return Ok(false);
            }
            drop(held);
            let changed = txn
                .execute(
                    "DELETE FROM in_flight WHERE message_id = ?1 \
                     AND NOT EXISTS (SELECT 1 FROM in_flight pending \
                       WHERE pending.message_id = ?1 \
                         AND pending.state NOT IN ('delivered','acked','error'))",
                    params![message.0.clone()],
                )
                .await?;
            if changed == 0 {
                return Ok(false);
            }
            txn.execute(
                "INSERT OR IGNORE INTO settled_message_hook_metadata \
                   (message_id, metadata_json, settled_at, merged_at) \
                 SELECT message_id, COALESCE(metadata_json, '{}'), ?2, NULL \
                 FROM messages WHERE message_id = ?1 \
                   AND NOT EXISTS (SELECT 1 FROM in_flight WHERE message_id = ?1)",
                params![message.0.clone(), now()],
            )
            .await?;
            txn.execute(
                "DELETE FROM messages WHERE message_id = ?1 \
                 AND NOT EXISTS (SELECT 1 FROM in_flight WHERE message_id = ?1)",
                params![message.0.clone()],
            )
            .await?;
            Ok(true)
        }
        .await;
        match result {
            Ok(discarded) => {
                txn.commit().await?;
                Ok(discarded)
            }
            Err(error) => {
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Settle every still-eligible row for one runtime when the daemon cannot establish a
    /// delivery transport. This is the cold-target counterpart to per-message injection errors:
    /// the target failure is durable and the rows are no longer boot- or bell-retryable.
    ///
    /// Captures the exact mutated `(message_id, agent_id, runtime_id, attempt_count)` rows
    /// atomically via `UPDATE ... RETURNING` inside the transport write transaction and retires
    /// only those proven pending obligations before commit so concurrent `pending -> injecting`
    /// transitions, newly admitted messages, and newer retry attempts are never mis-settled.
    pub async fn mark_recipient_pending_error(
        &self,
        recipient: &SessionId,
        code: &str,
        reason: &str,
        details_json: Option<&str>,
    ) -> Result<u64, NexusError> {
        self.mark_recipient_pending_error_returning_messages(recipient, code, reason, details_json)
            .await
            .map(|ids| ids.len() as u64)
    }

    /// Settle every pending/notified row for `recipient` as terminal error and return the exact
    /// settled [`MessageId`]s so callers can notify local senders before projection discard.
    pub async fn mark_recipient_pending_error_returning_messages(
        &self,
        recipient: &SessionId,
        code: &str,
        reason: &str,
        details_json: Option<&str>,
    ) -> Result<Vec<MessageId>, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        let txn = self
            .store
            .begin_write_txn("mark_recipient_pending_error")
            .await?;
        let result = async {
            let mut rows = txn
                .query(
                    "UPDATE in_flight SET state = 'error', failed_at = ?2, error_code = ?3, \
                     error_reason = ?4, error_details_json = ?5, delivered_at = NULL, acked_at = NULL \
                     WHERE state IN ('pending','notified') AND (recipient_session = ?1 \
                     OR (?6 IS NOT NULL AND recipient_agent_id = ?6)) \
                     RETURNING message_id, recipient_agent_id, recipient_session, attempt_count",
                    params![
                        recipient.0.clone(),
                        now(),
                        code,
                        reason,
                        details_json,
                        agent_id
                    ],
                )
                .await?;
            let mut settled = Vec::new();
            while let Some(row) = rows.next().await.map_err(store_err)? {
                settled.push((
                    get_text(&row, 0)?,
                    get_opt_text(&row, 1)?,
                    get_opt_text(&row, 2)?,
                    get_opt_int(&row, 3)?.unwrap_or(0),
                ));
            }
            drop(rows);
            Ok(settled)
        }
        .await;
        match result {
            Ok(settled) => {
                if !settled.is_empty() && self.store.has_split_authority() {
                    if let Err(error) = DeliveryObligations::new(self.store)
                        .settle_pending_recipients(&settled)
                        .await
                    {
                        txn.rollback(&error).await?;
                        return Err(error);
                    }
                }
                txn.commit().await?;
                Ok(settled
                    .into_iter()
                    .map(|(message_id, _, _, _)| MessageId(message_id))
                    .collect())
            }
            Err(error) => {
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Fail closed every attempt currently owned by a harness runtime that has exited.
    ///
    /// Once a row is `injecting`, Nexus cannot prove whether the external harness consumed the
    /// prompt before its process died. Runtime-death recovery therefore records an ambiguous
    /// terminal outcome and never makes the row automatically eligible again.
    pub async fn mark_recipient_injecting_outcome_unknown(
        &self,
        recipient: &SessionId,
        reason: &str,
    ) -> Result<u64, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT message_id FROM in_flight WHERE state = 'injecting' AND
                 (recipient_session = ?1 OR (?2 IS NOT NULL AND recipient_agent_id = ?2))",
                params![recipient.0.clone(), agent_id],
            )
            .await
            .map_err(store_err)?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            ids.push(MessageId(get_text(&row, 0)?));
        }
        drop(rows);
        let mut changed = 0;
        for id in ids {
            changed += self
                .mark_delivery_error(
                    &id,
                    recipient,
                    DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE,
                    reason,
                    Some(r#"{"source":"harness_exit"}"#),
                )
                .await?;
        }
        Ok(changed)
    }

    /// Per-message ack (DM split-ack): move one delivered row to `acked` and return affected rows.
    pub async fn ack(&self, message: &MessageId, recipient: &SessionId) -> Result<u64, NexusError> {
        let agent_id = self.agent_id_for_runtime(recipient).await?;
        self.store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'acked', acked_at = ?3 \
                 WHERE message_id = ?1 AND state = 'delivered' \
                 AND (recipient_session = ?2 OR (?4 IS NOT NULL AND recipient_agent_id = ?4))",
                params![message.0.clone(), recipient.0.clone(), now(), agent_id],
            )
            .await
            .map_err(store_err)
    }

    /// Bulk ack (thread split-ack): move many rows to `acked` for one recipient.
    pub async fn ack_many(
        &self,
        messages: &[MessageId],
        recipient: &SessionId,
    ) -> Result<u64, NexusError> {
        let mut affected = 0;
        for m in messages {
            affected += self.ack(m, recipient).await?;
        }
        Ok(affected)
    }

    /// Convert every attempt left `injecting` across daemon restart into an ambiguous terminal
    /// error. The operation is idempotent and never makes a row eligible for automatic delivery.
    pub async fn recover_stale_injecting(&self) -> Result<DeadLetterMutation, NexusError> {
        let mut recovered = Vec::new();
        loop {
            // Probe before opening a write transaction so the common no-op boot path never
            // acquires the daemon's serialized writer gate.
            let candidates = self.stale_injecting_candidates().await?;
            if candidates.is_empty() {
                break;
            }
            let txn = self
                .store
                .begin_write_txn("inbox_recover_injecting")
                .await?;
            let failed_at = now();
            let candidates_json = serde_json::to_string(&candidates)
                .map_err(|error| NexusError::Store(error.to_string()))?;
            let result = async {
                let mut rows = txn
                    .query(
                        "UPDATE in_flight SET state = 'error', failed_at = ?2, \
                         error_code = ?3, error_reason = ?4, error_details_json = ?5, \
                         delivered_at = NULL, acked_at = NULL \
                         WHERE state = 'injecting' AND in_flight_id IN ( \
                           SELECT value FROM json_each(?1) \
                         ) RETURNING in_flight_id, message_id, recipient_session",
                        params![
                            candidates_json,
                            failed_at,
                            DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE,
                            "delivery outcome unknown after restart",
                            "{\"source\":\"daemon_restart\"}"
                        ],
                    )
                    .await?;
                let mut updated = Vec::new();
                while let Some(row) = rows.next().await.map_err(store_err)? {
                    updated.push((
                        get_text(&row, 0)?,
                        MessageId(get_text(&row, 1)?),
                        SessionId(get_opt_text(&row, 2)?.unwrap_or_else(|| "unknown".into())),
                    ));
                }
                Ok(updated)
            }
            .await;
            match result {
                Ok(updated) => {
                    txn.commit().await?;
                    for (id, message, session) in updated {
                        self.audit_unknown(
                            &message,
                            &session,
                            "delivery outcome unknown after restart",
                        )
                        .await?;
                        recovered.push(id);
                    }
                }
                Err(error) => {
                    txn.rollback(&error).await?;
                    return Err(error);
                }
            }
        }
        Ok(DeadLetterMutation {
            count: recovered.len() as u64,
            in_flight_ids: recovered,
        })
    }

    /// Read-path probe for [`Self::recover_stale_injecting`], kept outside its write transaction
    /// so a no-op boot recovery does not acquire the embedded writer gate.
    async fn stale_injecting_candidates(&self) -> Result<Vec<String>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT in_flight_id FROM in_flight WHERE state = 'injecting' \
                 ORDER BY in_flight_id LIMIT ?1",
                params![i64::from(MAX_DLQ_LIMIT)],
            )
            .await
            .map_err(store_err)?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            candidates.push(get_text(&row, 0)?);
        }
        Ok(candidates)
    }

    /// Distinct recipient sessions that still have an undrained (`pending`/`notified`) row. Used on
    /// daemon boot to re-spawn exactly the agents with leftover mail (spec §6.5).
    ///
    /// Stable-agent rows with a concrete `recipient_session` remain revive candidates even after the
    /// matching runtime was stopped/offlined by liveness convergence. Rows addressed only by stable
    /// id still require an active runtime because there is no concrete session id to respawn.
    pub async fn recipients_with_pending(&self) -> Result<Vec<SessionId>, NexusError> {
        self.recipients_with_pending_cutoff(None).await
    }

    /// Distinct recipients whose undrained message predates a daemon boot cutoff.
    ///
    /// Boot recovery is spawned asynchronously after the composition root returns. Without this
    /// boundary, a newly posted message can enter the queue before recovery takes its snapshot and
    /// be mistaken for pre-boot backlog, racing the normal live delivery/consumer path. The strict
    /// comparison deliberately excludes messages stamped in the same millisecond as boot start.
    pub async fn recipients_with_pending_before(
        &self,
        created_before: i64,
    ) -> Result<Vec<SessionId>, NexusError> {
        self.recipients_with_pending_cutoff(Some(created_before))
            .await
    }

    async fn recipients_with_pending_cutoff(
        &self,
        created_before: Option<i64>,
    ) -> Result<Vec<SessionId>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT DISTINCT f.recipient_session, f.recipient_agent_id FROM in_flight f \
                 WHERE f.state IN ('pending','notified') \
                   AND (?1 IS NULL OR EXISTS (SELECT 1 FROM messages m \
                     WHERE m.message_id = f.message_id AND m.created_at < ?1)) \
                 ORDER BY f.recipient_session, f.recipient_agent_id",
                params![created_before],
            )
            .await
            .map_err(store_err)?;
        let mut targets = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            targets.push((get_opt_text(&row, 0)?, get_opt_text(&row, 1)?));
        }
        drop(rows);

        let sessions = Sessions::new(self.store);
        let runtimes = AgentRuntimes::new(self.store);
        let mut out = HashSet::new();
        for (recipient_session, recipient_agent_id) in targets {
            if let Some(agent_id) = recipient_agent_id.as_deref() {
                if let Some(runtime) = runtimes.active_for_agent(agent_id).await? {
                    out.insert(runtime.runtime_id);
                    continue;
                }
            }
            let Some(session_id) = recipient_session.as_deref() else {
                continue;
            };
            let live = sessions
                .find_by_session_id(&SessionId(session_id.to_string()))
                .await?;
            let runtime_matches = match recipient_agent_id.as_deref() {
                Some(agent_id) => runtimes
                    .find_by_runtime_id(session_id)
                    .await?
                    .is_some_and(|runtime| runtime.agent_id == agent_id),
                None => false,
            };
            if recipient_agent_id.is_none()
                || live
                    .as_ref()
                    .is_some_and(|row| row.presence.as_deref().unwrap_or("offline") != "offline")
                || runtime_matches
            {
                out.insert(session_id.to_string());
            }
        }
        let mut out = out.into_iter().map(SessionId).collect::<Vec<_>>();
        out.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(out)
    }

    /// Delete undrained rows whose recipient has no remaining live delivery path.
    ///
    /// This is a maintenance reaper for post-incident backlog cleanup: it only removes
    /// `pending`/`notified` rows when the concrete `recipient_session` row no longer EXISTS
    /// (`admin delete`d fossil) and the stable `recipient_agent_id` has no active runtime.
    ///
    /// Offline/stale-heartbeat sessions are deliberately NOT reaped: pending rows are durable
    /// mail, and an existing session — however quiet — can still be revived or reconnect. An
    /// earlier offline+stale-heartbeat clause here deleted freshly-registered consumers' pending
    /// rows (no heartbeat yet = "stale") the moment the boot respawn pass ran; any policy for
    /// aging out stale-but-existing recipients needs an explicit operator surface (B9/B18), not
    /// a silent boot reap.
    pub async fn reap_undeliverable_for_dead_recipients(&self) -> Result<u64, NexusError> {
        let dead = self.undeliverable_candidates(None).await?;
        self.delete_candidates(&dead).await
    }

    /// Preserve, rather than delete, queued mail whose target no longer has any delivery path.
    /// This is the boot-time policy: the sender/operator can inspect the terminal failure in DLQ.
    pub async fn dead_letter_undeliverable_for_dead_recipients(&self) -> Result<u64, NexusError> {
        self.dead_letter_undeliverable_for_dead_recipients_cutoff(None)
            .await
    }

    /// Apply boot-time dead-letter settlement only to messages older than the captured boot start.
    pub async fn dead_letter_undeliverable_for_dead_recipients_before(
        &self,
        created_before: i64,
    ) -> Result<u64, NexusError> {
        self.dead_letter_undeliverable_for_dead_recipients_cutoff(Some(created_before))
            .await
    }

    /// Apply boot-time dead-letter settlement only to messages older than the captured boot start,
    /// returning each settled row's `in_flight_id`, `message_id`, and `recipient_session`.
    pub async fn dead_letter_undeliverable_for_dead_recipients_before_with_rows(
        &self,
        created_before: Option<i64>,
    ) -> Result<Vec<BootDeadLetteredRow>, NexusError> {
        self.dead_letter_undeliverable_for_dead_recipients_cutoff_with_rows(created_before)
            .await
    }

    async fn dead_letter_undeliverable_for_dead_recipients_cutoff(
        &self,
        created_before: Option<i64>,
    ) -> Result<u64, NexusError> {
        self.dead_letter_undeliverable_for_dead_recipients_cutoff_with_rows(created_before)
            .await
            .map(|rows| rows.len() as u64)
    }

    async fn dead_letter_undeliverable_for_dead_recipients_cutoff_with_rows(
        &self,
        created_before: Option<i64>,
    ) -> Result<Vec<BootDeadLetteredRow>, NexusError> {
        let dead = self.undeliverable_candidates(created_before).await?;
        if dead.is_empty() {
            return Ok(Vec::new());
        }
        let dead_json = serde_json::to_string(&dead).map_err(store_msg)?;
        let txn = self
            .store
            .begin_write_txn("dead_letter_undeliverable_boot")
            .await?;
        let result = async {
            let mut rows = txn
                .query(
                    "UPDATE in_flight SET state = 'error', failed_at = ?1, error_code = ?2, \
                     error_reason = ?3, error_details_json = ?4, delivered_at = NULL, acked_at = NULL \
                     WHERE state IN ('pending','notified') AND in_flight_id IN ( \
                       SELECT value FROM json_each(?5)) \
                     RETURNING in_flight_id, message_id, recipient_agent_id, recipient_session, attempt_count",
                    params![
                        now(),
                        TARGET_DEAD_ERROR_CODE,
                        "target no longer has a delivery runtime",
                        "{\"source\":\"boot_reconcile\"}",
                        dead_json
                    ],
                )
                .await?;
            let mut settled_obligations = Vec::new();
            let mut out = Vec::new();
            while let Some(row) = rows.next().await.map_err(store_err)? {
                let in_flight_id = get_text(&row, 0)?;
                let message_id = get_text(&row, 1)?;
                let recipient_agent_id = get_opt_text(&row, 2)?;
                let recipient_session = get_opt_text(&row, 3)?;
                let attempt_count = get_opt_int(&row, 4)?.unwrap_or(0);
                settled_obligations.push((
                    message_id.clone(),
                    recipient_agent_id,
                    recipient_session.clone(),
                    attempt_count,
                ));
                out.push(BootDeadLetteredRow {
                    in_flight_id,
                    message_id: MessageId(message_id),
                    recipient_session: recipient_session.map(SessionId),
                });
            }
            drop(rows);
            Ok((out, settled_obligations))
        }
        .await;
        match result {
            Ok((out, settled_obligations)) => {
                if !settled_obligations.is_empty() && self.store.has_split_authority() {
                    if let Err(error) = DeliveryObligations::new(self.store)
                        .settle_pending_recipients(&settled_obligations)
                        .await
                    {
                        txn.rollback(&error).await?;
                        return Err(error);
                    }
                }
                txn.commit().await?;
                Ok(out)
            }
            Err(error) => {
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    async fn undeliverable_candidates(
        &self,
        created_before: Option<i64>,
    ) -> Result<Vec<String>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT f.in_flight_id, f.recipient_session, f.recipient_agent_id \
                 FROM in_flight f WHERE f.state IN ('pending','notified') \
                   AND (?1 IS NULL OR EXISTS (SELECT 1 FROM messages m \
                     WHERE m.message_id = f.message_id AND m.created_at < ?1))",
                params![created_before],
            )
            .await
            .map_err(store_err)?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            candidates.push((
                get_text(&row, 0)?,
                get_opt_text(&row, 1)?,
                get_opt_text(&row, 2)?,
            ));
        }
        drop(rows);

        let sessions = Sessions::new(self.store);
        let runtimes = AgentRuntimes::new(self.store);
        let mut dead = Vec::new();
        for (in_flight_id, recipient_session, recipient_agent_id) in candidates {
            let live_session = match recipient_session.as_deref() {
                Some(session_id) => sessions
                    .find_by_session_id(&SessionId(session_id.to_string()))
                    .await?
                    .is_some(),
                None => false,
            };
            let active_runtime = match recipient_agent_id.as_deref() {
                Some(agent_id) => runtimes.active_for_agent(agent_id).await?.is_some(),
                None => false,
            };
            if !live_session && !active_runtime {
                // Runtime absence is not a durable identity death. A reconstructed external
                // recipient may have no capsule at all; retain its edge for adoption or TTL.
                if let Some(agent_id) = recipient_agent_id.as_deref() {
                    let agents = crate::repos::Agents::new(self.store);
                    if agents.find_by_id(agent_id).await?.is_some()
                        && agents.lifecycle_for_id(agent_id).await?.0.as_deref() != Some("dead")
                    {
                        continue;
                    }
                }
                dead.push(in_flight_id);
            }
        }
        Ok(dead)
    }

    async fn delete_candidates(&self, candidates: &[String]) -> Result<u64, NexusError> {
        if candidates.is_empty() {
            return Ok(0);
        }
        let candidates_json = serde_json::to_string(candidates).map_err(store_msg)?;
        self.store
            .conn
            .execute(
                "DELETE FROM in_flight WHERE state IN ('pending','notified') \
                 AND in_flight_id IN (SELECT value FROM json_each(?1))",
                params![candidates_json],
            )
            .await
            .map_err(store_err)
    }

    /// Dead-letter old pending/notified deliveries and expired in-flight agent envelopes.
    ///
    /// `in_flight` rows do not carry their own creation timestamp; the durable message timestamp is
    /// the creation clock already shown by the DLQ surface.
    ///
    /// The expiry probe runs on the plain read path BEFORE any write transaction is opened. With
    /// no expired rows (the common case, every sweep tick), acquiring the serialized daemon writer
    /// would add needless contention. Only when expired
    /// ids exist does a write transaction open; its UPDATEs re-check state and deadline
    /// so rows requeued or settled after the probe are skipped, and the
    /// returned mutation counts only rows actually dead-lettered.
    /// In split storage, the exact updated recipient obligations are retired atomically before
    /// the volatile transaction commits. A durable failure rolls the staged errors back; once
    /// durable settlement succeeds, restart cannot resurrect expired mail even if the volatile
    /// commit is lost. This is the same durable-first boundary as pull ACK settlement.
    pub async fn dead_letter_expired_deliveries(
        &self,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<DeadLetterMutation, NexusError> {
        let cutoff = now_ms.saturating_sub(ttl_ms.max(0));
        let clock = if self.store.has_split_authority() {
            "coalesce(in_flight.bus_requeued_at,m.created_at)"
        } else {
            "m.created_at"
        };
        let mut dead_lettered = Vec::new();
        loop {
            let candidates = self.expired_delivery_candidates(cutoff, now_ms).await?;
            if candidates.is_empty() {
                break;
            }
            let txn = self.store.begin_write_txn("inbox_delivery_timeout").await?;
            let candidates_json = serde_json::to_string(&candidates)
                .map_err(|error| NexusError::Store(error.to_string()))?;
            let result = async {
                let mut rows = txn
                    .query(
                        &format!("UPDATE in_flight SET state = 'error', failed_at = ?3, \
                         error_code = ?2, error_reason = ?2, error_details_json = NULL, \
                         delivered_at = NULL, acked_at = NULL \
                         WHERE state IN ('pending','notified','injecting') \
                           AND COALESCE(error_code, '') <> 'delivery_waiting' \
                           AND in_flight_id IN ( \
                           SELECT value FROM json_each(?1) \
                         ) AND EXISTS (SELECT 1 FROM messages m WHERE m.message_id = in_flight.message_id \
                           AND COALESCE(({AGENT_DEADLINE}) <= ?3, \
                               in_flight.state <> 'injecting' AND {clock} <= ?4)) \
                         RETURNING in_flight_id, message_id, recipient_agent_id, recipient_session"),
                        params![candidates_json, DELIVERY_TIMEOUT_REASON, now_ms, cutoff],
                    )
                    .await?;
                let mut updated = HashSet::new();
                let mut recipients = Vec::new();
                while let Some(row) = rows.next().await.map_err(store_err)? {
                    updated.insert(get_text(&row, 0)?);
                    recipients.push((
                        get_text(&row, 1)?,
                        get_opt_text(&row, 2)?,
                        get_opt_text(&row, 3)?,
                    ));
                }
                Ok((updated, recipients))
            }
            .await;
            match result {
                Ok((updated, recipients)) => {
                    if self.store.has_split_authority() {
                        if let Err(error) = DeliveryObligations::new(self.store)
                            .settle_expired_recipients(&recipients, now_ms)
                            .await
                        {
                            txn.rollback(&error).await?;
                            return Err(error);
                        }
                    }
                    txn.commit().await?;
                    dead_lettered.extend(
                        candidates
                            .into_iter()
                            .filter(|candidate| updated.contains(candidate)),
                    );
                }
                Err(error) => {
                    txn.rollback(&error).await?;
                    return Err(error);
                }
            }
        }
        Ok(DeadLetterMutation {
            count: dead_lettered.len() as u64,
            in_flight_ids: dead_lettered,
        })
    }

    /// Read-path probe for [`Self::dead_letter_expired_deliveries`]: expired pending/notified
    /// delivery ids as of `cutoff`. Deliberately OUTSIDE any write transaction so a no-op sweep
    /// never acquires the serialized embedded writer.
    async fn expired_delivery_candidates(
        &self,
        cutoff: i64,
        now_ms: i64,
    ) -> Result<Vec<String>, NexusError> {
        let clock = if self.store.has_split_authority() {
            "coalesce(f.bus_requeued_at,m.created_at)"
        } else {
            "m.created_at"
        };
        let mut rows = self
            .store
            .conn
            .query(
                &format!("SELECT f.in_flight_id \
                 FROM in_flight f JOIN messages m ON m.message_id = f.message_id \
                 WHERE f.state IN ('pending','notified','injecting') \
                   AND COALESCE(f.error_code, '') <> 'delivery_waiting' \
                   AND COALESCE(({AGENT_DEADLINE}) <= ?3, f.state <> 'injecting' AND {clock} <= ?1) \
                 ORDER BY m.created_at ASC, f.in_flight_id ASC LIMIT ?2"),
                params![cutoff, i64::from(MAX_DLQ_LIMIT), now_ms],
            )
            .await
            .map_err(store_err)?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            candidates.push(get_text(&row, 0)?);
        }
        Ok(candidates)
    }

    /// Return terminal `error` rows with enough context for an operator to decide whether to
    /// requeue or purge. Bodies are truncated to a preview so status/list output cannot dump large
    /// message payloads by accident.
    pub async fn dead_letters(
        &self,
        filter: DeadLetterFilter,
    ) -> Result<Vec<DeadLetterEntry>, NexusError> {
        let filter = self.resolve_dead_letter_filter(filter).await?;
        let limit = normalized_limit(filter.limit);
        let mut rows = match (&filter.target, filter.since) {
            (Some(target), Some(since)) => {
                self.store
                    .conn
                    .query(
                        dead_letter_select_sql(true, true),
                        params![target.clone(), since, limit],
                    )
                    .await
            }
            (Some(target), None) => {
                self.store
                    .conn
                    .query(
                        dead_letter_select_sql(true, false),
                        params![target.clone(), limit],
                    )
                    .await
            }
            (None, Some(since)) => {
                self.store
                    .conn
                    .query(dead_letter_select_sql(false, true), params![since, limit])
                    .await
            }
            (None, None) => {
                self.store
                    .conn
                    .query(dead_letter_select_sql(false, false), params![limit])
                    .await
            }
        }
        .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(dead_letter_row(&row)?);
        }
        drop(rows);
        for entry in &mut out {
            if entry.recipient_name.is_none() {
                if let Some(agent_id) = entry.recipient_agent_id.as_deref() {
                    entry.recipient_name = Agents::new(self.store)
                        .find_by_id(agent_id)
                        .await?
                        .and_then(|agent| agent.name);
                }
            }
        }
        Ok(out)
    }

    async fn resolve_dead_letter_filter(
        &self,
        mut filter: DeadLetterFilter,
    ) -> Result<DeadLetterFilter, NexusError> {
        let Some(target) = filter.target.as_deref() else {
            return Ok(filter);
        };
        if target.starts_with("a_") || target.starts_with("s_") {
            return Ok(filter);
        }
        if let Some(agent) = Agents::new(self.store).find_by_name(target).await? {
            filter.target = Some(agent.agent_id);
        } else if let Some(session) = Sessions::new(self.store)
            .find_by_name_any_project(target)
            .await?
        {
            filter.target = Some(session.session_id.0);
        }
        Ok(filter)
    }

    async fn resolve_dead_letter_selector(
        &self,
        selector: DeadLetterSelector,
    ) -> Result<DeadLetterSelector, NexusError> {
        match selector {
            DeadLetterSelector::Filter(filter) => Ok(DeadLetterSelector::Filter(
                self.resolve_dead_letter_filter(filter).await?,
            )),
            exact => Ok(exact),
        }
    }

    /// Count terminal dead letters for status output.
    pub async fn dead_letter_summary(&self) -> Result<DeadLetterSummary, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT COUNT(*), MIN(m.created_at) \
                 FROM in_flight f JOIN messages m ON m.message_id = f.message_id \
                 WHERE f.state = 'error' AND f.error_code IS NOT 'delivery_outcome_unknown'",
                (),
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(DeadLetterSummary::default());
        };
        Ok(DeadLetterSummary {
            count: get_opt_int(&row, 0)?.unwrap_or_default() as u64,
            oldest_created_at: get_opt_int(&row, 1)?,
        })
    }

    /// Move selected dead-letter rows back to `pending` after explicit operator choice.
    ///
    /// The completed `attempt_count` is retained as the audit counter; transient attempt timestamps,
    /// terminal error evidence, and settlement timestamps are cleared for the new eligible attempt.
    pub async fn requeue_dead_letters(
        &self,
        selector: DeadLetterSelector,
    ) -> Result<DeadLetterMutation, NexusError> {
        self.mutate_dead_letters(selector, true).await
    }

    /// Delete selected dead-letter rows after explicit operator choice.
    pub async fn purge_dead_letters(
        &self,
        selector: DeadLetterSelector,
    ) -> Result<DeadLetterMutation, NexusError> {
        self.mutate_dead_letters(selector, false).await
    }

    /// Idempotently record an undeliverable command-intent (prompt/steer) or orphaned initial
    /// prompt into the existing dead-letter queue (`messages` + `in_flight` with `state='error'`).
    /// Reuses the single DLQ substrate so entries appear in `nexus admin dlq` and Lens with
    /// Retry / Dismiss (`X`) actions.
    pub async fn record_dead_letter_entry(
        &self,
        rec: NewDeadLetterRecord,
    ) -> Result<String, NexusError> {
        let provenance_json = serde_json::to_string(&nexus_contracts::Provenance {
            from: rec.from_name.clone(),
            kind: nexus_contracts::Kind::Notification,
            locality: nexus_contracts::Locality::Local,
            access: None,
            thread: None,
            topic: None,
            node: None,
            via: None,
            stamp: None,
        })
        .map_err(|e| NexusError::Store(e.to_string()))?;
        let txn = self.store.begin_write_txn("inbox_record_dlq_entry").await?;
        let res = async {
            txn.execute(
                "INSERT OR IGNORE INTO messages \
                 (message_id, from_name, kind, to_name, thread_id, topic, summary, body, \
                  provenance, project, created_at, from_agent_id, to_agent_id, sender_session_id, \
                  idempotency_key, metadata_json, mention_json) \
                 VALUES (?1, ?2, 'notification', ?3, NULL, NULL, ?4, ?5, ?6, ?7, ?8, NULL, ?9, ?10, ?11, ?12, NULL)",
                params![
                    rec.message_id.clone(),
                    rec.from_name.clone(),
                    rec.recipient_name.clone(),
                    rec.summary.clone(),
                    rec.body.clone(),
                    provenance_json,
                    rec.project.clone(),
                    rec.created_at_ms,
                    rec.recipient_agent_id.clone(),
                    rec.sender_session_id.clone(),
                    rec.idempotency_key.clone(),
                    rec.metadata_json.clone(),
                ],
            )
            .await?;
            txn.execute(
                "INSERT OR IGNORE INTO in_flight \
                 (in_flight_id, message_id, recipient_session, state, delivered_at, acked_at, \
                  recipient_agent_id, attempt_count, attempt_started_at, failed_at, \
                  error_code, error_reason, error_details_json, delivery_timing) \
                 VALUES (?1, ?2, ?3, 'error', NULL, NULL, ?4, ?5, NULL, ?6, ?7, ?8, ?9, 'interrupt')",
                params![
                    rec.in_flight_id.clone(),
                    rec.message_id.clone(),
                    rec.recipient_session.clone(),
                    rec.recipient_agent_id.clone(),
                    rec.attempt_count,
                    rec.dead_lettered_at_ms,
                    rec.error_code.clone(),
                    rec.error_reason.clone(),
                    rec.error_details_json.clone(),
                ],
            )
            .await?;
            Ok(())
        }
        .await;
        match res {
            Ok(()) => {
                txn.commit().await?;
                Ok(rec.in_flight_id)
            }
            Err(err) => {
                let _ = txn.rollback(&err).await;
                Err(err)
            }
        }
    }

    async fn mutate_dead_letters(
        &self,
        selector: DeadLetterSelector,
        retry: bool,
    ) -> Result<DeadLetterMutation, NexusError> {
        let selector = self.resolve_dead_letter_selector(selector).await?;
        let label = if retry {
            "inbox_dlq_requeue"
        } else {
            "inbox_dlq_purge"
        };
        let txn = self.store.begin_write_txn(label).await?;
        let mut durable = None;
        let mut requeued_command_intents = 0u64;
        let result = async {
            let selected = self.selected_dead_letter_ids(&txn, &selector).await?;
            if selected.is_empty() {
                return Ok(DeadLetterMutation::default());
            }
            if self.store.has_split_authority() {
                durable = Some(self.store.begin_identity_write_txn(label).await?);
            }
            let mut ids = Vec::new();
            let mut obligations = Vec::new();
            for id in &selected {
                if let Some(authority) = &durable {
                    if !Self::authorize_legacy_dlq(&txn, authority, id, retry).await? {
                        continue;
                    }
                }
                ids.push(id.clone());
                if !retry {
                    txn.execute(
                        "DELETE FROM in_flight WHERE in_flight_id = ?1 AND state = 'error'",
                        params![id.clone()],
                    ).await?;
                    continue;
                }
                // Command-intent DLQ rows (prompts/steers) replay through `command_intents` rather
                // than re-entering the bus DM lane, keeping one single delivery path per kind.
                let mut detail_rows = txn
                    .query(
                        "SELECT error_details_json FROM in_flight WHERE in_flight_id = ?1 AND state = 'error'",
                        params![id.clone()],
                    )
                    .await?;
                let details_str = if let Some(row) = detail_rows.next().await.map_err(store_err)? {
                    get_opt_text(&row, 0)?
                } else {
                    None
                };
                drop(detail_rows);
                let details_json = details_str
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
                let dlq_source = details_json
                    .as_ref()
                    .and_then(|v| v.get("dlqSource").and_then(|s| s.as_str()));
                if dlq_source == Some("initial_prompt") {
                    return Err(NexusError::Invalid(
                        "initial_prompt dead-letter entries cannot be retried into a stopped runtime; dismiss the entry or start a new session".into(),
                    ));
                }
                if let Some(cmd_id) = details_json
                    .as_ref()
                    .filter(|_| dlq_source == Some("command_intent"))
                    .and_then(|v| v.get("commandId").and_then(|s| s.as_str()).map(str::to_string))
                {
                    let reset_now = now();
                    // Only release the sender's visible failure when the same
                    // durable command can be retried against a live destination.
                    let changed = durable.as_ref().unwrap_or(&txn).execute(
                        "UPDATE command_intents
                         SET status = 'pending', attempts = 0, error_json = NULL,
                             request_json = CASE WHEN json_extract(request_json, '$.agentId') IS NULL
                                 THEN request_json ELSE json_remove(request_json, '$.expectedSessionId') END,
                             claimed_at = NULL, started_at = NULL, lease_until = NULL,
                             completed_at = NULL, created_at = ?2, revision = revision + 1
                         WHERE command_id = ?1 AND status = 'error'
                           AND kind IN ('harness.prompt', 'harness.steer')
                           AND started_at IS NULL
                           AND EXISTS (
                               SELECT 1 FROM agent_runtimes r
                               WHERE r.active = 1 AND r.stopped_at IS NULL
                                 AND CASE WHEN json_extract(request_json, '$.agentId') IS NOT NULL
                                     THEN r.agent_id = json_extract(request_json, '$.agentId')
                                     ELSE r.runtime_id = coalesce(json_extract(request_json, '$.expectedSessionId'),
                                                                  json_extract(request_json, '$.sessionId')) END
                           )",
                        params![cmd_id.clone(), reset_now],
                    ).await?;
                    if changed != 1 {
                        return Err(NexusError::Invalid(
                            "Cannot retry this prompt: the command is no longer retryable or its agent has no active runtime. Start the agent and retry.".into(),
                        ));
                    }
                    txn.execute(
                        "DELETE FROM in_flight WHERE in_flight_id = ?1 AND state = 'error'",
                        params![id.clone()],
                    )
                    .await?;
                    requeued_command_intents += 1;
                    continue;
                }
                // Each managed envelope has its own local message. Renew its delivery clock
                // without rewriting the message timestamp visible in history.
                let admitted = now();
                if durable.is_some() {
                    txn.execute("UPDATE in_flight SET bus_requeued_at=?2 WHERE in_flight_id=?1",
                                params![id.as_str(), admitted]).await?;
                }
                txn.execute(
                    "UPDATE messages SET metadata_json = json_set(metadata_json, '$.busEnvelope.acceptedAt', ?2)
                     WHERE message_id = (SELECT message_id FROM in_flight WHERE in_flight_id = ?1 AND state = 'error')
                       AND kind IN ('dm','topic') AND json_type(metadata_json, '$.busEnvelope.payload') = 'text'",
                    params![id.clone(), admitted],
                ).await?;
                if self.store.has_split_authority() {
                    let mut rows = txn.query(
                        "SELECT f.in_flight_id, m.message_id, m.from_name, m.kind, m.thread_id,
                         m.topic, m.summary, m.body, m.provenance, m.project, m.created_at,
                         f.delivery_timing, f.recipient_agent_id, f.recipient_session, f.attempt_count,
                         m.metadata_json
                         FROM in_flight f JOIN messages m ON m.message_id = f.message_id
                         WHERE f.in_flight_id = ?1 AND f.state = 'error' AND f.error_code IS NOT 'delivery_outcome_unknown'",
                        params![id.clone()],
                    ).await?;
                    let row = rows.next().await.map_err(store_err)?
                        .ok_or_else(|| NexusError::Store(format!("missing requeue payload for {id}")))?;
                    let message = Messages::row_to_message_joined_with_metadata(&row, Some(15))?;
                    let timing_wire = get_text(&row, 11)?;
                    let timing = DeliveryTiming::from_str(&timing_wire).ok_or_else(||
                        NexusError::Store(format!("invalid in_flight delivery_timing value {timing_wire:?}")))?;
                    let runtime = get_opt_text(&row, 13)?;
                    let agent = get_opt_text(&row, 12)?.or_else(|| runtime.clone())
                        .ok_or_else(|| NexusError::Store(format!("missing requeue recipient for {id}")))?;
                    let bus_envelope = get_opt_text(&row, 15)?
                        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
                        .and_then(|meta| meta.get("busEnvelope").cloned());
                    let mut capsule = serde_json::json!({
                        "message": message, "deliveryTiming": timing, "retryAt": admitted,
                    });
                    let created_at = if let Some(envelope) = bus_envelope {
                        capsule["busEnvelope"] = envelope;
                        admitted
                    } else {
                        message.created_at
                    };
                    obligations.push(crate::repos::NewDeliveryObligation {
                        message_id: message.id.0.clone(),
                        dedupe_key: format!("delivery:{}:{agent}", message.id.0),
                        recipient_agent_id: agent,
                        recipient_runtime_id: runtime,
                        payload_json: serde_json::to_string(&capsule).map_err(store_msg)?,
                        attempt: get_opt_int(&row, 14)?.unwrap_or_default(),
                        state: "pending".into(),
                        created_at,
                    });
                }
                txn.execute(
                    "UPDATE in_flight SET state = 'pending', attempt_started_at = NULL, \
                     failed_at = NULL, error_code = NULL, error_reason = NULL, \
                     error_details_json = NULL, delivered_at = NULL, acked_at = NULL \
                     WHERE in_flight_id = ?1 AND state = 'error'",
                    params![id.clone()],
                )
                .await?;
            }
            // An explicit retry is new durable intent. Commit it before exposing
            // pending transport rows; a failed durable batch rolls all rows back.
            if let Some(authority) = &durable {
                if !obligations.is_empty() {
                    authority.execute(&DeliveryObligations::upsert_sql(&obligations)?, ()).await?;
                }
            }
            Ok(DeadLetterMutation {
                count: ids.len() as u64,
                in_flight_ids: ids,
            })
        }
        .await;
        match result {
            Ok(mutation) => {
                if let Some(authority) = durable {
                    if let Err(error) = authority.commit().await {
                        txn.rollback(&error).await?;
                        return Err(error);
                    }
                }
                txn.commit().await?;
                if retry && mutation.count > 0 {
                    self.store.events().inbox_enqueued().signal();
                    if requeued_command_intents > 0 {
                        self.store.notify_command_queue_changed();
                    }
                }
                Ok(mutation)
            }
            Err(error) => {
                if let Some(authority) = durable {
                    authority.rollback(&error).await?;
                }
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Split-store timeouts have exactly one durable owner. An old transport row is
    /// not authority to revive a discarded entry, or to remove a later attempt.
    /// Hold the identity transaction until the selected obligations are restored.
    async fn authorize_legacy_dlq(
        txn: &WriteTxn,
        authority: &WriteTxn,
        id: &str,
        retry: bool,
    ) -> Result<bool, NexusError> {
        let mut rows = txn
            .query(
                "SELECT message_id, coalesce(recipient_agent_id, recipient_session), failed_at,recipient_agent_id IS NULL
             FROM in_flight WHERE in_flight_id=?1 AND state='error' AND error_code=?2",
                params![id, DELIVERY_TIMEOUT_REASON],
            )
            .await?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            // Provider failures and other non-timeout errors retain legacy retry semantics.
            return Ok(true);
        };
        let message = get_text(&row, 0)?;
        let consumer = get_text(&row, 1)?;
        let failed = get_opt_int(&row, 2)?;
        let runtime_only = row.get::<i64>(3).map_err(store_err)?;
        let action = if retry { "requeue" } else { "discard" };
        let count = authority
            .execute(
                "INSERT INTO bus_audit SELECT id,envelope_id,consumer,'legacy_inbox',?4,?5,origin
             FROM bus_dead WHERE message_id=?1 AND
               (consumer=?2 OR (?6 AND runtime=?2)) AND expired=?3
               AND adapter!='queued' AND (?4='discard' OR expired>?5-86400000)",
                params![
                    message.as_str(),
                    consumer.as_str(),
                    failed,
                    action,
                    now(),
                    runtime_only
                ],
            )
            .await?;
        if count > 1 {
            return Err(NexusError::Conflict(
                "ambiguous dead letter recipient".into(),
            ));
        }
        if retry && count == 0 {
            return Ok(false);
        }
        authority.execute(
            "DELETE FROM bus_dead WHERE message_id=?1 AND (consumer=?2 OR (?4 AND runtime=?2)) AND expired=?3 AND adapter!='queued'",
            params![message, consumer, failed, runtime_only],
        ).await?;
        Ok(true)
    }

    async fn selected_dead_letter_ids(
        &self,
        txn: &WriteTxn,
        selector: &DeadLetterSelector,
    ) -> Result<Vec<String>, NexusError> {
        match selector {
            DeadLetterSelector::InFlightId(id) => {
                let mut rows = txn
                    .query(
                        "SELECT in_flight_id FROM in_flight \
                         WHERE state = 'error' AND error_code IS NOT 'delivery_outcome_unknown' AND in_flight_id = ?1",
                        params![id.clone()],
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await.map_err(store_err)? {
                    ids.push(get_text(&row, 0)?);
                }
                Ok(ids)
            }
            DeadLetterSelector::Filter(filter) => {
                let mut rows = dead_letter_query(
                    txn,
                    &DeadLetterFilter {
                        limit: if filter.limit == 0 {
                            MAX_DLQ_LIMIT
                        } else {
                            filter.limit
                        },
                        ..filter.clone()
                    },
                )
                .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await.map_err(store_err)? {
                    ids.push(get_text(&row, 0)?);
                }
                Ok(ids)
            }
        }
    }
}

async fn dead_letter_query(
    txn: &WriteTxn,
    filter: &DeadLetterFilter,
) -> Result<libsql::Rows, NexusError> {
    let limit = normalized_limit(filter.limit);
    match (filter.target.as_ref(), filter.since) {
        (Some(target), Some(since)) => {
            txn.query(
                dead_letter_select_sql(true, true),
                params![target.clone(), since, limit],
            )
            .await
        }
        (Some(target), None) => {
            txn.query(
                dead_letter_select_sql(true, false),
                params![target.clone(), limit],
            )
            .await
        }
        (None, Some(since)) => {
            txn.query(dead_letter_select_sql(false, true), params![since, limit])
                .await
        }
        (None, None) => {
            txn.query(dead_letter_select_sql(false, false), params![limit])
                .await
        }
    }
}

fn normalized_limit(limit: u32) -> i64 {
    u32::clamp(
        if limit == 0 { DEFAULT_DLQ_LIMIT } else { limit },
        1,
        MAX_DLQ_LIMIT,
    ) as i64
}

fn dead_letter_select_sql(with_target: bool, with_since: bool) -> &'static str {
    match (with_target, with_since) {
        (true, true) => {
            "SELECT f.in_flight_id, f.message_id, m.from_name, f.recipient_session, \
             f.recipient_agent_id, s.name, m.created_at, \
             COALESCE(f.failed_at, f.delivered_at), \
             f.attempt_count, f.error_code, f.error_reason, f.error_details_json, m.body \
             FROM in_flight f JOIN messages m ON m.message_id = f.message_id \
             LEFT JOIN sessions s ON s.session_id = f.recipient_session \
             WHERE f.state = 'error' AND f.error_code IS NOT 'delivery_outcome_unknown' AND m.created_at >= ?2 \
             AND (?1 = f.recipient_session OR ?1 = f.recipient_agent_id OR ?1 = s.name) \
             ORDER BY m.created_at ASC, f.rowid ASC, f.in_flight_id ASC LIMIT ?3"
        }
        (true, false) => {
            "SELECT f.in_flight_id, f.message_id, m.from_name, f.recipient_session, \
             f.recipient_agent_id, s.name, m.created_at, \
             COALESCE(f.failed_at, f.delivered_at), \
             f.attempt_count, f.error_code, f.error_reason, f.error_details_json, m.body \
             FROM in_flight f JOIN messages m ON m.message_id = f.message_id \
             LEFT JOIN sessions s ON s.session_id = f.recipient_session \
             WHERE f.state = 'error' AND f.error_code IS NOT 'delivery_outcome_unknown' \
             AND (?1 = f.recipient_session OR ?1 = f.recipient_agent_id OR ?1 = s.name) \
             ORDER BY m.created_at ASC, f.rowid ASC, f.in_flight_id ASC LIMIT ?2"
        }
        (false, true) => {
            "SELECT f.in_flight_id, f.message_id, m.from_name, f.recipient_session, \
             f.recipient_agent_id, s.name, m.created_at, \
             COALESCE(f.failed_at, f.delivered_at), \
             f.attempt_count, f.error_code, f.error_reason, f.error_details_json, m.body \
             FROM in_flight f JOIN messages m ON m.message_id = f.message_id \
             LEFT JOIN sessions s ON s.session_id = f.recipient_session \
             WHERE f.state = 'error' AND f.error_code IS NOT 'delivery_outcome_unknown' AND m.created_at >= ?1 \
             ORDER BY m.created_at ASC, f.rowid ASC, f.in_flight_id ASC LIMIT ?2"
        }
        (false, false) => {
            "SELECT f.in_flight_id, f.message_id, m.from_name, f.recipient_session, \
             f.recipient_agent_id, s.name, m.created_at, \
             COALESCE(f.failed_at, f.delivered_at), \
             f.attempt_count, f.error_code, f.error_reason, f.error_details_json, m.body \
             FROM in_flight f JOIN messages m ON m.message_id = f.message_id \
             LEFT JOIN sessions s ON s.session_id = f.recipient_session \
             WHERE f.state = 'error' AND f.error_code IS NOT 'delivery_outcome_unknown' \
             ORDER BY m.created_at ASC, f.rowid ASC, f.in_flight_id ASC LIMIT ?1"
        }
    }
}

fn dead_letter_row(row: &libsql::Row) -> Result<DeadLetterEntry, NexusError> {
    let attempt_count = get_opt_int(row, 8)?
        .unwrap_or_default()
        .clamp(0, u32::MAX as i64) as u32;
    let error_details = get_opt_text(row, 11)?.map(|raw| {
        serde_json::from_str::<serde_json::Value>(&raw)
            .unwrap_or_else(|_| serde_json::json!({ "unparsed": raw }))
    });
    Ok(DeadLetterEntry {
        in_flight_id: get_text(row, 0)?,
        message_id: MessageId(get_text(row, 1)?),
        sender: get_text(row, 2)?,
        recipient_session: get_opt_text(row, 3)?.map(SessionId),
        recipient_agent_id: get_opt_text(row, 4)?,
        recipient_name: get_opt_text(row, 5)?,
        created_at: get_opt_int(row, 6)?.unwrap_or_default(),
        dead_lettered_at: get_opt_int(row, 7)?,
        attempt_count,
        error_code: get_opt_text(row, 9)?,
        error_reason: get_opt_text(row, 10)?,
        error_details,
        body_preview: preview_body(&get_opt_text(row, 12)?.unwrap_or_default()),
    })
}

fn preview_body(body: &str) -> String {
    let mut out = String::new();
    for ch in body.chars().take(DLQ_PREVIEW_CHARS) {
        out.push(ch);
    }
    out
}
