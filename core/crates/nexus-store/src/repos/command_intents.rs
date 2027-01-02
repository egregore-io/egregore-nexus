//! Store-backed command ingress.
//!
//! Producers write `command_intents` rows; the daemon claims rows from this table and executes the
//! real domain operation through existing services. This is an ingress queue, not a history table:
//! durable Message Post history remains in `messages`, and delivery remains in `in_flight`.

use libsql::params;

use nexus_common::NexusError;
use nexus_contracts::entity_kind;

use crate::error::{store_err, store_msg};
use crate::peer_caller::{
    parse_peer_delivery_failure_request, parse_peer_delivery_identity, parse_peer_identity,
    parse_qualified_peer_name, PEER_DELIVERY_FAILURE_SOURCE,
};
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::repos::{AgentRef, Agents, Sessions};
use crate::state::{Store, WriteTxn};
use crate::types::{AgentRow, SessionRow};

/// One queued daemon command row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandIntentRow {
    pub command_id: String,
    pub kind: String,
    pub status: String,
    pub project: String,
    pub caller_name: String,
    pub caller_session_id: Option<String>,
    pub caller_agent_id: Option<String>,
    pub caller_runtime_id: Option<String>,
    pub caller_client_key: Option<String>,
    pub caller_principal_id: Option<String>,
    /// Boot epoch in which the daemon resolved this caller against a live registered session.
    /// `None` is intentionally fail-closed across restart; direct repository producers cannot
    /// manufacture the authority granted by daemon IPC acceptance.
    pub caller_validated_boot_epoch: Option<String>,
    /// Typed remote device authority snapshot attached by daemon IPC acceptance.
    pub caller_device_authority_json: Option<String>,
    pub caller_kind: Option<String>,
    pub caller_tier: Option<String>,
    pub idempotency_key: Option<String>,
    pub request_json: String,
    pub result_json: Option<String>,
    pub error_json: Option<String>,
    pub attempts: i64,
    pub revision: i64,
    pub created_at: i64,
    pub claimed_at: Option<i64>,
    /// When the daemon began executing the current claim. Kept separate from `claimed_at` so
    /// clients can render the durable `claimed -> started` transition without inventing state.
    pub started_at: Option<i64>,
    pub lease_until: Option<i64>,
    pub completed_at: Option<i64>,
}

/// Pending/claimed depth for one command kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandIntentDepth {
    pub kind: String,
    pub pending: i64,
    pub claimed: i64,
}

/// Outcome of moving a session chat prompt back to `pending` after an exhausted transient
/// provider error before any response bytes reached the harness (T-1939).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequeuedProviderPrompt {
    pub command_id: String,
    pub client_message_id: Option<String>,
    pub created_at: i64,
    pub already_pending: bool,
}

/// Durable acceptance receipt for queue-shaped producer surfaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandIntentReceipt {
    pub command_id: String,
    pub status: String,
    pub created_at: i64,
    pub revision: i64,
    pub session_id: Option<String>,
    pub seq: i64,
}

/// Fields needed to enqueue a pending command.
#[derive(Debug, Clone)]
pub struct NewCommandIntent {
    pub command_id: String,
    pub kind: String,
    pub project: String,
    pub caller_name: String,
    pub caller_session_id: Option<String>,
    pub caller_agent_id: Option<String>,
    pub caller_runtime_id: Option<String>,
    pub caller_client_key: Option<String>,
    pub caller_principal_id: Option<String>,
    pub caller_kind: Option<String>,
    pub caller_tier: Option<String>,
    pub idempotency_key: Option<String>,
    pub request_json: String,
    pub created_at: i64,
}

/// Persistence for the `command_intents` ingress table.
pub struct CommandIntents<'a> {
    store: &'a Store,
}

/// Settlement of a prompt or steer admission attempt. `Rejected` requires evidence that no native
/// delivery occurred; transport loss and response/receipt timeouts are always `Uncertain`.
pub enum PromptCommandOutcome<'a> {
    Completed(&'a str),
    AcceptedByTransport(&'a str),
    Rejected(&'a str),
    Uncertain,
}

impl<'a> CommandIntents<'a> {
    /// Arm only the exact, unexpired claim before crossing native admission.
    pub async fn mark_prompt_started_for_claim(
        &self,
        claim: &CommandIntentRow,
        now: i64,
    ) -> Result<bool, NexusError> {
        if !matches!(claim.kind.as_str(), "harness.prompt" | "harness.steer") {
            return Ok(false);
        }
        let updated = self
            .store
            .identity_conn()
            .execute(
                ARM_CURRENT_CLAIM_SQL,
                params![
                    claim.command_id.as_str(),
                    claim.claimed_at,
                    claim.attempts,
                    now,
                    claim.lease_until,
                    claim.kind.as_str()
                ],
            )
            .await
            .map_err(store_err)?;
        if updated == 1 {
            self.store.notify_command_queue_changed();
        }
        Ok(updated == 1)
    }

    /// Durable registration effect arm. Caller must COMMIT this transaction before any filesystem
    /// publication, then recheck the returned exact row under the publication identity writer.
    pub async fn arm_registration_in_txn(
        &self,
        tx: &WriteTxn,
        claim: &CommandIntentRow,
        now: i64,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        if claim.kind != "plugin.register"
            || claim.started_at.is_some()
            || !self
                .registration_claim_is_current_in_txn(tx, claim, now)
                .await?
        {
            return Ok(None);
        }
        let count = tx
            .execute(
                ARM_CURRENT_CLAIM_SQL,
                params![
                    claim.command_id.as_str(),
                    claim.claimed_at,
                    claim.attempts,
                    now,
                    claim.lease_until,
                    claim.kind.as_str()
                ],
            )
            .await?;
        if count != 1 {
            return Ok(None);
        }
        self.registration_row_in_txn(tx, &claim.command_id).await
    }

    async fn registration_row_in_txn(
        &self,
        tx: &WriteTxn,
        id: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        let mut rows = tx
            .query(
                &format!("SELECT {COLUMNS} FROM command_intents WHERE command_id=?1"),
                params![id],
            )
            .await?;
        rows.next()
            .await
            .map_err(store_err)?
            .map(|row| row_to_command_intent(&row))
            .transpose()
    }

    pub async fn registration_claim_is_current_in_txn(
        &self,
        tx: &WriteTxn,
        claim: &CommandIntentRow,
        now: i64,
    ) -> Result<bool, NexusError> {
        if claim.kind != "plugin.register"
            || claim.status != "claimed"
            || !claim.lease_until.is_some_and(|until| until > now)
        {
            return Ok(false);
        }
        Ok(self
            .registration_row_in_txn(tx, &claim.command_id)
            .await?
            .as_ref()
            == Some(claim))
    }

    /// Full-claim settlement; success may be committed atomically with the registry write.
    /// None/None is the existing uncertain outcome, never evidence of no filesystem effect.
    pub async fn settle_registration_in_txn(
        &self,
        tx: &WriteTxn,
        claim: &CommandIntentRow,
        result: Option<&str>,
        error: Option<&str>,
        now: i64,
    ) -> Result<bool, NexusError> {
        if result.is_some() && error.is_some() {
            return Err(NexusError::Invalid("invalid registration outcome".into()));
        }
        if !self
            .registration_claim_is_current_in_txn(tx, claim, now)
            .await?
        {
            return Ok(false);
        }
        let uncertain = registration_uncertain_error_json();
        let error = if result.is_none() {
            Some(error.unwrap_or(&uncertain))
        } else {
            None
        };
        let count = tx.execute("UPDATE command_intents SET status=?2,result_json=?3,error_json=?4,completed_at=?5,lease_until=NULL,revision=revision+1 WHERE command_id=?1 AND status='claimed'",
            params![claim.command_id.as_str(), if result.is_some() { "done" } else { "error" }, result, error, now]).await?;
        Ok(count == 1)
    }

    /// Release the current prompt attempt only after typed native nonacceptance. This must never
    /// be called on a timeout, lost response, or cancelled future. Queue order remains unchanged.
    pub async fn defer_prompt_claim_known_not_accepted(
        &self,
        claim: &CommandIntentRow,
        now: i64,
    ) -> Result<bool, NexusError> {
        let updated = self.store.identity_conn().execute(
            "UPDATE command_intents SET status = 'pending', claimed_at = NULL, started_at = NULL, \
             lease_until = NULL, revision = revision + 1 \
             WHERE command_id = ?1 AND claimed_at = ?2 AND attempts = ?3 \
               AND status = 'claimed' AND started_at IS NOT NULL \
               AND kind IN ('harness.prompt', 'harness.steer') AND lease_until = ?4 AND lease_until > ?5",
            params![claim.command_id.as_str(), claim.claimed_at, claim.attempts, claim.lease_until, now],
        ).await.map_err(store_err)?;
        // Deliberately do not ring ingress here. Native boundary readiness, not this release,
        // must make a deferred row eligible again; otherwise unsupported busy input spins.
        if updated == 1 {
            self.store.notify_command_queue_changed();
        }
        Ok(updated == 1)
    }

    /// Put a `harness.compact` claim back to `pending` when pre-entry deferral proves nothing was
    /// written to the harness composer (e.g. human draft or transient dialog). Exact CAS on the
    /// unexpired active claim preserves queue order and never overwrites a settled or reclaimed row.
    pub async fn defer_compact_claim_known_not_accepted(
        &self,
        claim: &CommandIntentRow,
        now: i64,
    ) -> Result<bool, NexusError> {
        let updated = self.store.identity_conn().execute(
            "UPDATE command_intents SET status = 'pending', claimed_at = NULL, started_at = NULL, \
             lease_until = NULL, revision = revision + 1 \
             WHERE command_id = ?1 AND claimed_at = ?2 AND attempts = ?3 \
               AND status = 'claimed' AND started_at IS NOT NULL \
               AND kind = 'harness.compact' AND lease_until = ?4 AND lease_until > ?5",
            params![claim.command_id.as_str(), claim.claimed_at, claim.attempts, claim.lease_until, now],
        ).await.map_err(store_err)?;
        if updated == 1 {
            self.store.notify_command_queue_changed();
        }
        Ok(updated == 1)
    }

    /// Put a prompt attempt that was reported natively queued (or settled delivery outcome
    /// unknown) back to pending once the harness proves nothing was submitted: its delivery kept
    /// running in the background and ended with its paste taken back. Only this exact claim, and
    /// only from those two settlements; a newer attempt or any other outcome is never touched.
    /// Queue order is unchanged; the command is retried.
    pub async fn reopen_prompt_claim_known_not_accepted(
        &self,
        claim: &CommandIntentRow,
    ) -> Result<bool, NexusError> {
        let uncertain = prompt_uncertain_error_json();
        let updated = self
            .store
            .identity_conn()
            .execute(
                "UPDATE command_intents SET status = 'pending', claimed_at = NULL, started_at = NULL, \
             lease_until = NULL, result_json = NULL, error_json = NULL, completed_at = NULL, \
             revision = revision + 1 \
             WHERE command_id = ?1 AND claimed_at = ?2 AND attempts = ?3 \
               AND kind = 'harness.prompt' AND started_at IS NOT NULL \
               AND ((status = 'done' AND json_valid(result_json)
                   AND json_extract(result_json, '$.receipt') IN ('native_queued','transport_written')) \
                 OR (status = 'error' AND error_json = ?4))",
                params![
                    claim.command_id.as_str(),
                    claim.claimed_at,
                    claim.attempts,
                    uncertain
                ],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.notify_command_intent_inserted();
        }
        Ok(updated == 1)
    }

    /// Move a session's user prompt (`harness.prompt`) back to `'pending'` after a transient
    /// provider error exhausts proxy retries before any response bytes reached the harness (T-1939).
    ///
    /// Preserves `created_at` (so the 1h session-chat DLQ clock still governs expiration) and
    /// preserves `clientMessageId` / `idempotency_key` so retries never create duplicate messages.
    /// Does NOT ring `command_intent_inserted`; the caller must hold the session for provider
    /// recovery first and wake ingress only when the provider recovers (event-driven, zero timer).
    pub async fn requeue_prompt_after_provider_error(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        client_message_id: Option<&str>,
        now_ms: i64,
    ) -> Result<Option<RequeuedProviderPrompt>, NexusError> {
        const SESSION_CHAT_DLQ_WINDOW_MS: i64 = 3_600_000;
        let min_created_at = now_ms.saturating_sub(SESSION_CHAT_DLQ_WINDOW_MS);
        // Positive correlation is mandatory: never guess or requeue recent prompts when
        // `client_message_id` is absent or empty.
        let Some(cid) = client_message_id.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(None);
        };
        let normalized_aid = agent_id.map(str::trim).filter(|s| !s.is_empty());

        // Never requeue a prompt whose delivery is already confirmed (`delivered = true`,
        // `inContext = true`, `pactRecorded = true`, or a `done` row lacking an unconfirmed
        // `native_queued`/`transport_written` receipt).
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT command_id, status, created_at, \
                        COALESCE(json_extract(request_json, '$.clientMessageId'), idempotency_key) \
                 FROM command_intents \
                 WHERE kind = ?1 \
                   AND created_at > ?2 \
                   AND (status IN ('pending', 'claimed', 'error') \
                        OR (status = 'done' \
                            AND json_valid(result_json) \
                            AND json_extract(result_json, '$.receipt') IN ('native_queued', 'transport_written') \
                            AND COALESCE(json_extract(result_json, '$.delivered'), 0) != 1 \
                            AND COALESCE(json_extract(result_json, '$.inContext'), 0) != 1 \
                            AND COALESCE(json_extract(result_json, '$.pactRecorded'), 0) != 1)) \
                   AND (json_extract(request_json, '$.clientMessageId') = ?3 OR idempotency_key = ?3) \
                   AND (json_extract(request_json, '$.expectedSessionId') = ?4 \
                        OR (json_valid(result_json) AND json_extract(result_json, '$.sessionId') = ?4) \
                        OR (?5 IS NOT NULL AND json_extract(request_json, '$.agentId') = ?5) \
                        OR (json_extract(request_json, '$.expectedSessionId') IS NULL \
                            AND (result_json IS NULL OR json_extract(result_json, '$.sessionId') IS NULL) \
                            AND json_extract(request_json, '$.agentId') IS NULL)) \
                 ORDER BY created_at DESC LIMIT 1",
                params![
                    crate::command_kinds::harness::PROMPT,
                    min_created_at,
                    cid,
                    session_id,
                    normalized_aid
                ],
            )
            .await
            .map_err(store_err)?;
        let candidate: Option<(String, String, i64, Option<String>)> =
            match rows.next().await.map_err(store_err)? {
                Some(row) => Some((
                    row.get::<String>(0).map_err(store_err)?,
                    row.get::<String>(1).map_err(store_err)?,
                    row.get::<i64>(2).map_err(store_err)?,
                    get_opt_text(&row, 3)?,
                )),
                None => None,
            };

        let Some((command_id, status, created_at, resolved_cid)) = candidate else {
            return Ok(None);
        };
        if status == "pending" {
            return Ok(Some(RequeuedProviderPrompt {
                command_id,
                client_message_id: resolved_cid,
                created_at,
                already_pending: true,
            }));
        }

        let updated = self
            .store
            .execute_identity_parameterized_write(
                "requeue_prompt_after_provider_error",
                "UPDATE command_intents \
                 SET status = 'pending', claimed_at = NULL, started_at = NULL, \
                     lease_until = NULL, result_json = NULL, error_json = NULL, \
                     completed_at = NULL, revision = revision + 1 \
                 WHERE command_id = ?1 AND kind = ?2 \
                   AND (status IN ('claimed', 'error') \
                        OR (status = 'done' \
                            AND json_valid(result_json) \
                            AND json_extract(result_json, '$.receipt') IN ('native_queued', 'transport_written') \
                            AND COALESCE(json_extract(result_json, '$.delivered'), 0) != 1 \
                            AND COALESCE(json_extract(result_json, '$.inContext'), 0) != 1 \
                            AND COALESCE(json_extract(result_json, '$.pactRecorded'), 0) != 1))",
                params![command_id.as_str(), crate::command_kinds::harness::PROMPT],
            )
            .await?;
        if updated == 1 {
            self.store.notify_command_queue_changed();
            return Ok(Some(RequeuedProviderPrompt {
                command_id,
                client_message_id: resolved_cid,
                created_at,
                already_pending: false,
            }));
        }
        // Race check: another path may have already moved it to pending.
        if let Some(current) = self.get(&command_id).await? {
            if current.status == "pending" {
                return Ok(Some(RequeuedProviderPrompt {
                    command_id,
                    client_message_id: resolved_cid,
                    created_at: current.created_at,
                    already_pending: true,
                }));
            }
        }
        Ok(None)
    }

    /// Close a completed `native_queued` or `transport_written` prompt claim once the harness
    /// confirms delivery from its native JSON record. Bumping `revision` fires
    /// `trg_command_intent_queue_update` so subscribers receive a newer `completed` transition
    /// without `nativeQueued`, and `GET /api/conversation/prompt` stops reporting it queued.
    pub async fn confirm_prompt_delivered(
        &self,
        command_id: &str,
        attempts: i64,
        result_json: &str,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .execute_identity_parameterized_write(
                "confirm_prompt_delivered",
                "UPDATE command_intents SET result_json = ?3, revision = revision + 1 \
             WHERE command_id = ?1 AND attempts = ?2 \
               AND kind IN ('harness.prompt', 'harness.steer') \
               AND status = 'done' \
               AND json_valid(result_json) \
               AND json_extract(result_json, '$.receipt') IN ('native_queued', 'transport_written')",
                params![command_id, attempts, result_json],
            )
            .await?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated == 1)
    }

    /// Durably mark an unconfirmed `native_queued`/`transport_written` prompt as confirmed
    /// delivered / in-context by `(session_id, client_message_id)` (e.g. when `pact_recorded`
    /// arrives), so a subsequent provider error can never requeue it.
    pub async fn confirm_prompt_delivered_by_client_message_id(
        &self,
        session_id: &str,
        client_message_id: &str,
        result_json: &str,
    ) -> Result<bool, NexusError> {
        let cid = client_message_id.trim();
        if cid.is_empty() {
            return Ok(false);
        }
        let updated = self
            .store
            .execute_identity_parameterized_write(
                "confirm_prompt_delivered_by_client_message_id",
                "UPDATE command_intents SET result_json = ?3, revision = revision + 1 \
                 WHERE kind IN ('harness.prompt', 'harness.steer') \
                   AND status = 'done' \
                   AND (json_extract(request_json, '$.clientMessageId') = ?2 OR idempotency_key = ?2) \
                   AND (json_extract(request_json, '$.expectedSessionId') = ?1 \
                        OR (json_valid(result_json) AND json_extract(result_json, '$.sessionId') = ?1)) \
                   AND json_valid(result_json) \
                   AND json_extract(result_json, '$.receipt') IN ('native_queued', 'transport_written')",
                params![session_id, cid, result_json],
            )
            .await?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated > 0)
    }

    /// Mark an operator prompt interrupted after its un-replied text was cleared from a headed
    /// composer before reply. Transitions the `command_intents` row to `'cancelled'`, stores the
    /// structured interrupted `result_json` / `error_json`, and bumps `revision` so
    /// `trg_command_intent_queue_update` emits a `cancelled` transition to `sessionQueue`.
    pub async fn mark_prompt_interrupted(
        &self,
        command_id: &str,
        attempts: i64,
        result_json: &str,
        error_json: &str,
        now: i64,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .execute_identity_parameterized_write(
                "mark_prompt_interrupted",
                "UPDATE command_intents SET status = 'cancelled', result_json = ?3, \
             error_json = ?4, completed_at = COALESCE(completed_at, ?5), \
             lease_until = NULL, revision = revision + 1 \
             WHERE command_id = ?1 AND attempts = ?2 \
               AND kind IN ('harness.prompt', 'harness.steer') \
               AND status IN ('claimed', 'done')",
                params![command_id, attempts, result_json, error_json, now],
            )
            .await?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated == 1)
    }

    /// Atomically cancel every pending (`queued`) `harness.prompt` targeting `session_id` whose
    /// insertion precedes this Stop, while the caller holds `store.write_lock()`.
    ///
    /// Never cancels `harness.steer` (`mode=steer`), other command kinds, other sessions, or rows
    /// inserted after this call's `rowid` ceiling.
    pub async fn cancel_pending_prompts_for_session_under_write_lock(
        &self,
        session_id: &str,
        now: i64,
    ) -> Result<u64, NexusError> {
        let max_rowid = {
            let mut rows = self
                .store
                .identity_conn()
                .query("SELECT COALESCE(MAX(rowid), 0) FROM command_intents", ())
                .await
                .map_err(store_err)?;
            match rows.next().await.map_err(store_err)? {
                Some(row) => get_opt_int(&row, 0)?.unwrap_or(0),
                None => 0,
            }
        };
        if max_rowid <= 0 {
            return Ok(0);
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM command_intents \
                     WHERE kind = ?1 AND status = 'pending' AND rowid <= ?2 \
                     ORDER BY rowid ASC"
                ),
                params![crate::command_kinds::harness::PROMPT, max_rowid],
            )
            .await
            .map_err(store_err)?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            candidates.push(row_to_command_intent(&row)?);
        }
        drop(rows);

        let error_json = interrupted_prompt_error_json();
        let mut cancelled = 0u64;
        for candidate in candidates {
            let Ok(request) = serde_json::from_str::<serde_json::Value>(&candidate.request_json)
            else {
                tracing::warn!(
                    command_id = %candidate.command_id,
                    "skipping malformed pending harness.prompt during Stop cancellation"
                );
                continue;
            };
            let expected_session = request
                .get("expectedSessionId")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty());
            if expected_session.is_some_and(|expected| expected != session_id) {
                continue;
            }
            let expected_runtime = request
                .get("expectedRuntimeId")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty());
            if expected_runtime.is_some_and(|expected| expected != session_id) {
                continue;
            }
            let resolved = match self.resolve_target_session(&candidate).await {
                Ok(Some(row)) => row,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(
                        command_id = %candidate.command_id,
                        %error,
                        "skipping unresolvable pending harness.prompt during Stop cancellation"
                    );
                    continue;
                }
            };
            if resolved.session_id.0 != session_id {
                continue;
            }
            let result_json =
                interrupted_prompt_result_json(session_id, &candidate.request_json, false);
            let _identity_guard = self.store.lock_split_identity_write().await;
            let updated = self
                .store
                .identity_conn()
                .execute(
                    "UPDATE command_intents SET status = 'cancelled', result_json = ?3, \
                     error_json = ?4, completed_at = COALESCE(completed_at, ?5), \
                     lease_until = NULL, revision = revision + 1 \
                     WHERE command_id = ?1 AND attempts = ?2 \
                       AND kind = ?6 AND status = 'pending'",
                    params![
                        candidate.command_id.as_str(),
                        candidate.attempts,
                        result_json,
                        error_json.as_str(),
                        now,
                        crate::command_kinds::harness::PROMPT,
                    ],
                )
                .await
                .map_err(store_err)?;
            cancelled += updated;
        }
        if cancelled > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(cancelled)
    }

    /// Settle one attempt without permitting a late callback to overwrite a newer/terminal row.
    pub async fn settle_prompt_claim(
        &self,
        claim: &CommandIntentRow,
        outcome: PromptCommandOutcome<'_>,
        now: i64,
    ) -> Result<bool, NexusError> {
        let uncertain = prompt_uncertain_error_json();
        let (status, result, error) = match outcome {
            PromptCommandOutcome::Completed(result)
            | PromptCommandOutcome::AcceptedByTransport(result) => ("done", Some(result), None),
            PromptCommandOutcome::Rejected(error) => ("error", None, Some(error)),
            PromptCommandOutcome::Uncertain => ("error", None, Some(uncertain.as_str())),
        };
        let updated = self
            .store
            .identity_conn()
            .execute(
                "UPDATE command_intents SET status = ?4, result_json = ?5, error_json = ?6, \
             completed_at = ?7, lease_until = NULL, revision = revision + 1 \
             WHERE command_id = ?1 AND claimed_at = ?2 AND attempts = ?3 \
               AND status = 'claimed' AND started_at IS NOT NULL \
               AND kind IN ('harness.prompt', 'harness.steer') AND lease_until = ?8 AND lease_until > ?7",
                params![
                    claim.command_id.as_str(),
                    claim.claimed_at,
                    claim.attempts,
                    status,
                    result,
                    error,
                    now,
                    claim.lease_until
                ],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated == 1)
    }

    /// Expired armed prompt deliveries are unknown, not reclaimable. Their detached native
    /// work may still finish; this terminal explicitly does not assert that delivery stopped.
    pub async fn expire_started_prompt_claims(&self, now: i64) -> Result<u64, NexusError> {
        let audited =
            super::daemon_state::settle_unconfirmed_prompt_receipts(self.store, Some(now)).await?;
        let updated = self
            .store
            .identity_conn()
            .execute(
                &format!(
                    "UPDATE command_intents SET status = 'error', error_json = CASE WHEN kind='plugin.register' THEN ?3 ELSE ?2 END, \
             completed_at = ?1, lease_until = NULL, revision = revision + 1 \
             WHERE status = 'claimed' AND lease_until <= ?1 AND NOT ({PROMPT_RECLAIM_SAFE})"
                ),
                params![now, prompt_uncertain_error_json(), registration_uncertain_error_json()],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated + audited)
    }
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        CommandIntents { store }
    }

    /// Insert a new pending command intent. The command id is caller-provided so submitters can
    /// poll the same row for completion.
    pub async fn insert_pending(&self, row: NewCommandIntent) -> Result<(), NexusError> {
        self.insert_pending_with_caller_validation(row, None, None)
            .await
    }

    /// Insert a new pending command whose caller was resolved by the daemon in `boot_epoch`.
    /// The marker is written in the same SQLite statement as the command acceptance boundary.
    pub async fn insert_pending_with_validated_caller(
        &self,
        row: NewCommandIntent,
        boot_epoch: &str,
    ) -> Result<(), NexusError> {
        self.insert_pending_with_caller_validation(row, Some(boot_epoch), None)
            .await
    }

    /// Commit a group in one statement. Only returned IDs were newly admitted.
    pub async fn insert_validated_group(&self, rows: &mut [NewCommandIntent], boot: &str)
        -> Result<std::collections::HashSet<String>, NexusError>
    {
        let mut values = Vec::with_capacity(rows.len());
        for row in rows {
            normalize_caller_kind(row)?;
            values.push(serde_json::json!([row.command_id, row.kind, row.project, row.caller_name,
                row.caller_session_id, row.caller_agent_id, row.caller_runtime_id,
                row.caller_client_key.as_deref().map(crate::client_key::to_stored),
                row.caller_principal_id, row.caller_kind, row.caller_tier, row.idempotency_key,
                row.request_json, row.created_at]));
        }
        let mut inserted = std::collections::HashSet::new();
        let mut result = self.store.identity_conn().query(
            "INSERT INTO command_intents (command_id, kind, status, project, caller_name,
                caller_session_id, caller_agent_id, caller_runtime_id, caller_client_key,
                caller_principal_id, caller_validated_boot_epoch, caller_kind, caller_tier,
                idempotency_key, request_json, attempts, created_at)
             SELECT value->>0, value->>1, 'pending', value->>2, value->>3, value->>4, value->>5,
                value->>6, value->>7, value->>8, ?2, value->>9, value->>10, value->>11,
                value->>12, 0, value->>13 FROM json_each(?1) WHERE true
             ON CONFLICT(command_id) DO NOTHING RETURNING command_id",
            params![serde_json::Value::Array(values).to_string(), boot]).await.map_err(store_err)?;
        while let Some(row) = result.next().await.map_err(store_err)? {
            inserted.insert(row.get::<String>(0).map_err(store_err)?);
        }
        drop(result);
        if !inserted.is_empty() { self.store.events().command_intent_inserted().signal(); }
        Ok(inserted)
    }

    async fn insert_pending_with_caller_validation(
        &self,
        mut row: NewCommandIntent,
        caller_validated_boot_epoch: Option<&str>,
        caller_device_authority_json: Option<&str>,
    ) -> Result<(), NexusError> {
        normalize_caller_kind(&mut row)?;
        self
            .store
            .identity_conn()
            .execute(
                 "INSERT INTO command_intents (command_id, kind, status, project, caller_name, \
                 caller_session_id, caller_agent_id, caller_runtime_id, caller_client_key, \
                 caller_principal_id, caller_validated_boot_epoch, caller_device_authority_json, \
                 caller_kind, caller_tier, idempotency_key, request_json, result_json, \
                 error_json, attempts, created_at, claimed_at, started_at, lease_until, completed_at) VALUES \
                 (?1, ?2, 'pending', ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, \
                 NULL, NULL, 0, ?16, NULL, NULL, NULL, NULL)",
                params![
                    row.command_id,
                    row.kind,
                    row.project,
                    row.caller_name,
                    row.caller_session_id,
                    row.caller_agent_id,
                    row.caller_runtime_id,
                    row.caller_client_key.as_deref().map(crate::client_key::to_stored),
                    row.caller_principal_id,
                    caller_validated_boot_epoch,
                    caller_device_authority_json,
                    row.caller_kind,
                    row.caller_tier,
                    row.idempotency_key,
                    row.request_json,
                    row.created_at
                ],
            )
            .await
            .map_err(store_err)?;
        self.store.events().command_intent_inserted().signal();
        Ok(())
    }

    /// Insert a command, or resume the existing durable row when a transport reconnect repeats
    /// the exact same caller-provided command id. Reusing an id for a different operation is an
    /// invalid request rather than an implicit dedupe: otherwise a reconnect could observe the
    /// result of a command it did not submit.
    pub async fn insert_pending_or_resume(
        &self,
        row: NewCommandIntent,
    ) -> Result<String, NexusError> {
        self.insert_pending_or_resume_with_caller_validation(row, None, None)
            .await
    }

    /// Insert or resume a command accepted after daemon-side caller validation.
    pub async fn insert_pending_or_resume_with_validated_caller(
        &self,
        row: NewCommandIntent,
        boot_epoch: &str,
    ) -> Result<String, NexusError> {
        self.insert_pending_or_resume_with_caller_validation(row, Some(boot_epoch), None)
            .await
    }

    /// Insert or resume a command accepted with typed remote device authority.
    pub async fn insert_pending_or_resume_with_device_authority(
        &self,
        row: NewCommandIntent,
        device_authority_json: &str,
    ) -> Result<String, NexusError> {
        self.insert_pending_or_resume_with_caller_validation(row, None, Some(device_authority_json))
            .await
    }

    async fn insert_pending_or_resume_with_caller_validation(
        &self,
        mut row: NewCommandIntent,
        caller_validated_boot_epoch: Option<&str>,
        caller_device_authority_json: Option<&str>,
    ) -> Result<String, NexusError> {
        normalize_caller_kind(&mut row)?;
        let command_id = row.command_id.clone();
        if let Some(existing) = self.get(&command_id).await? {
            matching_existing_command_with_validation(
                &existing,
                &row,
                "command id",
                caller_validated_boot_epoch.is_some(),
                caller_device_authority_json,
            )?;
            return self.requeue_failed_notification(&existing, &row).await;
        }
        if row.idempotency_key.is_some() {
            return self
                .insert_pending_idempotent_with_caller_validation(
                    row,
                    caller_validated_boot_epoch,
                    caller_device_authority_json,
                )
                .await;
        }

        match self
            .insert_pending_with_caller_validation(
                row.clone(),
                caller_validated_boot_epoch,
                caller_device_authority_json,
            )
            .await
        {
            Ok(()) => Ok(command_id),
            Err(err) if is_unique_constraint(&err) => match self.get(&command_id).await? {
                Some(existing) => {
                    matching_existing_command_with_validation(
                        &existing,
                        &row,
                        "command id",
                        caller_validated_boot_epoch.is_some(),
                        caller_device_authority_json,
                    )?;
                    self.requeue_failed_notification(&existing, &row).await
                }
                None => Err(err),
            },
            Err(err) => Err(err),
        }
    }

    /// Insert one session prompt under a caller-held ingress serialization boundary.
    /// Existing command/idempotency retries remain resumable even when the target is full;
    /// only a genuinely new pending row consumes capacity.
    pub async fn insert_pending_or_resume_bounded_session_prompt(
        &self,
        row: NewCommandIntent,
        max_pending: i64,
    ) -> Result<String, NexusError> {
        self.insert_pending_or_resume_bounded_session_prompt_with_caller_validation(
            row,
            max_pending,
            None,
            false,
        )
        .await
    }

    /// Bounded prompt insertion with optional explicit retry of a confirmed-failed row.
    pub async fn insert_pending_or_resume_bounded_session_prompt_with_retry(
        &self,
        row: NewCommandIntent,
        max_pending: i64,
        boot_epoch: Option<&str>,
        retry_failed: bool,
    ) -> Result<String, NexusError> {
        self.insert_pending_or_resume_bounded_session_prompt_with_caller_validation(
            row,
            max_pending,
            boot_epoch,
            retry_failed,
        )
        .await
    }

    /// Bounded prompt insertion after daemon-side caller validation.
    pub async fn insert_pending_or_resume_bounded_session_prompt_with_validated_caller(
        &self,
        row: NewCommandIntent,
        max_pending: i64,
        boot_epoch: &str,
    ) -> Result<String, NexusError> {
        self.insert_pending_or_resume_bounded_session_prompt_with_caller_validation(
            row,
            max_pending,
            Some(boot_epoch),
            false,
        )
        .await
    }

    async fn insert_pending_or_resume_bounded_session_prompt_with_caller_validation(
        &self,
        mut row: NewCommandIntent,
        max_pending: i64,
        caller_validated_boot_epoch: Option<&str>,
        retry_failed: bool,
    ) -> Result<String, NexusError> {
        normalize_caller_kind(&mut row)?;
        if max_pending <= 0 {
            return Err(NexusError::Invalid(
                "session command queue capacity must be positive".into(),
            ));
        }
        if row.kind != crate::command_kinds::harness::PROMPT {
            return self
                .insert_pending_or_resume_with_caller_validation(
                    row,
                    caller_validated_boot_epoch,
                    None,
                )
                .await;
        }
        if let Some(existing) = self.get(&row.command_id).await? {
            let matched = matching_existing_command_with_validation(
                &existing,
                &row,
                "command id",
                caller_validated_boot_epoch.is_some(),
                None,
            )?;
            if retry_failed && existing.status == "error" {
                return self
                    .requeue_failed_prompt(&existing, &row, max_pending)
                    .await;
            }
            return Ok(matched);
        }
        if let Some(idempotency_key) = row.idempotency_key.as_deref() {
            if let Some(existing_id) = self
                .find_idempotent_command(
                    &row.project,
                    &row.kind,
                    &row.caller_name,
                    row.caller_session_id.as_deref(),
                    row.caller_client_key.as_deref(),
                    idempotency_key,
                )
                .await?
            {
                let existing = self.get(&existing_id).await?.ok_or_else(|| {
                    store_msg(format!("idempotent command disappeared: {existing_id}"))
                })?;
                let matched = matching_existing_command_with_validation(
                    &existing,
                    &row,
                    "idempotency key",
                    caller_validated_boot_epoch.is_some(),
                    None,
                )?;
                if retry_failed && existing.status == "error" {
                    return self
                        .requeue_failed_prompt(&existing, &row, max_pending)
                        .await;
                }
                return Ok(matched);
            }
        }
        if self.pending_session_prompt_count(&row).await? >= max_pending {
            return Err(NexusError::CommandQueueFull);
        }
        self.insert_pending_or_resume_with_caller_validation(row, caller_validated_boot_epoch, None)
            .await
    }

    async fn requeue_failed_notification(
        &self,
        existing: &CommandIntentRow,
        requested: &NewCommandIntent,
    ) -> Result<String, NexusError> {
        if existing.kind != crate::command_kinds::notification::SEND
            || existing.status != "error"
            || is_delivery_uncertain_error(existing.error_json.as_deref())
        {
            return Ok(existing.command_id.clone());
        }
        // Keep `attempts` intact so retries remain observable; only a definite non-uncertain
        // failure is requeued, while `done` successes are always returned verbatim.
        let updated = self
            .store
            .identity_conn()
            .execute(
                "UPDATE command_intents \
                 SET status = 'pending', error_json = NULL, result_json = NULL, \
                     completed_at = NULL, claimed_at = NULL, started_at = NULL, \
                     lease_until = NULL, created_at = ?2, revision = revision + 1 \
                 WHERE command_id = ?1 AND kind = ?3 AND status = 'error' AND revision = ?4",
                params![
                    existing.command_id.as_str(),
                    requested.created_at,
                    crate::command_kinds::notification::SEND,
                    existing.revision
                ],
            )
            .await
            .map_err(store_err)?;
        if updated == 1 {
            self.store.events().command_intent_inserted().signal();
        }
        Ok(existing.command_id.clone())
    }

    async fn requeue_failed_prompt(
        &self,
        existing: &CommandIntentRow,
        requested: &NewCommandIntent,
        max_pending: i64,
    ) -> Result<String, NexusError> {
        if existing.kind != crate::command_kinds::harness::PROMPT {
            return Ok(existing.command_id.clone());
        }
        if is_delivery_uncertain_error(existing.error_json.as_deref()) {
            return Err(NexusError::Conflict(
                "cannot retry a prompt whose delivery outcome is uncertain".into(),
            ));
        }
        if self.pending_session_prompt_count(requested).await? >= max_pending {
            return Err(NexusError::CommandQueueFull);
        }
        let updated = self
            .store
            .identity_conn()
            .execute(
                "UPDATE command_intents \
                 SET status = 'pending', error_json = NULL, result_json = NULL, \
                     completed_at = NULL, claimed_at = NULL, started_at = NULL, \
                     lease_until = NULL, attempts = 0, created_at = ?2, revision = revision + 1 \
                 WHERE command_id = ?1 AND kind = ?3 AND status = 'error'",
                params![
                    existing.command_id.as_str(),
                    requested.created_at,
                    crate::command_kinds::harness::PROMPT
                ],
            )
            .await
            .map_err(store_err)?;
        if updated == 1 {
            self.store.events().command_intent_inserted().signal();
        }
        Ok(existing.command_id.clone())
    }

    async fn pending_session_prompt_count(
        &self,
        row: &NewCommandIntent,
    ) -> Result<i64, NexusError> {
        let request: serde_json::Value =
            serde_json::from_str(&row.request_json).map_err(store_msg)?;
        let agent_id = request.get("agentId").and_then(serde_json::Value::as_str);
        let name = request.get("name").and_then(serde_json::Value::as_str);
        if agent_id.is_none() && name.is_none() {
            return Err(NexusError::Invalid(
                "session prompt target requires name or agentId".into(),
            ));
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM command_intents WHERE kind = ?1 AND status = 'pending' \
                 AND ((?2 IS NOT NULL AND json_extract(request_json, '$.agentId') = ?2) \
                 OR (?2 IS NULL AND \
                 json_extract(request_json, '$.agentId') IS NULL AND \
                 json_extract(request_json, '$.name') = ?3))",
                params![crate::command_kinds::harness::PROMPT, agent_id, name],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(count) => Ok(get_opt_int(&count, 0)?.unwrap_or_default()),
            None => Ok(0),
        }
    }

    /// Insert a command row, or return the existing command id for the same caller-provided
    /// idempotency key. This is used by retry-prone producer surfaces such as MCP tool calls: a
    /// retried call polls the first row instead of executing a duplicate write.
    pub async fn insert_pending_idempotent(
        &self,
        row: NewCommandIntent,
    ) -> Result<String, NexusError> {
        self.insert_pending_idempotent_with_caller_validation(row, None, None)
            .await
    }

    async fn insert_pending_idempotent_with_caller_validation(
        &self,
        mut row: NewCommandIntent,
        caller_validated_boot_epoch: Option<&str>,
        caller_device_authority_json: Option<&str>,
    ) -> Result<String, NexusError> {
        normalize_caller_kind(&mut row)?;
        let command_id = row.command_id.clone();
        let project = row.project.clone();
        let kind = row.kind.clone();
        let caller_name = row.caller_name.clone();
        let caller_session_id = row.caller_session_id.clone();
        let caller_client_key = row.caller_client_key.clone();
        let idempotency_key = row.idempotency_key.clone();
        if let Some(idempotency_key) = idempotency_key.as_deref() {
            if let Some(existing_id) = self
                .find_idempotent_command(
                    &project,
                    &kind,
                    &caller_name,
                    caller_session_id.as_deref(),
                    caller_client_key.as_deref(),
                    idempotency_key,
                )
                .await?
            {
                let existing = self.get(&existing_id).await?.ok_or_else(|| {
                    store_msg(format!("idempotent command disappeared: {existing_id}"))
                })?;
                matching_existing_command_with_validation(
                    &existing,
                    &row,
                    "idempotency key",
                    caller_validated_boot_epoch.is_some(),
                    caller_device_authority_json,
                )?;
                return self.requeue_failed_notification(&existing, &row).await;
            }
        }
        match self
            .insert_pending_with_caller_validation(
                row.clone(),
                caller_validated_boot_epoch,
                caller_device_authority_json,
            )
            .await
        {
            Ok(()) => return Ok(command_id),
            Err(err) if idempotency_key.is_some() && is_unique_constraint(&err) => {}
            Err(err) => return Err(err),
        }

        let existing_id = self
            .find_idempotent_command(
                &project,
                &kind,
                &caller_name,
                caller_session_id.as_deref(),
                caller_client_key.as_deref(),
                idempotency_key.as_deref().expect("checked above"),
            )
            .await?
            .unwrap_or(command_id);
        let existing = self
            .get(&existing_id)
            .await?
            .ok_or_else(|| store_msg(format!("idempotent command disappeared: {existing_id}")))?;
        matching_existing_command_with_validation(
            &existing,
            &row,
            "idempotency key",
            caller_validated_boot_epoch.is_some(),
            caller_device_authority_json,
        )?;
        self.requeue_failed_notification(&existing, &row).await
    }

    async fn find_idempotent_command(
        &self,
        project: &str,
        kind: &str,
        caller_name: &str,
        caller_session_id: Option<&str>,
        caller_client_key: Option<&str>,
        idempotency_key: &str,
    ) -> Result<Option<String>, NexusError> {
        let session_input = kind == crate::command_kinds::harness::PROMPT
            || kind == crate::command_kinds::harness::STEER;
        // Rows hold the hashed handle; the caller may hand us either form.
        let stored_caller_key = caller_client_key.map(|key| {
            if crate::client_key::is_stored(key) {
                key.to_string()
            } else {
                crate::client_key::hash(key)
            }
        });
        let query = if session_input {
            self.store
                .identity_conn()
                .query(
                    "SELECT command_id FROM command_intents WHERE project = ?1 \
                     AND kind IN (?2, ?3) \
                     AND COALESCE(caller_client_key, caller_session_id, caller_name) = \
                       COALESCE(?4, ?5, ?6) AND idempotency_key = ?7 LIMIT 1",
                    params![
                        project,
                        crate::command_kinds::harness::PROMPT,
                        crate::command_kinds::harness::STEER,
                        stored_caller_key.as_deref(),
                        caller_session_id,
                        caller_name,
                        idempotency_key
                    ],
                )
                .await
        } else {
            self.store
                .identity_conn()
                .query(
                    "SELECT command_id FROM command_intents WHERE project = ?1 AND kind = ?2 \
                     AND COALESCE(caller_client_key, caller_session_id, caller_name) = \
                       COALESCE(?3, ?4, ?5) AND idempotency_key = ?6 LIMIT 1",
                    params![
                        project,
                        kind,
                        stored_caller_key.as_deref(),
                        caller_session_id,
                        caller_name,
                        idempotency_key
                    ],
                )
                .await
        };
        let mut rows = query.map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(get_text(&row, 0)?)),
            None => Ok(None),
        }
    }

    /// Claim the oldest pending or expired command row. Returns `None` when no work is available.
    ///
    /// The single `UPDATE ... RETURNING` statement makes accidental duplicate workers converge:
    /// only the worker that still sees the row as pending/expired transitions it to `claimed`.
    pub async fn claim_next(
        &self,
        now: i64,
        lease_ms: i64,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_matching(now, lease_ms, ClaimFilter::Any)
            .await
    }

    /// Claim the oldest pending or expired command row with the requested kind.
    pub async fn claim_next_kind(
        &self,
        now: i64,
        lease_ms: i64,
        kind: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_matching(now, lease_ms, ClaimFilter::Kind(kind))
            .await
    }

    /// Claim the oldest ready `harness.prompt` row whose target session is not already busy.
    ///
    /// Prompt commands are the only command-intent kind that may run in parallel while still
    /// requiring per-session ordering. This query therefore skips:
    ///
    /// - target sessions that already have a non-expired claimed `harness.prompt` row, and
    /// - target sessions that the harness turn tracker reports as active after command-row
    ///   completion.
    ///
    /// The target name lives in `request_json.name`, so the query resolves it through `sessions`
    /// at claim time. Missing targets are deliberately not skipped; dispatch owns the resulting
    /// validation error.
    pub async fn claim_next_ready_harness_prompt(
        &self,
        now: i64,
        lease_ms: i64,
        active_sessions: &[String],
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_ready_harness_prompt_with_native_queues(now, lease_ms, active_sessions, &[])
            .await
    }

    /// Native operator queues may accept input without waiting behind older unsettled bus
    /// obligations, whether the session currently has an active turn or is idle. The daemon
    /// supplies exact opted-in runtime IDs; startup and command-claim exclusions still apply.
    pub async fn claim_next_ready_harness_prompt_with_native_queues(
        &self,
        now: i64,
        lease_ms: i64,
        active_sessions: &[String],
        native_queue_sessions: &[String],
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_ready_harness_prompt_with_native_queue_predicate(
            now,
            lease_ms,
            active_sessions,
            |session| native_queue_sessions.contains(&session.0),
        )
        .await
    }

    /// Predicate variant of [`claim_next_ready_harness_prompt_with_native_queues`] so the daemon
    /// can evaluate native-queue capability for each resolved target session regardless of whether
    /// that session currently has an active turn.
    pub async fn claim_next_ready_harness_prompt_with_native_queue_predicate<F>(
        &self,
        now: i64,
        lease_ms: i64,
        active_sessions: &[String],
        mut accepts_native_queue: F,
    ) -> Result<Option<CommandIntentRow>, NexusError>
    where
        F: FnMut(&nexus_contracts::SessionId) -> bool,
    {
        for candidate in self
            .claim_candidates(now, crate::command_kinds::harness::PROMPT)
            .await?
        {
            let target = self.resolve_target_session(&candidate).await?;
            if target
                .as_ref()
                .is_some_and(|row| active_sessions.contains(&row.session_id.0))
                || self
                    .has_pending_initial_prompt(&candidate, target.as_ref())
                    .await?
                || (!target
                    .as_ref()
                    .is_some_and(|row| accepts_native_queue(&row.session_id))
                    && self
                        .has_older_unsettled_delivery(&candidate, target.as_ref())
                        .await?)
                || self
                    .has_claimed_prompt_for_target(now, &candidate, target.as_ref())
                    .await?
                || self
                    .has_blocking_compact_for_target(now, &candidate, target.as_ref())
                    .await?
            {
                continue;
            }
            if let Some(claimed) = self
                .claim_command_if_available(&candidate.command_id, now, lease_ms)
                .await?
            {
                return Ok(Some(claimed));
            }
        }
        Ok(None)
    }

    /// Claim the oldest ready `harness.prompt` row for one resolved target session.
    ///
    /// The daemon's per-session prompt actors use this after they own a session lane. The initial
    /// global claim finds work for any idle session; subsequent claims stay keyed to the same
    /// session so one actor cannot steal another session's queue.
    pub async fn claim_next_ready_harness_prompt_for_session(
        &self,
        now: i64,
        lease_ms: i64,
        target_session_id: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_ready_harness_prompt_for_session_with_native_queue(
            now,
            lease_ms,
            target_session_id,
            false,
        )
        .await
    }

    /// Session-actor counterpart of the exact native-queue scheduling exception above.
    pub async fn claim_next_ready_harness_prompt_for_session_with_native_queue(
        &self,
        now: i64,
        lease_ms: i64,
        target_session_id: &str,
        native_queue: bool,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        for candidate in self
            .claim_candidates(now, crate::command_kinds::harness::PROMPT)
            .await?
        {
            let target = self.resolve_target_session(&candidate).await?;
            if target.as_ref().map(|row| row.session_id.0.as_str()) != Some(target_session_id)
                || self
                    .has_pending_initial_prompt(&candidate, target.as_ref())
                    .await?
                || (!native_queue
                    && self
                        .has_older_unsettled_delivery(&candidate, target.as_ref())
                        .await?)
                || self
                    .has_claimed_prompt_for_target(now, &candidate, target.as_ref())
                    .await?
                || self
                    .has_blocking_compact_for_target(now, &candidate, target.as_ref())
                    .await?
            {
                continue;
            }
            if let Some(claimed) = self
                .claim_command_if_available(&candidate.command_id, now, lease_ms)
                .await?
            {
                return Ok(Some(claimed));
            }
        }
        Ok(None)
    }

    /// Claim the oldest ready harness command row whose target session is not boot-pending.
    ///
    /// Used by `harness.warm` and `harness.compact`; they must not run against a session whose
    /// launch initial prompt has not yet been accepted.
    pub async fn claim_next_ready_harness_command(
        &self,
        now: i64,
        lease_ms: i64,
        kind: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_ready_harness_command_excluding(now, lease_ms, kind, &[])
            .await
    }

    /// Claim the oldest pending/expired command of `kind` whose target session is not blocked on an
    /// initial prompt and not listed in `excluded_sessions` (e.g. per-session retry backoff).
    pub async fn claim_next_ready_harness_command_excluding(
        &self,
        now: i64,
        lease_ms: i64,
        kind: &str,
        excluded_sessions: &[String],
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        for candidate in self.claim_candidates(now, kind).await? {
            let target = self.resolve_target_session(&candidate).await?;
            if let Some(session) = target.as_ref() {
                if excluded_sessions.iter().any(|s| s == &session.session_id.0) {
                    continue;
                }
            }
            if self
                .has_pending_initial_prompt(&candidate, target.as_ref())
                .await?
            {
                continue;
            }
            if let Some(claimed) = self
                .claim_command_if_available(&candidate.command_id, now, lease_ms)
                .await?
            {
                return Ok(Some(claimed));
            }
        }
        Ok(None)
    }

    /// Whether at least one pending (or reclaimable) `harness.prompt` command intent currently
    /// targets `session_id`. Used when a setup screen clears so the daemon reserves the composer
    /// lane for a pending Lens prompt before waking held bus deliveries.
    pub async fn has_pending_harness_prompt_for_session(
        &self,
        session_id: &str,
        now: i64,
    ) -> Result<bool, NexusError> {
        for candidate in self
            .claim_candidates(now, crate::command_kinds::harness::PROMPT)
            .await?
        {
            if let Some(target) = self.resolve_target_session(&candidate).await? {
                if target.session_id.0 == session_id {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    async fn claim_candidates(
        &self,
        now: i64,
        kind: &str,
    ) -> Result<Vec<CommandIntentRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM command_intents WHERE kind = ?1 \
                     AND status IN ('pending', 'claimed') \
                     AND (status = 'pending' OR lease_until <= ?2) \
                     AND {PROMPT_RECLAIM_SAFE} \
                     ORDER BY created_at ASC"
                ),
                params![kind, now],
            )
            .await
            .map_err(store_err)?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            candidates.push(row_to_command_intent(&row)?);
        }
        Ok(candidates)
    }

    async fn claim_command_if_available(
        &self,
        command_id: &str,
        now: i64,
        lease_ms: i64,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        // The daemon owns the transport gate while claiming. On split stores,
        // also exclude identity batches until this write cursor is finalized.
        // This introduces no explicit transaction or rollback owner.
        let _identity_guard = self.store.lock_split_identity_write().await;
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "UPDATE command_intents SET status = 'claimed', attempts = attempts + 1, \
                     revision = revision + 1, claimed_at = ?1, started_at = NULL, lease_until = ?2 \
                     WHERE command_id = ?3 AND \
                     (status = 'pending' OR (status = 'claimed' AND lease_until <= ?1)) \
                     AND {PROMPT_RECLAIM_SAFE} AND {PROMPT_RECOVERY_READY} \
                     RETURNING {COLUMNS}"
                ),
                params![now, now + lease_ms, command_id],
            )
            .await
            .map_err(store_err)?;
        let claimed = match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_command_intent(&row)?)),
            None => Ok(None),
        };
        drop(rows);
        if matches!(&claimed, Ok(Some(_))) {
            self.store.notify_command_queue_changed();
        }
        claimed
    }

    pub async fn resolve_target_session(
        &self,
        command: &CommandIntentRow,
    ) -> Result<Option<SessionRow>, NexusError> {
        let request: serde_json::Value =
            serde_json::from_str(&command.request_json).map_err(store_msg)?;
        let sessions = Sessions::new(self.store);
        if let Some(expected_sid) = request
            .get("expectedSessionId")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
        {
            if let Some(session) = sessions
                .find_by_session_id(&nexus_contracts::SessionId(expected_sid.to_string()))
                .await?
            {
                return Ok(Some(session));
            }
        }
        if let Some(agent_id) = request.get("agentId").and_then(serde_json::Value::as_str) {
            if let Some(session) = sessions.active_runtime_session_for_agent(agent_id).await? {
                return Ok(Some(session));
            }
            return sessions.find_by_agent_id(agent_id).await;
        }
        let Some(name) = request.get("name").and_then(serde_json::Value::as_str) else {
            return Ok(None);
        };
        let agents = Agents::new(self.store);
        let parsed = AgentRef::parse(name);
        let project = command.project.trim();
        async fn resolve_scoped_or_global(
            agents: &Agents<'_>,
            project: &str,
            agent_ref: &AgentRef,
        ) -> Result<AgentRow, NexusError> {
            if !project.is_empty() {
                match agents.resolve_ref(project, agent_ref, false).await {
                    Err(NexusError::NotFound(_)) => {}
                    other => return other,
                }
            }
            agents.resolve_ref("", agent_ref, true).await
        }
        let resolved = match resolve_scoped_or_global(&agents, project, &parsed).await {
            Err(NexusError::NotFound(_)) if matches!(parsed, AgentRef::Id(_)) => {
                resolve_scoped_or_global(&agents, project, &AgentRef::Name(name.to_string())).await
            }
            result => result,
        };
        match resolved {
            Ok(agent) => match sessions
                .active_runtime_session_for_agent(&agent.agent_id)
                .await?
            {
                Some(session) => Ok(Some(session)),
                None => sessions.find_by_agent_id(&agent.agent_id).await,
            },
            Err(NexusError::NotFound(_)) => sessions.find_unique_by_name_any_project(name).await,
            Err(error) => Err(error),
        }
    }

    async fn has_pending_initial_prompt(
        &self,
        command: &CommandIntentRow,
        target: Option<&SessionRow>,
    ) -> Result<bool, NexusError> {
        let request: serde_json::Value =
            serde_json::from_str(&command.request_json).map_err(store_msg)?;
        let agent_id = request
            .get("agentId")
            .and_then(serde_json::Value::as_str)
            .or_else(|| target.and_then(|row| row.agent_id.as_deref()));
        let session_id = target
            .map(|row| row.session_id.0.as_str())
            .or_else(|| request.get("expectedSessionId").and_then(serde_json::Value::as_str))
            .or_else(|| request.get("sessionId").and_then(serde_json::Value::as_str));
        // Only an ACTIVE runtime's pending initial prompt may hold back subsequent commands.
        // An orphaned `pending` row from a stopped/superseded runtime must never block a live
        // runtime from claiming prompts or steers.
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT 1 FROM initial_prompt_deliveries ipd \
                 INNER JOIN agent_runtimes r ON r.runtime_id = ipd.runtime_id AND r.active = 1 \
                 WHERE ipd.status = 'pending' AND ( \
                   (?2 IS NOT NULL AND (ipd.session_id = ?2 OR ipd.runtime_id = ?2)) \
                   OR (?2 IS NULL AND ?1 IS NOT NULL AND ipd.agent_id = ?1) \
                 ) LIMIT 1",
                params![agent_id, session_id],
            )
            .await
            .map_err(store_err)?;
        Ok(rows.next().await.map_err(store_err)?.is_some())
    }

    /// Default TTL for unclaimed/unstarted `harness.prompt` and `harness.steer` intents before
    /// moving to the dead-letter queue (1 hour; configurable via `NEXUS_PROMPT_STEER_DLQ_TTL_MS`).
    pub const DEFAULT_PROMPT_STEER_DLQ_TTL_MS: i64 =
        crate::repos::inbox::PROMPT_STEER_DLQ_TTL_MS;

    /// Move unclaimed, unstarted `pending` `harness.prompt` and `harness.steer` rows to the
    /// existing dead-letter queue (`in_flight` + `messages`) when either:
    /// 1. The target runtime is already stopped/dead in `agent_runtimes` (`reason = "runtime_stopped"`), or
    /// 2. The intent has been pending longer than `ttl_ms` (`reason = "undeliverable"`).
    ///
    /// Marks each `command_intents` row `status = 'error'` with `dlqInFlightId` and a sender-visible
    /// reason so Lens can surface Retry / Dismiss (`X`) and never delivers messages days late.
    pub async fn dead_letter_undeliverable_prompt_steers(
        &self,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<Vec<CommandIntentRow>, NexusError> {
        self.dead_letter_undeliverable_prompt_steers_excluding(now_ms, ttl_ms, &[])
            .await
    }

    /// Same as [`Self::dead_letter_undeliverable_prompt_steers`], except sessions in
    /// `restarting_sessions` are exempt from the transient `agent_runtimes.active == 0` DLQ check
    /// while a restart/mode-switch tears down and respawns their runtime. TTL expiration still
    /// applies so stuck commands never linger indefinitely.
    pub async fn dead_letter_undeliverable_prompt_steers_excluding(
        &self,
        now_ms: i64,
        ttl_ms: i64,
        restarting_sessions: &[String],
    ) -> Result<Vec<CommandIntentRow>, NexusError> {
        self.dead_letter_undeliverable_prompt_steers_if(now_ms, ttl_ms, |sid| {
            restarting_sessions.iter().any(|s| s == sid)
        })
        .await
    }

    /// Same as [`Self::dead_letter_undeliverable_prompt_steers`], consulting `is_restarting`
    /// both during the initial scan and again under the split-identity write lock immediately
    /// before moving a row to DLQ so a restart beginning mid-scan never dead-letters queued mail.
    pub async fn dead_letter_undeliverable_prompt_steers_if<F>(
        &self,
        now_ms: i64,
        ttl_ms: i64,
        is_restarting: F,
    ) -> Result<Vec<CommandIntentRow>, NexusError>
    where
        F: Fn(&str) -> bool,
    {
        let cutoff = now_ms.saturating_sub(ttl_ms.max(0));
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM command_intents \
                     WHERE kind IN ('harness.prompt', 'harness.steer') \
                       AND status = 'pending' \
                       AND started_at IS NULL \
                     ORDER BY created_at ASC"
                ),
                (),
            )
            .await
            .map_err(store_err)?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            candidates.push(row_to_command_intent(&row)?);
        }
        drop(rows);

        let mut moved = Vec::new();
        let inbox = crate::repos::Inbox::new(self.store);
        for candidate in candidates {
            let req: serde_json::Value =
                serde_json::from_str(&candidate.request_json).unwrap_or_default();
            let target_sid = req
                .get("expectedSessionId")
                .or_else(|| req.get("sessionId"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let target_agent_id = req
                .get("agentId")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let target_name = req
                .get("name")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            let text = req
                .get("text")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string();
            let client_message_id = req
                .get("clientMessageId")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
                .or_else(|| candidate.idempotency_key.clone());

            let runtime_dead = if let Some(sid) = target_sid.as_deref() {
                if is_restarting(sid) {
                    false
                } else {
                    let mut rt_rows = self
                        .store
                        .identity_conn()
                        .query(
                            "SELECT active FROM agent_runtimes WHERE runtime_id = ?1 LIMIT 1",
                            params![sid],
                        )
                        .await
                        .map_err(store_err)?;
                    match rt_rows.next().await.map_err(store_err)? {
                        Some(r) => r.get::<i64>(0).map_err(store_err)? == 0,
                        None => false,
                    }
                }
            } else {
                false
            };
            let expired_by_ttl = candidate.created_at <= cutoff;
            if !runtime_dead && !expired_by_ttl {
                continue;
            }
            let (reason_code, reason_message) = if runtime_dead {
                (
                    "runtime_stopped",
                    "Message moved to dead-letter queue because the target runtime stopped before delivery.",
                )
            } else {
                (
                    "undeliverable",
                    "Message moved to dead-letter queue after remaining undelivered past the 1-hour limit.",
                )
            };

            let dlq_id = format!("dlq_{}", candidate.command_id);
            let details_json = serde_json::json!({
                "dlqSource": "command_intent",
                "commandId": candidate.command_id,
                "commandKind": candidate.kind,
                "clientMessageId": client_message_id,
                "targetSessionId": target_sid,
                "agentId": target_agent_id,
                "reason": reason_code,
            })
            .to_string();
            let error_json = serde_json::json!({
                "code": -32004,
                "reason": reason_code,
                "dlqInFlightId": dlq_id,
                "message": reason_message,
            })
            .to_string();

            let _identity_guard = self.store.lock_identity_write().await;
            // Revalidate under the write lock so a restart fence acquired mid-scan wins over a
            // stale `active == 0` read and queued mail survives teardown/respawn.
            if !expired_by_ttl && target_sid.as_deref().is_some_and(&is_restarting) {
                continue;
            }
            // When dead-lettering for `runtime_stopped` (not TTL expiry), also require the target
            // runtime to STILL be inactive inside the atomic UPDATE so a restart that completes and
            // flips `active = 1` (and drops its fence) before commit cannot lose queued mail.
            let mut updated_rows = if !expired_by_ttl && runtime_dead {
                let Some(sid) = target_sid.as_deref() else {
                    continue;
                };
                self.store
                    .identity_conn()
                    .query(
                        &format!(
                            "UPDATE command_intents \
                             SET status = 'error', error_json = ?1, completed_at = ?2, \
                                 claimed_at = NULL, lease_until = NULL, revision = revision + 1 \
                             WHERE command_id = ?3 \
                               AND status = 'pending' \
                               AND started_at IS NULL AND {PROMPT_RECOVERY_READY} \
                               AND EXISTS ( \
                                   SELECT 1 FROM agent_runtimes \
                                   WHERE runtime_id = ?4 AND active = 0 \
                               ) \
                             RETURNING {COLUMNS}"
                        ),
                        params![error_json, now_ms, candidate.command_id.clone(), sid],
                    )
                    .await
                    .map_err(store_err)?
            } else {
                self.store
                    .identity_conn()
                    .query(
                        &format!(
                            "UPDATE command_intents \
                             SET status = 'error', error_json = ?1, completed_at = ?2, \
                                 claimed_at = NULL, lease_until = NULL, revision = revision + 1 \
                             WHERE command_id = ?3 \
                               AND status = 'pending' \
                               AND started_at IS NULL AND {PROMPT_RECOVERY_READY} \
                             RETURNING {COLUMNS}"
                        ),
                        params![error_json, now_ms, candidate.command_id.clone()],
                    )
                    .await
                    .map_err(store_err)?
            };
            let updated = match updated_rows.next().await.map_err(store_err)? {
                Some(row) => Some(row_to_command_intent(&row)?),
                None => None,
            };
            drop(updated_rows);
            drop(_identity_guard);

            if let Some(updated_row) = updated {
                let recipient_session = target_sid
                    .clone()
                    .or_else(|| target_agent_id.clone())
                    .unwrap_or_else(|| "unknown".into());
                let _ = inbox
                    .record_dead_letter_entry(crate::repos::inbox::NewDeadLetterRecord {
                        in_flight_id: dlq_id,
                        message_id: format!("dlq_msg_{}", updated_row.command_id),
                        from_name: if updated_row.caller_name.is_empty() {
                            "operator".into()
                        } else {
                            updated_row.caller_name.clone()
                        },
                        recipient_name: target_name,
                        recipient_session,
                        recipient_agent_id: target_agent_id,
                        sender_session_id: updated_row.caller_session_id.clone(),
                        project: updated_row.project.clone(),
                        summary: format!("Undelivered {} ({reason_code})", updated_row.kind),
                        body: text,
                        idempotency_key: client_message_id,
                        metadata_json: Some(details_json.clone()),
                        created_at_ms: updated_row.created_at,
                        dead_lettered_at_ms: now_ms,
                        attempt_count: updated_row.attempts,
                        error_code: reason_code.into(),
                        error_reason: reason_message.into(),
                        error_details_json: details_json,
                    })
                    .await;
                moved.push(updated_row);
            }
        }

        if !moved.is_empty() {
            self.store.notify_command_queue_changed();
            self.store.events().command_intent_completed().signal();
        }
        Ok(moved)
    }

    /// Read-only count and oldest `created_at` of active (`pending` / `claimed`) `harness.prompt`
    /// and `harness.steer` rows targeting `session_id` (or `agent_id`), matching the exact
    /// durable queue state surfaced by Lens's `queue_snapshot`.
    pub async fn pending_harness_queue_summary_for_session(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
    ) -> Result<(u64, Option<i64>), NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT COUNT(*), MIN(created_at) FROM command_intents \
                 WHERE kind IN ('harness.prompt', 'harness.steer') \
                   AND status IN ('pending', 'claimed') \
                   AND json_valid(request_json) \
                   AND ( \
                     json_extract(request_json, '$.expectedSessionId') = ?1 \
                     OR json_extract(request_json, '$.sessionId') = ?1 \
                     OR (?2 IS NOT NULL AND json_extract(request_json, '$.agentId') = ?2) \
                   )",
                params![session_id, agent_id],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok((0, None));
        };
        let count: i64 = row.get(0).map_err(store_err)?;
        let min_ts: Option<i64> = row.get(1).ok();
        Ok((count.max(0) as u64, min_ts))
    }

    /// Preserve accepted ordering across daemon restart.
    ///
    /// The split daemon restores durable delivery obligations into its boot-scoped inbox after
    /// command ingress becomes available. A prompt accepted after one of those messages must stay
    /// queued until the older recipient obligation settles; otherwise the prompt worker can start
    /// a native turn first and the restored bus delivery is appended to that same native turn.
    async fn has_older_unsettled_delivery(
        &self,
        command: &CommandIntentRow,
        target: Option<&SessionRow>,
    ) -> Result<bool, NexusError> {
        if !self.store.has_split_authority() {
            return Ok(false);
        }
        let request: serde_json::Value =
            serde_json::from_str(&command.request_json).map_err(store_msg)?;
        let agent_id = request
            .get("agentId")
            .and_then(serde_json::Value::as_str)
            .or_else(|| target.and_then(|row| row.agent_id.as_deref()));
        let runtime_id = target.map(|row| row.session_id.0.as_str());
        if agent_id.is_none() && runtime_id.is_none() {
            return Ok(false);
        }
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT 1 FROM delivery_obligations
                 WHERE state NOT IN ('delivered', 'rejected', 'error', 'unknown', 'failed')
                   AND created_at <= ?1
                   AND ((?2 IS NOT NULL AND recipient_agent_id = ?2)
                     OR (?3 IS NOT NULL AND recipient_runtime_id = ?3))
                 LIMIT 1",
                params![command.created_at, agent_id, runtime_id],
            )
            .await
            .map_err(store_err)?;
        Ok(rows.next().await.map_err(store_err)?.is_some())
    }

    async fn has_claimed_prompt_for_target(
        &self,
        now: i64,
        candidate: &CommandIntentRow,
        target: Option<&SessionRow>,
    ) -> Result<bool, NexusError> {
        let Some(target_session_id) = target.map(|row| row.session_id.0.as_str()) else {
            return Ok(false);
        };
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM command_intents WHERE kind = ?1 AND status = 'claimed' \
                     AND (lease_until > ?2 OR NOT ({PROMPT_RECLAIM_SAFE})) AND command_id != ?3"
                ),
                params![
                    crate::command_kinds::harness::PROMPT,
                    now,
                    candidate.command_id.as_str()
                ],
            )
            .await
            .map_err(store_err)?;
        let mut active = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            active.push(row_to_command_intent(&row)?);
        }
        for claimed in active {
            if self
                .resolve_target_session(&claimed)
                .await?
                .as_ref()
                .is_some_and(|row| row.session_id.0 == target_session_id)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// True when the same target session has an active (`claimed`, unexpired) `harness.compact`
    /// or a pending `harness.compact` queued before `candidate`. Guarantees a waiting compaction
    /// runs before any prompt that arrived after it and prevents prompts from racing compaction.
    async fn has_blocking_compact_for_target(
        &self,
        now: i64,
        candidate: &CommandIntentRow,
        target: Option<&SessionRow>,
    ) -> Result<bool, NexusError> {
        let Some(target_session_id) = target.map(|row| row.session_id.0.as_str()) else {
            return Ok(false);
        };
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM command_intents WHERE kind = ?1 \
                     AND ((status = 'claimed' AND lease_until > ?2) \
                       OR (status = 'pending' AND (created_at < ?3 \
                           OR (created_at = ?3 AND rowid < (SELECT rowid FROM command_intents WHERE command_id = ?4)))))"
                ),
                params![
                    crate::command_kinds::harness::COMPACT,
                    now,
                    candidate.created_at,
                    candidate.command_id.as_str(),
                ],
            )
            .await
            .map_err(store_err)?;
        let mut compacts = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            compacts.push(row_to_command_intent(&row)?);
        }
        for compact in compacts {
            if self
                .resolve_target_session(&compact)
                .await?
                .as_ref()
                .is_some_and(|row| row.session_id.0 == target_session_id)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Claim the oldest pending or expired command row except the requested kind.
    pub async fn claim_next_except_kind(
        &self,
        now: i64,
        lease_ms: i64,
        kind: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_matching(now, lease_ms, ClaimFilter::ExceptKind(kind))
            .await
    }

    /// Claim the oldest pending or expired command row except two requested kinds.
    pub async fn claim_next_except_two_kinds(
        &self,
        now: i64,
        lease_ms: i64,
        first: &str,
        second: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_matching(now, lease_ms, ClaimFilter::ExceptTwoKinds(first, second))
            .await
    }

    /// Claim the oldest pending or expired command row except four requested kinds.
    pub async fn claim_next_except_four_kinds(
        &self,
        now: i64,
        lease_ms: i64,
        first: &str,
        second: &str,
        third: &str,
        fourth: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_matching(
            now,
            lease_ms,
            ClaimFilter::ExceptFourKinds(first, second, third, fourth),
        )
        .await
    }

    /// Claim the oldest pending or expired command row except five requested kinds.
    pub async fn claim_next_except_five_kinds(
        &self,
        now: i64,
        lease_ms: i64,
        first: &str,
        second: &str,
        third: &str,
        fourth: &str,
        fifth: &str,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        self.claim_next_matching(
            now,
            lease_ms,
            ClaimFilter::ExceptFiveKinds(first, second, third, fourth, fifth),
        )
        .await
    }

    /// Claim the oldest pending or expired command row matching any requested kind.
    pub async fn claim_next_matching_kind_set(
        &self,
        now: i64,
        lease_ms: i64,
        kinds: &[&str],
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        let kinds_json = serde_json::to_string(kinds).map_err(store_msg)?;
        self.claim_next_matching(now, lease_ms, ClaimFilter::KindSet(&kinds_json))
            .await
    }

    /// Claim the oldest pending or expired command row excluding all requested kinds.
    pub async fn claim_next_excluding_kind_set(
        &self,
        now: i64,
        lease_ms: i64,
        kinds: &[&str],
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        let kinds_json = serde_json::to_string(kinds).map_err(store_msg)?;
        self.claim_next_matching(now, lease_ms, ClaimFilter::ExceptKindSet(&kinds_json))
            .await
    }

    async fn claim_next_matching(
        &self,
        now: i64,
        lease_ms: i64,
        filter: ClaimFilter<'_>,
    ) -> Result<Option<CommandIntentRow>, NexusError> {
        // Keep the implicit UPDATE ... RETURNING write entirely inside the
        // split identity gate, including row decoding and statement finalization.
        let _identity_guard = self.store.lock_split_identity_write().await;
        let update = format!("UPDATE command_intents \
             SET status = 'claimed', attempts = attempts + 1, revision = revision + 1, claimed_at = ?1, started_at = NULL, lease_until = ?2 \
             WHERE command_id = ( \
                 SELECT command_id FROM command_intents \
                 WHERE (status = 'pending' OR (status = 'claimed' AND lease_until <= ?1)) \
                 AND {PROMPT_RECLAIM_SAFE} AND {PROMPT_RECOVERY_READY}");
        let suffix = format!(
            ") \
             AND (status = 'pending' OR (status = 'claimed' AND lease_until <= ?1)) \
             AND {PROMPT_RECLAIM_SAFE} RETURNING "
        );
        let sql = match filter {
            ClaimFilter::Any => {
                format!("{update} ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}")
            }
            ClaimFilter::Kind(_) => {
                format!("{update} AND kind = ?3 ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}")
            }
            ClaimFilter::ExceptKind(_) => {
                format!("{update} AND kind != ?3 ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}")
            }
            ClaimFilter::ExceptTwoKinds(_, _) => format!(
                "{update} AND kind NOT IN (?3, ?4) ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}"
            ),
            ClaimFilter::ExceptFourKinds(_, _, _, _) => format!(
                "{update} AND kind NOT IN (?3, ?4, ?5, ?6) ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}"
            ),
            ClaimFilter::ExceptFiveKinds(_, _, _, _, _) => format!(
                "{update} AND kind NOT IN (?3, ?4, ?5, ?6, ?7) ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}"
            ),
            ClaimFilter::KindSet(_) => format!(
                "{update} AND kind IN (SELECT value FROM json_each(?3)) ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}"
            ),
            ClaimFilter::ExceptKindSet(_) => format!(
                "{update} AND kind NOT IN (SELECT value FROM json_each(?3)) ORDER BY created_at ASC LIMIT 1 {suffix}{COLUMNS}"
            ),
        };

        let mut rows = match filter {
            ClaimFilter::Any => {
                self.store
                    .identity_conn()
                    .query(&sql, params![now, now + lease_ms])
                    .await
            }
            ClaimFilter::Kind(kind) | ClaimFilter::ExceptKind(kind) => {
                self.store
                    .identity_conn()
                    .query(&sql, params![now, now + lease_ms, kind])
                    .await
            }
            ClaimFilter::ExceptTwoKinds(first, second) => {
                self.store
                    .identity_conn()
                    .query(&sql, params![now, now + lease_ms, first, second])
                    .await
            }
            ClaimFilter::ExceptFourKinds(first, second, third, fourth) => {
                self.store
                    .identity_conn()
                    .query(
                        &sql,
                        params![now, now + lease_ms, first, second, third, fourth],
                    )
                    .await
            }
            ClaimFilter::ExceptFiveKinds(first, second, third, fourth, fifth) => {
                self.store
                    .identity_conn()
                    .query(
                        &sql,
                        params![now, now + lease_ms, first, second, third, fourth, fifth],
                    )
                    .await
            }
            ClaimFilter::KindSet(kinds_json) | ClaimFilter::ExceptKindSet(kinds_json) => {
                self.store
                    .identity_conn()
                    .query(&sql, params![now, now + lease_ms, kinds_json])
                    .await
            }
        }
        .map_err(store_err)?;
        let claimed = match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_command_intent(&row)?)),
            None => Ok(None),
        };
        drop(rows);
        if matches!(&claimed, Ok(Some(_))) {
            self.store.notify_command_queue_changed();
        }
        claimed
    }

    /// Mark a command as successfully executed and persist the serialized result.
    pub async fn mark_done(
        &self,
        command_id: &str,
        result_json: &str,
        now: i64,
    ) -> Result<(), NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                &format!("UPDATE command_intents SET status = 'done', revision = revision + 1, result_json = ?2, error_json = NULL, \
                 completed_at = ?3, lease_until = NULL WHERE command_id = ?1 AND {GENERIC_SETTLEMENT_SAFE}"),
                params![command_id, result_json, now],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(())
    }

    /// Record the durable transition for other claims. Prompts and steers must use
    /// [`Self::mark_prompt_started_for_claim`] with the complete captured attempt.
    pub async fn mark_started_for_claim(
        &self,
        command_id: &str,
        claimed_at: i64,
        started_at: i64,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                "UPDATE command_intents SET started_at = ?3, revision = revision + 1 WHERE command_id = ?1 \
                 AND status = 'claimed' AND claimed_at = ?2 AND started_at IS NULL \
                 AND kind NOT IN ('harness.prompt', 'harness.steer', 'plugin.register')",
                params![command_id, claimed_at, started_at],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.notify_command_queue_changed();
        }
        Ok(updated > 0)
    }

    /// Return one current, unfinished claim to the durable pending queue when daemon shutdown
    /// wins before the command crosses its external acceptance boundary.
    ///
    /// Armed prompts and steers are excluded; typed nonacceptance requires the full claim.
    /// For these legacy claims the timestamp is the ownership token: a stale worker cannot release a row that a
    /// newer daemon has already reclaimed. Keep `attempts` unchanged so the durable row records
    /// that this daemon owned the claim even though it never reached the external provider.
    pub async fn release_claim_for_shutdown_retry(
        &self,
        command_id: &str,
        claimed_at: i64,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                &format!(
                    "UPDATE command_intents SET status = 'pending', revision = revision + 1, \
                 claimed_at = NULL, started_at = NULL, lease_until = NULL \
                 WHERE command_id = ?1 AND status = 'claimed' AND claimed_at = ?2 \
                 AND {PROMPT_RECLAIM_SAFE}"
                ),
                params![command_id, claimed_at],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_inserted().signal();
        }
        Ok(updated > 0)
    }

    /// Atomically promote one still-pending boundary prompt into the redirect lane.
    ///
    /// The same row, command id, client idempotency key, and request JSON survive. A concurrent
    /// worker claim wins by changing `status` first; this update then returns `false` without
    /// cancelling or inserting anything, so cancel-plus-send duplication is impossible.
    pub async fn promote_pending_prompt_to_steer(
        &self,
        command_id: &str,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                "UPDATE command_intents SET kind = ?2, revision = revision + 1 WHERE command_id = ?1 \
                 AND kind = ?3 AND status = 'pending'",
                params![
                    command_id,
                    crate::command_kinds::harness::STEER,
                    crate::command_kinds::harness::PROMPT
                ],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_inserted().signal();
        }
        Ok(updated > 0)
    }

    /// Cancel one pending prompt without racing a worker claim.
    pub async fn cancel_pending_prompt(
        &self,
        command_id: &str,
        now: i64,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                "UPDATE command_intents SET status = 'cancelled', revision = revision + 1, completed_at = ?2, \
                 lease_until = NULL WHERE command_id = ?1 AND kind = ?3 AND status = 'pending'",
                params![command_id, now, crate::command_kinds::harness::PROMPT],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated > 0)
    }

    /// Mark a command done only if the same claim is still current.
    ///
    /// Command leases make daemon restarts safe by allowing another worker to reclaim expired rows.
    /// A slow worker from the old claim can still finish later; this guarded update prevents that
    /// stale completion from overwriting the result owned by the newer claim.
    pub async fn mark_done_for_claim(
        &self,
        command_id: &str,
        claimed_at: i64,
        result_json: &str,
        now: i64,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                &format!("UPDATE command_intents SET status = 'done', revision = revision + 1, result_json = ?3, error_json = NULL, \
                 completed_at = ?4, lease_until = NULL WHERE command_id = ?1 \
                 AND status = 'claimed' AND claimed_at = ?2 AND {GENERIC_SETTLEMENT_SAFE}"),
                params![command_id, claimed_at, result_json, now],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated > 0)
    }

    /// Mark a command as failed and persist a structured error JSON string.
    pub async fn mark_error(
        &self,
        command_id: &str,
        error_json: &str,
        now: i64,
    ) -> Result<(), NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                &format!("UPDATE command_intents SET status = 'error', revision = revision + 1, error_json = ?2, \
                 completed_at = ?3, lease_until = NULL WHERE command_id = ?1 AND {GENERIC_SETTLEMENT_SAFE}"),
                params![command_id, error_json, now],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(())
    }

    /// Mark a command failed only if the same claim is still current.
    ///
    /// This is the error-side twin of [`Self::mark_done_for_claim`].
    pub async fn mark_error_for_claim(
        &self,
        command_id: &str,
        claimed_at: i64,
        error_json: &str,
        now: i64,
    ) -> Result<bool, NexusError> {
        let updated = self
            .store
            .identity_conn()
            .execute(
                &format!("UPDATE command_intents SET status = 'error', revision = revision + 1, error_json = ?3, \
                 completed_at = ?4, lease_until = NULL WHERE command_id = ?1 \
                 AND status = 'claimed' AND claimed_at = ?2 AND {GENERIC_SETTLEMENT_SAFE}"),
                params![command_id, claimed_at, error_json, now],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated > 0)
    }

    /// Expire claimed `inbox.consume` rows owned by callers whose heartbeat is stale or offline.
    ///
    /// Long-poll consumes are the only command kind that intentionally waits for a wake signal. When
    /// the owning MCP/CLI session died during a daemon restart, re-running those stale rows would
    /// spend the inbox worker's time on consumers that can no longer receive the result. The daemon
    /// calls this before claiming inbox work so live consumers keep the lane.
    pub async fn expire_stale_inbox_consumes(
        &self,
        now: i64,
        heartbeat_ttl_ms: i64,
    ) -> Result<u64, NexusError> {
        let error_json =
            r#"{"message":"stale inbox consumer expired after heartbeat timeout"}"#.to_string();
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM command_intents WHERE kind = ?1 AND status = 'claimed'"
                ),
                params![crate::command_kinds::inbox::CONSUME],
            )
            .await
            .map_err(store_err)?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            candidates.push(row_to_command_intent(&row)?);
        }

        let sessions = Sessions::new(self.store);
        let mut updated = 0;
        for candidate in candidates {
            let session = if let Some(session_id) = candidate.caller_session_id.as_deref() {
                if session_id == "local-operator" {
                    continue;
                }
                sessions
                    .find_by_session_id(&nexus_contracts::SessionId(session_id.to_string()))
                    .await?
            } else if let Some(client_key) = candidate.caller_client_key.as_deref() {
                sessions.find_by_stored_client_key_any_project(client_key).await?
            } else {
                None
            };
            let stale = session.as_ref().is_none_or(|session| {
                session.presence.as_deref().unwrap_or("offline") == "offline"
                    || session
                        .last_heartbeat
                        .is_none_or(|heartbeat| now.saturating_sub(heartbeat) > heartbeat_ttl_ms)
            });
            if !stale {
                continue;
            }
            updated += self
                .store
                .identity_conn()
                .execute(
                    "UPDATE command_intents SET status = 'error', revision = revision + 1, \
                     error_json = ?2, completed_at = ?3, lease_until = NULL \
                     WHERE command_id = ?1 AND status = 'claimed'",
                    params![candidate.command_id, error_json.as_str(), now],
                )
                .await
                .map_err(store_err)?;
        }
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated)
    }

    /// Load one command intent by id.
    pub async fn get(&self, command_id: &str) -> Result<Option<CommandIntentRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                &format!("{SELECT} WHERE command_id = ?1"),
                params![command_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_command_intent(&row)?)),
            None => Ok(None),
        }
    }

    /// Load the current durable command row plus its latest append-only queue cursor.
    pub async fn receipt(
        &self,
        command_id: &str,
    ) -> Result<Option<CommandIntentReceipt>, NexusError> {
        let Some(command) = self.get(command_id).await? else {
            return Ok(None);
        };
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT session_id, (SELECT MAX(seq) FROM command_intent_events WHERE command_id = ?1) FROM command_intent_events \
                 WHERE command_id = ?1 ORDER BY seq LIMIT 1",
                params![command_id],
            )
            .await
            .map_err(store_err)?;
        let event = rows.next().await.map_err(store_err)?;
        let request =
            serde_json::from_str(&command.request_json).unwrap_or(serde_json::Value::Null);
        let original_session = event
            .as_ref()
            .map(|row| get_opt_text(row, 0))
            .transpose()?
            .flatten();
        let session_id = super::command_queue::command_session_binding(
            self.store,
            &request,
            original_session.as_deref(),
        )
        .await?;
        Ok(Some(CommandIntentReceipt {
            command_id: command.command_id,
            status: command.status,
            created_at: command.created_at,
            revision: command.revision,
            session_id,
            seq: match event.as_ref() {
                Some(row) => get_opt_int(row, 1)?.unwrap_or(0),
                None => 0,
            },
        }))
    }

    /// Return scriptable lane depths grouped by command kind.
    pub async fn lane_depths(&self) -> Result<Vec<CommandIntentDepth>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT kind, \
                 SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END), \
                 SUM(CASE WHEN status = 'claimed' THEN 1 ELSE 0 END) \
                 FROM command_intents WHERE status IN ('pending', 'claimed') \
                 GROUP BY kind ORDER BY kind",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(CommandIntentDepth {
                kind: get_text(&row, 0)?,
                pending: get_opt_int(&row, 1)?.unwrap_or(0),
                claimed: get_opt_int(&row, 2)?.unwrap_or(0),
            });
        }
        Ok(out)
    }

    /// Count claimed rows whose lease has expired.
    pub async fn expired_claimed_count(&self, now: i64) -> Result<i64, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM command_intents \
                 WHERE status = 'claimed' AND lease_until IS NOT NULL AND lease_until <= ?1",
                params![now],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(get_opt_int(&row, 0)?.unwrap_or(0)),
            None => Ok(0),
        }
    }

    /// Reap claimed rows whose dispatch boundary did not finish within the daemon's bounded
    /// graceful drain. These rows are externally ambiguous and must not be replayed automatically.
    pub async fn reap_claimed_for_shutdown(&self, now: i64) -> Result<u64, NexusError> {
        let audited = super::daemon_state::recover_prompt_receipts(self.store).await?;
        let error_json = r#"{"message":"daemon shutdown"}"#;
        let uncertain = prompt_uncertain_error_json();
        let updated = self
            .store
            .identity_conn()
            .execute(
                &format!(
                    "UPDATE command_intents SET status = 'error', revision = revision + 1, \
                 error_json = CASE WHEN {PROMPT_RECLAIM_SAFE} THEN ?2 WHEN kind='plugin.register' THEN ?4 ELSE ?3 END, \
                 completed_at = ?1, lease_until = NULL WHERE status = 'claimed'"
                ),
                params![now, error_json, uncertain, registration_uncertain_error_json()],
            )
            .await
            .map_err(store_err)?;
        if updated > 0 {
            self.store.events().command_intent_completed().signal();
        }
        Ok(updated + audited)
    }

    /// Delete terminal command-intent rows older than the caller's retention cutoff.
    ///
    /// `command_intents` is an ingress queue, not durable history. Completed results are only kept
    /// long enough for submitters to observe them; durable domain records live in their domain
    /// tables. Non-terminal rows are never deleted by this maintenance pass.
    pub async fn reap_terminal_older_than(&self, cutoff_timestamp: i64) -> Result<u64, NexusError> {
        let tx = self
            .store
            .begin_identity_write_txn("command_intents_reap_terminal")
            .await?;
        tx.execute(
            "DELETE FROM command_queue_mutations \
             WHERE response_json IS NOT NULL AND created_at <= ?1",
            params![cutoff_timestamp],
        )
        .await?;
        tx.execute(
            &format!(
                "DELETE FROM command_intent_events WHERE command_id IN ( \
               SELECT command_id FROM command_intents \
               WHERE status IN ('done', 'error', 'cancelled') \
                 AND completed_at IS NOT NULL AND completed_at <= ?1 \
                 AND {PROMPT_TERMINAL_REAP_SAFE} \
             )"
            ),
            params![cutoff_timestamp],
        )
        .await?;
        let reaped = tx
            .execute(
                &format!(
                    "DELETE FROM command_intents \
                 WHERE status IN ('done', 'error', 'cancelled') \
                   AND completed_at IS NOT NULL \
                   AND completed_at <= ?1 AND {PROMPT_TERMINAL_REAP_SAFE}"
                ),
                params![cutoff_timestamp],
            )
            .await?;
        tx.commit().await?;
        Ok(reaped)
    }

    /// Delete terminal high-volume inbox subscription rows (`inbox.subscription_next`,
    /// `inbox.subscribe`, `inbox.unsubscribe`) older than `cutoff_timestamp`, bounded to at most
    /// `limit` rows per sweep so maintenance never stalls the identity write lane.
    pub async fn reap_terminal_subscription_next_older_than(
        &self,
        cutoff_timestamp: i64,
        limit: i64,
    ) -> Result<u64, NexusError> {
        if limit <= 0 {
            return Ok(0);
        }
        let tx = self
            .store
            .begin_identity_write_txn("command_intents_reap_subscription_next")
            .await?;
        let kinds = [
            crate::command_kinds::inbox::SUBSCRIPTION_NEXT,
            crate::command_kinds::inbox::SUBSCRIBE,
            crate::command_kinds::inbox::UNSUBSCRIBE,
        ];
        let mut remaining = limit;
        let mut total_reaped = 0u64;
        for kind in kinds {
            if remaining <= 0 {
                break;
            }
            tx.execute(
                "DELETE FROM command_intent_events WHERE command_id IN ( \
                   SELECT command_id FROM command_intents \
                   WHERE kind = ?1 \
                     AND status IN ('done', 'error', 'cancelled') \
                     AND completed_at IS NOT NULL \
                     AND completed_at <= ?2 \
                   ORDER BY completed_at ASC \
                   LIMIT ?3 \
                 )",
                params![kind, cutoff_timestamp, remaining],
            )
            .await?;
            let reaped = tx
                .execute(
                    "DELETE FROM command_intents \
                     WHERE command_id IN ( \
                       SELECT command_id FROM command_intents \
                       WHERE kind = ?1 \
                         AND status IN ('done', 'error', 'cancelled') \
                         AND completed_at IS NOT NULL \
                         AND completed_at <= ?2 \
                       ORDER BY completed_at ASC \
                       LIMIT ?3 \
                     )",
                    params![kind, cutoff_timestamp, remaining],
                )
                .await?;
            total_reaped = total_reaped.saturating_add(reaped);
            remaining = remaining.saturating_sub(i64::try_from(reaped).unwrap_or(i64::MAX));
        }
        tx.commit().await?;
        Ok(total_reaped)
    }
}

enum ClaimFilter<'a> {
    Any,
    Kind(&'a str),
    ExceptKind(&'a str),
    ExceptTwoKinds(&'a str, &'a str),
    ExceptFourKinds(&'a str, &'a str, &'a str, &'a str),
    ExceptFiveKinds(&'a str, &'a str, &'a str, &'a str, &'a str),
    KindSet(&'a str),
    ExceptKindSet(&'a str),
}

// For every prompt or steer delivery, `started_at` is a conservative may-have-attempted fence,
// NOT proof of native acceptance. Persist it before invoking admission. A lost response or
// expired lease cannot prove zero effect, so no claim path may replay an armed row. Other
// commands retain their existing reclaim behavior. This lives in the identity store and thus
// survives replacement of the daemon's boot-scoped transport database.
const ARM_CURRENT_CLAIM_SQL: &str = "UPDATE command_intents SET started_at=?4,revision=revision+1 \
    WHERE command_id=?1 AND claimed_at=?2 AND attempts=?3 AND status='claimed' \
    AND started_at IS NULL AND lease_until>?4 AND lease_until=?5 AND kind=?6";

pub fn registration_uncertain_error_json() -> String {
    serde_json::json!({ "code": nexus_contracts::codes::DELIVERY_UNCERTAIN,
        "message": "Registration outcome is unknown; private files may exist. Do not automatically retry." }).to_string()
}

// The startup plan and command intents live on the same identity connection.
// Check inside the claim / terminal UPDATE so a concurrent boot cannot turn
// temporary absence into a delivery failure. Explicit operator stops win.
const PROMPT_RECOVERY_READY: &str = r#"
CASE WHEN kind IN ('harness.prompt', 'harness.steer') AND json_valid(request_json)
THEN NOT EXISTS (
    SELECT 1 FROM daemon_state plan, json_each(plan.value, '$.candidates') candidate
    WHERE plan.key = 'startup_revive_state'
      AND json_extract(plan.value, '$.boot_epoch') = (SELECT value FROM daemon_state WHERE key = 'boot_epoch')
      AND json_extract(candidate.value, '$.state') IN ('pending', 'in_progress')
      AND CASE WHEN coalesce(json_extract(request_json, '$.expectedSessionId'), json_extract(request_json, '$.sessionId')) IS NOT NULL
          THEN json_extract(candidate.value, '$.runtime_id') =
               coalesce(json_extract(request_json, '$.expectedSessionId'), json_extract(request_json, '$.sessionId'))
          ELSE json_extract(candidate.value, '$.agent_id') = json_extract(request_json, '$.agentId') END
      AND NOT EXISTS (
          SELECT 1 FROM daemon_state stopped, json_each(stopped.value, '$.entries') entry
          WHERE stopped.key = 'startup_revive_operator_stopped'
            AND (json_extract(entry.value, '$.runtime_id') = json_extract(candidate.value, '$.runtime_id')
              OR json_extract(entry.value, '$.agent_id') = json_extract(candidate.value, '$.agent_id'))
      )
) ELSE 1 END"#;

const PROMPT_RECLAIM_SAFE: &str =
    "NOT (kind IN ('harness.prompt', 'harness.steer', 'plugin.register') \
    AND started_at IS NOT NULL)";

const GENERIC_SETTLEMENT_SAFE: &str = "NOT ((kind IN ('harness.prompt', 'harness.steer') \
    AND (started_at IS NOT NULL OR COALESCE(json_extract(CASE WHEN json_valid(request_json) THEN request_json ELSE '{}' END, '$.delivery') = 'auto', 0))) \
    OR (kind = 'plugin.register' AND started_at IS NOT NULL))";

// Unknown delivery remains an unresolved obligation. Removing its receipt would allow a
// reconnect with the same id to create a new send. Known outcomes retain normal retention.
const PROMPT_TERMINAL_REAP_SAFE: &str = "NOT (kind IN ('harness.prompt', 'harness.steer', 'plugin.register') \
    AND COALESCE(json_extract(CASE WHEN json_valid(error_json) THEN error_json ELSE '{}' END, '$.code') = -32011, 0))";

fn prompt_uncertain_error_json() -> String {
    serde_json::json!({
        "code": nexus_contracts::codes::DELIVERY_UNCERTAIN,
        "message": "Delivery outcome is unknown; the agent may have received this message. Do not automatically retry."
    }).to_string()
}

/// Canonical `error_json` persisted when an operator prompt is interrupted before reply.
pub fn interrupted_prompt_error_json() -> String {
    serde_json::json!({
        "code": -32004,
        "reason": "interrupted",
        "message": "prompt interrupted before reply",
    })
    .to_string()
}

/// Canonical `result_json` persisted when an operator prompt is interrupted before reply.
pub fn interrupted_prompt_result_json(
    session_id: &str,
    request_json: &str,
    accepted: bool,
) -> String {
    let mut receipt = serde_json::json!({
        "accepted": accepted,
        "delivered": false,
        "interrupted": true,
        "answered": false,
        "status": "interrupted",
        "sessionId": session_id,
    });
    if let Some(client_message_id) = serde_json::from_str::<serde_json::Value>(request_json)
        .ok()
        .and_then(|value| {
            value
                .get("clientMessageId")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
        })
    {
        receipt["clientMessageId"] = serde_json::json!(client_message_id);
    }
    receipt.to_string()
}

const COLUMNS: &str = "command_id, kind, status, project, caller_name, caller_session_id, \
     caller_agent_id, caller_runtime_id, caller_client_key, caller_principal_id, \
     caller_validated_boot_epoch, caller_device_authority_json, caller_kind, caller_tier, \
     idempotency_key, request_json, result_json, error_json, attempts, revision, created_at, claimed_at, started_at, lease_until, \
     completed_at";

const SELECT: &str = "SELECT command_id, kind, status, project, caller_name, caller_session_id, \
     caller_agent_id, caller_runtime_id, caller_client_key, caller_principal_id, \
     caller_validated_boot_epoch, caller_device_authority_json, caller_kind, caller_tier, \
     idempotency_key, request_json, result_json, error_json, attempts, revision, created_at, claimed_at, started_at, lease_until, \
     completed_at FROM command_intents";

fn row_to_command_intent(row: &libsql::Row) -> Result<CommandIntentRow, NexusError> {
    let caller_kind = canonical_caller_kind(get_opt_text(row, 12)?)?;
    Ok(CommandIntentRow {
        command_id: get_text(row, 0)?,
        kind: get_text(row, 1)?,
        status: get_text(row, 2)?,
        project: get_text(row, 3)?,
        caller_name: get_text(row, 4)?,
        caller_session_id: get_opt_text(row, 5)?,
        caller_agent_id: get_opt_text(row, 6)?,
        caller_runtime_id: get_opt_text(row, 7)?,
        caller_client_key: get_opt_text(row, 8)?,
        caller_principal_id: get_opt_text(row, 9)?,
        caller_validated_boot_epoch: get_opt_text(row, 10)?,
        caller_device_authority_json: get_opt_text(row, 11)?,
        caller_kind,
        caller_tier: get_opt_text(row, 13)?,
        idempotency_key: get_opt_text(row, 14)?,
        request_json: get_text(row, 15)?,
        result_json: get_opt_text(row, 16)?,
        error_json: get_opt_text(row, 17)?,
        attempts: get_opt_int(row, 18)?.unwrap_or(0),
        revision: get_opt_int(row, 19)?.unwrap_or(1),
        created_at: get_opt_int(row, 20)?.unwrap_or(0),
        claimed_at: get_opt_int(row, 21)?,
        started_at: get_opt_int(row, 22)?,
        lease_until: get_opt_int(row, 23)?,
        completed_at: get_opt_int(row, 24)?,
    })
}

fn normalize_caller_kind(row: &mut NewCommandIntent) -> Result<(), NexusError> {
    row.caller_kind = canonical_caller_kind(row.caller_kind.take())?;
    Ok(())
}

fn canonical_caller_kind(value: Option<String>) -> Result<Option<String>, NexusError> {
    value
        .map(|value| {
            entity_kind::parse(&value)
                .map(|(locality, kind)| entity_kind::dotted(locality, kind))
                .ok_or_else(|| NexusError::Invalid(format!("unknown stored caller kind {value:?}")))
        })
        .transpose()
}

fn is_unique_constraint(err: &NexusError) -> bool {
    err.to_string().contains("UNIQUE constraint failed")
}

fn matching_existing_command(
    existing: &CommandIntentRow,
    requested: &NewCommandIntent,
    identity: &str,
) -> Result<String, NexusError> {
    let matches = matching_idempotent_kind(&existing.kind, &requested.kind)
        && existing.project == requested.project
        && existing.caller_session_id == requested.caller_session_id
        && existing.caller_agent_id == requested.caller_agent_id
        && existing.caller_runtime_id == requested.caller_runtime_id
        && same_optional_handle(
            existing.caller_client_key.as_deref(),
            requested.caller_client_key.as_deref(),
        )
        && existing.caller_principal_id == requested.caller_principal_id
        && existing.caller_kind == requested.caller_kind
        && existing.caller_tier == requested.caller_tier
        && existing.idempotency_key == requested.idempotency_key
        && matching_caller_and_request(existing, requested);
    if matches {
        Ok(existing.command_id.clone())
    } else {
        Err(NexusError::Invalid(format!(
            "{identity} already belongs to a different command request"
        )))
    }
}

fn matching_caller_and_request(existing: &CommandIntentRow, requested: &NewCommandIntent) -> bool {
    if existing.caller_name == requested.caller_name
        && existing.request_json == requested.request_json
    {
        return true;
    }
    matching_renamed_delegated_peer_request(existing, requested)
        || matching_legacy_peer_delivery_failure_request(existing, requested)
}

/// Allow an upgraded `peer.delivery.failure` retry (7-field body) to recover an already-persisted
/// pre-upgrade `5760ea0d` command row that carried `"uncertainReceipt": true`, provided caller,
/// idempotency key, target, and every remaining payload field match exactly.
fn matching_legacy_peer_delivery_failure_request(
    existing: &CommandIntentRow,
    requested: &NewCommandIntent,
) -> bool {
    if existing.kind != crate::command_kinds::notification::SEND
        || requested.kind != crate::command_kinds::notification::SEND
        || existing.project != "default"
        || requested.project != "default"
        || existing.caller_name != PEER_DELIVERY_FAILURE_SOURCE
        || requested.caller_name != PEER_DELIVERY_FAILURE_SOURCE
        || existing.caller_agent_id.is_some()
        || requested.caller_agent_id.is_some()
        || existing.caller_client_key.is_some()
        || requested.caller_client_key.is_some()
        || existing.caller_runtime_id != existing.caller_session_id
        || existing.caller_principal_id != existing.caller_session_id
        || existing.caller_session_id != requested.caller_session_id
        || existing.caller_tier.as_deref() != Some("agent")
        || requested.caller_tier.as_deref() != Some("agent")
        || existing.caller_kind.as_deref()
            != Some(
                entity_kind::dotted(
                    nexus_contracts::Locality::Trusted,
                    nexus_contracts::Kind::Notification,
                )
                .as_str(),
            )
        || requested.caller_kind != existing.caller_kind
        || existing.idempotency_key != requested.idempotency_key
    {
        return false;
    }
    let Some((_, report_id)) = existing
        .caller_session_id
        .as_deref()
        .and_then(parse_peer_delivery_identity)
    else {
        return false;
    };
    let (Ok(existing_json), Ok(requested_json)) = (
        serde_json::from_str::<serde_json::Value>(&existing.request_json),
        serde_json::from_str::<serde_json::Value>(&requested.request_json),
    ) else {
        return false;
    };
    let Some(mut existing_body) = parse_peer_delivery_failure_request(
        &existing_json,
        report_id,
        existing.idempotency_key.as_deref(),
        true,
    ) else {
        return false;
    };
    let Some(requested_body) = parse_peer_delivery_failure_request(
        &requested_json,
        report_id,
        requested.idempotency_key.as_deref(),
        false,
    ) else {
        return false;
    };
    if existing_body.remove("uncertainReceipt") != Some(serde_json::Value::Bool(true)) {
        return false;
    }
    if existing_body != requested_body {
        return false;
    }
    let (Some(mut existing_obj), Some(requested_obj)) = (
        existing_json.as_object().cloned(),
        requested_json.as_object(),
    ) else {
        return false;
    };
    let Some(requested_body_raw) = requested_obj.get("body").cloned() else {
        return false;
    };
    existing_obj.insert("body".into(), requested_body_raw);
    &existing_obj == requested_obj
}

/// Allow a delegated peer command retry whose immutable link namespace and sender match,
/// when only the human-readable peer link label (`@<label>` and `metadata.peer` display fields)
/// changed across a link rename between the original commit and the retry.
fn matching_renamed_delegated_peer_request(
    existing: &CommandIntentRow,
    requested: &NewCommandIntent,
) -> bool {
    if existing.project != "default"
        || existing.caller_agent_id.is_some()
        || existing.caller_client_key.is_some()
        || existing.caller_runtime_id != existing.caller_session_id
        || existing.caller_tier.as_deref() != Some("agent")
    {
        return false;
    }
    if !matches!(
        existing.caller_kind.as_deref().and_then(entity_kind::parse),
        Some((
            nexus_contracts::Locality::Trusted,
            nexus_contracts::Kind::Human | nexus_contracts::Kind::Agent
        ))
    ) {
        return false;
    }
    let Some((session_ns, _)) = existing
        .caller_session_id
        .as_deref()
        .and_then(parse_peer_identity)
    else {
        return false;
    };
    let Some((principal_ns, _)) = existing
        .caller_principal_id
        .as_deref()
        .and_then(parse_peer_identity)
    else {
        return false;
    };
    if session_ns != principal_ns {
        return false;
    }
    let Some((existing_sender, existing_label)) = parse_qualified_peer_name(&existing.caller_name)
    else {
        return false;
    };
    let Some((requested_sender, requested_label)) =
        parse_qualified_peer_name(&requested.caller_name)
    else {
        return false;
    };
    if existing_sender != requested_sender || existing_label == requested_label {
        return false;
    }
    if existing.request_json == requested.request_json {
        return true;
    }
    if existing.kind != crate::command_kinds::message_post::SEND
        || requested.kind != crate::command_kinds::message_post::SEND
    {
        return false;
    }
    let (Ok(mut existing_json), Ok(requested_json)) = (
        serde_json::from_str::<serde_json::Value>(&existing.request_json),
        serde_json::from_str::<serde_json::Value>(&requested.request_json),
    ) else {
        return false;
    };
    normalize_peer_send_request_label(
        &mut existing_json,
        session_ns,
        existing_sender,
        existing_label,
        requested_label,
    ) && existing_json == requested_json
}

fn normalize_peer_send_request_label(
    value: &mut serde_json::Value,
    link_namespace: &str,
    sender: &str,
    existing_label: &str,
    requested_label: &str,
) -> bool {
    let Some(peer) = value
        .as_object_mut()
        .and_then(|obj| obj.get_mut("metadata"))
        .and_then(serde_json::Value::as_object_mut)
        .and_then(|meta| meta.get_mut("peer"))
        .and_then(serde_json::Value::as_object_mut)
    else {
        return false;
    };
    if peer.get("originLinkId").and_then(serde_json::Value::as_str) != Some(link_namespace) {
        return false;
    }
    if peer.get("originNode").and_then(serde_json::Value::as_str) != Some(existing_label) {
        return false;
    }
    peer.insert(
        "originNode".into(),
        serde_json::Value::String(requested_label.to_string()),
    );

    if let Some(from_qualified_val) = peer.get("fromQualified") {
        let Some(from_qualified) = from_qualified_val.as_str() else {
            return false;
        };
        let from_name = match peer.get("fromName") {
            Some(val) => {
                let Some(name) = val.as_str() else {
                    return false;
                };
                name
            }
            None => sender,
        };
        if from_name != sender || from_qualified != format!("{from_name}@{existing_label}") {
            return false;
        }
        peer.insert(
            "fromQualified".into(),
            serde_json::Value::String(format!("{from_name}@{requested_label}")),
        );
    }

    let Some(via) = peer
        .get_mut("via")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return false;
    };
    let mut replaced_via = false;
    for hop in via.iter_mut() {
        let Some(hop_str) = hop.as_str() else {
            return false;
        };
        if hop_str == existing_label {
            *hop = serde_json::Value::String(requested_label.to_string());
            replaced_via = true;
        }
    }
    replaced_via
}

fn matching_existing_command_with_validation(
    existing: &CommandIntentRow,
    requested: &NewCommandIntent,
    identity: &str,
    require_validated_caller: bool,
    caller_device_authority_json: Option<&str>,
) -> Result<String, NexusError> {
    let command_id = matching_existing_command(existing, requested, identity)?;
    if require_validated_caller && existing.caller_validated_boot_epoch.is_none() {
        return Err(NexusError::Invalid(format!(
            "{identity} belongs to a command without daemon-validated caller authority"
        )));
    }
    if existing.caller_device_authority_json.as_deref() != caller_device_authority_json {
        return Err(NexusError::Invalid(format!(
            "{identity} already belongs to a command with different device authority"
        )));
    }
    Ok(command_id)
}

fn matching_idempotent_kind(existing: &str, requested: &str) -> bool {
    if existing == requested {
        return true;
    }
    let is_session_input = |kind: &str| {
        kind == crate::command_kinds::harness::PROMPT
            || kind == crate::command_kinds::harness::STEER
    };
    is_session_input(existing) && is_session_input(requested)
}

fn is_delivery_uncertain_error(error_json: Option<&str>) -> bool {
    error_json
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| value.get("code").and_then(serde_json::Value::as_i64))
        == Some(i64::from(nexus_contracts::codes::DELIVERY_UNCERTAIN))
}

fn same_optional_handle(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => crate::client_key::same_handle(a, b),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stale_notification_retry_does_not_clear_intervening_uncertain_error() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        let repo = CommandIntents::new(&store);

        let make_notify = |command_id: &str, created_at: i64| NewCommandIntent {
            command_id: command_id.to_string(),
            kind: crate::command_kinds::notification::SEND.to_string(),
            project: "default".to_string(),
            caller_name: "notice-job".to_string(),
            caller_session_id: Some("s_notice".to_string()),
            caller_agent_id: None,
            caller_runtime_id: Some("s_notice".to_string()),
            caller_client_key: Some("ck_notice".to_string()),
            caller_principal_id: None,
            caller_kind: Some("notification".to_string()),
            caller_tier: Some("agent".to_string()),
            idempotency_key: Some("notice:cas:1".to_string()),
            request_json: serde_json::json!({
                "target": { "kind": "agent", "agentId": "a_target" },
                "source": "notice-job",
                "body": "cas race check",
                "idempotencyKey": "notice:cas:1"
            })
            .to_string(),
            created_at,
        };

        assert_eq!(
            repo.insert_pending_idempotent(make_notify("cmd_cas", 100))
                .await
                .unwrap(),
            "cmd_cas"
        );
        let claim1 = repo.claim_next(101, 5_000).await.unwrap().unwrap();
        assert!(repo
            .mark_error_for_claim(
                "cmd_cas",
                claim1.claimed_at.unwrap(),
                r#"{"code":-32004,"message":"not found: agent id"}"#,
                102,
            )
            .await
            .unwrap());

        // Both concurrent retries read the same definite-error snapshot.
        let stale_snapshot = repo.get("cmd_cas").await.unwrap().unwrap();
        assert_eq!(stale_snapshot.status, "error");
        let stale_rev = stale_snapshot.revision;

        // Winner A requeues, claims, and settles with DELIVERY_UNCERTAIN.
        let retry_a = make_notify("cmd_cas_a", 200);
        repo.requeue_failed_notification(&stale_snapshot, &retry_a)
            .await
            .unwrap();
        let claim2 = repo.claim_next(201, 5_000).await.unwrap().unwrap();
        let uncertain_err = format!(
            r#"{{"code":{},"message":"delivery outcome uncertain"}}"#,
            nexus_contracts::codes::DELIVERY_UNCERTAIN
        );
        assert!(repo
            .mark_error_for_claim("cmd_cas", claim2.claimed_at.unwrap(), &uncertain_err, 202)
            .await
            .unwrap());
        let after_a = repo.get("cmd_cas").await.unwrap().unwrap();
        assert!(after_a.revision > stale_rev);

        // Stale retry B still holds the earlier definite-error snapshot and must NOT clear it.
        let retry_b = make_notify("cmd_cas_b", 203);
        repo.requeue_failed_notification(&stale_snapshot, &retry_b)
            .await
            .unwrap();
        let after_b = repo.get("cmd_cas").await.unwrap().unwrap();
        assert_eq!(after_b.status, "error");
        assert_eq!(after_b.revision, after_a.revision);
        assert_eq!(after_b.attempts, 2);
        assert_eq!(after_b.error_json.as_deref(), Some(uncertain_err.as_str()));
    }
}
