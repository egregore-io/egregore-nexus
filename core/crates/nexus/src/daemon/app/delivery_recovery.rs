//! Bounded pre-injection recovery for durable recipient rows.
//!
//! Harness injection attempts have separate settlement semantics. This shard only tracks failures
//! that happen while establishing a recipient transport, before user input can cross that boundary.

use super::*;
use nexus_contracts::{GatewayProjectionEffect, GatewayProjectionKind, MessageId};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeliveryObligationPayload {
    message: Message,
    #[serde(default)]
    delivery_timing: nexus_contracts::DeliveryTiming,
    #[serde(default)]
    bus_envelope: Option<serde_json::Value>,
    #[serde(default)]
    retry_at: Option<i64>,
}

fn decode_delivery_obligation(
    payload: &str,
) -> Result<DeliveryObligationPayload, serde_json::Error> {
    serde_json::from_str(payload).or_else(|_| {
        serde_json::from_str::<Message>(payload).map(|message| DeliveryObligationPayload {
            message,
            delivery_timing: nexus_contracts::DeliveryTiming::default(),
            bus_envelope: None,
            retry_at: None,
        })
    })
}

impl AppState {
    /// Emit the committed Gateway `delivery.settled` projection for one settled recipient row and
    /// discard boot-scoped transport residue once every recipient is complete.
    pub(crate) async fn project_delivery_settlement_for_message(
        &self,
        message_id: &nexus_contracts::MessageId,
        session: &SessionId,
    ) {
        let inbox = Inbox::new(&self.store);
        match inbox.gateway_delivery_effect(message_id, session).await {
            Ok(Some(effect)) => {
                self.ws.project(effect.clone()).await;
                if let Err(error) = inbox.discard_projected_delivery_effect(&effect).await {
                    tracing::error!(
                        target: "nexus::delivery",
                        %error,
                        %session,
                        message = %message_id,
                        "failed to discard projected boot-scoped delivery row"
                    );
                }
            }
            Ok(None) => tracing::error!(
                target: "nexus::delivery",
                %session,
                message = %message_id,
                "terminal delivery row committed without a projection snapshot"
            ),
            Err(error) => tracing::error!(
                target: "nexus::delivery",
                %error,
                %session,
                message = %message_id,
                "failed to build committed delivery projection"
            ),
        }
    }

    /// Emit committed Gateway `delivery.settled` projections for all settled rows of one recipient.
    pub(crate) async fn project_delivery_settlements_for_recipient(&self, session: &SessionId) {
        let inbox = Inbox::new(&self.store);
        match inbox.gateway_delivery_effects_for_recipient(session).await {
            Ok(effects) => {
                self.project_delivery_effects_and_discard(&inbox, effects)
                    .await
            }
            Err(error) => tracing::error!(
                target: "nexus::delivery",
                %error,
                %session,
                "failed to build recipient delivery projections"
            ),
        }
    }

    /// Emit committed Gateway `delivery.settled` projections for exact `in_flight` row ids.
    pub(crate) async fn project_delivery_settlements_for_ids(&self, in_flight_ids: &[String]) {
        if in_flight_ids.is_empty() {
            return;
        }
        let inbox = Inbox::new(&self.store);
        match inbox.gateway_delivery_effects_for_ids(in_flight_ids).await {
            Ok(effects) => {
                self.project_delivery_effects_and_discard(&inbox, effects)
                    .await
            }
            Err(error) => tracing::error!(
                target: "nexus::delivery",
                %error,
                "failed to build batch delivery projections"
            ),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn project_delivery_settlement_for_message_for_test(
        &self,
        message_id: &nexus_contracts::MessageId,
        session: &SessionId,
    ) {
        self.project_delivery_settlement_for_message(message_id, session)
            .await;
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn project_delivery_settlements_for_recipient_for_test(&self, session: &SessionId) {
        self.project_delivery_settlements_for_recipient(session)
            .await;
    }

    async fn project_delivery_effects_and_discard(
        &self,
        inbox: &Inbox<'_>,
        effects: Vec<GatewayProjectionEffect>,
    ) {
        for effect in effects {
            self.ws.project(effect.clone()).await;
            if let Err(error) = inbox.discard_projected_delivery_effect(&effect).await {
                tracing::error!(
                    target: "nexus::delivery",
                    %error,
                    event_id = %effect.event_id,
                    "failed to discard projected boot-scoped delivery row"
                );
            }
        }
    }

    /// Settle one accepted delivery immediately when its durable agent identity is explicitly
    /// dead. This check must run before pull-consumer and harness ownership routing: DEAD is a
    /// terminal identity fact, not a transport-selection hint.
    pub(crate) async fn settle_delivery_if_target_dead(
        &self,
        message_id: &nexus_contracts::MessageId,
        target: &SessionRow,
        reason: &str,
        source: &str,
    ) -> bool {
        let Some(agent_id) = target.agent_id.as_deref() else {
            return false;
        };
        let is_dead = Agents::new(&self.store)
            .lifecycle_for_id(agent_id)
            .await
            .ok()
            .and_then(|(state, _)| state)
            .as_deref()
            == Some("dead");
        if !is_dead {
            return false;
        }

        let details = serde_json::json!({ "source": source }).to_string();
        match Inbox::new(&self.store)
            .mark_delivery_error(
                message_id,
                &target.session_id,
                nexus_store::repos::inbox::TARGET_DEAD_ERROR_CODE,
                reason,
                Some(&details),
            )
            .await
        {
            Ok(changed) if changed > 0 => {
                self.notify_local_senders_for_settled_messages(
                    &target.session_id,
                    std::slice::from_ref(message_id),
                    nexus_store::repos::inbox::TARGET_DEAD_ERROR_CODE,
                    reason,
                )
                .await;
                self.project_delivery_settlement_for_message(message_id, &target.session_id)
                    .await;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::error!(
                    target: "nexus::delivery",
                    %error,
                    message = %message_id,
                    session = %target.session_id,
                    "failed to persist dead-target delivery error"
                );
            }
        }
        true
    }

    /// Emit terminal `delivery.settled` (`state = "error"`, `errorCode = "recipient_purged"`)
    /// Gateway projection events so senders immediately see that queued/pending messages to a
    /// purged agent failed rather than staying silently unsettled forever (T-1778).
    pub(crate) async fn project_purged_recipient_settlements(
        &self,
        obligations: &[nexus_store::repos::PurgedDeliveryObligation],
        source: &str,
    ) {
        let occurred_at = now();
        for ob in obligations {
            let attempt = ob.attempt.max(1);
            let in_flight_id = ob
                .in_flight_id
                .clone()
                .unwrap_or_else(|| format!("{}:{}", ob.message_id, ob.recipient_agent_id));
            self.ws
                .project(GatewayProjectionEffect {
                    event_id: format!(
                        "delivery:{in_flight_id}:{attempt}:error"
                    ),
                    occurred_at,
                    kind: GatewayProjectionKind::DeliverySettled,
                    payload: serde_json::json!({
                        "inFlightId": in_flight_id,
                        "messageId": ob.message_id,
                        "recipientSessionId": ob.recipient_runtime_id,
                        "recipientAgentId": ob.recipient_agent_id,
                        "state": "error",
                        "attempt": attempt,
                        "deliveredAt": serde_json::Value::Null,
                        "ackedAt": serde_json::Value::Null,
                        "failedAt": occurred_at,
                        "errorCode": nexus_store::repos::RECIPIENT_PURGED_ERROR_CODE,
                        "errorReason": nexus_store::repos::RECIPIENT_PURGED_ERROR_REASON,
                        "errorDetails": serde_json::json!({ "source": source }),
                    }),
                })
                .await;
        }
    }

    /// Safe one-time boot migration (T-1778): prune orphaned `identity_sessions` and settle
    /// orphaned `delivery_obligations` left behind by earlier agent purges, projecting
    /// `delivery.settled` (`recipient_purged`) to Gateway before boot restoration runs.
    pub async fn reconcile_purged_agent_orphans_once(
        &self,
    ) -> Result<nexus_store::repos::OrphanPurgeCleanupReport, NexusError> {
        let report = DeliveryObligations::new(&self.store)
            .migrate_purged_agent_orphans_once(now())
            .await?;
        if !report.already_migrated {
            if !report.settled_obligations.is_empty() {
                self.project_purged_recipient_settlements(
                    &report.settled_obligations,
                    "purged_agent_orphan_migration",
                )
                .await;
            }
            if report.pruned_identity_sessions > 0 || !report.settled_obligations.is_empty() {
                tracing::info!(
                    target: "nexus::boot",
                    pruned_identity_sessions = report.pruned_identity_sessions,
                    settled_obligations = report.settled_obligations.len(),
                    "completed one-time purged-agent orphan cleanup migration (T-1778)"
                );
            }
        }
        Ok(report)
    }

    /// Rebuild boot-scoped message and inbox rows from the minimal persistent delivery journal.
    ///
    /// This is deliberately idempotent within one boot: the message row is inserted once and the
    /// inbox has a unique message/recipient edge. The persistent obligation remains authoritative
    /// until the normal delivery state machine settles and removes it.
    pub async fn restore_unsettled_delivery_obligations_once(&self) -> Result<usize, NexusError> {
        // Legacy single-store embeddings keep their pending inbox rows in place across this path;
        // only the split daemon reconstructs volatile transport from the continuity journal.
        if !self.store.has_split_authority() {
            return Ok(0);
        }
        let obligations = DeliveryObligations::new(&self.store).pending().await?;
        let sessions = Sessions::new(&self.store);
        let mut restored = 0;

        for obligation in obligations {
            // T-1333 Seam 2: consult neutral session_bindings first.
            let binding = nexus_store::repos::SessionBindings::new(&self.store)
                .get(&obligation.recipient_agent_id)
                .await?;
            if let Some(ref b) = binding {
                if b.status == nexus_store::repos::SessionBindingStatus::Archived {
                    let _ = DeliveryObligations::new(&self.store)
                        .dead_letter_for_archived_agent(&obligation.recipient_agent_id, now())
                        .await?;
                    continue;
                }
            }
            // A durable recipient edge does not require a live runtime. External agents have
            // no runtime capsule to reconstruct, but their accepted obligations must still age
            // into the normal timeout state machine without fabricating registration/presence.
            let stable_agent = binding.is_some()
                || nexus_store::repos::Agents::new(&self.store)
                    .find_by_id(&obligation.recipient_agent_id)
                    .await?
                    .is_some();
            let mut verified_runtime = None;
            if let Some(ref b) = binding {
                if b.status == nexus_store::repos::SessionBindingStatus::Active {
                    if let Some(ref active_sid) = b.active_session_id {
                        let runtime = SessionId(active_sid.clone());
                        if sessions.find_by_session_id(&runtime).await?.is_some() {
                            verified_runtime = Some(runtime);
                        }
                    }
                }
            } else if let Some(runtime_id) = obligation.recipient_runtime_id.as_deref() {
                let runtime = SessionId(runtime_id.to_string());
                if let Some(row) = sessions.find_by_session_id(&runtime).await? {
                    if (stable_agent
                        && row.agent_id.as_deref() == Some(obligation.recipient_agent_id.as_str()))
                        || (!stable_agent
                            && runtime_id == obligation.recipient_agent_id
                            && row.agent_id.is_none())
                    {
                        verified_runtime = Some(runtime);
                    }
                }
            }
            if !stable_agent && verified_runtime.is_none() {
                tracing::warn!(
                    target: "nexus::delivery",
                    message_id = %obligation.message_id,
                    agent_id = %obligation.recipient_agent_id,
                    "pending continuity row has no verified recipient owner; preserving it without injection"
                );
                continue;
            }
            if obligation.state == "injecting" {
                let session = obligation
                    .recipient_runtime_id
                    .as_deref()
                    .unwrap_or(&obligation.recipient_agent_id);
                let harness = nexus_store::repos::AgentRuntimes::new(&self.store)
                    .find_by_runtime_id(session)
                    .await?
                    .map(|runtime| runtime.harness)
                    .unwrap_or_else(|| "unknown".into());
                nexus_store::repos::daemon_state::record_delivery_unknown(
                    &self.store,
                    &obligation.message_id,
                    session,
                    &harness,
                    "daemon restarted before the native input receipt settled",
                )
                .await?;
                let attempt = obligation.attempt.max(1);
                let occurred_at = now();
                self.ws
                    .project(GatewayProjectionEffect {
                        event_id: format!(
                            "delivery:{}:{}:{attempt}:unknown",
                            obligation.message_id, obligation.recipient_agent_id
                        ),
                        occurred_at,
                        kind: GatewayProjectionKind::DeliverySettled,
                        payload: serde_json::json!({
                            "inFlightId": format!("{}:{}", obligation.message_id, obligation.recipient_agent_id),
                            "messageId": obligation.message_id,
                            "recipientSessionId": obligation.recipient_runtime_id,
                            "recipientAgentId": obligation.recipient_agent_id,
                            "state": "unknown",
                            "attempt": attempt,
                            "deliveredAt": serde_json::Value::Null,
                            "ackedAt": serde_json::Value::Null,
                            "failedAt": occurred_at,
                            "errorCode": nexus_store::repos::inbox::DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE,
                            "errorReason": "daemon restarted before the native input receipt settled",
                            "errorDetails": serde_json::json!({ "source": "daemon_restart_obligation" }),
                        }),
                    })
                    .await;
                DeliveryObligations::new(&self.store)
                    .remove(&obligation.message_id, &obligation.recipient_agent_id)
                    .await?;
                continue;
            }
            let payload = match decode_delivery_obligation(&obligation.payload_json) {
                Ok(payload) => payload,
                Err(error) => {
                    tracing::error!(
                        target: "nexus::delivery",
                        message_id = %obligation.message_id,
                        agent_id = %obligation.recipient_agent_id,
                        %error,
                        "pending continuity payload is malformed; preserving it without injection"
                    );
                    continue;
                }
            };
            if payload.message.id.0 != obligation.message_id {
                tracing::error!(
                    target: "nexus::delivery",
                    message_id = %obligation.message_id,
                    "pending continuity payload has a mismatched message identity; preserving it without injection"
                );
                continue;
            }
            self.restore_agent_input(
                payload,
                &obligation.recipient_agent_id,
                stable_agent,
                verified_runtime,
                obligation.created_at,
                false,
            )
            .await?;
            restored += 1;
        }
        Ok(restored)
    }

    /// Immediately wake and rebind pending deliveries for `agent_id` onto a newly attached session
    /// (called by `session_binding.set`).
    pub(crate) async fn wake_pending_obligations_for_agent(
        &self,
        agent_id: &str,
        session_id: &SessionId,
    ) -> Result<usize, NexusError> {
        let mut woken = 0usize;
        if self.store.has_split_authority() {
            let obligations = DeliveryObligations::new(&self.store)
                .pending_for_agent(agent_id)
                .await?;
            for obligation in obligations {
                if obligation.state != "pending" {
                    continue;
                }
                let Ok(payload) = decode_delivery_obligation(&obligation.payload_json) else {
                    continue;
                };
                if payload.message.id.0 != obligation.message_id {
                    continue;
                }
                self.restore_agent_input(
                    payload,
                    agent_id,
                    true,
                    Some(session_id.clone()),
                    obligation.created_at,
                    false,
                )
                .await?;
                woken += 1;
            }
        }
        let rebound = Inbox::new(&self.store)
            .rebind_pending_for_agent(agent_id, session_id)
            .await?;
        woken = woken.max(rebound as usize);
        if let Some(wiring) = &self.loop_wiring {
            wiring.ring(session_id);
        }
        Ok(woken)
    }

    /// Materialize just the requeued consumer's fresh position, never a second copy
    /// of an unrelated live delivery. The durable journal is already committed.
    pub(crate) async fn rehydrate_requeued_agent(
        &self,
        message_id: &str,
        agent_id: &str,
    ) -> Result<(), NexusError> {
        let store_err = |e: libsql::Error| NexusError::Store(e.to_string());
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT payload_json, created_at, recipient_runtime_id FROM delivery_obligations
             WHERE message_id = ?1 AND recipient_agent_id = ?2 AND state = 'pending'",
                libsql::params![message_id, agent_id],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            // A replay of the requeue callback cannot reopen an already settled attempt.
            return Ok(());
        };
        let raw = row.get::<String>(0).map_err(store_err)?;
        let created_at = row.get::<i64>(1).map_err(store_err)?;
        let runtime = row.get::<Option<String>>(2).map_err(store_err)?;
        drop(rows);
        let payload = decode_delivery_obligation(&raw)
            .map_err(|error| NexusError::Store(error.to_string()))?;
        if payload.message.id.0 != message_id {
            return Err(NexusError::Invalid(
                "requeued delivery does not match agent".into(),
            ));
        }
        if Agents::new(&self.store)
            .find_by_id(agent_id)
            .await?
            .is_none()
        {
            // Legacy session-only recipients have no durable agent to follow. A
            // replacement identity must never inherit a prior session's delivery.
            let session = SessionId(agent_id.into());
            if runtime.as_deref() != Some(agent_id)
                || !Sessions::new(&self.store)
                    .find_by_session_id(&session)
                    .await?
                    .is_some_and(|row| row.agent_id.is_none() && row.is_agent())
            {
                return Err(NexusError::Invalid(
                    "requeued delivery does not match session".into(),
                ));
            }
            self.restore_agent_input(
                payload,
                agent_id,
                false,
                Some(session.clone()),
                created_at,
                true,
            )
            .await?;
            if let Some(wiring) = &self.loop_wiring {
                wiring.ring(&session);
            }
            return Ok(());
        }
        let agent = AgentId(agent_id.into());
        let project = payload.message.project.0.clone();
        self.hold_cold_dm_target(None, Some(&agent)).await;
        self.restore_agent_input(payload, agent_id, true, None, created_at, true)
            .await?;
        self.wake_dm_agent(None, Some(agent), project, MessageId(message_id.into()));
        Ok(())
    }

    async fn restore_agent_input(
        &self,
        payload: DeliveryObligationPayload,
        recipient: &str,
        stable_agent: bool,
        verified_runtime: Option<SessionId>,
        admitted_at: i64,
        requeued: bool,
    ) -> Result<(), NexusError> {
        let message = payload.message;
        let messages = nexus_store::repos::Messages::new(&self.store);
        let inbox = Inbox::new(&self.store);
        if messages
            .get(&message.project.0, &message.id)
            .await?
            .is_none()
        {
            messages
                .insert_with_agents(&message, None, stable_agent.then_some(recipient))
                .await?;
        }
        if let Some(mut envelope) = payload.bus_envelope {
            if !envelope.is_object() {
                return Err(NexusError::Invalid("invalid persisted bus envelope".into()));
            }
            envelope["acceptedAt"] = admitted_at.into();
            self.store.conn.execute(
                    "UPDATE messages SET metadata_json = json_set(COALESCE(metadata_json,'{}'), '$.busEnvelope', json(?2))
                     WHERE message_id = ?1",
                    libsql::params![message.id.0.clone(), envelope.to_string()],
                ).await.map_err(|e| NexusError::Store(e.to_string()))?;
        }
        if requeued {
            self.store
                .conn
                .execute(
                    "DELETE FROM in_flight WHERE message_id = ?1
                       AND (recipient_agent_id = ?2 OR
                            (recipient_agent_id IS NULL AND recipient_session = ?2 AND ?3 = 0))
                       AND state = 'error' AND error_code IS NOT 'delivery_outcome_unknown'",
                    libsql::params![message.id.0.clone(), recipient, stable_agent as i64],
                )
                .await
                .map_err(|e| NexusError::Store(e.to_string()))?;
        }
        // Deduplicate any surviving `transport.db` pending/notified row for the same
        // `(message_id, recipient)` whose `recipient_session` differs from the target session
        // (including `NULL` agent-only rows that must rebind to a verified runtime, across runtime
        // rebirth, or legacy session-keyed rows), so boot restore never inserts a second copy or
        // leaves a stale `NULL` row blocking `INSERT OR IGNORE`.
        let target_session_key: Option<&str> = verified_runtime.as_ref().map(|rt| rt.0.as_str());
        self.store
            .conn
            .execute(
                "DELETE FROM in_flight
                 WHERE message_id = ?1
                   AND state IN ('pending', 'notified')
                   AND recipient_session IS NOT ?2
                   AND (recipient_agent_id = ?3
                        OR (recipient_agent_id IS NULL AND recipient_session = ?3))",
                libsql::params![message.id.0.clone(), target_session_key, recipient],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;

        if let Some(runtime) = verified_runtime {
            inbox
                .enqueue_with_timing(&message.id, &runtime, payload.delivery_timing)
                .await?;
        } else if stable_agent {
            inbox
                .enqueue_for_agent_with_timing(&message.id, recipient, payload.delivery_timing)
                .await?;
        }
        if let Some(at) = payload.retry_at.or(requeued.then_some(admitted_at)) {
            self.store
                .conn
                .execute(
                    "UPDATE in_flight SET bus_requeued_at=?3 WHERE message_id=?1
                 AND coalesce(recipient_agent_id,recipient_session)=?2",
                    libsql::params![message.id.0.clone(), recipient, at],
                )
                .await
                .map_err(|e| NexusError::Store(e.to_string()))?;
        }
        Ok(())
    }

    /// Return an active pending-respawn backoff entry for integration verification.
    #[doc(hidden)]
    pub fn pending_respawn_backoff_for(
        &self,
        session: &SessionId,
        now_ms: i64,
    ) -> Option<PendingRespawnBackoff> {
        self.pending_respawn_backoff
            .lock()
            .expect("pending respawn backoff map poisoned")
            .get(session)
            .copied()
            .filter(|state| state.next_retry_at > now_ms)
    }

    /// Clear process-local pending-respawn backoff state.
    #[doc(hidden)]
    pub fn clear_pending_respawn_backoff(&self, session: &SessionId) {
        self.pending_respawn_backoff
            .lock()
            .expect("pending respawn backoff map poisoned")
            .remove(session);
    }

    /// Record one pending-recipient respawn failure and return its retry state.
    #[doc(hidden)]
    pub fn record_pending_respawn_failure(
        &self,
        session: &SessionId,
        now_ms: i64,
    ) -> PendingRespawnBackoff {
        let mut map = self
            .pending_respawn_backoff
            .lock()
            .expect("pending respawn backoff map poisoned");
        let failures = map
            .get(session)
            .map(|state| state.failures.saturating_add(1))
            .unwrap_or(1);
        let state = PendingRespawnBackoff {
            failures,
            next_retry_at: now_ms + pending_respawn_delay_ms(failures),
        };
        map.insert(session.clone(), state);
        state
    }

    /// Preserve a pre-injection delivery while a non-dead recipient is bootstrapping.
    ///
    /// Failures one and two only advance process-local backoff. Failure three records the durable
    /// terminal outcome. `message_id=None` settles all pending rows for boot recovery; a concrete
    /// message settles only the route that triggered this wake.
    pub(crate) async fn record_revive_failure_or_terminalize(
        &self,
        message_id: Option<&nexus_contracts::MessageId>,
        session: &SessionId,
        reason: &str,
        source: &str,
    ) -> PendingRespawnBackoff {
        let backoff = self.record_pending_respawn_failure(session, now());
        let terminal = backoff.failures >= PENDING_RESPAWN_TOMBSTONE_FAILURES;
        if terminal {
            let details = serde_json::json!({
                "source": source,
                "reviveFailures": backoff.failures,
            })
            .to_string();
            let settled_messages = match message_id {
                Some(message_id) => Inbox::new(&self.store)
                    .mark_delivery_error(
                        message_id,
                        session,
                        TARGET_UNREACHABLE_ERROR_CODE,
                        reason,
                        Some(&details),
                    )
                    .await
                    .map(|changed| {
                        if changed > 0 {
                            vec![message_id.clone()]
                        } else {
                            Vec::new()
                        }
                    }),
                None => {
                    Inbox::new(&self.store)
                        .mark_recipient_pending_error_returning_messages(
                            session,
                            TARGET_UNREACHABLE_ERROR_CODE,
                            reason,
                            Some(&details),
                        )
                        .await
                }
            };
            match settled_messages {
                Ok(settled) if !settled.is_empty() => {
                    self.notify_local_senders_for_settled_messages(
                        session,
                        &settled,
                        TARGET_UNREACHABLE_ERROR_CODE,
                        reason,
                    )
                    .await;
                    match message_id {
                        Some(message_id) => {
                            self.project_delivery_settlement_for_message(message_id, session)
                                .await;
                        }
                        None => {
                            self.project_delivery_settlements_for_recipient(session)
                                .await;
                        }
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(
                        target: "nexus::delivery",
                        %error,
                        %session,
                        failures = backoff.failures,
                        "failed to persist exhausted revive delivery outcome"
                    );
                }
            }
        }
        tracing::warn!(
            target: "nexus::revive",
            %session,
            failures = backoff.failures,
            next_retry_at = backoff.next_retry_at,
            terminal,
            source,
            reason,
            "pre-injection recipient revive failed"
        );
        backoff
    }

    /// Notify active local senders for non-notification, non-remote DM/thread messages whose
    /// deliveries just settled with a terminal pre-injection error. Must run BEFORE
    /// `project_delivery_settlement*` because settlement projection deletes settled `messages` rows.
    pub(crate) async fn notify_local_senders_for_settled_messages(
        &self,
        recipient_session: &SessionId,
        message_ids: &[MessageId],
        code: &str,
        reason: &str,
    ) {
        if message_ids.is_empty() {
            return;
        }
        let sender_rows = match nexus_store::repos::Messages::new(&self.store)
            .local_failure_notice_senders(message_ids)
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::delivery",
                    %error,
                    recipient = %recipient_session,
                    "failed to resolve local senders for settled delivery failure"
                );
                return;
            }
        };
        if sender_rows.is_empty() {
            return;
        }

        let mut by_project: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        for (project, from_name) in sender_rows {
            by_project.entry(project).or_default().push(from_name);
        }

        let events: Arc<dyn nexus_contracts::EventSink> = self
            .loop_wiring
            .as_ref()
            .map(|w| w.events.clone())
            .unwrap_or_else(|| Arc::new(self.ws.clone()));
        let wake = self.loop_wiring.as_ref().map(|w| (&w.registry, &w.bell));

        for (project, senders) in by_project {
            let default_project = if project.is_empty() {
                self.project.as_str()
            } else {
                project.as_str()
            };
            nexus_dispatch::notify_terminal_delivery_failure_to_senders(
                recipient_session,
                &self.store,
                &events,
                wake,
                default_project,
                &senders,
                code,
                reason,
            )
            .await;
        }
    }
}
