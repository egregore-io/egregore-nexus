//! Canonical continuity and operator notification for one owned-paste recovery key.
use async_trait::async_trait;
use nexus_common::now;
use nexus_contracts::{ports::BusPort, Caller, NotifySendRequest, NotifyTarget, SessionId, Tier};
use nexus_pty::bus_paste::{BusPasteAttempt, BusPasteOutcome, BusPasteRecovery};
use nexus_store::{
    repos::bus_paste_recovery::{BusPasteRecoveries, PasteRetryClaim, PasteRetryOutcome},
    Store,
};
use std::sync::Arc;
use std::time::Duration;

pub(crate) struct PasteRecoveryReporter {
    store: Arc<Store>,
    bus: Arc<dyn BusPort>,
    notice_target: Option<String>,
    flushing: tokio::sync::Mutex<()>,
}
impl PasteRecoveryReporter {
    pub(crate) fn new(
        store: Arc<Store>,
        bus: Arc<dyn BusPort>,
        notice_target: Option<String>,
    ) -> Self {
        Self {
            store,
            bus,
            notice_target,
            flushing: tokio::sync::Mutex::new(()),
        }
    }
}
fn claim(attempt: &BusPasteAttempt) -> PasteRetryClaim {
    PasteRetryClaim {
        runtime_id: attempt.recipient.0.clone(),
        message_ids: attempt.message_ids.iter().map(|id| id.0.clone()).collect(),
        owner: attempt.owner.clone(),
        human_sequence: attempt.human_sequence,
        cols: attempt.cols,
        rows: attempt.rows,
        at_ms: attempt.at_ms,
    }
}
#[async_trait]
impl BusPasteRecovery for PasteRecoveryReporter {
    async fn claim(&self, attempt: &BusPasteAttempt) -> Result<(), String> {
        BusPasteRecoveries::new(&self.store).claim(claim(attempt)).await.map(|_| ())
            .map_err(|error| {
                tracing::warn!(runtime_id=%attempt.recipient.0, %error, "refused automatic Enter recovery claim");
                "automatic Enter was not attempted: recovery claim unavailable or already consumed".into()
            })
    }
    async fn outcome(
        &self,
        attempt: &BusPasteAttempt,
        outcome: BusPasteOutcome,
    ) -> Result<(), String> {
        let outcome = match outcome {
            BusPasteOutcome::NotNeeded => PasteRetryOutcome::NotNeeded,
            BusPasteOutcome::EnterSent => PasteRetryOutcome::EnterSent,
            BusPasteOutcome::Accepted => PasteRetryOutcome::Accepted,
            BusPasteOutcome::Aborted => PasteRetryOutcome::Aborted,
            BusPasteOutcome::Uncertain => PasteRetryOutcome::Uncertain,
        };
        BusPasteRecoveries::new(&self.store).outcome(&claim(attempt), outcome, now()).await
            .map_err(|error| {
                tracing::warn!(runtime_id=%attempt.recipient.0, %error, "automatic Enter outcome checkpoint failed");
                "automatic Enter outcome is uncertain; no further automatic input is permitted".into()
            })
    }
    async fn flush_notices(&self) {
        let Ok(_flush) = self.flushing.try_lock() else {
            return;
        };
        let repo = BusPasteRecoveries::new(&self.store);
        let record = match repo.notices(now()).await {
            Ok(records) => match records.into_iter().next() {
                Some(record) => record,
                None => return,
            },
            Err(error) => {
                tracing::warn!(%error, "paste recovery notice read failed");
                return;
            }
        };
        let target_name = if let Some(configured) = self
            .notice_target
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            configured.to_string()
        } else {
            let agents = nexus_store::repos::Agents::new(&self.store);
            let owner_from_agent = agents
                .find_by_id(&record.agent_id)
                .await
                .ok()
                .flatten()
                .and_then(|row| row.owner_name)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            if let Some(owner) = owner_from_agent {
                owner
            } else if let Some(human_owner) = agents
                .find_human_owner()
                .await
                .ok()
                .flatten()
                .and_then(|row| row.name)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            {
                human_owner
            } else {
                "operator".to_string()
            }
        };
        let actor = record.agent_name.as_deref().unwrap_or(&record.agent_id);
        let outcome = match record.outcome {
            PasteRetryOutcome::Aborted => {
                "stopped before the recovery key because its ownership evidence changed"
            }
            PasteRetryOutcome::Claimed => {
                "has an abandoned recovery claim; whether the recovery key was sent is unknown"
            }
            _ => "did not confirm this input's native acceptance after the recovery key",
        };
        let body = format!("Bus paste recovery for {actor} ({}, runtime {}, PTY owner {}) at {} {outcome}. Messages: {}. Further automatic input is stopped; inspect the existing terminal before acting.", record.agent_id, record.claim.runtime_id, record.claim.owner, record.claim.at_ms, record.claim.message_ids.join(", "));
        let caller = Caller {
            session: SessionId("s_daemon_paste_recovery".into()),
            agent_id: None,
            name: "daemon-paste-recovery".into(),
            tier: Tier::Admin,
            project: "default".into(),
            locality: Default::default(),
            access: None,
            principal_id: None,
        };
        // One bounded notice per maintenance pass. Canonical dedup covers commit-before-timeout
        // and crash-before-ack, so retry never duplicates operator mail or terminal input.
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            self.bus.notify(
                &caller,
                NotifySendRequest {
                    target: NotifyTarget::Name {
                        name: target_name.into(),
                    },
                    source: Some("daemon-paste-recovery".into()),
                    body,
                    idempotency_key: Some(format!("bus-paste-recovery:{}", record.claim.id())),
                    quiet: false,
                },
            ),
        )
        .await;
        if matches!(result, Ok(Ok(_))) {
            if let Err(error) = repo.notice_accepted(&record.claim, now()).await {
                tracing::warn!(%error, "paste recovery notice accepted but checkpoint remains owed");
            }
        }
    }
}
