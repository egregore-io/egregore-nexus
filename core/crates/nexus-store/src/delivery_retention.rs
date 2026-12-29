//! T-1868. Per-daemon delivery and history retention, loaded from
//! $NEXUS_HOME/retention.json. No process-global mutable configuration.
use crate::Store;
use serde::Deserialize;
use std::{
    io,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const HOUR_MS: i64 = 3_600_000;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(untagged)]
pub enum HistoryWindow {
    Hours(NonZeroU32),
    Permanent(Keep),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
pub enum Keep {
    #[serde(rename = "keep")]
    Always,
}

impl HistoryWindow {
    fn cutoff(self, now: i64) -> Option<i64> {
        match self {
            Self::Permanent(_) => None,
            Self::Hours(h) => Some(now.saturating_sub(i64::from(h.get()) * HOUR_MS)),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct DeliveryRetention {
    pub dm_cleanup_on_delivery: bool,
    pub channel_subscriber_cap_hours: u32,
    pub thread_retention: HistoryWindow,
    pub dm_retention: HistoryWindow,
    pub topic_retention: HistoryWindow,
    pub notification_retention: HistoryWindow,
    pub receipt_retention: HistoryWindow,
}

impl Default for DeliveryRetention {
    fn default() -> Self {
        Self {
            dm_cleanup_on_delivery: true,
            channel_subscriber_cap_hours: 72,
            thread_retention: HistoryWindow::Permanent(Keep::Always),
            dm_retention: HistoryWindow::Permanent(Keep::Always),
            topic_retention: HistoryWindow::Permanent(Keep::Always),
            notification_retention: HistoryWindow::Permanent(Keep::Always),
            receipt_retention: HistoryWindow::Permanent(Keep::Always),
        }
    }
}

impl DeliveryRetention {
    pub fn channel_cap_ms(self) -> i64 {
        i64::from(self.channel_subscriber_cap_hours) * HOUR_MS
    }

    fn parse(bytes: &[u8]) -> io::Result<Self> {
        if bytes.iter().copied().find(|b| !b.is_ascii_whitespace()) != Some(b'{') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "retention.json must be an object",
            ));
        }
        let config: Self = serde_json::from_slice(bytes).map_err(|e| {
            // Don't log arbitrary strings from malformed documents.
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "invalid retention.json at line {}, column {}",
                    e.line(),
                    e.column()
                ),
            )
        })?;
        if config.channel_subscriber_cap_hours == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "channel_subscriber_cap_hours must be a positive integer",
            ));
        }
        Ok(config)
    }
}

impl Store {
    pub fn delivery_retention(&self) -> DeliveryRetention {
        *self
            .delivery_policy
            .read()
            .unwrap_or_else(|p| p.into_inner())
    }

    fn publish_retention(&self, config: DeliveryRetention, startup: bool) {
        *self
            .delivery_policy
            .write()
            .unwrap_or_else(|p| p.into_inner()) = config;
        tracing::info!(target: "nexus_store::retention",
            startup, dm_cleanup_on_delivery = config.dm_cleanup_on_delivery,
            channel_subscriber_cap_hours = config.channel_subscriber_cap_hours,
            thread_retention = ?config.thread_retention,
            dm_retention = ?config.dm_retention,
            topic_retention = ?config.topic_retention,
            notification_retention = ?config.notification_retention,
            receipt_retention = ?config.receipt_retention,
            "history.retention.effective");
    }
}

async fn read(path: &Path, allow_missing: bool) -> io::Result<Option<DeliveryRetention>> {
    use tokio::io::AsyncReadExt;
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(err) if allow_missing && err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    const LIMIT: u64 = 16 * 1024;
    let mut bytes = Vec::new();
    file.take(LIMIT + 1).read_to_end(&mut bytes).await?;
    if bytes.len() as u64 > LIMIT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "retention.json exceeds 16 KiB",
        ));
    }
    DeliveryRetention::parse(&bytes).map(Some)
}

/// Dropping the daemon guard cancels the timer even during shutdown.
pub struct RetentionWatch(tokio::task::JoinHandle<()>);

impl Drop for RetentionWatch {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Result of one retention sweep tick, including any pre-sweep PACT sample reports run before pruning.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RetentionSweepOutcome {
    pub pact_samples: Vec<crate::repos::pact_sampling::PactSampleReport>,
    pub pruned: (u64, u64),
}

/// Run one retention sweep pass: executes pre-sweep PACT evidence sampling strictly BEFORE
/// pruning any history rows (warnings/lookup failures never block the sweep), then prunes
/// `core_thread_messages` / `core_delivery_receipts` strictly per `retention.json` while
/// leaving undelivered DMs in `in_flight` untouched.
pub async fn run_retention_sweep_once(
    store: &Store,
    now: i64,
    batch_limit: u32,
) -> Result<RetentionSweepOutcome, nexus_common::NexusError> {
    if !store.has_split_authority() {
        return Ok(RetentionSweepOutcome::default());
    }
    let pact_samples =
        match crate::repos::pact_sampling::run_presweep_pact_samples_if_needed(store, now).await {
            Ok(reports) => reports,
            Err(err) => {
                let category = crate::repos::pact_sampling::EvidenceLookupError::classify_raw(
                    &err.to_string(),
                )
                .category();
                tracing::warn!(
                    target: "nexus_store::retention",
                    failure_category = category,
                    "history.pact_sample.presweep_failed"
                );
                Vec::new()
            }
        };

    let config = store.delivery_retention();
    let pruned = crate::repos::thread_history::prune(
        store,
        config.thread_retention.cutoff(now),
        config.receipt_retention.cutoff(now),
        batch_limit,
    )
    .await?;
    let _non_thread_pruned = crate::repos::thread_history::prune_non_thread(
        store,
        config.dm_retention.cutoff(now),
        config.topic_retention.cutoff(now),
        config.notification_retention.cutoff(now),
        batch_limit,
    )
    .await?;
    Ok(RetentionSweepOutcome {
        pact_samples,
        pruned,
    })
}

pub async fn watch(store: &Arc<Store>, path: PathBuf) -> io::Result<RetentionWatch> {
    let first = read(&path, true).await.inspect_err(|err| {
        tracing::error!(target:"nexus_store::retention", %err, "history.retention.invalid");
    })?;
    store.publish_retention(first.unwrap_or_default(), true);
    let weak = Arc::downgrade(store);
    Ok(RetentionWatch(tokio::spawn(async move {
        let mut allow_missing = first.is_none();
        loop {
            tokio::time::sleep(Duration::from_secs(30)).await;
            let Some(store) = weak.upgrade() else { break };
            match read(&path, allow_missing).await {
                Ok(Some(config)) => {
                    allow_missing = false;
                    if config != store.delivery_retention() {
                        store.publish_retention(config, false);
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    // Keep last good policy for queue users. Pause destructive history
                    // sweeps while an operator may be replacing a broken config.
                    tracing::warn!(target:"nexus_store::retention", %err, "history.retention.reload_rejected");
                    continue;
                }
            }
            let now = nexus_common::now();
            if let Err(err) = run_retention_sweep_once(&store, now, 500).await {
                tracing::error!(target:"nexus_store::retention", %err, "history.retention.prune_failed");
            }
        }
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_and_overrides() {
        let default = DeliveryRetention::parse(b"{}").unwrap();
        assert!(default.dm_cleanup_on_delivery);
        assert_eq!(default.channel_cap_ms(), 72 * HOUR_MS);
        assert_eq!(default.thread_retention.cutoff(0), None);
        assert_eq!(default.receipt_retention.cutoff(0), None);
        let policy = DeliveryRetention::parse(br#"{"dm_cleanup_on_delivery":false,"channel_subscriber_cap_hours":4,"thread_retention":2,"receipt_retention":"keep"}"#).unwrap();
        assert!(!policy.dm_cleanup_on_delivery);
        assert_eq!(policy.channel_cap_ms(), 4 * HOUR_MS);
        assert_eq!(policy.thread_retention.cutoff(3 * HOUR_MS), Some(HOUR_MS));
        assert_eq!(policy.receipt_retention.cutoff(0), None);
    }

    #[test]
    fn refuses_typos_and_ambiguous_units() {
        for json in [
            "[]",
            r#"{"dm_cleanup_on_delivery":0}"#,
            r#"{"channel_subscriber_cap_hours":0}"#,
            r#"{"thread_retention":0}"#,
            r#"{"thread_retention":"24h"}"#,
            r#"{"receipt_retention":-1}"#,
            r#"{"receipt_retention":0.1}"#,
            r#"{"thread_retention":null}"#,
            r#"{"threads":1}"#,
            r#"{"thread_retention":1,"thread_retention":2}"#,
        ] {
            assert!(DeliveryRetention::parse(json.as_bytes()).is_err(), "{json}");
        }
    }
}

#[cfg(test)]
mod queue_tests {
    use super::*;
    use crate::daemon_store::DaemonStore;
    use crate::repos::consumer_bus::{ConsumerBus, Principal};
    use serde_json::{json, Value};

    async fn call(store: &Store, name: &str, op: &str, params: Value, now: i64) -> Value {
        ConsumerBus::new(store)
            .request(Principal::consumer(name, name), op, params, now)
            .await
            .unwrap()
    }
    async fn count(store: &Store, query: &str) -> i64 {
        store
            .identity_conn()
            .query(query, ())
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap()
    }

    #[tokio::test]
    async fn reload_applies_to_admissions_and_acks_without_false_expiry_receipts() {
        let db = DaemonStore::open(":memory:").await.unwrap();
        let store = db.compatibility_store();
        let policy = DeliveryRetention {
            dm_cleanup_on_delivery: false,
            channel_subscriber_cap_hours: 1,
            ..DeliveryRetention::default()
        };
        store.publish_retention(policy, false);
        call(&store, "sink", "register", json!({}), 0).await;
        call(
            &store,
            "p",
            "send",
            json!({"to":"sink","payload":"YQ=="}),
            1,
        )
        .await;
        let page = call(&store, "sink", "receive", json!({}), 2).await;
        let ack = call(
            &store,
            "sink",
            "ack",
            json!({"ids":[page["deliveries"][0]["id"]]}),
            3,
        )
        .await;
        assert_eq!(ack["count"], 1);
        assert_eq!(
            count(
                &store,
                "SELECT COUNT(*) FROM delivery_obligations WHERE state='delivered'"
            )
            .await,
            1
        );
        assert_eq!(count(&store, "SELECT COUNT(*) FROM bus_positions").await, 0);
        call(
            &store,
            "p",
            "create",
            json!({"channel":"all","channelType":"normal"}),
            4,
        )
        .await;
        call(&store, "sink", "subscribe", json!({"channel":"all"}), 5).await;
        call(
            &store,
            "p",
            "send",
            json!({"channel":"all","payload":"YQ==","ttlMs":7200000}),
            6,
        )
        .await;
        let page = call(&store, "sink", "receive", json!({}), 7).await;
        assert_eq!(page["deliveries"][0]["expiresAt"], HOUR_MS + 6);
        store.publish_retention(DeliveryRetention::default(), false);
        let page = call(&store, "sink", "receive", json!({}), HOUR_MS + 7).await;
        assert_eq!(page["deliveries"], json!([]));
        assert_eq!(
            count(
                &store,
                "SELECT COUNT(*) FROM bus_dead WHERE reason='timeout'"
            )
            .await,
            1
        );
        assert_eq!(
            count(&store, "SELECT COUNT(*) FROM core_delivery_receipts").await,
            1
        );
    }

    #[tokio::test]
    async fn presweep_pact_sampling_runs_before_first_prune_permits_warnings_and_preserves_undelivered_dms(
    ) {
        let db = DaemonStore::open(":memory:").await.unwrap();
        let store = db.compatibility_store();
        let now = 20 * 24 * HOUR_MS;
        let old_ts = 2 * 24 * HOUR_MS; // 18 days older than `now` (> 14d threshold)

        // Seed 3 imported messages older than 14 days for migration 'mig_slice4':
        // - m_pact: verified via delivery.pact.recorded (receipt stage='pact_recorded')
        // - m_both: verified via BOTH delivery.pact.recorded AND proxy input_seen (counted ONCE!)
        // - m_miss: no evidence anywhere -> missing warning, MUST NOT block sweep!
        let id_conn = store.identity_conn();
        for (mid, body) in [
            ("m_both", "dual evidence"),
            ("m_miss", "missing evidence"),
            ("m_pact", "pact only"),
        ] {
            id_conn
                .execute(
                    "INSERT INTO core_thread_messages
                     (message_id,kind,from_name,from_agent_id,thread_id,body,provenance_json,created_at,project)
                     VALUES (?1,'thread','alice','ag_a','th_1',?2,'{\"kind\":\"agent\",\"locality\":\"local\"}',?3,'default')",
                    libsql::params![mid, body, old_ts],
                )
                .await
                .unwrap();
            id_conn
                .execute(
                    "INSERT INTO core_history_imports
                     (migration_id,dataset,message_id,recipient_key,row_digest,inserted)
                     VALUES ('mig_slice4','core_thread_messages',?1,'ag_r','digest',1)",
                    libsql::params![mid],
                )
                .await
                .unwrap();
        }
        // Evidence path 1 (delivery.pact.recorded) on m_pact & m_both.
        id_conn
            .execute(
                "INSERT INTO core_delivery_receipts
                 (message_id,recipient_agent_id,delivered_at,stage,settled_at)
                 VALUES ('m_pact','ag_r',?1,'pact_recorded',?1), ('m_both','ag_r',?1,'pact_recorded',?1)",
                libsql::params![old_ts],
            )
            .await
            .unwrap();
        // Seed real sessions for ag_r and ag_other so developer_events session attribution resolves
        // against real sessions (never bare runtime_id or unverified agent_name).
        store
            .conn
            .execute(
                "INSERT INTO sessions (session_id, agent_id, name, project, created_at)
                 VALUES ('s_1', 'ag_r', 'ag_r', 'default', ?1),
                        ('s_other', 'ag_other', 'ag_other', 'default', ?1)",
                libsql::params![old_ts],
            )
            .await
            .unwrap();
        // Evidence path 2 (proxy input_seen) attributed to recipient ag_r on m_both, plus a
        // cross-recipient event for ag_other on m_miss (MUST NOT falsely verify m_miss for ag_r!).
        store
            .conn
            .execute(
                "INSERT INTO developer_events
                 (topic,seq,kind,message_id,agent_name,session_id,created_at)
                 VALUES ('delivery',1,'delivery.proxy.input_seen','m_both','ag_r','s_1',?1),
                        ('delivery',2,'delivery.proxy.input_seen','m_miss','ag_other','s_other',?1)",
                libsql::params![old_ts],
            )
            .await
            .unwrap();

        // Enqueue an UNDELIVERED DM in transport.db — MUST survive retention sweep untouched!
        call(&store, "dm_target", "register", json!({}), 0).await;
        call(
            &store,
            "sender",
            "send",
            json!({"to":"dm_target","payload":"dW5kZWxpdmVyZWQ="}),
            old_ts,
        )
        .await;
        assert_eq!(count(&store, "SELECT COUNT(*) FROM bus_positions").await, 1);

        // Configure a 24h thread_retention cutoff so prune WILL delete the 18d-old rows AFTER sampling!
        store.publish_retention(
            DeliveryRetention {
                dm_cleanup_on_delivery: true,
                channel_subscriber_cap_hours: 72,
                thread_retention: HistoryWindow::Hours(NonZeroU32::new(24).unwrap()),
                receipt_retention: HistoryWindow::Permanent(Keep::Always),
                ..DeliveryRetention::default()
            },
            false,
        );

        // First sweep: PACT sample MUST run BEFORE prune and see all 3 eligible rows (2 verified, 1 missing).
        let first = run_retention_sweep_once(&store, now, 500).await.unwrap();
        assert_eq!(first.pact_samples.len(), 1);
        let sample = &first.pact_samples[0];
        assert_eq!(sample.migration_id, "mig_slice4");
        assert_eq!(sample.eligible, 3);
        assert_eq!(sample.sampled, 3);
        assert_eq!(sample.verified, 2, "m_both counted once + m_pact = 2");
        assert_eq!(sample.missing, 1, "m_miss flagged missing");
        assert_eq!(sample.unverified, 0);
        // Warnings MUST NOT block the sweep: all 3 expired thread messages were pruned!
        assert_eq!(first.pruned, (3, 0));
        // Undelivered DM MUST survive completely untouched!
        assert_eq!(count(&store, "SELECT COUNT(*) FROM bus_positions").await, 1);

        // Second sweep: migration already recorded in daemon_state -> not re-sampled!
        let second = run_retention_sweep_once(&store, now + HOUR_MS, 500)
            .await
            .unwrap();
        assert!(second.pact_samples.is_empty());
        assert_eq!(count(&store, "SELECT COUNT(*) FROM bus_positions").await, 1);
    }
}
