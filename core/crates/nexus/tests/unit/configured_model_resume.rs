#![cfg(test)]

use super::*;
use nexus_contracts::{ModelEvidenceCapability, ModelEvidenceSlot};
use nexus_store::types::AgentRuntimeRow;

fn fixture() -> (SessionRow, AgentRuntimeRow) {
    let row = SessionRow {
        session_id: SessionId("s_resume".into()),
        name: Some("resume-fixture".into()),
        agent: Some("codex".into()),
        kind: "agent".into(),
        role: None,
        tier: "agent".into(),
        harness_session_id: Some("native-root".into()),
        client_key: None,
        cwd: Some("/fixture".into()),
        project: "fixture".into(),
        current_work: None,
        presence: Some("offline".into()),
        paused: false,
        paused_by: None,
        callback_url: None,
        last_heartbeat: None,
        created_at: 1,
        transport: Some("acp".into()),
        metadata_json: None,
        agent_id: Some("a_resume".into()),
    };
    let report = serde_json::from_value(serde_json::json!({
            "backend":"codex.acp","observerActive":false,"reportRevision":8,
            "configured":{"status":"observed","capability":"supported","observation":{
                "modelId":"restored-sol","source":"codex.acp.config_options","observedAt":123,"nativeSessionId":"native-root"
            }},
            "turnSelected":{"status":"unknown","capability":"unverified"},
            "responseReported":{"status":"unknown","capability":"unverified"}
        })).unwrap();
    let stored = AgentRuntimeRow {
        runtime_id: row.session_id.0.clone(),
        agent_id: "a_resume".into(),
        harness: "codex".into(),
        cwd: row.cwd.clone(),
        transport: Some("acp".into()),
        presence: Some("offline".into()),
        active: false,
        started_at: 1,
        stopped_at: Some(124),
        last_heartbeat: None,
        os_pid: None,
        os_pgid: None,
        model_observer_token: None,
        model_observer_sequence: 0,
        model_report_revision: 8,
        model_report: Some(report),
        account_login_handle: None,
        account_login_name: None,
    };
    (row, stored)
}

#[test]
fn explicit_acp_resume_model_only_restores_explicit_user_picks() {
    let profile = nexus_harness_codex::CodexAdapter::model_reporting_profile();
    assert!(
        explicit_acp_resume_model("native-root", &profile, None)
            .unwrap()
            .is_none(),
        "no explicit pick must leave CODEX_CONFIG.model unset so harness default applies"
    );
    assert!(
        explicit_acp_resume_model("native-root", &profile, Some("   "))
            .unwrap()
            .is_none(),
        "blank explicit pick must leave CODEX_CONFIG.model unset"
    );
    let hint = explicit_acp_resume_model("native-root", &profile, Some("restored-sol"))
        .unwrap()
        .unwrap();
    assert_eq!(hint.native_session_id(), "native-root");
    assert_eq!(hint.model_id(), "restored-sol");
    let no_opt_in = nexus_agent::adapter::AdapterModelReportingProfile::new(
        nexus_contracts::ModelReportBackend::new("codex.acp").unwrap(),
        ModelEvidenceCapability::Supported,
        ModelEvidenceCapability::Unverified,
        ModelEvidenceCapability::Unverified,
        nexus_agent::adapter::AcpModelMetadataDialect::ConfigOptions {
            source: nexus_contracts::ModelObservationSource::new("codex.acp.config_options")
                .unwrap(),
        },
    )
    .unwrap();
    assert!(
        explicit_acp_resume_model("native-root", &no_opt_in, Some("restored-sol"))
            .unwrap()
            .is_none(),
        "reporting alone never enables restoration"
    );
}

#[test]
fn legacy_row_root_is_the_same_root_used_for_capture_and_native_load() {
    let (row, _stored) = fixture();
    let root = selected_acp_resume_root(&row, None).unwrap().unwrap();
    let hint = explicit_acp_resume_model(
        &root,
        &nexus_harness_codex::CodexAdapter::model_reporting_profile(),
        Some("restored-sol"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(root, hint.native_session_id());
    assert_eq!(hint.model_id(), "restored-sol");
    assert!(selected_acp_resume_root(&row, Some("contradictory-root")).is_err());
    let mut row_only_missing = row.clone();
    row_only_missing.harness_session_id = None;
    assert!(selected_acp_resume_root(&row_only_missing, None)
        .unwrap()
        .is_none());
    assert_eq!(
        selected_acp_resume_root(&row_only_missing, Some("native-root"))
            .unwrap()
            .unwrap(),
        root
    );
}

struct ResumeEvents;
#[async_trait::async_trait]
impl nexus_contracts::ports::EventSink for ResumeEvents {
    async fn emit(&self, _: nexus_contracts::WsEvent) {}
}

async fn resume_store_fixture() -> (
    std::sync::Arc<nexus_store::Store>,
    crate::daemon::model_reporting::ModelReporting,
    SessionRow,
    nexus_agent::adapter::AdapterModelReportingProfile,
) {
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};
    let store = std::sync::Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let reporting = crate::daemon::model_reporting::ModelReporting::new(
        store.clone(),
        std::sync::Arc::new(ResumeEvents),
    );
    reporting.initialize().await.unwrap();
    let (row, stored) = fixture();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_resume".into(),
            project: "fixture".into(),
            name: Some("resume-fixture".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: None,
            owner: None,
        })
        .await
        .unwrap();
    let repo = AgentRuntimes::new(&store);
    repo.create(NewAgentRuntime {
        runtime_id: row.session_id.0.clone(),
        agent_id: "a_resume".into(),
        harness: "codex".into(),
        cwd: row.cwd.clone(),
        transport: Some("acp".into()),
        presence: Some("online".into()),
        active: true,
    })
    .await
    .unwrap();
    let mut initial = stored.model_report.clone().unwrap();
    initial.configured = ModelEvidenceSlot::Unknown {
        capability: ModelEvidenceCapability::Supported,
        reason: Some(nexus_contracts::ModelUnknownReason::AwaitingNativeMetadata),
    };
    assert!(repo
        .claim_model_observer("s_resume", "a_resume", None, "seed-owner", &initial)
        .await
        .unwrap());
    let mut observed = stored.model_report.unwrap();
    observed.observer_active = true;
    assert!(repo
        .apply_model_report("s_resume", "a_resume", "seed-owner", 1, &observed)
        .await
        .unwrap());
    assert!(repo
        .revoke_model_observer("s_resume", "a_resume", "seed-owner")
        .await
        .unwrap());
    repo.set_active("s_resume", false).await.unwrap();
    (
        store,
        reporting,
        row,
        nexus_harness_codex::CodexAdapter::model_reporting_profile(),
    )
}

#[tokio::test]
async fn failed_restore_claim_and_buffered_native_astra_never_pin_observed_model() {
    use nexus_contracts::model_report::{
        ModelEvidenceField, ModelEvidenceValue, ModelObservationSink, NativeModelUpdate,
    };
    use nexus_store::repos::AgentRuntimes;
    for buffered_astra in [false, true] {
        let (store, reporting, row, profile) = resume_store_fixture().await;
        let repo = AgentRuntimes::new(&store);
        let before = repo.find_by_runtime_id("s_resume").await.unwrap().unwrap();
        let claim = reporting
            .reserve_adapter_for_resume(
                nexus_contracts::AgentId("a_resume".into()),
                row.session_id.clone(),
                &profile,
                true,
            )
            .unwrap();
        assert!(reporting.commit_claim(&claim).await.unwrap());
        let claimed = repo.find_by_runtime_id("s_resume").await.unwrap().unwrap();
        assert!(matches!(
            claimed.model_report.as_ref().unwrap().configured,
            ModelEvidenceSlot::Unknown {
                reason: Some(nexus_contracts::ModelUnknownReason::ObserverReplaced),
                ..
            }
        ));
        if buffered_astra {
            // Native load can report its startup default before the adapter rejects
            // it. An UNPUBLISHED owner must not persist this as retry authority.
            assert!(claim.bind_native_root("native-root"));
            let ModelEvidenceSlot::Observed {
                mut observation, ..
            } = before.model_report.unwrap().configured
            else {
                unreachable!()
            };
            observation.model_id = "startup-astra".into();
            assert!(claim.observe(NativeModelUpdate {
                native_session_id: "native-root".into(),
                field: ModelEvidenceField::Configured,
                value: ModelEvidenceValue::Observed(observation)
            }));
        }
        assert!(reporting.revoke_committed(&claim).await.unwrap());
        let after_failure = repo.find_by_runtime_id("s_resume").await.unwrap().unwrap();
        assert!(matches!(
            after_failure.model_report.as_ref().unwrap().configured,
            ModelEvidenceSlot::Unknown {
                reason: Some(nexus_contracts::ModelUnknownReason::ObserverReplaced),
                ..
            }
        ));
        assert!(after_failure.model_observer_token.is_none());
        assert!(!after_failure.model_report.as_ref().unwrap().observer_active);
        // Under T-536, an observed/ObserverReplaced report never blocks resume and
        // never injects CODEX_CONFIG.model unless an explicit user pick exists.
        assert!(
            explicit_acp_resume_model("native-root", &profile, None)
                .unwrap()
                .is_none(),
            "without an explicit pick, resume must allow harness default instead of refusing"
        );
        reporting
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn failed_old_restore_cleanup_cannot_overwrite_new_owner_native_root_or_live_model() {
    use nexus_contracts::model_report::ModelObservationSink;
    use nexus_store::repos::AgentRuntimes;
    let (store, reporting, row, profile) = resume_store_fixture().await;
    let repo = AgentRuntimes::new(&store);
    let old = reporting
        .reserve_adapter_for_resume(
            nexus_contracts::AgentId("a_resume".into()),
            row.session_id.clone(),
            &profile,
            true,
        )
        .unwrap();
    assert!(reporting.commit_claim(&old).await.unwrap());
    let old_token = repo
        .find_by_runtime_id("s_resume")
        .await
        .unwrap()
        .unwrap()
        .model_observer_token
        .unwrap();
    repo.set_active("s_resume", true).await.unwrap();
    let (_, seeded) = fixture();
    let mut replacement = seeded.model_report.unwrap();
    replacement.observer_active = true;
    let ModelEvidenceSlot::Observed { observation, .. } = &mut replacement.configured else {
        unreachable!()
    };
    observation.native_session_id = Some("new-native-root".into());
    observation.model_id = "new-live-model".into();
    assert!(repo
        .claim_model_observer(
            "s_resume",
            "a_resume",
            Some(&old_token),
            "replacement-owner",
            &replacement
        )
        .await
        .unwrap());
    assert!(repo
        .apply_model_report("s_resume", "a_resume", "replacement-owner", 1, &replacement)
        .await
        .unwrap());
    old.revoke();
    let _ = reporting.revoke_committed(&old).await.unwrap();
    let untouched = repo.find_by_runtime_id("s_resume").await.unwrap().unwrap();
    assert_eq!(
        untouched.model_observer_token.as_deref(),
        Some("replacement-owner")
    );
    let report = untouched.model_report.unwrap();
    assert!(report.observer_active);
    let ModelEvidenceSlot::Observed { observation, .. } = report.configured else {
        panic!("replacement evidence was erased")
    };
    assert_eq!(
        observation.native_session_id.as_deref(),
        Some("new-native-root")
    );
    assert_eq!(observation.model_id, "new-live-model");
    reporting
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
}

#[derive(Default)]
struct ColdRegisteredAdapter {
    opens: std::sync::atomic::AtomicUsize,
    resumes: std::sync::atomic::AtomicUsize,
    prompts: std::sync::atomic::AtomicUsize,
    kills: std::sync::atomic::AtomicUsize,
    native_root: Option<String>,
    fallback_mode: bool,
    news: std::sync::atomic::AtomicUsize,
    resume_roots: std::sync::Mutex<Vec<String>>,
}
#[async_trait::async_trait]
impl nexus_agent::Adapter for ColdRegisteredAdapter {
    async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
        self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn resume(&self, native_root: &str) -> Result<(), nexus_common::NexusError> {
        self.resumes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.resume_roots.lock().unwrap().push(native_root.into());
        if self.fallback_mode {
            return match native_root {
                "fallback-root-a" => Err(nexus_common::NexusError::Adapter(
                    "fixture resume A unavailable".into(),
                )),
                "fallback-root-b" => Ok(()),
                _ => Err(nexus_common::NexusError::Invalid(
                    "unexpected native fallback root".into(),
                )),
            };
        }
        if native_root != "cold-created-native" {
            return Err(nexus_common::NexusError::Invalid(
                "cold wake requires the original native root".into(),
            ));
        }
        Ok(())
    }
    async fn new_session_only(&self) -> Result<(), nexus_common::NexusError> {
        self.news.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.fallback_mode {
            Ok(())
        } else {
            self.open_session().await
        }
    }
    async fn inject(&self, _: String) -> Result<(), nexus_agent::adapter::AdapterInjectError> {
        self.prompts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn stream_updates(
        &self,
    ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_common::NexusError> {
        Ok(vec![])
    }
    async fn acp_session_id(&self) -> Option<String> {
        if self.fallback_mode {
            return Some("fallback-root-b".into());
        }
        Some(
            self.native_root
                .clone()
                .unwrap_or_else(|| "cold-created-native".into()),
        )
    }
    fn runtime_process_ids(&self) -> Option<nexus_common::RuntimeProcessIds> {
        Some(nexus_common::RuntimeProcessIds {
            os_pid: 123456,
            os_pgid: 123457,
        })
    }
    async fn kill(&self) {
        self.kills.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

async fn seed_managed_acp_capsule(
    state: &crate::daemon::AppState,
    row: &nexus_store::types::SessionRow,
    root: &str,
) {
    use nexus_store::repos::{IdentitySessions, NewIdentitySession};
    IdentitySessions::new(&state.store)
        .upsert(NewIdentitySession {
            runtime_id: row.session_id.0.clone(),
            agent_id: row.agent_id.clone().unwrap(),
            project: row.project.clone(),
            harness: row.agent.clone().unwrap(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: row.cwd.clone(),
            native_resume_key: Some(root.into()),
            client_key: row.client_key.clone(),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn self_registered_acp_planner_cold_resume_and_failed_publication_rollback() {
    use nexus_contracts::{HarnessId, ModelObservationSource, ModelReportBackend};
    use std::sync::{atomic::Ordering, Arc};
    // Unobserved/non-restoring factories preserve their existing open/resume policy;
    // a restoring factory also opens fresh when no choice has ever been known.
    for case in 0..10 {
        let mode = case % 3;
        let refuse_publication = (3..6).contains(&case);
        let replace_prior_root = (6..9).contains(&case);
        let replace_after_commit = case == 9;
        let dir = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let native = Arc::new(ColdRegisteredAdapter::default());
        let mut registry = nexus_agent::AdapterRegistry::new();
        let captured = native.clone();
        let factory: nexus_agent::AdapterFactory = Arc::new(move |ctx| {
            assert!(ctx.resume_configured_model.is_none());
            captured.clone()
        });
        let harness = HarnessId::new("other").unwrap();
        if mode == 0 {
            registry.register(&harness, factory);
        } else {
            let profile = nexus_agent::adapter::AdapterModelReportingProfile::new(
                ModelReportBackend::new("fixture.cold-acp").unwrap(),
                ModelEvidenceCapability::Supported,
                ModelEvidenceCapability::Unverified,
                ModelEvidenceCapability::Unverified,
                nexus_agent::adapter::AcpModelMetadataDialect::ConfigOptions {
                    source: ModelObservationSource::new("fixture.cold-config").unwrap(),
                },
            )
            .unwrap();
            registry.register_observed(
                &harness,
                factory,
                if mode == 2 {
                    profile.with_configured_model_restore()
                } else {
                    profile
                },
            );
        }
        let mut config = nexus_common::Config::default();
        config.revive_on_startup = false;
        let state = crate::daemon::AppState::wire_with_registry(
            Arc::new(daemon.compatibility_store()),
            &config,
            registry,
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        let registered = state
            .identity
            .register(nexus_contracts::register::RegisterRequest {
                name: Some("cold-registered".into()),
                agent_id: None,
                harness,
                harness_session_id: String::new(),
                project: "fixture".into(),
                client_key: "cold-registration-fixture".into(),
                runtime_credential: None,
                tier: nexus_contracts::Tier::Agent,
                kind: None,
                locality: Default::default(),
                access: None,
                role: None,
                cwd: Some(dir.path().to_string_lossy().into_owned()),
            })
            .await
            .unwrap();
        let before = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&registered.session_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            before.transport.is_none(),
            "actual self-registration writes no ACP/native transport yet"
        );
        assert!(before
            .harness_session_id
            .as_deref()
            .is_none_or(str::is_empty));
        let mut notifications = state.ws.subscribe();
        let prior_capsule = nexus_store::repos::IdentitySessions::new(&state.store)
            .find(&registered.session_id.0)
            .await
            .unwrap();
        assert!(
            prior_capsule
                .as_ref()
                .and_then(|c| c.native_resume_key.as_deref())
                .is_none(),
            "self-registration only binds the runtime without a native resume key"
        );
        if replace_prior_root || replace_after_commit {
            let lease = state.acquire_revive_gate(&before).await;
            let epoch = lease.revocation_epoch();
            let plan = match state
                .build_revive_plan_locked_with_key(&lease, &before, None)
                .await
            {
                Ok(plan) => plan,
                Err(_) => panic!("fresh valid plan"),
            };
            drop(lease);
            let unpublished = state
                .spawn_unpublished_runtime(plan)
                .await
                .unwrap()
                .unwrap();
            if replace_after_commit {
                let UnpublishedRuntime::Acp(meta, unpublished, observation) = unpublished else {
                    panic!("ACP fixture must prepare ACP");
                };
                let agent = state.agent_concrete.as_ref().unwrap();
                let fence = agent.capture_session_publication(&unpublished);
                let lease = state.acquire_revive_gate(&before).await;
                state
                    .establish_owned_acp_identity(&meta, &unpublished, observation.as_ref())
                    .await
                    .unwrap();
                // A deliberately out-of-protocol raw binder bypasses the lease;
                // its own root writes model a newer durable successor. The staged
                // insertion fence must refuse without compensating SID cleanup.
                let successor = Arc::new(ColdRegisteredAdapter {
                    native_root: Some("successor-native-root".into()),
                    ..Default::default()
                });
                agent.bind_session(
                    registered.session_id.clone(),
                    "successor",
                    "fixture",
                    successor.clone(),
                    false,
                );
                nexus_store::repos::IdentitySessions::new(&state.store)
                    .set_native_resume_key(&registered.session_id.0, "successor-native-root")
                    .await
                    .unwrap();
                nexus_store::repos::Sessions::new(&state.store)
                    .set_harness_session_id(&registered.session_id, "successor-native-root")
                    .await
                    .unwrap();
                let successor_capsule = nexus_store::repos::IdentitySessions::new(&state.store)
                    .find(&registered.session_id.0)
                    .await
                    .unwrap()
                    .unwrap();
                let refused = match agent
                    .publish_session_after_identity_commit(unpublished, &fence)
                    .await
                {
                    Err(unpublished) => unpublished,
                    Ok(_) => panic!("stale staged publish"),
                };
                refused.dispose_loser().await;
                assert!(agent.is_live(&registered.session_id));
                assert_eq!(native.kills.load(Ordering::SeqCst), 1);
                assert_eq!(successor.kills.load(Ordering::SeqCst), 0);
                assert_eq!(successor.prompts.load(Ordering::SeqCst), 0);
                assert_eq!(
                    nexus_store::repos::IdentitySessions::new(&state.store)
                        .find(&registered.session_id.0)
                        .await
                        .unwrap()
                        .unwrap(),
                    successor_capsule
                );
                assert_eq!(
                    nexus_store::repos::Sessions::new(&state.store)
                        .find_by_session_id(&registered.session_id)
                        .await
                        .unwrap()
                        .unwrap()
                        .harness_session_id
                        .as_deref(),
                    Some("successor-native-root")
                );
                while let Ok(event) = notifications.try_recv() {
                    assert_ne!(event.method, "agent.spawned");
                }
                drop(lease);
                drop(observation);
                agent.detach_session(&registered.session_id, false).await;
                state
                    .model_reporting
                    .shutdown(std::time::Duration::from_secs(2))
                    .await
                    .unwrap();
                continue;
            }
            seed_managed_acp_capsule(&state, &before, "successor-native-root").await;
            let successor = nexus_store::repos::IdentitySessions::new(&state.store)
                .find(&registered.session_id.0)
                .await
                .unwrap()
                .unwrap();
            let lease = state.acquire_revive_gate(&before).await;
            assert!(state
                .bind_published_runtime_locked(
                    &lease,
                    unpublished,
                    PublicationFence::OrdinaryEnsure {
                        revocation_epoch: epoch,
                        authority: EnsureAuthority::AutomaticWake
                    }
                )
                .await
                .is_err());
            assert!(!state
                .agent_concrete
                .as_ref()
                .unwrap()
                .has_session(&registered.session_id));
            assert_eq!(native.kills.load(Ordering::SeqCst), 1);
            assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
            assert_eq!(
                nexus_store::repos::IdentitySessions::new(&state.store)
                    .find(&registered.session_id.0)
                    .await
                    .unwrap()
                    .unwrap(),
                successor
            );
            assert_eq!(
                nexus_store::repos::Sessions::new(&state.store)
                    .find_by_session_id(&registered.session_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .harness_session_id,
                before.harness_session_id
            );
            while let Ok(event) = notifications.try_recv() {
                assert_ne!(event.method, "agent.spawned");
            }
            state
                .model_reporting
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
            continue;
        }
        if refuse_publication {
            // Exercise an actual post-open repository CAS refusal, not a helper-only failure.
            // Registration/root publication do not update transport; only the new producer does.
            state.store.identity_conn().execute_batch(
                "CREATE TRIGGER refuse_acp_transport BEFORE UPDATE OF transport ON agent_runtimes
                 WHEN NEW.transport='acp' BEGIN SELECT RAISE(IGNORE); END;"
            ).await.unwrap();
            let before_runtime = nexus_store::repos::AgentRuntimes::new(&state.store)
                .find_by_runtime_id(&registered.session_id.0)
                .await
                .unwrap()
                .unwrap();
            let wiring = state.loop_wiring.as_ref().unwrap();
            wiring
                .registry
                .set(&registered.session_id, nexus_dispatch::AgentState::Offline);
            assert!(state
                .ensure_live("cold-registered", "fixture")
                .await
                .is_err());
            let agent = state.agent_concrete.as_ref().unwrap();
            assert!(!agent.has_session(&registered.session_id));
            assert!(!agent.is_live(&registered.session_id));
            assert_eq!(native.opens.load(Ordering::SeqCst), 1);
            assert_eq!(native.resumes.load(Ordering::SeqCst), 0);
            assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
            assert_eq!(native.kills.load(Ordering::SeqCst), 1);
            assert_eq!(
                wiring.registry.get(&registered.session_id),
                nexus_dispatch::AgentState::Offline
            );
            let after = nexus_store::repos::AgentRuntimes::new(&state.store)
                .find_by_runtime_id(&registered.session_id.0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after.transport, None);
            assert_eq!(after.presence, before_runtime.presence);
            assert_eq!(after.active, before_runtime.active);
            assert_eq!(
                after.runtime_process_ids(),
                before_runtime.runtime_process_ids()
            );
            assert_eq!(
                nexus_store::repos::IdentitySessions::new(&state.store)
                    .find(&registered.session_id.0)
                    .await
                    .unwrap(),
                prior_capsule
            );
            assert_eq!(
                nexus_store::repos::Sessions::new(&state.store)
                    .find_by_session_id(&registered.session_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .harness_session_id,
                before.harness_session_id
            );
            while let Ok(event) = notifications.try_recv() {
                assert_ne!(event.method, "agent.spawned");
            }
            state
                .store
                .identity_conn()
                .execute_batch("DROP TRIGGER refuse_acp_transport;")
                .await
                .unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    if nexus_store::repos::AgentRuntimes::new(&state.store)
                        .find_by_runtime_id(&registered.session_id.0)
                        .await
                        .unwrap()
                        .unwrap()
                        .model_observer_token
                        .is_none()
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("failed unpublished observer must settle before retry");
            assert_eq!(
                state
                    .ensure_live("cold-registered", "fixture")
                    .await
                    .unwrap(),
                registered.session_id
            );
            assert_eq!(native.opens.load(Ordering::SeqCst), 2);
            assert_eq!(native.resumes.load(Ordering::SeqCst), 0);
            assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
            assert!(state
                .agent_concrete
                .as_ref()
                .unwrap()
                .is_live(&registered.session_id));
            let canonical = nexus_store::repos::IdentitySessions::new(&state.store)
                .find(&registered.session_id.0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                canonical.native_resume_key.as_deref(),
                Some("cold-created-native")
            );
            let mut spawns = 0;
            while let Ok(event) = notifications.try_recv() {
                if event.method == "agent.spawned" {
                    spawns += 1;
                }
            }
            assert_eq!(spawns, 1, "only the successful retry may announce a spawn");
            state
                .agent_concrete
                .as_ref()
                .unwrap()
                .detach_session(&registered.session_id, false)
                .await;
            state
                .model_reporting
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
            continue;
        }
        assert_eq!(
            state
                .ensure_live("cold-registered", "fixture")
                .await
                .unwrap(),
            registered.session_id
        );
        assert_eq!(
            state
                .ensure_live("cold-registered", "fixture")
                .await
                .unwrap(),
            registered.session_id
        );
        assert_eq!(
            native.opens.load(Ordering::SeqCst),
            1,
            "one real planner fresh-open call"
        );
        assert_eq!(native.resumes.load(Ordering::SeqCst), 0);
        assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .detach_session(&registered.session_id, false)
            .await;
        // Exercise the NEXT cold wake, not just the AlreadyLive short circuit.
        // Wait for actual observer revoke/store settlement before new admission.
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let runtime = nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(&registered.session_id.0)
                    .await
                    .unwrap()
                    .unwrap();
                if runtime.model_observer_token.is_none()
                    && runtime
                        .model_report
                        .as_ref()
                        .is_none_or(|report| !report.observer_active)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached observer must settle before cold wake");
        let compatibility = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&registered.session_id)
            .await
            .unwrap()
            .unwrap();
        let canonical = nexus_store::repos::AgentRuntimes::new(&state.store)
            .find_by_runtime_id(&registered.session_id.0)
            .await
            .unwrap()
            .unwrap();
        assert!(
            compatibility.transport.is_none(),
            "publication intentionally leaves legacy NULL transport"
        );
        assert_eq!(
            canonical.transport.as_deref(),
            Some("acp"),
            "actual publication proves canonical ACP"
        );
        assert_eq!(
            compatibility.harness_session_id.as_deref(),
            Some("cold-created-native"),
            "split projection follows committed native identity with exact prior-row fencing"
        );
        assert_eq!(
            nexus_store::repos::IdentitySessions::new(&state.store)
                .find(&registered.session_id.0)
                .await
                .unwrap()
                .unwrap()
                .native_resume_key
                .as_deref(),
            Some("cold-created-native")
        );
        assert_eq!(
            state
                .ensure_live("cold-registered", "fixture")
                .await
                .unwrap(),
            registered.session_id
        );
        assert_eq!(
            native.opens.load(Ordering::SeqCst),
            1,
            "cold wake must not start a second native conversation"
        );
        assert_eq!(
            native.resumes.load(Ordering::SeqCst),
            1,
            "cold wake resumes exactly its original native root"
        );
        assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .detach_session(&registered.session_id, false)
            .await;
        state
            .model_reporting
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn unsplit_row_only_legacy_acp_reaches_actual_native_publication() {
    use nexus_contracts::{HarnessId, ModelObservationSource, ModelReportBackend};
    use std::sync::{atomic::Ordering, Arc};
    // All three factory modes handle both unseeded self-registration and an old
    // row with a root that predated canonical ACP transport publication.
    for case in 0..6 {
        let mode = case % 3;
        let has_native_root = case >= 3;
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        let native = Arc::new(ColdRegisteredAdapter::default());
        let mut registry = nexus_agent::AdapterRegistry::new();
        let captured = native.clone();
        let factory: nexus_agent::AdapterFactory = Arc::new(move |ctx| {
            assert!(ctx.resume_configured_model.is_none());
            captured.clone()
        });
        let harness = HarnessId::new("other").unwrap();
        if mode == 0 {
            registry.register(&harness, factory);
        } else {
            let profile = nexus_agent::adapter::AdapterModelReportingProfile::new(
                ModelReportBackend::new("fixture.cold-acp").unwrap(),
                ModelEvidenceCapability::Supported,
                ModelEvidenceCapability::Unverified,
                ModelEvidenceCapability::Unverified,
                nexus_agent::adapter::AcpModelMetadataDialect::ConfigOptions {
                    source: ModelObservationSource::new("fixture.cold-config").unwrap(),
                },
            )
            .unwrap();
            registry.register_observed(
                &harness,
                factory,
                if mode == 2 {
                    profile.with_configured_model_restore()
                } else {
                    profile
                },
            );
        }
        let state = crate::daemon::AppState::wire_with_registry(
            Arc::new(store),
            &nexus_common::Config::default(),
            registry,
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        let registered = state
            .identity
            .register(nexus_contracts::register::RegisterRequest {
                name: Some("cold-registered".into()),
                agent_id: None,
                harness,
                harness_session_id: String::new(),
                project: "fixture".into(),
                client_key: "cold-registration-fixture".into(),
                runtime_credential: None,
                tier: nexus_contracts::Tier::Agent,
                kind: None,
                locality: Default::default(),
                access: None,
                role: None,
                cwd: Some(dir.path().to_string_lossy().into_owned()),
            })
            .await
            .unwrap();
        assert!(!state.store.has_split_authority());
        if has_native_root {
            nexus_store::repos::Sessions::new(&state.store)
                .set_harness_session_id(&registered.session_id, "cold-created-native")
                .await
                .unwrap();
        }
        let mut notifications = state.ws.subscribe();
        assert_eq!(
            state
                .ensure_live("cold-registered", "fixture")
                .await
                .unwrap(),
            registered.session_id
        );
        assert_eq!(
            native.opens.load(Ordering::SeqCst),
            usize::from(!has_native_root)
        );
        assert_eq!(
            native.resumes.load(Ordering::SeqCst),
            usize::from(has_native_root)
        );
        assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
        assert!(state
            .agent_concrete
            .as_ref()
            .unwrap()
            .is_live(&registered.session_id));
        assert!(
            state.store.conn
                .query("SELECT name FROM sqlite_schema WHERE type='table' AND name='identity_sessions'", ())
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .is_none(),
            "no capsule fabricated for legacy route"
        );
        assert_eq!(
            nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&registered.session_id)
                .await
                .unwrap()
                .unwrap()
                .harness_session_id
                .as_deref(),
            Some("cold-created-native")
        );
        let mut spawns = 0;
        while let Ok(event) = notifications.try_recv() {
            if event.method == "agent.spawned" {
                spawns += 1;
            }
        }
        assert_eq!(spawns, 1);
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .detach_session(&registered.session_id, false)
            .await;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(&registered.session_id.0)
                    .await
                    .unwrap()
                    .unwrap()
                    .model_observer_token
                    .is_none()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached legacy observer must settle");
        assert_eq!(
            state
                .ensure_live("cold-registered", "fixture")
                .await
                .unwrap(),
            registered.session_id
        );
        assert_eq!(
            native.opens.load(Ordering::SeqCst),
            usize::from(!has_native_root)
        );
        assert_eq!(
            native.resumes.load(Ordering::SeqCst),
            usize::from(has_native_root) + 1
        );
        assert!(native
            .resume_roots
            .lock()
            .unwrap()
            .iter()
            .all(|root| root == "cold-created-native"));
        assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .detach_session(&registered.session_id, false)
            .await;
        state
            .model_reporting
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn split_no_hint_fallback_projects_root_before_publish_and_next_cold_resume() {
    use nexus_contracts::{HarnessId, ModelObservationSource, ModelReportBackend};
    use std::sync::{atomic::Ordering, Arc};
    // Unobserved/non-restoring factories preserve their existing open/resume policy;
    // a restoring factory also opens fresh when no choice has ever been known.
    for case in 0..8 {
        let mode = case % 3;
        let projection_io_failure = case == 7;
        let refuse_projection = (3..6).contains(&case) || projection_io_failure;
        let genuine_conflict = case == 6;
        let dir = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let native = Arc::new(ColdRegisteredAdapter {
            fallback_mode: true,
            ..Default::default()
        });
        let mut registry = nexus_agent::AdapterRegistry::new();
        let captured = native.clone();
        let factory: nexus_agent::AdapterFactory = Arc::new(move |ctx| {
            assert!(ctx.resume_configured_model.is_none());
            captured.clone()
        });
        let harness = HarnessId::new("other").unwrap();
        if mode == 0 {
            registry.register(&harness, factory);
        } else {
            let profile = nexus_agent::adapter::AdapterModelReportingProfile::new(
                ModelReportBackend::new("fixture.cold-acp").unwrap(),
                ModelEvidenceCapability::Supported,
                ModelEvidenceCapability::Unverified,
                ModelEvidenceCapability::Unverified,
                nexus_agent::adapter::AcpModelMetadataDialect::ConfigOptions {
                    source: ModelObservationSource::new("fixture.cold-config").unwrap(),
                },
            )
            .unwrap();
            registry.register_observed(
                &harness,
                factory,
                if mode == 2 {
                    profile.with_configured_model_restore()
                } else {
                    profile
                },
            );
        }
        let mut config = nexus_common::Config::default();
        config.revive_on_startup = false;
        let state = crate::daemon::AppState::wire_with_registry(
            Arc::new(daemon.compatibility_store()),
            &config,
            registry,
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        let registered = state
            .identity
            .register(nexus_contracts::register::RegisterRequest {
                name: Some("cold-registered".into()),
                agent_id: None,
                harness,
                harness_session_id: String::new(),
                project: "fixture".into(),
                client_key: "cold-registration-fixture".into(),
                runtime_credential: None,
                tier: nexus_contracts::Tier::Agent,
                kind: None,
                locality: Default::default(),
                access: None,
                role: None,
                cwd: Some(dir.path().to_string_lossy().into_owned()),
            })
            .await
            .unwrap();
        // Reproduce a normally paired old ACP root A, not the NULL-root-only control.
        let row = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&registered.session_id)
            .await
            .unwrap()
            .unwrap();
        seed_managed_acp_capsule(&state, &row, "fallback-root-a").await;
        state
            .identity
            .set_resume_key(&registered.session_id, "fallback-root-a")
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE sessions SET transport='acp' WHERE session_id=?1",
                [registered.session_id.0.as_str()],
            )
            .await
            .unwrap();
        state
            .store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET transport='acp' WHERE runtime_id=?1",
                [registered.session_id.0.as_str()],
            )
            .await
            .unwrap();
        if genuine_conflict {
            nexus_store::repos::IdentitySessions::new(&state.store)
                .set_native_resume_key(&registered.session_id.0, "foreign-native-root")
                .await
                .unwrap();
        }
        if refuse_projection {
            let trigger = if projection_io_failure {
                "CREATE TRIGGER refuse_root_projection BEFORE UPDATE OF harness_session_id ON sessions
                 WHEN NEW.harness_session_id='fallback-root-b' BEGIN SELECT RAISE(ABORT,'fixture projection write refused'); END;"
            } else {
                "CREATE TRIGGER refuse_root_projection BEFORE UPDATE OF harness_session_id ON sessions
                 WHEN NEW.harness_session_id='fallback-root-b' BEGIN SELECT RAISE(IGNORE); END;"
            };
            state.store.conn.execute_batch(trigger).await.unwrap();
        }
        let mut notifications = state.ws.subscribe();
        // Policy check: AutomaticWake with a stored native root refuses silent session/new on
        // session/load failure.
        if !genuine_conflict {
            assert!(state
                .ensure_live("cold-registered", "fixture")
                .await
                .is_err());
            assert_eq!(native.news.load(Ordering::SeqCst), 0);
            assert_eq!(native.resumes.load(Ordering::SeqCst), 1);
            assert_eq!(
                nexus_store::repos::Sessions::new(&state.store)
                    .find_by_session_id(&registered.session_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .harness_session_id
                    .as_deref(),
                Some("fallback-root-a")
            );
            native.resumes.store(0, Ordering::SeqCst);
            native.kills.store(0, Ordering::SeqCst);
            native.resume_roots.lock().unwrap().clear();
            while notifications.try_recv().is_ok() {}
        }
        // Directly exercise the AllowFreshSession projection/rollback helper contract.
        let run_allow_fresh = || async {
            let latest = nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&registered.session_id)
                .await
                .unwrap()
                .unwrap();
            let lease = state.acquire_revive_gate(&latest).await;
            let epoch = lease.revocation_epoch();
            let plan = match state
                .build_revive_plan_locked_with_key_and_authority(
                    &lease,
                    &latest,
                    None,
                    EnsureAuthority::AutomaticWake,
                )
                .await
            {
                Ok(RevivePlan::Acp(a, b, c, d, e, f, _, g, h)) => RevivePlan::Acp(
                    a,
                    b,
                    c,
                    d,
                    e,
                    f,
                    nexus_agent::service::AcpResumeFallback::AllowFreshSession,
                    g,
                    h,
                ),
                Ok(_) => panic!("expected RevivePlan::Acp"),
                Err(err) => return Err(err.reason_code().to_string()),
            };
            drop(lease);
            let unpublished = state
                .spawn_unpublished_runtime(plan)
                .await
                .map_err(|e| match e {
                    SpawnRuntimeError::NativeAbsent(c)
                    | SpawnRuntimeError::HostConflict(c)
                    | SpawnRuntimeError::Other(c) => c.message,
                })?
                .expect("plan spawns ACP runtime");
            let lease = state.acquire_revive_gate(&latest).await;
            match state
                .bind_published_runtime_locked(
                    &lease,
                    unpublished,
                    PublicationFence::OrdinaryEnsure {
                        revocation_epoch: epoch,
                        authority: EnsureAuthority::AutomaticWake,
                    },
                )
                .await
            {
                Ok(_) => Ok::<_, String>(registered.session_id.clone()),
                Err(BindFailure::Loser(u, _)) => {
                    drop(lease);
                    u.dispose_loser().await;
                    Err("bind lost".to_owned())
                }
                Err(BindFailure::Error(u, c)) => {
                    drop(lease);
                    if let Some(u) = u {
                        u.dispose_loser().await;
                    }
                    Err(c.message)
                }
            }
        };
        if genuine_conflict || refuse_projection {
            assert!(run_allow_fresh().await.is_err());
            assert!(!state
                .agent_concrete
                .as_ref()
                .unwrap()
                .has_session(&registered.session_id));
            assert_eq!(
                native.news.load(Ordering::SeqCst),
                usize::from(refuse_projection)
            );
            assert_eq!(
                native.resumes.load(Ordering::SeqCst),
                usize::from(refuse_projection)
            );
            assert_eq!(
                native.kills.load(Ordering::SeqCst),
                usize::from(refuse_projection)
            );
            assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
            while let Ok(event) = notifications.try_recv() {
                assert_ne!(event.method, "agent.spawned");
            }
            assert_eq!(
                nexus_store::repos::Sessions::new(&state.store)
                    .find_by_session_id(&registered.session_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .harness_session_id
                    .as_deref(),
                Some("fallback-root-a")
            );
            assert_eq!(
                nexus_store::repos::IdentitySessions::new(&state.store)
                    .find(&registered.session_id.0)
                    .await
                    .unwrap()
                    .unwrap()
                    .native_resume_key
                    .as_deref(),
                Some(if genuine_conflict {
                    "foreign-native-root"
                } else {
                    "fallback-root-b"
                })
            );
            // Two authorities are not one atomic transaction. A failed projection
            // is explicit refusal, not success or an automatic SID-only repair.
            assert!(run_allow_fresh().await.is_err());
            assert_eq!(
                native.news.load(Ordering::SeqCst),
                usize::from(refuse_projection)
            );
            state
                .model_reporting
                .shutdown(std::time::Duration::from_secs(2))
                .await
                .unwrap();
            continue;
        }
        assert_eq!(run_allow_fresh().await.unwrap(), registered.session_id);
        assert_eq!(native.news.load(Ordering::SeqCst), 1);
        assert_eq!(native.opens.load(Ordering::SeqCst), 0);
        assert_eq!(native.resumes.load(Ordering::SeqCst), 1);
        assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
        assert_eq!(
            nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&registered.session_id)
                .await
                .unwrap()
                .unwrap()
                .harness_session_id
                .as_deref(),
            Some("fallback-root-b")
        );
        assert_eq!(
            nexus_store::repos::IdentitySessions::new(&state.store)
                .find(&registered.session_id.0)
                .await
                .unwrap()
                .unwrap()
                .native_resume_key
                .as_deref(),
            Some("fallback-root-b")
        );
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .detach_session(&registered.session_id, false)
            .await;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(&registered.session_id.0)
                    .await
                    .unwrap()
                    .unwrap()
                    .model_observer_token
                    .is_none()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached fallback observer must settle");
        assert_eq!(
            state
                .ensure_live("cold-registered", "fixture")
                .await
                .unwrap(),
            registered.session_id
        );
        assert_eq!(
            *native.resume_roots.lock().unwrap(),
            vec!["fallback-root-a", "fallback-root-b"]
        );
        assert_eq!(native.resumes.load(Ordering::SeqCst), 2);
        assert_eq!(
            native.news.load(Ordering::SeqCst),
            1,
            "no second new session on cold wake"
        );
        assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
        state
            .agent_concrete
            .as_ref()
            .unwrap()
            .detach_session(&registered.session_id, false)
            .await;
        state
            .model_reporting
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
    }
}

#[test]
fn rootless_open_never_discards_observed_invalid_foreign_or_interrupted_restore_history() {
    let (mut row, mut stored) = fixture();
    row.transport = None;
    row.harness_session_id = None;
    stored.transport = None;
    let profile = nexus_harness_codex::CodexAdapter::model_reporting_profile();
    assert!(
        !rootless_acp_open_allowed(&row, Some(&stored), Some(&profile)),
        "known Sol cannot be discarded"
    );
    let mut interrupted = stored.clone();
    interrupted.model_report.as_mut().unwrap().configured = ModelEvidenceSlot::Unknown {
        capability: ModelEvidenceCapability::Supported,
        reason: Some(nexus_contracts::ModelUnknownReason::ObserverReplaced),
    };
    assert!(!rootless_acp_open_allowed(
        &row,
        Some(&interrupted),
        Some(&profile)
    ));
    let mut malformed = stored.clone();
    malformed.model_report = None;
    assert!(!rootless_acp_open_allowed(
        &row,
        Some(&malformed),
        Some(&profile)
    ));
    let mut absent = stored.clone();
    absent.model_report = None;
    absent.model_report_revision = 0;
    assert!(rootless_acp_open_allowed(&row, Some(&absent), None));
    let mut awaiting = stored.clone();
    let report = awaiting.model_report.as_mut().unwrap();
    report.configured = ModelEvidenceSlot::Unknown {
        capability: ModelEvidenceCapability::Supported,
        reason: Some(nexus_contracts::ModelUnknownReason::AwaitingNativeMetadata),
    };
    report.turn_selected = ModelEvidenceSlot::Unknown {
        capability: ModelEvidenceCapability::Unverified,
        reason: Some(nexus_contracts::ModelUnknownReason::AwaitingNativeMetadata),
    };
    report.response_reported = report.turn_selected.clone();
    assert!(rootless_acp_open_allowed(
        &row,
        Some(&awaiting),
        Some(&profile)
    ));
    absent.agent_id = "foreign-owner".into();
    assert!(!rootless_acp_open_allowed(&row, Some(&absent), None));
}

#[tokio::test]
async fn explicit_operator_resume_refuses_silent_fresh_acp_fallback_and_preserves_root() {
    use nexus_contracts::{HarnessId, Presence};
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    };

    struct FlakyExplicitResumeAdapter {
        fail_resume: AtomicBool,
        resumes: AtomicUsize,
        news: AtomicUsize,
        kills: AtomicUsize,
        root: String,
    }

    #[async_trait::async_trait]
    impl nexus_agent::Adapter for FlakyExplicitResumeAdapter {
        async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
            Ok(())
        }
        async fn resume(&self, native_root: &str) -> Result<(), nexus_common::NexusError> {
            self.resumes.fetch_add(1, Ordering::SeqCst);
            if self.fail_resume.load(Ordering::SeqCst) {
                return Err(nexus_common::NexusError::Adapter(format!(
                    "transient session/resume timeout for {native_root}"
                )));
            }
            if native_root != self.root {
                return Err(nexus_common::NexusError::Invalid(
                    "unexpected resume root".into(),
                ));
            }
            Ok(())
        }
        async fn new_session_only(&self) -> Result<(), nexus_common::NexusError> {
            self.news.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn inject(&self, _: String) -> Result<(), nexus_agent::adapter::AdapterInjectError> {
            Ok(())
        }
        async fn stream_updates(
            &self,
        ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_common::NexusError> {
            Ok(vec![])
        }
        async fn acp_session_id(&self) -> Option<String> {
            if self.news.load(Ordering::SeqCst) > 0 {
                Some("brand-new-lost-history-root".into())
            } else {
                Some(self.root.clone())
            }
        }
        fn runtime_process_ids(&self) -> Option<nexus_common::RuntimeProcessIds> {
            Some(nexus_common::RuntimeProcessIds {
                os_pid: 4242,
                os_pgid: 4243,
            })
        }
        async fn kill(&self) {
            self.kills.fetch_add(1, Ordering::SeqCst);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let orig_cwd = dir.path().to_string_lossy().into_owned();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let native = Arc::new(FlakyExplicitResumeAdapter {
        fail_resume: AtomicBool::new(true),
        resumes: AtomicUsize::new(0),
        news: AtomicUsize::new(0),
        kills: AtomicUsize::new(0),
        root: "conv-kane-acp-158".into(),
    });
    let mut registry = nexus_agent::AdapterRegistry::new();
    let harness = HarnessId::new("other").unwrap();
    let captured = native.clone();
    registry.register(&harness, Arc::new(move |_| captured.clone()));

    let mut state = crate::daemon::AppState::wire_with_registry(
        Arc::new(daemon.compatibility_store()),
        &nexus_common::Config::default(),
        registry,
    );
    state.session_mints = Arc::new(crate::daemon::session_mint::SessionMintService::in_memory());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let registered = state
        .identity
        .register(nexus_contracts::register::RegisterRequest {
            name: Some("kane-acp-158".into()),
            agent_id: None,
            harness,
            harness_session_id: "conv-kane-acp-158".into(),
            project: "fixture".into(),
            client_key: "ck-kane-acp-158".into(),
            runtime_credential: None,
            tier: nexus_contracts::Tier::Agent,
            kind: Some(nexus_contracts::Kind::Agent),
            locality: Default::default(),
            access: None,
            role: None,
            cwd: Some(orig_cwd.clone()),
        })
        .await
        .unwrap();
    let sessions = nexus_store::repos::Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "acp")
        .await
        .unwrap();
    sessions
        .set_presence(&registered.session_id, Presence::Offline)
        .await
        .unwrap();
    let row = sessions
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .unwrap();
    seed_managed_acp_capsule(&state, &row, "conv-kane-acp-158").await;

    {
        let lease = state.acquire_revive_gate(&row).await;
        state
            .record_operator_stop_under_lease(
                Some(&lease),
                &registered.session_id.0,
                row.agent_id.as_deref(),
            )
            .await
            .unwrap();
    }

    // Transient resume failure during explicit operator resume must fail closed,
    // never fall back to session/new, and leave stored root/transport/cwd intact.
    let err = state
        .explicit_resume_row(row.clone(), None)
        .await
        .expect_err("explicit ACP resume must fail closed on transient adapter error");
    assert!(
        err.message.contains("refusing fresh-session fallback"),
        "unexpected error message: {}",
        err.message
    );
    assert_eq!(native.resumes.load(Ordering::SeqCst), 1);
    assert_eq!(
        native.news.load(Ordering::SeqCst),
        0,
        "explicit ACP resume must never call new_session_only"
    );
    assert_eq!(native.kills.load(Ordering::SeqCst), 1);
    assert!(
        !state
            .agent_concrete
            .as_ref()
            .unwrap()
            .is_live(&registered.session_id),
        "failed explicit resume must not publish a live binding"
    );
    let after_fail = sessions
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_fail.harness_session_id.as_deref(),
        Some("conv-kane-acp-158")
    );
    assert_eq!(after_fail.transport.as_deref(), Some("acp"));
    assert_eq!(after_fail.cwd.as_deref(), Some(orig_cwd.as_str()));
    let capsule_after_fail = nexus_store::repos::IdentitySessions::new(&state.store)
        .find(&registered.session_id.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        capsule_after_fail.native_resume_key.as_deref(),
        Some("conv-kane-acp-158")
    );
    assert_eq!(capsule_after_fail.mode, "headless");
    assert_eq!(capsule_after_fail.backend.as_deref(), Some("acp"));
    assert_eq!(capsule_after_fail.cwd.as_deref(), Some(orig_cwd.as_str()));

    // A wake after the failed resume must not replace the stopped conversation.
    let wake = state.ensure_alive_row(after_fail.clone()).await;
    assert_eq!(native.news.load(Ordering::SeqCst), 0);
    assert!(wake.is_err());
    assert_eq!(native.resumes.load(Ordering::SeqCst), 1);

    // Once the transient failure clears, explicit retry resumes the exact original conversation.
    native.fail_resume.store(false, Ordering::SeqCst);
    let resumed_sid = state.explicit_resume_row(after_fail, None).await.unwrap();
    assert!(!state
        .is_stopped_checked(&registered.session_id.0, row.agent_id.as_deref().unwrap())
        .await
        .unwrap());
    assert_eq!(resumed_sid, registered.session_id);
    assert_eq!(native.resumes.load(Ordering::SeqCst), 2);
    assert_eq!(native.news.load(Ordering::SeqCst), 0);
    assert!(state
        .agent_concrete
        .as_ref()
        .unwrap()
        .is_live(&registered.session_id));
    let after_retry = sessions
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_retry.harness_session_id.as_deref(),
        Some("conv-kane-acp-158")
    );
    assert_eq!(after_retry.transport.as_deref(), Some("acp"));
    assert_eq!(after_retry.cwd.as_deref(), Some(orig_cwd.as_str()));
}

#[tokio::test]
async fn explicit_resume_of_rootless_acp_refuses_fresh_open_before_constructor() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let constructors = Arc::new(AtomicUsize::new(0));
    let captured = constructors.clone();
    let native = Arc::new(ColdRegisteredAdapter::default());
    let native_factory = native.clone();
    let mut registry = nexus_agent::AdapterRegistry::new();
    registry.register(
        &nexus_contracts::HarnessId::new("other").unwrap(),
        Arc::new(move |_| {
            captured.fetch_add(1, Ordering::SeqCst);
            native_factory.clone()
        }),
    );
    let state = crate::daemon::AppState::wire_with_registry(
        Arc::new(daemon.compatibility_store()),
        &nexus_common::Config::default(),
        registry,
    );
    state.hold_automatic_supervision_for_test().await.unwrap();
    let registered = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: None,
            name: Some("rootless-explicit-resume".into()),
            harness: nexus_contracts::HarnessId::new("other").unwrap(),
            harness_session_id: String::new(),
            project: "fixture".into(),
            client_key: "rootless-resume-key".into(),
            runtime_credential: None,
            tier: nexus_contracts::Tier::Agent,
            kind: None,
            locality: Default::default(),
            access: None,
            role: None,
            cwd: Some(dir.path().to_string_lossy().into_owned()),
        })
        .await
        .unwrap();
    nexus_store::repos::Sessions::new(&state.store)
        .set_transport(&registered.session_id, "acp")
        .await
        .unwrap();
    let row = nexus_store::repos::Sessions::new(&state.store)
        .find_by_session_id(&registered.session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(row.harness_session_id.as_deref().is_none_or(str::is_empty));
    assert!(state
        .find_identity_capsule(&registered.session_id)
        .await
        .unwrap()
        .and_then(|c| c.native_resume_key)
        .is_none());
    let lease = state.acquire_revive_gate(&row).await;
    let plan = state
        .build_revive_plan_locked_with_key_and_authority(
            &lease,
            &row,
            None,
            EnsureAuthority::ExplicitOperatorResume,
        )
        .await;
    assert!(
        matches!(plan,Err(PlanRejection::MissingNativeSessionId(ref error)) if error.message.contains("stored native conversation"))
    );
    drop(lease);
    assert_eq!(constructors.load(Ordering::SeqCst), 0);
    assert_eq!(native.opens.load(Ordering::SeqCst), 0);
    assert_eq!(native.news.load(Ordering::SeqCst), 0);
    assert_eq!(native.prompts.load(Ordering::SeqCst), 0);
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn explicit_headed_resume_validates_native_keys_without_model_claim() {
    use std::sync::Arc;
    for (token, transport) in [
        ("codex", "codex-appserver"),
        ("opencode", "opencode-plugin"),
        ("claude", "pty"),
        ("agy", "pty"),
        ("hermes", "pty"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let state = crate::daemon::AppState::wire_with_registry(
            Arc::new(daemon.compatibility_store()),
            &nexus_common::Config::default(),
            nexus_agent::AdapterRegistry::new(),
        );
        state.hold_automatic_supervision_for_test().await.unwrap();
        let kind = nexus_contracts::HarnessId::new(token).unwrap();
        let registered = state
            .identity
            .register(nexus_contracts::RegisterRequest {
                agent_id: None,
                name: Some(format!("missing-{token}")),
                harness: kind.clone(),
                harness_session_id: String::new(),
                project: "fixture".into(),
                client_key: format!("missing-{token}-key"),
                runtime_credential: None,
                tier: nexus_contracts::Tier::Agent,
                kind: None,
                locality: Default::default(),
                access: None,
                role: None,
                cwd: Some(dir.path().to_string_lossy().into_owned()),
            })
            .await
            .unwrap();
        nexus_store::repos::Sessions::new(&state.store)
            .set_transport(&registered.session_id, transport)
            .await
            .unwrap();
        let row = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&registered.session_id)
            .await
            .unwrap()
            .unwrap();
        let before = nexus_store::repos::AgentRuntimes::new(&state.store)
            .find_by_runtime_id(&registered.session_id.0)
            .await
            .unwrap()
            .unwrap();
        let lease = state.acquire_revive_gate(&row).await;
        // The no-supervisor test seam is already-live and must be checked before cold-key
        // requirements. It does not open a process or claim a native observer.
        assert!(matches!(
            state
                .build_revive_plan_locked_with_key_and_authority(
                    &lease,
                    &row,
                    None,
                    EnsureAuthority::ExplicitOperatorResume,
                )
                .await,
            Ok(RevivePlan::AlreadyLive)
        ));
        for requested in [None, Some("")] {
            let error = state
                .explicit_headed_resume_key(&row, &kind, None, requested)
                .await
                .expect_err("missing native conversation was accepted");
            assert!(
                error.message.contains("missing") || error.message.contains("invalid"),
                "{token}: wrong rejection cause: {}",
                error.message
            );
        }
        let native_key = format!("native-{token}-conversation");
        let mut stored_row = row.clone();
        stored_row.harness_session_id = Some(native_key.clone());
        assert_eq!(
            state
                .explicit_headed_resume_key(&stored_row, &kind, None, None)
                .await
                .unwrap(),
            native_key,
            "{token}: a stored key must support exact cold resume"
        );
        assert_eq!(
            state
                .explicit_headed_resume_key(&stored_row, &kind, None, Some(&native_key))
                .await
                .unwrap(),
            native_key
        );
        let mismatch = state
            .explicit_headed_resume_key(&stored_row, &kind, None, Some("another-conversation"))
            .await
            .expect_err("explicit request retargeted the stored conversation");
        assert!(
            mismatch.message.contains("requested"),
            "{token}: {mismatch:?}"
        );
        let mut bound_row = row.clone();
        bound_row.harness_session_id = None;
        nexus_store::repos::NativeThreadBindings::new(&state.store)
            .claim(nexus_store::repos::NewNativeThreadBinding {
                provider: token.into(),
                kind: "conversation".into(),
                native_thread_id: native_key.clone(),
                agent_id: row.agent_id.clone().unwrap(),
                project: row.project.clone(),
                runtime_id: Some(row.session_id.0.clone()),
            })
            .await
            .unwrap();
        let bound_key = state
            .explicit_headed_resume_key(&bound_row, &kind, None, None)
            .await
            .expect("binding-only evidence must retain the selected conversation");
        assert_eq!(bound_key, native_key, "{token}");
        bound_row.harness_session_id = Some(String::new());
        assert_eq!(
            state
                .explicit_headed_resume_key(&bound_row, &kind, None, None)
                .await
                .unwrap(),
            native_key,
            "{token}: empty legacy registration placeholder must not mask durable binding"
        );
        if matches!(token, "claude" | "agy") {
            let tail = state
                .headed_revive_tail_for_row_with_key(&bound_row, &kind, Some(&bound_key))
                .await
                .unwrap();
            assert!(
                tail.iter().any(|arg| arg == &native_key),
                "{token}: {tail:?}"
            );
        }
        let mut foreign = bound_row.clone();
        foreign.agent_id = Some("a_wrong_owner".into());
        let error = state
            .explicit_headed_resume_key(&foreign, &kind, None, None)
            .await
            .expect_err("foreign binding was accepted");
        assert!(
            error.message.contains("another owner"),
            "{token}: {error:?}"
        );
        drop(lease);
        let after = nexus_store::repos::AgentRuntimes::new(&state.store)
            .find_by_runtime_id(&registered.session_id.0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after.model_observer_token, before.model_observer_token,
            "{token}"
        );
        assert_eq!(
            after.model_report_revision, before.model_report_revision,
            "{token}"
        );
        state.teardown_owned_transports_for_shutdown().await;
    }
}

#[tokio::test]
async fn fu2_explicit_expected_key_refuses_unobserved_rootless_and_accepts_observed_exact_root(
) {
    use std::sync::Arc;

    struct RootReportAdapter {
        reported_root: Option<String>,
    }

    #[async_trait::async_trait]
    impl nexus_agent::Adapter for RootReportAdapter {
        async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
            Ok(())
        }
        async fn resume(&self, _native_root: &str) -> Result<(), nexus_common::NexusError> {
            Ok(())
        }
        async fn new_session_only(&self) -> Result<(), nexus_common::NexusError> {
            Ok(())
        }
        async fn inject(&self, _: String) -> Result<(), nexus_agent::adapter::AdapterInjectError> {
            Ok(())
        }
        async fn stream_updates(
            &self,
        ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_common::NexusError> {
            Ok(vec![])
        }
        async fn acp_session_id(&self) -> Option<String> {
            self.reported_root.clone()
        }
    }

    for (observed, reported_root) in [
        (false, None),
        (true, Some("exact-expected-root".to_string())),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let harness = nexus_contracts::HarnessId::new("other").unwrap();
        let mut registry = nexus_agent::AdapterRegistry::new();
        let root_for_factory = reported_root.clone();
        let factory: nexus_agent::AdapterFactory = Arc::new(move |_| {
            Arc::new(RootReportAdapter {
                reported_root: root_for_factory.clone(),
            })
        });
        if observed {
            let profile = nexus_agent::adapter::AdapterModelReportingProfile::new(
                nexus_contracts::ModelReportBackend::new("fixture.t158.observed").unwrap(),
                nexus_contracts::ModelEvidenceCapability::Supported,
                nexus_contracts::ModelEvidenceCapability::Unverified,
                nexus_contracts::ModelEvidenceCapability::Unverified,
                nexus_agent::adapter::AcpModelMetadataDialect::ConfigOptions {
                    source: nexus_contracts::ModelObservationSource::new(
                        "fixture.t158-exact-root",
                    )
                    .unwrap(),
                },
            )
            .unwrap();
            registry.register_observed(&harness, factory, profile);
        } else {
            registry.register(&harness, factory);
        }

        let mut config = nexus_common::Config::default();
        config.revive_on_startup = false;
        let state = crate::daemon::AppState::wire_with_registry(
            Arc::new(daemon.compatibility_store()),
            &config,
            registry,
        );
        state.hold_automatic_supervision_for_test().await.unwrap();
        let registered = state
            .identity
            .register(nexus_contracts::RegisterRequest {
                agent_id: None,
                name: Some("t158-fu2-unknown-root".into()),
                harness: harness.clone(),
                harness_session_id: "exact-expected-root".into(),
                project: "fixture".into(),
                client_key: "t158-fu2-client-key".into(),
                runtime_credential: None,
                tier: nexus_contracts::Tier::Agent,
                kind: None,
                locality: Default::default(),
                access: None,
                role: None,
                cwd: Some(dir.path().to_string_lossy().into_owned()),
            })
            .await
            .unwrap();
        nexus_store::repos::Sessions::new(&state.store)
            .set_transport(&registered.session_id, "acp")
            .await
            .unwrap();
        let row = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&registered.session_id)
            .await
            .unwrap()
            .unwrap();
        seed_managed_acp_capsule(&state, &row, "exact-expected-root").await;
        let row = nexus_store::repos::Sessions::new(&state.store)
            .find_by_session_id(&registered.session_id)
            .await
            .unwrap()
            .unwrap();

        let lease = state.acquire_revive_gate(&row).await;
        let plan = match state
            .build_revive_plan_locked_with_key_and_authority(
                &lease,
                &row,
                Some("exact-expected-root"),
                EnsureAuthority::ExplicitOperatorResume,
            )
            .await
        {
            Ok(plan) => plan,
            Err(_) => panic!("exact-key explicit plan should succeed"),
        };
        drop(lease);

        let unpublished = state
            .spawn_unpublished_runtime(plan)
            .await
            .unwrap()
            .expect("unpublished ACP runtime expected");
        let UnpublishedRuntime::Acp(meta, unpublished, observation) = unpublished else {
            panic!("expected ACP unpublished runtime");
        };

        let lease = state.acquire_revive_gate(&row).await;
        let outcome = state
            .establish_owned_acp_identity(&meta, &unpublished, observation.as_ref())
            .await;
        drop(lease);
        if observed {
            assert!(observation.is_some());
            assert_eq!(unpublished.native_root(), Some("exact-expected-root"));
            outcome.expect("observed exact-root publication must succeed");
            let committed = nexus_store::repos::Sessions::new(&state.store)
                .find_by_session_id(&registered.session_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                committed.harness_session_id.as_deref(),
                Some("exact-expected-root")
            );
        } else {
            assert!(observation.is_none());
            assert!(unpublished.native_root().is_none());
            let err = outcome.expect_err(
                "unobserved rootless adapter must not bypass explicit expected-key confirmation",
            );
            assert_eq!(err.code, nexus_contracts::codes::INVALID_PARAMS);
            assert!(
                err.message.contains("did not report a native root")
                    && err.message.contains("exact-expected-root"),
                "unexpected error: {err:?}"
            );
        }

        unpublished.dispose_loser().await;
        drop(observation);
        state.teardown_owned_transports_for_shutdown().await;
    }
}

#[tokio::test]
async fn headless_codex_resume_ignores_observed_report_and_rollout_unless_explicit_pick() {
    use nexus_harness_codex::storage::CodexRuntimeStateRepo;

    let (store, reporting, row, profile) = resume_store_fixture().await;
    let thread_id = "019f575c-727f-77c0-a93d-65d4c1181537";
    let repo = CodexRuntimeStateRepo::new(&store);

    // No explicit pick persisted -> even though store has observed model_report.configured
    // ("restored-sol"), explicit_model is None and resume must NOT pin a model.
    assert_eq!(repo.find_explicit_model(&row.session_id).await.unwrap(), None);
    assert!(
        explicit_acp_resume_model(thread_id, &profile, None)
            .unwrap()
            .is_none()
    );

    // Persisting an explicit user pick (with optional [effort] suffix) normalizes and survives resume.
    repo.set_explicit_model(&row.session_id, Some("gpt-5.4-mini[high]"))
        .await
        .unwrap();
    let stored_pick = repo.find_explicit_model(&row.session_id).await.unwrap();
    assert_eq!(stored_pick.as_deref(), Some("gpt-5.4-mini"));
    let hint = explicit_acp_resume_model(thread_id, &profile, stored_pick.as_deref())
        .unwrap()
        .expect("explicit user pick must produce resume hint");
    assert_eq!(hint.native_session_id(), thread_id);
    assert_eq!(hint.model_id(), "gpt-5.4-mini");

    // Clearing explicit pick restores harness-default behavior.
    repo.set_explicit_model(&row.session_id, None).await.unwrap();
    assert_eq!(repo.find_explicit_model(&row.session_id).await.unwrap(), None);

    reporting
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
}

#[tokio::test]
async fn split_store_zero_turns_preserves_native_root_all_harnesses() {
    use std::sync::Arc;

    for token in ["claude", "codex", "opencode", "agy"] {
        // Headless (`acp`) split store: zero local turns, no observed model/telemetry,
        // stored native root must survive both AutomaticWake and ExplicitOperatorResume
        // with RefuseFreshSession.
        let acp_dir = tempfile::tempdir().unwrap();
        let acp_daemon =
            nexus_store::DaemonStore::open(acp_dir.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let native = Arc::new(ColdRegisteredAdapter::default());
        let native_factory = native.clone();
        let mut registry = nexus_agent::AdapterRegistry::new();
        let kind = HarnessId::new(token).unwrap();
        registry.register(&kind, Arc::new(move |_| native_factory.clone()));
        let acp_state = crate::daemon::AppState::wire_with_registry(
            Arc::new(acp_daemon.compatibility_store()),
            &nexus_common::Config::default(),
            registry,
        );
        acp_state
            .hold_automatic_supervision_for_test()
            .await
            .unwrap();
        assert!(acp_state.store.has_split_authority());
        let acp_root = format!("saved-root-{token}-acp");
        let acp_reg = acp_state
            .identity
            .register(nexus_contracts::RegisterRequest {
                agent_id: None,
                name: Some(format!("split-acp-{token}")),
                harness: kind.clone(),
                harness_session_id: acp_root.clone(),
                project: "fixture".into(),
                client_key: format!("split-acp-key-{token}"),
                runtime_credential: None,
                tier: nexus_contracts::Tier::Agent,
                kind: None,
                locality: Default::default(),
                access: None,
                role: None,
                cwd: Some(acp_dir.path().to_string_lossy().into_owned()),
            })
            .await
            .unwrap();
        nexus_store::repos::Sessions::new(&acp_state.store)
            .set_transport(&acp_reg.session_id, "acp")
            .await
            .unwrap();
        acp_state
            .store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET transport='acp' WHERE runtime_id=?1",
                [acp_reg.session_id.0.as_str()],
            )
            .await
            .unwrap();
        let acp_row = nexus_store::repos::Sessions::new(&acp_state.store)
            .find_by_session_id(&acp_reg.session_id)
            .await
            .unwrap()
            .unwrap();
        seed_managed_acp_capsule(&acp_state, &acp_row, &acp_root).await;
        for authority in [
            EnsureAuthority::AutomaticWake,
            EnsureAuthority::ExplicitOperatorResume,
        ] {
            let lease = acp_state.acquire_revive_gate(&acp_row).await;
            let plan = acp_state
                .build_revive_plan_locked_with_key_and_authority(
                    &lease, &acp_row, None, authority,
                )
                .await;
            match plan {
                Ok(RevivePlan::Acp(meta, _, _, _, _, _, fallback, _, _)) => {
                    assert_eq!(
                        meta.row.harness_session_id.as_deref(),
                        Some(acp_root.as_str()),
                        "{token} {authority:?} must preserve stored native root"
                    );
                    assert_eq!(
                        fallback,
                        nexus_agent::service::AcpResumeFallback::RefuseFreshSession,
                        "{token} {authority:?} must never fall back to session/new"
                    );
                }
                Err(PlanRejection::ReadinessHold("login_keyring_not_ready"))
                    if token == "agy" =>
                {
                    assert_eq!(native.opens.load(std::sync::atomic::Ordering::SeqCst), 0);
                    assert_eq!(native.news.load(std::sync::atomic::Ordering::SeqCst), 0);
                    let saved = nexus_store::repos::Sessions::new(&acp_state.store)
                        .find_by_session_id(&acp_reg.session_id)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(saved.harness_session_id.as_deref(), Some(acp_root.as_str()));
                }
                Err(e) => panic!("{token} {authority:?} plan failed: {}", e.reason_code()),
                Ok(_) => panic!("{token} {authority:?} must produce RevivePlan::Acp"),
            }
        }
        acp_state.teardown_owned_transports_for_shutdown().await;
    }
}

#[tokio::test]
async fn split_store_automatic_wake_without_root_refuses_fresh_open() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let constructors = Arc::new(AtomicUsize::new(0));
    let captured = constructors.clone();
    let native = Arc::new(ColdRegisteredAdapter::default());
    let native_factory = native.clone();
    let mut registry = nexus_agent::AdapterRegistry::new();
    let kind = HarnessId::new("other").unwrap();
    registry.register(
        &kind,
        Arc::new(move |_| {
            captured.fetch_add(1, Ordering::SeqCst);
            native_factory.clone()
        }),
    );
    let state = crate::daemon::AppState::wire_with_registry(
        Arc::new(daemon.compatibility_store()),
        &nexus_common::Config::default(),
        registry,
    );
    state.hold_automatic_supervision_for_test().await.unwrap();
    assert!(state.store.has_split_authority());
    let reg = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: None,
            name: Some("split-wake-rootless".into()),
            harness: kind,
            harness_session_id: String::new(),
            project: "fixture".into(),
            client_key: "split-wake-rootless-key".into(),
            runtime_credential: None,
            tier: nexus_contracts::Tier::Agent,
            kind: None,
            locality: Default::default(),
            access: None,
            role: None,
            cwd: Some(dir.path().to_string_lossy().into_owned()),
        })
        .await
        .unwrap();
    nexus_store::repos::Sessions::new(&state.store)
        .set_transport(&reg.session_id, "acp")
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET transport='acp' WHERE runtime_id=?1",
            [reg.session_id.0.as_str()],
        )
        .await
        .unwrap();
    let row = nexus_store::repos::Sessions::new(&state.store)
        .find_by_session_id(&reg.session_id)
        .await
        .unwrap()
        .unwrap();
    let lease = state.acquire_revive_gate(&row).await;
    let plan = state
        .build_revive_plan_locked_with_key_and_authority(
            &lease,
            &row,
            None,
            EnsureAuthority::AutomaticWake,
        )
        .await;
    assert!(
        matches!(plan, Err(PlanRejection::MissingNativeSessionId(ref error)) if error.message.contains("stored native conversation")),
        "split-store AutomaticWake without root must refuse session/new"
    );
    drop(lease);
    assert_eq!(constructors.load(Ordering::SeqCst), 0);
    assert_eq!(native.opens.load(Ordering::SeqCst), 0);
    assert_eq!(native.news.load(Ordering::SeqCst), 0);
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn split_store_genuinely_unused_agent_starts_on_first_message_and_step_vetoes_fresh() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    // 1. Genuinely unused self-registered ACP agent on split store (normal registration writes
    //    no transport, no native root, no durable steps, no model/telemetry history):
    //    AutomaticWake plans its initial fresh open, while explicit resume/takeover still
    //    refuse a missing stored native conversation with zero constructor/open calls.
    let dir = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let constructors = Arc::new(AtomicUsize::new(0));
    let captured = constructors.clone();
    let native = Arc::new(ColdRegisteredAdapter::default());
    let native_factory = native.clone();
    let mut registry = nexus_agent::AdapterRegistry::new();
    let kind = HarnessId::new("other").unwrap();
    registry.register(
        &kind,
        Arc::new(move |_| {
            captured.fetch_add(1, Ordering::SeqCst);
            native_factory.clone()
        }),
    );
    let state = crate::daemon::AppState::wire_with_registry(
        Arc::new(daemon.compatibility_store()),
        &nexus_common::Config::default(),
        registry,
    );
    state.hold_automatic_supervision_for_test().await.unwrap();
    assert!(state.store.has_split_authority());
    let reg = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: None,
            name: Some("split-unused-agent".into()),
            harness: kind,
            harness_session_id: String::new(),
            project: "fixture".into(),
            client_key: "split-unused-key".into(),
            runtime_credential: None,
            tier: nexus_contracts::Tier::Agent,
            kind: None,
            locality: Default::default(),
            access: None,
            role: None,
            cwd: Some(dir.path().to_string_lossy().into_owned()),
        })
        .await
        .unwrap();
    let row = nexus_store::repos::Sessions::new(&state.store)
        .find_by_session_id(&reg.session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(row.transport.is_none());
    let lease = state.acquire_revive_gate(&row).await;
    let plan = state
        .build_revive_plan_locked_with_key_and_authority(
            &lease,
            &row,
            None,
            EnsureAuthority::AutomaticWake,
        )
        .await
        .unwrap_or_else(|e| {
            panic!(
                "unused self-registered split-store AutomaticWake must plan fresh open: {}",
                e.reason_code()
            )
        });
    match plan {
        RevivePlan::Acp(meta, _, _, _, _, _, _, _, _) => {
            assert!(meta.row.harness_session_id.is_none());
        }
        _ => panic!("expected RevivePlan::Acp for genuinely unused self-registered agent"),
    }
    drop(lease);
    for authority in [
        EnsureAuthority::ExplicitOperatorResume,
        EnsureAuthority::ExplicitOperatorTakeover,
    ] {
        let lease = state.acquire_revive_gate(&row).await;
        let plan = state
            .build_revive_plan_locked_with_key_and_authority(&lease, &row, None, authority)
            .await;
        assert!(
            matches!(plan, Err(PlanRejection::MissingNativeSessionId(ref error)) if error.message.contains("stored native conversation")),
            "{authority:?} must refuse fresh open for rootless transportless agent"
        );
        drop(lease);
    }
    assert_eq!(constructors.load(Ordering::SeqCst), 0);
    assert_eq!(native.opens.load(Ordering::SeqCst), 0);
    assert_eq!(native.news.load(Ordering::SeqCst), 0);

    // 2. Durable main step in identity DB vetoes fresh open even with no root and no transport.
    state
        .store
        .identity_conn()
        .execute(
            "INSERT INTO conversation_steps (
                session_id, helper_id, step_number, step_id, kind, source, occurred_at_ms, assigned_at_ms
             ) VALUES (?1, '', 1000000000, 'step_fixture_1', 'user_input', 'daemon', 1, 1)",
            libsql::params![reg.session_id.0.clone()],
        )
        .await
        .unwrap();
    for authority in [
        EnsureAuthority::AutomaticWake,
        EnsureAuthority::ExplicitOperatorResume,
    ] {
        let lease = state.acquire_revive_gate(&row).await;
        let plan = state
            .build_revive_plan_locked_with_key_and_authority(&lease, &row, None, authority)
            .await;
        assert!(
            matches!(plan, Err(PlanRejection::MissingNativeSessionId(ref error)) if error.message.contains("stored native conversation")),
            "{authority:?} must refuse session/new when a durable step exists"
        );
    }
    state.teardown_owned_transports_for_shutdown().await;
}
