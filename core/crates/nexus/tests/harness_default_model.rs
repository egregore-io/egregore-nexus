//! T-536 regression tests:
//! Nexus must never inject a model or effort override at launch, resume, or session start
//! unless the user explicitly picked a model/effort for that agent. Otherwise the harness's
//! own default applies.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus::daemon::app::AppState;
use nexus::daemon::services::acp_session::CallRequest;
use nexus_agent::adapter::engine::LaunchCtx;
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, StreamEvent};
use nexus_common::{Config, NexusError};
use nexus_contracts::{Caller, ContractError, HarnessId, Locality, SessionId, Tier};
use nexus_harness_codex::app_server::supervisor::{
    config_overrides, thread_launch_config_from_opts, SupervisorOpts,
};
use nexus_harness_codex::storage::CodexRuntimeStateRepo;
use nexus_harness_codex::CodexAdapter;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;

fn unique_db_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("nx-t536-{label}-{}-{nanos}.db", std::process::id()))
}

fn cleanup_db(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", path.display(), suffix));
        let _ = std::fs::remove_file(p);
    }
}

fn human_admin_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("s_t536_admin".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

#[derive(Default)]
struct RecordedLaunches {
    ctxs: Mutex<Vec<LaunchCtx>>,
}

struct RecordingCodexAcpAdapter {
    native_root: String,
    recorded: Arc<RecordedLaunches>,
    ctx: LaunchCtx,
}

#[async_trait]
impl Adapter for RecordingCodexAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.recorded.ctxs.lock().unwrap().push(self.ctx.clone());
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        self.recorded.ctxs.lock().unwrap().push(self.ctx.clone());
        Ok(())
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    async fn acp_session_id(&self) -> Option<String> {
        Some(self.native_root.clone())
    }

    async fn acp_call(
        &self,
        _method: &str,
        _params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        Ok(serde_json::json!({ "ok": true }))
    }

    async fn acp_state(&self) -> Result<serde_json::Value, ContractError> {
        Ok(serde_json::json!({
            "session": {
                "sessionId": self.native_root,
                "configOptions": [
                    {
                        "id": "model",
                        "category": "model",
                        "type": "select",
                        "currentValue": "gpt-5.4-mini",
                        "options": [
                            { "value": "gpt-5.4" },
                            { "value": "gpt-5.4-mini" }
                        ]
                    },
                    {
                        "id": "mode",
                        "category": "mode",
                        "type": "select",
                        "currentValue": "auto",
                        "options": [
                            { "value": "auto" },
                            { "value": "plan" }
                        ]
                    }
                ]
            }
        }))
    }

    async fn kill(&self) {}
}

#[tokio::test]
async fn headless_codex_resume_uses_harness_default_unless_explicitly_picked() {
    let db_path = unique_db_path("codex-acp-resume");
    let rollout_dir = tempfile::tempdir().unwrap();
    let native_root = "019f575c-727f-77c0-a93d-65d4c1181537";
    let sessions_dir = rollout_dir.path().join("sessions/2026/07/13");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::write(
        sessions_dir.join(format!("rollout-2026-07-13T01-25-04-{native_root}.jsonl")),
        format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{native_root}\"}}}}\n\
             {{\"type\":\"turn_context\",\"payload\":{{\"model\":\"gpt-5.4-rollout\",\"effort\":\"high\"}}}}\n"
        ),
    )
    .unwrap();

    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();

    let agent_id = "a_t536_codex";
    let session_id = SessionId("s_t536_codex".into());

    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some("codex-default".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("codex-default".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some(native_root.into()),
            client_key: Some("ck_t536".into()),
            cwd: Some(rollout_dir.path().to_string_lossy().into_owned()),
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?2 WHERE session_id = ?1",
            libsql::params![session_id.0.clone(), agent_id],
        )
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session_id.0.clone(),
            agent_id: agent_id.into(),
            harness: "codex".into(),
            cwd: Some(rollout_dir.path().to_string_lossy().into_owned()),
            transport: Some("acp".into()),
            presence: Some("offline".into()),
            active: true,
        })
        .await
        .unwrap();

    // Seed a passively observed model_report (ObserverReplaced / mismatched model) AND a
    // rollout file with turn_context.model — neither is an explicit user pick.
    store
        .conn
        .execute(
            "UPDATE agent_runtimes SET model_report_revision = 5, model_report_json = ?2 WHERE runtime_id = ?1",
            libsql::params![
                session_id.0.clone(),
                serde_json::json!({
                    "backend": "codex.acp",
                    "observerActive": false,
                    "reportRevision": 5,
                    "configured": {
                        "status": "unknown",
                        "capability": "supported",
                        "reason": "observer_replaced"
                    },
                    "turnSelected": {"status": "unknown", "capability": "unverified"},
                    "responseReported": {"status": "unknown", "capability": "unverified"}
                })
                .to_string()
            ],
        )
        .await
        .unwrap();

    let recorded = Arc::new(RecordedLaunches::default());
    let mut registry = AdapterRegistry::new();
    let rec_clone = Arc::clone(&recorded);
    let root_owned = native_root.to_string();
    let codex_harness = HarnessId::new("codex").unwrap();
    registry.register_observed(
        &codex_harness,
        Arc::new(move |ctx| {
            Arc::new(RecordingCodexAcpAdapter {
                native_root: root_owned.clone(),
                recorded: Arc::clone(&rec_clone),
                ctx,
            })
        }),
        CodexAdapter::model_reporting_profile(),
    );

    let app = AppState::wire_with_registry(Arc::clone(&store), &Config::default(), registry);
    app.wait_for_runtime_identity_ready().await.unwrap();

    // 1. Resume with NO explicit user pick: must succeed (no refusal over ObserverReplaced)
    //    and pass resume_configured_model = None so Codex uses its own default model.
    Box::pin(app.ensure_alive_agent(agent_id))
        .await
        .expect("resume without explicit pick must succeed using harness default");

    {
        let launches = recorded.ctxs.lock().unwrap();
        assert_eq!(launches.len(), 1);
        assert!(
            launches[0].resume_configured_model.is_none(),
            "passive observation / rollout must NOT inject resume_configured_model"
        );
    }

    // 2. Non-model config option ("mode") must NOT record an explicit model pick.
    let caller = human_admin_caller();
    Box::pin(app.acp_session_call(
        &caller,
        CallRequest {
            agent_id: agent_id.into(),
            expected_session_id: session_id.0.clone(),
            method: "session/set_config_option".into(),
            params: serde_json::json!({
                "sessionId": session_id.0,
                "configId": "mode",
                "value": "plan"
            }),
        },
    ))
    .await
    .unwrap();
    assert_eq!(
        CodexRuntimeStateRepo::new(&store)
            .find_explicit_model(&session_id)
            .await
            .unwrap(),
        None,
        "changing mode must not record an explicit model pick"
    );

    // 3. Explicit user model pick via session/set_config_option(configId="model") IS recorded.
    Box::pin(app.acp_session_call(
        &caller,
        CallRequest {
            agent_id: agent_id.into(),
            expected_session_id: session_id.0.clone(),
            method: "session/set_config_option".into(),
            params: serde_json::json!({
                "sessionId": session_id.0,
                "configId": "model",
                "value": "gpt-5.4-mini"
            }),
        },
    ))
    .await
    .unwrap();
    assert_eq!(
        CodexRuntimeStateRepo::new(&store)
            .find_explicit_model(&session_id)
            .await
            .unwrap()
            .as_deref(),
        Some("gpt-5.4-mini")
    );

    // 4. Explicit user model pick via session/set_model (with [effort] suffix) normalizes & persists.
    Box::pin(app.acp_session_call(
        &caller,
        CallRequest {
            agent_id: agent_id.into(),
            expected_session_id: session_id.0.clone(),
            method: "session/set_model".into(),
            params: serde_json::json!({
                "sessionId": session_id.0,
                "modelId": "gpt-5.4-nano[high]"
            }),
        },
    ))
    .await
    .unwrap();
    assert_eq!(
        CodexRuntimeStateRepo::new(&store)
            .find_explicit_model(&session_id)
            .await
            .unwrap()
            .as_deref(),
        Some("gpt-5.4-nano")
    );

    // Simulate daemon restart (fresh AppState over the same store) and resume again:
    // now the explicit user pick persisted in codex_runtime_state MUST survive resume.
    let mut registry2 = AdapterRegistry::new();
    let rec_clone2 = Arc::clone(&recorded);
    let root_owned2 = native_root.to_string();
    registry2.register_observed(
        &codex_harness,
        Arc::new(move |ctx| {
            Arc::new(RecordingCodexAcpAdapter {
                native_root: root_owned2.clone(),
                recorded: Arc::clone(&rec_clone2),
                ctx,
            })
        }),
        CodexAdapter::model_reporting_profile(),
    );
    let app2 = AppState::wire_with_registry(Arc::clone(&store), &Config::default(), registry2);
    app2.wait_for_runtime_identity_ready().await.unwrap();
    Box::pin(app2.ensure_alive_agent(agent_id))
        .await
        .expect("resume with explicit user pick must succeed");

    {
        let launches = recorded.ctxs.lock().unwrap();
        assert_eq!(launches.len(), 2);
        let hint = launches[1]
            .resume_configured_model
            .as_ref()
            .expect("explicit user pick must be restored on resume");
        assert_eq!(hint.native_session_id(), native_root);
        assert_eq!(hint.model_id(), "gpt-5.4-nano");
    }

    cleanup_db(&db_path);
}

#[test]
fn fresh_codex_acp_launch_does_not_inject_model_or_effort() {
    let adapter = CodexAdapter::new(LaunchCtx::default());
    let cmd = adapter.command();
    assert!(
        !cmd.args.iter().any(|a| a == "--model"
            || a.starts_with("--model=")
            || a.contains("model_reasoning_effort")),
        "fresh Codex ACP launch must not inject model/effort CLI flags: {:?}",
        cmd.args
    );
    if let Some((_, raw)) = cmd.env.iter().rev().find(|(k, _)| k == "CODEX_CONFIG") {
        let parsed: serde_json::Value = serde_json::from_str(raw).unwrap();
        assert!(
            parsed.get("model").is_none(),
            "fresh Codex ACP launch must not inject CODEX_CONFIG.model: {parsed}"
        );
        assert!(
            parsed.get("model_reasoning_effort").is_none(),
            "fresh Codex ACP launch must not inject CODEX_CONFIG.model_reasoning_effort: {parsed}"
        );
    }
}

#[test]
fn headed_claude_revive_respects_default_and_explicit_pick() {
    use nexus_harness_claude::headed::{
        build_revive_tail, effort_flag_from_tail, model_flag_from_tail,
    };

    assert_eq!(
        model_flag_from_tail(&["--resume".into(), "id-1".into()]),
        None
    );
    assert_eq!(
        effort_flag_from_tail(&["--resume".into(), "id-1".into()]),
        None
    );
    assert_eq!(
        build_revive_tail("native-123", None, None),
        vec!["--resume", "native-123"],
        "headed Claude revive with no explicit pick must pass no --model or --effort"
    );
    assert_eq!(
        build_revive_tail("native-123", Some("claude-opus-4-6"), Some("high")),
        vec![
            "--resume",
            "native-123",
            "--model",
            "claude-opus-4-6",
            "--effort",
            "high"
        ],
        "headed Claude revive must preserve explicit user model and effort picks"
    );
}

#[test]
fn headed_codex_appserver_respects_default_and_explicit_pick() {
    let default_overrides = config_overrides(None, None, None, None);
    assert!(
        !default_overrides.iter().any(|a| a.starts_with("model=")),
        "Codex app-server default config_overrides must not set model: {default_overrides:?}"
    );
    let explicit_overrides = config_overrides(Some("gpt-5.4-mini"), None, None, None);
    assert!(
        explicit_overrides
            .iter()
            .any(|a| a == "model=\"gpt-5.4-mini\""),
        "Codex app-server explicit model must be respected: {explicit_overrides:?}"
    );

    let default_opts = SupervisorOpts {
        codex_exe: "codex".into(),
        session_dir: PathBuf::from("/tmp/t536-codex"),
        codex_home: None,
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: Vec::new(),
    };
    assert_eq!(thread_launch_config_from_opts(&default_opts).model, None);

    let explicit_opts = SupervisorOpts {
        model: Some("gpt-5.4-mini".into()),
        ..default_opts
    };
    assert_eq!(
        thread_launch_config_from_opts(&explicit_opts)
            .model
            .as_deref(),
        Some("gpt-5.4-mini")
    );
}

#[test]
fn headless_claude_and_antigravity_do_not_inject_model_or_effort() {
    let claude = nexus_harness_claude::ClaudeAdapter::new(LaunchCtx::default());
    let claude_cmd = claude.command();
    assert!(
        !claude_cmd.args.iter().any(|a| {
            a == "--model"
                || a.starts_with("--model=")
                || a == "--effort"
                || a.starts_with("--effort=")
        }),
        "fresh Claude ACP launch must not inject --model/--effort: {:?}",
        claude_cmd.args
    );
    assert!(
        !claude_cmd
            .env
            .iter()
            .any(|(k, _)| k == "CLAUDE_CODE_EFFORT_LEVEL" || k == "ANTHROPIC_MODEL"),
        "fresh Claude ACP launch must not inject model/effort env vars"
    );

    let agy_tail = nexus_harness_antigravity::headed::build_revive_tail("conv-1", &[], None);
    assert_eq!(agy_tail, vec!["--conversation", "conv-1"]);

    let agy = nexus_harness_antigravity::AntigravityAdapter::new(LaunchCtx::default());
    let agy_cmd = agy.command();
    assert!(
        !agy_cmd.args.iter().any(|a| {
            a == "--model"
                || a.starts_with("--model=")
                || a == "--effort"
                || a.starts_with("--effort=")
        }),
        "fresh Antigravity ACP launch must not inject --model/--effort: {:?}",
        agy_cmd.args
    );
}
