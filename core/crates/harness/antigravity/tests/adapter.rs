use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_agent::adapter::engine::{HarnessCommand, LaunchCtx};
use nexus_agent::{Adapter, AdapterRegistry};
use nexus_contracts::model_report::{
    ModelEvidenceValue, ModelObservationSink, ModelProfileIdentity, NativeModelUpdate,
};
use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue, TokenUsageScope};
use nexus_contracts::{AgentUpdateKind, HarnessId, TurnState};
use nexus_harness_antigravity::{AntigravityAdapter, HARNESS_ID, STRIPPED_AMBIENT_API_KEYS};
use serde_json::{json, Value};

const AGY_1_5_14_INITIALIZE: &str = include_str!("fixtures/agy-1.5.14/acp_initialize.json");
const AGY_1_5_14_SESSION_NEW: &str = include_str!("fixtures/agy-1.5.14/acp_session_new.json");
const AGY_1_5_14_SESSION_PROMPT: &str = include_str!("fixtures/agy-1.5.14/acp_session_prompt.json");
const AGY_1_5_14_USAGE_UPDATES: &str = include_str!("fixtures/agy-1.5.14/acp_usage_updates.json");
const AGY_1_5_14_SESSION_RESUME: &str = include_str!("fixtures/agy-1.5.14/acp_session_resume.json");
const AGY_1_5_14_SESSION_ID: &str = "c5c16e7f-d7eb-4d67-9805-1904d1be62ca";

struct RecordingSink {
    identity: ModelProfileIdentity,
    root: Mutex<Option<String>>,
    models: Mutex<Vec<NativeModelUpdate>>,
    telemetry: Mutex<Vec<NativeTelemetryUpdate>>,
}

impl RecordingSink {
    fn new(identity: ModelProfileIdentity) -> Self {
        Self {
            identity,
            root: Mutex::new(None),
            models: Mutex::new(Vec::new()),
            telemetry: Mutex::new(Vec::new()),
        }
    }
}

impl ModelObservationSink for RecordingSink {
    fn accepts_profile(&self, profile: &ModelProfileIdentity) -> bool {
        self.identity.matches(profile)
    }

    fn bind_native_root(&self, root: &str) -> bool {
        let mut current = self.root.lock().unwrap();
        if let Some(existing) = current.as_ref() {
            existing == root
        } else {
            *current = Some(root.into());
            true
        }
    }

    fn observe(&self, update: NativeModelUpdate) -> bool {
        if self.root.lock().unwrap().as_deref() != Some(&update.native_session_id) {
            return false;
        }
        self.models.lock().unwrap().push(update);
        true
    }

    fn observe_telemetry(&self, update: NativeTelemetryUpdate) -> bool {
        let session_id = match &update {
            NativeTelemetryUpdate::Usage {
                native_session_id, ..
            }
            | NativeTelemetryUpdate::Context {
                native_session_id, ..
            }
            | NativeTelemetryUpdate::Quota {
                native_session_id, ..
            } => native_session_id.as_str(),
        };
        if self.root.lock().unwrap().as_deref() != Some(session_id) {
            return false;
        }
        self.telemetry.lock().unwrap().push(update);
        true
    }

    fn revoke(&self) {}
}

fn observed_adapter(
    profile: nexus_agent::adapter::AdapterModelReportingProfile,
    command: HarnessCommand,
    sink: Arc<RecordingSink>,
) -> Arc<dyn Adapter> {
    let id = HarnessId::new(HARNESS_ID).expect("valid harness id");
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &id,
        Arc::new(move |ctx| {
            Arc::new(AntigravityAdapter::with_command_and_context(
                command.clone(),
                ctx,
            )) as Arc<dyn Adapter>
        }),
        profile,
    );
    registry
        .select(&id)
        .expect("registered")
        .instantiate_observed(LaunchCtx::default(), sink)
        .expect("observed instantiation")
}

fn fake_command(extra_env: Vec<(String, String)>) -> HarnessCommand {
    HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_antigravity_acp_agent").into(),
        env: extra_env,
        ..Default::default()
    }
}

fn usage_update_params_json() -> String {
    let envelopes: Vec<Value> =
        serde_json::from_str(AGY_1_5_14_USAGE_UPDATES).expect("valid agy 1.5.14 usage updates");
    let params: Vec<Value> = envelopes
        .into_iter()
        .map(|envelope| envelope["params"].clone())
        .collect();
    serde_json::to_string(&params).expect("serialize params")
}

#[test]
fn new_adapter_sets_auto_update_off_and_strips_ambient_api_keys() {
    let adapter = AntigravityAdapter::new(LaunchCtx {
        cwd: Some("/tmp/agy-test".into()),
        env: vec![("NEXUS_NAME".into(), "ag1".into())],
        ..Default::default()
    });
    let cmd = adapter.command();
    assert_eq!(cmd.args, vec!["acp"]);
    assert_eq!(cmd.cwd.as_deref(), Some("/tmp/agy-test"));
    assert!(
        cmd.env
            .iter()
            .any(|(k, v)| k == "AGY_CLI_DISABLE_AUTO_UPDATE" && v == "1"),
        "AGY_CLI_DISABLE_AUTO_UPDATE=1 must be set by default"
    );
    assert!(
        cmd.env.iter().any(|(k, v)| k == "NEXUS_NAME" && v == "ag1"),
        "launch identity env must be preserved"
    );
    for key in STRIPPED_AMBIENT_API_KEYS {
        assert!(
            adapter.stripped_env().iter().any(|k| k == key),
            "ambient key {key} must be stripped by default"
        );
    }
}

#[test]
fn explicit_api_key_in_launch_ctx_is_not_stripped() {
    let adapter = AntigravityAdapter::new(LaunchCtx {
        env: vec![
            ("GEMINI_API_KEY".into(), "explicit-key".into()),
            ("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "0".into()),
        ],
        ..Default::default()
    });
    let cmd = adapter.command();
    assert!(
        !adapter.stripped_env().iter().any(|k| k == "GEMINI_API_KEY"),
        "explicitly supplied GEMINI_API_KEY must not be stripped"
    );
    assert!(
        adapter.stripped_env().iter().any(|k| k == "GOOGLE_API_KEY"),
        "unspecified GOOGLE_API_KEY must still be stripped"
    );
    assert_eq!(
        cmd.env
            .iter()
            .filter(|(k, _)| k == "AGY_CLI_DISABLE_AUTO_UPDATE")
            .count(),
        1,
        "explicit AGY_CLI_DISABLE_AUTO_UPDATE must not be duplicated"
    );
    assert!(cmd
        .env
        .iter()
        .any(|(k, v)| k == "AGY_CLI_DISABLE_AUTO_UPDATE" && v == "0"));
}

#[tokio::test]
async fn open_inject_and_stream_completes_turn_and_reports_configured_model() {
    let profile = AntigravityAdapter::model_reporting_profile();
    let sink = Arc::new(RecordingSink::new(profile.identity().clone()));

    let adapter = observed_adapter(
        profile,
        fake_command(vec![
            (
                "FAKE_ACP_RAW_INITIALIZE".into(),
                AGY_1_5_14_INITIALIZE.into(),
            ),
            ("FAKE_ACP_RAW_NEW".into(), AGY_1_5_14_SESSION_NEW.into()),
            ("FAKE_ACP_REPLY".into(), "bare".into()),
            ("FAKE_ACP_REPLY_BODY".into(), "pong".into()),
        ]),
        sink.clone(),
    );

    adapter.open_session().await.expect("open_session");
    assert_eq!(
        adapter.acp_session_id().await.as_deref(),
        Some(AGY_1_5_14_SESSION_ID)
    );

    adapter.inject("ping".into()).await.expect("inject");
    assert_eq!(adapter.observe_turn().state, TurnState::VerifiedIdle);

    let text: String = adapter
        .stream_updates()
        .await
        .expect("stream_updates")
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .collect();
    adapter.kill().await;

    assert_eq!(text, "pong");
    let models = sink.models.lock().unwrap();
    assert_eq!(
        models.len(),
        1,
        "model observation expected from captured agy 1.5.14 session/new"
    );
    assert_eq!(models[0].native_session_id, AGY_1_5_14_SESSION_ID);
    assert!(
        matches!(&models[0].value, ModelEvidenceValue::Observed(obs) if obs.model_id == "gemini-4-neon" && obs.source.as_str() == "antigravity.acp.config_options"),
        "expected observed gemini-4-neon from agy 1.5.14 fixture, got {:?}",
        models[0].value
    );
}

#[tokio::test]
async fn open_inject_reports_model_usage_and_context_from_real_agy_1_5_14_fixtures() {
    let profile = AntigravityAdapter::model_reporting_profile();
    let sink = Arc::new(RecordingSink::new(profile.identity().clone()));

    let adapter = observed_adapter(
        profile,
        fake_command(vec![
            (
                "FAKE_ACP_RAW_INITIALIZE".into(),
                AGY_1_5_14_INITIALIZE.into(),
            ),
            ("FAKE_ACP_RAW_NEW".into(), AGY_1_5_14_SESSION_NEW.into()),
            (
                "FAKE_ACP_RAW_PROMPT".into(),
                AGY_1_5_14_SESSION_PROMPT.into(),
            ),
            (
                "FAKE_ACP_RAW_MODEL_UPDATES".into(),
                usage_update_params_json(),
            ),
        ]),
        sink.clone(),
    );

    adapter.open_session().await.expect("open_session");
    adapter
        .inject("reply with ok".into())
        .await
        .expect("inject");
    assert_eq!(adapter.observe_turn().state, TurnState::VerifiedIdle);
    adapter.kill().await;

    let models = sink.models.lock().unwrap();
    assert_eq!(models.len(), 1);
    assert!(
        matches!(&models[0].value, ModelEvidenceValue::Observed(obs) if obs.model_id == "gemini-4-neon" && obs.source.as_str() == "antigravity.acp.config_options"),
        "expected configured model from agy 1.5.14 session/new, got {:?}",
        models[0].value
    );

    let telemetry = sink.telemetry.lock().unwrap();
    let mut contexts = Vec::new();
    let mut usages = Vec::new();
    for update in telemetry.iter() {
        match update {
            NativeTelemetryUpdate::Context {
                native_session_id,
                value,
            } => {
                assert_eq!(native_session_id, AGY_1_5_14_SESSION_ID);
                let NativeTelemetryValue::Observed(obs) = value else {
                    panic!("expected observed context, got {value:?}");
                };
                assert_eq!(
                    obs.metadata.source.as_str(),
                    nexus_harness_telemetry::ANTIGRAVITY_CONTEXT_SOURCE
                );
                contexts.push((
                    obs.used_tokens.as_ref().map(|v| v.value.get()),
                    obs.effective_capacity_tokens
                        .as_ref()
                        .map(|v| v.value.get()),
                    obs.remaining_tokens.as_ref().map(|v| v.value.get()),
                ));
            }
            NativeTelemetryUpdate::Usage {
                native_session_id,
                value,
            } => {
                assert_eq!(native_session_id, AGY_1_5_14_SESSION_ID);
                let NativeTelemetryValue::Observed(obs) = value else {
                    panic!("expected observed prompt usage, got {value:?}");
                };
                assert_eq!(
                    obs.metadata.source.as_str(),
                    nexus_harness_telemetry::ANTIGRAVITY_PROMPT_USAGE_SOURCE
                );
                assert_eq!(obs.scope, TokenUsageScope::LastPrompt);
                usages.push((
                    obs.input_tokens.map(|v| v.get()),
                    obs.output_tokens.map(|v| v.get()),
                    obs.cache_read_tokens.map(|v| v.get()),
                    obs.cache_write_tokens.map(|v| v.get()),
                    obs.reasoning_tokens.map(|v| v.get()),
                    obs.total_tokens.map(|v| v.get()),
                ));
            }
            other => panic!("unexpected telemetry update from agy 1.5.14 fixture: {other:?}"),
        }
    }

    assert_eq!(
        contexts,
        vec![
            (Some(0), Some(1_048_576), Some(1_048_576)),
            (Some(8_930), Some(1_048_576), Some(1_039_646)),
        ],
        "expected both real agy 1.5.14 usage_update context observations"
    );
    assert_eq!(
        usages,
        vec![(
            Some(8_905),
            Some(25),
            Some(0),
            Some(0),
            Some(21),
            Some(8_930)
        )],
        "expected real agy 1.5.14 LastPrompt usage observation"
    );
}

#[tokio::test]
async fn resume_uses_session_resume_without_replay_and_reports_model() {
    let profile = AntigravityAdapter::model_reporting_profile();
    let sink = Arc::new(RecordingSink::new(profile.identity().clone()));

    // FAKE_ACP_FAIL_LOAD=1 proves `AntigravityAdapter::resume` invokes `session/resume` rather
    // than `session/load`. `AGY_1_5_14_INITIALIZE` advertises `sessionCapabilities.resume: {}`.
    let adapter = observed_adapter(
        profile,
        fake_command(vec![
            ("FAKE_ACP_FAIL_LOAD".into(), "1".into()),
            (
                "FAKE_ACP_RAW_INITIALIZE".into(),
                AGY_1_5_14_INITIALIZE.into(),
            ),
            (
                "FAKE_ACP_RAW_RESUME".into(),
                AGY_1_5_14_SESSION_RESUME.into(),
            ),
            ("FAKE_ACP_REPLY".into(), "bare".into()),
            ("FAKE_ACP_REPLY_BODY".into(), "revived-ok".into()),
        ]),
        sink.clone(),
    );

    adapter
        .resume(AGY_1_5_14_SESSION_ID)
        .await
        .expect("resume should succeed via session/resume even when session/load fails");
    assert_eq!(
        adapter.acp_session_id().await.as_deref(),
        Some(AGY_1_5_14_SESSION_ID)
    );
    assert!(
        adapter.stream_updates().await.unwrap().is_empty(),
        "session/resume must not emit replayed updates"
    );

    adapter.inject("hello again".into()).await.expect("inject");
    let text: String = adapter
        .stream_updates()
        .await
        .expect("stream_updates")
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .collect();
    adapter.kill().await;

    assert_eq!(text, "revived-ok");
    let models = sink.models.lock().unwrap();
    assert_eq!(
        models.len(),
        1,
        "model observation expected from captured agy 1.5.14 session/resume"
    );
    assert_eq!(models[0].native_session_id, AGY_1_5_14_SESSION_ID);
    assert!(
        matches!(&models[0].value, ModelEvidenceValue::Observed(obs) if obs.model_id == "gemini-4-neon"),
        "expected observed gemini-4-neon on resume, got {:?}",
        models[0].value
    );
}

#[tokio::test]
async fn resume_rejects_foreign_session_id_without_binding_or_advancing_evidence() {
    let profile = AntigravityAdapter::model_reporting_profile();
    let sink = Arc::new(RecordingSink::new(profile.identity().clone()));
    let mut foreign: Value =
        serde_json::from_str(AGY_1_5_14_SESSION_RESUME).expect("valid agy resume fixture");
    foreign["sessionId"] = json!("foreign-agy-session");

    let adapter = observed_adapter(
        profile,
        fake_command(vec![
            (
                "FAKE_ACP_RAW_INITIALIZE".into(),
                AGY_1_5_14_INITIALIZE.into(),
            ),
            ("FAKE_ACP_RAW_RESUME".into(), foreign.to_string()),
        ]),
        sink.clone(),
    );

    let err = adapter
        .resume(AGY_1_5_14_SESSION_ID)
        .await
        .expect_err("foreign sessionId in session/resume reply must be rejected");
    assert!(
        err.to_string().contains("certify") || err.to_string().contains("session/resume"),
        "unexpected error: {err}"
    );
    assert_eq!(
        adapter.acp_session_id().await,
        None,
        "failed resume must not bind a session id"
    );
    assert_eq!(
        adapter.observe_turn().state,
        TurnState::Unknown,
        "failed resume must not advance turn evidence"
    );
    assert_eq!(
        sink.root.lock().unwrap().as_deref(),
        None,
        "failed resume must not bind native metadata root"
    );
    assert!(
        sink.models.lock().unwrap().is_empty(),
        "failed resume must not publish model observations"
    );
    adapter.kill().await;
}

#[tokio::test]
async fn resume_refuses_before_dispatch_when_resume_capability_absent() {
    // Default fake_acp_agent advertises loadSession: true ONLY (no sessionCapabilities.resume).
    // FAKE_ACP_FAIL_SESSION_RESUME=1 hangs forever if session/resume is actually dispatched.
    let adapter = AntigravityAdapter::with_command(fake_command(vec![(
        "FAKE_ACP_FAIL_SESSION_RESUME".into(),
        "1".into(),
    )]));

    let result = tokio::time::timeout(
        Duration::from_secs(3),
        adapter.resume(AGY_1_5_14_SESSION_ID),
    )
    .await
    .expect("resume refusal must happen before dispatching session/resume");
    let err = result.expect_err("unadvertised session/resume must fail closed");
    assert!(
        err.to_string().contains("not advertised"),
        "expected unadvertised capability error, got: {err}"
    );
    assert_eq!(adapter.acp_session_id().await, None);
    adapter.kill().await;
}

#[tokio::test]
async fn resume_refuses_before_dispatch_when_resume_capability_null_or_malformed() {
    for capability_payload in [
        json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "loadSession": true,
                "sessionCapabilities": {}
            }
        }),
        json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "loadSession": true,
                "sessionCapabilities": { "resume": null }
            }
        }),
        json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "loadSession": true,
                "sessionCapabilities": { "resume": true }
            }
        }),
        json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "loadSession": true,
                "sessionCapabilities": { "resume": "yes" }
            }
        }),
    ] {
        let adapter = AntigravityAdapter::with_command(fake_command(vec![
            (
                "FAKE_ACP_RAW_INITIALIZE".into(),
                capability_payload.to_string(),
            ),
            ("FAKE_ACP_FAIL_SESSION_RESUME".into(), "1".into()),
        ]));

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            adapter.resume(AGY_1_5_14_SESSION_ID),
        )
        .await
        .expect("malformed capability must be refused before dispatching session/resume");
        let err = result.expect_err("null/malformed sessionCapabilities.resume must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains("not advertised") || msg.contains("ACP initialize failed"),
            "expected fail-closed capability refusal for {capability_payload}, got: {msg}"
        );
        assert_eq!(adapter.acp_session_id().await, None);
        adapter.kill().await;
    }
}

#[tokio::test]
async fn resume_failure_falls_back_to_new_session_only_on_same_connection() {
    let adapter = AntigravityAdapter::with_command(fake_command(vec![
        ("FAKE_ACP_ADVERTISE_RESUME".into(), "1".into()),
        ("FAKE_ACP_FAIL_RESUME".into(), "1".into()),
        ("FAKE_ACP_REPLY".into(), "bare".into()),
        ("FAKE_ACP_REPLY_BODY".into(), "fresh-ok".into()),
    ]));

    let err = adapter
        .resume("stale-agy-session")
        .await
        .expect_err("stale resume should fail");
    assert!(
        err.to_string().contains("session/resume failed"),
        "unexpected error: {err}"
    );

    adapter
        .new_session_only()
        .await
        .expect("new_session_only fallback on same connection should succeed");
    adapter.inject("hi".into()).await.expect("inject");
    let text: String = adapter
        .stream_updates()
        .await
        .expect("stream_updates")
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .collect();
    adapter.kill().await;

    assert_eq!(text, "fresh-ok");
}

#[tokio::test]
async fn model_configuration_is_verified_and_updates_configured_model_in_antigravity_factory() {
    let profile = AntigravityAdapter::model_reporting_profile();
    let sink = Arc::new(RecordingSink::new(profile.identity().clone()));

    let mut switched_new: Value =
        serde_json::from_str(AGY_1_5_14_SESSION_NEW).expect("valid agy 1.5.14 session/new fixture");
    let config_options = switched_new["configOptions"]
        .as_array_mut()
        .expect("configOptions array");
    for option in config_options.iter_mut() {
        if option["category"] == "model" {
            option["currentValue"] = json!("gemini-4-carbon");
        }
    }
    let switched_reply = json!({ "configOptions": switched_new["configOptions"] });

    let adapter = observed_adapter(
        profile,
        fake_command(vec![
            (
                "FAKE_ACP_RAW_INITIALIZE".into(),
                AGY_1_5_14_INITIALIZE.into(),
            ),
            ("FAKE_ACP_RAW_NEW".into(), AGY_1_5_14_SESSION_NEW.into()),
            ("FAKE_ACP_RAW_MODE_REPLY".into(), json!({}).to_string()),
            (
                "FAKE_ACP_RAW_CONFIG_REPLY".into(),
                switched_reply.to_string(),
            ),
        ]),
        sink.clone(),
    );

    assert!(
        adapter.acp_state().await.unwrap().get("reason").is_none(),
        "Antigravity ACP must not mark native model configuration unverified"
    );
    adapter.open_session().await.unwrap();
    let state = adapter.acp_state().await.unwrap();
    assert!(
        state.get("reason").is_none(),
        "open session state must not carry native_model_configuration_unverified: {state}"
    );
    let methods = state["methods"].as_array().unwrap();
    assert!(
        methods.iter().any(|m| m == "session/set_config_option"),
        "expected session/set_config_option in methods: {methods:?}"
    );
    let option = state["session"]["configOptions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["category"] == "model")
        .unwrap();
    assert_eq!(option["currentValue"], "gemini-4-neon");
    let initial_revision = state["revision"].as_u64().unwrap();

    // Unoffered model values must still fail closed before dispatch.
    let invalid_err = adapter
        .acp_call(
            "session/set_config_option",
            json!({
                "sessionId": AGY_1_5_14_SESSION_ID,
                "configId": option["id"],
                "value": "not-an-offered-model",
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(invalid_err.code, -32602);
    assert_eq!(
        invalid_err.message,
        "value is not offered by native config option"
    );
    assert_eq!(adapter.acp_state().await.unwrap(), state);

    // Offered model switch dispatches over ACP, updates authoritative state, and publishes configured model.
    let reply = adapter
        .acp_call(
            "session/set_config_option",
            json!({
                "sessionId": AGY_1_5_14_SESSION_ID,
                "configId": option["id"],
                "value": "gemini-4-carbon",
            }),
        )
        .await
        .expect("verified Antigravity ACP model switch must succeed");
    assert_eq!(reply, switched_reply);

    let after = adapter.acp_state().await.unwrap();
    assert!(after.get("reason").is_none());
    assert!(after["revision"].as_u64().unwrap() > initial_revision);
    let updated_model = after["session"]["configOptions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["category"] == "model")
        .unwrap();
    assert_eq!(updated_model["currentValue"], "gemini-4-carbon");

    {
        let models = sink.models.lock().unwrap();
        assert_eq!(
            models.len(),
            2,
            "expected initial and switched configured model observations, got {models:?}"
        );
        assert!(matches!(
            &models[0].value,
            ModelEvidenceValue::Observed(obs)
                if obs.model_id == "gemini-4-neon"
                    && obs.source.as_str() == "antigravity.acp.config_options"
        ));
        assert!(matches!(
            &models[1].value,
            ModelEvidenceValue::Observed(obs)
                if obs.model_id == "gemini-4-carbon"
                    && obs.source.as_str() == "antigravity.acp.config_options"
        ));
    }

    adapter.kill().await;
    assert!(adapter.acp_state().await.unwrap().get("reason").is_none());
}

#[tokio::test]
#[ignore = "requires authenticated local agy binary and network access; set CLOUD_CODE_URL to verify in proxy logs"]
async fn real_agy_acp_mid_session_model_switch_updates_acp_state_and_configured_model() {
    let profile = AntigravityAdapter::model_reporting_profile();
    let sink = Arc::new(RecordingSink::new(profile.identity().clone()));

    let dir = std::env::temp_dir().join(format!(
        "nexus-agy-real-switch-{}",
        nexus_common::new_binding_id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp cwd");

    let mut env = Vec::new();
    if let Ok(url) = std::env::var("CLOUD_CODE_URL") {
        if !url.trim().is_empty() {
            env.push(("CLOUD_CODE_URL".into(), url));
        }
    }
    let ctx = LaunchCtx {
        cwd: Some(dir.to_string_lossy().into_owned()),
        env,
        suppress_acp_mcp: true,
        ..Default::default()
    };

    let id = HarnessId::new(HARNESS_ID).expect("valid harness id");
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &id,
        Arc::new(|ctx| Arc::new(AntigravityAdapter::new(ctx)) as Arc<dyn Adapter>),
        profile,
    );
    let adapter = registry
        .select(&id)
        .expect("registered")
        .instantiate_observed(ctx, sink.clone())
        .expect("observed instantiation");

    adapter
        .open_session()
        .await
        .expect("open real agy acp session");
    let session_id = adapter
        .acp_session_id()
        .await
        .expect("native ACP session id");
    let before = adapter.acp_state().await.expect("acp_state before switch");
    assert!(
        before.get("reason").is_none(),
        "real agy acp state must not carry unverified reason: {before}"
    );
    let model_opt = before["session"]["configOptions"]
        .as_array()
        .expect("configOptions")
        .iter()
        .find(|option| option["category"] == "model")
        .expect("model configOption");
    let initial_model = model_opt["currentValue"]
        .as_str()
        .expect("initial model")
        .to_string();
    let target_model = model_opt["options"]
        .as_array()
        .expect("model options")
        .iter()
        .filter_map(|o| o["value"].as_str())
        .find(|value| *value == "gemini-4-carbon" && *value != initial_model)
        .or_else(|| {
            model_opt["options"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|o| o["value"].as_str())
                .find(|value| *value != initial_model)
        })
        .expect("alternate model option")
        .to_string();

    adapter
        .inject("Reply with exactly TURN1.".into())
        .await
        .expect("turn 1 inject");
    let _ = adapter.stream_updates().await.expect("turn 1 updates");

    let switch_res = adapter
        .acp_call(
            "session/set_config_option",
            json!({
                "sessionId": session_id,
                "configId": model_opt["id"],
                "value": target_model,
            }),
        )
        .await
        .expect("real mid-session model switch");
    assert!(
        switch_res["configOptions"].is_array(),
        "expected configOptions in switch reply: {switch_res}"
    );

    let after = adapter.acp_state().await.expect("acp_state after switch");
    let updated_model = after["session"]["configOptions"]
        .as_array()
        .expect("configOptions")
        .iter()
        .find(|option| option["category"] == "model")
        .expect("model configOption")["currentValue"]
        .as_str()
        .expect("updated currentValue");
    assert_eq!(updated_model, target_model);

    adapter
        .inject("Reply with exactly TURN2.".into())
        .await
        .expect("turn 2 inject");
    let _ = adapter.stream_updates().await.expect("turn 2 updates");

    eprintln!(
        "[REAL_AGY_SWITCH] session_id={session_id} initial_model={initial_model} target_model={target_model}"
    );
    adapter.kill().await;
    let _ = std::fs::remove_dir_all(&dir);

    let models = sink.models.lock().unwrap();
    let observed_ids: Vec<&str> = models
        .iter()
        .filter_map(|m| match &m.value {
            ModelEvidenceValue::Observed(obs) => Some(obs.model_id.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        observed_ids.contains(&initial_model.as_str())
            && observed_ids.contains(&target_model.as_str()),
        "expected both {initial_model} and {target_model} in configured model observations, got {observed_ids:?}"
    );
}

#[tokio::test]
async fn agy_acp_version_steers_via_prompt_without_cancel_and_never_interrupt_and_send() {
    use nexus_agent::NativeSteerOutcome;
    use nexus_contracts::SteerCapability;
    use std::os::unix::fs::PermissionsExt;

    // 1. Real agy 1.5.14 fixture (>= 1.5.0) must advertise NativeSteer, NEVER InterruptAndSend.
    let adapter_15 = AntigravityAdapter::with_command(fake_command(vec![
        (
            "FAKE_ACP_RAW_INITIALIZE".into(),
            AGY_1_5_14_INITIALIZE.into(),
        ),
        (
            "FAKE_ACP_RAW_RESUME".into(),
            AGY_1_5_14_SESSION_RESUME.into(),
        ),
    ]));
    adapter_15
        .resume(AGY_1_5_14_SESSION_ID)
        .await
        .expect("resume via agy 1.5.14 fixture");
    assert_eq!(
        adapter_15.steer_capability(),
        SteerCapability::NativeSteer,
        "agy acp >= 1.5.0 must advertise NativeSteer (non-destructive mid-turn prompt steer), never InterruptAndSend"
    );
    assert_eq!(
        adapter_15.observe_turn().steer_capability,
        SteerCapability::NativeSteer,
    );
    adapter_15.kill().await;

    // 2. Older agy 1.4.9 (< 1.5.0, no _meta.steering) must report None (queue-only), NEVER InterruptAndSend.
    let mut init_14: serde_json::Value = serde_json::from_str(AGY_1_5_14_INITIALIZE).unwrap();
    init_14["agentInfo"]["version"] = json!("1.4.9");
    let adapter_14 = AntigravityAdapter::with_command(fake_command(vec![
        ("FAKE_ACP_RAW_INITIALIZE".into(), init_14.to_string()),
        (
            "FAKE_ACP_RAW_RESUME".into(),
            AGY_1_5_14_SESSION_RESUME.into(),
        ),
    ]));
    adapter_14
        .resume(AGY_1_5_14_SESSION_ID)
        .await
        .expect("resume via agy 1.4.9 fixture");
    assert_eq!(
        adapter_14.steer_capability(),
        SteerCapability::None,
        "agy acp < 1.5.0 must report None (queue-only), never destructive InterruptAndSend"
    );
    adapter_14.kill().await;

    // 3. Mid-turn steer_active_turn on agy >= 1.5.0 must send a second session/prompt WITHOUT
    // sending session/cancel, and Turn 1 must finish cleanly (end_turn), not cancelled.
    let tmp_dir = std::env::temp_dir().join(format!(
        "t1168-agy-steer-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let log_path = tmp_dir.join("agy-steer-frames.jsonl");
    let turn1_entered = tmp_dir.join("turn1.entered");
    let script_path = tmp_dir.join("fake-agy-steer.py");
    std::fs::write(
        &script_path,
        r#"#!/usr/bin/env python3
import json, os, sys, threading

log_path = os.environ["STEER_LOG"]
entered_path = os.environ["TURN1_ENTERED"]
init_result = json.loads(os.environ["INIT_RESULT"])
resume_result = json.loads(os.environ["RESUME_RESULT"])
lock = threading.Lock()
turn1_id = None

def send(obj):
    with lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(msg) + "\n")
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": req_id, "result": init_result})
    elif method == "session/resume":
        send({"jsonrpc": "2.0", "id": req_id, "result": resume_result})
    elif method == "session/set_mode":
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
    elif method == "session/prompt":
        sid = msg["params"]["sessionId"]
        if turn1_id is None:
            turn1_id = req_id
            with open(entered_path, "w", encoding="utf-8") as f:
                f.write("entered")
        else:
            # Mid-turn steer arrived on agy >= 1.5.0: emit steer text and finish both cleanly!
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "steered-without-cancel"}
                    }
                }
            })
            send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})
            send({"jsonrpc": "2.0", "id": turn1_id, "result": {"stopReason": "end_turn"}})
"#,
    )
    .unwrap();
    let mut perms = std::fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script_path, perms).unwrap();

    let adapter_live = Arc::new(AntigravityAdapter::with_command(HarnessCommand {
        program: script_path.to_string_lossy().into_owned(),
        args: vec![],
        env: vec![
            ("STEER_LOG".into(), log_path.to_string_lossy().into_owned()),
            (
                "TURN1_ENTERED".into(),
                turn1_entered.to_string_lossy().into_owned(),
            ),
            ("INIT_RESULT".into(), AGY_1_5_14_INITIALIZE.into()),
            ("RESUME_RESULT".into(), AGY_1_5_14_SESSION_RESUME.into()),
        ],
        cwd: Some(tmp_dir.to_string_lossy().into_owned()),
        ..Default::default()
    }));
    adapter_live
        .resume(AGY_1_5_14_SESSION_ID)
        .await
        .expect("resume live fake agy 1.5.14");

    let t1_adapter = adapter_live.clone();
    let t1 = tokio::spawn(async move { t1_adapter.inject("first busy turn".into()).await });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !turn1_entered.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Turn 1 to reach fake agy"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let steer_res = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        adapter_live.steer_active_turn("follow-up steer".into()),
    )
    .await
    .expect("mid-turn steer timed out")
    .expect("mid-turn steer on agy 1.5.14 must succeed via prompt without cancel");
    assert_eq!(steer_res, NativeSteerOutcome::Injected);

    tokio::time::timeout(std::time::Duration::from_secs(5), t1)
        .await
        .expect("Turn 1 join timed out")
        .unwrap()
        .expect("Turn 1 must finish cleanly without cancellation");

    let frames: Vec<serde_json::Value> = std::fs::read_to_string(&log_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let methods: Vec<&str> = frames
        .iter()
        .filter_map(|v| v.get("method").and_then(|m| m.as_str()))
        .collect();
    assert!(
        !methods.contains(&"session/cancel"),
        "mid-turn steer on agy >= 1.5.0 must NEVER send session/cancel; methods={methods:?}"
    );
    assert_eq!(
        methods.iter().filter(|&&m| m == "session/prompt").count(),
        2,
        "expected Turn 1 prompt + mid-turn steer prompt; methods={methods:?}"
    );
    adapter_live.kill().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn agy_open_and_resume_apply_auto_session_mode() {
    use std::os::unix::fs::PermissionsExt;

    let tmp_dir = std::env::temp_dir().join(format!(
        "t1167-agy-mode-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let script = tmp_dir.join("agy_mode_bridge.py");
    let log_open = tmp_dir.join("open.jsonl");
    let log_resume = tmp_dir.join("resume.jsonl");
    let init_path = tmp_dir.join("init.json");
    let new_path = tmp_dir.join("new.json");
    let resume_path = tmp_dir.join("resume.json");
    std::fs::write(&init_path, AGY_1_5_14_INITIALIZE).unwrap();
    std::fs::write(&new_path, AGY_1_5_14_SESSION_NEW).unwrap();
    std::fs::write(&resume_path, AGY_1_5_14_SESSION_RESUME).unwrap();

    let py = r#"#!/usr/bin/env python3
import json, os, sys

log_path = os.environ["TEST_FRAME_LOG"]
init_body = json.loads(open(os.environ["TEST_INIT_PATH"]).read())
new_body = json.loads(open(os.environ["TEST_NEW_PATH"]).read())
resume_body = json.loads(open(os.environ["TEST_RESUME_PATH"]).read())

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    with open(log_path, "a") as f:
        f.write(json.dumps(msg) + "\n")
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": req_id, "result": init_body})
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": req_id, "result": new_body})
    elif method == "session/resume":
        send({"jsonrpc": "2.0", "id": req_id, "result": resume_body})
    elif method == "session/set_mode":
        mode_id = msg["params"]["modeId"]
        sid = msg["params"]["sessionId"]
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "current_mode_update",
                    "currentModeId": mode_id,
                },
            },
        })
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
"#;
    std::fs::write(&script, py).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();

    let mk_cmd = |log_path: &std::path::Path| HarnessCommand {
        program: "python3".into(),
        args: vec![script.display().to_string()],
        cwd: Some(tmp_dir.display().to_string()),
        env: vec![
            ("TEST_FRAME_LOG".into(), log_path.display().to_string()),
            ("TEST_INIT_PATH".into(), init_path.display().to_string()),
            ("TEST_NEW_PATH".into(), new_path.display().to_string()),
            ("TEST_RESUME_PATH".into(), resume_path.display().to_string()),
        ],
    };

    // 1. Fresh open_session on agy must apply default "auto" mode via session/set_mode.
    let adapter_open = AntigravityAdapter::with_command(mk_cmd(&log_open));
    adapter_open.open_session().await.unwrap();
    let open_frames: Vec<Value> = std::fs::read_to_string(&log_open)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let open_set_modes: Vec<&Value> = open_frames
        .iter()
        .filter(|m| m.get("method").and_then(Value::as_str) == Some("session/set_mode"))
        .collect();
    assert_eq!(
        open_set_modes.len(),
        1,
        "agy open_session must invoke session/set_mode(auto) once, got {open_set_modes:?}"
    );
    assert_eq!(open_set_modes[0]["params"]["modeId"], "auto");
    assert_eq!(
        adapter_open.acp_state().await.unwrap()["session"]["modes"]["currentModeId"],
        "auto"
    );
    adapter_open.kill().await;

    // 2. Resumed headless agy session must also apply "auto" mode via session/set_mode.
    let adapter_resume = AntigravityAdapter::with_command(mk_cmd(&log_resume));
    adapter_resume.resume(AGY_1_5_14_SESSION_ID).await.unwrap();
    let resume_frames: Vec<Value> = std::fs::read_to_string(&log_resume)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let resume_set_modes: Vec<&Value> = resume_frames
        .iter()
        .filter(|m| m.get("method").and_then(Value::as_str) == Some("session/set_mode"))
        .collect();
    assert_eq!(
        resume_set_modes.len(),
        1,
        "agy resume must invoke session/set_mode(auto) once, got {resume_set_modes:?}"
    );
    assert_eq!(resume_set_modes[0]["params"]["modeId"], "auto");
    assert_eq!(
        adapter_resume.acp_state().await.unwrap()["session"]["modes"]["currentModeId"],
        "auto"
    );
    adapter_resume.kill().await;

    // 3. Explicit initial_session_mode (e.g. "plan") overrides the default "auto" mode.
    let log_plan = tmp_dir.join("plan.jsonl");
    let ctx_plan = LaunchCtx {
        cwd: Some(tmp_dir.display().to_string()),
        initial_session_mode: Some("plan".into()),
        ..Default::default()
    };
    let adapter_plan = AntigravityAdapter::with_command_and_context(mk_cmd(&log_plan), ctx_plan);
    adapter_plan.resume(AGY_1_5_14_SESSION_ID).await.unwrap();
    let plan_frames: Vec<Value> = std::fs::read_to_string(&log_plan)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let plan_set_modes: Vec<&Value> = plan_frames
        .iter()
        .filter(|m| m.get("method").and_then(Value::as_str) == Some("session/set_mode"))
        .collect();
    assert_eq!(plan_set_modes.len(), 1);
    assert_eq!(plan_set_modes[0]["params"]["modeId"], "plan");
    assert_eq!(
        adapter_plan.acp_state().await.unwrap()["session"]["modes"]["currentModeId"],
        "plan"
    );
    adapter_plan.kill().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

fn text_chunks(events: Vec<nexus_agent::StreamEvent>) -> Vec<String> {
    events
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .collect()
}

// T-1050: agy 1.5.27 advertises `compact` through ACP `available_commands_update` right after
// `session/new`. Headless compact must send that advertised command, not fail closed.
#[tokio::test]
async fn agy_compact_sends_the_advertised_acp_compact_command() {
    let adapter = AntigravityAdapter::with_command(fake_command(vec![(
        "FAKE_ACP_ADVERTISE_COMMANDS".into(),
        "1".into(),
    )]));
    adapter.open_session().await.expect("open_session");

    adapter.compact().await.expect("advertised compact");

    let chunks = text_chunks(adapter.stream_updates().await.expect("stream_updates"));
    assert_eq!(chunks, vec!["echo: ".to_string(), "/compact".to_string()]);
    adapter.kill().await;
}

// Without an advertised `compact`, compact fails closed and nothing reaches the model.
#[tokio::test]
async fn agy_compact_fails_closed_when_the_session_does_not_advertise_compact() {
    let adapter = AntigravityAdapter::with_command(fake_command(vec![]));
    adapter.open_session().await.expect("open_session");

    assert!(
        adapter.compact().await.is_err(),
        "unadvertised compact must fail closed"
    );

    let chunks = text_chunks(adapter.stream_updates().await.expect("stream_updates"));
    assert!(chunks.iter().all(|c| !c.contains("/compact")), "{chunks:?}");
    adapter.kill().await;
}
