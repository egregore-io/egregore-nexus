//! Hermetic integration tests for the real ACP engine and built-in adapters.
//!
//! These spawn the **fake ACP agent harness** (`src/bin/fake_acp_agent.rs`, located via the
//! Cargo-provided `CARGO_BIN_EXE_fake_acp_agent`) — a real subprocess speaking the genuine ACP
//! wire protocol over stdio — so the full `open → inject → stream` path is exercised end to end
//! without a real model and without network. They pass by default (`cargo test -p nexus-agent`);
//! real harness spawns are covered separately and skipped when those binaries are absent.

#[tokio::test]
async fn model_metadata_cancelled_load_reply_cannot_borrow_the_later_new_root() {
    use nexus_contracts::model_report::ModelEvidenceValue;
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let (engine, sink) = model_metadata_engine(true);
    let mut command = fake_command();
    command.env.extend([
        (
            "FAKE_ACP_RAW_LOAD".into(),
            json!({"models":{"currentModelId":"old-load"}}).to_string(),
        ),
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({"sessionId":"new-root","models":{"currentModelId":"new-model"}}).to_string(),
        ),
        (
            "FAKE_ACP_MODEL_RESPONSE_GATE".into(),
            dir.join("reply").display().to_string(),
        ),
        (
            "FAKE_ACP_MODEL_RESPONSE_WITNESS".into(),
            "old-reply-processed".into(),
        ),
    ]);
    engine.spawn_and_initialize(&command).await.unwrap();
    let ctx = LaunchCtx::default();
    let mut pending = Box::pin(engine.load_session("old-root", None, &ctx));
    let entered = dir.join("reply.entered");
    tokio::select! {
        result = &mut pending => panic!("load must remain parked: {result:?}"),
        _ = wait_fixture_marker(&entered) => {}
    }
    drop(pending);
    std::fs::write(dir.join("reply.release"), b"release").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while engine.take_updates().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("typed witness follows the abandoned raw reply before NEW is submitted");
    assert!(
        sink.values.lock().unwrap().is_empty(),
        "abandoned request has no model authority"
    );
    assert!(sink.root.lock().unwrap().is_none());
    engine.new_session(None, &ctx).await.unwrap();
    let values = sink.values.lock().unwrap().clone();
    engine.kill().await;
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(
        values.len(),
        1,
        "late cancelled load precedes new reply on the real raw dispatch"
    );
    assert_eq!(values[0].native_session_id, "new-root");
    assert!(
        matches!(&values[0].value, ModelEvidenceValue::Observed(value) if value.model_id == "new-model")
    );
}
#[tokio::test]
async fn model_metadata_failed_load_has_no_evidence_and_fallback_new_uses_its_actual_root() {
    let (engine, sink) = model_metadata_engine(true);
    let mut command = fake_command();
    command.env.extend([
        ("FAKE_ACP_FAIL_LOAD".into(), "1".into()),
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({"sessionId":"fallback-root","models":{"currentModelId":"fallback-model"}})
                .to_string(),
        ),
    ]);
    engine.spawn_and_initialize(&command).await.unwrap();
    let error = engine
        .load_session("stale-root", None, &LaunchCtx::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Resource not found"));
    assert!(sink.values.lock().unwrap().is_empty());
    assert!(sink.root.lock().unwrap().is_none());
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let values = sink.values.lock().unwrap().clone();
    engine.kill().await;
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].native_session_id, "fallback-root");
}
#[tokio::test]
async fn model_metadata_foreign_load_reply_is_not_authority_for_the_requested_root() {
    let (engine, sink) = model_metadata_engine(true);
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_RAW_LOAD".into(),
        json!({"sessionId":"foreign","models":{"currentModelId":"wrong"}}).to_string(),
    ));
    engine.spawn_and_initialize(&command).await.unwrap();
    // SDK ignores this optional/unknown reply field, but metadata must not borrow its owner.
    engine
        .load_session("captured-root", None, &LaunchCtx::default())
        .await
        .unwrap();
    let values = sink.values.lock().unwrap().clone();
    let root = sink.root.lock().unwrap().clone();
    engine.kill().await;
    assert!(values.is_empty());
    assert!(root.is_none());
}

struct ModelMetadataSink {
    identity: nexus_contracts::model_report::ModelProfileIdentity,
    root: std::sync::Mutex<Option<String>>,
    values: std::sync::Mutex<Vec<nexus_contracts::model_report::NativeModelUpdate>>,
    telemetry: std::sync::Mutex<Vec<nexus_contracts::telemetry::NativeTelemetryUpdate>>,
    closed: std::sync::atomic::AtomicBool,
}
impl nexus_contracts::model_report::ModelObservationSink for ModelMetadataSink {
    fn accepts_profile(
        &self,
        profile: &nexus_contracts::model_report::ModelProfileIdentity,
    ) -> bool {
        self.identity.matches(profile)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            return false;
        }
        let mut current = self.root.lock().unwrap();
        if let Some(current) = current.as_ref() {
            current == root
        } else {
            *current = Some(root.into());
            true
        }
    }
    fn observe(&self, update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst)
            || self.root.lock().unwrap().as_deref() != Some(&update.native_session_id)
        {
            return false;
        }
        self.values.lock().unwrap().push(update);
        true
    }
    fn revoke(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    fn observe_telemetry(&self, update: nexus_contracts::telemetry::NativeTelemetryUpdate) -> bool {
        use nexus_contracts::telemetry::NativeTelemetryUpdate;
        let root = match &update {
            NativeTelemetryUpdate::Context {
                native_session_id, ..
            }
            | NativeTelemetryUpdate::Usage {
                native_session_id, ..
            }
            | NativeTelemetryUpdate::Quota {
                native_session_id, ..
            } => native_session_id,
        };
        if self.closed.load(std::sync::atomic::Ordering::SeqCst)
            || self.root.lock().unwrap().as_deref() != Some(root)
        {
            return false;
        }
        self.telemetry.lock().unwrap().push(update);
        true
    }
}
fn model_metadata_engine(legacy: bool) -> (AcpEngine, Arc<ModelMetadataSink>) {
    model_metadata_engine_with_context(legacy, false)
}
fn model_metadata_engine_with_context(
    legacy: bool,
    context: bool,
) -> (AcpEngine, Arc<ModelMetadataSink>) {
    model_metadata_engine_with_telemetry(legacy, context, false)
}
fn model_metadata_engine_with_telemetry(
    legacy: bool,
    context: bool,
    usage: bool,
) -> (AcpEngine, Arc<ModelMetadataSink>) {
    model_metadata_engine_with_categories(legacy, context, usage, false)
}
fn model_metadata_engine_with_categories(
    legacy: bool,
    context: bool,
    usage: bool,
    quota: bool,
) -> (AcpEngine, Arc<ModelMetadataSink>) {
    use nexus_agent::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile};
    use nexus_contracts::{ModelEvidenceCapability, ModelObservationSource, ModelReportBackend};
    let source = ModelObservationSource::new("fixture-config").unwrap();
    let mut profile = AdapterModelReportingProfile::new(
        ModelReportBackend::new("fixture-backend").unwrap(),
        ModelEvidenceCapability::Supported,
        ModelEvidenceCapability::Unsupported,
        ModelEvidenceCapability::Unsupported,
        if legacy {
            AcpModelMetadataDialect::ConfigOptionsAndLegacyModels {
                config_options_source: source,
                legacy_models_source: ModelObservationSource::new("fixture-legacy").unwrap(),
            }
        } else {
            AcpModelMetadataDialect::ConfigOptions { source }
        },
    )
    .unwrap();
    if context || usage || quota {
        use nexus_agent::adapter::{AdapterTelemetryCapability, AdapterTelemetryReportingProfile};
        let unavailable =
            AdapterTelemetryCapability::new(ModelEvidenceCapability::Unverified, None).unwrap();
        let supported = |source| {
            AdapterTelemetryCapability::new(
                ModelEvidenceCapability::Supported,
                Some(ModelObservationSource::new(source).unwrap()),
            )
            .unwrap()
        };
        let mut telemetry = AdapterTelemetryReportingProfile::new(
            if usage {
                supported("codex.acp.prompt.usage")
            } else {
                unavailable.clone()
            },
            if context {
                supported("codex.acp.usage_update")
            } else {
                unavailable.clone()
            },
            if quota {
                supported("claude.acp.rate_limit.selected")
            } else {
                unavailable
            },
        );
        if usage {
            telemetry = telemetry
                .with_prompt_usage(nexus_agent::adapter::AcpPromptUsageScope::LastResponse)
                .unwrap();
        }
        if quota {
            telemetry = telemetry
                .with_quota_dialect(nexus_agent::adapter::AcpQuotaDialect::ClaudeSelectedRateLimit)
                .unwrap();
        }
        profile = profile.with_telemetry(telemetry);
    }
    let sink = Arc::new(ModelMetadataSink {
        identity: profile.identity().clone(),
        root: Default::default(),
        values: Default::default(),
        telemetry: Default::default(),
        closed: Default::default(),
    });
    let captured = Arc::new(std::sync::Mutex::new(None));
    let mut registry = nexus_agent::AdapterRegistry::new();
    let key = HarnessId::new("metadata-test").unwrap();
    let slot = captured.clone();
    registry.register_observed(
        &key,
        Arc::new(move |ctx| {
            *slot.lock().unwrap() = ctx.model_reporting;
            Arc::new(nexus_agent::MockAdapter::new())
        }),
        profile,
    );
    registry
        .select(&key)
        .unwrap()
        .instantiate_observed(LaunchCtx::default(), sink.clone())
        .unwrap();
    let reporting = captured.lock().unwrap().take();
    (AcpEngine::new().with_reporting(reporting), sink)
}

#[tokio::test]
async fn model_metadata_prompt_usage_is_bound_to_actual_request_and_explicit_scope() {
    use nexus_contracts::telemetry::{
        NativeTelemetryUpdate, NativeTelemetryValue, TokenUsageScope,
    };
    for enabled in [false, true] {
        let (engine, sink) = model_metadata_engine_with_telemetry(false, false, enabled);
        let mut command = fake_command();
        command.env.push(("FAKE_ACP_RAW_PROMPT".into(), json!({"stopReason":"end_turn",
            "usage":{"totalTokens":230,"inputTokens":120,"outputTokens":30,"cachedReadTokens":80,"thoughtTokens":12}}).to_string()));
        engine.spawn_and_initialize(&command).await.unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        for _ in 0..2 {
            engine
                .inject_completion_observed("usage fixture".into())
                .await
                .unwrap();
        }
        let values = sink.telemetry.lock().unwrap().clone();
        engine.kill().await;
        assert_eq!(
            values.len(),
            if enabled { 2 } else { 0 },
            "supported samples remain independent replacements"
        );
        for update in values {
            let NativeTelemetryUpdate::Usage {
                native_session_id,
                value: NativeTelemetryValue::Observed(value),
            } = update
            else {
                panic!("expected usage")
            };
            assert_eq!(native_session_id, "fake-session-1");
            assert_eq!(value.scope, TokenUsageScope::LastResponse);
            assert_eq!(value.total_tokens.unwrap().get(), 230);
            assert_eq!(value.cache_read_tokens.unwrap().get(), 80);
            assert!(value.native_turn_id.is_none());
            assert!(value.reset_id.is_none());
        }
    }
}

#[tokio::test]
async fn model_metadata_cancelled_prompt_cannot_publish_late_usage_and_next_prompt_progresses() {
    assert_cancelled_prompt_usage(false).await;
}

#[tokio::test]
async fn model_metadata_public_cancel_revokes_usage_before_unpolled_prompt_is_dropped() {
    assert_cancelled_prompt_usage(true).await;
}

async fn assert_cancelled_prompt_usage(public_cancel: bool) {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let (engine, sink) = model_metadata_engine_with_telemetry(false, false, true);
    let mut command = fake_command();
    command.env.extend([
        ("FAKE_ACP_RAW_PROMPT".into(), json!({"stopReason":"end_turn","usage":{"totalTokens":10,"inputTokens":8,"outputTokens":2}}).to_string()),
        ("FAKE_ACP_PROMPT_RESPONSE_GATE".into(), dir.join("reply").display().to_string()),
        ("FAKE_ACP_MODEL_RESPONSE_WITNESS".into(), "old-prompt-reply-processed".into()),
    ]);
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let mut pending = Box::pin(engine.inject_completion_observed("old prompt".into()));
    let entered = dir.join("reply.entered");
    tokio::select! {
        value = &mut pending => panic!("prompt must wait: {value:?}"),
        _ = wait_fixture_marker(&entered) => {}
    }
    let held_prompt = if public_cancel {
        engine.cancel_active_turn().await.unwrap();
        Some(pending)
    } else {
        drop(pending);
        None
    };
    std::fs::write(dir.join("reply.release"), b"release").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while engine.take_updates().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("notification witnesses old reply dispatch before next prompt");
    assert!(
        sink.telemetry.lock().unwrap().is_empty(),
        "cancelled prompt has no late usage authority"
    );
    // In the public-cancel case no poll or Drop may supply the revocation above.
    drop(held_prompt);
    engine
        .inject_completion_observed("new prompt".into())
        .await
        .unwrap();
    assert_eq!(
        sink.telemetry.lock().unwrap().len(),
        1,
        "next exact request remains usable"
    );
    engine.kill().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn model_metadata_quota_requires_explicit_dialect_exact_root_and_extension() {
    use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue};
    for enabled in [false, true] {
        let (engine, sink) = model_metadata_engine_with_categories(false, false, false, enabled);
        let mut command = fake_command();
        let update = |root, metadata| json!({"sessionId":root,"update":{"sessionUpdate":"usage_update", "used":42,"size":200000,"_meta":metadata}});
        let selected = json!({"_claude/rateLimit":{"status":"allowed","rateLimitType":"five_hour","utilization":0.75,"resetsAt":1800000000}});
        command.env.extend([
            (
                "FAKE_ACP_RAW_PROMPT".into(),
                json!({"stopReason":"end_turn"}).to_string(),
            ),
            (
                "FAKE_ACP_RAW_MODEL_UPDATES".into(),
                json!([
                    update("child", selected.clone()),
                    update("fake-session-1", selected.clone()),
                    update("fake-session-1", json!({})),
                    update("fake-session-1", selected),
                    update(
                        "fake-session-1",
                        json!({"_claude/rateLimit":{"status":"allowed"}})
                    ),
                ])
                .to_string(),
            ),
        ]);
        engine.spawn_and_initialize(&command).await.unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        engine
            .inject_completion_observed("fixture quota".into())
            .await
            .unwrap();
        let values = sink.telemetry.lock().unwrap().clone();
        engine.kill().await;
        assert_eq!(values.len(), if enabled { 3 } else { 0 });
        if !enabled {
            continue;
        }
        let NativeTelemetryUpdate::Quota {
            native_session_id,
            value: NativeTelemetryValue::Observed(first),
        } = &values[0]
        else {
            panic!("first quota")
        };
        let NativeTelemetryUpdate::Quota {
            value: NativeTelemetryValue::Observed(second),
            ..
        } = &values[1]
        else {
            panic!("repeat quota")
        };
        assert_eq!(native_session_id, "fake-session-1");
        assert_eq!(
            first, second,
            "ordinary context update and repeated numbers do not refresh quota"
        );
        assert!(matches!(
            &values[2],
            NativeTelemetryUpdate::Quota {
                value: NativeTelemetryValue::Unknown,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn model_metadata_prompt_reply_cannot_relabel_an_explicit_foreign_session() {
    let (engine, sink) = model_metadata_engine_with_telemetry(false, false, true);
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_RAW_PROMPT".into(),
        json!({"sessionId":"foreign-child",
        "stopReason":"end_turn","usage":{"totalTokens":10,"inputTokens":8,"outputTokens":2}})
        .to_string(),
    ));
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    engine
        .inject_completion_observed("native reply".into())
        .await
        .unwrap();
    assert!(sink.telemetry.lock().unwrap().is_empty());
    engine.kill().await;
}

#[tokio::test]
async fn model_metadata_context_actual_dispatch_requires_capability_and_exact_root() {
    use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue};
    for enabled in [false, true] {
        let (engine, sink) = model_metadata_engine_with_context(false, enabled);
        let mut command = fake_command();
        command.env.push((
            "FAKE_ACP_RAW_NEW".into(),
            json!({"sessionId":"fixture-root","configOptions":[]}).to_string(),
        ));
        let update = |root, used| json!({"sessionId":root,"update":{"sessionUpdate":"usage_update","used":used,"size":200000}});
        command.env.push((
            "FAKE_ACP_RAW_MODEL_UPDATES".into(),
            json!([
                update("foreign-child", 99999),
                update("fixture-root", 42000),
                update("fixture-root", 42000),
                update("fixture-root", 1000),
                update("fixture-root", 0)
            ])
            .to_string(),
        ));
        engine.spawn_and_initialize(&command).await.unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        let result = engine
            .inject_completion_observed("context fixture".into())
            .await;
        let telemetry = sink.telemetry.lock().unwrap().clone();
        engine.kill().await;
        assert!(
            !result.unwrap().is_empty(),
            "telemetry must not alter prompt completion"
        );
        assert!(sink.closed.load(std::sync::atomic::Ordering::SeqCst));
        if !enabled {
            assert!(
                telemetry.is_empty(),
                "legacy profile cannot silently gain telemetry"
            );
            continue;
        }
        assert_eq!(
            telemetry.len(),
            4,
            "foreign root is excluded; repeats remain snapshots"
        );
        for (update, expected) in telemetry.into_iter().zip([42000, 42000, 1000, 0]) {
            let NativeTelemetryUpdate::Context {
                native_session_id,
                value: NativeTelemetryValue::Observed(value),
            } = update
            else {
                panic!("only context observations are supported")
            };
            assert_eq!(native_session_id, "fixture-root");
            assert_eq!(value.used_tokens.unwrap().value.get(), expected);
            assert!(
                value.reset_id.is_none(),
                "a decrease cannot invent reset identity"
            );
        }
    }
}
#[tokio::test]
async fn model_metadata_actual_raw_new_and_load_dispatch_preserve_native_fixtures() {
    use nexus_contracts::model_report::{ModelEvidenceField, ModelEvidenceValue};
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../nexus/tests/fixtures/model_reporting/native.json"
    ))
    .unwrap();
    for harness in ["codex", "claude", "opencode", "hermes"] {
        for event in native["rows"][format!("{harness}.acp")]["events"]
            .as_array()
            .unwrap()
        {
            let method = event["kind"].as_str().unwrap();
            if !matches!(method, "session/new" | "session/load") {
                continue;
            }
            let (engine, sink) = model_metadata_engine(harness == "hermes");
            let mut command = fake_command();
            command.env.push((
                if method == "session/new" {
                    "FAKE_ACP_RAW_NEW"
                } else {
                    "FAKE_ACP_RAW_LOAD"
                }
                .into(),
                event["payload"].to_string(),
            ));
            engine.spawn_and_initialize(&command).await.unwrap();
            if method == "session/new" {
                engine
                    .new_session(None, &LaunchCtx::default())
                    .await
                    .unwrap();
            } else {
                engine
                    .load_session("fixture-root", None, &LaunchCtx::default())
                    .await
                    .unwrap();
            }
            let values = sink.values.lock().unwrap().clone();
            engine.kill().await;
            assert_eq!(
                values.len(),
                1,
                "{harness}/{method}: raw reply observed exactly once before completion"
            );
            assert_eq!(values[0].native_session_id, "fixture-root");
            assert_eq!(values[0].field, ModelEvidenceField::Configured);
            let expected = match (harness, method) {
                ("codex" | "claude", _) => "gpt-astra",
                ("opencode", "session/new") => "fixture-provider/gpt-astra",
                ("opencode", _) => "fixture-provider/opaque-resumed-model",
                ("hermes", _) => "fixture-provider:gpt-astra",
                _ => unreachable!(),
            };
            assert!(
                matches!(&values[0].value, ModelEvidenceValue::Observed(value) if value.provider_id.is_none() && value.model_id == expected)
            );
            assert!(
                sink.closed.load(std::sync::atomic::Ordering::SeqCst),
                "owned connection kill revokes reporting"
            );
        }
    }
}
#[tokio::test]
async fn model_metadata_raw_replacements_reject_foreign_and_malformed_without_changing_prompt_delivery(
) {
    use nexus_contracts::model_report::ModelEvidenceValue;
    use nexus_contracts::{ModelInvalidReason, ModelUnknownReason};
    let option = |model: &str| json!({"id":"model","name":"Model","category":"model","type":"select","currentValue":model,"options":[]});
    let update = |root: &str, options: serde_json::Value| json!({"sessionId":root,"update":{"sessionUpdate":"config_option_update","configOptions":options}});
    let (engine, sink) = model_metadata_engine(false);
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_RAW_NEW".into(),
        json!({"sessionId":"fixture-root","configOptions":[option("first")]}).to_string(),
    ));
    command.env.push((
        "FAKE_ACP_RAW_MODEL_UPDATES".into(),
        json!([
            update("foreign", json!([option("foreign")])),
            update("fixture-root", json!([])),
            update(
                "fixture-root",
                json!([option("partial"), {"id":"broken","category":7}])
            ),
            update("fixture-root", json!([option("last")]))
        ])
        .to_string(),
    ));
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let streamed = engine
        .inject_completion_observed("metadata still delivers".into())
        .await
        .unwrap();
    let values = sink.values.lock().unwrap().clone();
    engine.kill().await;
    assert!(
        !streamed.is_empty(),
        "normal typed display path remains in service"
    );
    assert_eq!(
        values.len(),
        4,
        "initial plus three owned full replacements, no typed duplicate"
    );
    assert_eq!(
        values[1].value,
        ModelEvidenceValue::Unknown(ModelUnknownReason::NotInCurrentConfiguration)
    );
    assert_eq!(
        values[2].value,
        ModelEvidenceValue::Invalid(ModelInvalidReason::MalformedNativeMetadata)
    );
    assert!(
        matches!(&values[3].value, ModelEvidenceValue::Observed(value) if value.model_id == "last")
    );
}

use std::sync::Arc;

use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_agent::adapter::{
    Adapter, AdapterInjectError, HermesAdapter, OpenCodeAdapter, StreamEvent,
};
use nexus_contracts::{AgentUpdateKind, HarnessId, InjectError, ProviderLimitReason, SessionId};
use serde_json::json;

/// The compiled fake harness binary. `CARGO_BIN_EXE_<name>` is injected by Cargo because the
/// harness is a `[[bin]]` of this crate, so it is always built before these tests run.
const FAKE_HARNESS: &str = env!("CARGO_BIN_EXE_fake_acp_agent");
const CLAUDE_INTERRUPTED_HANDOFF: &str =
    "[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null";

#[tokio::test]
async fn observation_survives_dropped_caller_and_requires_correlated_response() {
    use nexus_contracts::TurnState;
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_RESPONSE_GATE".into(),
        dir.join("response").display().to_string(),
    ));
    let engine = Arc::new(AcpEngine::new());
    assert_eq!(engine.observe_turn().state, TurnState::Unavailable);
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let initial = engine.observe_turn();
    assert_eq!(initial.state, TurnState::Unknown);
    assert_eq!(initial, engine.observe_turn());
    let task = tokio::spawn({
        let engine = engine.clone();
        async move { engine.inject_completion_observed("late".into()).await }
    });
    wait_fixture_marker(&dir.join("response.entered")).await;
    assert_eq!(engine.observe_turn().state, TurnState::Unknown);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    std::fs::write(dir.join("response.release"), b"release").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while engine.observe_turn().state != TurnState::VerifiedIdle {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a late correlated response remains observable after its caller is dropped");
    let completed = engine.observe_turn();
    assert_eq!(completed, engine.observe_turn());
    assert_eq!(
        initial.stamp.as_ref().unwrap().owner,
        completed.stamp.as_ref().unwrap().owner
    );
    assert!(completed.stamp.as_ref().unwrap().revision > initial.stamp.as_ref().unwrap().revision);
    engine.kill().await;
    assert_eq!(engine.observe_turn().state, TurnState::Unavailable);
    let engine = AcpEngine::new();
    engine.spawn_and_initialize(&fake_command()).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    assert_ne!(
        initial.stamp.unwrap().owner,
        engine.observe_turn().stamp.unwrap().owner
    );
    engine.kill().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn observation_overlap_stays_unknown_until_a_new_binding() {
    use nexus_contracts::TurnState;
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_RESPONSE_GATE".into(),
        dir.join("response").display().to_string(),
    ));
    let engine = Arc::new(AcpEngine::new());
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let first = tokio::spawn({
        let engine = engine.clone();
        async move { engine.inject_completion_observed("old".into()).await }
    });
    wait_fixture_marker(&dir.join("response.entered")).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let before = engine.observe_turn();
    let second = tokio::spawn({
        let engine = engine.clone();
        async move { engine.inject_completion_observed("new".into()).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while engine.observe_turn().stamp == before.stamp {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    std::fs::write(dir.join("response.release"), b"release").unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(
        engine.observe_turn().state,
        TurnState::Unknown,
        "neither old nor newer completion may erase unresolved overlap"
    );
    engine
        .inject_completion_observed("third".into())
        .await
        .unwrap();
    assert_eq!(
        engine.observe_turn().state,
        TurnState::Unknown,
        "ambiguity is sticky, not a one-request flag"
    );
    let before_reload = engine.observe_turn();
    let native_session = engine.acp_session_id().await.unwrap();
    engine
        .load_session(&native_session, None, &LaunchCtx::default())
        .await
        .unwrap();
    assert_eq!(
        engine.observe_turn().stamp.as_ref().unwrap().owner,
        before_reload.stamp.as_ref().unwrap().owner,
        "same-session reload is not a new binding"
    );
    engine
        .inject_completion_observed("after reload".into())
        .await
        .unwrap();
    assert_eq!(
        engine.observe_turn().state,
        TurnState::Unknown,
        "same-session load ACK cannot erase unresolved older work"
    );
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    assert_ne!(
        engine.observe_turn().stamp.unwrap().owner,
        before.stamp.unwrap().owner
    );
    assert_eq!(engine.observe_turn().state, TurnState::Unknown);
    engine
        .inject_completion_observed("fresh binding".into())
        .await
        .unwrap();
    assert_eq!(engine.observe_turn().state, TurnState::VerifiedIdle);
    let before_switch = engine.observe_turn();
    engine
        .load_session("different-native-session", None, &LaunchCtx::default())
        .await
        .unwrap();
    assert_ne!(
        engine.observe_turn().stamp.unwrap().owner,
        before_switch.stamp.unwrap().owner,
        "changing the native session replaces the binding even on the same connection"
    );
    assert_eq!(engine.observe_turn().state, TurnState::Unknown);
    engine.kill().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn observation_queue_only_response_never_claims_idle() {
    let mut command = fake_command();
    command
        .env
        .push(("FAKE_ACP_HERMES_QUEUE_PROMOTE_MS".into(), "10000".into()));
    let engine = AcpEngine::for_harness(HarnessId::new("hermes").unwrap());
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    assert!(engine
        .inject_completion_observed("queued only".into())
        .await
        .is_err());
    engine.take_updates();
    assert_eq!(
        engine.observe_turn().state,
        nexus_contracts::TurnState::Unknown,
        "queue-only EndTurn and draining the display buffer cannot prove native completion"
    );
    engine.kill().await;
}

/// Concatenate the reply text from a drained stream — i.e. the `text` of every `Text`-kind event,
/// in order. The full-stream pass-through also relays thinking / tool-call / plan events; the
/// **reply** is just the `Text` ones, so these turn-content assertions filter to those.
fn reply_text(events: Vec<StreamEvent>) -> String {
    events
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|t| t.as_str())
                .map(str::to_owned)
        })
        .collect()
}

/// The ordered list of `text` chunks from the `Text`-kind events of a drained stream (for asserting
/// the reply streamed as distinct chunks).
fn reply_chunks(events: Vec<StreamEvent>) -> Vec<String> {
    events
        .into_iter()
        .filter(|e| e.kind == AgentUpdateKind::Text)
        .filter_map(|e| {
            e.data
                .get("text")
                .and_then(|t| t.as_str())
                .map(str::to_owned)
        })
        .collect()
}

/// A [`HarnessCommand`] that launches the fake ACP agent (optionally with `FAKE_ACP_FAIL_INIT`
/// injected by the caller via env, since `HarnessCommand` carries no env of its own).
fn fake_command() -> HarnessCommand {
    HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        ..Default::default()
    }
}

async fn wait_fixture_marker(path: &std::path::Path) {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !path.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("fixture must reach the real ACP gate");
}

#[tokio::test]
async fn strict_completion_owns_buffer_and_suppresses_waiting_legacy_live_slot() {
    let dir = std::env::temp_dir().join(format!(
        "acp-strict-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let mut command = fake_command();
    command.env = vec![
        (
            "FAKE_ACP_PROMPT_GATE".into(),
            dir.join("prompt").display().to_string(),
        ),
        (
            "FAKE_ACP_RESPONSE_GATE".into(),
            dir.join("response").display().to_string(),
        ),
        ("FAKE_ACP_ECHO_USER".into(), "1".into()),
    ];
    let engine = Arc::new(AcpEngine::new());
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let strict_engine = engine.clone();
    let strict = tokio::spawn(async move {
        strict_engine
            .inject_completion_observed("strict".into())
            .await
    });
    wait_fixture_marker(&dir.join("prompt.entered")).await;
    // Real legacy relay installs this before waiting on the already-owned engine turn lock.
    let mut live = engine.install_live();
    let legacy_engine = engine.clone();
    let mut legacy = Box::pin(legacy_engine.inject("legacy".into()));
    assert!(futures::poll!(&mut legacy).is_pending());
    std::fs::write(dir.join("prompt.release"), b"release").unwrap();
    wait_fixture_marker(&dir.join("response.entered")).await;
    assert!(
        !strict.is_finished(),
        "output and user echo cannot settle strict completion"
    );
    assert!(
        live.try_recv().is_err(),
        "a waiting legacy slot must not leak strict output"
    );
    std::fs::write(dir.join("response.release"), b"release").unwrap();
    let strict_events = strict.await.unwrap().unwrap();
    legacy.await.unwrap();
    assert_eq!(reply_text(strict_events), "echo: strict");
    assert_eq!(reply_text(engine.take_updates()), "echo: legacy");
    engine.clear_live();
    let mut legacy_live = Vec::new();
    while let Some(event) = live.recv().await {
        legacy_live.push(event);
    }
    assert_eq!(
        reply_text(legacy_live),
        "echo: legacy",
        "strict cleanup must not clobber the waiting sender"
    );
    engine.kill().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn strict_completion_rejects_cancelled_response_and_error_without_leaking_buffer() {
    for (variable, value) in [
        ("FAKE_ACP_CANCELLED_RESPONSE", "1"),
        ("FAKE_ACP_PROMPT_ERROR_MESSAGE", "rejected"),
        ("FAKE_ACP_PROMPT_ERROR_MESSAGE", CLAUDE_INTERRUPTED_HANDOFF),
    ] {
        let engine = AcpEngine::new();
        let mut command = fake_command();
        command.env.push((variable.into(), value.into()));
        engine.spawn_and_initialize(&command).await.unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        assert!(engine
            .inject_completion_observed("strict".into())
            .await
            .is_err());
        assert!(engine.take_updates().is_empty());
        assert_eq!(
            engine.observe_turn().state,
            if variable == "FAKE_ACP_CANCELLED_RESPONSE" {
                nexus_contracts::TurnState::VerifiedIdle
            } else {
                nexus_contracts::TurnState::Unknown
            },
            "a canonical cancelled terminal proves idle without proving delivery; errors/handoffs do neither"
        );
        if variable == "FAKE_ACP_CANCELLED_RESPONSE" {
            engine.inject("legacy".into()).await.unwrap();
        }
        engine.kill().await;
    }
}

#[tokio::test]
async fn cancelled_turn_followed_by_completed_turn_reports_verified_idle() {
    use nexus_contracts::TurnState;
    let marker = std::env::temp_dir().join(format!(
        "acp-cancelled-once-{}.marker",
        nexus_common::new_binding_id()
    ));
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_CANCELLED_ONCE".into(),
        marker.display().to_string(),
    ));
    let engine = AcpEngine::new();
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();

    // A matched cancelled terminal ends native work, while strict delivery still fails.
    let before_cancelled = engine.observe_turn();
    assert!(engine
        .inject_completion_observed("first cancelled".into())
        .await
        .is_err());
    let cancelled = engine.observe_turn();
    assert_eq!(cancelled.state, TurnState::VerifiedIdle);
    assert_eq!(
        cancelled.stamp.as_ref().unwrap().owner,
        before_cancelled.stamp.as_ref().unwrap().owner,
    );
    assert!(
        cancelled.stamp.as_ref().unwrap().revision
            > before_cancelled.stamp.as_ref().unwrap().revision
    );

    // Turn 2 completes normally with EndTurn: because Turn 1 resolved on the wire,
    // older_unresolved must NOT have latched, so Turn 2 must report VerifiedIdle.
    engine
        .inject_completion_observed("second ok".into())
        .await
        .expect("second turn after wire-resolved cancel must complete");
    assert_eq!(
        engine.observe_turn().state,
        TurnState::VerifiedIdle,
        "a normal completed turn after a wire-resolved StopReason::Cancelled must report VerifiedIdle"
    );
    engine.kill().await;
    let _ = std::fs::remove_file(marker);
}

/// T-937: local cancel submission is not native completion. Only the matching
/// delayed PromptResponse(Cancelled) can move this same binding to VerifiedIdle.
#[tokio::test]
async fn cancelled_response_after_local_cancel_proves_idle_only_when_native_reply_arrives() {
    use nexus_contracts::TurnState;
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let mut command = fake_command();
    command.env.extend([
        ("FAKE_ACP_CANCELLED_RESPONSE".into(), "1".into()),
        (
            "FAKE_ACP_RESPONSE_GATE".into(),
            dir.join("response").display().to_string(),
        ),
    ]);
    let engine = Arc::new(AcpEngine::new());
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let pending = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .inject_completion_observed("cancel this".into())
                .await
        }
    });
    wait_fixture_marker(&dir.join("response.entered")).await;
    let submitted = engine.observe_turn();
    assert_eq!(submitted.state, TurnState::Unknown);
    engine.cancel_active_turn().await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(3), pending)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(
        engine.observe_turn(),
        submitted,
        "sending cancel and releasing its local waiter must not manufacture native idle",
    );

    std::fs::write(dir.join("response.release"), b"release").unwrap();
    let observed_terminal = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while engine.observe_turn().state != TurnState::VerifiedIdle {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let cancelled = engine.observe_turn();
    // Cleanup runs on the intended RED as well: no disposable peer remains after a failure.
    engine.kill().await;
    std::fs::remove_dir_all(dir).unwrap();
    observed_terminal
        .expect("T937: matching cancelled native response must establish VerifiedIdle");
    assert_eq!(
        cancelled.stamp.as_ref().unwrap().owner,
        submitted.stamp.as_ref().unwrap().owner
    );
    assert!(
        cancelled.stamp.as_ref().unwrap().revision > submitted.stamp.as_ref().unwrap().revision
    );
}

/// A newer cancelled terminal cannot erase an older unanswered native request.
#[tokio::test]
async fn unanswered_wire_request_followed_by_cancelled_turn_stays_unknown() {
    use nexus_contracts::TurnState;
    let marker = std::env::temp_dir().join(format!(
        "acp-unanswered-before-cancel-{}.marker",
        nexus_common::new_binding_id()
    ));
    let mut command = fake_command();
    command.env.extend([
        ("FAKE_ACP_CANCELLED_RESPONSE".into(), "1".into()),
        (
            "FAKE_ACP_NO_TURN_END_ONCE".into(),
            marker.display().to_string(),
        ),
    ]);
    let engine = Arc::new(AcpEngine::new());
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let first = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .inject_completion_observed("unanswered older".into())
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !marker.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("older request reached the disposable native peer");
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let second = engine
        .inject_completion_observed("newer cancelled".into())
        .await;
    let observed = engine.observe_turn();
    engine.kill().await;
    let _ = std::fs::remove_file(marker);
    assert!(second.unwrap_err().to_string().contains("cancelled"));
    assert_eq!(
        observed.state,
        TurnState::Unknown,
        "cancelled completion must preserve the older-unresolved authority fence",
    );
}

#[tokio::test]
async fn error_turn_followed_by_completed_turn_reports_verified_idle() {
    use nexus_contracts::TurnState;
    let marker = std::env::temp_dir().join(format!(
        "acp-error-once-{}.marker",
        nexus_common::new_binding_id()
    ));
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
        "transient error".into(),
    ));
    command.env.push((
        "FAKE_ACP_PROMPT_ERROR_ONCE".into(),
        marker.display().to_string(),
    ));
    let engine = AcpEngine::new();
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();

    // Turn 1 resolves on the wire with a JSON-RPC error response: itself is not VerifiedIdle.
    assert!(engine
        .inject_completion_observed("first error".into())
        .await
        .is_err());
    assert_eq!(engine.observe_turn().state, TurnState::Unknown);

    // Turn 2 completes normally with EndTurn: because Turn 1 resolved on the wire,
    // older_unresolved must NOT have latched, so Turn 2 must report VerifiedIdle.
    engine
        .inject_completion_observed("second ok".into())
        .await
        .expect("second turn after wire-resolved JSON-RPC error must complete");
    assert_eq!(
        engine.observe_turn().state,
        TurnState::VerifiedIdle,
        "a normal completed turn after a wire-resolved JSON-RPC error must report VerifiedIdle"
    );
    engine.kill().await;
    let _ = std::fs::remove_file(marker);
}

#[tokio::test]
async fn unanswered_wire_request_followed_by_completed_turn_stays_unknown() {
    use nexus_contracts::TurnState;
    let marker = std::env::temp_dir().join(format!(
        "acp-unanswered-once-{}.marker",
        nexus_common::new_binding_id()
    ));
    let mut command = fake_command();
    command.env.push((
        "FAKE_ACP_NO_TURN_END_ONCE".into(),
        marker.display().to_string(),
    ));
    let engine = Arc::new(AcpEngine::new());
    engine.spawn_and_initialize(&command).await.unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();

    // Turn 1 reaches the fake harness and streams output, but NEVER sends a wire PromptResponse.
    let first = tokio::spawn({
        let engine = engine.clone();
        async move { engine.inject_completion_observed("unanswered".into()).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !marker.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first prompt must reach fake harness");
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    // Turn 2 completes normally with EndTurn, but Turn 1 never resolved on the wire ->
    // older_unresolved MUST remain latched and report TurnState::Unknown.
    engine
        .inject_completion_observed("second after unanswered".into())
        .await
        .expect("second turn must complete");
    assert_eq!(
        engine.observe_turn().state,
        TurnState::Unknown,
        "a genuinely unanswered older wire request must keep subsequent completions TurnState::Unknown"
    );
    engine.kill().await;
    let _ = std::fs::remove_file(marker);
}

#[tokio::test]
async fn strict_completion_rejects_local_interrupt_and_disconnect_after_output() {
    for interrupt in [true, false] {
        let dir = std::env::temp_dir().join(format!(
            "acp-strict-cancel-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = Arc::new(AcpEngine::new());
        let mut command = fake_command();
        command.env.push((
            "FAKE_ACP_RESPONSE_GATE".into(),
            dir.join("response").display().to_string(),
        ));
        engine.spawn_and_initialize(&command).await.unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        let pending_engine = engine.clone();
        let pending = tokio::spawn(async move {
            pending_engine
                .inject_completion_observed("strict".into())
                .await
        });
        wait_fixture_marker(&dir.join("response.entered")).await;
        assert!(!pending.is_finished());
        if interrupt {
            engine.cancel_active_turn().await.unwrap();
        } else {
            engine.kill().await;
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), pending)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(engine.take_updates().is_empty());
        engine.kill().await;
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn strict_completion_never_uses_compatibility_quiescence_without_response() {
    // Isolate the engine's existing environment overrides from parallel tests in this binary.
    if std::env::var_os("NEXUS_TEST_STRICT_ACP_TIMEOUT").is_none() {
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "strict_completion_never_uses_compatibility_quiescence_without_response",
                "--nocapture",
            ])
            .env("NEXUS_TEST_STRICT_ACP_TIMEOUT", "1")
            .env("NEXUS_ACP_TURN_TIMEOUT_SECS", "1")
            .env("NEXUS_ACP_QUIESCENCE_MS", "10")
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    for harness in ["codex", "hermes"] {
        let engine = AcpEngine::for_harness(HarnessId::new(harness).unwrap());
        let mut command = fake_command();
        command
            .env
            .push(("FAKE_ACP_NO_TURN_END".into(), "1".into()));
        engine.spawn_and_initialize(&command).await.unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        assert!(matches!(
            engine.inject_completion_observed("strict".into()).await,
            Err(AdapterInjectError::CompletionTimeout { .. })
        ));
        assert!(engine.take_updates().is_empty());
        // The same harness's ordinary legacy path retains its existing compatibility behavior.
        engine.inject("legacy".into()).await.unwrap();
        assert_eq!(reply_text(engine.take_updates()), "echo: legacy");
        engine.kill().await;
    }
}

fn fake_prompt_error_command(data: serde_json::Value) -> HarnessCommand {
    HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![("FAKE_ACP_PROMPT_ERROR_DATA".to_string(), data.to_string())],
    }
}

fn fake_prompt_error_message_command(message: &str) -> HarnessCommand {
    HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![(
            "FAKE_ACP_PROMPT_ERROR_MESSAGE".to_string(),
            message.to_string(),
        )],
    }
}

#[cfg(target_os = "linux")]
fn proc_stat_state_ppid_pgrp(pid: u32) -> Option<(char, u32, u32)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let close = stat.rfind(')')?;
    let mut fields = stat[close + 1..].split_whitespace();
    let state = fields.next()?.chars().next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    let pgrp = fields.next()?.parse::<u32>().ok()?;
    Some((state, ppid, pgrp))
}

#[cfg(target_os = "linux")]
fn process_group_of(pid: u32) -> Option<u32> {
    proc_stat_state_ppid_pgrp(pid).map(|(_, _, pgrp)| pgrp)
}

/// Returns PIDs in `pgrp` that are either still alive OR dead zombies still owned by this process.
/// A dead (`Z`/`X`) descendant reparented away from this process (to PID 1 / `systemd --user`)
/// is no longer live and cannot be `waitpid`'d by us (in minimal PID-namespace sandboxes PID 1
/// may not reap reparented zombies immediately).
#[cfg(target_os = "linux")]
fn process_group_members(pgrp: u32) -> Vec<u32> {
    let my_pid = std::process::id();
    let mut members = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return members;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if let Some((state, ppid, member_pgrp)) = proc_stat_state_ppid_pgrp(pid) {
            if member_pgrp == pgrp && (!matches!(state, 'Z' | 'X' | 'x') || ppid == my_pid) {
                members.push(pid);
            }
        }
    }
    members.sort_unstable();
    members
}

#[cfg(target_os = "linux")]
fn is_descendant_terminated_and_not_owned_zombie(pid: u32) -> bool {
    match proc_stat_state_ppid_pgrp(pid) {
        None => true,
        Some((state, ppid, _)) => matches!(state, 'Z' | 'X' | 'x') && ppid != std::process::id(),
    }
}

#[tokio::test]
async fn engine_open_inject_stream_round_trip() {
    let engine = AcpEngine::new();
    engine
        .spawn_and_initialize(&fake_command())
        .await
        .expect("spawn + ACP initialize against the fake harness");
    assert!(
        engine.is_connected().await,
        "engine must be connected after initialize"
    );

    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    // The fake echoes the prompt back as two AgentMessageChunks: "echo: " then the body.
    engine
        .inject("ping from nexus".to_string())
        .await
        .expect("session/prompt turn completes");

    let chunks = reply_chunks(engine.take_updates());
    assert_eq!(
        chunks,
        vec!["echo: ".to_string(), "ping from nexus".to_string()],
        "the streamed reply chunks must be relayed in order"
    );

    // A second turn re-uses the same session and gets a fresh buffer.
    engine
        .inject("second turn".to_string())
        .await
        .expect("second prompt");
    let chunks2 = reply_chunks(engine.take_updates());
    assert_eq!(
        chunks2,
        vec!["echo: ".to_string(), "second turn".to_string()]
    );
}

/// Real Codex ACP can coalesce a complete assistant reply into one large
/// `AgentMessageChunk`. The Nexus session stream still exposes bounded, ordered deltas, and
/// concatenating them preserves the exact UTF-8 provider reply.
#[tokio::test]
async fn engine_normalizes_one_coalesced_reply_into_bounded_text_deltas() {
    let original = "αβγδ progressive reply line\n".repeat(64);
    let mut command = fake_command();
    command
        .env
        .push(("FAKE_ACP_REPLY".to_string(), "coalesced".to_string()));
    command
        .env
        .push(("FAKE_ACP_REPLY_BODY".to_string(), original.clone()));
    let engine = AcpEngine::new();
    engine
        .spawn_and_initialize(&command)
        .await
        .expect("spawn + ACP initialize against a coalescing bridge");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    engine
        .inject("produce one coalesced reply".to_string())
        .await
        .expect("session/prompt turn completes");

    let chunks = reply_chunks(engine.take_updates());
    assert!(
        chunks.len() >= 2,
        "one coalesced ACP reply must become multiple bounded Nexus deltas"
    );
    assert!(
        chunks.iter().all(|chunk| chunk.len() <= 512),
        "every normalized delta must honor the byte ceiling"
    );
    assert_eq!(
        chunks.concat(),
        original,
        "delta normalization must preserve the exact UTF-8 reply"
    );
}

#[tokio::test]
async fn session_new_timeout_is_terminal_and_reaps_the_harness() {
    let engine = AcpEngine::new().with_session_open_timeout(std::time::Duration::from_millis(100));
    let mut cmd = fake_command();
    cmd.env
        .push(("FAKE_ACP_FAIL_SESSION_NEW".to_string(), "1".to_string()));
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("initialize succeeds before session/new stalls");
    let pid = engine.spawned_pid().expect("fake harness pid");

    let error = engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect_err("a silent session/new must terminate within the configured bound");

    assert!(
        error.to_string().contains("session/new timed out"),
        "timeout must identify the stuck ACP lifecycle boundary: {error}"
    );
    #[cfg(target_os = "linux")]
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "a timed-out session/new must not retain its ACP process"
    );
}

#[tokio::test]
async fn session_load_timeout_is_terminal_and_reaps_the_harness() {
    let engine = AcpEngine::new().with_session_open_timeout(std::time::Duration::from_millis(100));
    let mut cmd = fake_command();
    cmd.env
        .push(("FAKE_ACP_FAIL_SESSION_LOAD".to_string(), "1".to_string()));
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("initialize succeeds before session/load stalls");
    let pid = engine.spawned_pid().expect("fake harness pid");

    let error = engine
        .load_session("stale-resume-key", None, &LaunchCtx::default())
        .await
        .expect_err("a silent session/load must terminate within the configured bound");

    assert!(
        error.to_string().contains("session/load timed out"),
        "timeout must identify the stuck ACP lifecycle boundary: {error}"
    );
    #[cfg(target_os = "linux")]
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "a timed-out session/load must not retain its ACP process"
    );
}

#[tokio::test]
async fn opencode_adapter_full_turn_over_acp() {
    // Drive the real OpenCodeAdapter (its ACP engine) against the fake harness — the full
    // Adapter contract over real ACP, no `opencode` binary required.
    let adapter = OpenCodeAdapter::with_command(fake_command());
    adapter
        .open_session()
        .await
        .expect("open_session (spawn + initialize + session/new)");

    adapter
        .inject("ping from nexus".to_string())
        .await
        .expect("inject one session/prompt turn");

    let chunks = reply_chunks(
        adapter
            .stream_updates()
            .await
            .expect("stream_updates drains the reply"),
    );
    assert_eq!(
        chunks,
        vec!["echo: ".to_string(), "ping from nexus".to_string()]
    );
}

#[tokio::test]
async fn opencode_adapter_maps_structured_acp_provider_limit_before_contract_collapse() {
    let adapter = OpenCodeAdapter::with_command(fake_prompt_error_command(json!({
        "providerError": {
            "reason": "rate_limit",
            "retryAfterMs": 1_200,
            "provider": "openrouter",
            "model": "free-model"
        }
    })));
    adapter
        .open_session()
        .await
        .expect("open_session (spawn + initialize + session/new)");

    let err = adapter
        .inject("trip structured provider limit".to_string())
        .await
        .expect_err("structured ACP provider error must not collapse into a generic adapter error");

    let AdapterInjectError::ProviderLimit(limit) = err else {
        panic!("expected ProviderLimit, got {err:?}");
    };
    assert_eq!(limit.harness, HarnessId::new("opencode").unwrap());
    assert_eq!(limit.reason, ProviderLimitReason::RateLimit);
    assert_eq!(limit.provider.as_deref(), Some("openrouter"));
    assert_eq!(limit.model.as_deref(), Some("free-model"));
    assert_eq!(limit.source, "opencode.acp.prompt_error");
    assert!(limit.reset_hint.is_some());
}

#[tokio::test]
async fn opencode_adapter_does_not_classify_visible_rate_limit_text() {
    let adapter = OpenCodeAdapter::with_command(HarnessCommand {
        env: vec![
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            (
                "FAKE_ACP_REPLY_BODY".to_string(),
                "the visible text says rate limit but carries no structured error".to_string(),
            ),
        ],
        ..fake_command()
    });
    adapter
        .open_session()
        .await
        .expect("open_session (spawn + initialize + session/new)");

    adapter
        .inject("normal visible reply".to_string())
        .await
        .expect("visible text alone must not trip the provider-limit breaker");

    let reply = reply_text(
        adapter
            .stream_updates()
            .await
            .expect("stream_updates drains the reply"),
    );
    assert_eq!(
        reply,
        "the visible text says rate limit but carries no structured error"
    );
}

#[tokio::test]
async fn hermes_adapter_full_turn_over_acp() {
    let adapter = HermesAdapter::with_command(fake_command());
    adapter
        .open_session()
        .await
        .expect("open_session (spawn + initialize + session/new)");
    adapter
        .inject("ping from nexus".to_string())
        .await
        .expect("inject one session/prompt turn");
    let chunks = reply_chunks(
        adapter
            .stream_updates()
            .await
            .expect("stream_updates drains the reply"),
    );
    assert_eq!(
        chunks,
        vec!["echo: ".to_string(), "ping from nexus".to_string()]
    );
}

#[tokio::test]
async fn engine_classifies_structured_acp_provider_limit_before_string_collapse() {
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap());
    let command = fake_prompt_error_command(json!({
        "error": "rate_limit",
        "error_details": { "retry_after_ms": 5_000 },
        "provider": "anthropic",
        "model": "claude-opus"
    }));
    engine
        .spawn_and_initialize(&command)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let err = engine
        .inject("trigger structured limit".to_string())
        .await
        .expect_err("structured ACP error must classify before string collapse");
    let AdapterInjectError::ProviderLimit(limit) = err else {
        panic!("expected provider limit, got {err:?}");
    };
    assert_eq!(limit.harness, HarnessId::new("claude").unwrap());
    assert_eq!(limit.reason, ProviderLimitReason::RateLimit);
    assert_eq!(limit.provider.as_deref(), Some("anthropic"));
    assert_eq!(limit.model.as_deref(), Some("claude-opus"));
    assert_eq!(limit.source, "claude.acp.prompt_error");
    assert!(
        limit.reset_hint.is_some(),
        "retry_after_ms must become an absolute reset hint"
    );
}

#[tokio::test]
async fn engine_preserves_structured_acp_server_error_as_retryable_provider_failure() {
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap());
    let command = fake_prompt_error_command(json!({
        "errorKind": "server_error"
    }));
    engine
        .spawn_and_initialize(&command)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let err = engine
        .inject("trigger transient server failure".to_string())
        .await
        .expect_err("structured server error must not collapse into a generic contract error");
    let AdapterInjectError::ProviderError(error) = err else {
        panic!("expected provider error, got {err:?}");
    };
    assert_eq!(error.harness, HarnessId::new("claude").unwrap());
    assert_eq!(error.reason, "server_error");
    assert_eq!(error.source, "claude.acp.prompt_error");
    assert!(error.retryable);
}

/// Claude's ACP bridge can append an interrupt-and-send replacement prompt, return this exact
/// bridge diagnostic for the cancelled request, and then stream the replacement model turn. The
/// durable delivery must wait for that causal model output instead of recording an error or
/// retrying the prompt that is already present in Claude's transcript.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_observed_interrupted_handoff_settles_only_after_model_output() {
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap());
    let mut command =
        fake_prompt_error_message_command(&format!("Internal error: {CLAUDE_INTERRUPTED_HANDOFF}"));
    command.env.extend([
        (
            "FAKE_ACP_PROMPT_ERROR_THEN_REPLY_MS".to_string(),
            "50".to_string(),
        ),
        ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
        ("FAKE_ACP_REPLY_BODY".to_string(), "r".to_string()),
    ]);
    engine
        .spawn_and_initialize(&command)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    tokio::time::timeout(
        std::time::Duration::from_secs(12),
        engine.inject_with_accepted_event(
            "interrupt-and-send replacement".to_string(),
            Some(StreamEvent {
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "accepted input"}),
            }),
        ),
    )
    .await
    .expect("Claude replacement handoff must settle after model output")
    .expect("causal replacement model output proves recipient delivery");

    assert_eq!(
        reply_text(engine.take_updates()),
        "r",
        "the replacement output remains available to the relay"
    );
}

/// The same diagnostic without a subsequent model event is not delivery evidence. Keep the
/// obligation pending for the engine's existing completion timeout; never accept the diagnostic
/// itself as success.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_observed_interrupted_handoff_without_model_output_stays_unsettled() {
    let engine = AcpEngine::for_harness(HarnessId::new("claude").unwrap());
    let command = fake_prompt_error_command(json!(CLAUDE_INTERRUPTED_HANDOFF));
    engine
        .spawn_and_initialize(&command)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let mut delivery = Box::pin(engine.inject_with_accepted_event(
        "replacement with no model output".to_string(),
        Some(StreamEvent::text("accepted input")),
    ));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut delivery)
            .await
            .is_err(),
        "the bridge diagnostic alone must not settle or fail the durable delivery"
    );
}

/// `session/cancel` is a notification: a bridge may accept it but leave the cancelled
/// `session/prompt` request unanswered until a replacement prompt arrives. Nexus must release its
/// local prompt serialization boundary at the accepted cancel, otherwise the replacement can
/// never be sent and the session remains deaf until the ten-minute turn timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_cancel_releases_unanswered_prompt_for_the_replacement_turn() {
    let marker = std::env::temp_dir().join(format!(
        "nexus-acp-cancel-handoff-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let engine = Arc::new(AcpEngine::for_harness(HarnessId::new("claude").unwrap()));
    let command = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![(
            "FAKE_ACP_NO_TURN_END_ONCE".to_string(),
            marker.display().to_string(),
        )],
    };
    engine
        .spawn_and_initialize(&command)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let first_engine = Arc::clone(&engine);
    let first = tokio::spawn(async move {
        first_engine
            .inject_with_accepted_event(
                "turn that the bridge never answers".to_string(),
                Some(StreamEvent::text("accepted first input")),
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !marker.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first prompt must reach the fake ACP bridge");

    engine
        .cancel_active_turn()
        .await
        .expect("session/cancel must be accepted");
    tokio::time::timeout(std::time::Duration::from_secs(2), first)
        .await
        .expect("accepted cancel must release the unanswered local prompt")
        .expect("first inject task must join")
        .expect("an intentionally cancelled accepted prompt is a closed turn");

    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        engine.inject_with_accepted_event(
            "replacement must not wait ten minutes".to_string(),
            Some(StreamEvent::text("accepted replacement input")),
        ),
    )
    .await
    .expect("replacement prompt must cross the released serialization boundary")
    .expect("the replacement turn must complete");
    assert_eq!(
        engine.observe_turn().state,
        nexus_contracts::TurnState::Unknown,
        "accepted cancel and newer completion cannot settle older unanswered native work"
    );
    assert!(
        reply_text(engine.take_updates()).contains("replacement must not wait ten minutes"),
        "the completed replacement output must remain available to the relay"
    );

    let _ = std::fs::remove_file(marker);
}

#[tokio::test]
async fn hermes_adapter_classifies_structured_acp_provider_limit() {
    let adapter = HermesAdapter::with_command(fake_prompt_error_command(json!({
        "failureReason": "quotaExceeded",
        "provider": "openai",
        "model": "gpt-5"
    })));
    adapter
        .open_session()
        .await
        .expect("open hermes fake session");

    let err = adapter
        .inject("trigger hermes limit".to_string())
        .await
        .expect_err("structured Hermes ACP error must classify");
    let AdapterInjectError::ProviderLimit(limit) = err else {
        panic!("expected provider limit, got {err:?}");
    };
    assert_eq!(limit.harness, HarnessId::new("hermes").unwrap());
    assert_eq!(limit.reason, ProviderLimitReason::QuotaExhausted);
    assert_eq!(limit.provider.as_deref(), Some("openai"));
    assert_eq!(limit.model.as_deref(), Some("gpt-5"));
    assert_eq!(limit.source, "hermes.acp.prompt_error");
}

#[tokio::test]
async fn hermes_observed_empty_completion_fails_closed() {
    let adapter = HermesAdapter::with_command(HarnessCommand {
        env: vec![
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            ("FAKE_ACP_REPLY_BODY".to_string(), String::new()),
        ],
        ..fake_command()
    });
    adapter
        .open_session()
        .await
        .expect("open hermes fake session");

    let err = adapter
        .inject_with_accepted_event(
            "prompt that the provider never processed".to_string(),
            Some(StreamEvent {
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "accepted by ACP"}),
            }),
        )
        .await
        .expect_err("an empty Hermes ACP EndTurn is not model-completion evidence");

    let AdapterInjectError::OperatorAction(action) = err else {
        panic!("expected operator-action settlement, got {err:?}");
    };
    assert_eq!(action.harness, HarnessId::new("hermes").unwrap());
    assert_eq!(action.source, "hermes.acp.empty_completion");
}

#[tokio::test]
async fn hermes_observed_empty_completion_with_input_usage_is_delivered() {
    let adapter = HermesAdapter::with_command(HarnessCommand {
        env: vec![
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            ("FAKE_ACP_REPLY_BODY".to_string(), String::new()),
            ("FAKE_ACP_USAGE".to_string(), "17,0".to_string()),
        ],
        ..fake_command()
    });
    adapter
        .open_session()
        .await
        .expect("open hermes fake session");

    adapter
        .inject_with_accepted_event(
            "prompt processed without visible prose".to_string(),
            Some(StreamEvent {
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "accepted by ACP"}),
            }),
        )
        .await
        .expect("provider input usage proves the empty turn reached the model context");
}

#[tokio::test]
async fn init_failure_surfaces_error() {
    // FAKE_ACP_FAIL_INIT makes the harness never answer `initialize`; the engine must surface a
    // (timed-out / disconnected) error rather than hang or silently succeed. We shorten the wait
    // by killing via a child that exits: the harness leaves initialize unanswered and the pipe
    // stays open, so we rely on the engine's own timeout — but to keep the test fast we instead
    // point at a program that exits immediately, which closes the pipe and trips the
    // "closed before initialize" branch deterministically.
    let engine = AcpEngine::new();
    let cmd = HarnessCommand {
        // `true` exits 0 immediately → stdin/stdout close → initialize can never complete.
        program: "true".to_string(),
        args: vec![],
        cwd: None,
        ..Default::default()
    };
    let err = engine
        .spawn_and_initialize(&cmd)
        .await
        .expect_err("a harness that exits before initialize must surface an error");
    let msg = format!("{err}");
    assert!(
        msg.contains("initialize") || msg.contains("closed") || msg.contains("adapter"),
        "error should describe the failed handshake, got: {msg}"
    );
    assert!(
        !engine.is_connected().await,
        "no live connection after a failed init"
    );
}

#[tokio::test]
async fn spawn_failure_when_program_missing() {
    // A non-existent program must produce a spawn error, not a panic.
    let engine = AcpEngine::new();
    let cmd = HarnessCommand {
        program: "/nonexistent/nexus-no-such-harness".to_string(),
        args: vec![],
        cwd: None,
        ..Default::default()
    };
    let err = engine
        .spawn_and_initialize(&cmd)
        .await
        .expect_err("spawn must fail");
    assert!(
        format!("{err}").contains("spawn"),
        "error should mention spawn: {err}"
    );
}

/// Reproduction + fix of the live `codex-acp` turn-end bug at the engine layer.
///
/// The fake streams a full turn's `AgentMessageChunk`s and then **never** sends the turn-end
/// `PromptResponse` (`FAKE_ACP_NO_TURN_END`) — exactly the live failure: the reply flows, the
/// bridge goes idle, but the canonical turn-end signal (the prompt response's `StopReason`) never
/// arrives. The engine must NOT block forever on that response: once the reply has streamed and the
/// stream goes quiet for the quiescence window, `inject` infers turn-end, returns, and the buffered
/// chunks are drainable.
///
/// Fail-before/pass-after: before the fix, `inject`'s `block_task().await` waited for a prompt
/// response that never came, so it hung — the outer `tokio::time::timeout` below would fire and the
/// `take_updates` assertion would never run. After the fix, `inject` returns via quiescence and the
/// streamed reply is intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_inject_completes_via_quiescence_when_prompt_response_never_arrives() {
    // Short quiescence window so the idle-detection path resolves quickly. Process-global, but no
    // other engine test sets it and they all complete in milliseconds.
    std::env::set_var("NEXUS_ACP_QUIESCENCE_MS", "400");

    let engine = AcpEngine::new();
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        // Per-child so this never races other tests on the process-global env. Stream a known reply
        // body across chunks, then never send the turn-end response.
        env: vec![
            ("FAKE_ACP_NO_TURN_END".to_string(), "1".to_string()),
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            (
                "FAKE_ACP_REPLY_BODY".to_string(),
                "quiescent-reply".to_string(),
            ),
        ],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    // `inject` must RETURN (via quiescence), not hang. Outer bound catches a regression to the old
    // unbounded `block_task` wait (which never returns when the prompt response never comes).
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        engine.inject("stream then go idle".to_string()),
    )
    .await
    .expect("inject must RETURN via stream-quiescence, not hang waiting for a turn-end that never comes")
    .expect("a streamed-then-idle turn is a completed turn (quiescence turn-end), not an error");

    // The streamed reply must be intact and drainable.
    let reply = reply_text(engine.take_updates());
    assert_eq!(
        reply, "quiescent-reply",
        "the reply streamed before the (missing) turn-end must be captured and relayed in full"
    );

    std::env::remove_var("NEXUS_ACP_QUIESCENCE_MS");
}

/// Bus delivery uses the observed injection seam and therefore requires an authoritative terminal
/// ACP response. Streamed content followed by silence proves only that bytes arrived; it must not
/// settle the durable delivery when the harness never returns `PromptResponse`/`StopReason`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_engine_inject_rejects_quiescence_without_terminal_response() {
    std::env::set_var("NEXUS_ACP_TURN_TIMEOUT_SECS", "1");
    std::env::set_var("NEXUS_ACP_QUIESCENCE_MS", "100");

    let engine = AcpEngine::for_harness(HarnessId::new("opencode").unwrap());
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_NO_TURN_END".to_string(), "1".to_string()),
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            (
                "FAKE_ACP_REPLY_BODY".to_string(),
                "content-is-not-terminal-proof".to_string(),
            ),
        ],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let error = engine
        .inject_with_accepted_event(
            "strict observed turn".to_string(),
            Some(StreamEvent::text("accepted input")),
        )
        .await
        .expect_err("observed bus delivery must require PromptResponse/StopReason");
    let error = error.into_inject_error(&SessionId("s_strict_acp".into()));
    assert!(
        matches!(error, InjectError::CompletionTimeout { ref source, .. } if source == "opencode.acp.turn_completion"),
        "missing terminal response must remain typed completion_timeout, got {error:?}"
    );

    std::env::remove_var("NEXUS_ACP_TURN_TIMEOUT_SECS");
    std::env::remove_var("NEXUS_ACP_QUIESCENCE_MS");
}

/// The pinned codex-acp bridge can render a complete model reply and then leave
/// `session/prompt` unanswered. A durable observed delivery may settle only after a real Codex
/// model event from this turn reaches quiescence; the synthetic accepted-input event alone is
/// insufficient. Other ACP harnesses retain the strict terminal-response rule above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_observed_engine_settles_rendered_reply_via_quiescence() {
    std::env::set_var("NEXUS_ACP_TURN_TIMEOUT_SECS", "2");
    std::env::set_var("NEXUS_ACP_QUIESCENCE_MS", "100");

    let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap());
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_NO_TURN_END".to_string(), "1".to_string()),
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            (
                "FAKE_ACP_REPLY_BODY".to_string(),
                "codex-rendered-reply".to_string(),
            ),
        ],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.inject_with_accepted_event(
            "Codex must visibly receive this delivery".to_string(),
            Some(StreamEvent {
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "accepted input"}),
            }),
        ),
    )
    .await
    .expect("Codex observed delivery must settle after rendered output goes quiet")
    .expect("rendered Codex output is recipient-side delivery evidence");

    assert_eq!(
        reply_text(engine.take_updates()),
        "codex-rendered-reply",
        "the rendered reply must remain available to the stream relay"
    );

    std::env::remove_var("NEXUS_ACP_TURN_TIMEOUT_SECS");
    std::env::remove_var("NEXUS_ACP_QUIESCENCE_MS");
}

/// Codex's observed-delivery fallback must never treat the synthetic accepted-input event as model
/// output. Without a fresh renderable event, a missing `session/prompt` response remains a typed
/// completion timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_observed_engine_rejects_quiescence_without_real_model_output() {
    std::env::set_var("NEXUS_ACP_TURN_TIMEOUT_SECS", "1");
    std::env::set_var("NEXUS_ACP_QUIESCENCE_MS", "100");

    let engine = AcpEngine::for_harness(HarnessId::new("codex").unwrap());
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_NO_TURN_END".to_string(), "1".to_string()),
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            ("FAKE_ACP_REPLY_BODY".to_string(), String::new()),
        ],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let error = engine
        .inject_with_accepted_event(
            "accepted input without a model reply".to_string(),
            Some(StreamEvent::text("accepted input")),
        )
        .await
        .expect_err("the synthetic accepted-input event alone must not prove completion");
    assert!(
        matches!(
            error,
            AdapterInjectError::CompletionTimeout { ref origin }
                if origin == "codex.acp.turn_completion"
        ),
        "missing Codex model output must remain a typed completion timeout, got {error:?}"
    );

    std::env::remove_var("NEXUS_ACP_TURN_TIMEOUT_SECS");
    std::env::remove_var("NEXUS_ACP_QUIESCENCE_MS");
}

/// Hermes 0.17 can render a real assistant response and then leave `session/prompt` unanswered.
/// For a durable observed delivery, that non-empty harness output reaching quiescence is sufficient
/// recipient evidence: the target model demonstrably saw and answered the message. This fallback
/// is Hermes-specific; the OpenCode regression above remains strict.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hermes_observed_engine_settles_rendered_reply_via_quiescence() {
    std::env::set_var("NEXUS_ACP_TURN_TIMEOUT_SECS", "2");
    std::env::set_var("NEXUS_ACP_QUIESCENCE_MS", "100");

    let engine = AcpEngine::for_harness(HarnessId::new("hermes").unwrap());
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_NO_TURN_END".to_string(), "1".to_string()),
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            (
                "FAKE_ACP_REPLY_BODY".to_string(),
                "hermes-rendered-reply".to_string(),
            ),
        ],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.inject_with_accepted_event(
            "Hermes must visibly receive this delivery".to_string(),
            Some(StreamEvent {
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "accepted input"}),
            }),
        ),
    )
    .await
    .expect("Hermes observed delivery must settle after rendered output goes quiet")
    .expect("rendered Hermes output is recipient-side delivery evidence");

    assert_eq!(
        reply_text(engine.take_updates()),
        "hermes-rendered-reply",
        "the rendered reply must remain available to the stream relay"
    );

    std::env::remove_var("NEXUS_ACP_TURN_TIMEOUT_SECS");
    std::env::remove_var("NEXUS_ACP_QUIESCENCE_MS");
}

/// Hermes 0.17 returns `EndTurn` immediately when a busy session puts an incoming prompt in its
/// private `queued_prompts` list. That response is not delivery: a daemon restart can kill the
/// Hermes process and lose the queued prompt before the model sees it. Nexus must keep the turn
/// unsettled until Hermes emits the exact queued prompt as a `UserMessageChunk` and subsequent
/// model output proves that promoted turn ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hermes_busy_queue_ack_waits_for_prompt_promotion_before_delivery() {
    std::env::set_var("NEXUS_ACP_QUIESCENCE_MS", "100");

    let engine = AcpEngine::for_harness(HarnessId::new("hermes").unwrap());
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![(
            "FAKE_ACP_HERMES_QUEUE_PROMOTE_MS".to_string(),
            "400".to_string(),
        )],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let prompt = "delivery must survive until model context".to_string();
    let mut delivery = Box::pin(engine.inject_with_accepted_event(
        prompt,
        Some(StreamEvent {
            kind: AgentUpdateKind::UserInput,
            data: json!({"text": "accepted input"}),
        }),
    ));

    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(150), &mut delivery)
            .await
            .is_err(),
        "Hermes's immediate private-queue EndTurn must not settle observed delivery"
    );
    tokio::time::timeout(std::time::Duration::from_secs(3), &mut delivery)
        .await
        .expect("promoted Hermes turn must finish within the test bound")
        .expect("exact prompt promotion plus model output is delivery evidence");

    let reply = reply_text(engine.take_updates());
    assert!(
        reply.contains("promoted Hermes reply"),
        "the causally promoted model reply must remain in the relay buffer: {reply:?}"
    );

    std::env::remove_var("NEXUS_ACP_QUIESCENCE_MS");
}

/// A resumed Hermes ACP session may replay historical `session/update` rows after `session/load`
/// has already returned. Those rows belong to the old turn and must not count as recipient-side
/// evidence for the first new prompt. Otherwise Nexus can settle a durable delivery even though
/// that prompt never appeared in the target harness context.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hermes_resume_replay_cannot_settle_the_next_observed_prompt() {
    std::env::set_var("NEXUS_ACP_LOAD_REPLAY_SETTLE_MS", "100");

    let engine = AcpEngine::for_harness(HarnessId::new("hermes").unwrap());
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            (
                "FAKE_ACP_LOAD_REPLAY_BODY".to_string(),
                "historical Hermes reply".to_string(),
            ),
            (
                "FAKE_ACP_LOAD_REPLAY_DELAY_MS".to_string(),
                "25".to_string(),
            ),
            ("FAKE_ACP_PROMPT_DELAY_MS".to_string(), "100".to_string()),
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            ("FAKE_ACP_REPLY_BODY".to_string(), String::new()),
        ],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .load_session("resumed-hermes", None, &LaunchCtx::default())
        .await
        .expect("session/load");

    let error = engine
        .inject_with_accepted_event(
            "new delivery with no model response".to_string(),
            Some(StreamEvent {
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "accepted input"}),
            }),
        )
        .await
        .expect_err("historical replay must not prove delivery of the new prompt");
    assert!(
        matches!(error, AdapterInjectError::OperatorAction(_)),
        "a fresh Hermes prompt with no fresh model event must fail closed, got {error:?}"
    );

    std::env::remove_var("NEXUS_ACP_LOAD_REPLAY_SETTLE_MS");
}

/// The other liveness guard: a turn that produces **no content at all** and never signals turn-end
/// (no chunks, no prompt response) must NOT be mistaken for a (quiescent) completed turn — there is
/// nothing to complete. It must hit the hard ceiling and error, so the per-agent loop re-parks
/// instead of wedging forever. (Quiescence only ever fires *after* content streams.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_inject_errors_on_silent_turn_with_no_content_and_no_turn_end() {
    std::env::set_var("NEXUS_ACP_TURN_TIMEOUT_SECS", "2");
    std::env::set_var("NEXUS_ACP_QUIESCENCE_MS", "400");

    let engine = AcpEngine::new();
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        // Empty reply body AND no turn-end → the turn streams nothing and never ends.
        env: vec![
            ("FAKE_ACP_NO_TURN_END".to_string(), "1".to_string()),
            ("FAKE_ACP_REPLY".to_string(), "bare".to_string()),
            ("FAKE_ACP_REPLY_BODY".to_string(), String::new()),
        ],
    };
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        engine.inject("silence".to_string()),
    )
    .await
    .expect("inject must RETURN (hard ceiling), not hang forever on a fully silent turn");

    let err =
        result.expect_err("a turn with neither content nor a turn-end must error at the ceiling");
    assert!(
        matches!(
            err,
            AdapterInjectError::CompletionTimeout { ref origin }
                if origin == "other.acp.turn_completion"
        ),
        "a missing terminal boundary must remain a typed completion timeout; got {err:?}"
    );

    std::env::remove_var("NEXUS_ACP_TURN_TIMEOUT_SECS");
    std::env::remove_var("NEXUS_ACP_QUIESCENCE_MS");
}

/// `Arc<dyn Adapter>` object-safety + concurrent reuse: the engine is `Send + Sync` and can be
/// shared as the trait object the registry hands out.
#[tokio::test]
async fn adapter_is_object_safe_and_shareable() {
    let adapter: Arc<dyn Adapter> = Arc::new(OpenCodeAdapter::with_command(fake_command()));
    adapter.open_session().await.expect("open via trait object");
    adapter
        .inject("hi".to_string())
        .await
        .expect("inject via trait object");
    let events = adapter
        .stream_updates()
        .await
        .expect("stream via trait object");
    // The full stream is relayed (thinking + reply chunks + plan); the reply itself is the two
    // Text chunks the fake echoes.
    assert_eq!(
        reply_chunks(events),
        vec!["echo: ".to_string(), "hi".to_string()]
    );
}

/// `AcpEngine::kill()` terminates a real spawned child process group.
///
/// This test exercises the FULL kill path including the race that was the original bug:
/// `run_connection` calls `child_arc.take()` as soon as it starts, so after initialization
/// completes the Arc holds `None`. The old `kill()` only inspected the Arc and therefore was
/// a no-op for any running agent. The fix adds a oneshot kill-signal channel; `run_connection`
/// selects on it and terminates the child process group. This test verifies that after a complete
/// `spawn_and_initialize` (where `run_connection` has ownership of the child), `engine.kill()`
/// actually terminates the OS process and the extra descendant the fake harness spawned.
///
/// Verification: `/proc/<pid>` disappears and the process group is empty (Linux).
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_kill_escalates_after_wrapper_exit_to_terminate_stubborn_descendant() {
    let engine = AcpEngine::new();
    let mut command = fake_command();
    command
        .env
        .push(("FAKE_ACP_SPAWN_CHILD".to_string(), "1".to_string()));
    command
        .env
        .push(("FAKE_ACP_CHILD_IGNORE_TERM".to_string(), "1".to_string()));
    engine
        .spawn_and_initialize(&command)
        .await
        .expect("spawn + ACP initialize against the fake harness");
    assert!(engine.is_connected().await);

    // The PID was recorded at spawn time — even after run_connection takes the child out of
    // the Arc, the PID stays available here so we can verify process death.
    let pid = engine
        .spawned_pid()
        .expect("PID must be recorded after a successful spawn");

    // Assert the process IS alive before the kill (sanity check).
    assert!(
        std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "process {pid} must be alive before kill()"
    );
    assert_eq!(
        process_group_of(pid),
        Some(pid),
        "ACP harness must be process-group leader"
    );
    let members_before = process_group_members(pid);
    assert!(
        members_before.len() >= 2,
        "fake harness must have spawned a descendant in process group {pid}, members: {members_before:?}"
    );

    // Call kill() — this fires the oneshot signal to run_connection, which terminates the whole
    // process group. The real fix: this now reaches descendants that direct-child kill leaked.
    engine.kill().await;

    // Give the kernel time to deliver the group signal, reap the zombie, and remove /proc/<pid>.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if !std::path::Path::new(&format!("/proc/{pid}")).exists()
            && process_group_members(pid).is_empty()
        {
            break;
        }
        if std::time::Instant::now() >= deadline {
            panic!(
                "process group {pid} still has members {:?} after engine.kill()",
                process_group_members(pid)
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // Idempotency: calling kill() again must be a no-op (signal already consumed).
    engine.kill().await; // must not panic
}

/// `AcpEngine::kill()` is a no-op on an engine that was never spawned.
#[tokio::test]
async fn engine_kill_noop_when_not_spawned() {
    let engine = AcpEngine::new();
    engine.kill().await; // must not panic
    engine.kill().await; // idempotent, still must not panic
}

/// A real adapter forwards to the engine's kill — smoke test that the trait object
/// dispatch path compiles and runs without panic.
#[tokio::test]
async fn adapter_kill_dispatches_to_engine() {
    let adapter = OpenCodeAdapter::with_command(fake_command());
    adapter.open_session().await.expect("open_session");
    // Kill the spawned process via the Adapter trait.
    adapter.kill().await; // must not panic
                          // Calling kill() a second time must also be a no-op.
    adapter.kill().await;
}

/// M12c: When a headless ACP launch fails or times out during initialize (or the launch future is
/// cancelled/timed out by daemon IPC) OR fails during `session/new`, the spawned child AND its
/// process-group descendants (e.g. MCP child) must be terminated and reaped with zero survivors.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn m12c_failed_headless_launch_kills_and_reaps_child_and_process_group_on_timeout_and_cancel()
{
    let dir = std::env::temp_dir().join(format!(
        "nexus-m12c-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let child_pid_file = dir.join("child.pid");

    // (1) Simulated IPC timeout / future cancellation during ACP initialize while child has a
    //     background descendant (`sleep 30 &`, standing in for an MCP child).
    let hang_cmd = HarnessCommand {
        program: "sh".to_string(),
        args: vec![
            "-c".to_string(),
            format!(
                "sleep 30 &\necho $! > \"{}\"\nwait\n",
                child_pid_file.display()
            ),
        ],
        cwd: None,
        env: vec![],
    };
    let engine = AcpEngine::new();
    let timed_out = tokio::time::timeout(
        std::time::Duration::from_millis(350),
        engine.spawn_and_initialize(&hang_cmd),
    )
    .await;
    assert!(timed_out.is_err(), "silent dummy harness must time out");

    let leader_pid = engine
        .spawned_pid()
        .expect("engine must record spawned leader pid before timeout");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let members = process_group_members(leader_pid);
        if !std::path::Path::new(&format!("/proc/{leader_pid}")).exists() && members.is_empty() {
            break;
        }
        if std::time::Instant::now() >= deadline {
            // Clean up any leaked processes so the test doesn't leave orphans even on failure.
            engine.kill().await;
            panic!(
                "M12c leak: process group {leader_pid} still alive after cancelled headless launch: members={members:?}"
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // (2) Explicit ACP init timeout error path must synchronously terminate & reap the process
    //     group BEFORE returning `Err`.
    let timed_engine = AcpEngine::new().with_init_timeout(std::time::Duration::from_millis(250));
    let err = timed_engine
        .spawn_and_initialize(&hang_cmd)
        .await
        .expect_err("silent dummy harness must fail with init timeout");
    assert!(
        err.to_string().contains("ACP initialize timed out"),
        "expected init timeout error, got: {err}"
    );
    let timed_pid = timed_engine
        .spawned_pid()
        .expect("timed engine must record spawned pid");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let members = process_group_members(timed_pid);
        if !std::path::Path::new(&format!("/proc/{timed_pid}")).exists() && members.is_empty() {
            break;
        }
        if std::time::Instant::now() >= deadline {
            timed_engine.kill().await;
            panic!(
                "M12c leak: process group {timed_pid} still alive after init timeout error: members={members:?}"
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// R1: Dropping `spawn_and_initialize` BEFORE the spawned `run_connection` actor ever polls must
/// NOT steal `Child` ownership away from process-group termination and reaping.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "current_thread")]
async fn r1_cancel_before_actor_first_poll_still_kills_and_reaps_entire_process_group() {
    use std::future::Future;
    use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

    fn noop_waker() -> Waker {
        unsafe fn clone(_: *const ()) -> RawWaker {
            RawWaker::new(std::ptr::null(), &VTABLE)
        }
        unsafe fn wake(_: *const ()) {}
        unsafe fn wake_by_ref(_: *const ()) {}
        unsafe fn drop_waker(_: *const ()) {}
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    let dir = std::env::temp_dir().join(format!(
        "nexus-r1-cancel-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let child_pid_file = dir.join("descendant.pid");

    let hang_cmd = HarnessCommand {
        program: "sh".to_string(),
        args: vec![
            "-c".to_string(),
            format!(
                "sleep 30 &\necho $! > \"{}\"\nwait\n",
                child_pid_file.display()
            ),
        ],
        cwd: None,
        env: vec![],
    };

    let engine = AcpEngine::new();
    let mut fut = Box::pin(engine.spawn_and_initialize(&hang_cmd));

    // Poll ONCE without yielding to the current-thread scheduler so `tokio::spawn(run_connection)`
    // is queued but has NOT executed its first poll yet.
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(
        matches!(fut.as_mut().poll(&mut cx), Poll::Pending),
        "silent child must return Pending on first poll"
    );

    // Block synchronously (WITHOUT polling the Tokio runtime!) until `sh` has forked `sleep 30`
    // and recorded its PID.
    let fork_deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while !child_pid_file.exists() {
        assert!(
            std::time::Instant::now() < fork_deadline,
            "timed out waiting for dummy sh to fork sleeping descendant"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let descendant_pid: u32 = std::fs::read_to_string(&child_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let leader_pid = engine
        .spawned_pid()
        .expect("engine must have recorded leader pid");
    assert!(
        process_group_members(leader_pid).contains(&descendant_pid),
        "descendant {descendant_pid} must be alive in leader process group {leader_pid} before cancel"
    );

    // Cancel `spawn_and_initialize` BEFORE `run_connection` has ever polled.
    drop(fut);

    // Now drive the Tokio runtime so `run_connection` polls and executes group teardown + reap.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let members = process_group_members(leader_pid);
        if !std::path::Path::new(&format!("/proc/{leader_pid}")).exists()
            && is_descendant_terminated_and_not_owned_zombie(descendant_pid)
            && members.is_empty()
        {
            break;
        }
        if std::time::Instant::now() >= deadline {
            unsafe {
                libc::kill(-(leader_pid as i32), libc::SIGKILL);
            }
            panic!(
                "R1 leak: dropping spawn_and_initialize before actor first poll left process group {leader_pid} alive: members={members:?}, descendant={descendant_pid}"
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(target_os = "linux")]
fn zombie_children_of_self() -> Vec<u32> {
    let my_pid = std::process::id();
    let mut zombies = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return zombies;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if let Some((state, ppid, _)) = proc_stat_state_ppid_pgrp(pid) {
            if ppid == my_pid && state == 'Z' {
                zombies.push(pid);
            }
        }
    }
    zombies.sort_unstable();
    zombies
}

/// T-142: `AcpEngine::spawn_and_initialize` must NOT set `PR_SET_CHILD_SUBREAPER` on the
/// supervising daemon process. Enabling subreaper process-wide without a global `waitpid(-1)`
/// loop traps every orphaned grandchild across the daemon subtree as a permanent zombie.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn t142_acp_spawn_does_not_enable_child_subreaper() {
    let engine = AcpEngine::new();
    engine
        .spawn_and_initialize(&fake_command())
        .await
        .expect("spawn + ACP initialize against the fake harness");

    let mut flag: libc::c_int = -1;
    // SAFETY: PR_GET_CHILD_SUBREAPER writes a single c_int into `flag`.
    let rc = unsafe {
        libc::prctl(
            libc::PR_GET_CHILD_SUBREAPER,
            &mut flag as *mut libc::c_int,
            0,
            0,
            0,
        )
    };
    engine.kill().await;

    assert_eq!(rc, 0, "prctl(PR_GET_CHILD_SUBREAPER) must succeed");
    assert_eq!(
        flag, 0,
        "AcpEngine::spawn_and_initialize must not enable PR_SET_CHILD_SUBREAPER on the daemon process"
    );
}

/// T-142: After `AcpEngine::spawn_and_initialize`, an orphaned grandchild spawned by an unrelated
/// short-lived subprocess must reparent to init/systemd instead of becoming an unreaped zombie
/// owned by our daemon process.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn t142_acp_spawn_does_not_trap_orphaned_grandchildren_as_zombies() {
    let engine = AcpEngine::new();
    engine
        .spawn_and_initialize(&fake_command())
        .await
        .expect("spawn + ACP initialize against the fake harness");

    let dir = std::env::temp_dir().join(format!(
        "nexus-t142-orphan-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let orphan_pid_file = dir.join("orphan.pid");

    let status = std::process::Command::new("sh")
        .args([
            "-c",
            &format!(
                "sh -c 'echo $$ > \"{}\"; sleep 0.05' &",
                orphan_pid_file.display()
            ),
        ])
        .status()
        .expect("spawn orphan-creating wrapper");
    assert!(status.success(), "wrapper must exit cleanly");

    // Wait for the orphaned grandchild to write its PID and exit.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let orphan_pid: Option<u32> = std::fs::read_to_string(&orphan_pid_file)
        .ok()
        .and_then(|s| s.trim().parse().ok());

    engine.kill().await;

    // Allow any transient sibling-test direct child to finish wait(), while an unreaped
    // subreaped zombie stays pinned to our PID indefinitely.
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
    let mut zombies = zombie_children_of_self();
    while !zombies.is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        zombies = zombie_children_of_self();
    }

    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        zombies.is_empty(),
        "daemon process must not accumulate unreaped zombie children (orphan_pid={orphan_pid:?}, zombies={zombies:?})"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn acp_engine_is_alive_tracks_session_lifecycle_and_disconnect() {
    let engine = AcpEngine::new();
    assert!(
        !engine.is_alive(),
        "fresh unconnected engine must not report alive"
    );

    engine
        .spawn_and_initialize(&fake_command())
        .await
        .expect("spawn + initialize");
    assert!(
        !engine.is_alive(),
        "initialize-only engine without an opened ACP session must not report alive"
    );

    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");
    assert!(
        engine.is_alive(),
        "engine must report alive after session/new"
    );

    engine.kill().await;
    assert!(
        !engine.is_alive(),
        "engine must report not alive after kill()"
    );

    let load_engine = AcpEngine::new();
    load_engine
        .spawn_and_initialize(&fake_command())
        .await
        .expect("spawn + initialize for load_session");
    assert!(
        !load_engine.is_alive(),
        "initialize-only engine before load_session must not report alive"
    );
    load_engine
        .load_session("k-load-lifecycle", None, &LaunchCtx::default())
        .await
        .expect("session/load");
    assert!(
        load_engine.is_alive(),
        "engine must report alive after session/load"
    );

    let pid = load_engine.spawned_pid().expect("spawned child pid");
    // Simulate unexpected child self-exit / EOF without calling engine.kill().
    unsafe {
        libc::kill(pid as i32, libc::SIGKILL);
    }
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while load_engine.is_alive() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child exit/EOF must flip is_alive() to false");
    assert!(!load_engine.is_alive());
}

struct MissingSessionTestStubIdentity;

#[async_trait::async_trait]
impl nexus_contracts::IdentityPort for MissingSessionTestStubIdentity {
    async fn register(
        &self,
        _r: nexus_contracts::RegisterRequest,
    ) -> Result<nexus_contracts::RegisterResponse, nexus_contracts::ContractError> {
        unimplemented!()
    }
    async fn whoami(
        &self,
        _c: &nexus_contracts::Caller,
    ) -> Result<nexus_contracts::Whoami, nexus_contracts::ContractError> {
        unimplemented!()
    }
    async fn resolve(
        &self,
        _p: &str,
        name: &str,
    ) -> Result<nexus_contracts::Caller, nexus_contracts::ContractError> {
        Err(nexus_contracts::ContractError {
            code: nexus_contracts::codes::NOT_FOUND,
            message: name.into(),
        })
    }
    async fn members(
        &self,
        _c: &nexus_contracts::Caller,
        _r: nexus_contracts::MemberListRequest,
    ) -> Result<nexus_contracts::MemberListResponse, nexus_contracts::ContractError> {
        unimplemented!()
    }
    async fn status(
        &self,
        _c: &nexus_contracts::Caller,
        _r: nexus_contracts::StatusRequest,
    ) -> Result<nexus_contracts::StatusResponse, nexus_contracts::ContractError> {
        unimplemented!()
    }
    async fn heartbeat(
        &self,
        _c: &nexus_contracts::Caller,
    ) -> Result<nexus_contracts::HeartbeatResponse, nexus_contracts::ContractError> {
        unimplemented!()
    }
    async fn assign_project(
        &self,
        _n: &str,
        _t: &str,
    ) -> Result<nexus_contracts::AssignProjectResponse, nexus_contracts::ContractError> {
        unimplemented!()
    }
}

#[derive(Default)]
struct MissingSessionTestSink {
    events: std::sync::Mutex<Vec<nexus_contracts::WsEvent>>,
}

#[async_trait::async_trait]
impl nexus_contracts::EventSink for MissingSessionTestSink {
    async fn emit(&self, event: nexus_contracts::WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

struct MissingSessionTestFenceGuard;

impl nexus_contracts::ports::PromptEntryFenceGuard for MissingSessionTestFenceGuard {
    fn try_enter(&self) -> bool {
        true
    }
}

struct MissingSessionTestFence;

#[async_trait::async_trait]
impl nexus_contracts::ports::PromptAcceptanceFence for MissingSessionTestFence {
    async fn acquire_before_shutdown(&self) -> nexus_contracts::ports::PromptFenceDecision {
        nexus_contracts::ports::PromptFenceDecision::Armed(Box::new(MissingSessionTestFenceGuard))
    }
    fn notify_turn_released(&self) {}
}

#[tokio::test]
async fn acp_engine_marks_session_dead_on_resource_not_found_without_affecting_transient_errors() {
    use nexus_agent::adapter::spawn_spec::SpawnSpecAdapter;
    use nexus_agent::registry::AdapterRegistry;
    use nexus_agent::service::Agent;
    use nexus_contracts::ports::{PromptAcceptanceOutcome, PromptTransportReceipt};
    use nexus_contracts::AgentTurnExecutionPort;

    // 1. Transient prompt error in inject_turn must NOT invalidate is_alive().
    let mut transient_cmd = fake_command();
    transient_cmd.env.push((
        "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
        "temporary upstream rate limit".into(),
    ));
    let transient_engine = AcpEngine::new();
    transient_engine
        .spawn_and_initialize(&transient_cmd)
        .await
        .unwrap();
    transient_engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    assert!(transient_engine.is_alive());
    transient_engine
        .inject("transient".into())
        .await
        .unwrap_err();
    assert!(
        transient_engine.is_alive(),
        "unrelated transient prompt error must keep session alive"
    );
    transient_engine.kill().await;

    // 2. Exact-session -32002 Resource not found in inject_turn must invalidate is_alive() while
    //    the child process stays connected.
    let mut missing_cmd = fake_command();
    missing_cmd.env.extend([
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({"sessionId": "K-inject"}).to_string(),
        ),
        ("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32002".into()),
        (
            "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
            "Resource not found".into(),
        ),
        (
            "FAKE_ACP_PROMPT_ERROR_DATA".into(),
            json!({"sessionId": "K-inject"}).to_string(),
        ),
    ]);
    let missing_engine = AcpEngine::new();
    missing_engine
        .spawn_and_initialize(&missing_cmd)
        .await
        .unwrap();
    missing_engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    assert!(missing_engine.is_alive());
    missing_engine.inject("missing".into()).await.unwrap_err();
    assert!(
        !missing_engine.is_alive(),
        "exact-session -32002 Resource not found in inject_turn must flip is_alive() to false"
    );
    assert!(
        missing_engine.is_connected().await,
        "child process remained connected even though ACP session is missing"
    );
    missing_engine.kill().await;

    // 3. Exact-session -32603 (codex-acp data.details) in submit_prompt_for_acceptance must flip
    //    is_alive() and cause subsequent admission to fail closed.
    let mut accept_cmd = fake_command();
    accept_cmd.env.extend([
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({"sessionId": "K-accept"}).to_string(),
        ),
        ("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32603".into()),
        (
            "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
            "Internal error".into(),
        ),
        (
            "FAKE_ACP_PROMPT_ERROR_DATA".into(),
            json!({"details": "Session K-accept not found"}).to_string(),
        ),
    ]);
    let adapter = Arc::new(SpawnSpecAdapter::new(
        HarnessId::new("claude").unwrap(),
        accept_cmd,
        LaunchCtx::default(),
    ));
    adapter.open_session().await.unwrap();

    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(MissingSessionTestStubIdentity),
        Arc::new(MissingSessionTestSink::default()),
    );
    let sid = SessionId("s_accept_missing".into());
    agent.bind_session(sid.clone(), "worker", "default", adapter.clone(), false);
    assert!(adapter.is_alive());
    assert!(agent.is_live(&sid));

    let accepted_event = nexus_contracts::WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "hello",
            "clientMessageId": "cm_missing_1",
            "name": "operator",
            "kind": "local.human",
        }),
    };
    let outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "hello".into(),
            Arc::new(MissingSessionTestSink::default()),
            accepted_event.clone(),
            Arc::new(MissingSessionTestFence),
        )
        .await;
    let receipt = match outcome {
        PromptAcceptanceOutcome::Submitted(receipt) => receipt,
        other => panic!("expected Submitted, got {other:?}"),
    };
    assert!(matches!(
        receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    ));
    agent.wait_for_turn_completion(&sid).await.unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while adapter.is_alive() || agent.is_live(&sid) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("supervisor exact-session missing error must invalidate adapter/agent liveness");

    let second = agent
        .submit_prompt_for_acceptance(
            &sid,
            "second".into(),
            Arc::new(MissingSessionTestSink::default()),
            accepted_event,
            Arc::new(MissingSessionTestFence),
        )
        .await;
    assert!(
        matches!(second, PromptAcceptanceOutcome::RejectedBeforeWrite(_)),
        "subsequent submit_prompt_for_acceptance on session-lost adapter must fail closed, got {second:?}"
    );
    adapter.kill().await;
}

#[tokio::test]
async fn acp_engine_non_session_resource_not_found_and_setter_errors_preserve_session_liveness() {
    use nexus_agent::adapter::spawn_spec::SpawnSpecAdapter;
    use nexus_agent::adapter::Adapter;
    use nexus_agent::registry::AdapterRegistry;
    use nexus_agent::service::Agent;
    use nexus_contracts::ports::{PromptAcceptanceOutcome, PromptTransportReceipt};
    use nexus_contracts::AgentTurnExecutionPort;

    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();

    // 1. Non-session -32002 ResourceNotFound with data.uri (via acp_call config/mode setters AND
    //    via inject_turn) must NOT poison is_alive(), and subsequent prompt admission succeeds on
    //    the exact same session/PID.
    let uri_once_marker = dir.join("uri_prompt_error_once");
    let mut uri_cmd = fake_command();
    uri_cmd.env.extend([
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({
                "sessionId": "K-uri",
                "configOptions": [{
                    "id": "effort",
                    "name": "Effort",
                    "type": "select",
                    "currentValue": "low",
                    "options": [{"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]
                }],
                "modes": {
                    "currentModeId": "ask",
                    "availableModes": [{"id": "ask", "name": "Ask"}, {"id": "code", "name": "Code"}]
                }
            })
            .to_string(),
        ),
        ("FAKE_ACP_SETTER_ERROR_CODE".into(), "-32002".into()),
        ("FAKE_ACP_SETTER_ERROR".into(), "Resource not found".into()),
        (
            "FAKE_ACP_SETTER_ERROR_DATA".into(),
            json!({"uri": "file:///missing.txt"}).to_string(),
        ),
        ("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32002".into()),
        (
            "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
            "Resource not found".into(),
        ),
        (
            "FAKE_ACP_PROMPT_ERROR_DATA".into(),
            json!({"uri": "file:///missing.txt"}).to_string(),
        ),
        (
            "FAKE_ACP_PROMPT_ERROR_ONCE".into(),
            uri_once_marker.display().to_string(),
        ),
    ]);
    let uri_engine = AcpEngine::new();
    uri_engine.spawn_and_initialize(&uri_cmd).await.unwrap();
    uri_engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    let uri_pid = uri_engine.spawned_pid().expect("spawned pid");
    assert!(uri_engine.is_alive());

    let cfg_err = uri_engine
        .acp_call(
            "session/set_config_option",
            json!({"sessionId": "K-uri", "configId": "effort", "value": "high"}),
        )
        .await
        .unwrap_err();
    assert_eq!(cfg_err.code, -32002);
    assert!(
        uri_engine.is_alive(),
        "setter -32002 with data.uri must preserve session liveness"
    );

    let mode_err = uri_engine
        .acp_call(
            "session/set_mode",
            json!({"sessionId": "K-uri", "modeId": "code"}),
        )
        .await
        .unwrap_err();
    assert_eq!(mode_err.code, -32002);
    assert!(
        uri_engine.is_alive(),
        "mode setter -32002 with data.uri must preserve session liveness"
    );

    uri_engine
        .inject("first-prompt-hits-uri-error".into())
        .await
        .unwrap_err();
    assert!(
        uri_engine.is_alive(),
        "prompt -32002 with data.uri must preserve session liveness"
    );
    uri_engine
        .inject("second-prompt-after-uri-error".into())
        .await
        .expect("subsequent prompt on same session must succeed after data.uri error");
    assert_eq!(uri_engine.spawned_pid(), Some(uri_pid));
    let updates = uri_engine.take_updates();
    assert!(
        updates.iter().any(|ev| ev
            .data
            .get("text")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|t| t.contains("second-prompt-after-uri-error"))),
        "subsequent turn must produce output on the same engine, got {updates:?}"
    );
    uri_engine.kill().await;

    // 2. Generic -32603 "Resource not found" without session attribution in
    //    submit_prompt_for_acceptance must preserve adapter/agent liveness and allow subsequent
    //    prompt admission on the exact same session/PID.
    let generic_once_marker = dir.join("generic_prompt_error_once");
    let mut generic_cmd = fake_command();
    generic_cmd.env.extend([
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({"sessionId": "K-generic"}).to_string(),
        ),
        ("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32603".into()),
        (
            "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
            "Resource not found".into(),
        ),
        (
            "FAKE_ACP_PROMPT_ERROR_ONCE".into(),
            generic_once_marker.display().to_string(),
        ),
    ]);
    let adapter = Arc::new(SpawnSpecAdapter::new(
        HarnessId::new("claude").unwrap(),
        generic_cmd,
        LaunchCtx::default(),
    ));
    adapter.open_session().await.unwrap();
    let generic_pid = adapter
        .runtime_process_ids()
        .expect("spawned adapter pid")
        .os_pid;

    let agent = Agent::new(
        AdapterRegistry::default(),
        Arc::new(MissingSessionTestStubIdentity),
        Arc::new(MissingSessionTestSink::default()),
    );
    let sid = SessionId("s_generic_resource_not_found".into());
    agent.bind_session(sid.clone(), "worker", "default", adapter.clone(), false);

    let first_event = nexus_contracts::WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "first",
            "clientMessageId": "cm_generic_1",
            "name": "operator",
            "kind": "local.human",
        }),
    };
    let first_outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "first".into(),
            Arc::new(MissingSessionTestSink::default()),
            first_event,
            Arc::new(MissingSessionTestFence),
        )
        .await;
    let first_receipt = match first_outcome {
        PromptAcceptanceOutcome::Submitted(receipt) => receipt,
        other => panic!("expected Submitted, got {other:?}"),
    };
    assert!(matches!(
        first_receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    ));
    agent.wait_for_turn_completion(&sid).await.unwrap();

    assert!(
        adapter.is_alive(),
        "generic -32603 Resource not found without session attribution must not flip is_alive()"
    );
    assert!(agent.is_live(&sid));

    let second_sink = Arc::new(MissingSessionTestSink::default());
    let second_event = nexus_contracts::WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "second-generic-ok",
            "clientMessageId": "cm_generic_2",
            "name": "operator",
            "kind": "local.human",
        }),
    };
    let second_outcome = agent
        .submit_prompt_for_acceptance(
            &sid,
            "second-generic-ok".into(),
            second_sink.clone(),
            second_event,
            Arc::new(MissingSessionTestFence),
        )
        .await;
    let second_receipt = match second_outcome {
        PromptAcceptanceOutcome::Submitted(receipt) => receipt,
        other => panic!("expected subsequent Submitted, got {other:?}"),
    };
    assert!(matches!(
        second_receipt.wait().await,
        PromptTransportReceipt::AcceptedWritten
    ));
    agent.wait_for_turn_completion(&sid).await.unwrap();
    assert_eq!(
        adapter.runtime_process_ids().map(|p| p.os_pid),
        Some(generic_pid)
    );
    let emitted = second_sink.events.lock().unwrap().clone();
    assert!(
        emitted.iter().any(|ev| matches!(
            ev,
            nexus_contracts::WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data.get("text").and_then(serde_json::Value::as_str).is_some_and(|t| t.contains("second-generic-ok"))
        )),
        "subsequent turn must complete on the same adapter, got {emitted:?}"
    );
    adapter.kill().await;

    // 3. acp_call config setter: mismatched sessionId preserves liveness; exact sessionId flips
    //    is_alive() to false.
    let mut mismatch_cmd = fake_command();
    mismatch_cmd.env.extend([
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({
                "sessionId": "K-setter-keep",
                "configOptions": [{
                    "id": "effort",
                    "name": "Effort",
                    "type": "select",
                    "currentValue": "low",
                    "options": [{"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]
                }]
            })
            .to_string(),
        ),
        ("FAKE_ACP_SETTER_ERROR_CODE".into(), "-32002".into()),
        ("FAKE_ACP_SETTER_ERROR".into(), "Resource not found".into()),
        (
            "FAKE_ACP_SETTER_ERROR_DATA".into(),
            json!({"sessionId": "other-session"}).to_string(),
        ),
    ]);
    let mismatch_engine = AcpEngine::new();
    mismatch_engine
        .spawn_and_initialize(&mismatch_cmd)
        .await
        .unwrap();
    mismatch_engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    mismatch_engine
        .acp_call(
            "session/set_config_option",
            json!({"sessionId": "K-setter-keep", "configId": "effort", "value": "high"}),
        )
        .await
        .unwrap_err();
    assert!(
        mismatch_engine.is_alive(),
        "setter -32002 with mismatched sessionId must preserve liveness"
    );
    mismatch_engine.kill().await;

    let mut exact_setter_cmd = fake_command();
    exact_setter_cmd.env.extend([
        (
            "FAKE_ACP_RAW_NEW".into(),
            json!({
                "sessionId": "K-setter-dead",
                "configOptions": [{
                    "id": "effort",
                    "name": "Effort",
                    "type": "select",
                    "currentValue": "low",
                    "options": [{"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]
                }]
            })
            .to_string(),
        ),
        ("FAKE_ACP_SETTER_ERROR_CODE".into(), "-32002".into()),
        ("FAKE_ACP_SETTER_ERROR".into(), "Resource not found".into()),
        (
            "FAKE_ACP_SETTER_ERROR_DATA".into(),
            json!({"sessionId": "K-setter-dead"}).to_string(),
        ),
    ]);
    let exact_setter_engine = AcpEngine::new();
    exact_setter_engine
        .spawn_and_initialize(&exact_setter_cmd)
        .await
        .unwrap();
    exact_setter_engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    exact_setter_engine
        .acp_call(
            "session/set_config_option",
            json!({"sessionId": "K-setter-dead", "configId": "effort", "value": "high"}),
        )
        .await
        .unwrap_err();
    assert!(
        !exact_setter_engine.is_alive(),
        "setter -32002 attributed to active sessionId must flip is_alive() to false"
    );
    exact_setter_engine.kill().await;

    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn acp_engine_preserves_liveness_and_same_pid_on_distinct_or_contextual_session_errors() {
    use nexus_agent::adapter::spawn_spec::SpawnSpecAdapter;
    use nexus_agent::adapter::Adapter;
    use nexus_agent::registry::AdapterRegistry;
    use nexus_agent::service::Agent;
    use nexus_contracts::ports::{PromptAcceptanceOutcome, PromptTransportReceipt};
    use nexus_contracts::AgentTurnExecutionPort;

    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();

    let cases: [(&str, &str, &str, &str, Option<String>); 4] = [
        (
            "case_distinct",
            "Sess-K1",
            "-32603",
            "Internal error",
            Some(json!({"details": "Session sess-k1 not found"}).to_string()),
        ),
        (
            "punct_suffix",
            "K-1",
            "-32002",
            "Session not found: K-1.other",
            None,
        ),
        (
            "contextual_mention",
            "K-1",
            "-32002",
            "Session not found: K-2 (context K-1)",
            None,
        ),
        (
            "trimmed_distinct",
            " Sess-K1 ",
            "-32002",
            "Resource not found",
            Some(json!({"sessionId": "Sess-K1"}).to_string()),
        ),
    ];

    for (case_id, native_session_id, err_code, err_message, err_data) in cases {
        let once_marker = dir.join(format!("{case_id}_prompt_error_once"));
        let mut cmd = fake_command();
        cmd.env.extend([
            (
                "FAKE_ACP_RAW_NEW".into(),
                json!({"sessionId": native_session_id}).to_string(),
            ),
            ("FAKE_ACP_PROMPT_ERROR_CODE".into(), err_code.into()),
            ("FAKE_ACP_PROMPT_ERROR_MESSAGE".into(), err_message.into()),
            (
                "FAKE_ACP_PROMPT_ERROR_ONCE".into(),
                once_marker.display().to_string(),
            ),
        ]);
        if let Some(data) = err_data {
            cmd.env.push(("FAKE_ACP_PROMPT_ERROR_DATA".into(), data));
        }

        let adapter = Arc::new(SpawnSpecAdapter::new(
            HarnessId::new("claude").unwrap(),
            cmd,
            LaunchCtx::default(),
        ));
        adapter.open_session().await.unwrap();
        let initial_pid = adapter
            .runtime_process_ids()
            .expect("spawned adapter pid")
            .os_pid;

        let agent = Agent::new(
            AdapterRegistry::default(),
            Arc::new(MissingSessionTestStubIdentity),
            Arc::new(MissingSessionTestSink::default()),
        );
        let sid = SessionId(format!("s_preserve_{case_id}"));
        agent.bind_session(sid.clone(), "worker", "default", adapter.clone(), false);

        let first_event = nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": "first",
                "clientMessageId": format!("cm_{case_id}_1"),
                "name": "operator",
                "kind": "local.human",
            }),
        };
        let first_outcome = agent
            .submit_prompt_for_acceptance(
                &sid,
                "first".into(),
                Arc::new(MissingSessionTestSink::default()),
                first_event,
                Arc::new(MissingSessionTestFence),
            )
            .await;
        let first_receipt = match first_outcome {
            PromptAcceptanceOutcome::Submitted(receipt) => receipt,
            other => panic!("{case_id}: expected Submitted, got {other:?}"),
        };
        assert!(matches!(
            first_receipt.wait().await,
            PromptTransportReceipt::AcceptedWritten
        ));
        agent.wait_for_turn_completion(&sid).await.unwrap();

        assert!(
            adapter.is_alive(),
            "{case_id}: distinct/contextual session error must preserve adapter liveness"
        );
        assert!(
            agent.is_live(&sid),
            "{case_id}: distinct/contextual session error must preserve agent liveness"
        );
        assert_eq!(
            adapter.runtime_process_ids().map(|p| p.os_pid),
            Some(initial_pid),
            "{case_id}: child process PID must remain unchanged"
        );

        let second_sink = Arc::new(MissingSessionTestSink::default());
        let second_text = format!("second-{case_id}-ok");
        let second_event = nexus_contracts::WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": second_text,
                "clientMessageId": format!("cm_{case_id}_2"),
                "name": "operator",
                "kind": "local.human",
            }),
        };
        let second_outcome = agent
            .submit_prompt_for_acceptance(
                &sid,
                second_text.clone(),
                second_sink.clone(),
                second_event,
                Arc::new(MissingSessionTestFence),
            )
            .await;
        let second_receipt = match second_outcome {
            PromptAcceptanceOutcome::Submitted(receipt) => receipt,
            other => panic!("{case_id}: expected subsequent Submitted, got {other:?}"),
        };
        assert!(matches!(
            second_receipt.wait().await,
            PromptTransportReceipt::AcceptedWritten
        ));
        agent.wait_for_turn_completion(&sid).await.unwrap();
        assert_eq!(
            adapter.runtime_process_ids().map(|p| p.os_pid),
            Some(initial_pid),
            "{case_id}: subsequent prompt must run on the exact same PID"
        );
        let emitted = second_sink.events.lock().unwrap().clone();
        assert!(
            emitted.iter().any(|ev| matches!(
                ev,
                nexus_contracts::WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::Text,
                    data,
                    ..
                } if data.get("text").and_then(serde_json::Value::as_str).is_some_and(|t| t.contains(&second_text))
            )),
            "{case_id}: subsequent turn must complete on the same adapter, got {emitted:?}"
        );
        adapter.kill().await;
    }

    let _ = std::fs::remove_dir_all(dir);
}
