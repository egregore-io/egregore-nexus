//! Actual disposable raw-peer evidence; never invokes authentication or a provider.
use std::time::Duration;

use nexus_agent::adapter::engine::{
    AcpEngine, AcpNativeAuthPolicy, HarnessCommand, LaunchCtx, NativeBootstrapState,
};
use nexus_contracts::acp_ports::AcpSessionTarget;

const AUTH: &str = r#"{"code":-3.2e4,"message":"authentication required","data":{"exact":9007199254740993,"exponent":1e0,"$serde_json::private::Number":"ordinary"}}"#;

fn selected() -> AcpEngine {
    AcpEngine::new().with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods)
}

async fn spawn(engine: &AcpEngine, env: &[(&str, &str)]) {
    let mut command = HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
        cwd: Some("/tmp".into()),
        env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
        ..Default::default()
    };
    command
        .env
        .extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    engine.spawn_and_initialize(&command).await.unwrap();
}

async fn absent(engine: &AcpEngine) {
    assert!(matches!(
        engine.native_bootstrap_state().await,
        NativeBootstrapState::NotAwaitingAuthentication
    ));
}

async fn wait_file(path: &std::path::Path) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn original_native_auth_error_preserves_exact_raw_evidence_without_inventing_a_root() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let witness = dir.join("original");
    let engine = selected();
    spawn(
        &engine,
        &[
            ("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH),
            (
                "FAKE_ACP_PROTOCOL_CREATION_WITNESS",
                witness.to_str().unwrap(),
            ),
        ],
    )
    .await;
    absent(&engine).await;
    let ctx = LaunchCtx {
        session_meta: Some(
            serde_json::json!({"private_bootstrap":"do-not-debug"})
                .as_object()
                .unwrap()
                .clone(),
        ),
        ..Default::default()
    };
    let error = engine.new_session(Some("/tmp"), &ctx).await.unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("adapter error: session/new failed:")
            || error.to_string().contains("session/new failed:")
    );
    let state = engine.native_bootstrap_state().await;
    let NativeBootstrapState::AwaitingAuthentication(evidence) = &state else {
        panic!("actual original native auth error must establish connection-only evidence");
    };
    assert!(evidence.native_error().raw_json().contains("-3.2e4"));
    assert!(evidence
        .native_error()
        .raw_json()
        .contains("9007199254740993"));
    assert!(evidence.native_error().raw_json().contains("1e0"));
    let original: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&witness).unwrap()).unwrap();
    assert_eq!(original["count"], 1, "no implicit replay/creation");
    assert_eq!(original["request"]["method"], "session/new");
    assert_eq!(evidence.native_error().id(), original["request"].get("id"));
    assert_eq!(
        evidence
            .native_error()
            .id()
            .unwrap()
            .as_str()
            .unwrap()
            .len(),
        36,
        "actual SDK UUID, not the preview ID"
    );
    assert_ne!(
        evidence.native_error().id().unwrap(),
        "00000000-0000-0000-0000-000000000000"
    );
    assert_eq!(
        evidence.native_error().value()["error"]["data"]["$serde_json::private::Number"],
        "ordinary"
    );
    assert!(!format!("{state:?}").contains("do-not-debug"));
    assert!(!format!("{state:?}").contains("authentication required"));
    assert!(engine.acp_session_id().await.is_none());
    assert!(engine
        .attach_acp(&AcpSessionTarget {
            agent_id: "a".into(),
            runtime_id: "r".into(),
            session_id: "s".into(),
            conversation_id: Some("primary".into())
        })
        .await
        .is_err());
    engine.kill().await;
    absent(&engine).await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn default_deny_and_non_auth_native_failures_keep_existing_errors_without_evidence() {
    for (engine, raw) in [
        (AcpEngine::new(), AUTH),
        (
            selected(),
            r#"{"code":-32603,"message":"authentication required"}"#,
        ),
    ] {
        spawn(&engine, &[("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", raw)]).await;
        assert!(engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap_err()
            .to_string()
            .contains("session/new failed:"));
        absent(&engine).await;
        engine.kill().await;
    }
}

#[tokio::test]
async fn successful_new_secondary_new_and_load_then_new_cannot_establish_initial_auth_evidence() {
    let engine = selected();
    spawn(&engine, &[("FAKE_ACP_PROTOCOL_CREATION_ERROR", "1")]).await;
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .is_err());
    absent(&engine).await;
    engine.kill().await;

    for failed_load in [false, true] {
        let engine = selected();
        let mut env = vec![("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH)];
        if failed_load {
            env.push(("FAKE_ACP_PROTOCOL_LOAD_ERROR", AUTH));
        }
        spawn(&engine, &env).await;
        assert_eq!(
            engine
                .load_session("existing", None, &LaunchCtx::default())
                .await
                .is_err(),
            failed_load
        );
        assert!(engine
            .new_session(None, &LaunchCtx::default())
            .await
            .is_err());
        absent(&engine).await;
        engine.kill().await;
    }
}

#[tokio::test]
async fn cancelled_original_new_cannot_be_rearmed_by_late_auth_error() {
    for cancel_after_reply in [false, true] {
        let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
        std::fs::create_dir_all(&dir).unwrap();
        let gate = dir.join("gate");
        let replied = dir.join("replied");
        let engine = selected();
        spawn(
            &engine,
            &[
                ("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH),
                ("FAKE_ACP_PROTOCOL_INITIAL_NEW_GATE", gate.to_str().unwrap()),
                (
                    "FAKE_ACP_PROTOCOL_INITIAL_NEW_REPLIED",
                    replied.to_str().unwrap(),
                ),
            ],
        )
        .await;
        let ctx = LaunchCtx::default();
        let mut open = Box::pin(engine.new_session(None, &ctx));
        tokio::select! { result = &mut open => panic!("unexpected completion: {result:?}"), () = wait_file(&gate) => {} }
        if cancel_after_reply {
            std::fs::write(gate.with_extension("release"), b"release").unwrap();
            wait_file(&replied).await;
            // The engine waiter is intentionally NOT polled after emission. Even a
            // completed SDK oneshot/raw candidate cannot confirm on its behalf.
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        drop(open);
        absent(&engine).await;
        std::fs::write(gate.with_extension("release"), b"release").unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        absent(&engine).await;
        engine.kill().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn local_admission_failure_consumes_original_opportunity_before_any_wire_effect() {
    let limits = nexus_agent::adapter::engine::AcpBridgeLimits {
        public_frame_bytes: 128,
        public_queued_bytes: 512,
        native_frame_bytes: 4096,
        native_buffer_bytes: 16384,
        ..Default::default()
    };
    let engine = selected().with_bridge_limits(limits).unwrap();
    spawn(&engine, &[("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH)]).await;
    let ctx = LaunchCtx {
        session_meta: Some(
            serde_json::json!({"large":"x".repeat(5000)})
                .as_object()
                .unwrap()
                .clone(),
        ),
        ..Default::default()
    };
    assert!(engine
        .new_session(None, &ctx)
        .await
        .unwrap_err()
        .to_string()
        .contains("admission refused"));
    absent(&engine).await;
    // This is the peer's first observed new, but NOT the original engine attempt.
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap_err()
        .to_string()
        .contains("authentication required"));
    absent(&engine).await;
    engine.kill().await;
}

#[tokio::test]
async fn timeout_foreign_id_malformed_and_eof_never_establish_auth_evidence() {
    for env in [
        vec![
            ("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH),
            ("FAKE_ACP_PROTOCOL_INITIAL_NEW_FOREIGN_ID", "1"),
        ],
        vec![(
            "FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR",
            r#"{"code":-32000,"message":"x","code":-32000}"#,
        )],
        vec![("FAKE_ACP_PROTOCOL_EOF", "new")],
    ] {
        let engine = selected().with_session_open_timeout(Duration::from_millis(100));
        spawn(&engine, &env).await;
        assert!(engine
            .new_session(None, &LaunchCtx::default())
            .await
            .is_err());
        absent(&engine).await;
        engine.kill().await;
    }
}

#[tokio::test]
async fn retained_evidence_clones_hold_the_single_slot_across_engine_generations() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();
    let gate = dir.join("secondary-gate");
    let env = [
        ("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH),
        ("FAKE_ACP_PROTOCOL_CREATION_GATE", gate.to_str().unwrap()),
    ];
    let engine = selected().with_session_open_timeout(Duration::from_millis(100));
    spawn(&engine, &env).await;
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .is_err());
    let NativeBootstrapState::AwaitingAuthentication(held) = engine.native_bootstrap_state().await
    else {
        panic!("evidence");
    };
    let clone = held.clone();
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap_err()
        .to_string()
        .contains("timed out"));
    for _ in 0..2 {
        spawn(&engine, &env).await;
        assert!(engine
            .new_session(None, &LaunchCtx::default())
            .await
            .is_err());
        absent(&engine).await;
        assert!(engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap_err()
            .to_string()
            .contains("timed out"));
    }
    drop(held);
    spawn(&engine, &env).await;
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .is_err());
    absent(&engine).await;
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap_err()
        .to_string()
        .contains("timed out"));
    drop(clone);
    spawn(&engine, &[("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH)]).await;
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .is_err());
    assert!(matches!(
        engine.native_bootstrap_state().await,
        NativeBootstrapState::AwaitingAuthentication(_)
    ));
    engine.kill().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn policy_builder_reuse_cannot_upgrade_the_exact_already_spawned_connection() {
    let engine = AcpEngine::new();
    spawn(
        &engine,
        &[
            ("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH),
            ("FAKE_ACP_PROTOCOL_CREATION_ERROR", "1"),
        ],
    )
    .await;
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .is_err());
    let engine = engine.with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods);
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .is_err());
    absent(&engine).await;
    engine.kill().await;

    let engine = AcpEngine::new();
    spawn(&engine, &[("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", AUTH)]).await;
    let engine = engine.with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods);
    assert!(engine
        .new_session(None, &LaunchCtx::default())
        .await
        .is_err());
    absent(&engine).await;
    engine.kill().await;
}

#[tokio::test]
async fn failed_request_or_error_retention_preserves_ordinary_native_error_without_uncharged_evidence(
) {
    for (large_request, error_payload_bytes) in [(false, 1900), (false, 2400), (true, 0)] {
        let limits = nexus_agent::adapter::engine::AcpBridgeLimits {
            public_frame_bytes: 128,
            public_queued_bytes: 512,
            native_frame_bytes: 4096,
            native_buffer_bytes: 8192,
            ..Default::default()
        };
        let engine = selected().with_bridge_limits(limits).unwrap();
        let raw = if large_request {
            AUTH.to_string()
        } else {
            format!(
                r#"{{"code":-32000,"message":"native error","data":"{}"}}"#,
                "x".repeat(error_payload_bytes)
            )
        };
        spawn(&engine, &[("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR", &raw)]).await;
        let ctx = if large_request {
            LaunchCtx {
                session_meta: Some(
                    serde_json::json!({"payload":"x".repeat(1500)})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            }
        } else {
            LaunchCtx::default()
        };
        let error = engine.new_session(None, &ctx).await.unwrap_err();
        assert!(error.to_string().contains(if large_request { "authentication required" } else { "native error" }), "retention must preserve actual native error, not replace it with admission/EOF: {error}");
        absent(&engine).await;
        engine.kill().await;
    }
}
