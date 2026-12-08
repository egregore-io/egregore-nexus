//! Defense-in-depth identity isolation tests for Antigravity headed sessions and `nexus mcp`.

use std::process::ExitCode;
use std::sync::Arc;

use nexus::cli::ambient::TestEnvGuard;
use nexus::cli::commands::mcp::{run_mcp, validate_mcp_client_key_env, McpArgs};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{HarnessId, SessionId};
use nexus_store::repos::{NewSession, Sessions};
use nexus_store::types::SessionRow;
use nexus_store::Store;

#[tokio::test(flavor = "current_thread")]
async fn mcp_refuses_conflicting_client_key_vs_env() {
    assert!(validate_mcp_client_key_env(Some("ck_alpha"), Some("ck_alpha")).is_ok());
    assert!(validate_mcp_client_key_env(Some("ck_alpha"), None).is_ok());
    assert!(validate_mcp_client_key_env(None, Some("ck_alpha")).is_ok());
    assert!(validate_mcp_client_key_env(Some("ck_alpha"), Some("   ")).is_ok());

    let err = validate_mcp_client_key_env(Some("ck_alpha"), Some("ck_beta"))
        .expect_err("conflicting --client-key vs NEXUS_CLIENT_KEY must fail closed");
    assert!(
        err.contains("mismatch"),
        "expected mismatch diagnostic, got: {err}"
    );
    assert!(
        !err.contains("ck_alpha") && !err.contains("ck_beta"),
        "error message must not leak raw client keys"
    );

    let _env = TestEnvGuard::new(&[("NEXUS_CLIENT_KEY", Some("ck_beta"))]);
    let code = run_mcp(McpArgs {
        name: "alpha".to_string(),
        project: "default".to_string(),
        client_key: Some("ck_alpha".to_string()),
        agent: Some("agy".to_string()),
        no_auto_register: false,
        channel: false,
    })
    .await;
    assert_eq!(
        code,
        ExitCode::from(64),
        "run_mcp must exit 64 immediately when --client-key conflicts with NEXUS_CLIENT_KEY"
    );
}

#[tokio::test]
async fn revive_isolates_legacy_non_owned_antigravity_cwd_into_private_session_dir() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session_id = SessionId("s_legacy_1".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("alpha".into()),
            agent: Some("agy".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("conv-123".into()),
            client_key: Some("ck_alpha".into()),
            cwd: Some("/work/shared-user-repo".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    let mut legacy_row = Sessions::new(&store)
        .find_by_session_id(&session_id)
        .await
        .unwrap()
        .unwrap();
    legacy_row.agent_id = Some("a_agy_1".into());

    let app = AppState::wire(store, &Config::default());
    let kind = HarnessId::new("agy").unwrap();

    let (cwd, private_cwd, extra_args) =
        app.resolve_headed_revive_cwd_and_extra_args(&kind, &legacy_row, "alpha");
    assert!(private_cwd, "legacy non-owned cwd must be isolated");
    assert!(
        cwd.ends_with("/agents/a_agy_1/sessions/s_legacy_1"),
        "expected owned session dir, got: {cwd}"
    );
    assert_eq!(
        extra_args,
        vec![
            "--add-dir".to_string(),
            "/work/shared-user-repo".to_string()
        ]
    );

    let owned_row = SessionRow {
        cwd: Some(cwd.clone()),
        ..legacy_row
    };
    let (revived_cwd, revived_private, revived_extra) =
        app.resolve_headed_revive_cwd_and_extra_args(&kind, &owned_row, "alpha");
    assert_eq!(revived_cwd, cwd);
    assert!(!revived_private);
    assert!(revived_extra.is_empty());
}
