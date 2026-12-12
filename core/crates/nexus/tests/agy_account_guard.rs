//! Single-test process: only a disposable fake agy ever sees the node settings.
#![cfg(unix)]

use nexus::daemon::pty_supervisor::PtySupervisor;
use nexus_agent::{Adapter, LaunchCtx};
use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SessionId};
use nexus_harness_antigravity::AntigravityAdapter;
use std::{env, fs, os::unix::fs::PermissionsExt, path::Path};

async fn headed(root: &Path) -> Result<(), String> {
    PtySupervisor::new()
        .prepare_headed_launch_for_test(
            &SessionId("s_agy_guard".into()),
            &HarnessId::new("agy").unwrap(),
            "a_agy_guard",
            Some("guard"),
            "default",
            "fixture",
            env::current_exe().unwrap().to_str().unwrap(),
            root.to_str().unwrap(),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[tokio::test]
async fn t1291_check_before_headed_and_headless_launch_and_resume() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let binary = root.join("agy");
    fs::write(
        &binary,
        r#"#!/bin/sh
if [ "$*" != "login --status" ]; then
    touch launched
    exec "$FAKE_AGY_ACP"
fi
test -z "$NEXUS_CLIENT_KEY" || exit 2
echo probe >> probes
cat status
test ! -f fail
"#,
    )
    .unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    for key in ["HOME", "NEXUS_HOME", "XDG_CONFIG_HOME"] {
        env::set_var(key, root);
    }
    env::set_var("NEXUS_AGY_BIN", binary);
    env::remove_var("NEXUS_ANTIGRAVITY_ACP_CMD");
    env::set_var("NEXUS_AGY_EXPECTED_ACCOUNT", "work@example.com");
    let status = root.join("status");
    fs::write(&status, "Signed in as personal@example.com (consumer).\n").unwrap();
    let make_adapter = || {
        AntigravityAdapter::new(LaunchCtx {
            cwd: Some(root.to_str().unwrap().into()),
            env: vec![
                (
                    "FAKE_AGY_ACP".into(),
                    env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                ),
                ("FAKE_ACP_ADVERTISE_RESUME".into(), "1".into()),
                ("NEXUS_CLIENT_KEY".into(), "fixture-marker".into()),
            ],
            ..Default::default()
        })
    };
    let adapter = make_adapter();
    let message = "agy is signed in as personal@example.com, expected work@example.com: sign in as work@example.com";
    assert!(headed(root).await.unwrap_err().contains(message));
    for result in [
        adapter.open_session().await,
        adapter.resume("existing").await,
    ] {
        assert!(
            matches!(result, Err(NexusError::Invalid(ref s)) if s.contains(message)),
            "{result:?}"
        );
    }
    assert!(!root.join("launched").exists());
    assert_eq!(
        fs::read_to_string(root.join("probes"))
            .unwrap()
            .lines()
            .count(),
        3
    );

    for invalid in [
        "Signed in.",
        "fixture-private",
        "Signed in as work@example.com.\nSigned in as other@example.com.",
    ] {
        fs::write(&status, invalid).unwrap();
        let err = headed(root).await.unwrap_err();
        assert!(err.contains("work@example.com") && !err.contains("fixture-private"));
    }
    fs::write(&status, "Signed in as WORK@example.com.\n").unwrap();
    fs::write(root.join("fail"), "").unwrap();
    assert!(headed(root).await.unwrap_err().contains("work@example.com"));
    fs::remove_file(root.join("fail")).unwrap();
    headed(root).await.unwrap();
    adapter.open_session().await.unwrap();
    adapter.kill().await;
    let resumed = make_adapter();
    resumed.resume("existing").await.unwrap();
    resumed.kill().await;
    assert!(root.join("launched").exists());
    env::set_var("NEXUS_AGY_EXPECTED_ACCOUNT", "");
    assert!(headed(root).await.is_err());
    env::remove_var("NEXUS_AGY_EXPECTED_ACCOUNT");
    fs::remove_file(root.join("probes")).unwrap();
    headed(root).await.unwrap();
    assert!(!root.join("probes").exists());
}
