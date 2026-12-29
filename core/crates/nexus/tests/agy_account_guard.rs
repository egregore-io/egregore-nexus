//! Single-test process: only a disposable fake agy ever sees the per-agent account projection.
//! Verifies outright removal of global NEXUS_AGY_EXPECTED_ACCOUNT (T-1310) while preserving all
//! T-1291 headed & headless account guard invariants via per-agent account bindings.
#![cfg(unix)]

use nexus::daemon::account_launch::ResolvedLaunchAccount;
use nexus::daemon::pty_supervisor::PtySupervisor;
use nexus_agent::{Adapter, LaunchCtx};
use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SessionId};
use nexus_harness_antigravity::AntigravityAdapter;
use std::{env, fs, os::unix::fs::PermissionsExt, path::Path};

async fn headed(
    root: &Path,
    account: Option<&ResolvedLaunchAccount>,
) -> Result<(Vec<(String, String)>, Vec<String>), String> {
    let sup = PtySupervisor::new();
    match account {
        Some(acc) => sup
            .prepare_headed_launch_with_account_for_test(
                &SessionId("s_agy_guard".into()),
                &HarnessId::new("agy").unwrap(),
                "a_agy_guard",
                Some("guard"),
                "default",
                "fixture",
                env::current_exe().unwrap().to_str().unwrap(),
                root.to_str().unwrap(),
                acc,
            )
            .await
            .map_err(|e| e.to_string()),
        None => sup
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
            .map(|(env, _, _)| (env, Vec::new()))
            .map_err(|e| e.to_string()),
    }
}

#[tokio::test]
async fn per_agent_account_guard_replaces_global_env_var_on_headed_and_headless() {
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
cat "$HOME/status"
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

    // 1) Outright removal of NEXUS_AGY_EXPECTED_ACCOUNT: setting it in daemon env has ZERO effect.
    env::set_var("NEXUS_AGY_EXPECTED_ACCOUNT", "never-read@example.com");
    let status = root.join("status");
    fs::write(&status, "Signed in as personal@example.com (consumer).\n").unwrap();
    headed(root, None).await.unwrap();
    assert!(!root.join("probes").exists());
    env::remove_var("NEXUS_AGY_EXPECTED_ACCOUNT");

    // 2) Per-agent expected_handle blocks mismatched headed launch, headless open, and headless resume.
    let work_account = ResolvedLaunchAccount {
        account_ref: Some("acc_work".into()),
        expected_handle: Some("work@example.com".into()),
        env_overrides: Vec::new(),
        env_unset: vec!["GEMINI_API_KEY".into()],
        ..Default::default()
    };
    let make_adapter = |expected: Option<&str>, isolated_home: Option<&Path>| {
        let mut launch_env = vec![
            (
                "FAKE_AGY_ACP".into(),
                env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
            ),
            ("FAKE_ACP_ADVERTISE_RESUME".into(), "1".into()),
            ("NEXUS_CLIENT_KEY".into(), "fixture-marker".into()),
        ];
        if let Some(h) = isolated_home {
            launch_env.push(("HOME".into(), h.to_string_lossy().into_owned()));
        }
        AntigravityAdapter::new(LaunchCtx {
            cwd: Some(root.to_str().unwrap().into()),
            env: launch_env,
            expected_account: expected.map(str::to_string),
            ..Default::default()
        })
    };
    let adapter = make_adapter(Some("work@example.com"), None);
    let message =
        "agy is signed in as personal@example.com, expected work@example.com: sign in as work@example.com";
    assert!(headed(root, Some(&work_account))
        .await
        .unwrap_err()
        .contains(message));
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

    // 3) Malformed/private status outputs fail closed without leaking private text.
    for invalid in [
        "Signed in.",
        "fixture-private",
        "Signed in as work@example.com.\nSigned in as other@example.com.",
    ] {
        fs::write(&status, invalid).unwrap();
        let err = headed(root, Some(&work_account)).await.unwrap_err();
        assert!(err.contains("work@example.com") && !err.contains("fixture-private"));
    }

    // 4) Non-zero exit fails closed; case-insensitive email match passes headed + headless open/resume.
    fs::write(&status, "Signed in as WORK@example.com.\n").unwrap();
    fs::write(root.join("fail"), "").unwrap();
    assert!(headed(root, Some(&work_account))
        .await
        .unwrap_err()
        .contains("work@example.com"));
    fs::remove_file(root.join("fail")).unwrap();
    let (_env, unset) = headed(root, Some(&work_account)).await.unwrap();
    assert!(unset.iter().any(|k| k == "GEMINI_API_KEY"));
    adapter.open_session().await.unwrap();
    adapter.kill().await;
    let resumed = make_adapter(Some("work@example.com"), None);
    resumed.resume("existing").await.unwrap();
    resumed.kill().await;
    assert!(root.join("launched").exists());

    // 5) Invalid expected_handle string fails closed.
    let bad_account = ResolvedLaunchAccount {
        account_ref: Some("acc_bad".into()),
        expected_handle: Some("".into()),
        ..Default::default()
    };
    assert!(headed(root, Some(&bad_account)).await.is_err());

    // 6) Two concurrent agents with two isolated profile homes pass independently on the same box.
    let home_a = root.join("iso_a");
    let home_b = root.join("iso_b");
    fs::create_dir_all(&home_a).unwrap();
    fs::create_dir_all(&home_b).unwrap();
    fs::write(home_a.join("status"), "Signed in as alice@example.com.\n").unwrap();
    fs::write(home_b.join("status"), "Signed in as bravo@example.com.\n").unwrap();
    let acc_a = ResolvedLaunchAccount {
        account_ref: Some("acc_alice".into()),
        expected_handle: Some("alice@example.com".into()),
        env_overrides: vec![("HOME".into(), home_a.to_string_lossy().into_owned())],
        env_unset: vec!["GEMINI_API_KEY".into()],
        ..Default::default()
    };
    let acc_b = ResolvedLaunchAccount {
        account_ref: Some("acc_bravo".into()),
        expected_handle: Some("bravo@example.com".into()),
        env_overrides: vec![("HOME".into(), home_b.to_string_lossy().into_owned())],
        env_unset: vec!["GEMINI_API_KEY".into()],
        ..Default::default()
    };
    headed(root, Some(&acc_a)).await.unwrap();
    headed(root, Some(&acc_b)).await.unwrap();
    // Flipping acc_a to wrong account fails acc_a while acc_b still succeeds.
    fs::write(home_a.join("status"), "Signed in as wrong@example.com.\n").unwrap();
    assert!(headed(root, Some(&acc_a)).await.is_err());
    headed(root, Some(&acc_b)).await.unwrap();

    // 7) No expected_handle / stock Nexus does not probe.
    fs::remove_file(root.join("probes")).unwrap();
    headed(root, None).await.unwrap();
    assert!(!root.join("probes").exists());
}
