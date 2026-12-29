//! Regression tests for T-1709: headless Codex (`codex-acp`) `MODEL_PROVIDER=nexus_proxy`
//! wiring and safe resume preservation for legacy pre-proxy `"openai"` rollouts.

use nexus::daemon::proxy_control::codex_route::{
    detect_codex_rollout_model_provider, merge_codex_proxy_config_env,
    merge_codex_proxy_config_env_for_resume, CodexProxyEnvMode,
};
use serde_json::{json, Value};

const TEST_BASE_URL: &str = "http://127.0.0.1:41999/a/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/codex/v1";

#[test]
fn merge_codex_proxy_config_env_sets_and_replaces_model_provider_nexus_proxy() {
    let mut env = vec![
        ("MODEL_PROVIDER".to_string(), "openai".to_string()),
        (
            "OPENAI_BASE_URL".to_string(),
            "https://api.openai.com/v1".to_string(),
        ),
        (
            "CODEX_CONFIG".to_string(),
            json!({
                "model": "gpt-5.4",
                "developer_instructions": "Stay focused"
            })
            .to_string(),
        ),
    ];

    merge_codex_proxy_config_env(&mut env, TEST_BASE_URL).expect("merge must succeed");

    let providers: Vec<&str> = env
        .iter()
        .filter(|(k, _)| k == "MODEL_PROVIDER")
        .map(|(_, v)| v.as_str())
        .collect();
    assert_eq!(providers, vec!["nexus_proxy"]);

    let openai_url = env
        .iter()
        .find(|(k, _)| k == "OPENAI_BASE_URL")
        .map(|(_, v)| v.as_str());
    assert_eq!(openai_url, Some(TEST_BASE_URL));

    let cfg: Value = serde_json::from_str(
        env.iter()
            .find(|(k, _)| k == "CODEX_CONFIG")
            .map(|(_, v)| v.as_str())
            .expect("CODEX_CONFIG present"),
    )
    .expect("valid JSON");
    assert_eq!(cfg["model_provider"], "nexus_proxy");
    assert_eq!(cfg["model_providers"]["nexus_proxy"]["base_url"], TEST_BASE_URL);
    assert_eq!(cfg["model_providers"]["nexus_proxy"]["wire_api"], "responses");
    assert_eq!(
        cfg["model_providers"]["nexus_proxy"]["requires_openai_auth"],
        true
    );
    assert_eq!(
        cfg["model_providers"]["nexus_proxy"]["supports_websockets"],
        false
    );
    assert_eq!(cfg["model"], "gpt-5.4");
    assert_eq!(cfg["developer_instructions"], "Stay focused");
}

#[test]
fn merge_for_resume_uses_nexus_proxy_for_new_and_nexus_proxy_threads() {
    for recorded in [None, Some("nexus_proxy")] {
        let mut env = vec![("MODEL_PROVIDER".to_string(), "stale".to_string())];
        let mode = merge_codex_proxy_config_env_for_resume(&mut env, TEST_BASE_URL, recorded)
            .expect("merge must succeed");
        assert_eq!(mode, CodexProxyEnvMode::NexusProxy);
        let provider = env
            .iter()
            .find(|(k, _)| k == "MODEL_PROVIDER")
            .map(|(_, v)| v.as_str());
        assert_eq!(provider, Some("nexus_proxy"));
    }
}

#[test]
fn merge_for_resume_refuses_unmigrated_legacy_openai_provider_instead_of_silent_direct() {
    let mut env = vec![
        ("MODEL_PROVIDER".to_string(), "nexus_proxy".to_string()),
        (
            "CODEX_CONFIG".to_string(),
            json!({
                "model": "gpt-5.4",
                "mcp_servers": { "nexus-bus": { "url": "http://127.0.0.1:4100/mcp" } }
            })
            .to_string(),
        ),
    ];

    let err = merge_codex_proxy_config_env_for_resume(&mut env, TEST_BASE_URL, Some("openai"))
        .expect_err("unmigrated legacy provider must fail explicitly, never silently stay direct");
    assert!(
        err.contains("migrated to nexus_proxy") && err.contains("refusing silent direct fallback"),
        "unexpected error message: {err}"
    );
}

#[tokio::test]
async fn migrate_codex_thread_to_nexus_proxy_backs_up_and_updates_rollout_and_sqlite() {
    let dir = tempfile::tempdir().expect("tempdir");
    let codex_home = dir.path().join("host-codex");
    let sessions_dir = codex_home.join("sessions/2026/12/14");
    std::fs::create_dir_all(&sessions_dir).expect("mkdir sessions");

    let tid = "01a273a1-f10c-7be0-a26e-474f5f489454";
    let rollout_path = sessions_dir.join(format!("rollout-2026-12-14T16-18-42-{tid}.jsonl"));
    let original_body = format!(
        "{}\n{}\n",
        json!({
            "timestamp": "2026-12-14T16:18:42Z",
            "type": "session_meta",
            "payload": {
                "id": tid,
                "cwd": "/repo",
                "model_provider": "openai"
            }
        }),
        json!({
            "timestamp": "2026-12-14T16:18:43Z",
            "type": "event_msg",
            "payload": { "type": "user_message", "message": "keep full conversation" }
        })
    );
    std::fs::write(&rollout_path, &original_body).expect("write legacy rollout");
    std::fs::write(codex_home.join("auth.json"), "{\"OPENAI_API_KEY\":\"real-secret-never-leak\"}")
        .expect("write host auth.json");
    std::fs::write(codex_home.join("config.toml"), "model = \"gpt-5.4\"\n")
        .expect("write config.toml");

    // Populate state_5.sqlite with a legacy `openai` thread row (matching real Codex 0.179.0).
    let state_db_path = codex_home.join("state_5.sqlite");
    {
        let db = libsql::Builder::new_local(&state_db_path)
            .build()
            .await
            .expect("create state_5.sqlite");
        let conn = db.connect().expect("connect state_5.sqlite");
        conn.execute(
            "CREATE TABLE threads (id TEXT PRIMARY KEY, model_provider TEXT, rollout_path TEXT)",
            (),
        )
        .await
        .expect("create threads table");
        conn.execute(
            "INSERT INTO threads (id, model_provider, rollout_path) VALUES (?1, 'openai', ?2)",
            libsql::params![tid, rollout_path.to_string_lossy().to_string()],
        )
        .await
        .expect("insert legacy thread row");
    }

    let outcome = nexus_harness_codex::rollout_trim::migrate_codex_thread_to_nexus_proxy(
        &codex_home,
        tid,
    )
    .await
    .expect("migration must succeed");

    match outcome {
        nexus_harness_codex::rollout_trim::CodexProviderMigrationOutcome::Migrated {
            from_provider,
            rollout_backup_path,
            updated_sqlite_dbs,
            sqlite_backup_paths,
            ..
        } => {
            assert_eq!(from_provider, "openai");
            let bak = rollout_backup_path.expect("rollout backup path must exist");
            assert!(bak.is_file(), "rollout backup must be written before mutation");
            assert_eq!(
                std::fs::read_to_string(&bak).expect("read rollout backup"),
                original_body
            );
            assert_eq!(updated_sqlite_dbs.len(), 1);
            assert_eq!(sqlite_backup_paths.len(), 1);
            assert!(sqlite_backup_paths[0].is_file());
        }
        other => panic!("expected Migrated, got {other:?}"),
    }

    // Verify rollout line 1 updated to nexus_proxy AND conversation body preserved verbatim.
    assert_eq!(
        nexus_harness_codex::rollout_trim::rollout_session_meta_model_provider(&rollout_path)
            .as_deref(),
        Some("nexus_proxy")
    );
    let migrated_text = std::fs::read_to_string(&rollout_path).expect("read migrated rollout");
    assert!(migrated_text.contains("keep full conversation"));

    // Verify state_5.sqlite row updated to nexus_proxy.
    {
        let db = libsql::Builder::new_local(&state_db_path)
            .build()
            .await
            .expect("reopen state_5.sqlite");
        let conn = db.connect().expect("connect");
        let mut rows = conn
            .query("SELECT model_provider FROM threads WHERE id = ?1", libsql::params![tid])
            .await
            .expect("query");
        let row = rows.next().await.expect("next").expect("row");
        let provider: String = row.get(0).expect("string");
        assert_eq!(provider, "nexus_proxy");
    }

    // Second migration call must be idempotent (AlreadyNexusProxy).
    let second = nexus_harness_codex::rollout_trim::migrate_codex_thread_to_nexus_proxy(
        &codex_home,
        tid,
    )
    .await
    .expect("second migration must succeed");
    assert!(matches!(
        second,
        nexus_harness_codex::rollout_trim::CodexProviderMigrationOutcome::AlreadyNexusProxy { .. }
    ));

    // Verify isolated proxied CODEX_HOME carries synced state_5.sqlite + symlinked sessions +
    // placeholder-only auth.json (never real host auth.json).
    let server_dir = dir.path().join("server");
    let proxied = nexus::daemon::proxy_control::codex_route::prepare_proxied_codex_home_for_session(
        &server_dir,
        "nx_proxy_placeholder_timber",
        Some(&codex_home),
        Some(tid),
    )
    .await
    .expect("prepare proxied CODEX_HOME");
    assert!(proxied.join("sessions").is_symlink());
    assert!(proxied.join("config.toml").is_symlink());
    assert!(proxied.join("state_5.sqlite").is_file());
    assert!(!proxied.join("state_5.sqlite").is_symlink());
    let auth_raw = std::fs::read_to_string(proxied.join("auth.json")).expect("read proxied auth");
    assert!(auth_raw.contains("nx_proxy_placeholder_timber"));
    assert!(!auth_raw.contains("real-secret-never-leak"));
}

#[test]
fn detect_codex_rollout_model_provider_reads_session_meta_from_codex_home() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sessions_dir = dir.path().join("sessions/2026/12/17");
    std::fs::create_dir_all(&sessions_dir).expect("mkdir sessions");

    let legacy_tid = "01a273a1-f10c-7be0-a26e-474f5f489454";
    std::fs::write(
        sessions_dir.join(format!("rollout-2026-12-17T09-00-00-{legacy_tid}.jsonl")),
        format!(
            "{}\n{}\n",
            json!({
                "timestamp": "2026-12-17T09:00:00Z",
                "type": "session_meta",
                "payload": {
                    "id": legacy_tid,
                    "model_provider": "openai"
                }
            }),
            json!({"type": "turn_context", "payload": {"model": "gpt-5.4"}})
        ),
    )
    .expect("write legacy rollout");

    let proxy_tid = "01a281ac-6a1e-72d1-b6f6-d18d88a7aeda";
    std::fs::write(
        sessions_dir.join(format!("rollout-2026-12-17T09-30-00-{proxy_tid}.jsonl")),
        format!(
            "{}\n",
            json!({
                "timestamp": "2026-12-17T09:30:00Z",
                "type": "session_meta",
                "payload": {
                    "id": proxy_tid,
                    "model_provider": "nexus_proxy"
                }
            })
        ),
    )
    .expect("write proxy rollout");

    let malformed_tid = "01a281ac-0000-0000-0000-000000000000";
    std::fs::write(
        sessions_dir.join(format!(
            "rollout-2026-12-17T09-31-00-{malformed_tid}.jsonl"
        )),
        "not-json\n",
    )
    .expect("write malformed rollout");

    let env = vec![(
        "CODEX_HOME".to_string(),
        dir.path().to_string_lossy().to_string(),
    )];
    assert_eq!(
        detect_codex_rollout_model_provider(&env, legacy_tid).as_deref(),
        Some("openai")
    );
    assert_eq!(
        detect_codex_rollout_model_provider(&env, proxy_tid).as_deref(),
        Some("nexus_proxy")
    );
    assert_eq!(
        detect_codex_rollout_model_provider(&env, malformed_tid),
        None
    );
    assert_eq!(
        detect_codex_rollout_model_provider(&env, "nonexistent-thread-id"),
        None
    );
}

#[cfg(unix)]
#[tokio::test]
async fn unattached_codex_home_symlinks_host_auth_and_clears_stale_placeholder() {
    let dir = tempfile::tempdir().expect("tempdir");
    let host_codex = dir.path().join("host-codex");
    std::fs::create_dir_all(&host_codex).expect("mkdir host codex");
    let real_auth = json!({
        "tokens": { "access_token": "real-chatgpt-token-keep-me", "account_id": "acct_host" }
    })
    .to_string();
    std::fs::write(host_codex.join("auth.json"), &real_auth).expect("write host auth.json");

    let server_dir = dir.path().join("server");
    let proxied_dir = server_dir.join("codex-home-proxied");
    std::fs::create_dir_all(&proxied_dir).expect("mkdir proxied dir");
    std::fs::write(
        proxied_dir.join("auth.json"),
        json!({ "OPENAI_API_KEY": "nx_proxy_placeholder_stale_agent" }).to_string(),
    )
    .expect("seed stale placeholder auth.json");

    let out =
        nexus::daemon::proxy_control::codex_route::prepare_unattached_codex_home_for_session(
            &server_dir,
            Some(&host_codex),
            None,
        )
        .await
        .expect("prepare unattached codex home");
    let auth_path = out.join("auth.json");
    assert!(
        std::fs::symlink_metadata(&auth_path)
            .expect("auth metadata")
            .file_type()
            .is_symlink(),
        "unattached proxied CODEX_HOME must symlink host auth.json"
    );
    let resolved = std::fs::read_to_string(&auth_path).expect("read linked auth.json");
    assert_eq!(resolved, real_auth);
    assert!(!resolved.contains("nx_proxy_placeholder_"));

    // Switching back to an attached account MUST replace the symlink with a placeholder-only file.
    let attached =
        nexus::daemon::proxy_control::codex_route::prepare_proxied_codex_home_for_session(
            &server_dir,
            "nx_proxy_placeholder_attached_acct",
            Some(&host_codex),
            None,
        )
        .await
        .expect("prepare attached codex home");
    let attached_auth_path = attached.join("auth.json");
    assert!(
        !std::fs::symlink_metadata(&attached_auth_path)
            .expect("attached auth metadata")
            .file_type()
            .is_symlink(),
        "attached proxied CODEX_HOME must never symlink host auth.json"
    );
    let attached_auth =
        std::fs::read_to_string(&attached_auth_path).expect("read attached auth.json");
    assert!(attached_auth.contains("nx_proxy_placeholder_attached_acct"));
    assert!(!attached_auth.contains("real-chatgpt-token-keep-me"));

    // Switching back from attached -> unattached MUST restore the host symlink.
    let back_unattached =
        nexus::daemon::proxy_control::codex_route::prepare_unattached_codex_home_for_session(
            &server_dir,
            Some(&host_codex),
            None,
        )
        .await
        .expect("switch back to unattached codex home");
    assert!(
        std::fs::symlink_metadata(back_unattached.join("auth.json"))
            .expect("unattached auth metadata")
            .file_type()
            .is_symlink()
    );

    // Host logout MUST clear the unattached auth.json symlink instead of leaving it dangling.
    std::fs::remove_file(host_codex.join("auth.json")).expect("simulate host logout");
    nexus::daemon::proxy_control::codex_route::prepare_unattached_codex_home_for_session(
        &server_dir,
        Some(&host_codex),
        None,
    )
    .await
    .expect("reconcile after host logout");
    assert!(
        std::fs::symlink_metadata(back_unattached.join("auth.json")).is_err(),
        "logout must remove stale auth.json symlink"
    );

    // Non-Unix copy helper MUST refresh on login/update and delete on logout.
    let copy_src = dir.path().join("copy-src-auth.json");
    let copy_dst = dir.path().join("copy-dst-auth.json");
    std::fs::write(&copy_src, r#"{"OPENAI_API_KEY":"v1"}"#).unwrap();
    nexus::daemon::proxy_control::codex_route::reconcile_unattached_auth_file_copy(
        &copy_src, &copy_dst,
    )
    .expect("initial copy");
    assert_eq!(std::fs::read_to_string(&copy_dst).unwrap(), r#"{"OPENAI_API_KEY":"v1"}"#);
    std::fs::write(&copy_src, r#"{"OPENAI_API_KEY":"v2"}"#).unwrap();
    nexus::daemon::proxy_control::codex_route::reconcile_unattached_auth_file_copy(
        &copy_src, &copy_dst,
    )
    .expect("refresh copy");
    assert_eq!(std::fs::read_to_string(&copy_dst).unwrap(), r#"{"OPENAI_API_KEY":"v2"}"#);
    std::fs::remove_file(&copy_src).unwrap();
    nexus::daemon::proxy_control::codex_route::reconcile_unattached_auth_file_copy(
        &copy_src, &copy_dst,
    )
    .expect("clear copy on logout");
    assert!(!copy_dst.exists(), "logout must remove copied auth.json");

    // lookup_account_ref_checked MUST distinguish confirmed unbound (Ok(None)) from store errors (Err).
    let migrated = nexus_store::Store::open(":memory:").await.unwrap();
    migrated.migrate().await.unwrap();
    assert_eq!(
        nexus::daemon::account_launch::lookup_account_ref_checked(&migrated, "a_unbound", "codex")
            .await
            .expect("migrated lookup"),
        None
    );
    let unmigrated = nexus_store::Store::open(":memory:").await.unwrap();
    assert!(
        nexus::daemon::account_launch::lookup_account_ref_checked(&unmigrated, "a_err", "codex")
            .await
            .is_err(),
        "store lookup failure must return Err instead of Ok(None)"
    );
}
