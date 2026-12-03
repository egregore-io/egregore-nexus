use std::sync::Arc;

use nexus::daemon::pty_supervisor::PtySupervisor;
use nexus_contracts::SessionId;
use nexus_harness_claude::storage::ClaudeRuntimeStateRepo;
use nexus_store::Store;

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-claude-supervisor-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn prepare_claude_native_runtime_writes_settings_and_state() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let supervisor = PtySupervisor::with_runtime_store(store.clone());
    let session = SessionId("s_claude_prepare".into());
    let state_dir = temp_dir("state");
    let cwd = temp_dir("cwd");

    let paths = supervisor
        .prepare_claude_native_runtime(
            &session,
            "blake",
            Some("blake"),
            "nexus",
            "nexus_ck_blake",
            "/usr/bin/nexus",
            cwd.to_str().unwrap(),
            &state_dir,
            None,
        )
        .await
        .unwrap();

    assert!(paths.settings_path.exists());
    let settings: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&paths.settings_path).unwrap()).unwrap();
    assert!(settings["hooks"]["MessageDisplay"].is_array());
    assert_eq!(
        settings["mcpServers"]["nexus-bus"]["args"],
        serde_json::json!([
            "mcp",
            "--as",
            "blake",
            "--project",
            "nexus",
            "--client-key",
            "nexus_ck_blake",
            "--agent",
            "claude"
        ])
    );
    assert!(paths.settings_path.starts_with(&state_dir));
    let bus_skill = cwd.join(".claude/skills/nexus-bus/SKILL.md");
    assert!(
        bus_skill.exists(),
        "headed Claude must receive the same trusted Nexus bus contract as headless Claude"
    );
    let bus_skill_body = std::fs::read_to_string(bus_skill).unwrap();
    assert!(bus_skill_body.contains("That is bus traffic from another agent"));

    let row = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(row.bridge_dir, Some(paths.bridge_dir.clone()));
    assert_eq!(row.launch_cwd, Some(cwd));
    assert!(row.claude_session_id.is_none());
    assert_eq!(
        row.transcript_path,
        Some(paths.bridge_dir.join("transcript.jsonl"))
    );
}

#[tokio::test]
async fn prepare_claude_native_runtime_persists_known_resume_id() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let supervisor = PtySupervisor::with_runtime_store(store.clone());
    let session = SessionId("s_claude_resume_prepare".into());
    let state_dir = temp_dir("state-resume");
    let cwd = temp_dir("cwd-resume");

    supervisor
        .prepare_claude_native_runtime(
            &session,
            "enzo",
            Some("enzo"),
            "nexus",
            "nexus_ck_enzo",
            "/usr/bin/nexus",
            cwd.to_str().unwrap(),
            &state_dir,
            Some("claude-native-enzo"),
        )
        .await
        .unwrap();

    let row = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(row.claude_session_id.as_deref(), Some("claude-native-enzo"));
}

#[tokio::test]
async fn prepare_claude_native_runtime_seeds_existing_hook_and_message_delta_cursors_to_eof() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let supervisor = PtySupervisor::with_runtime_store(store.clone());
    let session = SessionId("s_claude_reboot_seed".into());
    let state_dir = temp_dir("state-reboot-seed");
    let cwd = temp_dir("cwd-reboot-seed");

    // Pre-populate historical bridge logs as they exist on disk after a daemon reboot
    // when the boot-scoped runtime state table starts empty.
    let pre_paths =
        nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(&state_dir, &session);
    std::fs::create_dir_all(&pre_paths.bridge_dir).unwrap();
    let old_hooks = "{\"event\":\"UserPromptSubmit\",\"payload\":{\"hook_event_name\":\"UserPromptSubmit\",\"prompt\":\"old\"}}\n".repeat(40);
    let old_deltas = "{\"event\":\"MessageDisplay\",\"payload\":{\"hook_event_name\":\"MessageDisplay\",\"delta\":\"old\"}}\n".repeat(10);
    std::fs::write(&pre_paths.hook_log_path, &old_hooks).unwrap();
    std::fs::write(&pre_paths.message_delta_log_path, &old_deltas).unwrap();

    supervisor
        .prepare_claude_native_runtime(
            &session,
            "trisha",
            Some("trisha"),
            "default",
            "nexus_ck_trisha",
            "/usr/bin/nexus",
            cwd.to_str().unwrap(),
            &state_dir,
            Some("claude-native-trisha"),
        )
        .await
        .unwrap();

    let row = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime state");
    assert_eq!(row.hook_cursor, old_hooks.len() as i64);
    assert_eq!(row.message_delta_cursor, old_deltas.len() as i64);
}

#[tokio::test]
async fn prepare_claude_native_runtime_atomic_seed_recovers_without_zero_cursor_row() {
    for mode in ["normal", "update_trigger", "insert_trigger"] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let supervisor = PtySupervisor::with_runtime_store(store.clone());
        let session = SessionId(format!("s_claude_r3_sup_{mode}"));
        let state_dir = temp_dir(&format!("state-r3-{mode}"));
        let cwd = temp_dir(&format!("cwd-r3-{mode}"));

        let pre_paths = nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(
            &state_dir, &session,
        );
        std::fs::create_dir_all(&pre_paths.bridge_dir).unwrap();
        let old_hooks = "{\"event\":\"UserPromptSubmit\",\"payload\":{\"hook_event_name\":\"UserPromptSubmit\",\"prompt\":\"HISTORICAL_SUP\"}}\n";
        let old_deltas = "{\"event\":\"MessageDisplay\",\"payload\":{\"hook_event_name\":\"MessageDisplay\",\"delta\":\"HISTORICAL_DELTA\"}}\n";
        std::fs::write(&pre_paths.hook_log_path, old_hooks).unwrap();
        std::fs::write(&pre_paths.message_delta_log_path, old_deltas).unwrap();

        let repo = ClaudeRuntimeStateRepo::new(&store);
        repo.ensure_schema().await.unwrap();
        match mode {
            "update_trigger" => {
                store
                    .conn
                    .execute(
                        &format!(
                            "CREATE TRIGGER sup_update_fault BEFORE UPDATE OF hook_cursor ON claude_runtime_state WHEN NEW.runtime_id = '{}' BEGIN SELECT RAISE(ABORT, 'injected sup update fault'); END",
                            session.0
                        ),
                        (),
                    )
                    .await
                    .unwrap();
            }
            "insert_trigger" => {
                store
                    .conn
                    .execute(
                        &format!(
                            "CREATE TRIGGER sup_insert_fault BEFORE INSERT ON claude_runtime_state WHEN NEW.runtime_id = '{}' BEGIN SELECT RAISE(ABORT, 'injected sup insert fault'); END",
                            session.0
                        ),
                        (),
                    )
                    .await
                    .unwrap();
            }
            _ => {}
        }

        let first = supervisor
            .prepare_claude_native_runtime(
                &session,
                "trisha",
                Some("trisha"),
                "default",
                "nexus_ck_trisha",
                "/usr/bin/nexus",
                cwd.to_str().unwrap(),
                &state_dir,
                Some("claude-native-trisha"),
            )
            .await;

        if mode == "insert_trigger" {
            assert!(first.is_err(), "insert trigger must fail prepare");
            assert!(
                repo.find_by_runtime_id(&session).await.unwrap().is_none(),
                "failed atomic prepare must not leave a zero-cursor row behind"
            );
        } else if mode == "update_trigger" {
            // If prepare errored on split UPDATE, it must NOT have left a zero-cursor row.
            if first.is_err() {
                assert!(
                    repo.find_by_runtime_id(&session).await.unwrap().is_none(),
                    "failed split seed must not leave a zero-cursor row behind"
                );
            }
        } else {
            first.unwrap();
        }

        if mode == "update_trigger" {
            store
                .conn
                .execute("DROP TRIGGER sup_update_fault", ())
                .await
                .unwrap();
        } else if mode == "insert_trigger" {
            store
                .conn
                .execute("DROP TRIGGER sup_insert_fault", ())
                .await
                .unwrap();
        }

        supervisor
            .prepare_claude_native_runtime(
                &session,
                "trisha",
                Some("trisha"),
                "default",
                "nexus_ck_trisha",
                "/usr/bin/nexus",
                cwd.to_str().unwrap(),
                &state_dir,
                Some("claude-native-trisha"),
            )
            .await
            .unwrap();

        let row = repo
            .find_by_runtime_id(&session)
            .await
            .unwrap()
            .expect("seeded runtime state");
        assert_eq!(row.hook_cursor, old_hooks.len() as i64);
        assert_eq!(row.message_delta_cursor, old_deltas.len() as i64);
        assert!(row.hook_file_id.is_some());
        assert!(row.message_delta_file_id.is_some());
    }
}
