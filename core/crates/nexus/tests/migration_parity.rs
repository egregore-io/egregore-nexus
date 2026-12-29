//! T-1865 Slice 5: Idempotent boot migration, safe Claude transcript adoption, and parity proof.

use std::path::PathBuf;

use nexus::daemon::workspace_cwd::{
    adopt_claude_legacy_transcript_safely, claude_project_slug, migrate_legacy_workspace_cwds,
    ClaudeTranscriptAdoptionOutcome, WorkspaceCwdMigrationAction,
    WORKSPACE_CWD_MIGRATION_STATE_KEY,
};
use nexus_store::Store;

fn temp_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-t1865-s5-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn boot_migration_promotes_agy_preserves_claude_scrubs_internal_and_is_idempotent() {
    let root = temp_dir("migration");
    let home = root.join("home");
    let nexus_home = home.join(".nexus");
    let real_repo = root.join("real-repo");
    let untouched_repo = root.join("untouched-repo");
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(&real_repo).unwrap();
    std::fs::create_dir_all(&untouched_repo).unwrap();

    let db_path = nexus_home.join("nexus.db");
    let store = Store::open(db_path.to_str().unwrap()).await.unwrap();
    store.migrate().await.unwrap();

    // Ensure antigravity_runtime_state exists (owned by nexus-harness-antigravity).
    store
        .identity_conn()
        .execute(
            "CREATE TABLE IF NOT EXISTS antigravity_runtime_state (
                runtime_id TEXT PRIMARY KEY,
                add_dirs_json TEXT
            )",
            (),
        )
        .await
        .unwrap();

    let now_ms = nexus_common::now();
    let legacy_agy_cwd = nexus_home
        .join("agents/a_agy/sessions/s_agy_1")
        .to_string_lossy()
        .into_owned();
    let legacy_codex_cwd = nexus_home
        .join("agents/a_codex")
        .to_string_lossy()
        .into_owned();
    let legacy_claude_cwd = nexus_home
        .join("agents/a_claude/sessions/s_claude_1")
        .to_string_lossy()
        .into_owned();
    let untouched_cwd = untouched_repo.to_string_lossy().into_owned();
    let promoted_ws = real_repo.to_string_lossy().into_owned();

    // Create actual legacy Claude transcript under <home>/.claude/projects/<slug>/<uuid>.jsonl
    let claude_resume_id = "11111111-2222-3333-4444-555555555555";
    let claude_slug = claude_project_slug(&legacy_claude_cwd);
    let claude_transcript_dir = home.join(".claude").join("projects").join(&claude_slug);
    std::fs::create_dir_all(&claude_transcript_dir).unwrap();
    std::fs::write(
        claude_transcript_dir.join(format!("{claude_resume_id}.jsonl")),
        "{\"type\":\"user\",\"message\":\"hello\"}\n",
    )
    .unwrap();

    // Seed 4 agents + runtimes + sessions.
    for (aid, sid, harness, cwd, harness_sid) in [
        (
            "a_agy",
            "s_agy_1",
            "agy",
            legacy_agy_cwd.as_str(),
            Some("conv-agy-1"),
        ),
        (
            "a_codex",
            "s_codex_1",
            "codex",
            legacy_codex_cwd.as_str(),
            Some("thr-codex-1"),
        ),
        (
            "a_claude",
            "s_claude_1",
            "claude",
            legacy_claude_cwd.as_str(),
            Some(claude_resume_id),
        ),
        (
            "a_real",
            "s_real_1",
            "codex",
            untouched_cwd.as_str(),
            Some("thr-real-1"),
        ),
    ] {
        store
            .identity_conn()
            .execute(
                "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, cwd, active, started_at)
                 VALUES (?1, ?2, ?3, ?4, 1, ?5)",
                libsql::params![sid, aid, harness, cwd, now_ms],
            )
            .await
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO sessions (session_id, name, agent, kind, tier, harness_session_id, cwd, project, created_at, agent_id)
                 VALUES (?1, ?2, ?3, 'agent', 'agent', ?4, ?5, 'default', ?6, ?7)",
                libsql::params![sid, aid, harness, harness_sid, cwd, now_ms, aid],
            )
            .await
            .unwrap();
    }

    // Seed antigravity_runtime_state add_dirs_json with real workspace.
    store
        .identity_conn()
        .execute(
            "INSERT INTO antigravity_runtime_state (runtime_id, add_dirs_json) VALUES (?1, ?2)",
            libsql::params![
                "s_agy_1",
                serde_json::to_string(&vec![promoted_ws.clone()]).unwrap()
            ],
        )
        .await
        .unwrap();

    // Run migration #1.
    let report = migrate_legacy_workspace_cwds(&store, &nexus_home, Some(&home))
        .await
        .unwrap();
    assert!(!report.already_migrated);
    assert_eq!(report.promoted, 1);
    assert_eq!(report.scrubbed, 1);
    assert_eq!(report.deferred, 1);
    assert_eq!(report.unchanged_real_workspace, 1);
    assert_eq!(report.entries.len(), 3);

    // Verify exact DB state after migration.
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT runtime_id, cwd FROM agent_runtimes ORDER BY runtime_id ASC",
            (),
        )
        .await
        .unwrap();
    let mut cwds = std::collections::HashMap::<String, Option<String>>::new();
    while let Some(r) = rows.next().await.unwrap() {
        cwds.insert(
            r.get::<String>(0).unwrap(),
            r.get::<Option<String>>(1).ok().flatten(),
        );
    }
    assert_eq!(
        cwds.get("s_agy_1").cloned().flatten(),
        Some(promoted_ws.clone())
    );
    assert_eq!(cwds.get("s_codex_1").cloned().flatten(), None);
    assert_eq!(
        cwds.get("s_claude_1").cloned().flatten(),
        Some(legacy_claude_cwd.clone()),
        "legacy Claude runtime with active transcript must keep cwd so --resume stays intact"
    );
    assert_eq!(
        cwds.get("s_real_1").cloned().flatten(),
        Some(untouched_cwd.clone())
    );

    // Verify harness_session_id (resume keys) are 100% preserved across all 4 sessions.
    let mut s_rows = store
        .conn
        .query(
            "SELECT session_id, harness_session_id, cwd FROM sessions ORDER BY session_id ASC",
            (),
        )
        .await
        .unwrap();
    let mut sess_count = 0usize;
    while let Some(r) = s_rows.next().await.unwrap() {
        let sid: String = r.get(0).unwrap();
        let hsid: Option<String> = r.get(1).ok().flatten();
        assert!(hsid.is_some(), "resume key for {sid} must be preserved");
        sess_count += 1;
    }
    assert_eq!(sess_count, 4);

    // Verify rollback snapshot marker exists in daemon_state.
    let mut marker_rows = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1",
            libsql::params![WORKSPACE_CWD_MIGRATION_STATE_KEY],
        )
        .await
        .unwrap();
    let marker_json: String = marker_rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert!(marker_json.contains("promoted_agy_add_dir"));
    assert!(marker_json.contains(&legacy_agy_cwd));

    // Verify idempotency: second run is a strict no-op.
    let second = migrate_legacy_workspace_cwds(&store, &nexus_home, Some(&home))
        .await
        .unwrap();
    assert!(second.already_migrated);
    assert_eq!(second.promoted, 0);
    assert_eq!(second.scrubbed, 0);
    assert!(second.entries.is_empty());

    // Verify migration action variants match report.
    assert!(report
        .entries
        .iter()
        .any(|e| e.runtime_id == "s_agy_1"
            && e.action == WorkspaceCwdMigrationAction::PromotedAgyAddDir));
    assert!(report.entries.iter().any(|e| e.runtime_id == "s_codex_1"
        && e.action == WorkspaceCwdMigrationAction::ScrubbedInternalFallback));
    assert!(report.entries.iter().any(|e| e.runtime_id == "s_claude_1"
        && e.action == WorkspaceCwdMigrationAction::DeferredClaudeTranscriptPreserved));

    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn claude_transcript_adoption_is_non_destructive_and_fails_closed_on_divergence() {
    let root = temp_dir("claude-adopt");
    let src = root.join("src.jsonl");
    let dst = root.join("dest-dir/dst.jsonl");
    let content = b"{\"type\":\"assistant\",\"text\":\"preserved\"}\n";
    std::fs::write(&src, content).unwrap();

    // 1. Clean copy preserves source intact.
    assert_eq!(
        adopt_claude_legacy_transcript_safely(&src, &dst).unwrap(),
        ClaudeTranscriptAdoptionOutcome::Copied
    );
    assert!(src.exists(), "source transcript must NEVER be deleted");
    assert_eq!(std::fs::read(&dst).unwrap(), content);

    // 2. Identical destination is idempotent.
    assert_eq!(
        adopt_claude_legacy_transcript_safely(&src, &dst).unwrap(),
        ClaudeTranscriptAdoptionOutcome::AlreadyPresentIdentical
    );

    // 3. Divergent destination fails closed without overwriting.
    let divergent = b"{\"type\":\"assistant\",\"text\":\"DIFFERENT\"}\n";
    std::fs::write(&dst, divergent).unwrap();
    let err = adopt_claude_legacy_transcript_safely(&src, &dst).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&dst).unwrap(), divergent);

    // 4. Symlink source is rejected fail-closed.
    #[cfg(unix)]
    {
        let link = root.join("link.jsonl");
        std::os::unix::fs::symlink(&src, &link).unwrap();
        let dst2 = root.join("dest-dir/dst2.jsonl");
        let err = adopt_claude_legacy_transcript_safely(&link, &dst2).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(!dst2.exists());
    }

    let _ = std::fs::remove_dir_all(&root);
}
