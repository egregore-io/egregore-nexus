//! Regression tests for T-1864 / T-1865: ONE `CODEX_HOME` per Codex session across all launch
//! paths (headless ACP and headed, proxy ON and OFF), hard rule against mutating host `~/.codex`,
//! idempotent boot migration leaving old synthetic dirs untouched on disk, and `<1s` startup with
//! a large `sessions/` tree.

use nexus_agent::{Adapter as _, LaunchCtx};
use nexus_contracts::SessionId;
use nexus_harness_codex::rollout_trim::sync_codex_state_sqlite_into_isolated_home;
use nexus_harness_codex::skill::{
    is_legacy_synthetic_codex_home, is_nexus_managed_codex_home, merge_codex_home_skills,
    resolve_and_prepare_single_codex_home,
};
use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
use nexus_harness_codex::CodexAdapter;
use nexus_store::Store;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const FAKE_HARNESS: &str = env!("CARGO_BIN_EXE_codex_fake_acp_agent");

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-codex-home-{label}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn sorted_dir_entries(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir)
        .expect("read_dir")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

async fn seed_state_sqlite(
    db_path: &Path,
    backfill_status: &str,
    threads: &[(&str, &str)],
    leave_wal_uncheckpointed: bool,
) {
    let db = libsql::Builder::new_local(db_path)
        .build()
        .await
        .expect("open test state sqlite");
    let conn = db.connect().expect("connect test state sqlite");
    let _ = conn.execute("PRAGMA journal_mode = WAL", ()).await;
    conn.execute(
        "CREATE TABLE IF NOT EXISTS backfill_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            status TEXT NOT NULL,
            last_watermark TEXT,
            last_success_at INTEGER,
            updated_at INTEGER NOT NULL
        )",
        (),
    )
    .await
    .expect("create backfill_state");
    conn.execute(
        "CREATE TABLE IF NOT EXISTS threads (
            id TEXT PRIMARY KEY,
            model_provider TEXT NOT NULL
        )",
        (),
    )
    .await
    .expect("create threads");
    conn.execute("DELETE FROM backfill_state", ())
        .await
        .expect("clear backfill_state");
    conn.execute(
        "INSERT INTO backfill_state (id, status, last_watermark, last_success_at, updated_at)
         VALUES (1, ?1, NULL, 1777656961, 1797874488)",
        libsql::params![backfill_status],
    )
    .await
    .expect("insert backfill_state");
    conn.execute("DELETE FROM threads", ())
        .await
        .expect("clear threads");
    for (tid, provider) in threads {
        conn.execute(
            "INSERT INTO threads (id, model_provider) VALUES (?1, ?2)",
            libsql::params![*tid, *provider],
        )
        .await
        .expect("insert thread");
    }
    if !leave_wal_uncheckpointed {
        let _ = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)", ()).await;
    }
}

async fn read_backfill_status_and_thread_count(db_path: &Path) -> (Option<String>, i64) {
    let db = libsql::Builder::new_local(db_path)
        .build()
        .await
        .expect("open state sqlite for verification");
    let conn = db.connect().expect("connect state sqlite for verification");
    let status = conn
        .query("SELECT status FROM backfill_state WHERE id = 1", ())
        .await
        .expect("query backfill_state")
        .next()
        .await
        .expect("read backfill_state row")
        .and_then(|r| r.get::<String>(0).ok());
    let count = conn
        .query("SELECT COUNT(*) FROM threads", ())
        .await
        .expect("query threads count")
        .next()
        .await
        .expect("read threads count row")
        .and_then(|r| r.get::<i64>(0).ok())
        .unwrap_or(0);
    (status, count)
}

fn populate_large_sessions_dir(codex_home: &Path, count: usize) {
    let day_dir = codex_home.join("sessions/2026/12/21");
    std::fs::create_dir_all(&day_dir).expect("create sessions day dir");
    for i in 0..count {
        let p = day_dir.join(format!("rollout-2026-12-21T00-00-00-thread-{i:04}.jsonl"));
        std::fs::write(
            &p,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"thread-{i:04}\",\"model_provider\":\"nexus_proxy\"}}}}\n"
            ),
        )
        .expect("write dummy rollout");
    }
}

#[tokio::test]
async fn hard_rule_never_writes_into_host_codex_home() {
    let root = temp_dir("host-immutable");
    let nexus_home = root.join("nexus-home");
    let host_codex = root.join("host-home/.codex");
    std::fs::create_dir_all(host_codex.join("skills/user-skill")).unwrap();
    std::fs::write(
        host_codex.join("skills/user-skill/SKILL.md"),
        "# user skill\n",
    )
    .unwrap();
    std::fs::write(host_codex.join("config.toml"), "model = \"gpt-5.4\"\n").unwrap();
    populate_large_sessions_dir(&host_codex, 200);
    seed_state_sqlite(
        &host_codex.join("state_5.sqlite"),
        "complete",
        &[("thread-host-1", "openai")],
        false,
    )
    .await;

    assert!(
        !is_nexus_managed_codex_home(&host_codex, &nexus_home),
        "host ~/.codex must NEVER be classified as Nexus-managed"
    );

    let host_entries_before = sorted_dir_entries(&host_codex);
    let host_skills_before = sorted_dir_entries(&host_codex.join("skills"));
    let host_config_before = std::fs::read(host_codex.join("config.toml")).unwrap();

    // Test both explicit candidate == host ~/.codex and candidate == None.
    for (sid, cand) in [
        ("s_host_explicit", Some(host_codex.as_path())),
        ("s_host_default", None),
    ] {
        let resolved = resolve_and_prepare_single_codex_home(
            &nexus_home,
            Some(sid),
            cand,
            Some(&host_codex),
            &[],
        )
        .expect("resolve_and_prepare_single_codex_home");
        let expected_home = nexus_home
            .join("codex-sessions")
            .join(sid)
            .join("codex-home");
        assert_eq!(resolved.codex_home, expected_home);
        assert_eq!(
            resolved.state_source_home.as_deref(),
            Some(host_codex.as_path())
        );
        assert!(
            !nexus_home.join("runtime/codex-sessions").exists(),
            "must never create legacy runtime/codex-sessions second layer"
        );
        sync_codex_state_sqlite_into_isolated_home(
            &host_codex,
            &resolved.codex_home,
            Some("thread-host-1"),
        )
        .await
        .expect("WAL-safe VACUUM INTO from host ~/.codex");

        let dst_state = resolved.codex_home.join("state_5.sqlite");
        let dst_meta = std::fs::symlink_metadata(&dst_state).unwrap();
        assert!(dst_meta.is_file() && !dst_meta.file_type().is_symlink());
        let (status, count) = read_backfill_status_and_thread_count(&dst_state).await;
        assert_eq!(status.as_deref(), Some("complete"));
        assert_eq!(count, 1);
        assert!(resolved
            .codex_home
            .join("skills/user-skill/SKILL.md")
            .exists());
    }

    // Verify host ~/.codex was NEVER mutated (no nexus-bus skill, no extra files, config intact).
    assert!(!host_codex.join("skills/nexus-bus").exists());
    assert_eq!(
        sorted_dir_entries(&host_codex.join("skills")),
        host_skills_before
    );
    assert_eq!(sorted_dir_entries(&host_codex), host_entries_before);
    assert_eq!(
        std::fs::read(host_codex.join("config.toml")).unwrap(),
        host_config_before
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn all_four_launch_paths_resolve_one_codex_home_with_complete_state_under_1s() {
    use std::os::unix::fs::PermissionsExt as _;

    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let root = temp_dir("four-paths");
    let nexus_home = root.join("nexus-home");
    let host_home = root.join("host-home");
    let host_codex = host_home.join(".codex");
    let cwd = root.join("workspace");
    std::fs::create_dir_all(&host_codex).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::write(host_codex.join("config.toml"), "model = \"gpt-5.4\"\n").unwrap();
    populate_large_sessions_dir(&host_codex, 1000);
    let thread_id = "01a273a1-f10c-7be0-a26e-474f5f489454";
    let raw_load = serde_json::json!({
        "sessionId": thread_id,
        "models": {
            "currentModelId": "gpt-5.4",
            "availableModels": [{"modelId": "gpt-5.4", "name": "GPT 5.4"}]
        },
        "configOptions": [{
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": "gpt-5.4",
            "options": [{"value": "gpt-5.4", "name": "GPT 5.4"}]
        }]
    })
    .to_string();
    seed_state_sqlite(
        &host_codex.join("state_5.sqlite"),
        "complete",
        &[(thread_id, "nexus_proxy")],
        true,
    )
    .await;

    // Wrapper around codex_fake_acp_agent that records CODEX_HOME and asserts state_5.sqlite
    // exists as a private file + sessions/ exists before ACP initialize.
    let wrapper = root.join("verify-codex-acp.sh");
    let marker = root.join("verified-codex-home.txt");
    let script = format!(
        "#!/bin/sh\nset -eu\n[ -n \"${{CODEX_HOME:-}}\" ]\n[ -f \"$CODEX_HOME/state_5.sqlite\" ]\n[ ! -L \"$CODEX_HOME/state_5.sqlite\" ]\n[ -d \"$CODEX_HOME/sessions\" ]\n[ -f \"$CODEX_HOME/skills/nexus-bus/SKILL.md\" ]\nprintf '%s' \"$CODEX_HOME\" > '{}'\nexec '{}' \"$@\"\n",
        marker.display(),
        FAKE_HARNESS
    );
    std::fs::write(&wrapper, script).unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let prev_nexus_home = std::env::var_os("NEXUS_HOME");
    let prev_host_home = std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME");
    std::env::set_var("NEXUS_HOME", &nexus_home);
    std::env::set_var("NEXUS_ACCOUNTS_HOST_HOME", &host_home);

    // ── Path 1: Headless ACP + Proxy ON (codex-home-proxied in-place, ZERO second layer) ──
    let proxied_home = nexus_home.join("codex-sessions/s_acp_proxy_on/codex-home-proxied");
    std::fs::create_dir_all(&proxied_home).unwrap();
    std::os::unix::fs::symlink(host_codex.join("sessions"), proxied_home.join("sessions")).unwrap();
    std::os::unix::fs::symlink(
        host_codex.join("config.toml"),
        proxied_home.join("config.toml"),
    )
    .unwrap();
    sync_codex_state_sqlite_into_isolated_home(&host_codex, &proxied_home, Some(thread_id))
        .await
        .unwrap();

    let adapter1 = CodexAdapter::new(LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_SESSION_ID".into(), "s_acp_proxy_on".into()),
            (
                "CODEX_HOME".into(),
                proxied_home.to_string_lossy().into_owned(),
            ),
            (
                "NEXUS_CODEX_ACP_CMD".into(),
                wrapper.to_string_lossy().into_owned(),
            ),
            ("NEXUS_CODEX_BIN".into(), "/bin/true".into()),
            ("FAKE_ACP_RAW_LOAD".into(), raw_load.clone()),
        ],
        ..Default::default()
    });
    let t1 = Instant::now();
    adapter1
        .resume(thread_id)
        .await
        .expect("Path 1 (ACP + Proxy ON) must succeed");
    assert!(
        t1.elapsed() < Duration::from_secs(1),
        "Path 1 took {:?}, expected < 1s",
        t1.elapsed()
    );
    assert_eq!(
        PathBuf::from(std::fs::read_to_string(&marker).unwrap()),
        proxied_home,
        "Path 1 must use codex-home-proxied directly as the ONE CODEX_HOME"
    );
    assert!(
        !nexus_home
            .join("runtime/codex-sessions/s_acp_proxy_on")
            .exists(),
        "Path 1 must NOT create a second runtime/codex-sessions wrapper"
    );
    adapter1.kill().await;

    // ── Path 2a: Headless ACP + Proxy OFF (per-account isolated home in-place) ──
    let acct_home = nexus_home.join("accounts/codex/acct-1");
    std::fs::create_dir_all(&acct_home).unwrap();
    std::os::unix::fs::symlink(host_codex.join("sessions"), acct_home.join("sessions")).unwrap();
    // Pre-seed an aborted 'running' stub to verify automatic healing on launch.
    seed_state_sqlite(&acct_home.join("state_5.sqlite"), "running", &[], true).await;

    let adapter2a = CodexAdapter::new(LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_SESSION_ID".into(), "s_acp_acct".into()),
            (
                "CODEX_HOME".into(),
                acct_home.to_string_lossy().into_owned(),
            ),
            (
                "NEXUS_CODEX_ACP_CMD".into(),
                wrapper.to_string_lossy().into_owned(),
            ),
            ("NEXUS_CODEX_BIN".into(), "/bin/true".into()),
            ("FAKE_ACP_RAW_LOAD".into(), raw_load.clone()),
        ],
        ..Default::default()
    });
    let t2a = Instant::now();
    adapter2a
        .resume(thread_id)
        .await
        .expect("Path 2a (ACP + Proxy OFF per-account) must succeed");
    assert!(
        t2a.elapsed() < Duration::from_secs(1),
        "Path 2a took {:?}, expected < 1s",
        t2a.elapsed()
    );
    assert_eq!(
        PathBuf::from(std::fs::read_to_string(&marker).unwrap()),
        acct_home
    );
    let (st2a, cnt2a) =
        read_backfill_status_and_thread_count(&acct_home.join("state_5.sqlite")).await;
    assert_eq!(st2a.as_deref(), Some("complete"));
    assert_eq!(cnt2a, 1);
    adapter2a.kill().await;

    // ── Path 2b: Headless ACP + Proxy OFF (host ~/.codex fallback -> one session home) ──
    let adapter2b = CodexAdapter::new(LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_SESSION_ID".into(), "s_acp_host_fallback".into()),
            (
                "NEXUS_CODEX_ACP_CMD".into(),
                wrapper.to_string_lossy().into_owned(),
            ),
            ("NEXUS_CODEX_BIN".into(), "/bin/true".into()),
            ("FAKE_ACP_RAW_LOAD".into(), raw_load.clone()),
        ],
        ..Default::default()
    });
    let t2b = Instant::now();
    adapter2b
        .resume(thread_id)
        .await
        .expect("Path 2b (ACP + Proxy OFF host fallback) must succeed");
    assert!(
        t2b.elapsed() < Duration::from_secs(1),
        "Path 2b took {:?}, expected < 1s",
        t2b.elapsed()
    );
    let expected_2b = nexus_home.join("codex-sessions/s_acp_host_fallback/codex-home");
    assert_eq!(
        PathBuf::from(std::fs::read_to_string(&marker).unwrap()),
        expected_2b
    );
    assert!(
        !host_codex.join("skills/nexus-bus").exists(),
        "Path 2b must never write into host ~/.codex"
    );
    adapter2b.kill().await;

    // ── Path 3: Headed + Proxy ON (codex-home-proxied in-place) ──
    let headed_proxied = nexus_home.join("codex-sessions/s_headed_proxy_on/codex-home-proxied");
    std::fs::create_dir_all(&headed_proxied).unwrap();
    merge_codex_home_skills(&headed_proxied, Some(&host_codex), &[]).unwrap();
    sync_codex_state_sqlite_into_isolated_home(&host_codex, &headed_proxied, Some(thread_id))
        .await
        .unwrap();
    assert!(headed_proxied.join("skills/nexus-bus/SKILL.md").exists());
    let (st3, cnt3) =
        read_backfill_status_and_thread_count(&headed_proxied.join("state_5.sqlite")).await;
    assert_eq!(st3.as_deref(), Some("complete"));
    assert_eq!(cnt3, 1);

    // ── Path 4: Headed + Proxy OFF (per-account in-place & host fallback single session home) ──
    let headed_acct = nexus_home.join("accounts/codex/acct-headed");
    std::fs::create_dir_all(&headed_acct).unwrap();
    let res4a = resolve_and_prepare_single_codex_home(
        &nexus_home,
        Some("s_headed_acct"),
        Some(&headed_acct),
        Some(&host_codex),
        &[],
    )
    .unwrap();
    assert_eq!(res4a.codex_home, headed_acct);
    assert!(
        !nexus_home
            .join("codex-sessions/s_headed_acct/codex-home-session")
            .exists(),
        "Headed Proxy OFF with per-account home must NOT create codex-home-session wrapper"
    );
    sync_codex_state_sqlite_into_isolated_home(&host_codex, &res4a.codex_home, None)
        .await
        .unwrap();
    let (st4a, _) =
        read_backfill_status_and_thread_count(&res4a.codex_home.join("state_5.sqlite")).await;
    assert_eq!(st4a.as_deref(), Some("complete"));

    let res4b = resolve_and_prepare_single_codex_home(
        &nexus_home,
        Some("s_headed_host"),
        None,
        Some(&host_codex),
        &[],
    )
    .unwrap();
    assert_eq!(
        res4b.codex_home,
        nexus_home.join("codex-sessions/s_headed_host/codex-home")
    );
    sync_codex_state_sqlite_into_isolated_home(&host_codex, &res4b.codex_home, None)
        .await
        .unwrap();
    let (st4b, _) =
        read_backfill_status_and_thread_count(&res4b.codex_home.join("state_5.sqlite")).await;
    assert_eq!(st4b.as_deref(), Some("complete"));

    // Global invariant: zero legacy runtime/codex-sessions dirs created across all 4 paths.
    assert!(!nexus_home.join("runtime/codex-sessions").exists());
    assert!(!host_codex.join("skills/nexus-bus").exists());

    // Restore env.
    if let Some(prev) = prev_nexus_home {
        std::env::set_var("NEXUS_HOME", prev);
    } else {
        std::env::remove_var("NEXUS_HOME");
    }
    if let Some(prev) = prev_host_home {
        std::env::set_var("NEXUS_ACCOUNTS_HOST_HOME", prev);
    } else {
        std::env::remove_var("NEXUS_ACCOUNTS_HOST_HOME");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn boot_migration_is_idempotent_preserves_old_dirs_and_null_re_resolves() {
    let root = temp_dir("migration");
    let nexus_home = root.join("nexus-home");
    let host_codex = root.join("host-home/.codex");
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(&host_codex).unwrap();

    // Legacy synthetic dirs on disk with sentinel files (must NEVER be deleted by migration).
    let legacy_a = nexus_home.join("runtime/codex-sessions/s_mig_a/codex-home");
    let proxied_a = nexus_home.join("codex-sessions/s_mig_a/codex-home-proxied");
    let legacy_b = nexus_home.join("runtime/codex-sessions/s_mig_b/codex-home");
    let canonical_c = nexus_home.join("codex-sessions/s_mig_c/codex-home-proxied");
    for d in [&legacy_a, &proxied_a, &legacy_b, &canonical_c] {
        std::fs::create_dir_all(d).unwrap();
    }
    std::fs::write(legacy_a.join("keep.txt"), "do-not-delete-a").unwrap();
    std::fs::write(legacy_b.join("keep.txt"), "do-not-delete-b").unwrap();

    assert!(is_legacy_synthetic_codex_home(&legacy_a, &nexus_home));
    assert!(!is_legacy_synthetic_codex_home(&proxied_a, &nexus_home));

    let store = Store::open(":memory:").await.expect("open store");
    store.migrate().await.expect("migrate store");
    let repo = CodexRuntimeStateRepo::new(&store);
    for (sid, home) in [
        ("s_mig_a", &legacy_a),
        ("s_mig_b", &legacy_b),
        ("s_mig_c", &canonical_c),
    ] {
        repo.upsert_launch(CodexRuntimeLaunch {
            runtime_id: SessionId(sid.into()),
            codex_thread_id: Some(format!("thr_{sid}")),
            codex_home: home.clone(),
            app_server_sock: nexus_home.join(format!("codex-sessions/{sid}/app.sock")),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .expect("upsert launch");
    }

    // First run migrates rows A and B; leaves C untouched.
    let migrated_first = repo
        .migrate_legacy_synthetic_codex_homes(&nexus_home)
        .await
        .expect("first migration");
    assert_eq!(migrated_first, 2);

    let row_a = repo
        .find_by_runtime_id(&SessionId("s_mig_a".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_a.codex_home.as_deref(), Some(proxied_a.as_path()));

    let row_b = repo
        .find_by_runtime_id(&SessionId("s_mig_b".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_b.codex_home, None);

    let row_c = repo
        .find_by_runtime_id(&SessionId("s_mig_c".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_c.codex_home.as_deref(), Some(canonical_c.as_path()));

    // Old dirs MUST remain untouched on disk.
    assert_eq!(
        std::fs::read_to_string(legacy_a.join("keep.txt")).unwrap(),
        "do-not-delete-a"
    );
    assert_eq!(
        std::fs::read_to_string(legacy_b.join("keep.txt")).unwrap(),
        "do-not-delete-b"
    );

    // Second run is strictly idempotent (0 rows updated).
    let migrated_second = repo
        .migrate_legacy_synthetic_codex_homes(&nexus_home)
        .await
        .expect("second migration");
    assert_eq!(migrated_second, 0);

    // A NULL row (row_b) re-resolves cleanly to the exact same single home across launches.
    let first_home = resolve_and_prepare_single_codex_home(
        &nexus_home,
        Some("s_mig_b"),
        row_b.codex_home.as_deref(),
        Some(&host_codex),
        &[],
    )
    .unwrap();
    let second_home = resolve_and_prepare_single_codex_home(
        &nexus_home,
        Some("s_mig_b"),
        Some(&first_home.codex_home),
        Some(&host_codex),
        &[],
    )
    .unwrap();
    assert_eq!(
        first_home.codex_home,
        nexus_home.join("codex-sessions/s_mig_b/codex-home")
    );
    assert_eq!(second_home.codex_home, first_home.codex_home);

    let _ = std::fs::remove_dir_all(&root);
}
