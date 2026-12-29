use super::*;

fn tempdir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-codex-bridge-unit-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ));
    std::fs::create_dir_all(&dir).expect("create tempdir");
    dir
}

#[test]
fn read_thread_id_from_rollout_reads_first_line_payload_id() {
    let dir = tempdir("read");
    let rollout = dir.join("rollout-test.jsonl");
    std::fs::write(
        &rollout,
        "{\"payload\":{\"id\":\"thread-123\"}}\n{\"payload\":{\"id\":\"other\"}}\n",
    )
    .expect("write rollout");

    assert_eq!(
        read_thread_id_from_rollout(&rollout).as_deref(),
        Some("thread-123")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn newest_rollout_walks_recursively_and_ignores_non_rollouts() {
    let dir = tempdir("newest");
    let old_dir = dir.join("a");
    let new_dir = dir.join("b").join("c");
    std::fs::create_dir_all(&old_dir).expect("create old dir");
    std::fs::create_dir_all(&new_dir).expect("create new dir");
    let old = old_dir.join("rollout-old.jsonl");
    let new = new_dir.join("rollout-new.jsonl");
    std::fs::write(&old, "{}\n").expect("write old");
    std::thread::sleep(Duration::from_millis(5));
    std::fs::write(dir.join("not-rollout.jsonl"), "{}\n").expect("write ignored");
    std::thread::sleep(Duration::from_millis(5));
    std::fs::write(&new, "{}\n").expect("write new");

    assert_eq!(newest_rollout(&dir).as_deref(), Some(new.as_path()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn adaptive_resume_timeout_keeps_base_for_missing_and_small_rollouts() {
    let base = Duration::from_secs(30);
    for bytes in [
        None,
        Some(0),
        Some(10 * 1024 * 1024),
        Some(64 * 1024 * 1024),
    ] {
        assert_eq!(
            adaptive_resume_timeout_for_rollout_bytes(base, bytes),
            base,
            "RPC timeout for {bytes:?} must stay at base"
        );
        assert_eq!(
            adaptive_revive_attempt_timeout_for_rollout_bytes(base, bytes),
            base,
            "attempt timeout for {bytes:?} must stay at base"
        );
    }

    // Custom fast test timeout must also remain unchanged for small/missing rollouts.
    let fast_base = Duration::from_millis(1_500);
    assert_eq!(
        adaptive_revive_attempt_timeout_for_rollout_bytes(fast_base, None),
        fast_base
    );
    assert_eq!(
        adaptive_revive_attempt_timeout_for_rollout_bytes(fast_base, Some(1024)),
        fast_base
    );
}

#[test]
fn adaptive_resume_timeout_scales_for_large_rollouts_and_respects_cap() {
    let base = Duration::from_secs(30);
    let mib = 1024 * 1024;
    let rollout_1_3_gb = 1_300 * mib;
    let rollout_1_6_gb = 1_600 * mib;
    let rollout_10_gb = 10 * 1024 * mib;

    let rpc_1_3 = adaptive_resume_timeout_for_rollout_bytes(base, Some(rollout_1_3_gb));
    let revive_timeout_1_3_gb =
        adaptive_revive_attempt_timeout_for_rollout_bytes(base, Some(rollout_1_3_gb));
    assert!(
        rpc_1_3 > Duration::from_secs(90) && rpc_1_3 <= ADAPTIVE_RESUME_MAX_TIMEOUT,
        "1.3 GiB RPC timeout should scale above 90s within cap, got {rpc_1_3:?}"
    );
    assert!(
        revive_timeout_1_3_gb > rpc_1_3 && revive_timeout_1_3_gb <= ADAPTIVE_ATTEMPT_MAX_TIMEOUT,
        "1.3 GiB attempt timeout must include startup headroom over RPC timeout, got {revive_timeout_1_3_gb:?} vs {rpc_1_3:?}"
    );

    let rpc_1_6 = adaptive_resume_timeout_for_rollout_bytes(base, Some(rollout_1_6_gb));
    let revive_timeout_1_6_gb =
        adaptive_revive_attempt_timeout_for_rollout_bytes(base, Some(rollout_1_6_gb));
    assert!(rpc_1_6 > rpc_1_3);
    assert!(revive_timeout_1_6_gb > revive_timeout_1_3_gb);
    assert!(revive_timeout_1_6_gb > rpc_1_6);

    assert_eq!(
        adaptive_resume_timeout_for_rollout_bytes(base, Some(rollout_10_gb)),
        ADAPTIVE_RESUME_MAX_TIMEOUT
    );
    assert_eq!(
        adaptive_revive_attempt_timeout_for_rollout_bytes(base, Some(rollout_10_gb)),
        ADAPTIVE_ATTEMPT_MAX_TIMEOUT
    );
    assert_eq!(
        adaptive_resume_timeout_for_rollout_bytes(base, Some(u64::MAX)),
        ADAPTIVE_RESUME_MAX_TIMEOUT
    );
    assert_eq!(
        adaptive_revive_attempt_timeout_for_rollout_bytes(base, Some(u64::MAX)),
        ADAPTIVE_ATTEMPT_MAX_TIMEOUT
    );
}

#[test]
fn recommended_revive_timeout_scales_from_rollout_file_size_without_migrating() {
    let root = tempdir("adaptive-rollout");
    let canonical = root.join("canonical-home");
    let legacy_session_dir = root.join("codex-sessions").join("s_adaptive");
    let legacy_home = legacy_session_dir.join("codex-home");
    let legacy_sessions = legacy_home.join("sessions");
    std::fs::create_dir_all(canonical.join("sessions")).expect("canonical sessions");
    std::fs::create_dir_all(&legacy_sessions).expect("legacy sessions");

    let small_rollout = legacy_sessions.join("rollout-small.jsonl");
    std::fs::write(&small_rollout, "{\"payload\":{\"id\":\"thread-small\"}}\n")
        .expect("write small rollout");

    let large_rollout = legacy_sessions.join("rollout-large.jsonl");
    {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&large_rollout)
            .expect("open large rollout");
        f.write_all(b"{\"payload\":{\"id\":\"thread-large\"}}\n")
            .expect("write header");
        f.set_len(1_400 * 1024 * 1024).expect("set sparse length");
    }

    let base = Duration::from_secs(30);
    assert_eq!(
        recommended_revive_timeout_in(
            base,
            &legacy_session_dir,
            Some(&canonical),
            "thread-missing",
            &[legacy_home.clone()],
        ),
        base,
        "missing rollout must stay at base timeout"
    );
    assert_eq!(
        recommended_revive_timeout_in(
            base,
            &legacy_session_dir,
            Some(&canonical),
            "thread-small",
            &[legacy_home.clone()],
        ),
        base,
        "small rollout must stay at base timeout"
    );
    let large_budget = recommended_revive_timeout_in(
        base,
        &legacy_session_dir,
        Some(&canonical),
        "thread-large",
        &[legacy_home],
    );
    assert!(
        large_budget > Duration::from_secs(100) && large_budget <= ADAPTIVE_ATTEMPT_MAX_TIMEOUT,
        "1.4 GiB rollout must scale cleanly within cap, got {large_budget:?}"
    );
    assert!(
        !canonical
            .join("sessions")
            .join("rollout-large.jsonl")
            .exists(),
        "read-only timeout recommendation must never migrate rollouts"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn codex_app_server_start_fails_fast_when_child_exits() {
    let root = tempdir("child-exit-fast-fail");
    let session_dir = root.join("session");
    let codex_home = root.join("codex-home");
    std::fs::create_dir_all(&session_dir).expect("session dir");
    std::fs::create_dir_all(&codex_home).expect("codex home");

    let started = std::time::Instant::now();
    let err = CodexAppServer::start(SupervisorOpts {
        codex_exe: "false".to_string(),
        session_dir,
        codex_home: Some(codex_home),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: Vec::new(),
    })
    .await
    .err()
    .expect("exiting child must fail startup");
    let elapsed = started.elapsed();

    assert!(
        matches!(err, CodexRpcError::Connect(ref msg) if msg.contains("exited before becoming ready")),
        "expected fast-fail child exit Connect error, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "exiting child must fail fast instead of waiting 30s; took {elapsed:?}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn wait_for_owned_child_exit_fires_promptly_when_child_exits() {
    let child = tokio::process::Command::new("sh")
        .args(["-c", "sleep 0.05; exit 1"])
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .expect("spawn short-lived child");
    let mut server = ServerRef::Exclusive(CodexAppServer {
        sock: PathBuf::new(),
        codex_home: PathBuf::new(),
        child: Some(child),
        process_ledger: None,
        process_start_time: None,
        pid_file: None,
        pid_file_identity: None,
        socket_identity: None,
        detached: false,
        scope_unit: None,
        adopted_witness: None,
    });
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(3), wait_for_server_exit(&mut server))
        .await
        .expect("wait_for_server_exit must observe child exit promptly");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "child exit should be detected promptly, took {:?}",
        started.elapsed()
    );
    let ServerRef::Exclusive(mut server) = server else {
        unreachable!("the fixture owns an exclusive server");
    };
    server.shutdown().await;
}
