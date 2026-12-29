use super::*;

/// Model numeric group-id reuse after wait: the old ledger now names an unrelated live
/// process group. Both termination paths must rely on the owned child, even with a ledger.
#[tokio::test]
async fn reaped_root_never_signals_reused_group() {
    for drop_path in [false, true] {
        let mut unrelated = tokio::process::Command::new("sleep")
            .arg("30")
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pgid = unrelated.id().unwrap();
        let stale = Some(RuntimeProcessIds {
            os_pid: pgid,
            os_pgid: pgid,
        });
        let mut child = tokio::process::Command::new("true")
            .process_group(0)
            .spawn()
            .unwrap();
        child.wait().await.unwrap();
        assert!(child.id().is_none());
        let server = CodexAppServer {
            child: Some(child),
            process_ledger: stale,
            process_start_time: None,
            // No endpoint or sidecar was created for this synthetic retired handle.
            sock: PathBuf::new(),
            codex_home: PathBuf::new(),
            pid_file: None,
            pid_file_identity: None,
            socket_identity: None,
            detached: false,
            scope_unit: None,
            adopted_witness: None,
        };
        if drop_path {
            drop(server);
        } else {
            server.shutdown().await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            unrelated.try_wait().unwrap().is_none(),
            "unrelated owner received a cleanup signal"
        );
        unrelated.kill().await.unwrap();
    }
}

/// R4 control: a non-scoped adopted root that exits promptly on SIGTERM while a same-PGID
/// grandchild traps SIGTERM must trigger SIGKILL escalation on `-pgid` and terminate the
/// grandchild without signaling unrelated process groups.
#[tokio::test]
async fn adopted_terminate_owner_escalates_sigkill_for_term_ignoring_grandchild_and_spares_unrelated(
) {
    use std::os::unix::process::CommandExt as _;

    let mut unrelated = tokio::process::Command::new("sleep")
        .arg("60")
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let unrelated_pid = unrelated.id().unwrap();

    let dir = std::env::temp_dir().join(format!(
        "nexus-adopted-grandchild-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let grandchild_pid_file = dir.join("grandchild.pid");

    let mut root_cmd = std::process::Command::new("sh");
    root_cmd
        .args([
            "-c",
            "sh -c 'trap \"\" TERM; echo $$ > \"$1\"; while :; do sleep 1; done' _ \"$1\" </dev/null >/dev/null 2>&1 & trap 'exit 0' TERM; while :; do sleep 1; done",
            "_",
            grandchild_pid_file.to_str().unwrap(),
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .process_group(0);
    let mut root = root_cmd.spawn().unwrap();
    let root_pid = root.id();

    let wait_deadline = std::time::Instant::now() + Duration::from_secs(3);
    let grandchild_pid: u32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&grandchild_pid_file) {
            if let Ok(pid) = raw.trim().parse::<u32>() {
                break pid;
            }
        }
        assert!(
            std::time::Instant::now() < wait_deadline,
            "grandchild did not write pid file in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    };

    let root_ident = process_identity_for_pid(root_pid).expect("root identity");
    let grandchild_ident = process_identity_for_pid(grandchild_pid).expect("grandchild identity");
    assert_eq!(grandchild_ident.ids.os_pgid, root_ident.ids.os_pgid);
    assert_ne!(unrelated_pid, root_ident.ids.os_pgid);

    // Reap the root as soon as it exits on SIGTERM (simulating init/subreaper reaping a detached
    // adopted root) so /proc/<root>/stat disappears while the grandchild stays alive in -pgid.
    let reaper = std::thread::spawn(move || {
        let _ = root.wait();
    });

    let mut server = CodexAppServer {
        sock: PathBuf::new(),
        codex_home: PathBuf::new(),
        child: None,
        process_ledger: Some(root_ident.ids),
        process_start_time: root_ident.start_time_ticks,
        pid_file: None,
        pid_file_identity: None,
        socket_identity: None,
        detached: false,
        scope_unit: None,
        adopted_witness: Some(AdoptedProcessWitness {
            ids: root_ident.ids,
            start_time_ticks: root_ident.start_time_ticks,
        }),
    };

    server.terminate_owner().await;
    let _ = reaper.join();

    assert!(
        !process_identity_for_pid(grandchild_pid).is_some_and(|ident| ident.is_live),
        "SIGTERM-ignoring grandchild in same PGID must be terminated via SIGKILL escalation"
    );
    assert!(
        unrelated.try_wait().unwrap().is_none(),
        "unrelated process group must never be signaled"
    );

    let _ = unrelated.kill().await;
    let _ = std::fs::remove_dir_all(&dir);
}
