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
            // No endpoint or sidecar was created for this synthetic retired handle.
            sock: PathBuf::new(),
            codex_home: PathBuf::new(),
            pid_file: None,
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
