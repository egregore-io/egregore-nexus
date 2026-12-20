//! T-1900: a second daemon must never signal PIDs copied from the first home.
#![cfg(target_os = "linux")]

use nexus_common::process_ids::runtime_process_ids_for_pid;
use nexus_store::{
    repos::{AgentRuntimes, Agents, DaemonState, NewAgent, NewAgentRuntime},
    Store,
};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::process::{Child, Command};

fn command(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_nexus"));
    cmd.env_clear()
        .env("HOME", home)
        .env("NEXUS_HOME", home)
        .env("NEXUS_NO_SYSTEMD_SCOPE", "1")
        .env("NEXUS_NO_AUTOSTART", "1")
        .env("NEXUS_NO_SETUP", "1")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .kill_on_drop(true)
        .stdin(Stdio::null());
    cmd
}

async fn boot(home: &Path) -> Child {
    let mut child = command(home)
        .args(["daemon", "run"])
        .process_group(0)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(child.try_wait().unwrap().is_none(), "scratch daemon exited");
            // IPC binds after the boot ledger sweep. The status command requires
            // operator authority that a synthetic, credential-free home lacks.
            if tokio::net::UnixStream::connect(home.join("daemon-ipc.sock"))
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("scratch daemon never bound IPC");
    child
}

#[tokio::test]
async fn boot_ledger_copied_home_spares_running_source() {
    let original = tempfile::tempdir().unwrap();
    let replica = tempfile::tempdir().unwrap();
    let mut first = boot(original.path()).await;
    // The synthetic ledger points directly at our own disposable daemon's
    // group leader. Any blind group signal would kill the original daemon.
    let ids = runtime_process_ids_for_pid(first.id().unwrap()).unwrap();
    assert_eq!(ids.os_pid, ids.os_pgid);
    let db = original.path().join("nexus.db");
    assert!(db.is_file());
    let store = Store::open(db.to_str().unwrap()).await.unwrap();
    let state = DaemonState::new(&store);
    let epoch = state.boot_epoch().await.unwrap().unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_fixture".into(),
            project: "default".into(),
            name: Some("fixture".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let runtimes = AgentRuntimes::new(&store);
    runtimes
        .create(NewAgentRuntime {
            runtime_id: "s_fixture".into(),
            agent_id: "a_fixture".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some("offline".into()),
            active: false,
        })
        .await
        .unwrap();
    runtimes.set_process_ids("s_fixture", ids).await.unwrap();
    assert!(state
        .runtime_owner("s_fixture", &epoch)
        .await
        .unwrap()
        .is_some());
    let copy = replica.path().join("nexus.db");
    store
        .identity_conn()
        .execute("VACUUM INTO ?1", libsql::params![copy.to_str().unwrap()])
        .await
        .unwrap();
    let mut second = boot(replica.path()).await;
    assert!(first.try_wait().unwrap().is_none());
    assert_eq!(state.boot_epoch().await.unwrap().as_ref(), Some(&epoch));
    assert_eq!(
        runtimes
            .find_by_runtime_id("s_fixture")
            .await
            .unwrap()
            .unwrap()
            .runtime_process_ids(),
        Some(ids)
    );
    second.kill().await.unwrap();
    first.kill().await.unwrap();
}
