//! Daemon boot cleanup for runtime process ids.
//!
//! Only a recorded direct child with matching home, epoch and kernel evidence is eligible.
//! A PID or process group alone never authorizes a signal. Active headed and
//! app-server rows are intentionally excluded because their terminals can be adopted after a daemon
//! restart; daemon-owned ACP stdio rows cannot be adopted and are reaped as orphans.

use std::time::Duration;

#[cfg(target_os = "linux")]
use nexus_common::process_ids::process_identity_for_pid;
use nexus_common::process_ids::{probe_process_identity, ProcessIdentityProbe, RuntimeOwner};
use nexus_common::{NexusError, RuntimeProcessIds};
use nexus_store::repos::{AgentRuntimes, DaemonState};
use nexus_store::Store;

const SWEEP_TERM_GRACE: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeProcessSweepReport {
    pub candidates: usize,
    pub groups_signalled: usize,
    pub cleared: usize,
    pub failures: usize,
}

/// Reap verified leaders recorded in `agent_runtimes` that are no longer adoptable.
pub async fn reap_runtime_process_ledger(
    store: &Store,
) -> Result<RuntimeProcessSweepReport, NexusError> {
    sweep_in_home(store, &crate::daemon::lifecycle::nexus_home()).await
}

async fn sweep_in_home(
    store: &Store,
    home: &std::path::Path,
) -> Result<RuntimeProcessSweepReport, NexusError> {
    let state = DaemonState::new(store);
    let epoch = state.boot_epoch().await?.unwrap_or_default();
    let verified_home = home.canonicalize().ok().filter(|resolved| {
        store
            .identity_home()
            .and_then(|path| path.canonicalize().ok())
            .as_ref()
            == Some(resolved)
    });
    let runtimes = AgentRuntimes::new(store)
        .list_boot_process_reap_candidates()
        .await?;
    let stopped = DaemonState::new(store)
        .startup_revive_operator_stopped()
        .await
        .unwrap_or_default();
    let mut report = RuntimeProcessSweepReport {
        candidates: runtimes.len(),
        ..RuntimeProcessSweepReport::default()
    };
    for runtime in runtimes {
        let Some(ids) = runtime.runtime_process_ids() else {
            continue;
        };
        if gone(ids) {
            AgentRuntimes::new(store)
                .clear_process_ids(&runtime.runtime_id)
                .await?;
            report.cleared += 1;
            continue;
        }
        if is_live_shared_codex_app_server_process(ids) {
            continue;
        }
        if matches!(
            runtime.transport.as_deref(),
            Some("codex-appserver" | "pty")
        ) && !stopped.contains(&runtime.runtime_id, &runtime.agent_id)
            && is_live_detached_adoptable_process(ids)
        {
            continue;
        }
        let proof = state.runtime_owner(&runtime.runtime_id, &epoch).await?;
        let Some(owner) = proof.filter(|proof| Some(&proof.home) == verified_home.as_ref()) else {
            tracing::warn!(target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "daemon.boot.runtime_cleanup", outcome = "skipped",
                runtime_id = %runtime.runtime_id, pid = ids.os_pid, %epoch,
                home = %home.display(), "boot cleanup skipped: missing or foreign runtime owner");
            continue;
        };
        match signal_owned(ids, &owner, &epoch, &runtime.runtime_id, false) {
            Ok(()) => report.groups_signalled += 1,
            Err(error) => {
                report.failures += 1;
                tracing::warn!(
                    runtime_id = runtime.runtime_id,
                    pid = ids.os_pid,
                    pgid = ids.os_pgid,
                    error = %error,
                    "failed to terminate runtime leader from durable ledger"
                );
                continue;
            }
        }
        tokio::time::sleep(SWEEP_TERM_GRACE).await;
        if !gone(ids) && RuntimeOwner::observe(ids, home, false).is_some() {
            if let Err(error) = signal_owned(ids, &owner, &epoch, &runtime.runtime_id, true) {
                report.failures += 1;
                tracing::warn!(
                    runtime_id = runtime.runtime_id,
                    pid = ids.os_pid,
                    pgid = ids.os_pgid,
                    error = %error,
                    "failed to kill runtime leader from durable ledger"
                );
                continue;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if gone(ids) {
            AgentRuntimes::new(store)
                .clear_process_ids(&runtime.runtime_id)
                .await?;
            report.cleared += 1;
        }
    }
    Ok(report)
}

fn gone(ids: RuntimeProcessIds) -> bool {
    match probe_process_identity(ids.os_pid) {
        ProcessIdentityProbe::NotFound => true,
        ProcessIdentityProbe::Found(p) => p.ids != ids,
        ProcessIdentityProbe::Unavailable(_) => false,
    }
}

fn is_live_shared_codex_app_server_process(ids: RuntimeProcessIds) -> bool {
    #[cfg(target_os = "linux")]
    {
        let is_live = process_identity_for_pid(ids.os_pid)
            .is_some_and(|ident| ident.ids.os_pgid == ids.os_pgid && ident.is_live);
        if !is_live {
            return false;
        }
        nexus_harness_codex::app_server::supervisor::linux_scope_unit_for_pid(
            ids.os_pid,
            nexus_harness_codex::SHARED_APP_SERVER_SCOPE_PREFIX,
        )
        .is_some()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = ids;
        false
    }
}

fn is_live_detached_adoptable_process(ids: RuntimeProcessIds) -> bool {
    #[cfg(target_os = "linux")]
    {
        let is_live = process_identity_for_pid(ids.os_pid)
            .is_some_and(|ident| ident.ids.os_pgid == ids.os_pgid && ident.is_live);
        if !is_live {
            return false;
        }
        nexus_harness_codex::app_server::supervisor::linux_scope_unit_for_pid(
            ids.os_pid,
            "nexus-codex-",
        )
        .is_some()
            || nexus_harness_codex::app_server::supervisor::linux_scope_unit_for_pid(
                ids.os_pid,
                "nexus-mux-",
            )
            .is_some()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = ids;
        false
    }
}

// Pin one process before collecting evidence. A PGID can contain unrelated children.
#[cfg(target_os = "linux")]
fn signal_owned(
    ids: RuntimeProcessIds,
    owner: &RuntimeOwner,
    epoch: &str,
    runtime_id: &str,
    force: bool,
) -> std::io::Result<()> {
    use rustix::process::{pidfd_open, pidfd_send_signal, Pid, PidfdFlags, Signal};
    let pid = i32::try_from(ids.os_pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or_else(|| std::io::Error::other("invalid runtime pid"))?;
    let handle = pidfd_open(pid, PidfdFlags::empty())?;
    if RuntimeOwner::observe(ids, &owner.home, false).as_ref() != Some(owner) {
        return Err(std::io::Error::other(
            "runtime ownership evidence changed or unavailable",
        ));
    }
    let signal = if force { Signal::KILL } else { Signal::TERM };
    let result = pidfd_send_signal(&handle, signal);
    tracing::warn!(target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "daemon.boot.runtime_signal", outcome = if result.is_ok() { "sent" } else { "error" },
        %runtime_id, %epoch, pid=ids.os_pid, pgid=ids.os_pgid, ?signal,
        home=%owner.home.display(), boot_id=%owner.boot_id, start_ticks=owner.start_ticks,
        cgroup=%owner.cgroup, sent=result.is_ok(), "boot cleanup runtime signal");
    Ok(result?)
}

#[cfg(not(target_os = "linux"))]
fn signal_owned(
    _: RuntimeProcessIds,
    _: &RuntimeOwner,
    _: &str,
    _: &str,
    _: bool,
) -> std::io::Result<()> {
    Err(std::io::Error::other("runtime ownership unavailable"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_common::process_ids::runtime_process_ids_for_pid;
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn boot_sweep_reaps_only_verified_acp_leader_and_clears_ledger() {
        use std::process::Stdio;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nexus.db");
        let store = Store::open(path.to_str().unwrap()).await.unwrap();
        store.migrate().await.unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("boot_test", 1)
            .await
            .unwrap();
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_reap".to_string(),
                project: "default".to_string(),
                name: Some("reap".to_string()),
                default_harness: Some("claude".to_string()),
                role: None,
                tier: Some("agent".to_string()),
                owner: None,
            })
            .await
            .unwrap();
        let runtimes = AgentRuntimes::new(&store);
        runtimes
            .create(NewAgentRuntime {
                runtime_id: "s_reap".to_string(),
                agent_id: "a_reap".to_string(),
                harness: "claude".to_string(),
                cwd: None,
                transport: Some("acp".to_string()),
                presence: Some("online".to_string()),
                active: true,
            })
            .await
            .unwrap();

        let mut child = tokio::process::Command::new("sleep");
        child
            .arg("20")
            .kill_on_drop(true)
            .env("NEXUS_HOME", dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        child.process_group(0);
        let mut child = child.spawn().unwrap();
        let pid = child.id().unwrap();
        let ids = runtime_process_ids_for_pid(pid).expect("child should be visible in /proc");
        assert_eq!(ids.os_pid, pid);
        extern "C" {
            fn getpgrp() -> i32;
        }
        // SAFETY: getpgrp has no preconditions.
        let current_pgrp = unsafe { getpgrp() as u32 };
        assert_ne!(ids.os_pgid, current_pgrp);
        runtimes.set_process_ids("s_reap", ids).await.unwrap();

        let state = DaemonState::new(&store);
        assert!(state
            .runtime_owner("s_reap", "wrong")
            .await
            .unwrap()
            .is_none());
        let proof = state
            .runtime_owner("s_reap", "boot_test")
            .await
            .unwrap()
            .unwrap();
        let mut wrong_ticks = proof.clone();
        wrong_ticks.start_ticks += 1;
        let mut wrong_cgroup = proof.clone();
        wrong_cgroup.cgroup.push('x');
        let mut wrong_boot = proof.clone();
        wrong_boot.boot_id.push('x');
        for bad in [wrong_ticks, wrong_cgroup, wrong_boot] {
            assert!(signal_owned(ids, &bad, "boot_test", "s_reap", false).is_err());
        }
        let other = tempfile::tempdir().unwrap();
        assert!(RuntimeOwner::observe(ids, other.path(), true).is_none());
        let copy = other.path().join("nexus.db");
        store
            .identity_conn()
            .execute("VACUUM INTO ?1", libsql::params![copy.to_str().unwrap()])
            .await
            .unwrap();
        let second = Store::open(copy.to_str().unwrap()).await.unwrap();
        second.migrate().await.unwrap();
        let skipped = sweep_in_home(&second, other.path()).await.unwrap();
        assert_eq!(skipped.candidates, 1);
        assert_eq!(skipped.groups_signalled, 0);
        assert!(child.try_wait().unwrap().is_none());
        // A copied database accidentally opened with the original home also fails closed.
        assert_eq!(
            sweep_in_home(&second, dir.path())
                .await
                .unwrap()
                .groups_signalled,
            0
        );
        assert!(child.try_wait().unwrap().is_none());
        let report = sweep_in_home(&store, dir.path()).await.unwrap();

        assert_eq!(report.candidates, 1);
        assert_eq!(report.groups_signalled, 1);
        assert_eq!(report.failures, 0);
        let _ = child.wait().await;
        let cleanup = sweep_in_home(&store, dir.path()).await.unwrap();
        assert_eq!(report.cleared + cleanup.cleared, 1);
        assert!(
            runtime_process_ids_for_pid(pid).is_none(),
            "recorded root process should be gone"
        );
        let row = runtimes
            .find_by_runtime_id("s_reap")
            .await
            .unwrap()
            .expect("runtime row remains");
        assert_eq!(row.runtime_process_ids(), None);
    }
}
