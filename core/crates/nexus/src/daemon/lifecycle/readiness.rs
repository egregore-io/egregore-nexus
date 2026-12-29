//! Positive native daemon readiness, independent of Gateway projections and historical queues.
use super::*;

/// Wait for a live stable PID and a successful boot-authenticated daemon IPC status query.
/// Manager acceptance or an existing PID alone does not certify that the daemon can serve calls.
/// This is read-only; the caller owns any start/restart and its supervision authorization.
pub async fn wait_for_daemon_ready(timeout: Duration) -> Result<(), LifecycleError> {
    wait_for_daemon_ready_paths(&DaemonPaths::resolve(), None, timeout).await
}

pub(super) async fn wait_for_daemon_ready_paths(
    paths: &DaemonPaths,
    expected_pid: Option<u32>,
    timeout: Duration,
) -> Result<(), LifecycleError> {
    wait_for_ready_probe(timeout, || async {
        let Ok(Some(pid)) = read_pid(&paths.pid_file) else {
            return false;
        };
        if expected_pid.is_some_and(|expected| expected != pid) || !process_alive(pid) {
            return false;
        }
        let probe = collect_store_status().await;
        probe.store_error.is_none()
            && read_pid(&paths.pid_file).ok().flatten() == Some(pid)
            && process_alive(pid)
    })
    .await?;
    Ok(())
}
