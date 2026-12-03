#[cfg(target_os = "linux")]
mod linux_reaping {
    use std::time::{Duration, Instant};

    use nexus_pty::{HarnessInput as _, PtySession};
    use portable_pty::{CommandBuilder, PtySize};

    fn test_pty_size() -> PtySize {
        PtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        }
    }

    fn proc_state(pid: u32) -> Option<char> {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let close = stat.rfind(')')?;
        stat[close + 1..].split_whitespace().next()?.chars().next()
    }

    /// Returns any process in `pgid` that is either still live or still parented by this test
    /// process (including zombies owned by us). Dead reparented zombies awaiting an external PID-1
    /// reaper in PID-namespaced sandboxes are excluded because they are neither live nor ours.
    fn leftover_group_members(pgid: u32) -> Vec<(u32, char, u32)> {
        let Ok(entries) = std::fs::read_dir("/proc") else {
            return Vec::new();
        };
        let my_pid = std::process::id();
        let mut members = Vec::new();
        for entry in entries.flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
            else {
                continue;
            };
            let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
                continue;
            };
            let Some(close) = stat.rfind(')') else {
                continue;
            };
            let mut fields = stat[close + 1..].split_whitespace();
            let Some(state) = fields.next().and_then(|s| s.chars().next()) else {
                continue;
            };
            let Some(ppid) = fields.next().and_then(|v| v.parse::<u32>().ok()) else {
                continue;
            };
            if fields.next().and_then(|v| v.parse::<u32>().ok()) == Some(pgid)
                && (ppid == my_pid || !matches!(state, 'Z' | 'X' | 'x'))
            {
                members.push((pid, state, ppid));
            }
        }
        members
    }

    async fn wait_until_reaped(pid: u32, timeout: Duration) -> Option<char> {
        let deadline = Instant::now() + timeout;
        loop {
            let state = proc_state(pid)?;
            if Instant::now() >= deadline {
                return Some(state);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_until_group_empty(pgid: u32, timeout: Duration) -> Vec<(u32, char, u32)> {
        let deadline = Instant::now() + timeout;
        loop {
            let members = leftover_group_members(pgid);
            if members.is_empty() {
                return members;
            }
            if Instant::now() >= deadline {
                return members;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// RAII fixture owner that signals ONLY its own isolated PTY process group (`-pid`, since
    /// `portable-pty` calls `setsid()` in the child) and drops the `PtySession` before any test
    /// assertion can unwind.
    struct OwnedPtyGroup {
        session: Option<PtySession>,
        pid: u32,
    }

    impl OwnedPtyGroup {
        fn spawn_shell(script: &str) -> Self {
            let mut cmd = CommandBuilder::new("/bin/sh");
            cmd.cwd("/tmp");
            cmd.args(["-c", script]);
            let session =
                PtySession::spawn(cmd, test_pty_size()).expect("spawn isolated PTY shell fixture");
            let pid = session
                .child_pid()
                .expect("spawned PTY child must report PID");
            Self {
                session: Some(session),
                pid,
            }
        }

        fn session(&self) -> &PtySession {
            self.session
                .as_ref()
                .expect("owned PTY session must still be held")
        }
    }

    impl Drop for OwnedPtyGroup {
        fn drop(&mut self) {
            // SAFETY: `self.pid` is the session/process-group leader created via `setsid()` in
            // this test's own `PtySession`; signalling `-pid` reaches only this fixture's group.
            unsafe {
                libc::kill(-(self.pid as libc::pid_t), libc::SIGKILL);
            }
            let _ = self.session.take();
        }
    }

    /// T-142: A child that exits naturally must be reaped promptly even while the owning
    /// `PtySession` remains alive in `pty_backends`.
    #[tokio::test]
    async fn pty_session_reaps_naturally_exited_child_while_session_held() {
        let mut cmd = CommandBuilder::new("sh");
        cmd.args(["-c", "exit 0"]);
        let session = PtySession::spawn(cmd, test_pty_size()).expect("spawn short-lived PTY child");
        let pid = session
            .child_pid()
            .expect("spawned PTY child must report PID");
        let mut out = session.subscribe();

        // Drain until the reader closes or timeout elapses.
        let _ = tokio::time::timeout(Duration::from_millis(300), async {
            while out.recv().await.is_ok() {}
        })
        .await;

        let remaining_state = wait_until_reaped(pid, Duration::from_secs(1)).await;
        assert!(
            remaining_state.is_none(),
            "naturally exited PTY child {pid} must be reaped while PtySession is still held, found state={remaining_state:?}"
        );
        assert!(
            !session.child_alive(),
            "reaped PTY child must report not alive"
        );
        drop(session);
    }

    /// T-142 R1: Immediate natural exit observed via procfs WITHOUT calling `child_alive()` or
    /// draining PTY output while `PtySession` remains stored.
    #[tokio::test]
    async fn pty_session_reaps_immediate_exit_without_liveness_poll() {
        let owner = OwnedPtyGroup::spawn_shell("exit 0");
        let pid = owner.pid;

        let remaining_state = wait_until_reaped(pid, Duration::from_secs(3)).await;
        let alive_after = owner.session().is_alive();
        drop(owner);

        let leftover_group = wait_until_group_empty(pid, Duration::from_secs(1)).await;
        assert_eq!(
            remaining_state, None,
            "immediate-exit PTY child {pid} must be autonomously reaped while PtySession is held"
        );
        assert!(
            !alive_after,
            "autonomously reaped child must report is_alive() == false"
        );
        assert!(
            leftover_group.is_empty(),
            "expected zero leftover processes in group {pid}, found {leftover_group:?}"
        );
    }

    /// T-142 R1 (early-EOF): When the child closes/redirects its PTY slave descriptors well before
    /// exiting, master-reader EOF occurs while the child is still running. Direct-child reaping
    /// must remain owned independently of reader EOF and reap the child as soon as it later exits
    /// while `PtySession` is still held and without any `child_alive()` poll.
    #[tokio::test]
    async fn pty_session_reaps_child_after_early_eof_while_session_held() {
        let owner = OwnedPtyGroup::spawn_shell("exec </dev/null >/dev/null 2>&1; sleep 1; exit 0");
        let pid = owner.pid;

        // Observe `/proc/<pid>/stat` directly without calling `child_alive()`/`try_wait()`.
        let remaining_state = wait_until_reaped(pid, Duration::from_secs(3)).await;
        let alive_after = owner.session().is_alive();
        drop(owner);

        let leftover_group = wait_until_group_empty(pid, Duration::from_secs(1)).await;
        assert_eq!(
            remaining_state, None,
            "early-EOF PTY child {pid} must be reaped after its later exit even while PtySession stays held"
        );
        assert!(
            !alive_after,
            "reaped early-EOF child must report is_alive() == false"
        );
        assert!(
            leftover_group.is_empty(),
            "expected zero leftover processes in group {pid}, found {leftover_group:?}"
        );
    }

    /// T-142 R1 (late-EOF): When a HUP-ignoring descendant inherits the PTY slave descriptors so
    /// the master reader never observes EOF, the exited direct child must still be reaped promptly
    /// while `PtySession` remains held and without any `child_alive()` poll.
    #[tokio::test]
    async fn pty_session_reaps_direct_child_when_descendant_holds_slave_open() {
        let owner = OwnedPtyGroup::spawn_shell("trap '' HUP; sleep 30 & exit 0");
        let pid = owner.pid;

        // Observe `/proc/<pid>/stat` directly without calling `child_alive()`/`try_wait()`.
        let remaining_state = wait_until_reaped(pid, Duration::from_secs(3)).await;
        let alive_after = owner.session().is_alive();
        // RAII drop cleans up the isolated fixture process group (`sleep 30`) before asserting.
        drop(owner);

        let leftover_group = wait_until_group_empty(pid, Duration::from_secs(1)).await;
        assert_eq!(
            remaining_state, None,
            "direct PTY child {pid} must be reaped even while a descendant holds the PTY slave open"
        );
        assert!(
            !alive_after,
            "reaped direct child must report is_alive() == false even if a descendant holds slave FDs"
        );
        assert!(
            leftover_group.is_empty(),
            "expected zero leftover processes in fixture group {pid}, found {leftover_group:?}"
        );
    }

    /// T-142 R1: `is_alive()` / `child_alive()` must return immediately without blocking while the
    /// child is running, and `kill()` must never deadlock behind the reaper wait (including repeated
    /// or cloned `kill()` calls).
    #[tokio::test]
    async fn pty_session_is_alive_nonblocking_and_kill_nondeadlocking() {
        let owner = OwnedPtyGroup::spawn_shell("sleep 30");
        let pid = owner.pid;
        let cloned = owner.session().clone();

        let alive_start = Instant::now();
        let alive_while_running = owner.session().is_alive();
        let alive_elapsed = alive_start.elapsed();

        let kill_start = Instant::now();
        let kill_first = owner.session().kill();
        let kill_second = cloned.kill();
        let kill_elapsed = kill_start.elapsed();

        let remaining_state = wait_until_reaped(pid, Duration::from_secs(1)).await;
        let alive_after = owner.session().is_alive();
        let cloned_alive_after = cloned.child_alive();
        drop(cloned);
        drop(owner);

        let leftover_group = wait_until_group_empty(pid, Duration::from_secs(1)).await;
        assert!(alive_while_running, "running child {pid} must report alive");
        assert!(
            alive_elapsed < Duration::from_millis(200),
            "is_alive() must be non-blocking, took {alive_elapsed:?}"
        );
        assert!(kill_first.is_ok(), "first kill() failed: {kill_first:?}");
        assert!(
            kill_second.is_ok(),
            "idempotent second kill() failed: {kill_second:?}"
        );
        assert!(
            kill_elapsed < Duration::from_secs(1),
            "kill() must not deadlock behind reaper wait, took {kill_elapsed:?}"
        );
        assert_eq!(
            remaining_state, None,
            "killed PTY child {pid} must be reaped promptly"
        );
        assert!(
            !alive_after && !cloned_alive_after,
            "killed child must report not alive on all session clones"
        );
        assert!(
            leftover_group.is_empty(),
            "expected zero leftover processes in group {pid}, found {leftover_group:?}"
        );
    }

    /// T-142: Calling `PtySession::kill()` and dropping the session must reap the child with no
    /// lingering zombie entry in `/proc`.
    #[tokio::test]
    async fn pty_session_reaps_child_after_kill_and_drop() {
        let mut cmd = CommandBuilder::new("sleep");
        cmd.arg("30");
        let session = PtySession::spawn(cmd, test_pty_size()).expect("spawn sleeping PTY child");
        let pid = session
            .child_pid()
            .expect("spawned PTY child must report PID");
        assert!(
            matches!(proc_state(pid), Some(state) if state != 'Z'),
            "sleeping child {pid} must be alive before kill"
        );

        session.kill().expect("kill PTY child");
        drop(session);

        let remaining_state = wait_until_reaped(pid, Duration::from_secs(1)).await;
        assert!(
            remaining_state.is_none(),
            "killed PTY child {pid} must be reaped, found state={remaining_state:?}"
        );
    }

    /// T-142: Dropping a `PtySession` without calling `kill()` must still reap the child once it
    /// exits, without blocking the caller on drop.
    #[tokio::test]
    async fn pty_session_reaps_child_dropped_without_explicit_kill() {
        let mut cmd = CommandBuilder::new("sh");
        cmd.args(["-c", "sleep 0.05"]);
        let session = PtySession::spawn(cmd, test_pty_size()).expect("spawn brief PTY child");
        let pid = session
            .child_pid()
            .expect("spawned PTY child must report PID");

        let drop_start = Instant::now();
        drop(session);
        let drop_elapsed = drop_start.elapsed();
        assert!(
            drop_elapsed < Duration::from_millis(200),
            "dropping PtySession must not block the caller, took {drop_elapsed:?}"
        );

        let remaining_state = wait_until_reaped(pid, Duration::from_secs(1)).await;
        assert!(
            remaining_state.is_none(),
            "dropped PTY child {pid} must be reaped after exiting, found state={remaining_state:?}"
        );
    }

    /// T-142: When a child ignores SIGHUP, `PtySession::kill()` must escalate to SIGKILL and reap
    /// the child promptly even while the session remains held.
    #[tokio::test]
    async fn pty_session_kill_reaps_sighup_ignoring_child_while_session_held() {
        let mut cmd = CommandBuilder::new("sh");
        cmd.args(["-c", "trap '' HUP; exec sleep 30"]);
        let session =
            PtySession::spawn(cmd, test_pty_size()).expect("spawn SIGHUP-ignoring PTY child");
        let pid = session
            .child_pid()
            .expect("spawned PTY child must report PID");
        // Give the shell a brief moment to install the HUP trap before signalling.
        tokio::time::sleep(Duration::from_millis(50)).await;

        session.kill().expect("kill SIGHUP-ignoring PTY child");

        let remaining_state = wait_until_reaped(pid, Duration::from_secs(1)).await;
        assert!(
            remaining_state.is_none(),
            "killed SIGHUP-ignoring PTY child {pid} must be reaped while PtySession is held, found state={remaining_state:?}"
        );
        assert!(
            !session.child_alive(),
            "reaped PTY child must report not alive"
        );
        drop(session);
    }
}
