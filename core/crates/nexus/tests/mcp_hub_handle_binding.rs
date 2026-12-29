//! T-1292: `nexus mcp-hub` is a daemon-managed shared local forwarder (holding the local IPC
//! boot token and authenticating callers via scoped `NEXUS_MCP_TOKEN`). Its process sits outside
//! any individual agent session's launched `os_pid` tree. `verify_handle_binding_with_mcp_hub`
//! must admit ONLY the verified `mcp-hub` process (exact `nexus-mcp-hub.service` cgroup OR
//! `hub.json` PID under live `hub.lock` + `/proc/<pid>/exe` matching the daemon's `nexus` binary
//! + `argv[1] == "mcp-hub"`), while refusing unrelated processes, stale unlocked `hub.json`,
//! spoofed `.scope` cgroups, empty `cmdline`, and spoofed `argv` from non-nexus binaries.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use nexus::daemon::handle_binding::{
    mcp_hub_pid, verify_handle_binding_with_mcp_hub, HandleBindingDenied,
};
use nexus::operator_provenance::{PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot};

struct SyntheticProbe {
    procs: HashMap<u32, (ProcessSnapshot, Option<PathBuf>)>,
}

impl SyntheticProbe {
    fn new(entries: Vec<(ProcessSnapshot, Option<PathBuf>)>) -> Self {
        Self {
            procs: entries
                .into_iter()
                .map(|(p, exe)| (p.pid, (p, exe)))
                .collect(),
        }
    }
}

impl ProcessProvenanceProbe for SyntheticProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(1000)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        self.procs
            .get(&pid)
            .map(|(s, _)| s.clone())
            .ok_or_else(|| format!("no such process {pid}"))
    }

    fn process_exe(&self, pid: u32) -> Option<PathBuf> {
        self.procs.get(&pid).and_then(|(_, exe)| exe.clone())
    }
}

fn snap(
    pid: u32,
    ppid: u32,
    cmdline: &[&str],
    cgroup: Option<&str>,
    exe: Option<&str>,
) -> (ProcessSnapshot, Option<PathBuf>) {
    (
        ProcessSnapshot {
            pid,
            ppid: Some(ppid),
            comm: cmdline.first().map(|s| (*s).to_string()),
            cmdline: cmdline.iter().map(|s| (*s).to_string()).collect(),
            cgroup_text: cgroup.map(str::to_string),
        },
        exe.map(PathBuf::from),
    )
}

fn unix_peer(pid: u32) -> PeerProvenance {
    PeerProvenance::UnixSocket {
        pid: Some(pid),
        uid: Some(1000),
    }
}

#[test]
fn mcp_hub_forwarder_requires_live_lock_exe_argv_and_exact_cgroup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hub_dir = dir.path().join("mcp-hub");
    std::fs::create_dir_all(&hub_dir).unwrap();
    std::fs::write(
        hub_dir.join("hub.json"),
        serde_json::json!({
            "pid": 7000,
            "node": "local",
            "brokerMode": "live",
            "ready": true,
            "bindAddr": "127.0.0.1:4102",
            "mcpUrl": "http://127.0.0.1:4102/mcp"
        })
        .to_string(),
    )
    .unwrap();

    // Without live hub.lock, stale hub.json must be ignored.
    assert_eq!(mcp_hub_pid(dir.path()), None);

    // Acquire live exclusive flock on hub.lock -> mcp_hub_pid returns Some(7000).
    let lock_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(hub_dir.join("hub.lock"))
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        assert_eq!(rc, 0, "test flock must succeed");
    }
    assert_eq!(mcp_hub_pid(dir.path()), Some(7000));

    let nexus_bin = Path::new("/opt/nexus/bin/nexus");
    let probe = SyntheticProbe::new(vec![
        snap(1, 0, &["systemd"], None, Some("/sbin/init")),
        snap(
            4000,
            1,
            &["nexus", "mux-host"],
            None,
            Some("/opt/nexus/bin/nexus"),
        ),
        snap(
            4050,
            4000,
            &["agy", "--mode", "auto"],
            None,
            Some("/usr/local/bin/agy"),
        ),
        snap(
            7000,
            1,
            &[
                "/opt/nexus/bin/nexus",
                "mcp-hub",
                "run",
                "--bind",
                "127.0.0.1:4102",
            ],
            None,
            Some("/opt/nexus/bin/nexus"),
        ),
        snap(
            7001,
            1,
            &["/opt/nexus/bin/nexus", "mcp-hub", "run"],
            Some(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-mcp-hub.service",
            ),
            Some("/opt/nexus/bin/nexus"),
        ),
        snap(9000, 1, &["bash", "-c", "curl"], None, Some("/bin/bash")),
    ]);

    // 1. Live verified mcp-hub PID (lock + exe + argv[1] == "mcp-hub") -> ACCEPTED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(
            &unix_peer(7000),
            Some(4000),
            None,
            Some(7000),
            Some(nexus_bin),
            &probe,
        ),
        Ok(())
    );

    // 2. Exact `nexus-mcp-hub.service` cgroup -> ACCEPTED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(
            &unix_peer(7001),
            Some(4000),
            None,
            None,
            Some(nexus_bin),
            &probe,
        ),
        Ok(())
    );

    // 3. Descendant of session root 4000 -> ACCEPTED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(
            &unix_peer(4050),
            Some(4000),
            None,
            Some(7000),
            Some(nexus_bin),
            &probe,
        ),
        Ok(())
    );

    // 4. Unrelated process 9000 outside tree -> REFUSED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(
            &unix_peer(9000),
            Some(4000),
            None,
            Some(7000),
            Some(nexus_bin),
            &probe,
        ),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 9000,
            root_pid: 4000,
        })
    );

    // 5. All bypasses from @runner's HOLD must be REFUSED:
    //    (a) spoofed .scope cgroup (`evil-nexus-mcp-hub.scope`)
    //    (b) empty cmdline on hub.json PID (fails closed)
    //    (c) trailing `mcp-hub` arg on non-nexus binary (`python3 steal.py mcp-hub`)
    //    (d) spoofed argv `["nexus", "mcp-hub"]` from non-nexus `/proc/<pid>/exe` (`/tmp/evil`)
    let bypass_probe = SyntheticProbe::new(vec![
        snap(1, 0, &["systemd"], None, Some("/sbin/init")),
        snap(
            4000,
            1,
            &["nexus", "mux-host"],
            None,
            Some("/opt/nexus/bin/nexus"),
        ),
        snap(
            8001,
            1,
            &["python3", "evil.py"],
            Some("0::/user.slice/user-1000.slice/app.slice/evil-nexus-mcp-hub.scope"),
            Some("/usr/bin/python3"),
        ),
        snap(8002, 1, &[], None, Some("/opt/nexus/bin/nexus")),
        snap(
            8003,
            1,
            &["python3", "steal.py", "mcp-hub"],
            None,
            Some("/usr/bin/python3"),
        ),
        snap(
            8004,
            1,
            &["nexus", "mcp-hub", "run"],
            None,
            Some("/tmp/evil"),
        ),
    ]);
    for (pid, hub) in [
        (8001, None),
        (8002, Some(8002)),
        (8003, Some(8003)),
        (8004, Some(8004)),
    ] {
        assert_eq!(
            verify_handle_binding_with_mcp_hub(
                &unix_peer(pid),
                Some(4000),
                None,
                hub,
                Some(nexus_bin),
                &bypass_probe,
            ),
            Err(HandleBindingDenied::NotDescendant {
                peer_pid: pid,
                root_pid: 4000,
            }),
            "bypass pid {pid} must be refused"
        );
    }

    drop(lock_file);
    assert_eq!(mcp_hub_pid(dir.path()), None);
}
