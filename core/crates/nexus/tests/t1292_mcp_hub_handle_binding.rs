//! T-1292: `nexus mcp-hub` is a daemon-managed shared local forwarder (holding the local IPC
//! boot token and authenticating callers via scoped `NEXUS_MCP_TOKEN`). Its process sits outside
//! any individual agent session's launched `os_pid` tree. `verify_handle_binding_with_mcp_hub`
//! must admit the verified `mcp-hub` process while STILL refusing unrelated processes and stale
//! recycled PIDs.

use std::collections::HashMap;

use nexus::daemon::handle_binding::{
    mcp_hub_pid, verify_handle_binding_with_mcp_hub, HandleBindingDenied,
};
use nexus::operator_provenance::{PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot};

struct SyntheticProbe {
    procs: HashMap<u32, ProcessSnapshot>,
}

impl SyntheticProbe {
    fn new(entries: Vec<ProcessSnapshot>) -> Self {
        Self {
            procs: entries.into_iter().map(|p| (p.pid, p)).collect(),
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
            .cloned()
            .ok_or_else(|| format!("no such process {pid}"))
    }
}

fn snap(pid: u32, ppid: u32, cmdline: &[&str], cgroup: Option<&str>) -> ProcessSnapshot {
    ProcessSnapshot {
        pid,
        ppid: Some(ppid),
        comm: cmdline.first().map(|s| (*s).to_string()),
        cmdline: cmdline.iter().map(|s| (*s).to_string()).collect(),
        cgroup_text: cgroup.map(str::to_string),
    }
}

fn unix_peer(pid: u32) -> PeerProvenance {
    PeerProvenance::UnixSocket {
        pid: Some(pid),
        uid: Some(1000),
    }
}

#[test]
fn t1292_mcp_hub_forwarder_is_accepted_while_recycled_and_unrelated_pids_remain_refused() {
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

    assert_eq!(mcp_hub_pid(dir.path()), Some(7000));

    let probe = SyntheticProbe::new(vec![
        snap(1, 0, &["systemd"], None),
        snap(4000, 1, &["nexus", "mux-host"], None),
        snap(4050, 4000, &["agy", "--mode", "auto"], None),
        snap(
            7000,
            1,
            &["nexus", "mcp-hub", "run", "--bind", "127.0.0.1:4102"],
            None,
        ),
        snap(
            7001,
            1,
            &["nexus", "mcp-hub", "run"],
            Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-mcp-hub.service"),
        ),
        snap(9000, 1, &["bash", "-c", "curl"], None),
    ]);

    // 1. Live verified mcp-hub PID from hub.json (outside session root 4000) -> ACCEPTED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(&unix_peer(7000), Some(4000), None, Some(7000), &probe),
        Ok(())
    );

    // 2. Live mcp-hub in nexus-mcp-hub.service cgroup (even without hub.json pid) -> ACCEPTED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(&unix_peer(7001), Some(4000), None, None, &probe),
        Ok(())
    );

    // 3. Descendant of session root 4000 -> ACCEPTED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(&unix_peer(4050), Some(4000), None, Some(7000), &probe),
        Ok(())
    );

    // 4. Unrelated process 9000 outside tree -> STILL REFUSED.
    assert_eq!(
        verify_handle_binding_with_mcp_hub(&unix_peer(9000), Some(4000), None, Some(7000), &probe),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 9000,
            root_pid: 4000,
        })
    );

    // 5. Stale hub.json whose PID was recycled by an unrelated process -> STILL REFUSED.
    let recycled_probe = SyntheticProbe::new(vec![
        snap(1, 0, &["systemd"], None),
        snap(4000, 1, &["nexus", "mux-host"], None),
        snap(7000, 1, &["bash", "-c", "steal-handle"], None),
    ]);
    assert_eq!(
        verify_handle_binding_with_mcp_hub(
            &unix_peer(7000),
            Some(4000),
            None,
            Some(7000),
            &recycled_probe,
        ),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 7000,
            root_pid: 4000,
        })
    );

    // 6. Security hardening (T-1292 r2):
    //    (a) spoofed .scope cgroup (`evil-nexus-mcp-hub.scope`) -> REFUSED
    //    (b) empty cmdline on hub.json PID -> FAILS CLOSED (REFUSED)
    //    (c) trailing `mcp-hub` arg on non-nexus binary (`python3 steal.py mcp-hub`) -> REFUSED
    //    (d) home-scoped `nexus-mcp-hub-<hash>.service` cgroup -> ACCEPTED
    let bypass_probe = SyntheticProbe::new(vec![
        snap(1, 0, &["systemd"], None),
        snap(4000, 1, &["nexus", "mux-host"], None),
        snap(
            8001,
            1,
            &["python3", "evil.py"],
            Some("0::/user.slice/user-1000.slice/app.slice/evil-nexus-mcp-hub.scope"),
        ),
        snap(8002, 1, &[], None),
        snap(8003, 1, &["python3", "steal.py", "mcp-hub"], None),
        snap(
            8004,
            1,
            &["/usr/local/bin/nexus", "mcp-hub", "run"],
            Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-mcp-hub-deadbeef.service"),
        ),
    ]);
    assert_eq!(
        verify_handle_binding_with_mcp_hub(&unix_peer(8001), Some(4000), None, None, &bypass_probe),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 8001,
            root_pid: 4000,
        })
    );
    assert_eq!(
        verify_handle_binding_with_mcp_hub(
            &unix_peer(8002),
            Some(4000),
            None,
            Some(8002),
            &bypass_probe,
        ),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 8002,
            root_pid: 4000,
        })
    );
    assert_eq!(
        verify_handle_binding_with_mcp_hub(
            &unix_peer(8003),
            Some(4000),
            None,
            Some(8003),
            &bypass_probe,
        ),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 8003,
            root_pid: 4000,
        })
    );
    assert_eq!(
        verify_handle_binding_with_mcp_hub(&unix_peer(8004), Some(4000), None, None, &bypass_probe),
        Ok(())
    );
}
