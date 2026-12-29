use nexus_common::process_ids::{
    probe_process_identity, process_identity_for_pid, runtime_process_ids_for_pid,
    ProcessIdentityProbe, RuntimeProcessIds,
};

#[test]
fn from_parts_rejects_incomplete_or_out_of_range_rows() {
    assert_eq!(
        RuntimeProcessIds::from_parts(Some(1), Some(2))
            .unwrap()
            .os_pid,
        1
    );
    assert!(RuntimeProcessIds::from_parts(None, Some(2)).is_none());
    assert!(RuntimeProcessIds::from_parts(Some(-1), Some(2)).is_none());
}

#[test]
#[cfg(target_os = "linux")]
fn linux_reports_the_current_live_process() {
    let process_ids = runtime_process_ids_for_pid(std::process::id())
        .expect("the current Linux process must remain queryable through procfs");

    assert_eq!(process_ids.os_pid, std::process::id());
    assert!(process_ids.os_pgid > 0);

    let ident = process_identity_for_pid(std::process::id())
        .expect("current Linux process identity must be readable");
    assert_eq!(ident.ids, process_ids);
    assert!(ident.is_live);
    assert!(ident.start_time_ticks.is_some());
}

#[test]
#[cfg(target_os = "linux")]
fn linux_proc_stat_identity_separates_zombie_liveness_from_group_ownership() {
    use nexus_common::process_ids::{
        parse_linux_proc_stat_identity, parse_linux_proc_stat_process_ids,
    };

    let make_stat = |state: &str, pgrp: u32, starttime: u64| {
        // Fields 1..=22 per proc(5), including spaces and nested parens in comm.
        format!(
            "1234 (codex (app)) {state} 1000 {pgrp} 1000 0 -1 4194304 10 0 0 0 1 2 0 0 20 0 1 0 {starttime} 1024 10"
        )
    };

    // Group-ownership helper MUST continue returning Some for zombie roots so process-group
    // cleanup can reap live descendants.
    for state in ["Z", "X", "x", "S", "R"] {
        let stat = make_stat(state, 4321, 987654321);
        assert_eq!(
            parse_linux_proc_stat_process_ids(&stat, 1234),
            Some(RuntimeProcessIds {
                os_pid: 1234,
                os_pgid: 4321,
            }),
            "state {state} must retain process-group ownership"
        );
    }

    for dead_state in ["Z", "X", "x"] {
        let stat = make_stat(dead_state, 4321, 987654321);
        let ident = parse_linux_proc_stat_identity(&stat, 1234).unwrap();
        assert_eq!(
            ident.ids,
            RuntimeProcessIds {
                os_pid: 1234,
                os_pgid: 4321,
            }
        );
        assert_eq!(ident.start_time_ticks, Some(987654321));
        assert!(
            !ident.is_live,
            "state {dead_state} must report is_live=false"
        );
    }

    for live_state in ["S", "R"] {
        let stat = make_stat(live_state, 4321, 11223344);
        let ident = parse_linux_proc_stat_identity(&stat, 1234).unwrap();
        assert_eq!(ident.start_time_ticks, Some(11223344));
        assert!(ident.is_live, "state {live_state} must report is_live=true");
    }
}

#[test]
#[cfg(windows)]
fn windows_reports_the_current_live_process() {
    let pid = std::process::id();
    assert_eq!(
        runtime_process_ids_for_pid(pid),
        Some(RuntimeProcessIds {
            os_pid: pid,
            os_pgid: pid,
        })
    );
    assert!(runtime_process_ids_for_pid(0).is_none());
}

#[test]
fn probe_process_identity_distinguishes_found_not_found_and_unavailable() {
    assert!(matches!(
        probe_process_identity(0),
        ProcessIdentityProbe::Unavailable(_)
    ));

    #[cfg(target_os = "linux")]
    {
        match probe_process_identity(std::process::id()) {
            ProcessIdentityProbe::Found(ident) => {
                assert_eq!(ident.ids.os_pid, std::process::id());
                assert!(ident.is_live);
                assert!(ident.start_time_ticks.is_some());
            }
            other => panic!("expected Found for current Linux pid, got {other:?}"),
        }

        let mut exited = std::process::Command::new("true").spawn().unwrap();
        let exited_pid = exited.id();
        let _ = exited.wait().unwrap();
        assert_eq!(
            probe_process_identity(exited_pid),
            ProcessIdentityProbe::NotFound
        );
    }

    #[cfg(not(target_os = "linux"))]
    {
        assert!(matches!(
            probe_process_identity(std::process::id()),
            ProcessIdentityProbe::Unavailable(_)
        ));
    }
}
