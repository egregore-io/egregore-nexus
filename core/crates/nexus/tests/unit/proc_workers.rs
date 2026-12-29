use nexus::daemon::proc_workers::{
    parse_cmdline_bytes, parse_proc_pid_stat, parse_proc_stat_btime,
    scan_proc_snapshot_for_runtimes, starttime_to_unix_ms, ProcSnapshot, ProcSnapshotEntry,
    ProcStatEntry,
};
use nexus_contracts::RuntimeSubagentKind;

#[test]
fn parses_proc_stat_btime_and_starttime_conversion() {
    let proc_stat = "\
cpu  10 0 20 100 0 0 0 0 0 0
intr 12345
btime 1700000000
processes 55
";
    assert_eq!(parse_proc_stat_btime(proc_stat), Some(1_700_000_000));
    assert_eq!(
        starttime_to_unix_ms(1_700_000_000, 100, 250),
        Some(1_700_000_002_500)
    );
    assert_eq!(starttime_to_unix_ms(1_700_000_000, 0, 250), None);
}

#[test]
fn parses_proc_pid_stat_strictly_after_last_closing_paren() {
    // Process comm contains spaces and nested parentheses; starttime is field 22 (index 19 after ')').
    let stat = "4321 (node (codex) worker) S 1234 4321 1234 0 -1 4194304 100 0 0 0 1 2 0 0 20 0 8 0 55500 1024 100";
    let parsed = parse_proc_pid_stat(4321, stat).expect("valid stat");
    assert_eq!(
        parsed,
        ProcStatEntry {
            pid: 4321,
            ppid: 1234,
            state: 'S',
            starttime: 55500,
        }
    );
}

#[test]
fn parses_nul_delimited_cmdline_bytes() {
    let bytes = b"/usr/local/bin/codex\0exec\0-m\0gpt-5.4\0review diff\0";
    assert_eq!(
        parse_cmdline_bytes(bytes),
        vec![
            "/usr/local/bin/codex",
            "exec",
            "-m",
            "gpt-5.4",
            "review diff"
        ]
    );
    assert!(parse_cmdline_bytes(b"").is_empty());
}

#[test]
fn attributes_descendant_codex_exec_workers_and_stops_at_sibling_runtimes() {
    let snapshot = ProcSnapshot {
        btime_secs: 1_700_000_000,
        clk_tck: 100,
        entries: vec![
            // Runtime A root (claude)
            ProcSnapshotEntry {
                pid: 100,
                ppid: 1,
                state: 'S',
                starttime: 100,
                argv: vec!["claude".into()],
            },
            // Shell under Runtime A
            ProcSnapshotEntry {
                pid: 110,
                ppid: 100,
                state: 'S',
                starttime: 110,
                argv: vec!["bash".into(), "-lc".into(), "codex exec ...".into()],
            },
            // Worker 1 under shell: direct `codex exec` with -m, -C, and prompt
            ProcSnapshotEntry {
                pid: 111,
                ppid: 110,
                state: 'S',
                starttime: 1200,
                argv: vec![
                    "/usr/bin/codex".into(),
                    "exec".into(),
                    "-m".into(),
                    "gpt-5.4".into(),
                    "-C".into(),
                    "/repo/egregore-nexus".into(),
                    "audit gateway projection".into(),
                ],
            },
            // Worker 2 under shell: `node .../codex exec --model=o3 -` (stdin prompt `-` skipped)
            ProcSnapshotEntry {
                pid: 112,
                ppid: 110,
                state: 'R',
                starttime: 1300,
                argv: vec![
                    "/usr/bin/node".into(),
                    "/opt/codex/bin/codex.js".into(),
                    "exec".into(),
                    "--model=o3".into(),
                    "-s".into(),
                    "read-only".into(),
                    "-".into(),
                    "check tests".into(),
                ],
            },
            // Ignored: `codex app-server` under Runtime A
            ProcSnapshotEntry {
                pid: 113,
                ppid: 100,
                state: 'S',
                starttime: 1400,
                argv: vec![
                    "codex".into(),
                    "app-server".into(),
                    "--listen".into(),
                    "unix:///tmp/c.sock".into(),
                ],
            },
            // Zombie worker under Runtime A must not surface
            ProcSnapshotEntry {
                pid: 114,
                ppid: 110,
                state: 'Z',
                starttime: 1500,
                argv: vec!["codex".into(), "exec".into(), "dead worker".into()],
            },
            // Sibling Runtime B root spawned under pid 100 (e.g. test child) with its own worker
            ProcSnapshotEntry {
                pid: 200,
                ppid: 100,
                state: 'S',
                starttime: 200,
                argv: vec!["agy".into()],
            },
            ProcSnapshotEntry {
                pid: 201,
                ppid: 200,
                state: 'S',
                starttime: 2500,
                argv: vec!["codex".into(), "exec".into(), "belongs to runtime B".into()],
            },
        ],
    };

    let roots = vec![("rt-a".to_string(), 100), ("rt-b".to_string(), 200)];
    let scanned = scan_proc_snapshot_for_runtimes(&snapshot, &roots);

    let a_workers = &scanned["rt-a"];
    assert_eq!(a_workers.len(), 2);
    assert_eq!(a_workers[0].id, "codex-exec-111-1200");
    assert_eq!(a_workers[0].who, "codex exec (egregore-nexus)");
    assert_eq!(a_workers[0].kind, RuntimeSubagentKind::CodexExec);
    assert_eq!(a_workers[0].model.as_deref(), Some("gpt-5.4"));
    assert_eq!(
        a_workers[0].task.as_deref(),
        Some("audit gateway projection")
    );
    assert_eq!(a_workers[0].started_at, 1_700_000_012_000);
    assert!(a_workers[0].live);

    assert_eq!(a_workers[1].id, "codex-exec-112-1300");
    assert_eq!(a_workers[1].who, "codex exec");
    assert_eq!(a_workers[1].model.as_deref(), Some("o3"));
    assert_eq!(a_workers[1].task.as_deref(), Some("check tests"));

    let b_workers = &scanned["rt-b"];
    assert_eq!(b_workers.len(), 1);
    assert_eq!(b_workers[0].id, "codex-exec-201-2500");
    assert_eq!(b_workers[0].task.as_deref(), Some("belongs to runtime B"));
}

#[test]
fn node_codex_wrapper_and_native_child_binary_are_counted_once() {
    let snapshot = ProcSnapshot {
        btime_secs: 1_700_000_000,
        clk_tck: 100,
        entries: vec![
            ProcSnapshotEntry {
                pid: 500,
                ppid: 1,
                state: 'S',
                starttime: 100,
                argv: vec!["claude".into()],
            },
            ProcSnapshotEntry {
                pid: 510,
                ppid: 500,
                state: 'S',
                starttime: 200,
                argv: vec![
                    "node".into(),
                    "/nvm/lib/node_modules/@openai/codex/bin/codex.js".into(),
                    "exec".into(),
                    "-m".into(),
                    "gpt-5.4".into(),
                    "verify wrapper dedup".into(),
                ],
            },
            ProcSnapshotEntry {
                pid: 511,
                ppid: 510,
                state: 'R',
                starttime: 205,
                argv: vec![
                    "/nvm/lib/node_modules/@openai/codex/vendor/codex".into(),
                    "exec".into(),
                    "-m".into(),
                    "gpt-5.4".into(),
                    "verify wrapper dedup".into(),
                ],
            },
        ],
    };

    let roots = vec![("rt-plank".to_string(), 500)];
    let scanned = scan_proc_snapshot_for_runtimes(&snapshot, &roots);
    let workers = &scanned["rt-plank"];
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].id, "codex-exec-510-200");
    assert_eq!(workers[0].model.as_deref(), Some("gpt-5.4"));
    assert_eq!(workers[0].task.as_deref(), Some("verify wrapper dedup"));
}
