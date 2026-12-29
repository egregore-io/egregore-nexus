use std::path::Path;

use nexus_common::ScopeMemoryLimits;
use nexus_mux::{
    build_detached_command_args, build_detached_command_args_with_limits, SpawnMuxRequest,
};

#[test]
fn spawn_mux_request_defaults_memory_limits_to_none() {
    let req = SpawnMuxRequest::new("/usr/bin/nexus", "s_test", "/tmp/nexus", "claude");
    assert_eq!(req.memory_high, None);
    assert_eq!(req.memory_max, None);
    assert_eq!(req.tasks_max, None);
}

#[test]
fn detached_command_args_normalize_memory_properties_before_double_dash() {
    let (prog, args) = build_detached_command_args(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        Some("nexus-mux-s_test-1-1.scope"),
        Some("2G"),
        Some("3G"),
    )
    .expect("valid memory properties");

    assert_eq!(prog, "systemd-run");
    let dash_idx = args.iter().position(|a| a == "--").expect("-- separator");
    let before_dash = &args[..dash_idx];
    let after_dash = &args[dash_idx + 1..];

    assert!(before_dash.contains(&"--user".to_string()));
    assert!(before_dash.contains(&"--scope".to_string()));
    assert!(before_dash.contains(&"--unit=nexus-mux-s_test-1-1.scope".to_string()));
    assert!(before_dash.contains(&"--property=Before=nexus-daemon.service".to_string()));
    assert!(before_dash.contains(&"--property=MemoryHigh=2147483648".to_string()));
    assert!(before_dash.contains(&"--property=MemoryMax=3221225472".to_string()));
    assert_eq!(
        after_dash,
        &["/usr/bin/nexus", "mux-host", "--spec", "/tmp/spec.json"]
    );

    // IEC suffixes (MiB/TiB), decimals, and infinity are normalized for systemd v249 parse_size.
    let (_prog2, args2) = build_detached_command_args(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        Some("nexus-mux-s_test-1-2.scope"),
        Some("1500MiB"),
        Some("2.25TiB"),
    )
    .expect("IEC suffixes normalize to decimal bytes");
    assert!(args2.contains(&"--property=MemoryHigh=1572864000".to_string()));
    assert!(args2.contains(&"--property=MemoryMax=2473901162496".to_string()));

    let (_prog3, args3) = build_detached_command_args(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        Some("nexus-mux-s_test-1-3.scope"),
        Some("1.5G"),
        Some("infinity"),
    )
    .expect("decimal + infinity normalize");
    assert!(args3.contains(&"--property=MemoryHigh=1610612736".to_string()));
    assert!(args3.contains(&"--property=MemoryMax=infinity".to_string()));
}

#[test]
fn detached_command_args_omit_unset_memory_properties_and_work_without_scope() {
    let (prog, args) = build_detached_command_args(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        Some("nexus-mux-s_test-1-4.scope"),
        Some("1.5G"),
        None,
    )
    .expect("MemoryHigh only");
    assert_eq!(prog, "systemd-run");
    assert!(args.contains(&"--property=MemoryHigh=1610612736".to_string()));
    assert!(!args.iter().any(|a| a.starts_with("--property=MemoryMax=")));

    let (direct_prog, direct_args) = build_detached_command_args(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        None,
        Some("2G"),
        Some("3G"),
    )
    .expect("direct spawn without scope");
    assert_eq!(direct_prog, "/usr/bin/nexus");
    assert_eq!(direct_args, vec!["mux-host", "--spec", "/tmp/spec.json"]);
}

#[test]
fn detached_command_args_reject_malformed_memory_property_values() {
    for bad in [
        "", " 2G", "2G\n", "2G=3G", "2G,3G", "2G/3G", "15M", "2GB", "0G",
    ] {
        assert!(
            build_detached_command_args(
                Path::new("/usr/bin/nexus"),
                Path::new("/tmp/spec.json"),
                Some("nexus-mux-s_test-1-5.scope"),
                Some(bad),
                None,
            )
            .is_err(),
            "expected MemoryHigh={bad:?} to be rejected"
        );
        assert!(
            build_detached_command_args(
                Path::new("/usr/bin/nexus"),
                Path::new("/tmp/spec.json"),
                Some("nexus-mux-s_test-1-5.scope"),
                None,
                Some(bad),
            )
            .is_err(),
            "expected MemoryMax={bad:?} to be rejected"
        );
        // Fail closed even when direct spawn (scope_unit=None) is selected.
        assert!(
            build_detached_command_args(
                Path::new("/usr/bin/nexus"),
                Path::new("/tmp/spec.json"),
                None,
                Some(bad),
                None,
            )
            .is_err(),
            "expected MemoryHigh={bad:?} to fail closed without scope"
        );
    }
}

#[test]
fn detached_command_args_with_limits_propagates_tasks_max_and_rejects_zero() {
    let limits = ScopeMemoryLimits {
        memory_high: Some("2G".to_string()),
        memory_max: Some("3G".to_string()),
        tasks_max: Some(512),
    };
    let (prog, args) = build_detached_command_args_with_limits(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        Some("nexus-mux-s_tasks-1-1.scope"),
        &limits,
    )
    .expect("valid memory + tasks_max limits");
    assert_eq!(prog, "systemd-run");
    let dash = args.iter().position(|a| a == "--").expect("-- separator");
    let before = &args[..dash];
    assert!(before.contains(&"--property=MemoryHigh=2147483648".to_string()));
    assert!(before.contains(&"--property=MemoryMax=3221225472".to_string()));
    assert!(before.contains(&"--property=TasksMax=512".to_string()));

    // Mode "none" (empty limits) retains daemon-survival scope without Memory/Tasks properties.
    let (_p_none, args_none) = build_detached_command_args_with_limits(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        Some("nexus-mux-s_none-1-2.scope"),
        &ScopeMemoryLimits::default(),
    )
    .expect("mode=none mux scope");
    assert!(args_none.contains(&"--property=Before=nexus-daemon.service".to_string()));
    assert!(!args_none
        .iter()
        .any(|a| a.starts_with("--property=MemoryHigh=")));
    assert!(!args_none
        .iter()
        .any(|a| a.starts_with("--property=MemoryMax=")));
    assert!(!args_none
        .iter()
        .any(|a| a.starts_with("--property=TasksMax=")));

    // Invalid tasks_max=0 fails closed both with and without scope.
    let bad_tasks = ScopeMemoryLimits {
        memory_high: Some("2G".to_string()),
        memory_max: Some("3G".to_string()),
        tasks_max: Some(0),
    };
    assert!(build_detached_command_args_with_limits(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        Some("nexus-mux-s_bad-1-3.scope"),
        &bad_tasks,
    )
    .is_err());
    assert!(build_detached_command_args_with_limits(
        Path::new("/usr/bin/nexus"),
        Path::new("/tmp/spec.json"),
        None,
        &bad_tasks,
    )
    .is_err());
}
