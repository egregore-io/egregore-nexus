use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use nexus_common::{
    agent_memory_settings_path, format_go_mem_limit_bytes, format_systemd_memory_property,
    format_systemd_tasks_max_property, parse_go_mem_limit_bytes, parse_systemd_memory_bytes,
    persist_agent_memory_settings, persist_agent_memory_settings_with_replace,
    read_agent_memory_settings, systemd_scope, validate_agent_id, validate_agy_go_mem_limit,
    validate_launch_env_entry, validate_tasks_max, AgentMemoryMode, AgentMemorySettings,
    AgentMemorySettingsUpdate, Config, MemoryProfileOverride, ScopeMemoryLimits,
    APPLY_POLICY_NEXT_NATURAL_RESTART, DEFAULT_AGENT_MEMORY_HIGH, DEFAULT_AGENT_MEMORY_MAX,
    DEFAULT_AGY_GOGC, DEFAULT_AGY_GOMEMLIMIT, MAX_TASKS_MAX, MIN_FINITE_MEMORY_BYTES,
    MIN_TASKS_MAX,
};

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
}

struct NexusHomeGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
    prev: Option<std::ffi::OsString>,
}

impl NexusHomeGuard {
    fn set(dir: &std::path::Path) -> Self {
        let lock = env_lock();
        let prev = std::env::var_os("NEXUS_HOME");
        std::env::set_var("NEXUS_HOME", dir);
        Self { _lock: lock, prev }
    }
}

impl Drop for NexusHomeGuard {
    fn drop(&mut self) {
        match &self.prev {
            Some(v) => std::env::set_var("NEXUS_HOME", v),
            None => std::env::remove_var("NEXUS_HOME"),
        }
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-agent-memory-{label}-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn defaults_and_response_match_wire_contract() {
    let settings = AgentMemorySettings::default();
    settings.validate().expect("default settings are valid");

    let resp = settings.to_response();
    assert_eq!(resp.defaults.memory_high, DEFAULT_AGENT_MEMORY_HIGH);
    assert_eq!(resp.defaults.memory_max, DEFAULT_AGENT_MEMORY_MAX);
    assert_eq!(resp.global.memory_high.as_deref(), Some("2G"));
    assert_eq!(resp.global.memory_max.as_deref(), Some("3G"));
    assert_eq!(resp.apply_policy, APPLY_POLICY_NEXT_NATURAL_RESTART);

    let agy = resp.harnesses.get("agy").expect("agy harness default");
    assert_eq!(
        agy.env.get("GOMEMLIMIT").map(String::as_str),
        Some(DEFAULT_AGY_GOMEMLIMIT)
    );
    assert_eq!(
        agy.env.get("GOGC").map(String::as_str),
        Some(DEFAULT_AGY_GOGC)
    );
    assert!(resp.agents.is_empty());

    let json = serde_json::to_value(&resp).unwrap();
    assert_eq!(json["defaults"]["memoryHigh"], "2G");
    assert_eq!(json["defaults"]["memoryMax"], "3G");
    assert_eq!(
        json["defaults"]["harnesses"]["agy"]["env"]["GOMEMLIMIT"],
        "1500MiB"
    );
    assert_eq!(json["defaults"]["harnesses"]["agy"]["env"]["GOGC"], "50");
    assert_eq!(json["applyPolicy"], "next_natural_restart");
}

#[test]
fn resolve_precedence_merges_global_harness_and_agent_overrides() {
    let mut settings = AgentMemorySettings::default();
    settings.harnesses.insert(
        "agy".to_string(),
        MemoryProfileOverride {
            memory_high: Some("2.5G".to_string()),
            memory_max: None,
            env: BTreeMap::from([
                ("GOMEMLIMIT".to_string(), "1500MiB".to_string()),
                ("GOGC".to_string(), "50".to_string()),
            ]),
            ..Default::default()
        },
    );
    settings.agents.insert(
        "a_01JAGENT".to_string(),
        MemoryProfileOverride {
            memory_high: None,
            memory_max: Some("6G".to_string()),
            env: BTreeMap::from([("GOMEMLIMIT".to_string(), "3000MiB".to_string())]),
            ..Default::default()
        },
    );
    settings.validate().unwrap();

    // Global only (claude)
    let claude = settings.resolve("claude", Some("a_other"));
    assert_eq!(claude.memory_high.as_deref(), Some("2G"));
    assert_eq!(claude.memory_max.as_deref(), Some("3G"));
    assert!(claude.env.is_empty());

    // Harness override (agy)
    let agy = settings.resolve("AGY", None);
    assert_eq!(agy.memory_high.as_deref(), Some("2.5G"));
    assert_eq!(agy.memory_max.as_deref(), Some("3G"));
    assert_eq!(
        agy.env.get("GOMEMLIMIT").map(String::as_str),
        Some("1572864000B")
    );
    assert_eq!(
        parse_go_mem_limit_bytes(agy.env.get("GOMEMLIMIT").unwrap()).unwrap(),
        1_572_864_000
    );
    assert_eq!(agy.env.get("GOGC").map(String::as_str), Some("50"));

    // Agent override merges over harness + global
    let agent = settings.resolve("agy", Some("a_01JAGENT"));
    assert_eq!(agent.memory_high.as_deref(), Some("2.5G"));
    assert_eq!(agent.memory_max.as_deref(), Some("6G"));
    assert_eq!(
        agent.env.get("GOMEMLIMIT").map(String::as_str),
        Some("3145728000B")
    );
    assert_eq!(
        parse_go_mem_limit_bytes(agent.env.get("GOMEMLIMIT").unwrap()).unwrap(),
        3_145_728_000
    );
    assert_eq!(agent.env.get("GOGC").map(String::as_str), Some("50"));

    // Cross-layer clamp: harness lowers max while agent raises only high (both valid vs global)
    let mut clamp_settings = AgentMemorySettings::default();
    clamp_settings.harnesses.insert(
        "agy".to_string(),
        MemoryProfileOverride {
            memory_high: None,
            memory_max: Some("2.5G".to_string()),
            env: BTreeMap::new(),
            ..Default::default()
        },
    );
    clamp_settings.agents.insert(
        "a_clamp".to_string(),
        MemoryProfileOverride {
            memory_high: Some("2.8G".to_string()),
            memory_max: None,
            env: BTreeMap::new(),
            ..Default::default()
        },
    );
    clamp_settings.validate().unwrap();
    let clamped = clamp_settings.resolve("agy", Some("a_clamp"));
    assert_eq!(clamped.memory_high.as_deref(), Some("2.5G"));
    assert_eq!(clamped.memory_max.as_deref(), Some("2.5G"));
}

#[test]
fn systemd_memory_size_parser_accepts_valid_and_rejects_invalid() {
    assert_eq!(parse_systemd_memory_bytes("infinity").unwrap(), None);
    assert_eq!(
        parse_systemd_memory_bytes("16777216").unwrap(),
        Some(MIN_FINITE_MEMORY_BYTES)
    );
    assert_eq!(
        parse_systemd_memory_bytes("16M").unwrap(),
        Some(16 * 1024 * 1024)
    );
    assert_eq!(
        parse_systemd_memory_bytes("1500MiB").unwrap(),
        Some(1500 * 1024 * 1024)
    );
    assert_eq!(
        parse_systemd_memory_bytes("1.5G").unwrap(),
        Some(15 * 1024 * 1024 * 1024 / 10)
    );
    assert_eq!(
        parse_systemd_memory_bytes("2.25TiB").unwrap(),
        Some(225 * 1024_u64.pow(4) / 100)
    );
    assert_eq!(
        parse_systemd_memory_bytes(&u64::MAX.to_string()).unwrap(),
        Some(u64::MAX)
    );

    for bad in [
        "",
        "0",
        "0G",
        "0.0G",
        "-2G",
        " 2G",
        "2G ",
        "2 G",
        "2G\n",
        "2G\r",
        "2G=3G",
        "2G,3G",
        "2G/3G",
        "15M",
        "16777215",
        "1.5",
        "1.1234G",
        "016777216",
        "18446744073709551616",
        "999999999T",
        "INFINITY",
        "2GB",
    ] {
        assert!(
            parse_systemd_memory_bytes(bad).is_err(),
            "expected {bad:?} to be rejected"
        );
    }
}

#[test]
fn validation_rejects_ordering_violations_and_reserved_env_keys() {
    // Global high > max
    let mut bad_global = AgentMemorySettings::default();
    bad_global.global.memory_high = Some("4G".to_string());
    bad_global.global.memory_max = Some("3G".to_string());
    assert!(bad_global.validate().is_err());

    // Harness own high > global max
    let mut bad_harness = AgentMemorySettings::default();
    bad_harness.harnesses.insert(
        "claude".to_string(),
        MemoryProfileOverride {
            memory_high: Some("4G".to_string()),
            memory_max: None,
            env: BTreeMap::new(),
            ..Default::default()
        },
    );
    assert!(bad_harness.validate().is_err());

    // Agent own high > own max (even when global allows)
    let mut bad_agent = AgentMemorySettings::default();
    bad_agent.agents.insert(
        "a_01J".to_string(),
        MemoryProfileOverride {
            memory_high: Some("5G".to_string()),
            memory_max: Some("4G".to_string()),
            env: BTreeMap::new(),
            ..Default::default()
        },
    );
    assert!(bad_agent.validate().is_err());

    // Effective global high > agent own max
    let mut bad_agent_vs_global = AgentMemorySettings::default();
    bad_agent_vs_global.agents.insert(
        "a_01J".to_string(),
        MemoryProfileOverride {
            memory_high: None,
            memory_max: Some("1G".to_string()),
            env: BTreeMap::new(),
            ..Default::default()
        },
    );
    assert!(bad_agent_vs_global.validate().is_err());

    // Infinity max permits finite high
    let mut inf = AgentMemorySettings::default();
    inf.global.memory_max = Some("infinity".to_string());
    inf.global.memory_high = Some("8G".to_string());
    inf.validate().unwrap();

    // Reserved env keys (case-insensitive)
    for reserved in [
        "NEXUS_HOME",
        "nexus_client_key",
        "CODEX_HOME",
        "DYLD_INSERT_LIBRARIES",
        "CLAUDE_CONFIG_DIR",
        "CLAUDE_CODE_SESSION_ID",
        "HERMES_HOME",
        "OPENCODE_HOME",
        "OPENCODE_CONFIG_DIR",
        "PATH",
        "path",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "LD_PRELOAD",
        "LD_LIBRARY_PATH",
        "DBUS_SESSION_BUS_ADDRESS",
        "XDG_RUNTIME_DIR",
        "TERM",
        "COLORTERM",
        "NO_COLOR",
    ] {
        assert!(
            validate_launch_env_entry(reserved, "1").is_err(),
            "expected reserved key {reserved:?} to fail"
        );
    }

    assert!(validate_launch_env_entry("1BAD", "x").is_err());
    assert!(validate_launch_env_entry("BAD-KEY", "x").is_err());
    assert!(validate_launch_env_entry("GOOD_KEY", "a\nb").is_err());
    assert!(validate_launch_env_entry("GOOD_KEY", "a\0b").is_err());
    assert!(validate_launch_env_entry("GOOD_KEY", &"x".repeat(4097)).is_err());
    validate_launch_env_entry("GOMEMLIMIT", "1500MiB").unwrap();
}

#[test]
fn round_trip_update_accepts_get_response_and_rejects_bad_policy() {
    let resp = AgentMemorySettings::default().to_response();
    let raw = serde_json::to_value(&resp).unwrap();
    let update: AgentMemorySettingsUpdate = serde_json::from_value(raw).unwrap();
    let settings = update.into_settings().unwrap();
    assert_eq!(settings, AgentMemorySettings::default());

    // Arbitrary defaults object echoed by a client is accepted and ignored
    let arbitrary_defaults = serde_json::json!({
        "defaults": { "note": "ignored-on-put" },
        "global": { "memoryHigh": "2G", "memoryMax": "3G" },
        "harnesses": {},
        "agents": {},
        "applyPolicy": "next_natural_restart"
    });
    let update_any: AgentMemorySettingsUpdate = serde_json::from_value(arbitrary_defaults).unwrap();
    let parsed_any = update_any.into_settings().unwrap();
    assert!(parsed_any.harnesses.is_empty());

    let bad_policy = serde_json::json!({
        "global": { "memoryHigh": "2G", "memoryMax": "3G" },
        "harnesses": {},
        "agents": {},
        "applyPolicy": "immediate"
    });
    let bad: AgentMemorySettingsUpdate = serde_json::from_value(bad_policy).unwrap();
    assert!(bad.into_settings().is_err());
}

#[test]
fn persist_writes_0600_atomically_refuses_symlinks_and_loads_config_overlay() {
    let dir = temp_dir("persist");
    let mut custom = AgentMemorySettings::default();
    custom.global.memory_high = Some("4G".to_string());
    custom.global.memory_max = Some("6G".to_string());
    custom.agents.insert(
        "a_01JTEST".to_string(),
        MemoryProfileOverride {
            memory_high: Some("1G".to_string()),
            memory_max: Some("2G".to_string()),
            env: BTreeMap::from([("GOGC".to_string(), "25".to_string())]),
            ..Default::default()
        },
    );

    persist_agent_memory_settings(&dir, &custom).unwrap();
    let path = agent_memory_settings_path(&dir);
    assert!(path.is_file());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    let loaded = read_agent_memory_settings(&dir).unwrap().unwrap();
    assert_eq!(loaded, custom);

    // nexus.toml snake_case [agent_memory.global] loads cleanly and keeps agy env defaults
    let toml_dir = temp_dir("toml");
    std::fs::write(
        toml_dir.join("nexus.toml"),
        "[agent_memory.global]\nmemory_high = \"3G\"\nmemory_max = \"5G\"\n",
    )
    .unwrap();
    {
        let _guard = NexusHomeGuard::set(&toml_dir);
        let cfg = Config::try_load().unwrap();
        assert_eq!(cfg.agent_memory.global.memory_high.as_deref(), Some("3G"));
        assert_eq!(cfg.agent_memory.global.memory_max.as_deref(), Some("5G"));
        let agy = cfg.agent_memory.resolve("agy", None);
        assert_eq!(
            agy.env.get("GOMEMLIMIT").map(String::as_str),
            Some("1572864000B")
        );
        assert_eq!(
            parse_go_mem_limit_bytes(agy.env.get("GOMEMLIMIT").unwrap()).unwrap(),
            1_572_864_000
        );
        assert_eq!(
            agy.env.get("GOGC").map(String::as_str),
            Some(DEFAULT_AGY_GOGC)
        );
    }

    // Config::try_load loads TOML + agent-memory.json overlay (json wins over toml)
    std::fs::write(
        dir.join("nexus.toml"),
        "[agent_memory.global]\nmemory_high = \"1G\"\nmemory_max = \"2G\"\n",
    )
    .unwrap();
    {
        let _guard = NexusHomeGuard::set(&dir);
        let cfg = Config::try_load().unwrap();
        assert_eq!(cfg.agent_memory, custom);
    }

    // Malformed agent-memory.json fails closed
    let bad_dir = temp_dir("malformed");
    std::fs::write(agent_memory_settings_path(&bad_dir), "{not valid json").unwrap();
    assert!(read_agent_memory_settings(&bad_dir).is_err());
    {
        let _guard = NexusHomeGuard::set(&bad_dir);
        assert!(Config::try_load().is_err());
    }

    // Symlink target is refused for both read and write
    #[cfg(unix)]
    {
        let sym_dir = temp_dir("symlink");
        let target = sym_dir.join("real.json");
        std::fs::write(&target, "{}").unwrap();
        std::os::unix::fs::symlink(&target, agent_memory_settings_path(&sym_dir)).unwrap();
        assert!(read_agent_memory_settings(&sym_dir).is_err());
        assert!(persist_agent_memory_settings(&sym_dir, &custom).is_err());
        let _ = std::fs::remove_dir_all(&sym_dir);
    }

    let _ = std::fs::remove_dir_all(&toml_dir);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&bad_dir);
}

#[test]
fn systemd_memory_property_normalizes_finite_values_to_decimal_bytes_and_keeps_infinity() {
    for (input, expected) in [
        ("infinity", "infinity"),
        ("16777216", "16777216"),
        ("16M", "16777216"),
        ("1500MiB", "1572864000"),
        ("1.5G", "1610612736"),
        ("2G", "2147483648"),
        ("3G", "3221225472"),
        ("2.25TiB", "2473901162496"),
    ] {
        assert_eq!(
            format_systemd_memory_property(input).unwrap(),
            expected,
            "unexpected normalized systemd property for {input:?}"
        );
    }

    for bad in ["", "0G", "15M", "2GB", "2G=3G", "2G\n", "INFINITY"] {
        assert!(
            format_systemd_memory_property(bad).is_err(),
            "expected {bad:?} to fail normalization"
        );
    }

    let (prog, args) = systemd_scope::build_systemd_user_scope_command_with_memory(
        "acp",
        "agy",
        "/usr/bin/agy",
        &["acp".to_string()],
        false,
        Some("1500MiB"),
        Some("2.25TiB"),
    )
    .unwrap();
    assert_eq!(prog, "systemd-run");
    assert!(args.contains(&"--property=MemoryHigh=1572864000".to_string()));
    assert!(args.contains(&"--property=MemoryMax=2473901162496".to_string()));
    assert!(!args.contains(&"--property=Before=nexus-daemon.service".to_string()));

    // Fail-closed validation runs even when NEXUS_NO_SYSTEMD_SCOPE=1 is set.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _lock = env_lock();
    let prev = std::env::var_os(systemd_scope::NO_SYSTEMD_SCOPE_ENV);
    std::env::set_var(systemd_scope::NO_SYSTEMD_SCOPE_ENV, "1");
    let opt_out = rt.block_on(systemd_scope::wrap_in_systemd_user_scope_with_memory_async(
        "acp",
        "agy",
        "/usr/bin/agy",
        &["acp".to_string()],
        false,
        Some("2G"),
        Some("3G"),
    ));
    let bad_with_opt_out =
        rt.block_on(systemd_scope::wrap_in_systemd_user_scope_with_memory_async(
            "acp",
            "agy",
            "/usr/bin/agy",
            &["acp".to_string()],
            false,
            Some("15M"),
            None,
        ));
    match prev {
        Some(v) => std::env::set_var(systemd_scope::NO_SYSTEMD_SCOPE_ENV, v),
        None => std::env::remove_var(systemd_scope::NO_SYSTEMD_SCOPE_ENV),
    }
    assert_eq!(opt_out.unwrap(), None);
    assert!(bad_with_opt_out.is_err());
}

#[test]
fn failed_replacement_preserves_prior_persisted_bytes_and_cleans_up_temp() {
    let dir = temp_dir("replace-fail");
    let mut initial = AgentMemorySettings::default();
    initial.global.memory_high = Some("2G".to_string());
    initial.global.memory_max = Some("3G".to_string());
    persist_agent_memory_settings(&dir, &initial).unwrap();

    let path = agent_memory_settings_path(&dir);
    let before_bytes = std::fs::read(&path).unwrap();

    let mut replacement = AgentMemorySettings::default();
    replacement.global.memory_high = Some("4G".to_string());
    replacement.global.memory_max = Some("6G".to_string());

    let err = persist_agent_memory_settings_with_replace(&dir, &replacement, |_tmp, _dst| {
        Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "simulated atomic replace failure",
        ))
    })
    .expect_err("simulated replacement failure must return Err");
    assert!(err.contains("simulated atomic replace failure"));

    // Prior accepted policy bytes remain byte-identical on disk and no stray temp file survives.
    let after_bytes = std::fs::read(&path).unwrap();
    assert_eq!(after_bytes, before_bytes);
    let loaded = read_agent_memory_settings(&dir).unwrap().unwrap();
    assert_eq!(loaded, initial);
    let entries: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec!["agent-memory.json"]);

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
fn pid_exists(pid: i32) -> bool {
    if pid <= 1 {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    }
    #[cfg(not(target_os = "linux"))]
    {
        // SAFETY: `kill(pid, 0)` only probes process existence.
        unsafe { libc::kill(pid, 0) == 0 }
    }
}

#[cfg(unix)]
fn write_stalled_probe_script(dir: &std::path::Path, pid_file: &std::path::Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let script = dir.join("stalled-systemd-run");
    let body = format!(
        "#!/bin/sh\nsleep 30 &\nchild=$!\nprintf '%s %s\\n' \"$$\" \"$child\" > \"{}\"\nwait\n",
        pid_file.display()
    );
    std::fs::write(&script, body).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    script
}

#[cfg(unix)]
fn read_recorded_pids(pid_file: &std::path::Path) -> Option<(i32, i32)> {
    let raw = std::fs::read_to_string(pid_file).ok()?;
    let mut parts = raw.split_whitespace();
    let root: i32 = parts.next()?.parse().ok()?;
    let child: i32 = parts.next()?.parse().ok()?;
    Some((root, child))
}

#[cfg(unix)]
#[test]
fn stalled_systemd_probe_bounds_wait_keeps_sibling_tasks_moving_and_kills_descendant() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let dir = temp_dir("stalled-probe");
    let pid_file = dir.join("pids.txt");
    let script = write_stalled_probe_script(&dir, &pid_file);

    // Use a single-threaded Tokio runtime to prove a stalled probe never blocks the reactor thread.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_bg = ticks.clone();
        let ticker = tokio::spawn(async move {
            for _ in 0..40 {
                ticks_bg.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        let start = Instant::now();
        let outcome = systemd_scope::probe_systemd_user_scope_binary_with_budget(
            script.to_str().unwrap(),
            Duration::from_millis(350),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(
            matches!(
                outcome,
                systemd_scope::BoundedCommandOutcome::TimedOutReaped
                    | systemd_scope::BoundedCommandOutcome::TimedOutReapPending
            ),
            "stalled probe must time out cleanly, got {outcome:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "stalled probe exceeded bounded budget: {elapsed:?}"
        );
        assert!(
            ticks.load(Ordering::Relaxed) >= 3,
            "sibling task on single-threaded reactor must keep making progress during stalled probe (ticks={})",
            ticks.load(Ordering::Relaxed)
        );
        ticker.abort();

        let (root_pid, child_pid) = read_recorded_pids(&pid_file)
            .expect("stalled probe helper must have started and recorded root + descendant pids");
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && (pid_exists(root_pid) || pid_exists(child_pid)) {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(
            !pid_exists(root_pid),
            "timed-out probe root {root_pid} must be killed and reaped"
        );
        assert!(
            !pid_exists(child_pid),
            "timed-out probe descendant {child_pid} must be killed by process-group SIGKILL"
        );
    });

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn aborted_systemd_probe_before_budget_kills_process_group_and_descendant() {
    use std::time::{Duration, Instant};

    let dir = temp_dir("aborted-probe");
    let pid_file = dir.join("pids.txt");
    let script = write_stalled_probe_script(&dir, &pid_file);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let program = script.to_string_lossy().into_owned();
        let probe = tokio::spawn(async move {
            systemd_scope::probe_systemd_user_scope_binary_with_budget(
                &program,
                Duration::from_secs(10),
            )
            .await
        });

        let wait_deadline = Instant::now() + Duration::from_secs(2);
        let (root_pid, child_pid) = loop {
            if let Some(pids) = read_recorded_pids(&pid_file) {
                break pids;
            }
            assert!(
                Instant::now() < wait_deadline,
                "stalled helper failed to record root and descendant pids"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };

        probe.abort();
        let _ = probe.await;

        let cleanup_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < cleanup_deadline && (pid_exists(root_pid) || pid_exists(child_pid)) {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(
            !pid_exists(root_pid),
            "aborted probe root {root_pid} must be killed and reaped"
        );
        assert!(
            !pid_exists(child_pid),
            "aborted probe descendant {child_pid} must be killed by armed group guard"
        );
    });

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tasks_max_and_agy_go_mem_limit_validation_and_systemd_scope_args() {
    assert_eq!(validate_tasks_max(MIN_TASKS_MAX).unwrap(), 1);
    assert_eq!(validate_tasks_max(512).unwrap(), 512);
    assert_eq!(validate_tasks_max(MAX_TASKS_MAX).unwrap(), 1_000_000);
    assert_eq!(format_systemd_tasks_max_property(256).unwrap(), "256");

    assert!(validate_tasks_max(0).is_err());
    assert!(validate_tasks_max(MAX_TASKS_MAX + 1).is_err());
    assert!(format_systemd_tasks_max_property(0).is_err());

    for (good, expected_bytes) in [
        ("1", 1_i64),
        ("1B", 1),
        ("16777216", 16_777_216),
        ("1572864000B", 1_572_864_000),
        ("512KiB", 512 * 1024),
        ("1500MiB", 1_572_864_000),
        ("2048MiB", 2_147_483_648),
        ("3GiB", 3_221_225_472),
        ("2TiB", 2_199_023_255_552),
        ("9223372036854775807", i64::MAX),
        ("9223372036854775807B", i64::MAX),
        ("8388607TiB", 9_223_370_937_343_148_032),
    ] {
        validate_agy_go_mem_limit(good).unwrap_or_else(|e| panic!("expected {good:?} valid: {e}"));
        assert_eq!(
            parse_go_mem_limit_bytes(good).unwrap(),
            expected_bytes,
            "unexpected parsed bytes for {good:?}"
        );
        assert_eq!(
            format_go_mem_limit_bytes(good).unwrap(),
            format!("{expected_bytes}B"),
            "unexpected normalized Go byte string for {good:?}"
        );
    }
    for bad in [
        "",
        "0",
        "0B",
        "0GiB",
        "-1GiB",
        "-1",
        "+1GiB",
        "15M",
        "2G",
        "512K",
        "512M",
        "1T",
        "2048MB",
        "2GB",
        "100%",
        "8EiB",
        "1.5GiB",
        "1.5G",
        "1.5",
        "2gib",
        "2Gib",
        "2b",
        "GiB",
        "infinity",
        "1500MiB\n",
        " 1GiB",
        "1GiB ",
        "bad",
        "9223372036854775808",
        "8388608TiB",
        "9000000TiB",
        "18446744073709551615",
    ] {
        assert!(
            validate_agy_go_mem_limit(bad).is_err(),
            "expected agyGoMemLimit {bad:?} to be rejected"
        );
        assert!(
            parse_go_mem_limit_bytes(bad).is_err(),
            "expected parse_go_mem_limit_bytes({bad:?}) to fail"
        );
    }

    let limits = ScopeMemoryLimits {
        memory_high: Some("1500MiB".to_string()),
        memory_max: Some("3G".to_string()),
        tasks_max: Some(512),
    };
    assert!(!limits.is_empty());
    assert!(ScopeMemoryLimits::default().is_empty());

    let (prog, args) = systemd_scope::build_systemd_user_scope_command_with_limits(
        "acp",
        "quartz",
        "/usr/bin/agy",
        &["acp".to_string()],
        false,
        &limits,
    )
    .unwrap();
    assert_eq!(prog, "systemd-run");
    assert!(args.contains(&"--property=MemoryHigh=1572864000".to_string()));
    assert!(args.contains(&"--property=MemoryMax=3221225472".to_string()));
    assert!(args.contains(&"--property=TasksMax=512".to_string()));

    // Invalid tasks_max fails closed even when NEXUS_NO_SYSTEMD_SCOPE=1 is set.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _lock = env_lock();
    let prev = std::env::var_os(systemd_scope::NO_SYSTEMD_SCOPE_ENV);
    std::env::set_var(systemd_scope::NO_SYSTEMD_SCOPE_ENV, "1");
    let bad_tasks = ScopeMemoryLimits {
        memory_high: Some("2G".to_string()),
        memory_max: Some("3G".to_string()),
        tasks_max: Some(0),
    };
    let res = rt.block_on(systemd_scope::wrap_in_systemd_user_scope_with_limits_async(
        "acp",
        "quartz",
        "/usr/bin/agy",
        &["acp".to_string()],
        false,
        &bad_tasks,
    ));
    match prev {
        Some(v) => std::env::set_var(systemd_scope::NO_SYSTEMD_SCOPE_ENV, v),
        None => std::env::remove_var(systemd_scope::NO_SYSTEMD_SCOPE_ENV),
    }
    assert!(res.is_err());
}

#[test]
fn per_agent_modes_effective_resolution_validation_and_legacy_json_migration() {
    // Legacy T-661 JSON (without mode, tasksMax, or agyGoMemLimit) loads cleanly as custom.
    let legacy_json = r#"{
        "global": { "memoryHigh": "2G", "memoryMax": "3G" },
        "harnesses": {
            "agy": { "env": { "GOMEMLIMIT": "1500MiB", "GOGC": "50" } }
        },
        "agents": {
            "a_legacy": { "memoryHigh": "3G", "memoryMax": "4G" }
        }
    }"#;
    let legacy: AgentMemorySettings = serde_json::from_str(legacy_json).unwrap();
    legacy.validate().unwrap();
    let eff_legacy_agy = legacy.effective_for_agent(Some("agy"), Some("a_legacy"));
    assert_eq!(eff_legacy_agy.mode, AgentMemoryMode::Custom);
    assert_eq!(eff_legacy_agy.memory_high.as_deref(), Some("3G"));
    assert_eq!(eff_legacy_agy.memory_max.as_deref(), Some("4G"));
    assert_eq!(eff_legacy_agy.tasks_max, None);
    assert_eq!(eff_legacy_agy.agy_go_mem_limit.as_deref(), Some("1500MiB"));
    assert_eq!(
        eff_legacy_agy.env.get("GOMEMLIMIT").map(String::as_str),
        Some("1572864000B")
    );
    assert_eq!(
        parse_go_mem_limit_bytes(eff_legacy_agy.env.get("GOMEMLIMIT").unwrap()).unwrap(),
        1_572_864_000
    );
    assert_eq!(
        eff_legacy_agy.env.get("GOGC").map(String::as_str),
        Some("50")
    );

    // Known non-agy harness does not falsely inherit agy's GOMEMLIMIT.
    let eff_legacy_claude = legacy.effective_for_agent(Some("claude"), Some("a_legacy"));
    assert_eq!(eff_legacy_claude.agy_go_mem_limit, None);
    assert!(eff_legacy_claude.env.is_empty());

    // Global tasksMax + per-agent inherit / custom / none resolution.
    let mut settings = AgentMemorySettings::default();
    settings.global.tasks_max = Some(256);
    settings.global.agy_go_mem_limit = Some("2048MiB".to_string());
    settings.harnesses.insert(
        "codex".to_string(),
        MemoryProfileOverride {
            memory_high: Some("3G".to_string()),
            memory_max: Some("5G".to_string()),
            tasks_max: Some(512),
            ..Default::default()
        },
    );
    settings.agents.insert(
        "a_custom".to_string(),
        MemoryProfileOverride {
            mode: Some(AgentMemoryMode::Custom),
            memory_high: Some("4G".to_string()),
            memory_max: Some("6G".to_string()),
            tasks_max: Some(1024),
            agy_go_mem_limit: Some("3000MiB".to_string()),
            env: BTreeMap::new(),
        },
    );
    settings.agents.insert(
        "a_none".to_string(),
        MemoryProfileOverride {
            mode: Some(AgentMemoryMode::None),
            ..Default::default()
        },
    );
    settings.validate().unwrap();

    // Inherit (no stored override) — harness-aware matches resolve() identically
    let eff_inherit_agy = settings.effective_for_agent(Some("agy"), Some("a_other"));
    assert_eq!(eff_inherit_agy.mode, AgentMemoryMode::Inherit);
    assert_eq!(eff_inherit_agy.memory_high.as_deref(), Some("2G"));
    assert_eq!(eff_inherit_agy.memory_max.as_deref(), Some("3G"));
    assert_eq!(eff_inherit_agy.tasks_max, Some(256));
    assert_eq!(eff_inherit_agy.agy_go_mem_limit.as_deref(), Some("2048MiB"));
    let norm = eff_inherit_agy.normalized_scope_limits().unwrap();
    assert_eq!(norm.memory_high.as_deref(), Some("2147483648"));
    assert_eq!(norm.memory_max.as_deref(), Some("3221225472"));
    assert_eq!(norm.tasks_max, Some(256));

    let eff_inherit_codex = settings.effective_for_agent(Some("codex"), Some("a_other"));
    assert_eq!(eff_inherit_codex.memory_high.as_deref(), Some("3G"));
    assert_eq!(eff_inherit_codex.memory_max.as_deref(), Some("5G"));
    assert_eq!(eff_inherit_codex.tasks_max, Some(512));
    assert_eq!(eff_inherit_codex.agy_go_mem_limit, None);

    // Unregistered agent (harness = None) resolves global < agent without inventing harness defaults.
    let eff_unknown = settings.effective_for_agent(None, Some("a_other"));
    assert_eq!(eff_unknown.mode, AgentMemoryMode::Inherit);
    assert_eq!(eff_unknown.memory_high.as_deref(), Some("2G"));
    assert_eq!(eff_unknown.memory_max.as_deref(), Some("3G"));
    assert_eq!(eff_unknown.tasks_max, Some(256));
    assert_eq!(eff_unknown.agy_go_mem_limit.as_deref(), Some("2048MiB"));

    // Custom
    let eff_custom = settings.effective_for_agent(Some("agy"), Some("a_custom"));
    assert_eq!(eff_custom.mode, AgentMemoryMode::Custom);
    assert_eq!(eff_custom.memory_high.as_deref(), Some("4G"));
    assert_eq!(eff_custom.memory_max.as_deref(), Some("6G"));
    assert_eq!(eff_custom.tasks_max, Some(1024));
    assert_eq!(eff_custom.agy_go_mem_limit.as_deref(), Some("3000MiB"));
    let resolved_custom_agy = settings.resolve("agy", Some("a_custom"));
    assert_eq!(resolved_custom_agy.tasks_max, Some(1024));
    assert_eq!(
        resolved_custom_agy
            .env
            .get("GOMEMLIMIT")
            .map(String::as_str),
        Some("3145728000B")
    );
    assert_eq!(
        parse_go_mem_limit_bytes(resolved_custom_agy.env.get("GOMEMLIMIT").unwrap()).unwrap(),
        3_145_728_000
    );
    assert!(resolved_custom_agy.unset_env.is_empty());

    // Tampered invalid stored GOMEMLIMIT / agyGoMemLimit fails closed in resolve() (never emits
    // invalid syntax to Go runtime).
    let mut tampered = settings.clone();
    tampered.agents.insert(
        "a_tampered_field".to_string(),
        MemoryProfileOverride {
            mode: Some(AgentMemoryMode::Custom),
            agy_go_mem_limit: Some("2G".to_string()),
            ..Default::default()
        },
    );
    tampered.agents.insert(
        "a_tampered_env".to_string(),
        MemoryProfileOverride {
            mode: Some(AgentMemoryMode::Custom),
            env: BTreeMap::from([("GOMEMLIMIT".to_string(), "9000000TiB".to_string())]),
            ..Default::default()
        },
    );
    assert!(tampered.validate().is_err());
    let resolved_tampered_field = tampered.resolve("agy", Some("a_tampered_field"));
    assert_eq!(resolved_tampered_field.agy_go_mem_limit, None);
    assert!(!resolved_tampered_field.env.contains_key("GOMEMLIMIT"));
    let resolved_tampered_env = tampered.resolve("agy", Some("a_tampered_env"));
    assert_eq!(resolved_tampered_env.agy_go_mem_limit, None);
    assert!(!resolved_tampered_env.env.contains_key("GOMEMLIMIT"));

    // None explicitly disables MemoryHigh, MemoryMax, TasksMax, and GOMEMLIMIT
    let eff_none = settings.effective_for_agent(Some("agy"), Some("a_none"));
    assert_eq!(eff_none.mode, AgentMemoryMode::None);
    assert!(eff_none.scope_limits().is_empty());
    assert_eq!(eff_none.agy_go_mem_limit, None);
    let resolved_none_agy = settings.resolve("agy", Some("a_none"));
    assert_eq!(resolved_none_agy.mode, AgentMemoryMode::None);
    assert!(resolved_none_agy.scope_limits().is_empty());
    assert_eq!(resolved_none_agy.agy_go_mem_limit, None);
    assert!(resolved_none_agy.env.is_empty());
    assert_eq!(resolved_none_agy.unset_env, vec!["GOMEMLIMIT"]);

    // Saving `mode: "inherit"` cleans up the override entry from `agents`
    let update: AgentMemorySettingsUpdate = serde_json::from_value(serde_json::json!({
        "global": { "memoryHigh": "2G", "memoryMax": "3G", "tasksMax": 256 },
        "harnesses": {},
        "agents": {
            "a_reset": { "mode": "inherit" },
            "a_keep": { "mode": "none" }
        }
    }))
    .unwrap();
    let cleaned = update.into_settings().unwrap();
    assert!(!cleaned.agents.contains_key("a_reset"));
    assert_eq!(
        cleaned.agents.get("a_keep").and_then(|o| o.mode),
        Some(AgentMemoryMode::None)
    );

    // Reject conflicting fields with none/inherit, conflicting agyGoMemLimit vs env.GOMEMLIMIT,
    // invalid agent IDs, and tasksMax=0.
    let bad_none: AgentMemorySettingsUpdate = serde_json::from_value(serde_json::json!({
        "global": { "memoryHigh": "2G", "memoryMax": "3G" },
        "harnesses": {},
        "agents": {
            "a_bad": { "mode": "none", "memoryMax": "4G" }
        }
    }))
    .unwrap();
    assert!(bad_none.into_settings().is_err());

    let bad_inherit: AgentMemorySettingsUpdate = serde_json::from_value(serde_json::json!({
        "global": { "memoryHigh": "2G", "memoryMax": "3G" },
        "harnesses": {},
        "agents": {
            "a_bad": { "mode": "inherit", "tasksMax": 128 }
        }
    }))
    .unwrap();
    assert!(bad_inherit.into_settings().is_err());

    let bad_conflict: AgentMemorySettingsUpdate = serde_json::from_value(serde_json::json!({
        "global": { "memoryHigh": "2G", "memoryMax": "3G" },
        "harnesses": {},
        "agents": {
            "a_bad": {
                "mode": "custom",
                "agyGoMemLimit": "2000MiB",
                "env": { "GOMEMLIMIT": "1000MiB" }
            }
        }
    }))
    .unwrap();
    assert!(bad_conflict.into_settings().is_err());

    for bad_id in [
        "",
        "bad id",
        "../escape",
        "a/b",
        "a\\b",
        "a\nb",
        &"a".repeat(257),
    ] {
        assert!(
            validate_agent_id(bad_id).is_err(),
            "expected agent id {bad_id:?} to be rejected"
        );
    }
    validate_agent_id(&"a".repeat(256)).unwrap();

    // Persistence round-trip with tasksMax + custom + none modes
    let dir = temp_dir("modes");
    persist_agent_memory_settings(&dir, &settings).unwrap();
    let loaded = read_agent_memory_settings(&dir).unwrap().unwrap();
    assert_eq!(loaded, settings);
    let _ = std::fs::remove_dir_all(&dir);
}
