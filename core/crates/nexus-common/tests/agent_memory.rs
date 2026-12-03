use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use nexus_common::{
    agent_memory_settings_path, format_systemd_memory_property, parse_systemd_memory_bytes,
    persist_agent_memory_settings, persist_agent_memory_settings_with_replace,
    read_agent_memory_settings, systemd_scope, validate_launch_env_entry, AgentMemorySettings,
    AgentMemorySettingsUpdate, Config, MemoryProfileOverride,
    APPLY_POLICY_NEXT_NATURAL_RESTART, DEFAULT_AGENT_MEMORY_HIGH, DEFAULT_AGENT_MEMORY_MAX,
    DEFAULT_AGY_GOGC, DEFAULT_AGY_GOMEMLIMIT, MIN_FINITE_MEMORY_BYTES,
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
    assert_eq!(agy.env.get("GOGC").map(String::as_str), Some(DEFAULT_AGY_GOGC));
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
        },
    );
    settings.agents.insert(
        "a_01JAGENT".to_string(),
        MemoryProfileOverride {
            memory_high: None,
            memory_max: Some("6G".to_string()),
            env: BTreeMap::from([("GOMEMLIMIT".to_string(), "3000MiB".to_string())]),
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
    assert_eq!(agy.env.get("GOMEMLIMIT").map(String::as_str), Some("1500MiB"));
    assert_eq!(agy.env.get("GOGC").map(String::as_str), Some("50"));

    // Agent override merges over harness + global
    let agent = settings.resolve("agy", Some("a_01JAGENT"));
    assert_eq!(agent.memory_high.as_deref(), Some("2.5G"));
    assert_eq!(agent.memory_max.as_deref(), Some("6G"));
    assert_eq!(agent.env.get("GOMEMLIMIT").map(String::as_str), Some("3000MiB"));
    assert_eq!(agent.env.get("GOGC").map(String::as_str), Some("50"));

    // Cross-layer clamp: harness lowers max while agent raises only high (both valid vs global)
    let mut clamp_settings = AgentMemorySettings::default();
    clamp_settings.harnesses.insert(
        "agy".to_string(),
        MemoryProfileOverride {
            memory_high: None,
            memory_max: Some("2.5G".to_string()),
            env: BTreeMap::new(),
        },
    );
    clamp_settings.agents.insert(
        "a_clamp".to_string(),
        MemoryProfileOverride {
            memory_high: Some("2.8G".to_string()),
            memory_max: None,
            env: BTreeMap::new(),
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
        assert_eq!(agy.env.get("GOMEMLIMIT").map(String::as_str), Some(DEFAULT_AGY_GOMEMLIMIT));
        assert_eq!(agy.env.get("GOGC").map(String::as_str), Some(DEFAULT_AGY_GOGC));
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
    let bad_with_opt_out = rt.block_on(systemd_scope::wrap_in_systemd_user_scope_with_memory_async(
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
