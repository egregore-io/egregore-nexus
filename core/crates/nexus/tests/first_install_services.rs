#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Mutex;

use async_trait::async_trait;
use nexus::first_run::{run_setup, Components, SetupBackend};
use nexus::mcp_hub_service::McpHubServiceInstallOptions;
use nexus::pact_memory_service::{
    install, installed, launchd_plist, resolve_binary, systemd_unit, uninstall,
    PactMemoryServiceInstallOptions, PactMemoryServiceSpec,
    SYSTEMD_SERVICE as MEMORY_SYSTEMD_SERVICE,
};

static ENV_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn pact_memory_service_units_have_clean_ordering_caps_and_no_forced_offline() {
    let spec = PactMemoryServiceSpec {
        executable: PathBuf::from("/usr/local/bin/pact-memory-mcp"),
        home: PathBuf::from("/home/tester/.nexus"),
        path: "/usr/local/bin:/usr/bin:/bin".to_string(),
    };
    spec.validate().expect("valid spec");

    let unit = systemd_unit(&spec);
    assert!(unit.contains("After=nexus-mcp-hub.service"), "{unit}");
    assert!(unit.contains("Wants=nexus-mcp-hub.service"), "{unit}");
    assert!(
        !unit.contains("PartOf="),
        "must outlive daemon restarts:\n{unit}"
    );
    assert!(
        !unit.contains("BindsTo="),
        "must outlive daemon restarts:\n{unit}"
    );
    assert!(
        !unit.contains("Requires="),
        "must outlive daemon restarts:\n{unit}"
    );
    assert!(
        !unit.contains("Before=nexus-daemon.service"),
        "must not form ordering cycle with nexus-mcp-hub.service:\n{unit}"
    );
    assert!(
        !unit.contains("HF_HUB_OFFLINE"),
        "must not force HF_HUB_OFFLINE=1 before first-run model cache bootstrap:\n{unit}"
    );
    assert!(unit.contains("MemoryMax=1024M"), "{unit}");
    assert!(unit.contains("ORT_INTRA_THREADS=1"), "{unit}");
    assert!(
        unit.contains("PACT_MEMORY_EMBEDDER_IDLE_UNLOAD_SECS=300"),
        "{unit}"
    );

    let plist = launchd_plist(&spec);
    assert!(
        plist.contains("io.egregore.nexus.pact-memory-mcp"),
        "{plist}"
    );
    assert!(!plist.contains("HF_HUB_OFFLINE"), "{plist}");
    assert!(
        plist.contains("<key>ORT_INTRA_THREADS</key><string>1</string>"),
        "{plist}"
    );
}

#[derive(Default)]
struct FullStackFake {
    calls: Vec<&'static str>,
}

#[async_trait(?Send)]
impl SetupBackend for FullStackFake {
    fn components(&mut self) -> Components {
        Components {
            mcp_hub: true,
            pact_memory: true,
            gateway: true,
            webconsole: true,
        }
    }
    fn ask(&mut self, _: Components) -> Result<bool, String> {
        self.calls.push("ask");
        Ok(true)
    }
    async fn daemon(&mut self) -> Result<(), String> {
        self.calls.push("daemon");
        Ok(())
    }
    async fn mcp_hub(&mut self) -> Result<(), String> {
        self.calls.push("mcp_hub");
        Ok(())
    }
    async fn pact_memory(&mut self) -> Result<(), String> {
        self.calls.push("pact_memory");
        Ok(())
    }
    async fn gateway(&mut self) -> Result<(), String> {
        self.calls.push("gateway");
        Ok(())
    }
    async fn webconsole(&mut self) -> Result<(), String> {
        self.calls.push("webconsole");
        Ok(())
    }
    fn remember(&mut self, accepted: bool) -> Result<(), String> {
        self.calls.push(if accepted { "accepted" } else { "declined" });
        Ok(())
    }
}

#[tokio::test]
async fn first_run_setup_installs_mcp_hub_and_pact_memory_after_daemon() {
    let mut fake = FullStackFake::default();
    run_setup(&mut fake).await.unwrap();
    assert_eq!(
        fake.calls,
        [
            "ask",
            "daemon",
            "mcp_hub",
            "pact_memory",
            "gateway",
            "webconsole",
            "accepted"
        ]
    );
}

#[test]
fn mcp_hub_install_options_respects_bind_env_override() {
    let _guard = ENV_LOCK.lock().unwrap();
    let prev = std::env::var_os("NEXUS_MCP_HUB_BIND");
    unsafe {
        std::env::set_var("NEXUS_MCP_HUB_BIND", "127.0.0.1:45123");
    }
    let opts = McpHubServiceInstallOptions::default();
    assert_eq!(opts.bind, "127.0.0.1:45123");
    match prev {
        Some(v) => unsafe { std::env::set_var("NEXUS_MCP_HUB_BIND", v) },
        None => unsafe { std::env::remove_var("NEXUS_MCP_HUB_BIND") },
    }
}

#[test]
fn resolve_binary_prefers_sibling_of_nexus_executable() {
    let _guard = ENV_LOCK.lock().unwrap();
    let prev = std::env::var_os("NEXUS_PACT_MEMORY_BINARY");
    unsafe {
        std::env::remove_var("NEXUS_PACT_MEMORY_BINARY");
    }
    let dir = tempfile::tempdir().unwrap();
    let fake_nexus = dir.path().join("nexus");
    let fake_mem = dir.path().join("pact-memory-mcp");
    fs::write(&fake_nexus, b"#!/bin/sh\n").unwrap();
    fs::write(&fake_mem, b"#!/bin/sh\n").unwrap();

    let found = resolve_binary(Some(&fake_nexus));
    assert_eq!(found.as_deref(), Some(fake_mem.as_path()));

    if let Some(v) = prev {
        unsafe { std::env::set_var("NEXUS_PACT_MEMORY_BINARY", v) };
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn pact_memory_service_install_uninstall_and_non_default_home_isolation() {
    let _guard = ENV_LOCK.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    fs::create_dir_all(&fake_bin).unwrap();

    let fake_mem = fake_bin.join("pact-memory-mcp");
    fs::write(&fake_mem, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&fake_mem, fs::Permissions::from_mode(0o755)).unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\n",
            calls.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let saved: Vec<(&str, Option<std::ffi::OsString>)> = [
        "HOME",
        "XDG_CONFIG_HOME",
        "NEXUS_HOME",
        "PATH",
        "NEXUS_NAME",
        "NEXUS_CLIENT_KEY",
        "NEXUS_SESSION_ID",
        "NEXUS_AGENT_ID",
        "NEXUS_REST_TOKEN",
        "NEXUS_RUNTIME_CREDENTIAL",
        "NEXUS_PACT_MEMORY_BINARY",
    ]
    .into_iter()
    .map(|k| (k, std::env::var_os(k)))
    .collect();

    unsafe {
        std::env::set_var("HOME", root.path());
        std::env::set_var("XDG_CONFIG_HOME", &config);
        std::env::set_var("NEXUS_HOME", &home);
        std::env::set_var("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()));
        for k in [
            "NEXUS_NAME",
            "NEXUS_CLIENT_KEY",
            "NEXUS_SESSION_ID",
            "NEXUS_AGENT_ID",
            "NEXUS_REST_TOKEN",
            "NEXUS_RUNTIME_CREDENTIAL",
            "NEXUS_PACT_MEMORY_BINARY",
        ] {
            std::env::remove_var(k);
        }
    }

    let test_result = async {
        // Non-default NEXUS_HOME must be refused fail-closed.
        let non_default = root.path().join("isolated-home");
        let err = install(PactMemoryServiceInstallOptions {
            nexus_home: Some(non_default),
            binary: Some(fake_mem.clone()),
        })
        .await
        .unwrap_err();
        assert!(
            err.contains("non-default NEXUS_HOME"),
            "expected non-default home refusal, got: {err}"
        );

        // Default NEXUS_HOME installs unit and invokes systemctl enable + restart.
        let st = install(PactMemoryServiceInstallOptions {
            nexus_home: Some(home.clone()),
            binary: Some(fake_mem.clone()),
        })
        .await
        .expect("install pact-memory-mcp service");
        assert!(st.installed);
        assert!(installed());
        let unit_path = config.join("systemd/user").join(MEMORY_SYSTEMD_SERVICE);
        assert!(unit_path.is_file());
        let unit_text = fs::read_to_string(&unit_path).unwrap();
        assert!(unit_text.contains(&fake_mem.display().to_string()));
        assert!(!unit_text.contains("HF_HUB_OFFLINE"));

        let log = fs::read_to_string(&calls).unwrap();
        assert!(log.contains("--user daemon-reload"), "{log}");
        assert!(
            log.contains("--user enable nexus-pact-memory-mcp.service"),
            "{log}"
        );
        assert!(
            log.contains("--user restart nexus-pact-memory-mcp.service"),
            "{log}"
        );

        // Uninstall stops, disables, and removes the unit.
        uninstall().expect("uninstall pact-memory-mcp service");
        assert!(!unit_path.exists());
        assert!(!installed());
    }
    .await;

    for (k, v) in saved {
        match v {
            Some(val) => unsafe { std::env::set_var(k, val) },
            None => unsafe { std::env::remove_var(k) },
        }
    }
    let _ = test_result;
}
