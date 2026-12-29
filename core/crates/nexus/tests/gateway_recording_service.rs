//! Regression tests for T-1701: `nexus gateway install` auto-wires bundled
//! `recording-worker/bin/python` and `<NEXUS_HOME>/recordings` into systemd/launchd definitions.

use std::ffi::OsString;
use std::path::PathBuf;

use nexus::gateway_service::{
    discover_bundled_recording_env, launchd_plist, systemd_unit, GatewayServiceSpec,
};

#[test]
fn gateway_service_wires_bundled_recording_worker_when_present_and_omits_when_absent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = dir.path().join("runtime");
    let gateway_script = runtime.join("gateway/scripts/nexus-gateway.mjs");
    std::fs::create_dir_all(gateway_script.parent().unwrap()).expect("mkdir gateway");
    std::fs::write(&gateway_script, "// stub").expect("write gateway");

    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let spec = GatewayServiceSpec {
        executable: PathBuf::from("/usr/bin/node"),
        args: vec![
            OsString::from(&gateway_script),
            OsString::from("--api-only"),
        ],
        home: nexus_home.clone(),
        log: nexus_home.join("gateway.log"),
        allow_talk_links: true,
    };

    // Absent bundled worker -> no recording env emitted.
    assert_eq!(discover_bundled_recording_env(&spec), None);
    let unit_without = systemd_unit(&spec);
    assert!(!unit_without.contains("NEXUS_RECORDING_PYTHON"));
    assert!(!unit_without.contains("NEXUS_RECORDING_ROOT"));

    // Bundled sibling recording-worker/bin/python present -> wired automatically.
    let worker_python = runtime.join("recording-worker/bin/python");
    std::fs::create_dir_all(worker_python.parent().unwrap()).expect("mkdir worker");
    std::fs::write(&worker_python, "#!/bin/sh\nexit 0\n").expect("write worker");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&worker_python, std::fs::Permissions::from_mode(0o755))
            .expect("chmod worker");
    }

    let expected_root = nexus_home.join("recordings");
    assert_eq!(
        discover_bundled_recording_env(&spec),
        Some((worker_python.clone(), expected_root.clone()))
    );

    let unit_with = systemd_unit(&spec);
    assert!(
        unit_with.contains(&format!(
            "NEXUS_RECORDING_PYTHON={}",
            worker_python.display()
        )),
        "systemd unit missing NEXUS_RECORDING_PYTHON:\n{unit_with}"
    );
    assert!(
        unit_with.contains(&format!("NEXUS_RECORDING_ROOT={}", expected_root.display())),
        "systemd unit missing NEXUS_RECORDING_ROOT:\n{unit_with}"
    );

    let plist_with = launchd_plist(&spec);
    assert!(plist_with.contains("<key>NEXUS_RECORDING_PYTHON</key>"));
    assert!(plist_with.contains(&worker_python.to_string_lossy().to_string()));
    assert!(plist_with.contains("<key>NEXUS_RECORDING_ROOT</key>"));
    assert!(plist_with.contains(&expected_root.to_string_lossy().to_string()));
}
