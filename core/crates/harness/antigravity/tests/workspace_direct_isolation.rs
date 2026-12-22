//! T-1865 Slice 3: Antigravity (`agy`) headed & headless workspace-direct launch with zero
//! workspace writes — plugin bundle (`nx-<8hex>`) lives in internal storage and is passed via
//! `--add-dir <plugin-workspace>` while `cwd = X` stays completely clean.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use nexus_contracts::SessionId;
use nexus_harness_antigravity::native::bridge::{
    plugin_name_for_session, plugin_workspace_dir, write_launch_bridge_with_launch_config,
    AntigravityNativeBridgePaths,
};
use nexus_harness_antigravity::AntigravityHarness;
use nexus_harness_core::Harness as _;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = PathBuf::from("/tmp").join(format!("{prefix}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn agy_headed_bridge_writes_zero_files_into_workspace_and_isolates_concurrent_sessions() {
    let tmp = TempDir::new("t1865-s3-agy");
    let state_root = tmp.path().join("nexus-home");
    let workspace_x = tmp.path().join("project-x");
    fs::create_dir_all(&state_root).unwrap();
    fs::create_dir_all(&workspace_x).unwrap();

    for (sid_str, name) in [("s_agy_one", "rover"), ("s_agy_two", "vector")] {
        let sid = SessionId(sid_str.to_string());
        let paths = AntigravityNativeBridgePaths::new(&state_root, &sid);
        let settings = write_launch_bridge_with_launch_config(
            &paths,
            &workspace_x,
            &[],
            None,
            name,
            Some(&sid),
            "default",
            "nexus",
            "ck_test_123",
            "agy",
            None,
            None,
        )
        .expect("write agy launch bridge");

        let plugin_root = plugin_workspace_dir(&state_root, &sid);
        let plugin_name = plugin_name_for_session(Some(&sid));
        let pdir = plugin_root.join(".agents/plugins").join(&plugin_name);
        assert!(pdir.join("plugin.json").is_file());
        assert!(pdir.join("hooks.json").is_file());
        assert!(pdir.join("mcp_config.json").is_file());
        assert!(pdir.join("skills/nexus-bus/SKILL.md").is_file());

        // Settings must trust BOTH user workspace X and the internal plugin-workspace.
        let trusted = settings["trustedWorkspaces"]
            .as_array()
            .expect("trustedWorkspaces array");
        assert!(
            trusted
                .iter()
                .any(|v| v.as_str() == Some(plugin_root.to_str().unwrap())),
            "trustedWorkspaces must include internal plugin-workspace: {trusted:?}"
        );
    }

    // Zero files or dot-directories written into user workspace X!
    let ws_entries: Vec<_> = fs::read_dir(&workspace_x).unwrap().collect();
    assert!(
        ws_entries.is_empty(),
        "user workspace X must remain 100% clean, found: {ws_entries:?}"
    );

    // Verify launch_spec spawns directly in X with --add-dir pointing to internal plugin-workspace.
    let h = AntigravityHarness;
    let spec1 = h.launch_spec(
        state_root.join("agents/a_1").to_str().unwrap(),
        "s_agy_one",
        Some(workspace_x.to_string_lossy().into_owned()),
        false,
    );
    let spec2 = h.launch_spec(
        state_root.join("agents/a_2").to_str().unwrap(),
        "s_agy_two",
        Some(workspace_x.to_string_lossy().into_owned()),
        false,
    );
    assert_eq!(spec1.cwd, workspace_x.to_string_lossy());
    assert_eq!(spec2.cwd, workspace_x.to_string_lossy());
    assert!(!spec1.private_cwd);
    assert!(!spec2.private_cwd);
    assert_eq!(spec1.extra_args[0], "--add-dir");
    assert_eq!(spec2.extra_args[0], "--add-dir");
    assert_ne!(
        spec1.extra_args[1], spec2.extra_args[1],
        "concurrent sessions in the same workspace X must get independent plugin-workspace dirs"
    );
}
