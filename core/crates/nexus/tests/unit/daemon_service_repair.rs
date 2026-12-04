use super::super::service_repair::{definition_needs_refresh, repair_definition};
use super::*;
use crate::cli::ambient::TestEnvGuard;

#[test]
fn repairs_existing_edited_unit_and_plist_once_without_installing_absent_definitions() {
    let root = tempfile::tempdir().unwrap();
    for plist in [false, true] {
        let path = root.path().join(if plist {
            "daemon.plist"
        } else {
            "daemon.service"
        });
        let expected = if plist {
            "<key>ProgramArguments</key>\n<array><string>/current/nexus</string><string>daemon</string><string>run</string></array>\n<key>PATH</key><string>/current/bin:/usr/bin</string>\n"
        } else {
            "[Service]\nExecStart=/current/nexus daemon run\nKillMode=mixed\nTimeoutStopSec=60s\nEnvironment=\"PATH=/current/bin:/usr/bin\"\nWorkingDirectory=/project\n"
        };
        assert!(!repair_definition(&path, expected, plist, false).unwrap());
        assert!(!path.exists());
        fs::write(
            &path,
            expected.replace("/current/nexus", "/hand-edited/old/nexus"),
        )
        .unwrap();
        assert!(repair_definition(&path, expected, plist, false).unwrap());
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
        assert!(!repair_definition(&path, expected, plist, false).unwrap());
        let other_context = expected
            .replace("/current/bin:/usr/bin", "/other/bin")
            .replace(
                "WorkingDirectory=/project",
                "WorkingDirectory=/another-project",
            );
        assert!(!repair_definition(&path, &other_context, plist, false).unwrap());
        assert!(repair_definition(&path, &other_context, plist, true).unwrap());
        assert_eq!(fs::read_to_string(&path).unwrap(), other_context);
        assert!(!repair_definition(&path, &other_context, plist, true).unwrap());
    }
}

#[test]
fn agent_cannot_repair_service_definition() {
    let home = tempfile::tempdir().unwrap();
    let _env = TestEnvGuard::new(&[
        ("NEXUS_HOME", Some(home.path().to_str().unwrap())),
        ("NEXUS_CLIENT_KEY", Some("agent-fixture")),
    ]);
    assert!(matches!(
        repair_installed_service_definition(PathBuf::from("/current/nexus")),
        Err(LifecycleError::OperatorOnly)
    ));
}

#[cfg(unix)]
#[test]
fn symlinked_service_definition_is_not_rewritten() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("operator-file");
    let path = root.path().join("daemon.service");
    fs::write(&target, "operator-owned").unwrap();
    std::os::unix::fs::symlink(&target, &path).unwrap();
    assert!(definition_needs_refresh(&path, "replacement", false, true).is_err());
    assert!(repair_definition(&path, "replacement", false, true).is_err());
    assert_eq!(fs::read_to_string(target).unwrap(), "operator-owned");
}

#[test]
fn definition_preflight_is_read_only_for_missing_edited_current_and_force_context() {
    let root = tempfile::tempdir().unwrap();
    for plist in [false, true] {
        let path = root.path().join(if plist {
            "probe.plist"
        } else {
            "probe.service"
        });
        let expected = if plist {
            "<key>ProgramArguments</key><array><string>/current/nexus</string></array>\n<key>PATH</key><string>/bin</string>\n"
        } else {
            "[Service]\nExecStart=/current/nexus daemon run\nEnvironment=\"PATH=/bin\"\nWorkingDirectory=/project\n"
        };
        assert!(!definition_needs_refresh(&path, expected, plist, true).unwrap());
        assert!(!path.exists());
        let edited = expected.replace("/current/nexus", "/edited/nexus");
        fs::write(&path, &edited).unwrap();
        assert!(definition_needs_refresh(&path, expected, plist, false).unwrap());
        assert_eq!(fs::read_to_string(&path).unwrap(), edited);
        fs::write(&path, expected).unwrap();
        let other_context = expected.replace("/bin", "/different/bin");
        assert!(!definition_needs_refresh(&path, &other_context, plist, false).unwrap());
        assert!(definition_needs_refresh(&path, &other_context, plist, true).unwrap());
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
        assert!(!definition_needs_refresh(&path, expected, plist, true).unwrap());
    }
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 2);
}

#[test]
fn refused_read_only_preflight_creates_no_attribution_or_service_files() {
    let home = tempfile::tempdir().unwrap();
    let _env = TestEnvGuard::new(&[
        ("NEXUS_HOME", Some(home.path().to_str().unwrap())),
        ("NEXUS_CLIENT_KEY", Some("agent-fixture")),
    ]);
    assert!(matches!(
        installed_service_definition_needs_refresh(PathBuf::from("/current/nexus"), true),
        Err(LifecycleError::OperatorOnly)
    ));
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
}
