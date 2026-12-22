#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::write_manifest;
    use crate::PROTOCOL_VERSION;
    use tempfile::TempDir;

    fn sample_manifest(session_id: &str, token: &str) -> MuxManifest {
        MuxManifest {
            session_id: session_id.to_owned(),
            pid: 12345,
            child_pid: Some(12346),
            scope_unit: None,
            socket_path: "/tmp/nonexistent-mux-guard-test.sock".to_owned(),
            token: token.to_owned(),
            protocol_version: PROTOCOL_VERSION,
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        }
    }

    #[test]
    fn spawn_cleanup_guard_preserves_manifest_when_disarmed() {
        let tmp = TempDir::new().unwrap();
        let sid = "s_guard_disarmed";
        let tok = "tok-disarmed";
        let manifest = sample_manifest(sid, tok);
        write_manifest(tmp.path(), &manifest).unwrap();
        let spec_path = tmp.path().join("launch.json");
        fs::write(&spec_path, b"{}").unwrap();

        let guard = SpawnCleanupGuard {
            child: None,
            spec_path: spec_path.clone(),
            nexus_home: tmp.path().to_path_buf(),
            session_id: sid.to_owned(),
            token: tok.to_owned(),
            scope_unit: None,
            disarmed: true,
        };
        drop(guard);

        assert!(!spec_path.exists(), "ephemeral spec file must be removed");
        assert_eq!(
            read_manifest(tmp.path(), sid).unwrap(),
            Some(manifest),
            "disarmed guard must preserve live manifest"
        );
    }

    #[test]
    fn spawn_cleanup_guard_removes_manifest_when_armed() {
        let tmp = TempDir::new().unwrap();
        let sid = "s_guard_armed";
        let tok = "tok-armed";
        let manifest = sample_manifest(sid, tok);
        write_manifest(tmp.path(), &manifest).unwrap();
        let spec_path = tmp.path().join("launch.json");
        fs::write(&spec_path, b"{}").unwrap();

        let guard = SpawnCleanupGuard {
            child: None,
            spec_path: spec_path.clone(),
            nexus_home: tmp.path().to_path_buf(),
            session_id: sid.to_owned(),
            token: tok.to_owned(),
            scope_unit: None,
            disarmed: false,
        };
        drop(guard);

        assert!(!spec_path.exists());
        assert_eq!(
            read_manifest(tmp.path(), sid).unwrap(),
            None,
            "armed guard must remove matching-token manifest on failure/cancel"
        );
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn scope_orders_daemon_stop_before_mux_without_stop_coupling() {
        let bin = PathBuf::from("/private/nexus");
        let spec = PathBuf::from("/private/launch.json");
        let limits = nexus_common::ScopeMemoryLimits::default();
        let scoped =
            build_detached_command(&bin, &spec, Some("nexus-mux-fixture.scope"), &limits)
                .expect("build scoped mux command");
        let args: Vec<_> = scoped.get_args().map(|arg| arg.to_str().unwrap()).collect();
        let boundary = args.iter().position(|arg| *arg == "--").unwrap();
        assert!(args[..boundary].contains(&"--property=Before=nexus-daemon.service"),
            "mux scope can otherwise stop before the daemon freezes recovery state: {args:?}");
        assert!(!args.iter().any(|arg| arg.contains("PartOf=") || arg.contains("Requires=") || arg.contains("BindsTo=")));
        assert_eq!(&args[boundary + 1..], &["/private/nexus", "mux-host", "--spec", "/private/launch.json"]);
        let direct = build_detached_command(&bin, &spec, None, &limits)
            .expect("build direct mux command");
        assert_eq!(direct.get_program(), bin.as_os_str());
        assert!(!direct.get_args().any(|arg| arg.to_string_lossy().contains("property=")));
    }

}
