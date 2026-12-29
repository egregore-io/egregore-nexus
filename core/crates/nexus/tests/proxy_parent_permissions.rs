//! Regression tests for T-1704: actionable ancestor/leaf directory permission diagnostics,
//! non-crash-loop preflight pause, `proxy.status` surfacing, and automatic self-healing once
//! permissions are fixed (`chmod go-w`).

#[cfg(unix)]
mod unix_tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use nexus::daemon::proxy_control::discovery::inspect;
    use nexus::daemon::proxy_control::supervisor::{
        diagnose_proxy_path_permissions, diagnose_proxy_supervisor_paths, spawn_proxy_supervisor,
    };
    use nexus::daemon::AppState;
    use nexus_common::Config;
    use nexus_contracts::{
        Caller, Locality, ProxyPluginStatus, ProxyStatusRequest, SessionId, Tier,
    };
    use nexus_store::Store;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn clear_proxy_env() {
        for key in [
            "NEXUS_PROXY_ENABLED",
            "NEXUS_PROXY_STRICT",
            "NEXUS_PROXY_PACKAGE_DIR",
            "NEXUS_PROXY_CONTROL_PORT",
            "NEXUS_PROXY_MODEL_PORT",
            "NEXUS_PROXY_PREFLIGHT_RECHECK_MS",
        ] {
            std::env::remove_var(key);
        }
    }

    fn locate_nexus_proxy_package() -> Option<PathBuf> {
        for var in ["NEXUS_PROXY_REPO_DIR", "NEXUS_PROXY_PACKAGE_DIR"] {
            if let Ok(raw) = std::env::var(var) {
                let p = PathBuf::from(raw);
                if p.join("package.json").is_file() && p.join("bin/nexus-proxy.mjs").is_file() {
                    return Some(p);
                }
            }
        }
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        for rel in ["../../../../nexus-proxy", "../../../nexus-proxy"] {
            let cand = manifest_dir.join(rel);
            if cand.join("package.json").is_file() && cand.join("bin/nexus-proxy.mjs").is_file() {
                return Some(cand);
            }
        }
        None
    }

    fn operator_caller() -> Caller {
        Caller {
            agent_id: None,
            session: SessionId("s_op_t1704".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        }
    }

    #[test]
    fn diagnose_catches_0775_ancestor_symlink_and_non_private_leaf_and_allows_sticky_0755() {
        let base = tempfile::tempdir().expect("tempdir");
        std::fs::set_permissions(base.path(), std::fs::Permissions::from_mode(0o755))
            .expect("chmod base");

        let parent = base.path().join("user-parent");
        let nexus_home = parent.join(".nexus");
        let runtime = nexus_home.join("runtime");
        let sup = runtime.join("proxy-supervisor");
        let cfg = sup.join("proxy.json");
        std::fs::create_dir_all(&sup).expect("mkdir sup");
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o775))
            .expect("chmod parent 0775");
        std::fs::set_permissions(&nexus_home, std::fs::Permissions::from_mode(0o700))
            .expect("chmod nexus_home 0700");
        std::fs::set_permissions(&runtime, std::fs::Permissions::from_mode(0o700))
            .expect("chmod runtime 0700");
        std::fs::set_permissions(&sup, std::fs::Permissions::from_mode(0o700))
            .expect("chmod sup 0700");
        std::fs::write(&cfg, "{}").expect("write cfg");

        // 0775 parent must be diagnosed with exact path, octal mode, and chmod go-w hint.
        let diag = diagnose_proxy_path_permissions(&cfg, false).expect("must detect 0775 parent");
        assert_eq!(diag.code, "proxy_parent_permissions_unsafe");
        assert_eq!(diag.path, parent);
        assert_eq!(diag.mode_octal, "0775");
        assert!(diag.remediation.contains("chmod go-w"));
        assert!(diag.summary().contains("0775"));

        // Tightening parent to 0755 clears the diagnostic.
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755))
            .expect("chmod parent 0755");
        assert_eq!(diagnose_proxy_path_permissions(&cfg, false), None);

        // Sticky shared ancestor (01777, like /tmp) is permitted.
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o1777))
            .expect("chmod parent 01777");
        assert_eq!(diagnose_proxy_path_permissions(&cfg, false), None);

        // Non-private leaf dir (0755 on proxy-supervisor) is flagged with chmod 0700 hint.
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755))
            .expect("chmod parent 0755");
        std::fs::set_permissions(&sup, std::fs::Permissions::from_mode(0o755))
            .expect("chmod sup 0755");
        let leaf_diag = diagnose_proxy_supervisor_paths(&nexus_home, Some(&cfg))
            .expect("must detect 0755 leaf");
        assert_eq!(leaf_diag.code, "proxy_leaf_permissions_unsafe");
        assert_eq!(leaf_diag.path, sup);
        assert_eq!(leaf_diag.mode_octal, "0755");
        assert!(leaf_diag.remediation.contains("chmod 0700"));

        // Symlinked ancestor is refused clearly.
        std::fs::set_permissions(&sup, std::fs::Permissions::from_mode(0o700))
            .expect("chmod sup 0700");
        let link = base.path().join("linked-parent");
        std::os::unix::fs::symlink(&parent, &link).expect("symlink parent");
        let linked_cfg = link.join(".nexus/runtime/proxy-supervisor/proxy.json");
        let sym_diag =
            diagnose_proxy_path_permissions(&linked_cfg, false).expect("must detect symlink");
        assert_eq!(sym_diag.code, "proxy_parent_symlink_refused");
        assert_eq!(sym_diag.path, link);
    }

    #[tokio::test]
    async fn supervisor_surfaces_actionable_error_on_0775_parent_and_self_heals_after_chmod() {
        let Some(pkg_dir) = locate_nexus_proxy_package() else {
            eprintln!("skipping supervisor self-heal test: nexus-proxy package not found");
            return;
        };
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear_proxy_env();

        let base = tempfile::tempdir().expect("tempdir");
        std::fs::set_permissions(base.path(), std::fs::Permissions::from_mode(0o755))
            .expect("chmod base");
        let parent = base.path().join("umask0002-home");
        std::fs::create_dir_all(&parent).expect("mkdir parent");
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o775))
            .expect("chmod parent 0775");
        let nexus_home = parent.join(".nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");
        std::fs::set_permissions(&nexus_home, std::fs::Permissions::from_mode(0o700))
            .expect("chmod nexus_home 0700");

        std::env::set_var("NEXUS_PROXY_PACKAGE_DIR", &pkg_dir);
        std::env::set_var("NEXUS_PROXY_PREFLIGHT_RECHECK_MS", "100");

        let store = Arc::new(
            Store::open(nexus_home.join("nexus.db").to_str().unwrap())
                .await
                .expect("open store"),
        );
        store.migrate().await.expect("migrate store");
        let prev_nexus_home = std::env::var_os("NEXUS_HOME");
        std::env::set_var("NEXUS_HOME", &nexus_home);
        let mut cfg = Config::default();
        cfg.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
        let state = AppState::wire_pty(store.clone(), &cfg);

        let mut handle = spawn_proxy_supervisor(state.clone())
            .await
            .expect("spawn_proxy_supervisor must succeed")
            .expect("supervisor handle must be returned");

        // Initial readiness must immediately surface the exact 0775 ancestor diagnostic
        // instead of hanging or reporting opaque `proxy_unavailable`.
        let err = handle
            .wait_initial_ready(Duration::from_secs(3))
            .await
            .expect_err("0775 parent must fail preflight cleanly");
        assert!(
            err.contains("proxy_parent_permissions_unsafe"),
            "expected proxy_parent_permissions_unsafe in err: {err}"
        );
        assert!(err.contains("0775"), "expected 0775 mode in err: {err}");
        assert!(
            err.contains("chmod go-w"),
            "expected chmod go-w remediation in err: {err}"
        );

        // `proxy.status` must also surface the actionable remediation.
        let status = inspect(
            &state,
            &operator_caller(),
            ProxyStatusRequest {
                plugin_id: "egregore.proxy".into(),
            },
        )
        .await
        .expect("inspect must succeed");
        match status {
            ProxyPluginStatus::Unavailable { error, .. } => {
                assert!(
                    error.message.contains("proxy_parent_permissions_unsafe")
                        && error.message.contains("chmod go-w"),
                    "expected actionable message in proxy.status, got: {}",
                    error.message
                );
            }
            other => panic!("expected Unavailable status while parent is 0775, got {other:?}"),
        }

        // Now fix the parent directory permissions (`chmod 0755`) and verify automatic self-healing.
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755))
            .expect("chmod parent 0755");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        let mut healed = false;
        while tokio::time::Instant::now() < deadline {
            if let Ok(ProxyPluginStatus::Ready { .. }) = inspect(
                &state,
                &operator_caller(),
                ProxyStatusRequest {
                    plugin_id: "egregore.proxy".into(),
                },
            )
            .await
            {
                healed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        handle.shutdown_with_budget(Duration::from_secs(5)).await;
        match prev_nexus_home {
            Some(v) => std::env::set_var("NEXUS_HOME", v),
            None => std::env::remove_var("NEXUS_HOME"),
        }
        clear_proxy_env();
        assert!(
            healed,
            "supervisor must automatically start nexus-proxy once ancestor permissions are fixed"
        );
    }
}
