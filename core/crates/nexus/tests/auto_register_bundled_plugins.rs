//! Regression tests for T-1705: auto-register bundled `nexus-accounts` plugin on fresh HOME
//! without overwriting operator choices or accepting symlinks.

use std::sync::Mutex;

use nexus::cli::plugin_registry::{
    enabled_accounts_provider, ensure_bundled_plugins_registered, has_enabled_accounts_provider,
    load_registry, registry_path, PluginState,
};

static ENV_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn auto_registers_bundled_accounts_plugin_idempotently_and_respects_operator_state() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");

    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let bundled_root = dir.path().join("runtime/plugins");
    let accounts_bin = bundled_root.join("accounts/bin/nexus-accounts");
    std::fs::create_dir_all(accounts_bin.parent().unwrap()).expect("mkdir accounts bin");
    std::fs::write(&accounts_bin, b"#!/bin/sh\necho '{\"accounts\":[]}'\n")
        .expect("write stub accounts bin");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&accounts_bin, std::fs::Permissions::from_mode(0o700))
            .expect("chmod accounts bin");
    }

    // 1. Fresh HOME: auto-registers and enables bundled accounts plugin with exact SHA-256.
    assert!(!has_enabled_accounts_provider(&nexus_home));
    let registered = ensure_bundled_plugins_registered(&nexus_home, Some(&bundled_root))
        .expect("auto-register must succeed");
    assert_eq!(registered, vec!["accounts".to_string()]);
    assert!(has_enabled_accounts_provider(&nexus_home));

    let provider = enabled_accounts_provider(&nexus_home).expect("accounts provider enabled");
    assert_eq!(provider.id, "accounts");
    assert_eq!(provider.state, PluginState::Enabled);
    assert_eq!(provider.manifest.binary, "bin/nexus-accounts");
    assert!(provider
        .manifest
        .files
        .get("bin/nexus-accounts")
        .is_some_and(|d| d.len() == 64));
    assert!(nexus_home.join("plugins/accounts/bin/nexus-accounts").is_file());
    assert!(nexus_home.join("bin/nexus-accounts").is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let reg_mode = std::fs::symlink_metadata(registry_path(&nexus_home))
            .expect("stat registry")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(reg_mode, 0o600);
    }

    // 2. Idempotent second run is a no-op.
    let second = ensure_bundled_plugins_registered(&nexus_home, Some(&bundled_root))
        .expect("idempotent re-run must succeed");
    assert!(second.is_empty());

    // 3. Operator-disabled entry is NEVER overwritten or re-enabled.
    let reg_file = registry_path(&nexus_home);
    let mut reg = load_registry(&nexus_home).expect("load registry");
    reg.plugins.get_mut("accounts").unwrap().state = PluginState::Disabled;
    std::fs::write(&reg_file, serde_json::to_vec_pretty(&reg).unwrap()).expect("write disabled");
    let third = ensure_bundled_plugins_registered(&nexus_home, Some(&bundled_root))
        .expect("respects disabled entry");
    assert!(third.is_empty());
    assert!(!has_enabled_accounts_provider(&nexus_home));

    // 4. Opt-out env var skips registration on a clean home.
    let opt_out_home = dir.path().join("opt-out-home");
    std::fs::create_dir_all(&opt_out_home).expect("mkdir opt_out_home");
    std::env::set_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER", "0");
    let skipped = ensure_bundled_plugins_registered(&opt_out_home, Some(&bundled_root))
        .expect("opt-out must succeed");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");
    assert!(skipped.is_empty());
    assert!(!has_enabled_accounts_provider(&opt_out_home));
}

#[cfg(unix)]
#[test]
fn auto_register_refuses_symlinked_bundled_binary() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");

    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let outside = dir.path().join("outside-bin");
    std::fs::write(&outside, b"#!/bin/sh\n").expect("write outside");

    let bundled_root = dir.path().join("runtime/plugins");
    let bin_dir = bundled_root.join("accounts/bin");
    std::fs::create_dir_all(&bin_dir).expect("mkdir bin_dir");
    std::os::unix::fs::symlink(&outside, bin_dir.join("nexus-accounts")).expect("symlink bin");

    let err = ensure_bundled_plugins_registered(&nexus_home, Some(&bundled_root))
        .expect_err("symlinked bundled binary must be refused");
    assert!(
        err.message.contains("non-symlink"),
        "expected symlink refusal, got: {}",
        err.message
    );
    assert!(!has_enabled_accounts_provider(&nexus_home));
}
