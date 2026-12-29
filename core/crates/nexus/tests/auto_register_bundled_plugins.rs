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
    assert!(nexus_home
        .join("plugins/accounts/bin/nexus-accounts")
        .is_file());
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

fn write_bundled_plugin(
    root: &std::path::Path,
    id: &str,
    version: &str,
    bin_bytes: &[u8],
    digest_override: Option<&str>,
) -> String {
    use sha2::{Digest, Sha256};
    let plugin_dir = root.join(id);
    let bin_rel = format!("bin/nexus-{id}");
    let bin_path = plugin_dir.join(&bin_rel);
    std::fs::create_dir_all(bin_path.parent().unwrap()).expect("mkdir plugin bin");
    std::fs::write(&bin_path, bin_bytes).expect("write plugin bin");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&bin_path, std::fs::Permissions::from_mode(0o700))
            .expect("chmod plugin bin");
    }
    let real_digest = format!("{:x}", Sha256::digest(bin_bytes));
    let manifest_digest = digest_override.unwrap_or(&real_digest);
    let manifest = serde_json::json!({
        "schemaVersion": 1,
        "id": id,
        "package": format!("nexus-{id}"),
        "version": version,
        "cliSubcommand": id,
        "binary": bin_rel,
        "stateDir": id,
        "files": { bin_rel: manifest_digest },
    });
    std::fs::write(
        plugin_dir.join("nexus-plugin.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .expect("write plugin manifest");
    real_digest
}

const KNOWN_DIGESTS_FORMAT: &str = "canonical-json-full-manifest-sha256";

fn canonicalize_json_value(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut sorted: std::collections::BTreeMap<String, serde_json::Value> =
                std::collections::BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k.clone(), canonicalize_json_value(v));
            }
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k, v);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonicalize_json_value).collect())
        }
        other => other.clone(),
    }
}

fn canonical_manifest_digest(manifest: &nexus::cli::plugin_registry::PluginManifest) -> String {
    use sha2::{Digest, Sha256};
    let val = canonicalize_json_value(&serde_json::to_value(manifest).unwrap());
    let bytes = serde_json::to_vec(&val).unwrap();
    format!("{:x}", Sha256::digest(&bytes))
}

#[test]
fn refresh_updates_bundled_plugins_preserves_state_and_protects_user_plugins() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");

    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let initial_bundle = dir.path().join("bundle-initial/plugins");
    let alpha_old = write_bundled_plugin(
        &initial_bundle,
        "alpha",
        "0.1.0",
        b"#!/bin/sh\necho alpha-initial\n",
        None,
    );
    let _beta_old = write_bundled_plugin(
        &initial_bundle,
        "beta",
        "0.1.0",
        b"#!/bin/sh\necho beta-initial\n",
        None,
    );
    let _gamma_old = write_bundled_plugin(
        &initial_bundle,
        "gamma",
        "0.1.0",
        b"#!/bin/sh\necho gamma-initial\n",
        None,
    );
    let delta_old = write_bundled_plugin(
        &initial_bundle,
        "delta",
        "0.1.0",
        b"#!/bin/sh\necho delta-initial\n",
        None,
    );
    let _epsilon_old = write_bundled_plugin(
        &initial_bundle,
        "epsilon",
        "0.1.0",
        b"#!/bin/sh\necho epsilon-initial\n",
        None,
    );
    let _zeta_old = write_bundled_plugin(
        &initial_bundle,
        "zeta",
        "0.1.0",
        b"#!/bin/sh\necho zeta-initial\n",
        None,
    );
    let eta_old = write_bundled_plugin(
        &initial_bundle,
        "eta",
        "0.1.0",
        b"#!/bin/sh\necho eta-custom-same-ver\n",
        None,
    );
    let _theta_old = write_bundled_plugin(
        &initial_bundle,
        "theta",
        "0.1.0",
        b"#!/bin/sh\necho theta-initial\n",
        None,
    );
    let _iota_old = write_bundled_plugin(
        &initial_bundle,
        "iota",
        "0.1.0",
        b"#!/bin/sh\necho iota-initial\n",
        None,
    );

    let installed = ensure_bundled_plugins_registered(&nexus_home, Some(&initial_bundle))
        .expect("initial bundled install");
    assert_eq!(installed.len(), 9);

    // Seed user data inside alpha state dir.
    let alpha_state_file = nexus_home.join("plugins/state/alpha/user-data.txt");
    std::fs::create_dir_all(alpha_state_file.parent().unwrap()).unwrap();
    std::fs::write(&alpha_state_file, b"keep-me").unwrap();

    // Build known-bundled-digests.json covering alpha/beta/epsilon/zeta/theta/iota (NOT eta!).
    let mut reg = load_registry(&nexus_home).unwrap();
    let mut known = std::collections::BTreeMap::<String, Vec<String>>::new();
    for id in ["alpha", "beta", "epsilon", "zeta", "theta", "iota"] {
        known.insert(
            id.to_string(),
            vec![canonical_manifest_digest(&reg.plugins[id].manifest)],
        );
    }

    // Simulate legacy pre-origin state:
    // - alpha: untouched published plugin (enabled) -> refresh + stamp "bundled"
    // - beta: untouched published plugin (disabled) -> refresh + stay disabled + stamp "bundled"
    // - gamma: removed -> stay removed under refresh-only
    // - delta: explicitly origin="user" -> untouched
    // - epsilon: untouched published plugin, corrupt update -> fail all-or-nothing + last_failure
    // - zeta: untouched published plugin, higher version 0.2.0 -> never downgrade
    // - eta: origin=None, same version 0.1.0, unknown digest (self-installed) -> untouched + stamp "user"
    // - theta: origin=None, same version 0.1.0, known digest BUT file edited on disk -> untouched + stamp "user"
    // - iota: tested first without known-bundled-digests.json -> stays origin=None untouched
    let alpha_installed_at = reg.plugins["alpha"].installed_at;
    for id in ["alpha", "beta", "epsilon", "zeta", "eta", "theta", "iota"] {
        reg.plugins.get_mut(id).unwrap().origin = None;
    }
    reg.plugins.get_mut("beta").unwrap().state = PluginState::Disabled;
    reg.plugins.get_mut("beta").unwrap().activated_binary = None;
    let _ = std::fs::remove_file(nexus_home.join("bin/nexus-beta"));
    reg.plugins.remove("gamma");
    reg.plugins.get_mut("delta").unwrap().origin = Some("user".to_string());
    reg.plugins.get_mut("zeta").unwrap().manifest.version = "0.2.0".to_string();
    std::fs::write(
        registry_path(&nexus_home),
        serde_json::to_vec_pretty(&reg).unwrap(),
    )
    .unwrap();
    // Hand-edit theta's installed file without changing registry.json.
    std::fs::write(
        nexus_home.join("plugins/theta/bin/nexus-theta"),
        b"#!/bin/sh\necho theta-hand-edited\n",
    )
    .unwrap();

    let next_bundle = dir.path().join("bundle-next/plugins");
    let alpha_new = write_bundled_plugin(
        &next_bundle,
        "alpha",
        "0.1.0",
        b"#!/bin/sh\necho alpha-updated\n",
        None,
    );
    let beta_new = write_bundled_plugin(
        &next_bundle,
        "beta",
        "0.1.0",
        b"#!/bin/sh\necho beta-updated\n",
        None,
    );
    let _gamma_new = write_bundled_plugin(
        &next_bundle,
        "gamma",
        "0.1.0",
        b"#!/bin/sh\necho gamma-updated\n",
        None,
    );
    let _delta_new = write_bundled_plugin(
        &next_bundle,
        "delta",
        "0.1.0",
        b"#!/bin/sh\necho delta-updated\n",
        None,
    );
    let _epsilon_bad = write_bundled_plugin(
        &next_bundle,
        "epsilon",
        "0.1.0",
        b"#!/bin/sh\necho epsilon-corrupt\n",
        Some("0000000000000000000000000000000000000000000000000000000000000000"),
    );
    let _zeta_older = write_bundled_plugin(
        &next_bundle,
        "zeta",
        "0.1.0",
        b"#!/bin/sh\necho zeta-older\n",
        None,
    );
    let _eta_new = write_bundled_plugin(
        &next_bundle,
        "eta",
        "0.1.0",
        b"#!/bin/sh\necho eta-bundle\n",
        None,
    );
    let _theta_new = write_bundled_plugin(
        &next_bundle,
        "theta",
        "0.1.0",
        b"#!/bin/sh\necho theta-bundle\n",
        None,
    );
    let iota_new = write_bundled_plugin(
        &next_bundle,
        "iota",
        "0.1.0",
        b"#!/bin/sh\necho iota-updated\n",
        None,
    );

    // First run WITHOUT known-bundled-digests.json: fails closed, leaves unstamped plugins untouched.
    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let no_table = ensure_bundled_plugins_registered(&nexus_home, Some(&next_bundle))
        .expect("missing digest file must fail closed cleanly");
    assert!(no_table.is_empty());
    assert!(load_registry(&nexus_home).unwrap().plugins["iota"]
        .origin
        .is_none());

    // Now write known-bundled-digests.json and run refresh.
    let digests_json = serde_json::json!({
        "schemaVersion": 1,
        "hashFormat": KNOWN_DIGESTS_FORMAT,
        "digests": known
    });
    std::fs::write(
        next_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&digests_json).unwrap(),
    )
    .unwrap();

    let refreshed = ensure_bundled_plugins_registered(&nexus_home, Some(&next_bundle))
        .expect("refresh must not abort whole batch on single plugin failure");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");

    assert!(refreshed.contains(&"alpha".to_string()));
    assert!(refreshed.contains(&"beta".to_string()));
    assert!(refreshed.contains(&"iota".to_string()));
    assert!(!refreshed.contains(&"gamma".to_string()));
    assert!(!refreshed.contains(&"delta".to_string()));
    assert!(!refreshed.contains(&"epsilon".to_string()));
    assert!(!refreshed.contains(&"zeta".to_string()));
    assert!(!refreshed.contains(&"eta".to_string()));
    assert!(!refreshed.contains(&"theta".to_string()));

    let after = load_registry(&nexus_home).unwrap();
    // Enabled untouched published plugin updated, preserves installed_at & user data, updates shim.
    assert_eq!(after.plugins["alpha"].state, PluginState::Enabled);
    assert_eq!(after.plugins["alpha"].origin.as_deref(), Some("bundled"));
    assert_eq!(after.plugins["alpha"].installed_at, alpha_installed_at);
    assert_eq!(
        after.plugins["alpha"].manifest.files["bin/nexus-alpha"],
        alpha_new
    );
    assert_ne!(alpha_old, alpha_new);
    assert_eq!(std::fs::read(&alpha_state_file).unwrap(), b"keep-me");
    assert_eq!(
        std::fs::read(nexus_home.join("bin/nexus-alpha")).unwrap(),
        b"#!/bin/sh\necho alpha-updated\n"
    );
    assert_eq!(
        after.plugins["iota"].manifest.files["bin/nexus-iota"],
        iota_new
    );

    // Disabled untouched published plugin refreshed its files but stayed disabled with no shim.
    assert_eq!(after.plugins["beta"].state, PluginState::Disabled);
    assert_eq!(after.plugins["beta"].origin.as_deref(), Some("bundled"));
    assert_eq!(
        after.plugins["beta"].manifest.files["bin/nexus-beta"],
        beta_new
    );
    assert!(after.plugins["beta"].activated_binary.is_none());
    assert!(!nexus_home.join("bin/nexus-beta").exists());

    // Removed bundled plugin stayed removed.
    assert!(!after.plugins.contains_key("gamma"));

    // User-owned plugin stayed untouched.
    assert_eq!(after.plugins["delta"].origin.as_deref(), Some("user"));
    assert_eq!(
        after.plugins["delta"].manifest.files["bin/nexus-delta"],
        delta_old
    );

    // Self-installed same-version plugin (unknown digest) stayed untouched and marked user-managed.
    assert_eq!(after.plugins["eta"].origin.as_deref(), Some("user"));
    assert!(after.plugins["eta"].origin_note.is_some());
    assert!(after.plugins["eta"].last_failure.is_none());
    assert_eq!(
        after.plugins["eta"].manifest.files["bin/nexus-eta"],
        eta_old
    );
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/eta/bin/nexus-eta")).unwrap(),
        b"#!/bin/sh\necho eta-custom-same-ver\n"
    );

    // Hand-edited plugin on disk stayed untouched and marked user-managed.
    assert_eq!(after.plugins["theta"].origin.as_deref(), Some("user"));
    assert!(after.plugins["theta"].origin_note.is_some());
    assert!(after.plugins["theta"].last_failure.is_none());
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/theta/bin/nexus-theta")).unwrap(),
        b"#!/bin/sh\necho theta-hand-edited\n"
    );

    // Corrupted plugin kept old binary, kept last_failure clear (still eligible!), and recorded refresh_warning.
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/epsilon/bin/nexus-epsilon")).unwrap(),
        b"#!/bin/sh\necho epsilon-initial\n"
    );
    assert!(after.plugins["epsilon"].last_failure.is_none());
    assert!(!after.plugins["epsilon"].is_failed());
    let warning = after.plugins["epsilon"]
        .refresh_warning
        .as_ref()
        .expect("failed refresh must record refresh_warning");
    assert_eq!(warning.phase, "bundled_refresh");

    // Higher-version plugin was never downgraded.
    assert_eq!(after.plugins["zeta"].manifest.version, "0.2.0");
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/zeta/bin/nexus-zeta")).unwrap(),
        b"#!/bin/sh\necho zeta-initial\n"
    );
}

#[test]
fn refresh_preserves_extra_files_and_detects_edits_on_stamped_bundles() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");

    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let initial_bundle = dir.path().join("bundle-initial/plugins");
    let _extra_old = write_bundled_plugin(
        &initial_bundle,
        "extra",
        "0.1.0",
        b"#!/bin/sh\necho extra-initial\n",
        None,
    );
    let _edited_old = write_bundled_plugin(
        &initial_bundle,
        "edited",
        "0.1.0",
        b"#!/bin/sh\necho edited-initial\n",
        None,
    );
    ensure_bundled_plugins_registered(&nexus_home, Some(&initial_bundle)).expect("initial install");

    // Both records are stamped origin="bundled". Add an extra user file to one and edit the other.
    let notes_path = nexus_home.join("plugins/extra/notes.txt");
    std::fs::write(&notes_path, b"user notes").unwrap();
    std::fs::write(
        nexus_home.join("plugins/edited/bin/nexus-edited"),
        b"#!/bin/sh\necho edited-by-hand\n",
    )
    .unwrap();

    let next_bundle = dir.path().join("bundle-next/plugins");
    let _extra_new = write_bundled_plugin(
        &next_bundle,
        "extra",
        "0.1.0",
        b"#!/bin/sh\necho extra-updated\n",
        None,
    );
    let _edited_new = write_bundled_plugin(
        &next_bundle,
        "edited",
        "0.1.0",
        b"#!/bin/sh\necho edited-updated\n",
        None,
    );
    std::fs::write(
        next_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&serde_json::json!({ "schemaVersion": 1, "hashFormat": KNOWN_DIGESTS_FORMAT, "digests": {} })).unwrap(),
    )
    .unwrap();

    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let refreshed =
        ensure_bundled_plugins_registered(&nexus_home, Some(&next_bundle)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");
    assert!(refreshed.is_empty());

    let after = load_registry(&nexus_home).unwrap();
    assert_eq!(after.plugins["extra"].origin.as_deref(), Some("user"));
    assert!(after.plugins["extra"].origin_note.is_some());
    assert_eq!(std::fs::read(&notes_path).unwrap(), b"user notes");
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/extra/bin/nexus-extra")).unwrap(),
        b"#!/bin/sh\necho extra-initial\n"
    );

    assert_eq!(after.plugins["edited"].origin.as_deref(), Some("user"));
    assert!(after.plugins["edited"].origin_note.is_some());
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/edited/bin/nexus-edited")).unwrap(),
        b"#!/bin/sh\necho edited-by-hand\n"
    );
}

#[test]
fn refresh_rolls_back_all_shims_on_partial_failure_and_preflights_conflicts() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");

    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let write_multi = |root: &std::path::Path, id: &str, cmds: &[&str], bytes: &[u8]| {
        use sha2::{Digest, Sha256};
        let plugin_dir = root.join(id);
        let bin_rel = format!("bin/nexus-{id}");
        let bin_path = plugin_dir.join(&bin_rel);
        std::fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
        std::fs::write(&bin_path, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&bin_path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let digest = format!("{:x}", Sha256::digest(bytes));
        let manifest = serde_json::json!({
            "schemaVersion": 1,
            "id": id,
            "package": format!("nexus-{id}"),
            "version": "0.1.0",
            "commands": cmds
                .iter()
                .map(|c| serde_json::json!({ "name": c, "description": format!("Run {c}"), "args": [] }))
                .collect::<Vec<_>>(),
            "binary": bin_rel,
            "stateDir": id,
            "files": { bin_rel: digest },
        });
        std::fs::write(
            plugin_dir.join("nexus-plugin.json"),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
    };

    let initial_bundle = dir.path().join("bundle-initial/plugins");
    write_multi(
        &initial_bundle,
        "multi",
        &["cmd-a", "cmd-b"],
        b"#!/bin/sh\necho multi-initial\n",
    );
    write_multi(
        &initial_bundle,
        "other",
        &["cmd-c"],
        b"#!/bin/sh\necho other-initial\n",
    );
    ensure_bundled_plugins_registered(&nexus_home, Some(&initial_bundle)).expect("initial install");

    // Block shim B with a directory so writing shim A succeeds then shim B fails.
    let _ = std::fs::remove_file(nexus_home.join("bin/nexus-cmd-b"));
    std::fs::create_dir(nexus_home.join("bin/nexus-cmd-b")).unwrap();

    let next_bundle = dir.path().join("bundle-next/plugins");
    write_multi(
        &next_bundle,
        "multi",
        &["cmd-a", "cmd-b"],
        b"#!/bin/sh\necho multi-updated\n",
    );
    // Try to claim cmd-c owned by `other`.
    write_multi(
        &next_bundle,
        "other",
        &["cmd-c", "cmd-a"],
        b"#!/bin/sh\necho other-updated\n",
    );
    std::fs::write(
        next_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&serde_json::json!({ "schemaVersion": 1, "hashFormat": KNOWN_DIGESTS_FORMAT, "digests": {} })).unwrap(),
    )
    .unwrap();

    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let refreshed =
        ensure_bundled_plugins_registered(&nexus_home, Some(&next_bundle)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");
    assert!(refreshed.is_empty());

    // Shim A MUST be rolled back to initial bytes; install dir restored; last_failure untouched.
    assert_eq!(
        std::fs::read(nexus_home.join("bin/nexus-cmd-a")).unwrap(),
        b"#!/bin/sh\necho multi-initial\n"
    );
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/multi/bin/nexus-multi")).unwrap(),
        b"#!/bin/sh\necho multi-initial\n"
    );
    let after = load_registry(&nexus_home).unwrap();
    assert!(after.plugins["multi"].last_failure.is_none());
    assert!(!after.plugins["multi"].is_failed());
    assert_eq!(
        after.plugins["multi"]
            .refresh_warning
            .as_ref()
            .unwrap()
            .phase,
        "bundled_refresh"
    );

    // Conflicting command ownership on `other` refused before modifying disk or shim.
    assert_eq!(
        std::fs::read(nexus_home.join("bin/nexus-cmd-c")).unwrap(),
        b"#!/bin/sh\necho other-initial\n"
    );
    assert!(after.plugins["other"].last_failure.is_none());
    assert!(after.plugins["other"]
        .refresh_warning
        .as_ref()
        .unwrap()
        .reason
        .contains("needs a real upgrade"));

    // Version/capability/storage change requires migration -> refused visibly without touching disk.
    let migrating_bundle = dir.path().join("bundle-migrating/plugins");
    std::fs::create_dir_all(&migrating_bundle).unwrap();
    write_multi(
        &migrating_bundle,
        "other",
        &["cmd-c"],
        b"#!/bin/sh\necho other-migrated\n",
    );
    let mut mig_manifest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(migrating_bundle.join("other/nexus-plugin.json")).unwrap(),
    )
    .unwrap();
    mig_manifest["version"] = serde_json::json!("0.2.0");
    std::fs::write(
        migrating_bundle.join("other/nexus-plugin.json"),
        serde_json::to_vec_pretty(&mig_manifest).unwrap(),
    )
    .unwrap();
    std::fs::write(
        migrating_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&serde_json::json!({ "schemaVersion": 1, "hashFormat": KNOWN_DIGESTS_FORMAT, "digests": {} })).unwrap(),
    )
    .unwrap();
    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let mig_res =
        ensure_bundled_plugins_registered(&nexus_home, Some(&migrating_bundle)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");
    assert!(mig_res.is_empty());
    let after_mig = load_registry(&nexus_home).unwrap();
    assert_eq!(after_mig.plugins["other"].manifest.version, "0.1.0");
    assert!(after_mig.plugins["other"].last_failure.is_none());
    assert!(after_mig.plugins["other"]
        .refresh_warning
        .as_ref()
        .unwrap()
        .reason
        .contains("needs a real upgrade"));

    // Manifest-only edit on disk must be detected and left untouched as user-managed.
    let manifest_bundle = dir.path().join("bundle-manifest-edit/plugins");
    write_multi(
        &manifest_bundle,
        "mfedit",
        &["cmd-m"],
        b"#!/bin/sh\necho mf-initial\n",
    );
    ensure_bundled_plugins_registered(&nexus_home, Some(&manifest_bundle)).expect("install mfedit");
    let mut disk_mf: serde_json::Value = serde_json::from_slice(
        &std::fs::read(nexus_home.join("plugins/mfedit/nexus-plugin.json")).unwrap(),
    )
    .unwrap();
    disk_mf["summary"] = serde_json::json!("hand-edited summary");
    std::fs::write(
        nexus_home.join("plugins/mfedit/nexus-plugin.json"),
        serde_json::to_vec_pretty(&disk_mf).unwrap(),
    )
    .unwrap();
    let manifest_next = dir.path().join("bundle-manifest-next/plugins");
    write_multi(
        &manifest_next,
        "mfedit",
        &["cmd-m"],
        b"#!/bin/sh\necho mf-updated\n",
    );
    std::fs::write(
        manifest_next.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&serde_json::json!({ "schemaVersion": 1, "hashFormat": KNOWN_DIGESTS_FORMAT, "digests": {} })).unwrap(),
    )
    .unwrap();
    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let _ = ensure_bundled_plugins_registered(&nexus_home, Some(&manifest_next)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");
    let after_mf = load_registry(&nexus_home).unwrap();
    assert_eq!(after_mf.plugins["mfedit"].origin.as_deref(), Some("user"));
    let kept_disk_mf: serde_json::Value = serde_json::from_slice(
        &std::fs::read(nexus_home.join("plugins/mfedit/nexus-plugin.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        kept_disk_mf["summary"],
        serde_json::json!("hand-edited summary")
    );

    // Unowned existing file at a newly declared command path must not be overwritten.
    let unowned_shim = nexus_home.join("bin/nexus-cmd-unowned");
    std::fs::write(&unowned_shim, b"#!/bin/sh\necho user-tool\n").unwrap();
    let unowned_bundle = dir.path().join("bundle-unowned/plugins");
    write_multi(
        &unowned_bundle,
        "other",
        &["cmd-c", "cmd-unowned"],
        b"#!/bin/sh\necho other-new\n",
    );
    std::fs::write(
        unowned_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&serde_json::json!({ "schemaVersion": 1, "hashFormat": KNOWN_DIGESTS_FORMAT, "digests": {} })).unwrap(),
    )
    .unwrap();
    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let _ = ensure_bundled_plugins_registered(&nexus_home, Some(&unowned_bundle)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");
    assert_eq!(
        std::fs::read(&unowned_shim).unwrap(),
        b"#!/bin/sh\necho user-tool\n"
    );
    assert!(load_registry(&nexus_home).unwrap().plugins["other"]
        .refresh_warning
        .as_ref()
        .unwrap()
        .reason
        .contains("needs a real upgrade"));

    // Modified old shim must neither be overwritten nor deleted when retired.
    let modified_shim = nexus_home.join("bin/nexus-cmd-c");
    std::fs::write(&modified_shim, b"#!/bin/sh\necho user-replaced-shim\n").unwrap();
    let retire_bundle = dir.path().join("bundle-retire/plugins");
    write_multi(
        &retire_bundle,
        "other",
        &[],
        b"#!/bin/sh\necho other-retired\n",
    );
    std::fs::write(
        retire_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&serde_json::json!({ "schemaVersion": 1, "hashFormat": KNOWN_DIGESTS_FORMAT, "digests": {} })).unwrap(),
    )
    .unwrap();
    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let _ = ensure_bundled_plugins_registered(&nexus_home, Some(&retire_bundle)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");
    assert_eq!(
        std::fs::read(&modified_shim).unwrap(),
        b"#!/bin/sh\necho user-replaced-shim\n"
    );
    assert!(load_registry(&nexus_home).unwrap().plugins["other"]
        .refresh_warning
        .as_ref()
        .unwrap()
        .reason
        .contains("needs a real upgrade"));
}

#[test]
fn refresh_refuses_command_tier_or_subcommand_permission_changes() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");

    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).expect("mkdir nexus_home");

    let write_cmd_plugin =
        |root: &std::path::Path, id: &str, bytes: &[u8], commands: serde_json::Value| -> String {
            use sha2::{Digest, Sha256};
            let plugin_dir = root.join(id);
            let bin_rel = format!("bin/nexus-{id}");
            let bin_path = plugin_dir.join(&bin_rel);
            std::fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
            std::fs::write(&bin_path, bytes).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&bin_path, std::fs::Permissions::from_mode(0o700))
                    .unwrap();
            }
            let digest = format!("{:x}", Sha256::digest(bytes));
            let manifest = serde_json::json!({
                "schemaVersion": 1,
                "id": id,
                "package": format!("nexus-{id}"),
                "version": "0.1.0",
                "commands": commands,
                "binary": bin_rel,
                "stateDir": id,
                "files": { bin_rel: digest },
            });
            std::fs::write(
                plugin_dir.join("nexus-plugin.json"),
                serde_json::to_vec_pretty(&manifest).unwrap(),
            )
            .unwrap();
            digest
        };

    // Case 1: legacy unstamped plugin with customized command tier "operator" in BOTH registry
    // and on-disk manifest (even when a known-digests entry exists for the published "admin" form).
    // Case 2: legacy unstamped plugin with a stricter subcommand entry removed by the new bundle.
    // Case 3: stamped plugin where a made-up unknown field changes between old & new delivered manifests.
    let initial_bundle = dir.path().join("initial/plugins");
    let _tier_digest = write_cmd_plugin(
        &initial_bundle,
        "hub-tier",
        b"#!/bin/sh\necho hub-initial\n",
        serde_json::json!([{
            "name": "hub-tier",
            "description": "Hub command",
            "tier": "operator"
        }]),
    );
    let _sub_digest = write_cmd_plugin(
        &initial_bundle,
        "hub-sub",
        b"#!/bin/sh\necho sub-initial\n",
        serde_json::json!([{
            "name": "hub-sub",
            "description": "Sub command host",
            "tier": "agent",
            "subcommands": [{
                "name": "dangerous",
                "description": "Restricted subcommand",
                "tier": "operator",
                "permission": "hub.admin"
            }]
        }]),
    );
    let _unk_digest = write_cmd_plugin(
        &initial_bundle,
        "hub-unknown",
        b"#!/bin/sh\necho unk-initial\n",
        serde_json::json!([{
            "name": "hub-unknown",
            "description": "Unknown field host",
            "tier": "agent"
        }]),
    );
    ensure_bundled_plugins_registered(&nexus_home, Some(&initial_bundle)).expect("initial install");

    let mut reg = load_registry(&nexus_home).unwrap();
    let mut known = std::collections::BTreeMap::<String, Vec<String>>::new();
    // hub-tier records the *published* "admin" manifest digest (NOT the customized "operator" one).
    let mut published_hub_tier = reg.plugins["hub-tier"].manifest.clone();
    published_hub_tier.commands[0].tier = nexus::cli::plugin_registry::PluginCommandTier::Admin;
    known.insert(
        "hub-tier".to_string(),
        vec![canonical_manifest_digest(&published_hub_tier)],
    );
    known.insert(
        "hub-sub".to_string(),
        vec![canonical_manifest_digest(&reg.plugins["hub-sub"].manifest)],
    );
    known.insert(
        "hub-unknown".to_string(),
        vec![canonical_manifest_digest(
            &reg.plugins["hub-unknown"].manifest,
        )],
    );
    for id in ["hub-tier", "hub-sub", "hub-unknown"] {
        reg.plugins.get_mut(id).unwrap().origin = None;
    }
    std::fs::write(
        registry_path(&nexus_home),
        serde_json::to_vec_pretty(&reg).unwrap(),
    )
    .unwrap();

    let next_bundle = dir.path().join("next/plugins");
    write_cmd_plugin(
        &next_bundle,
        "hub-tier",
        b"#!/bin/sh\necho hub-updated\n",
        serde_json::json!([{
            "name": "hub-tier",
            "description": "Hub command",
            "tier": "admin"
        }]),
    );
    write_cmd_plugin(
        &next_bundle,
        "hub-sub",
        b"#!/bin/sh\necho sub-updated\n",
        serde_json::json!([{
            "name": "hub-sub",
            "description": "Sub command host",
            "tier": "agent",
            "subcommands": []
        }]),
    );
    write_cmd_plugin(
        &next_bundle,
        "hub-unknown",
        b"#!/bin/sh\necho unk-updated\n",
        serde_json::json!([{
            "name": "hub-unknown",
            "description": "Unknown field host",
            "tier": "agent"
        }]),
    );
    let mut unk_mf: serde_json::Value = serde_json::from_slice(
        &std::fs::read(next_bundle.join("hub-unknown/nexus-plugin.json")).unwrap(),
    )
    .unwrap();
    unk_mf["futureContractFlag"] = serde_json::json!(true);
    std::fs::write(
        next_bundle.join("hub-unknown/nexus-plugin.json"),
        serde_json::to_vec_pretty(&unk_mf).unwrap(),
    )
    .unwrap();
    std::fs::write(
        next_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "schemaVersion": 1,
            "hashFormat": KNOWN_DIGESTS_FORMAT,
            "digests": known
        }))
        .unwrap(),
    )
    .unwrap();

    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let refreshed =
        ensure_bundled_plugins_registered(&nexus_home, Some(&next_bundle)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");
    assert!(refreshed.is_empty());

    let after = load_registry(&nexus_home).unwrap();
    // hub-tier: whole-manifest digest mismatch -> left untouched & stamped user-managed.
    assert_eq!(after.plugins["hub-tier"].origin.as_deref(), Some("user"));
    assert_eq!(
        after.plugins["hub-tier"].manifest.commands[0].tier.as_str(),
        "operator"
    );
    assert!(after.plugins["hub-tier"].origin_note.is_some());
    assert!(after.plugins["hub-tier"].last_failure.is_none());
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/hub-tier/bin/nexus-hub-tier")).unwrap(),
        b"#!/bin/sh\necho hub-initial\n"
    );

    // hub-sub: stricter subcommand removed -> refused visibly as needs a real upgrade.
    assert_eq!(
        after.plugins["hub-sub"].manifest.commands[0]
            .subcommands
            .len(),
        1
    );
    assert_eq!(
        after.plugins["hub-sub"].manifest.commands[0].subcommands[0]
            .permission
            .as_deref(),
        Some("hub.admin")
    );
    assert!(after.plugins["hub-sub"].last_failure.is_none());
    assert!(after.plugins["hub-sub"]
        .refresh_warning
        .as_ref()
        .unwrap()
        .reason
        .contains("needs a real upgrade"));
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/hub-sub/bin/nexus-hub-sub")).unwrap(),
        b"#!/bin/sh\necho sub-initial\n"
    );

    // hub-unknown: made-up unknown field changed -> refused visibly as needs a real upgrade.
    assert!(after.plugins["hub-unknown"].last_failure.is_none());
    assert!(after.plugins["hub-unknown"]
        .refresh_warning
        .as_ref()
        .unwrap()
        .reason
        .contains("needs a real upgrade"));
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/hub-unknown/bin/nexus-hub-unknown")).unwrap(),
        b"#!/bin/sh\necho unk-initial\n"
    );
}

#[test]
fn refresh_handles_real_legacy_disk_vs_registry_defaults_and_nested_unknown_fields() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");

    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(nexus_home.join("plugins")).expect("mkdir plugins");

    let write_pair =
        |root: &std::path::Path, id: &str, bytes: &[u8], manifest: serde_json::Value| {
            let plugin_dir = root.join(id);
            let bin_path = plugin_dir.join(format!("bin/nexus-{id}"));
            std::fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
            std::fs::write(&bin_path, bytes).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&bin_path, std::fs::Permissions::from_mode(0o700))
                    .unwrap();
            }
            std::fs::write(
                plugin_dir.join("nexus-plugin.json"),
                serde_json::to_vec_pretty(&manifest).unwrap(),
            )
            .unwrap();
        };

    let sha_hex = |bytes: &[u8]| {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(bytes))
    };

    // Case A: mirrors live 0.3.6 disk vs registry — disk has dependencies: [] and omits
    // optional: false / volatile: false / tier: "standard"; registry strips empty vecs and
    // fills serde defaults. With changed binary, refresh MUST succeed!
    let old_bin = b"#!/bin/sh\necho legacy-old\n";
    let new_bin = b"#!/bin/sh\necho legacy-new\n";
    let old_disk_mf = serde_json::json!({
        "schemaVersion": 1,
        "id": "legacy-acct",
        "package": "nexus-legacy-acct",
        "version": "0.3.12",
        "cliSubcommand": "legacy-acct",
        "commands": [{ "name": "legacy-acct", "description": "Accounts", "tier": "operator", "subcommands": [] }],
        "binary": "bin/nexus-legacy-acct",
        "stateDir": "legacy-acct",
        "dependencies": [{ "plugin": "proxy", "minVersion": "0.3.0" }],
        "files": { "bin/nexus-legacy-acct": sha_hex(old_bin) }
    });
    let new_disk_mf = serde_json::json!({
        "schemaVersion": 1,
        "id": "legacy-acct",
        "package": "nexus-legacy-acct",
        "version": "0.3.12",
        "cliSubcommand": "legacy-acct",
        "commands": [{ "name": "legacy-acct", "description": "Accounts", "tier": "operator", "subcommands": [] }],
        "binary": "bin/nexus-legacy-acct",
        "stateDir": "legacy-acct",
        "dependencies": [{ "plugin": "proxy", "minVersion": "0.3.0" }],
        "files": { "bin/nexus-legacy-acct": sha_hex(new_bin) }
    });
    let nested_old_bin = b"#!/bin/sh\necho nested-old\n";
    let nested_new_bin = b"#!/bin/sh\necho nested-new\n";
    let nested_disk_mf = serde_json::json!({
        "schemaVersion": 1,
        "id": "legacy-nested",
        "package": "nexus-legacy-nested",
        "version": "0.3.0",
        "cliSubcommand": "legacy-nested",
        "commands": [{ "name": "legacy-nested", "description": "Nested", "tier": "operator", "nestedExtra": "keep-me" }],
        "binary": "bin/nexus-legacy-nested",
        "stateDir": "legacy-nested",
        "dependencies": [],
        "files": { "bin/nexus-legacy-nested": sha_hex(nested_old_bin) }
    });
    let nested_next_mf = serde_json::json!({
        "schemaVersion": 1,
        "id": "legacy-nested",
        "package": "nexus-legacy-nested",
        "version": "0.3.0",
        "cliSubcommand": "legacy-nested",
        "commands": [{ "name": "legacy-nested", "description": "Nested", "tier": "operator" }],
        "binary": "bin/nexus-legacy-nested",
        "stateDir": "legacy-nested",
        "dependencies": [],
        "files": { "bin/nexus-legacy-nested": sha_hex(nested_new_bin) }
    });

    // Install raw tarball-style manifests directly on disk, and serde-normalized manifests in registry.json.
    write_pair(
        &nexus_home.join("plugins"),
        "legacy-acct",
        old_bin,
        old_disk_mf.clone(),
    );
    write_pair(
        &nexus_home.join("plugins"),
        "legacy-nested",
        nested_old_bin,
        nested_disk_mf.clone(),
    );
    let parsed_acct: nexus::cli::plugin_registry::PluginManifest =
        serde_json::from_value(old_disk_mf.clone()).unwrap();
    let parsed_nested: nexus::cli::plugin_registry::PluginManifest =
        serde_json::from_value(nested_disk_mf.clone()).unwrap();
    let mut reg_json = serde_json::json!({
        "schemaVersion": 1,
        "plugins": {
            "legacy-acct": {
                "id": "legacy-acct",
                "state": "enabled",
                "stateDir": "legacy-acct",
                "installDir": nexus_home.join("plugins/legacy-acct").to_string_lossy(),
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": parsed_acct,
            },
            "legacy-nested": {
                "id": "legacy-nested",
                "state": "enabled",
                "stateDir": "legacy-nested",
                "installDir": nexus_home.join("plugins/legacy-nested").to_string_lossy(),
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": parsed_nested,
            }
        }
    });
    // Also place the nested unknown field on the raw registry manifest to prove unknown nested
    // fields are preserved during normalization and still block refresh against the published digest.
    reg_json["plugins"]["legacy-nested"]["manifest"]["commands"][0]["nestedExtra"] =
        serde_json::json!("keep-me");
    std::fs::write(
        registry_path(&nexus_home),
        serde_json::to_vec_pretty(&reg_json).unwrap(),
    )
    .unwrap();

    let known = serde_json::json!({
        "schemaVersion": 1,
        "hashFormat": KNOWN_DIGESTS_FORMAT,
        "digests": {
            "legacy-acct": [canonical_manifest_digest(&parsed_acct)],
            "legacy-nested": [canonical_manifest_digest(&parsed_nested)],
        }
    });
    let next_bundle = dir.path().join("next/plugins");
    write_pair(&next_bundle, "legacy-acct", new_bin, new_disk_mf);
    write_pair(
        &next_bundle,
        "legacy-nested",
        nested_new_bin,
        nested_next_mf,
    );
    std::fs::write(
        next_bundle.join("known-bundled-digests.json"),
        serde_json::to_vec_pretty(&known).unwrap(),
    )
    .unwrap();

    std::env::set_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY", "1");
    let refreshed =
        ensure_bundled_plugins_registered(&nexus_home, Some(&next_bundle)).expect("refresh");
    std::env::remove_var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY");

    assert_eq!(refreshed, vec!["legacy-acct".to_string()]);
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/legacy-acct/bin/nexus-legacy-acct")).unwrap(),
        new_bin
    );
    let after = load_registry(&nexus_home).unwrap();
    assert_eq!(
        after.plugins["legacy-acct"].origin.as_deref(),
        Some("bundled")
    );
    assert_eq!(
        after.plugins["legacy-nested"].origin.as_deref(),
        Some("user")
    );
    assert_eq!(
        std::fs::read(nexus_home.join("plugins/legacy-nested/bin/nexus-legacy-nested")).unwrap(),
        nested_old_bin
    );
}
