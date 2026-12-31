//! T-1520 integration tests:
//! - Finding unlinked agents for `nexus doctor` and `nexus daemon install` preflight checks
//! - Single-account auto-link in `resolve_launch_account_binding` (and fail-closed on 0 or >=2 accounts)
//! - Held-conversation conflict detection (background session blocking resume) & shell-injection rejection
//! - `doctor_findings` reporting unlinked agents with explicit operator remediation
#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
use nexus::cli::plugin_registry::{
    PluginLifecycleHooks, PluginManifest, PluginRecord, PluginRegistryFile, PluginRequires,
    PluginState, ACCOUNTS_PROVIDER_CAPABILITY, PLUGIN_REGISTRY_FILENAME,
};
use nexus::daemon::account_launch::{
    find_unlinked_agents, resolve_launch_account_binding, UnlinkedAgent,
};
use nexus::daemon::lifecycle::{
    doctor_findings, DaemonPaths, DaemonStatus, DeadLetterStatus, GatewayStatus,
};
use nexus::harness_registry::{detect_held_conversation_in_output, harness_registry_by_id};
use nexus_contracts::{HarnessId, SessionId};
use nexus_store::repos::{
    canonical_account_attachments_message, operator_key_fingerprint, AccountBindings, Agents,
    NewAgent, NewSession, ResolvedHarnessAccountInput, Sessions, SignedAccountAttachmentsPayload,
};
use nexus_store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};

fn write_executable(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn write_operator_pub(nexus_home: &Path, sk: &SigningKey) {
    let dir = nexus_home.join("identities");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let encoded = URL_SAFE_NO_PAD.encode(sk.verifying_key().to_bytes());
    let pub_path = dir.join("operator.pub");
    fs::write(&pub_path, encoded).unwrap();
    fs::set_permissions(&pub_path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn sign_attachments(
    sk: &SigningKey,
    agent_id: &str,
    by_harness: BTreeMap<String, String>,
    version: u64,
) -> SignedAccountAttachmentsPayload {
    let fp = operator_key_fingerprint(&sk.verifying_key().to_bytes());
    let mut payload = SignedAccountAttachmentsPayload {
        by_harness,
        version,
        updated_at: "2026-12-17T12:00:00Z".into(),
        signed_by: fp,
        signature: String::new(),
    };
    let msg = canonical_account_attachments_message(agent_id, &payload).unwrap();
    payload.signature = URL_SAFE_NO_PAD.encode(sk.sign(&msg).to_bytes());
    payload
}

fn write_mock_plugins(
    nexus_home: &Path,
    accounts_script: &str,
    identities_script: Option<&str>,
) {
    let plugins_dir = nexus_home.join("plugins");
    fs::create_dir_all(&plugins_dir).unwrap();

    let acct_dir = plugins_dir.join("accounts");
    let acct_bin = acct_dir.join("bin").join("nexus-accounts");
    write_executable(&acct_bin, accounts_script);

    let mut plugins = BTreeMap::new();
    plugins.insert(
        "accounts".to_string(),
        PluginRecord {
            id: "accounts".into(),
            state: PluginState::Enabled,
            state_dir: "accounts".into(),
            install_dir: acct_dir.to_string_lossy().into_owned(),
            activated_binary: None,
            installed_at: 1,
            updated_at: 1,
            last_failure: None,
            origin: None,
            origin_note: None,
            bundled_manifest_digest: None,
            refresh_warning: None,
            manifest: PluginManifest {
                schema_version: 1,
                id: "accounts".into(),
                package: "mock-accounts".into(),
                version: "0.1.0".into(),
                display_name: None,
                summary: None,
                tier: nexus::cli::plugin_registry::PluginTier::Standard,
                cli_subcommand: Some("accounts".into()),
                commands: vec![],
                binary: "bin/nexus-accounts".into(),
                state_dir: Some("accounts".into()),
                requires: PluginRequires::default(),
                dependencies: vec![],
                storage: None,
                provides: vec![],
                hooks: vec![],
                lifecycle_states: vec![],
                lifecycle: PluginLifecycleHooks::default(),
                capabilities: vec![ACCOUNTS_PROVIDER_CAPABILITY.into()],
                files: BTreeMap::new(),
                provider_protocol: Some(json!({
                    "accountsV1": { "command": ["provider-rpc"] }
                })),
            },
        },
    );

    if let Some(script) = identities_script {
        let id_dir = plugins_dir.join("identities");
        let id_bin = id_dir.join("bin").join("nexus-identities");
        write_executable(&id_bin, script);
        let id_digest = hex::encode(Sha256::digest(script.as_bytes()));
        let mut id_files = BTreeMap::new();
        id_files.insert("bin/nexus-identities".into(), id_digest);
        plugins.insert(
            "identities".to_string(),
            PluginRecord {
                id: "identities".into(),
                state: PluginState::Enabled,
                state_dir: "identities".into(),
                install_dir: id_dir.to_string_lossy().into_owned(),
                activated_binary: None,
                installed_at: 1,
                updated_at: 1,
                last_failure: None,
                origin: None,
                origin_note: None,
                bundled_manifest_digest: None,
                refresh_warning: None,
                manifest: PluginManifest {
                    schema_version: 1,
                    id: "identities".into(),
                    package: "mock-identities".into(),
                    version: "0.1.0".into(),
                    display_name: None,
                    summary: None,
                    tier: nexus::cli::plugin_registry::PluginTier::Standard,
                    cli_subcommand: Some("identities".into()),
                    commands: vec![],
                    binary: "bin/nexus-identities".into(),
                    state_dir: Some("identities".into()),
                    requires: PluginRequires::default(),
                    dependencies: vec![],
                    storage: None,
                    provides: vec![],
                    hooks: vec![],
                    lifecycle_states: vec![],
                    lifecycle: PluginLifecycleHooks::default(),
                    capabilities: vec![nexus::cli::plugin_registry::IDENTITIES_CARRIER_CAPABILITY.into()],
                    files: id_files,
                    provider_protocol: None,
                },
            },
        );
    }

    let reg = PluginRegistryFile {
        schema_version: 1,
        plugins,
    };
    fs::write(
        plugins_dir.join(PLUGIN_REGISTRY_FILENAME),
        serde_json::to_string_pretty(&reg).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn find_unlinked_agents_lists_only_unlinked_active_agents_when_provider_enabled() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();

    // Seed three agents: triage (unlinked, active), vector (linked, active), ghost (unlinked, disabled).
    for (aid, name, disabled) in [
        ("agt_triage", "triage", false),
        ("agt_vector", "vector", false),
        ("agt_ghost", "ghost", true),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                name: Some(name.into()),
                project: "default".into(),
                default_harness: Some("claude".into()),
                role: Some("pm".into()),
                tier: Some("standard".into()),
                owner: None,
            })
            .await
            .unwrap();
        if disabled {
            Agents::new(&store).disable(aid).await.unwrap();
        }
        let sid = SessionId(format!("s_{name}"));
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                client_key: Some(format!("ck_{name}")),
                name: Some(name.into()),
                project: "default".into(),
                kind: "agent".into(),
                tier: "standard".into(),
                agent: Some("claude".into()),
                harness_session_id: None,
                cwd: Some("/tmp".into()),
                role: Some("pm".into()),
                transport: Some("acp".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, aid)
            .await
            .unwrap();
    }

    // Bind vector to an active account.
    let sk = SigningKey::from_bytes(&[7u8; 32]);
    write_operator_pub(dir.path(), &sk);
    let mut by_harness = BTreeMap::new();
    by_harness.insert("claude".into(), "acc_vector_01".into());
    let signed = sign_attachments(&sk, "agt_vector", by_harness, 1);
    let mut resolved = BTreeMap::new();
    resolved.insert(
        "claude".into(),
        ResolvedHarnessAccountInput {
            profile_mode: nexus_store::repos::AccountProfileMode::HostDefault,
            status: nexus_store::repos::AccountBindingStatus::Active,
            expected_handle: Some("owner@example.com".into()),
            proxy_url: None,
            env_overrides: BTreeMap::new(),
            env_unset: vec![],
        },
    );
    AccountBindings::new(&store)
        .sync(
            "agt_vector",
            "accounts",
            &signed,
            &resolved,
            &sk.verifying_key().to_bytes(),
            dir.path(),
            1_200,
        )
        .await
        .unwrap();

    // Without accounts provider enabled, nothing is reported unlinked.
    let none = find_unlinked_agents(&store, dir.path()).await.unwrap();
    assert!(none.is_empty());

    // Enable the accounts provider: only active, unlinked triage should appear.
    write_mock_plugins(dir.path(), "#!/bin/sh\necho '{}'\n", None);
    let unlinked = find_unlinked_agents(&store, dir.path()).await.unwrap();
    assert_eq!(
        unlinked,
        vec![UnlinkedAgent {
            agent_id: "agt_triage".into(),
            name: "triage".into(),
            harness: "claude".into(),
        }]
    );
}

#[tokio::test]
async fn autolink_single_account_succeeds_and_multi_or_zero_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    let attach_log = dir.path().join("attach.log");

    // 1) Exactly one active account for claude -> auto-links and resolves env.
    let one_acct_script = r#"#!/bin/sh
REQ="$(cat)"
case "$REQ" in
  *accounts.list*)
    echo '{"result":{"accounts":[{"id":"acc_sole_01","harness":"claude","label":"Owner Claude","status":"active"},{"id":"acc_other_h","harness":"codex","label":"Owner Codex","status":"active"}]}}'
    ;;
  *accounts.resolveForLaunch*)
    echo '{"result":{"projection":{"status":"active","profileMode":"host_default","expectedHandle":"owner@example.com","envOverrides":{},"envUnset":[]}}}'
    ;;
  *)
    echo '{}'
    ;;
esac
"#;
    let id_script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\necho '{{\"ok\":true}}'\n",
        attach_log.display()
    );
    write_mock_plugins(dir.path(), one_acct_script, Some(&id_script));

    let resolved = resolve_launch_account_binding(&store, dir.path(), "agt_triage", "claude")
        .await
        .expect("sole active account should auto-link and resolve");
    assert_eq!(resolved.account_ref.as_deref(), Some("acc_sole_01"));
    assert_eq!(resolved.expected_handle.as_deref(), Some("owner@example.com"));
    assert!(resolved.env_unset.iter().any(|k| k == "ANTHROPIC_API_KEY"));

    let recorded = fs::read_to_string(&attach_log).unwrap();
    assert!(
        recorded.contains("attach-account agt_triage acc_sole_01 --json"),
        "expected identities attach-account call, got: {recorded}"
    );

    // 2) Two active accounts for claude -> must NOT guess; fails closed.
    let two_accts_script = r#"#!/bin/sh
REQ="$(cat)"
case "$REQ" in
  *accounts.list*)
    echo '{"result":{"accounts":[{"id":"acc_1","harness":"claude","label":"Work","status":"active"},{"id":"acc_2","harness":"claude","label":"Personal","status":"active"}]}}'
    ;;
  *)
    echo '{}'
    ;;
esac
"#;
    write_mock_plugins(dir.path(), two_accts_script, Some(&id_script));
    let err = resolve_launch_account_binding(&store, dir.path(), "agt_triage", "claude")
        .await
        .expect_err("multiple active accounts must fail closed");
    assert!(
        err.to_string().contains("has no attached claude account"),
        "unexpected error: {err}"
    );

    // 3) Zero active accounts for claude (only disabled) -> fails closed.
    let zero_active_script = r#"#!/bin/sh
echo '{"result":{"accounts":[{"id":"acc_disabled","harness":"claude","label":"Old","status":"disabled"}]}}'
"#;
    write_mock_plugins(dir.path(), zero_active_script, Some(&id_script));
    let err = resolve_launch_account_binding(&store, dir.path(), "agt_triage", "claude")
        .await
        .expect_err("zero active accounts must fail closed");
    assert!(
        err.to_string().contains("has no attached claude account"),
        "unexpected error: {err}"
    );

    // 4) Sole active account when `identities attach-account` fails -> MUST fail closed
    // (never bypass identities authorization or launch via unpersisted fallback).
    let failing_id_script = "#!/bin/sh\necho 'policy denied' >&2\nexit 1\n";
    write_mock_plugins(dir.path(), one_acct_script, Some(failing_id_script));
    let err = resolve_launch_account_binding(&store, dir.path(), "agt_triage", "claude")
        .await
        .expect_err("attach-account failure must fail closed");
    assert!(
        err.to_string().contains("has no attached claude account"),
        "unexpected error on attach-account failure: {err}"
    );
}

#[test]
fn detect_held_conversation_claude_background_session_and_rejects_injection() {
    let raw = "That session is running in the background (a7656123). Run claude stop a7656123 first.";
    let claude_id = HarnessId::new("claude").unwrap();
    let conflict = harness_registry_by_id(&claude_id)
        .detect_held_conversation(raw)
        .expect("should detect held background session");
    assert_eq!(conflict.external_session_id, "a7656123");
    assert_eq!(conflict.stop_program, "claude");
    assert_eq!(conflict.stop_args, vec!["stop".to_string(), "a7656123".to_string()]);
    assert_eq!(conflict.stop_command_display(), "claude stop a7656123");
    assert!(conflict.summary.contains("already open in a separate Claude background session"));

    // Registry-wide scan should find the exact same conflict without knowing the harness.
    let via_registry = detect_held_conversation_in_output(raw).expect("registry scan finds conflict");
    assert_eq!(via_registry, conflict);

    // Reject shell metacharacters, CLI flag injection, and plain prose in session id.
    for bad in [
        "That session is running in the background (a7656123;rm). Run claude stop a7656123;rm first.",
        "That session is running in the background (--all). Run claude stop --all first.",
        "That session is running in the background (-f). Run claude stop -f first.",
        "Run claude stop first before continuing.",
        "Session warning: run claude stop first.",
    ] {
        assert!(
            harness_registry_by_id(&claude_id)
                .detect_held_conversation(bad)
                .is_none(),
            "unsafe or prose input must be rejected: {bad}"
        );
    }
}

#[test]
fn doctor_findings_reports_unlinked_agents_with_remediation() {
    let status = DaemonStatus {
        paths: DaemonPaths::resolve(),
        node_id: Some("node-test".into()),
        supervisor: "systemd".into(),
        running: true,
        pid: Some(1234),
        uptime_hint: Some("1m".into()),
        restart_pending: false,
        binary_current: None,
        binary_running: None,
        gateway: GatewayStatus::Missing,
        lane_depths: vec![],
        wedged_intents: 0,
        dead_letters: DeadLetterStatus::default(),
        transport_pairs: vec![],
        startup_revive: None,
        memory: None,
        gateway_storage: None,
        gateway_retention: None,
        unlinked_agents: vec![UnlinkedAgent {
            agent_id: "agt_triage".into(),
            name: "triage".into(),
            harness: "claude".into(),
        }],
        failed_plugins: vec![],
        owner_notice: Default::default(),
        pact_recorder: None,
        store_error: None,
    };

    let findings = doctor_findings(&status);
    let hit = findings
        .iter()
        .find(|f| f.contains("agt_triage"))
        .expect("doctor_findings must report unlinked agent");
    assert!(hit.contains("triage"));
    assert!(hit.contains("claude"));
    assert!(hit.contains("nexus identities attach-account agt_triage <account>"));
    assert!(hit.contains("nexus doctor --link-accounts"));
}
