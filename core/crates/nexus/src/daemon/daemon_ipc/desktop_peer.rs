//! Live desktop eligibility. The proof service separately binds each key to
//! the returned generation and requires a registered parent for a bridge.
use super::AppState;
use crate::operator_provenance::{
    classify_managed_scope_from_cgroup, classify_process_harness, PeerProvenance,
    ProcessProvenanceProbe, ProcessSnapshot,
};
use std::path::Path;

type Binding = (u32, u64, Option<(u32, u64)>);

const MANIFEST_LIMIT: u64 = 64 * 1024;

pub(in crate::daemon) fn packaged_entry(exe: &Path) -> Option<()> {
    let resources = exe.parent()?.join("resources");
    if !exe.is_absolute() || !resources.symlink_metadata().ok()?.is_dir() {
        return None;
    }
    let archive = resources.join("app.asar");
    // Electron searches the archive first. Never fall back past a bad archive.
    let bytes = match archive.symlink_metadata() {
        Ok(meta) if meta.is_file() => archive_manifest(&archive)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let app = resources.join("app");
            let electron = app.join("electron");
            if !app.symlink_metadata().ok()?.is_dir()
                || !electron.symlink_metadata().ok()?.is_dir()
                || !electron.join("main.cjs").symlink_metadata().ok()?.is_file()
            {
                return None;
            }
            crate::cli::plugin_registry::read_regular_file_bounded(
                &app.join("package.json"),
                MANIFEST_LIMIT,
            )
            .ok()?
        }
        _ => return None,
    };
    let manifest: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    (manifest["name"] == "egregore-lens-electron-prealpha"
        && manifest["main"] == "electron/main.cjs")
        .then_some(())
}

// ASAR uses two little-endian Chromium Pickles (header size, JSON string).
// Read only the index and manifest. Both entries must reside inside the archive.
fn archive_manifest(path: &Path) -> Option<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    use std::os::unix::fs::OpenOptionsExt;

    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let meta = file.metadata().ok()?;
    let mut prefix = [0; 16];
    file.read_exact(&mut prefix).ok()?;
    let word = |i: usize| u32::from_le_bytes(prefix[i..i + 4].try_into().unwrap()) as usize;
    let header = word(4);
    let len = word(12);
    if !meta.is_file()
        || word(0) != 4
        || !(8..=1024 * 1024).contains(&header)
        || word(8) != header - 4
        || len > header - 8
        || ((len + 3) & !3) != header - 8
    {
        return None;
    }
    let mut json = vec![0; len];
    file.read_exact(&mut json).ok()?;
    let tree: serde_json::Value = serde_json::from_slice(&json).ok()?;
    let entry = |item: &serde_json::Value| {
        let offset = item.get("offset")?.as_str()?.parse::<u64>().ok()?;
        let start = (8 + header as u64).checked_add(offset)?;
        let size = item.get("size")?.as_u64()?;
        (size > 0 && start.checked_add(size)? <= meta.len()
            && item.get("link").is_none() && item.get("unpacked").is_none())
            .then_some((start, size))
    };
    let files = &tree["files"];
    entry(&files["electron"]["files"]["main.cjs"])?;
    let (start, size) = entry(&files["package.json"])?;
    if size > MANIFEST_LIMIT {
        return None;
    }
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = vec![0; size as usize];
    file.read_exact(&mut bytes).ok()?;
    Some(bytes)
}

fn is_forbidden_electron_arg(arg: &str) -> bool {
    matches!(
        arg,
        "-e" | "-p"
            | "-r"
            | "-i"
            | "--eval"
            | "--print"
            | "--type"
            | "--require"
            | "--import"
            | "--loader"
            | "--experimental-loader"
            | "--inspect"
            | "--inspect-brk"
            | "--inspect-port"
            | "--inspect-wait"
            | "--interactive"
            | "--version"
            | "-v"
    ) || [
        "--type=",
        "--eval=",
        "--print=",
        "--require=",
        "--import=",
        "--loader=",
        "--experimental-loader=",
        "--inspect=",
        "--inspect-brk=",
        "--inspect-port=",
        "--inspect-wait=",
    ]
    .iter()
    .any(|prefix| arg.starts_with(prefix))
}

/// Extract desktop arguments from `/proc/<pid>/cmdline`, handling Chromium's Linux
/// `setproctitle` behavior where NUL argument separators are replaced by spaces.
/// Returns `(args, joined)` and refuses any ambiguous or exe-mismatched joined line.
fn desktop_args<'a>(
    process: &'a ProcessSnapshot,
    exe: &Path,
    probe: &dyn ProcessProvenanceProbe,
) -> Option<(Vec<&'a str>, bool)> {
    if process.cmdline.len() > 1 {
        return Some((process.cmdline[1..].iter().map(String::as_str).collect(), false));
    }
    let line = process.cmdline.first()?;
    if line.is_empty() {
        return None;
    }
    if !line.contains(' ') {
        return Some((Vec::new(), false));
    }
    let exe_str = exe.to_str()?;
    if line == exe_str {
        return Some((Vec::new(), true));
    }
    let rest = if let Some(after) = line.strip_prefix(exe_str) {
        after.strip_prefix(' ')?
    } else {
        let (raw_program, after) = line.split_once(' ')?;
        let program_path = Path::new(raw_program);
        let resolved = if program_path.is_absolute() {
            program_path.to_path_buf()
        } else {
            probe.process_cwd(process.pid)?.join(program_path)
        };
        if resolved.canonicalize().ok().as_deref() != Some(exe) {
            return None;
        }
        after
    };
    if rest.bytes().any(|b| b == 0 || b == b'\t' || b == b'\r' || b == b'\n') {
        return None;
    }
    let tokens: Vec<&str> = rest.split(' ').collect();
    if tokens.iter().any(|t| t.is_empty()) {
        return None;
    }
    Some((tokens, true))
}

// This checks the shape of an Electron main process, not an approved deployment.
// A trusted application launch record belongs here when one is available.
fn desktop_entry(process: &ProcessSnapshot, probe: &dyn ProcessProvenanceProbe) -> Option<()> {
    let exe = probe.process_exe(process.pid)?;
    let (args, joined) = desktop_args(process, &exe, probe)?;
    if args.iter().any(|arg| is_forbidden_electron_arg(arg)) {
        return None;
    }
    let positional: Vec<&str> = args
        .iter()
        .copied()
        .filter(|arg| !arg.starts_with('-'))
        .collect();
    if joined && positional.len() > 1 {
        return None;
    }
    match exe.file_name()?.to_str()? {
        "egregore-lens" => return packaged_entry(&exe),
        "electron" => {}
        _ => return None,
    }
    let entry = *positional.first()?;
    let entry = Path::new(entry);
    let path = if entry.is_absolute() {
        entry.to_owned()
    } else {
        probe.process_cwd(process.pid)?.join(entry)
    };
    let main = if path.ends_with("electron/main.cjs") {
        path
    } else {
        path.join("electron/main.cjs")
    };
    main.symlink_metadata().ok()?.is_file().then_some(())
}

fn bridge(process: &ProcessSnapshot, probe: &dyn ProcessProvenanceProbe) -> Option<()> {
    let exe = probe.process_exe(process.pid)?;
    let version = exe.file_name()?.to_str()?.strip_prefix("python")?;
    if !(version.is_empty()
        || version == "3"
        || version
            .strip_prefix("3.")
            .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())))
    {
        return None;
    }
    (process.cmdline.get(1..)? == ["-m", "lens.electron_bridge"]).then_some(())
}

fn inspect(pid: u32, probe: &dyn ProcessProvenanceProbe) -> Option<(Binding, Vec<u32>)> {
    let start = probe.process_start_ticks(pid).filter(|&t| t != 0)?;
    let mut pids = Vec::new();
    let mut cursor = pid;
    let mut parent = None;
    let mut needs_parent = false;
    while cursor > 1 {
        if pids.len() >= 64 || pids.contains(&cursor) {
            return None;
        }
        pids.push(cursor);
        let row = probe.inspect_process(cursor).ok()?;
        if row.pid != cursor
            || classify_process_harness(row.comm.as_deref(), &row.cmdline).is_some()
            || classify_managed_scope_from_cgroup(row.cgroup_text.as_deref()?).is_some()
        {
            return None;
        }
        if cursor == pid {
            if bridge(&row, probe).is_some() {
                needs_parent = true;
            } else {
                desktop_entry(&row, probe)?;
            }
        } else if needs_parent {
            let generation = probe.process_start_ticks(cursor).filter(|&t| t != 0)?;
            desktop_entry(&row, probe)?;
            parent = Some((cursor, generation));
            needs_parent = false;
        }
        cursor = row.ppid?;
    }
    (cursor == 1 && !needs_parent && !pids.is_empty()).then_some(((pid, start, parent), pids))
}

pub(super) async fn verify(
    state: &AppState,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<Binding, String> {
    let PeerProvenance::UnixSocket {
        pid: Some(pid),
        uid: Some(uid),
    } = *provenance
    else {
        return Err("desktop socket credentials required".into());
    };
    if !cfg!(target_os = "linux") || probe.current_euid() != Some(uid) {
        return Err("desktop user could not be verified".into());
    }
    verify_live(state, pid, probe).await
}

// The supervised bridge checks its own socket peer against this verified PID.
pub(super) async fn verify_live(
    state: &AppState,
    pid: u32,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<Binding, String> {
    let (binding, pids) = inspect(pid, probe).ok_or("eligible live desktop process required")?;
    let active = nexus_store::repos::AgentRuntimes::new(&state.store)
        .list_active_runtime_pids()
        .await
        .map_err(|_| "runtime ownership unavailable")?;
    if active.iter().any(|(_, p)| pids.contains(p))
        || state
            .plugin_manager
            .worker_pool()
            .plugin_of(pids.iter().copied())
            .is_some()
        || !matches!(
            state
                .session_key_proofs
                .find_unique_session_by_peer_ancestry(pid, probe),
            Ok(None)
        )
    {
        return Err("agents and plugins cannot claim desktop authority".into());
    }
    let after = inspect(pid, probe).ok_or("desktop process unavailable")?;
    if after != (binding, pids) {
        return Err("desktop process changed".into());
    }
    Ok(binding)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::{
        path::PathBuf,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
    };

    struct Desktop<'a> {
        root: &'a Path,
        case: &'a str,
        generation: AtomicU64,
    }
    impl ProcessProvenanceProbe for Desktop<'_> {
        fn current_euid(&self) -> Option<u32> {
            Some(1000)
        }
        fn process_start_ticks(&self, pid: u32) -> Option<u64> {
            match (pid, self.case) {
                (20, "replaced") => Some(self.generation.fetch_add(1, Ordering::Relaxed)),
                (20, "missing") => None,
                _ => Some(pid.into()),
            }
        }
        fn process_exe(&self, pid: u32) -> Option<PathBuf> {
            Some(match (pid, self.case) {
                (21, _) => "/usr/bin/python3.12".into(),
                (20, "deb" | "appimage" | "renderer") => self.root.join("egregore-lens"),
                (20, "script") => "/usr/bin/node".into(),
                (20, "agent") => "/tmp/copy/electron".into(),
                (20, _) => "/runtime/electron/electron".into(),
                _ => return None,
            })
        }
        fn process_cwd(&self, _: u32) -> Option<PathBuf> {
            Some(self.root.to_owned())
        }
        fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
            let (ppid, args) = match (pid, self.case) {
                (21, "wrong-parent") => (19, vec!["python", "-m", "lens.electron_bridge"]),
                (21, "other-module") => (20, vec!["python", "-m", "other"]),
                (21, _) => (20, vec!["python", "-m", "lens.electron_bridge"]),
                (20, "deb") => (19, vec!["egregore-lens"]),
                (20, "appimage") => (19, vec!["egregore-lens", "--no-sandbox"]),
                (20, "renderer") => (19, vec!["egregore-lens", "--type=renderer"]),
                (20, "helper") => (19, vec!["electron", "--type=renderer", "."]),
                (20, "no-entry") => (19, vec!["electron"]),
                (20, "service") => (
                    19,
                    vec![
                        "electron",
                        "--remote-debugging-port=9463",
                        "electron/main.cjs",
                    ],
                ),
                (20, "scope") => (1, vec!["electron", "."]),
                (20, _) => (19, vec!["electron", "."]),
                (19, "agent") => (1, vec!["claude"]),
                (19, _) => (1, vec!["node", "driver.js"]),
                _ => return Err("missing".into()),
            };
            let group = match self.case {
                "scope" => "0::/user.slice/nexus-acp-managed.scope",
                "service" => "0::/user.slice/app.slice/lens-projects-run.service",
                _ => "0::/",
            };
            Ok(ProcessSnapshot {
                pid,
                ppid: Some(ppid),
                comm: Some(args[0].into()),
                cmdline: args.into_iter().map(str::to_string).collect(),
                cgroup_text: Some(group.into()),
            })
        }
    }

    #[tokio::test]
    async fn desktop_and_bridge_require_live_unmanaged_generations() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir(root.join("electron")).unwrap();
        std::fs::write(root.join("electron/main.cjs"), b"").unwrap();
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = root.join("nexus.db").to_string_lossy().into_owned();
        let store = Arc::new(nexus_store::Store::open(&cfg.db_path).await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &cfg);
        let peer = |pid| PeerProvenance::UnixSocket {
            pid: Some(pid),
            uid: Some(1000),
        };
        let mut probe = Desktop {
            root,
            case: "driver",
            generation: AtomicU64::new(20),
        };
        let app = root.join("resources/app");
        std::fs::create_dir_all(app.join("electron")).unwrap();
        let manifest = br#"{"name":"egregore-lens-electron-prealpha","main":"electron/main.cjs"}"#;
        std::fs::write(app.join("package.json"), manifest).unwrap();
        probe.case = "deb";
        assert!(verify(&state, &peer(20), &probe).await.is_err());
        std::fs::write(app.join("electron/main.cjs"), b"main").unwrap();
        for case in ["driver", "service", "deb", "appimage"] {
            probe.case = case;
            assert_eq!(
                verify(&state, &peer(20), &probe).await.unwrap(),
                (20, 20, None)
            );
            assert_eq!(
                verify(&state, &peer(21), &probe).await.unwrap(),
                (21, 21, Some((20, 20)))
            );
        }
        // Exercise the actual wire path, including subscriptions and a stolen
        // proof from another eligible process before the legitimate request.
        use crate::daemon::operator_proof::{canonical_target_digest, SignedOperatorProof};
        use base64::{engine::general_purpose::STANDARD, Engine};
        use ed25519_dalek::{Signer, SigningKey};
        use serde_json::json;
        let key = SigningKey::from_bytes(&[11; 32]);
        let time = nexus_common::now();
        let attestation = state.operator_proofs.register_desktop(
            &STANDARD.encode(key.verifying_key().as_bytes()), (20, 20, None), time,
        ).unwrap();
        let call = json!({"mode":"query","method":"live.subscribe","params":{}});
        let mut proof = SignedOperatorProof {
            daemon_boot_id: attestation.daemon_boot_id.clone(),
            action: "daemon.ipc".into(),
            target_digest: canonical_target_digest(&call),
            nonce: "subscribe".into(),
            issued_at_ms: time,
            attestation,
            sig: String::new(),
        };
        proof.sig = STANDARD.encode(key.sign(&proof.signing_bytes()).to_bytes());
        for (pid, accepted) in [(21, false), (20, true), (20, false)] {
            let mut wire: super::super::DaemonIpcWireRequest = serde_json::from_value(json!({
                "version": 1, "token": "endpoint", "requestId": "read",
                "call": call, "operatorProof": proof,
            })).unwrap();
            let result = super::super::verify_frame_identity(
                &state, &mut wire.request, "", None, wire.operator_proof.as_ref(),
                &peer(pid), &probe, false,
            ).await;
            assert_eq!(result.is_ok(), accepted);
            if accepted {
                assert!(super::super::is_local_operator(wire.request.caller.as_ref().unwrap()));
            }
        }
        assert!(verify(
            &state,
            &PeerProvenance::UnixSocket {
                pid: Some(20),
                uid: Some(1001)
            },
            &probe
        )
        .await
        .is_err());
        for case in [
            "renderer", "script", "agent", "scope", "helper", "no-entry", "missing", "replaced",
        ] {
            probe.case = case;
            for pid in [20, 21] {
                assert!(
                    verify(&state, &peer(pid), &probe).await.is_err(),
                    "{case} {pid}"
                );
            }
        }
        for case in ["wrong-parent", "other-module"] {
            probe.case = case;
            assert!(verify(&state, &peer(21), &probe).await.is_err(), "{case}");
        }
        probe.case = "deb";
        std::fs::write(app.join("package.json"), b"{}").unwrap();
        assert!(verify(&state, &peer(20), &probe).await.is_err());

        let archive = root.join("resources/app.asar");
        let index = json!({"files": {
            "package.json": {"offset":"0","size":manifest.len()},
            "electron": {"files":{"main.cjs":{"offset":manifest.len().to_string(),"size":4}}}
        }}).to_string();
        let len = index.len() as u32;
        let header = 8 + ((len + 3) & !3);
        let mut bytes: Vec<u8> = [4, header, header - 4, len].into_iter()
            .flat_map(u32::to_le_bytes).collect();
        bytes.extend_from_slice(index.as_bytes());
        bytes.resize(8 + header as usize, 0);
        bytes.extend_from_slice(manifest);
        bytes.extend_from_slice(b"main");
        std::fs::write(&archive, &bytes).unwrap();
        assert!(verify(&state, &peer(21), &probe).await.is_ok());
        bytes.pop();
        std::fs::write(&archive, &bytes).unwrap();
        assert!(verify(&state, &peer(21), &probe).await.is_err());
        probe.case = "driver";
        let _worker =
            state
                .plugin_manager
                .worker_pool()
                .track_pinned(19, "worker", root, String::new());
        assert!(verify(&state, &peer(20), &probe).await.is_err());
        assert!(verify(&state, &peer(21), &probe).await.is_err());
    }


    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires the built nexus-accounts sibling"]
    async fn signed_desktop_account_write() {
        use super::super::{handle_request_inner, spawn_daemon_ipc, DaemonIpcWireRequest};
        use crate::daemon::operator_proof::{canonical_target_digest, SignedOperatorProof};
        use crate::daemon::{accounts_bridge, plugin_manager::ActivePluginRuntime};
        use base64::{engine::general_purpose::STANDARD, Engine};
        use ed25519_dalek::{Signer, SigningKey};
        use nexus_store::{PluginDbPolicy, PluginStorageTier};
        use serde_json::{json, Value};
        use sha2::{Digest, Sha256};
        use std::{fs, os::unix::fs::PermissionsExt, process::Stdio};
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::create_dir(root.join("electron")).unwrap();
        fs::write(root.join("electron/main.cjs"), b"").unwrap();
        let db = root.join("nexus.db");
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db.to_string_lossy().into_owned();
        let store = Arc::new(nexus_store::Store::open(&cfg.db_path).await.unwrap());
        store.migrate().await.unwrap();
        let engine = nexus_store::PluginDbEngine::open(&db).unwrap();
        let state = AppState::wire(store, &cfg)
            .with_nexus_home(root.to_string_lossy().into_owned())
            .with_plugin_db(engine);
        state.wait_for_runtime_identity_ready().await.unwrap();
        let token = state
            .plugin_db
            .as_ref()
            .unwrap()
            .issue_credential(PluginDbPolicy {
                plugin_id: "accounts".into(),
                prefix: "accounts_".into(),
                tier: PluginStorageTier::Standard,
                derived_read_tables: Default::default(),
                derived_read_view_prefixes: Default::default(),
                in_migration_hook: false,
                budget_override: None,
                read_deadline_ms: None,
            })
            .unwrap();
        let install = root.join("plugins/accounts");
        let bin = install.join("nexus-accounts");
        fs::create_dir_all(&install).unwrap();
        for path in [root.join("plugins"), install.clone()] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let source = std::env::var_os("NEXUS_ACCOUNTS_BIN")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("CARGO_TARGET_DIR")
                .map(|dir| PathBuf::from(dir).join("debug/nexus-accounts")))
            .unwrap_or_else(|| {
                std::env::current_exe()
                    .unwrap()
                    .parent()
                    .unwrap()
                    .parent()
                    .unwrap()
                    .join("nexus-accounts")
            });
        fs::copy(source, &bin).unwrap();
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
        let digest = hex::encode(Sha256::digest(fs::read(&bin).unwrap()));
        let manifest = json!({"schemaVersion":2,"id":"accounts","package":"accounts","version":"1.0.0",
            "binary":"nexus-accounts","capabilities":["accounts.provider"],"files":{"nexus-accounts":digest}});
        let registry = json!({"schemaVersion":1,"plugins":{"accounts":{"id":"accounts","state":"enabled",
            "stateDir":"accounts","installDir":install,"installedAt":1,"updatedAt":1,"manifest":manifest}}});
        let registry_path = root.join("plugins/registry.json");
        fs::write(&registry_path, registry.to_string()).unwrap();
        fs::set_permissions(registry_path, fs::Permissions::from_mode(0o600)).unwrap();
        state.plugin_manager.install_test_active_plugins(
            [(
                "accounts".to_string(),
                ActivePluginRuntime {
                    id: "accounts".into(),
                    install_dir: install,
                    binary_path: bin.clone(),
                    activated_binary: None,
                    state_dir: "accounts".into(),
                    manifest: serde_json::from_value(manifest).unwrap(),
                    db_token: Some(token.clone()),
                },
            )]
            .into_iter()
            .collect(),
        );
        let _ipc = spawn_daemon_ipc(state.clone(), "desktop".into(), root).unwrap();
        let prepared = accounts_bridge::prepare_login_via_provider(
            root,
            Some(&token),
            "claude",
            Some("Pending"),
            None,
            None,
        )
        .await
        .unwrap();
        let id = prepared.account_id;
        let peer = PeerProvenance::UnixSocket {
            pid: Some(20),
            uid: Some(1000),
        };

        let key = SigningKey::from_bytes(&[13; 32]);
        let attestation = state
            .operator_proofs
            .register_desktop(
                &STANDARD.encode(key.verifying_key().as_bytes()),
                (20, 20, None),
                nexus_common::now(),
            )
            .unwrap();
        let sign = |action: &str, target: &Value| {
            let mut proof = SignedOperatorProof {
                daemon_boot_id: attestation.daemon_boot_id.clone(),
                action: action.into(),
                target_digest: canonical_target_digest(target),
                nonce: uuid::Uuid::new_v4().to_string(),
                issued_at_ms: nexus_common::now(),
                attestation: attestation.clone(),
                sig: String::new(),
            };
            proof.sig = STANDARD.encode(key.sign(&proof.signing_bytes()).to_bytes());
            json!(proof)
        };

        let mut target = json!({"callId":"rename","method":"accounts.rename","params":{"id":id,"label":"Updated"}});
        target["operatorProof"] = sign("live.command", &target);
        let call = json!({"mode":"query","method":"live.command","params":target});
        for case in ["agent", "script", "service"] {
            let probe = Desktop {
                root,
                case,
                generation: AtomicU64::new(20),
            };
            let wire:DaemonIpcWireRequest=serde_json::from_value(json!({
                "version":1,"token":"endpoint","requestId":"desktop","call":call,"operatorProof":sign("daemon.ipc",&call)
            })).unwrap();
            let reply = handle_request_inner(
                &state,
                "endpoint",
                wire.request,
                &peer,
                &probe,
                None,
                None,
                wire.operator_proof.as_ref(),
                None,
            )
            .await;
            if case != "service" {
                assert!(reply.error.is_some());
                continue;
            }
            assert!(reply.error.is_none(), "{:?}", reply.error);
            assert_eq!(
                reply.result.unwrap()["result"]["account"]["label"],
                "Updated"
            );
        }
        // A separately started copy with the correct DB credential still has no write.
        let mut child = tokio::process::Command::new(bin)
            .arg("provider-rpc")
            .env_clear()
            .env("NEXUS_HOME", root)
            .env("NEXUS_PLUGIN_DB_TOKEN", &token)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(
                json!({"method":"accounts.rename","params":{"id":id,"label":"Other"}})
                    .to_string()
                    .as_bytes(),
            )
            .await
            .unwrap();
        let result = child.wait_with_output().await.unwrap();
        assert!(!result.status.success());
        let account = accounts_bridge::get_account_via_provider(root, Some(&token), &id)
            .await
            .unwrap();
        assert_eq!(account["label"], "Updated");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn signed_desktop_shares_the_operator_project() {
        use super::super::{handle_request_inner, live_command, DaemonIpcWireRequest};
        use crate::daemon::operator_proof::{canonical_target_digest, SignedOperatorProof};
        use base64::{engine::general_purpose::STANDARD, Engine};
        use ed25519_dalek::{Signer, SigningKey};
        use nexus_store::repos::{scheduled_jobs::ScheduledJobs, Agents, CommandIntents, Threads, Topics};
        use serde_json::{json, Value};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir(root.join("electron")).unwrap();
        std::fs::write(root.join("electron/main.cjs"), b"").unwrap();
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = root.join("nexus.db").to_string_lossy().into_owned();
        let store = Arc::new(nexus_store::Store::open(&cfg.db_path).await.unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(root.to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();
        state.project = "configured".into();
        assert_eq!(live_command::operator_caller(&state, None).project, "configured");
        state.project.clear();
        let peer = PeerProvenance::UnixSocket { pid: Some(20), uid: Some(1000) };
        let probe = Desktop { root, case: "service", generation: AtomicU64::new(20) };
        let key = SigningKey::from_bytes(&[13; 32]);
        let attestation = state.operator_proofs.register_desktop(
            &STANDARD.encode(key.verifying_key().as_bytes()), (20, 20, None), nexus_common::now(),
        ).unwrap();
        let sign = |action: &str, target: &Value| {
            let mut proof = SignedOperatorProof {
                daemon_boot_id: attestation.daemon_boot_id.clone(),
                action: action.into(),
                target_digest: canonical_target_digest(target),
                nonce: uuid::Uuid::new_v4().to_string(),
                issued_at_ms: nexus_common::now(),
                attestation: attestation.clone(),
                sig: String::new(),
            };
            proof.sig = STANDARD.encode(key.sign(&proof.signing_bytes()).to_bytes());
            json!(proof)
        };
        let send = async |call: Value, project: Option<&str>| {
            let mut wire: DaemonIpcWireRequest = serde_json::from_value(json!({
                "version":1, "token":"endpoint", "requestId":"desktop",
                "call":call, "operatorProof":sign("daemon.ipc", &call),
            })).unwrap();
            if let Some(project) = project {
                let mut caller = super::super::anonymous_caller();
                caller.project = project.into();
                wire.request.caller = Some(caller);
            }
            let reply = tokio::time::timeout(std::time::Duration::from_secs(15),
                handle_request_inner(&state, "endpoint", wire.request, &peer, &probe,
                    None, None, wire.operator_proof.as_ref(), None)
            ).await.expect("desktop response");
            assert!(reply.error.is_none(), "{call}: {:?}", reply.error);
            reply.result.unwrap_or(Value::Null)
        };
        for (hint, expected) in [(None, "default"), (Some("   "), "default"), (Some("work"), "work")] {
            let who = send(json!({"mode":"query","method":"whoami","params":{}}), hint).await;
            assert_eq!(who["project"], expected);
            assert_eq!(who["sessionId"], "local-operator");
        }
        let worker = crate::daemon::command_worker::spawn(state.clone());
        for (name, hint) in [("existing", Some("default")), ("desktop", None)] {
            for (kind, params) in [
                ("thread.create", json!({"name":name,"members":[]})),
                ("admin.channel", json!({"op":"create","topic":name})),
                ("agent.create", json!({"name":name})),
            ] {
                let id = uuid::Uuid::new_v4().to_string();
                send(json!({"mode":"command","kind":kind,"params":params,"commandId":id}), hint).await;
                let row = CommandIntents::new(&store).get(&id).await.unwrap().unwrap();
                assert_eq!(row.project, "default");
                assert_eq!(row.caller_runtime_id.as_deref(), Some("local-operator"));
            }
            let mut target = json!({"callId":name,"method":"jobs.create","params":{
                "name":name,"target":"#general","delivery":"quiet","message":"check",
                "scheduleKind":"interval","intervalSecs":3600
            }});
            target["operatorProof"] = sign("live.command", &target);
            send(json!({"mode":"query","method":"live.command","params":target}), hint).await;
        }
        worker.abort();
        let jobs = ScheduledJobs::new(&store).list().await.unwrap();
        let topics = Topics::new(&store).list_all().await.unwrap();
        for name in ["existing", "desktop"] {
            assert!(Threads::new(&store).find_by_name("default", name).await.unwrap().is_some());
            assert_eq!(Agents::new(&store).find_by_name(name).await.unwrap().unwrap().project, "default");
            assert!(topics.iter().any(|topic| topic == name));
            assert!(jobs.iter().any(|job| job.name == name));
        }
    }

    #[test]
    fn space_joined_desktop_cmdline_validates_strictly_without_guessing() {
        struct LocalProbe {
            exe: PathBuf,
            cwd: PathBuf,
        }
        impl ProcessProvenanceProbe for LocalProbe {
            fn current_euid(&self) -> Option<u32> {
                Some(1000)
            }
            fn process_start_ticks(&self, _: u32) -> Option<u64> {
                Some(10)
            }
            fn process_exe(&self, _: u32) -> Option<PathBuf> {
                Some(self.exe.clone())
            }
            fn process_cwd(&self, _: u32) -> Option<PathBuf> {
                Some(self.cwd.clone())
            }
            fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
                Err(format!("unused {pid}"))
            }
        }
        let snap = |cmdline: Vec<String>| ProcessSnapshot {
            pid: 50,
            ppid: Some(1),
            comm: Some("electron".into()),
            cmdline,
            cgroup_text: Some("0::/".into()),
        };

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let dist = root.join("dist");
        let app_electron = root.join("electron");
        let spaced_dir = root.join("with space/electron");
        let symlink_dir = root.join("linked/electron");
        let packaged_dir = root.join("pkg");
        let packaged_app = packaged_dir.join("resources/app");
        std::fs::create_dir_all(&dist).unwrap();
        std::fs::create_dir_all(&app_electron).unwrap();
        std::fs::create_dir_all(&spaced_dir).unwrap();
        std::fs::create_dir_all(&symlink_dir).unwrap();
        std::fs::create_dir_all(packaged_app.join("electron")).unwrap();

        let electron_bin = dist.join("electron");
        std::fs::write(&electron_bin, b"bin").unwrap();
        let main_cjs = app_electron.join("main.cjs");
        std::fs::write(&main_cjs, b"main").unwrap();
        std::fs::write(spaced_dir.join("main.cjs"), b"main").unwrap();
        std::os::unix::fs::symlink(&main_cjs, symlink_dir.join("main.cjs")).unwrap();
        let packaged_bin = packaged_dir.join("egregore-lens");
        std::fs::write(&packaged_bin, b"bin").unwrap();
        std::fs::write(
            packaged_app.join("package.json"),
            br#"{"name":"egregore-lens-electron-prealpha","main":"electron/main.cjs"}"#,
        )
        .unwrap();
        std::fs::write(packaged_app.join("electron/main.cjs"), b"main").unwrap();

        let exe = electron_bin.canonicalize().unwrap();
        let probe = LocalProbe {
            exe: exe.clone(),
            cwd: root.to_owned(),
        };
        let exe_s = exe.to_string_lossy();
        let main_s = main_cjs.to_string_lossy();

        // NUL-delimited Electron launch remains accepted.
        assert!(desktop_entry(
            &snap(vec![
                exe_s.to_string(),
                "--no-first-run".into(),
                "--no-sandbox".into(),
                main_s.to_string(),
            ]),
            &probe,
        )
        .is_some());

        // Space-joined launcher line with exact canonical exe and relative argv[0].
        assert!(desktop_entry(
            &snap(vec![format!(
                "{exe_s} --no-first-run --no-sandbox --disable-gpu {main_s}"
            )]),
            &probe,
        )
        .is_some());
        assert!(desktop_entry(
            &snap(vec![
                "dist/electron --remote-debugging-port=9463 electron/main.cjs".into()
            ]),
            &probe,
        )
        .is_some());

        // Space-joined packaged binary validates from /proc/<pid>/exe directly.
        let pkg_exe = packaged_bin.canonicalize().unwrap();
        let pkg_probe = LocalProbe {
            exe: pkg_exe.clone(),
            cwd: root.to_owned(),
        };
        assert!(desktop_entry(
            &snap(vec![format!("{} --no-sandbox", pkg_exe.to_string_lossy())]),
            &pkg_probe,
        )
        .is_some());
        assert!(desktop_entry(
            &snap(vec![format!(
                "{} --type=renderer",
                pkg_exe.to_string_lossy()
            )]),
            &pkg_probe,
        )
        .is_none());

        // Forbidden flags refused in space-joined lines.
        for flag in [
            "-e",
            "-p",
            "-r",
            "-i",
            "--eval=1",
            "--print=1",
            "--require=x",
            "--import=x",
            "--inspect",
            "--inspect-brk=9229",
            "--type=renderer",
            "--loader=x",
        ] {
            assert!(
                desktop_entry(
                    &snap(vec![format!("{exe_s} {flag} {main_s}")]),
                    &probe,
                )
                .is_none(),
                "flag should be refused: {flag}"
            );
        }

        // Ambiguous, spoofed, missing, or symlinked entries refused.
        for line in [
            format!("{exe_s} --no-sandbox {}", spaced_dir.join("main.cjs").display()),
            format!("{exe_s} --no-sandbox {main_s} extra"),
            format!("{exe_s}  --no-sandbox {main_s}"),
            format!("{exe_s} --no-sandbox\t{main_s}"),
            format!("{exe_s} --no-sandbox\n{main_s}"),
            format!("{} --no-sandbox {main_s}", root.join("other/electron").display()),
            format!("electron --no-sandbox {main_s}"),
            format!("{exe_s}-evil --no-sandbox {main_s}"),
            format!("{exe_s} --no-sandbox"),
            format!("{exe_s} --no-sandbox {}", root.join("missing/electron/main.cjs").display()),
            format!("{exe_s} --no-sandbox {}", symlink_dir.join("main.cjs").display()),
        ] {
            assert!(
                desktop_entry(&snap(vec![line.clone()]), &probe).is_none(),
                "line should be refused: {line}"
            );
        }
    }
}
