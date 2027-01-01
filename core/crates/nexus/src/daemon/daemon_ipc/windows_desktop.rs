//! Windows desktop enrollment and per-call eligibility. Process handles stay
//! open across the store lookup. A PID supplied by an IPC caller is never a peer.
use super::AppState;
use crate::daemon::{
    operator_proof::DesktopBinding,
    windows_desktop_peer::{PinnedImage, WindowsDesktopPeer as Peer},
};
use crate::operator_provenance::{
    classify_process_harness, PeerProvenance, ProcessProvenanceProbe,
};
use std::{os::windows::fs::MetadataExt, path::Path};
use windows_sys::Win32::{
    Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT,
    UI::WindowsAndMessaging::{GetShellWindow, GetWindowThreadProcessId},
};

fn shell_pid() -> Option<u32> {
    // SAFETY: GetShellWindow returns a borrowed HWND. The output lives through the call.
    let shell = unsafe { GetShellWindow() };
    if shell.is_null() {
        return None;
    }
    let mut pid = 0;
    // SAFETY: pid is writable and a stale window yields zero.
    let thread = unsafe { GetWindowThreadProcessId(shell, &mut pid) };
    (thread != 0 && pid != 0).then_some(pid)
}

fn regular(path: &Path, directory: bool) -> bool {
    path.symlink_metadata().is_ok_and(|meta| {
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
            && if directory {
                meta.is_dir()
            } else {
                meta.is_file()
            }
    })
}

fn local_app_data() -> Option<std::path::PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::UI::Shell::{SHGetFolderPathW, CSIDL_LOCAL_APPDATA};
    let mut path = [0u16; 260];
    // SAFETY: MAX_PATH buffer, current user, no directory creation or caller-supplied root.
    let status = unsafe {
        SHGetFolderPathW(
            std::ptr::null_mut(),
            CSIDL_LOCAL_APPDATA as i32,
            std::ptr::null_mut(),
            0,
            path.as_mut_ptr(),
        )
    };
    let end = path.iter().position(|&c| c == 0)?;
    (status == 0 && end > 0).then(|| std::ffi::OsString::from_wide(&path[..end]).into())
}

fn document(path: &Path) -> Option<serde_json::Value> {
    if !regular(path, false) {
        return None;
    }
    let data = crate::cli::plugin_registry::read_regular_file_bounded(path, 512 * 1024).ok()?;
    serde_json::from_slice(&data).ok()
}

fn same_release(daemon: &Path, bundle: &Path, expected: &str) -> Option<()> {
    use std::sync::Mutex;
    static VERIFIED: Mutex<Option<(PinnedImage, PinnedImage, String)>> = Mutex::new(None);
    let mut cached = VERIFIED.lock().ok()?;
    let mut running = PinnedImage::open(daemon)?;
    let mut packaged = PinnedImage::open(bundle)?;
    if cached
        .as_ref()
        .is_some_and(|(a, b, hash)| a.id == running.id && b.id == packaged.id && hash == expected)
    {
        return Some(());
    }
    if running.digest()? != expected || packaged.digest()? != expected {
        return None;
    }
    *cached = Some((running, packaged, expected.to_owned()));
    Some(())
}

fn service_matches(local: &Path, root: &Path, daemon: &Path, bundled: &Path) -> Option<()> {
    let programs = local.join("Programs");
    let installed = programs.join("Egregore Lens");
    if root != installed || !regular(&programs, true) {
        return None;
    }
    let manifest = document(&root.join("resources/nexus/nexus-bundle-manifest.json"))?;
    let version = env!("CARGO_PKG_VERSION");
    if manifest["nexusVersion"] != version {
        return None;
    }
    // Match the supervisor's version token, including the build suffix.
    let commit = match &manifest["sourceCommit"] {
        serde_json::Value::Null => "",
        value => value.as_str()?.trim(),
    };
    let commit = commit.get(..commit.len().min(12))?;
    if !commit.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let token = if commit.is_empty() {
        version.to_owned()
    } else {
        format!("{version}-{commit}")
    };
    let mut runtime = local.to_owned();
    for component in ["Egregore", "nexus", "runtime"] {
        runtime.push(component);
        if !regular(&runtime, true) {
            return None;
        }
    }
    let current = document(&runtime.join("current.json"))?;
    for component in ["versions", token.as_str(), "bin"] {
        runtime.push(component);
        if !regular(&runtime, true) {
            return None;
        }
    }
    let active = runtime.join("nexus.exe");
    if current["activeVersion"].as_str()? != token
        || Path::new(current["activeBinaryPath"].as_str()?) != active
        || daemon.canonicalize().ok()? != active.canonicalize().ok()?
        || !regular(&active, false)
    {
        return None;
    }
    same_release(daemon, bundled, manifest["binarySha256"].as_str()?)
}

// Only the unpacked production layout. An archive would take precedence over
// the files checked here. Do not accept alternate entry points or renderers.
fn packaged_main(local: &Path, daemon: &Path, image: &Path, argv: &[String]) -> Option<()> {
    if !image.is_absolute()
        || !image.file_name()?.eq_ignore_ascii_case("egregore-lens.exe")
        || argv.len() != 1
        || !regular(image, false)
    {
        return None;
    }
    let root = image.parent()?;
    let resources = root.join("resources");
    // Bind this desktop to the installed daemon. A second copy with a
    // lookalike manifest elsewhere on disk cannot enroll.
    let nexus = resources.join("nexus");
    let bin = nexus.join("bin");
    let bundled = bin.join("nexus.exe");
    if !regular(&nexus, true) || !regular(&bin, true) || !regular(&bundled, false) {
        return None;
    }
    let app = resources.join("app");
    let electron = app.join("electron");
    let manifest = app.join("package.json");
    if ![root, &resources, &app, &electron]
        .iter()
        .all(|p| regular(p, true))
        || !matches!(resources.join("app.asar").symlink_metadata(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        || !regular(&electron.join("main.cjs"), false)
        || !regular(&manifest, false)
    {
        return None;
    }
    if bundled.canonicalize().ok()? != daemon.canonicalize().ok()? {
        service_matches(local, root, daemon, &bundled)?;
    }
    let bytes =
        crate::cli::plugin_registry::read_regular_file_bounded(&manifest, 64 * 1024).ok()?;
    let package: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    (package["name"] == "egregore-lens-electron-prealpha" && package["main"] == "electron/main.cjs")
        .then_some(())
}

fn binding(chain: &[Peer]) -> Option<DesktopBinding> {
    let local = local_app_data()?;
    let daemon = std::env::current_exe().ok()?;
    let client = chain.first()?;
    if client.session_id() == 0 {
        return None;
    }
    let parent = if client
        .image()
        .file_name()?
        .eq_ignore_ascii_case("python.exe")
    {
        let main = chain.get(1)?;
        packaged_main(&local, &daemon, main.image(), main.argv())?;
        let python = main.image().parent()?.join("resources").join("python");
        if client.argv().get(1..)? != ["-m", "lens.electron_bridge"]
            || !regular(&python, true)
            || !regular(client.image(), false)
            || client.image() != python.join("python.exe")
        {
            return None;
        }
        Some((main.pid(), main.start_ticks()))
    } else {
        packaged_main(&local, &daemon, client.image(), client.argv())?;
        None
    };
    Some((client.pid(), client.start_ticks(), parent))
}

fn tray_binding(chain: &[Peer], home: &Path) -> Result<(), &'static str> {
    use std::sync::Mutex;
    static VERIFIED: Mutex<Option<(PinnedImage, PinnedImage)>> = Mutex::new(None);

    let tray = chain.last().ok_or("tray parent missing")?;
    let main = match chain {
        [main, _] => main,
        [bridge, main, _]
            if bridge
                .image()
                .file_name()
                .ok_or("tray bridge image unavailable")?
                .eq_ignore_ascii_case("python.exe") =>
        {
            main
        }
        _ => return Err("tray ancestry shape invalid"),
    };
    let daemon = std::env::current_exe().map_err(|_| "tray daemon path unavailable")?;
    let root = local_app_data()
        .ok_or("tray install root unavailable")?
        .join("Programs")
        .join("Egregore Lens");
    let active = daemon.with_file_name("nexus-tray.exe");
    let bundled = root.join("resources/nexus/bin/nexus-tray.exe");
    if main.image() != root.join("egregore-lens.exe") {
        return Err("tray desktop image mismatch");
    }
    if tray.image() != active {
        return Err("tray supervisor image mismatch");
    }
    if tray.argv().len() != 3 || tray.argv()[1] != "--nexus-home" {
        return Err("tray arguments invalid");
    }
    if Path::new(&tray.argv()[2]) != home {
        return Err("tray home mismatch");
    }
    // The ordinary binding already established the exact packaged main and
    // daemon. Require the sibling tray from that same active release.
    // Peer capture checks the current user and session. Holding the tray
    // through the final recheck also rules out a reused parent PID.
    let daemon_peer = Peer::capture(std::process::id())
        .map_err(|_| "tray daemon identity unavailable")?;
    if tray.session_id() == 0
        || daemon_peer.parent_pid() != tray.pid()
        || daemon_peer.start_ticks() <= tray.start_ticks()
    {
        return Err("tray daemon parent mismatch");
    }
    let mut running = PinnedImage::open(&active).ok_or("active tray unavailable")?;
    let mut packaged = PinnedImage::open(&bundled).ok_or("bundled tray unavailable")?;
    let mut cached = VERIFIED.lock().map_err(|_| "tray cache unavailable")?;
    if !cached
        .as_ref()
        .is_some_and(|(a, b)| a.id == running.id && b.id == packaged.id)
    {
        if running.digest().ok_or("active tray digest unavailable")?
            != packaged.digest().ok_or("bundled tray digest unavailable")?
        {
            return Err("tray digest mismatch");
        }
        *cached = Some((running, packaged));
    }
    Ok(())
}

fn capture_chain(mut pid: u32, shell: u32) -> Option<Vec<Peer>> {
    let mut chain: Vec<Peer> = Vec::new();
    // A tray is only a candidate boundary. verify_live requires tray_binding
    // for every chain that did not end at the interactive shell.
    while chain.len() < 64 && pid != 0 && !chain.iter().any(|p| p.pid() == pid) {
        let peer = Peer::capture(pid).ok()?;
        let name = peer.image().file_name()?.to_str()?;
        if peer.pid() != pid
            || peer.start_ticks() == 0
            || peer.argv().is_empty()
            || classify_process_harness(Some(name), peer.argv()).is_some()
            || chain.last().is_some_and(|child| {
                child.session_id() != peer.session_id() || peer.start_ticks() >= child.start_ticks()
            })
        {
            return None;
        }
        let tray = name.eq_ignore_ascii_case("nexus-tray.exe");
        let parent = peer.parent_pid();
        chain.push(peer);
        if pid == shell || tray {
            return Some(chain);
        }
        pid = parent;
    }
    None
}

pub(super) async fn verify(
    state: &AppState,
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<DesktopBinding, String> {
    let PeerProvenance::WindowsNamedPipe { pid: Some(pid) } = *provenance else {
        return Err("desktop pipe credentials required".into());
    };
    verify_live(state, pid, probe).await
}

// For bridge.connect the supervised Lens bridge also compares the attested
// generation's PID to its own named-pipe client before accepting the hello.
pub(super) async fn verify_live(
    state: &AppState,
    pid: u32,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<DesktopBinding, String> {
    let shell = shell_pid().ok_or("interactive desktop shell unavailable")?;
    let peers = capture_chain(pid, shell).ok_or("desktop ancestry unavailable")?;
    let home = std::path::PathBuf::from(state.nexus_home());
    let (peers, identity) = tokio::task::spawn_blocking(move || {
        let identity = binding(&peers)
            .ok_or("packaged desktop required")
            .and_then(|id| {
                if peers.last().ok_or("desktop ancestry unavailable")?.pid() != shell {
                    tray_binding(&peers, &home)?;
                }
                Ok(id)
            });
        (peers, identity)
    })
    .await
    .map_err(|_| "desktop package check unavailable")?;
    let identity = identity?;
    require_unmanaged(state, &peers, probe).await?;
    if shell_pid() != Some(shell) || peers.iter().rev().any(|p| p.recheck().is_err()) {
        return Err("desktop process changed".into());
    }
    Ok(identity)
}

// This veto never grants a binding. The interactive shell, package and
// generation checks stay mandatory in verify_live.
async fn require_unmanaged(
    state: &AppState,
    peers: &[Peer],
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), String> {
    let pid = peers.first().ok_or("desktop ancestry unavailable")?.pid();
    let active = nexus_store::repos::AgentRuntimes::new(&state.store)
        .list_active_runtime_pids()
        .await
        .map_err(|_| "runtime ownership unavailable")?;
    if active
        .iter()
        .any(|(_, p)| peers.iter().any(|peer| peer.pid() == *p))
        || state
            .plugin_manager
            .worker_pool()
            .plugin_of(peers.iter().map(Peer::pid))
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn desktop_requires_own_unpacked_main_and_paired_daemon() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path();
        let root = local.join("Programs/Egregore Lens");
        let resources = root.join("resources");
        let app = resources.join("app");
        let daemon = resources.join("nexus/bin/nexus.exe");
        let image = root.join("egregore-lens.exe");
        let argv = vec![image.to_str().unwrap().to_owned()];
        fs::create_dir_all(daemon.parent().unwrap()).unwrap();
        fs::create_dir_all(app.join("electron")).unwrap();
        fs::write(&image, []).unwrap();
        fs::write(&daemon, b"bundled daemon").unwrap();
        fs::write(
            app.join("package.json"),
            br#"{"name":"egregore-lens-electron-prealpha","main":"electron/main.cjs"}"#,
        )
        .unwrap();
        assert!(packaged_main(local, &daemon, &image, &argv).is_none());
        fs::write(app.join("electron/main.cjs"), []).unwrap();
        assert!(packaged_main(local, &daemon, &image, &argv).is_some());
        assert!(packaged_main(local, &std::env::current_exe().unwrap(), &image, &argv).is_none());
        let foreign = root.join("electron.exe");
        fs::copy(&image, &foreign).unwrap();
        assert!(
            packaged_main(local, &daemon, &foreign, &[foreign.display().to_string()]).is_none()
        );
        let package = app.join("package.json");
        let original = fs::read(&package).unwrap();
        for replacement in [
            r#"{"name":"foreign","main":"electron/main.cjs"}"#,
            r#"{"name":"egregore-lens-electron-prealpha","main":"other.cjs"}"#,
        ] {
            fs::write(&package, replacement).unwrap();
            assert!(packaged_main(local, &daemon, &image, &argv).is_none());
        }
        fs::write(&package, original).unwrap();
        // The tray runs the staged copy. The installed package remains
        // the source of the expected version, build suffix and digest.
        let runtime = local.join("Egregore/nexus/runtime");
        let version = env!("CARGO_PKG_VERSION");
        let commit = "abcdeffedcba012345";
        let token = format!("{}-{}", version, &commit[..12]);
        let service = runtime.join("versions").join(&token).join("bin/nexus.exe");
        let current = runtime.join("current.json");
        let bundle = resources.join("nexus/nexus-bundle-manifest.json");
        fs::create_dir_all(service.parent().unwrap()).unwrap();
        fs::copy(&daemon, &service).unwrap();
        let manifest = serde_json::json!({
            "nexusVersion": version, "sourceCommit": commit,
            "binarySha256": crate::cli::plugin_registry::sha256_file(&daemon).unwrap()
        });
        fs::write(&bundle, manifest.to_string()).unwrap();
        let activate = |name: &str, path: &Path| {
            let record = serde_json::json!({"activeVersion":name,"activeBinaryPath":path});
            fs::write(&current, record.to_string()).unwrap();
        };
        activate(&token, &service);
        assert!(packaged_main(local, &service, &image, &argv).is_some());
        let other = local.join("another-service.exe");
        fs::copy(&daemon, &other).unwrap();
        activate(&token, &other);
        assert!(packaged_main(local, &other, &image, &argv).is_none());
        activate("older", &service);
        assert!(packaged_main(local, &service, &image, &argv).is_none());
        activate(&token, &service);
        let copy = local.join("other-package");
        fs::create_dir_all(copy.join("resources/nexus/bin")).unwrap();
        fs::create_dir_all(copy.join("resources/app/electron")).unwrap();
        for file in [
            "egregore-lens.exe",
            "resources/nexus/bin/nexus.exe",
            "resources/nexus/nexus-bundle-manifest.json",
            "resources/app/package.json",
            "resources/app/electron/main.cjs",
        ] {
            fs::copy(root.join(file), copy.join(file)).unwrap();
        }
        let copied = copy.join("egregore-lens.exe");
        assert!(packaged_main(local, &service, &copied, &[copied.display().to_string()]).is_none());
        fs::rename(&service, service.with_extension("old")).unwrap();
        fs::write(&service, b"different build").unwrap();
        assert!(packaged_main(local, &service, &image, &argv).is_none());
        let renderer = [argv[0].clone(), "--type=renderer".into()];
        assert!(packaged_main(local, &daemon, &image, &renderer).is_none());
        fs::write(resources.join("app.asar"), []).unwrap();
        assert!(packaged_main(local, &daemon, &image, &argv).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn desktop_refuses_a_plugin_worker_and_an_agent_child() {
        use crate::operator_provenance::OsProcessProvenanceProbe;
        use std::{process::Stdio, sync::Arc};

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = dir.path().join("nexus.db").to_string_lossy().into_owned();
        let store = Arc::new(nexus_store::Store::open(&cfg.db_path).await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(dir.path().to_string_lossy().into_owned());
        let mut child = tokio::process::Command::new("cmd.exe")
            .args(["/D", "/Q"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let parent = std::process::id();
        let chain = capture_chain(child.id().unwrap(), parent).unwrap();
        assert_eq!(chain.len(), 2);
        let probe = OsProcessProvenanceProbe;
        require_unmanaged(&state, &chain, &probe).await.unwrap();
        let worker = state
            .plugin_manager
            .worker_pool()
            .track_worker(&child, "lens");
        assert!(require_unmanaged(&state, &chain, &probe).await.is_err());
        drop(worker);
        require_unmanaged(&state, &chain, &probe).await.unwrap();

        store
            .identity_conn()
            .execute_batch(&format!(
                "INSERT INTO agents (agent_id,project,name,tier,created_at)
             VALUES ('a_owner','default','owner','agent',1);
             INSERT INTO agent_runtimes (runtime_id,agent_id,harness,active,started_at,os_pid)
             VALUES ('s_owner','a_owner','other',1,1,{parent});"
            ))
            .await
            .unwrap();
        assert!(require_unmanaged(&state, &chain, &probe).await.is_err());
        drop(child.stdin.take());
        child.wait().await.unwrap();
    }
}
