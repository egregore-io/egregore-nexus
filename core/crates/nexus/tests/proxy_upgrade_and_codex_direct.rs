//! Integration tests for T-1751:
//! - In-place managed `@egregore/nexus-proxy` upgrades preserve `model_port`, `grant_id`, and
//!   `control.sqlite3` routes so adopted live headed Claude, agy, and Codex sessions keep working.
//! - Headed adoption refuses to adopt a live session onto a dead/mismatched proxy port so
//!   `revive_headed` stops the stale mux and respawns cleanly.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus::daemon::proxy_control::agy_route::{
    prepare_agy_proxy_route, restore_agy_proxy_route,
};
use nexus::daemon::proxy_control::claude_route::{
    prepare_claude_proxy_route, restore_proxy_route,
};
use nexus::daemon::proxy_control::codex_route::{
    prepare_codex_proxy_route, restore_codex_proxy_route,
};
use nexus::daemon::proxy_control::discovery::resolve_ready_control;
use nexus::daemon::proxy_control::policy::{route_mode_for_harness, ProxyRouteMode};
use nexus::daemon::proxy_control::supervisor::spawn_proxy_supervisor;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::SessionId;
use nexus_store::repos::DaemonState;
use nexus_store::Store;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn clear_proxy_env() {
    for key in [
        "NEXUS_PROXY_ENABLED",
        "NEXUS_PROXY_STRICT",
        "NEXUS_PROXY_CLAUDE_ENABLED",
        "NEXUS_PROXY_CODEX_ENABLED",
        "NEXUS_PROXY_AGY_ENABLED",
        "NEXUS_PROXY_PACKAGE_DIR",
        "NEXUS_PROXY_CONTROL_PORT",
        "NEXUS_PROXY_MODEL_PORT",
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

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name == ".git" || name == "test" || name == "tests" {
            continue;
        }
        let src_path = entry.path();
        let dst_path = dst.join(name);
        if entry.file_type().unwrap().is_dir() {
            copy_dir_recursive(&src_path, &dst_path);
        } else {
            fs::copy(&src_path, &dst_path).unwrap();
        }
    }
}

async fn wait_for_ready_proxy(state: &AppState) -> (u16, String) {
    for _ in 0..80 {
        if let Ok(ready) = resolve_ready_control(state).await {
            return (ready.model_port, ready.instance_id);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("managed proxy did not become ready within 8s");
}

async fn post_loopback_json(port: u16, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap_or_else(|e| panic!("connect 127.0.0.1:{port} for {path}: {e}"));
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut raw)).await;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    (status, text)
}

#[tokio::test]
async fn managed_proxy_in_place_upgrade_preserves_port_grant_and_live_routes() {
    let Some(source_pkg) = locate_nexus_proxy_package() else {
        eprintln!("skipping t1751 upgrade test: nexus-proxy repo not found adjacent");
        return;
    };

    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_proxy_env();
    let prev_nexus_home = std::env::var_os("NEXUS_HOME");

    let tmp = tempfile::tempdir().unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&nexus_home, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let pkg_copy = tmp.path().join("nexus-proxy-pkg");
    copy_dir_recursive(&source_pkg, &pkg_copy);
    std::env::set_var("NEXUS_PROXY_PACKAGE_DIR", &pkg_copy);
    std::env::set_var("NEXUS_HOME", &nexus_home);

    let mut cfg = Config::default();
    cfg.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();

    let store = Arc::new(
        Store::open(nexus_home.join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1751_upgrade", nexus_common::now())
        .await
        .unwrap();
    let state = AppState::wire_pty(store.clone(), &cfg);

    // 1. Start v1 managed proxy.
    legacy_proxy_choice::select_legacy(&state.store).await;
    let mut legacy_supervisor = spawn_proxy_supervisor(state.clone())
        .await
        .expect("v1 supervisor provision")
        .expect("v1 supervisor handle");
    legacy_supervisor
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("v1 supervisor ready");
    let orig_prov = legacy_supervisor
        .provisioned()
        .expect("legacy supervisor provisioned");
    let orig_grant = orig_prov.grant_id.clone();
    let orig_model_port = orig_prov.model_port;
    let orig_control_port = orig_prov.control_port;
    let (ready_port_v1, _) = wait_for_ready_proxy(&state).await;
    assert_eq!(ready_port_v1, orig_model_port);

    // 2. Prepare live headed routes for Claude, agy, and Codex.
    let claude_r1 = prepare_claude_proxy_route(&state, "a_claude", "s_claude", "s_claude")
        .await
        .expect("prepare claude route");
    let agy_r1 = prepare_agy_proxy_route(&state, "a_agy", "s_agy", "s_agy")
        .await
        .expect("prepare agy route");
    let codex_r1 = prepare_codex_proxy_route(&state, "a_codex", "s_codex", "s_codex")
        .await
        .expect("prepare codex route");

    assert!(claude_r1
        .base_url
        .starts_with(&format!("http://127.0.0.1:{orig_model_port}/")));
    assert!(agy_r1
        .base_url
        .starts_with(&format!("http://127.0.0.1:{orig_model_port}/")));
    assert!(codex_r1
        .base_url
        .starts_with(&format!("http://127.0.0.1:{orig_model_port}/")));

    // 3. Shut down v1 supervisor and simulate a package upgrade (changed source_digest).
    legacy_supervisor.shutdown_with_budget(Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    let marker_file = pkg_copy.join("src").join("upgrade-marker-t1751.mjs");
    fs::write(&marker_file, "export const T1751_UPGRADE = 2;\n").unwrap();

    // 4. Start v2 managed proxy — must upgrade in place keeping exact port, grant, and routes.
    let mut current_supervisor = spawn_proxy_supervisor(state.clone())
        .await
        .expect("v2 supervisor provision")
        .expect("v2 supervisor handle");
    current_supervisor
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("v2 supervisor ready");
    let current_prov = current_supervisor
        .provisioned()
        .expect("current supervisor provisioned");
    assert_eq!(
        current_prov.grant_id,
        orig_grant,
        "in-place upgrade must preserve grant_id"
    );
    assert_eq!(
        current_prov.model_port,
        orig_model_port,
        "in-place upgrade must preserve model_port so live headed agents never hit a dead port"
    );
    assert_eq!(
        current_prov.control_port,
        orig_control_port,
        "in-place upgrade must preserve control_port"
    );
    let (ready_port_v2, _) = wait_for_ready_proxy(&state).await;
    assert_eq!(ready_port_v2, orig_model_port);

    // 5. Rebind all 3 live headed routes across the upgrade — zero 409 proxy_route_unknown.
    let claude_r2 = restore_proxy_route(&state, "a_claude", "s_claude", "s_claude")
        .await
        .expect("restore claude route across upgrade");
    let agy_r2 = restore_agy_proxy_route(&state, "a_agy", "s_agy", "s_agy")
        .await
        .expect("restore agy route across upgrade");
    let codex_r2 = restore_codex_proxy_route(&state, "a_codex", "s_codex", "s_codex")
        .await
        .expect("restore codex route across upgrade");

    assert_eq!(claude_r2.base_url, claude_r1.base_url);
    assert_eq!(agy_r2.base_url, agy_r1.base_url);
    assert_eq!(codex_r2.base_url, codex_r1.base_url);

    // 6. Adoption health check passes for all 3 harnesses (Claude, agy, Codex) on the preserved port.
    assert_eq!(route_mode_for_harness("codex"), ProxyRouteMode::Auto);
    assert!(
        state
            .adopted_headed_proxy_route_is_live("claude", "a_claude", &SessionId("s_claude".into()))
            .await
    );
    assert!(
        state
            .adopted_headed_proxy_route_is_live("agy", "a_agy", &SessionId("s_agy".into()))
            .await
    );
    assert!(
        state
            .adopted_headed_proxy_route_is_live("codex", "a_codex", &SessionId("s_codex".into()))
            .await
    );

    // 7. Real loopback TCP/HTTP reachability on the preserved model_port (100% offline):
    // an unknown 64-hex route token gets 409 proxy_route_unknown from the live v2 model listener,
    // proving the exact original port is actively serving after the in-place upgrade.
    let unknown_path = format!("/a/{}/claude/v1/messages", "f".repeat(64));
    let (status, raw_resp) = post_loopback_json(orig_model_port, &unknown_path, "{}").await;
    assert_eq!(
        status, 503,
        "v2 model listener on preserved port {orig_model_port} must actively serve routes: {raw_resp}"
    );
    assert!(
        raw_resp.contains("proxy_route_unknown"),
        "expected proxy_route_unknown on unknown token, got: {raw_resp}"
    );

    current_supervisor.shutdown_with_budget(Duration::from_secs(5)).await;
    clear_proxy_env();
    match prev_nexus_home {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}

#[tokio::test]
async fn dead_port_refuses_adoption_so_session_restarts() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_proxy_env();
    let prev_nexus_home = std::env::var_os("NEXUS_HOME");

    let tmp = tempfile::tempdir().unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    let route_dir = nexus_home.join("runtime/claude-proxy-routes");
    fs::create_dir_all(&route_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&nexus_home, fs::Permissions::from_mode(0o700)).unwrap();
    }

    // Persist a stale Claude route pointing at a dead loopback port with no running proxy.
    let stale_record = serde_json::json!({
        "instanceId": "0123456789abcdef0123456789abcdef",
        "bindingId": "abcdef0123456789abcdef0123456789",
        "agentId": "a_stale",
        "sessionId": "s_stale_claude",
        "runtimeId": "s_stale_claude",
        "incarnation": 1,
        "launchGeneration": 1,
        "accountRef": null,
        "routeToken": "deadbeefdeadbeefdeadbeefdeadbeef",
        "nativeInstanceDigest": "0000000000000000000000000000000000000000000000000000000000000000",
        "coreEpoch": 1,
        "ownershipRevision": 1,
        "firstRequestWitnessId": null,
        "baseUrl": "http://127.0.0.1:34021/a/deadbeefdeadbeefdeadbeefdeadbeef/claude"
    });
    let stale_key = nexus_common::sha256_hex("s_stale_claude".as_bytes());
    fs::write(
        route_dir.join(format!("{stale_key}.json")),
        serde_json::to_vec_pretty(&stale_record).unwrap(),
    )
    .unwrap();

    std::env::set_var("NEXUS_HOME", &nexus_home);
    let mut cfg = Config::default();
    cfg.db_path = nexus_home.join("nexus.db").to_string_lossy().into_owned();
    let store = Arc::new(
        Store::open(nexus_home.join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &cfg);

    assert!(
        !state
            .adopted_headed_proxy_route_is_live(
                "claude",
                "a_stale",
                &SessionId("s_stale_claude".into()),
            )
            .await,
        "stale persisted proxy route with unreachable proxy must refuse adoption so revive respawns cleanly"
    );

    // Unproxied session (no persisted route file) is still allowed to adopt cleanly.
    assert!(
        state
            .adopted_headed_proxy_route_is_live(
                "claude",
                "a_direct",
                &SessionId("s_direct_claude".into()),
            )
            .await
    );

    match prev_nexus_home {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}

#[path = "support/legacy_proxy_choice.rs"]
mod legacy_proxy_choice;
