use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use nexus::daemon::antigravity_native_forwarder::antigravity_native_paths_for_runtime;
use nexus::daemon::claude_native_forwarder::claude_native_paths_for_runtime;
use nexus::daemon::harness_launch::harness_launch_spec;
use nexus::daemon::pty_supervisor::default_nexus_state_dir;
use nexus::daemon::services::runtime_helpers::default_agent_cwd;
use nexus::daemon::terminal_socket::terminal_endpoint_manifest_dir;
use nexus_contracts::{HarnessId, SessionId};
use nexus_store::Store;

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-home-test-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct EnvRestore {
    entries: Vec<(&'static str, Option<std::ffi::OsString>)>,
}

impl EnvRestore {
    fn capture(keys: &[&'static str]) -> Self {
        Self {
            entries: keys.iter().map(|&k| (k, std::env::var_os(k))).collect(),
        }
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (k, v) in &self.entries {
            match v {
                Some(val) => std::env::set_var(k, val),
                None => std::env::remove_var(k),
            }
        }
    }
}

#[tokio::test]
async fn daemon_path_helpers_honor_nexus_home_and_leave_real_home_untouched() {
    let _guard = env_lock();
    let _restore = EnvRestore::capture(&["NEXUS_HOME", "HOME", "NEXUS_TERMINAL_MANIFEST_DIR"]);

    let fake_home = temp_dir("real-home");
    let nexus_home = temp_dir("isolated-nexus-home");
    std::env::set_var("HOME", &fake_home);
    std::env::set_var("NEXUS_HOME", &nexus_home);
    std::env::remove_var("NEXUS_TERMINAL_MANIFEST_DIR");

    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    let session = SessionId("s_home_test".into());

    // 1. harness_launch_spec (agent_root)
    let spec = harness_launch_spec(
        &HarnessId::new("agy").unwrap(),
        "a_123",
        &session.0,
        Some("/work/repo".into()),
        false,
    );
    assert_eq!(
        PathBuf::from(&spec.cwd),
        nexus_home
            .join("agents")
            .join("a_123")
            .join("sessions")
            .join(&session.0),
        "harness_launch_spec must place private session cwd under NEXUS_HOME"
    );

    // 2. terminal_endpoint_manifest_dir
    assert_eq!(
        terminal_endpoint_manifest_dir(),
        nexus_home.join("terminal-endpoints"),
        "terminal endpoint manifest dir must honor NEXUS_HOME"
    );

    // 3. claude_native_paths_for_runtime (default_nexus_state_dir)
    let claude_paths = claude_native_paths_for_runtime(&store, &session)
        .await
        .unwrap();
    assert!(
        claude_paths.bridge_dir.starts_with(&nexus_home),
        "claude bridge dir must honor NEXUS_HOME, got {}",
        claude_paths.bridge_dir.display()
    );

    // 4. antigravity_native_paths_for_runtime
    let agy_paths = antigravity_native_paths_for_runtime(&store, &session)
        .await
        .unwrap();
    assert!(
        agy_paths.bridge_dir.starts_with(&nexus_home),
        "antigravity bridge dir must honor NEXUS_HOME, got {}",
        agy_paths.bridge_dir.display()
    );

    // 5. default_agent_cwd (runtime_helpers)
    assert_eq!(
        PathBuf::from(default_agent_cwd("a_123")),
        nexus_home.join("agents").join("a_123"),
        "default_agent_cwd must honor NEXUS_HOME"
    );

    // 6. pty_supervisor::default_nexus_state_dir
    assert_eq!(
        default_nexus_state_dir(),
        nexus_home,
        "pty_supervisor::default_nexus_state_dir must honor NEXUS_HOME"
    );

    // Nothing created under real HOME/.nexus.
    assert!(
        !fake_home.join(".nexus").exists(),
        "isolated NEXUS_HOME helpers must not create anything under HOME/.nexus"
    );

    // When NEXUS_HOME is unset, every helper falls back identically to $HOME/.nexus.
    std::env::remove_var("NEXUS_HOME");
    let default_root = fake_home.join(".nexus");
    assert_eq!(
        PathBuf::from(default_agent_cwd("a_123")),
        default_root.join("agents").join("a_123")
    );
    assert_eq!(default_nexus_state_dir(), default_root);
    let unset_spec = harness_launch_spec(
        &HarnessId::new("agy").unwrap(),
        "a_123",
        &session.0,
        None,
        false,
    );
    assert_eq!(
        PathBuf::from(&unset_spec.cwd),
        default_root
            .join("agents")
            .join("a_123")
            .join("sessions")
            .join(&session.0)
    );
    assert_eq!(
        terminal_endpoint_manifest_dir(),
        default_root.join("terminal-endpoints")
    );
    assert!(claude_native_paths_for_runtime(&store, &session)
        .await
        .unwrap()
        .bridge_dir
        .starts_with(&default_root));
    assert!(antigravity_native_paths_for_runtime(&store, &session)
        .await
        .unwrap()
        .bridge_dir
        .starts_with(&default_root));

    let _ = std::fs::remove_dir_all(&fake_home);
    let _ = std::fs::remove_dir_all(&nexus_home);
}
