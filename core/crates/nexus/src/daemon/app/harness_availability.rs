//! Read-only host harness availability probe (`harness.availability`).
//!
//! Answers which built-in harnesses are installed and launchable on this host without
//! spawning any harness subprocess, reading any vendor credential file, or exposing local
//! filesystem paths to callers.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use nexus_contracts::ContractError;
use nexus_harness_core::{
    harness_bin_env_vars, resolve_harness_executable_in_context_with_roots, HostUserRoots,
};
use serde::{Deserialize, Serialize};

use crate::daemon::AppState;

/// Canonical launch-order list of built-in harnesses reported by `harness.availability`.
pub const BUILTIN_HARNESS_KINDS: [&str; 5] = ["claude", "codex", "agy", "opencode", "hermes"];

/// Short cache TTL so opening a new chat stays cheap without masking newly installed CLIs.
const AVAILABILITY_CACHE_TTL_MS: i64 = 5_000;

/// Sign-in knowledge derived strictly from non-secret Nexus metadata (never guessed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessSignedInState {
    SignedIn,
    SignedOut,
    Unknown,
}

/// Whether a harness can be launched in headed or headless mode on this host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessLaunchability {
    pub headed: bool,
    pub headless: bool,
}

/// Single harness availability entry (identical shape on Linux, macOS, and Windows).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessAvailabilityEntry {
    pub kind: String,
    pub installed: bool,
    pub version: Option<String>,
    pub launchable: HarnessLaunchability,
    pub signed_in_state: HarnessSignedInState,
}

/// Response payload for daemon IPC `"harness.availability"` and `GET /api/v1/harnesses/availability`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessAvailabilityResponse {
    pub checked_at_ms: i64,
    pub harnesses: Vec<HarnessAvailabilityEntry>,
}

#[derive(Debug, Clone)]
struct CachedAvailability {
    response: HarnessAvailabilityResponse,
    expires_at_ms: i64,
}

fn availability_cache() -> &'static Mutex<HashMap<String, CachedAvailability>> {
    static CACHE: OnceLock<Mutex<HashMap<String, CachedAvailability>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Drop cached availability entries immediately after a harness install or sign-in completes
/// so the next `harness.availability` read reflects the new state without waiting for the TTL.
pub(crate) fn invalidate_harness_availability_cache() {
    let mut cache = availability_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cache.clear();
}

fn normalize_harness_kind(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "claude" | "claude-code" => Some("claude"),
        "codex" => Some("codex"),
        "agy" | "antigravity" => Some("agy"),
        "opencode" => Some("opencode"),
        "hermes" => Some("hermes"),
        _ => None,
    }
}

fn dir_mtime_marker(dir: &Path) -> String {
    match std::fs::metadata(dir).and_then(|m| m.modified()) {
        Ok(ts) => ts
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos().to_string())
            .unwrap_or_else(|_| "0".into()),
        Err(_) => "missing".into(),
    }
}

fn cache_fingerprint(nexus_home: &Path) -> String {
    let mut parts = vec![
        nexus_home.to_string_lossy().into_owned(),
        std::env::var("PATH").unwrap_or_default(),
        std::env::var("NEXUS_CLAUDE_ACP_CMD").unwrap_or_default(),
        std::env::var("NEXUS_CLAUDE_ACP_PACKAGE").unwrap_or_default(),
    ];
    for kind in BUILTIN_HARNESS_KINDS {
        for key in harness_bin_env_vars(kind) {
            parts.push(format!("{key}={}", std::env::var(key).unwrap_or_default()));
        }
        for dir in nexus_harness_core::standard_user_harness_bin_dirs(kind, &[]) {
            parts.push(format!("dir:{}={}", dir.display(), dir_mtime_marker(&dir)));
        }
    }
    parts.join("\0")
}

/// Collect the set of harness kinds for which Nexus already has non-secret SQLite proof of an
/// active signed-in account or observed runtime login handle. Never reads vendor credential files
/// and never invokes a harness subprocess.
async fn collect_known_signed_in_harnesses(state: &AppState) -> HashSet<&'static str> {
    let mut signed_in = HashSet::new();

    // 1. Active managed accounts in plugin `accounts_items` table (if installed/migrated).
    // In production split-authority mode, plugin tables live in the persistent identity DB
    // (`nexus.db`, accessed via `identity_conn()`), not the boot-scoped transport DB (`conn`).
    if let Ok(mut rows) = state
        .store
        .identity_conn()
        .query(
            "SELECT DISTINCT harness FROM accounts_items WHERE harness IS NOT NULL",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(raw) = row.get::<String>(0) {
                if let Some(kind) = normalize_harness_kind(&raw) {
                    signed_in.insert(kind);
                }
            }
        }
    }

    // 2. Active core `account_bindings` rows (non-secret metadata).
    if let Ok(mut rows) = state
        .store
        .identity_conn()
        .query(
            "SELECT DISTINCT harness FROM account_bindings WHERE status = 'active' AND harness IS NOT NULL",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(raw) = row.get::<String>(0) {
                if let Some(kind) = normalize_harness_kind(&raw) {
                    signed_in.insert(kind);
                }
            }
        }
    }

    // 3. Active runtimes with a non-empty observed `account_login_handle`.
    if let Ok(mut rows) = state
        .store
        .identity_conn()
        .query(
            "SELECT DISTINCT harness FROM agent_runtimes WHERE active = 1 AND stopped_at IS NULL AND account_login_handle IS NOT NULL AND TRIM(account_login_handle) != ''",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(raw) = row.get::<String>(0) {
                if let Some(kind) = normalize_harness_kind(&raw) {
                    signed_in.insert(kind);
                }
            }
        }
    }

    signed_in
}

/// Resolve a built-in harness executable using the exact same resolver functions as launch.
pub(crate) fn resolve_builtin_harness_executable_with_roots(
    kind: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
) -> Result<std::path::PathBuf, String> {
    match kind {
        "codex" => nexus_harness_codex::resolve_codex_executable_in_context_with_roots(
            "codex", cwd, env, host_roots,
        )
        .map(std::path::PathBuf::from),
        _ => resolve_harness_executable_in_context_with_roots(kind, cwd, env, host_roots),
    }
}

pub(crate) fn daemon_launch_base_env() -> Vec<(String, String)> {
    let nexus_bin = std::env::current_exe()
        .ok()
        .and_then(|p| p.to_str().map(String::from))
        .unwrap_or_else(|| "nexus".to_string());
    crate::daemon::pty_supervisor::with_nexus_cli_path(Vec::new(), &nexus_bin)
}

fn probe_harness_installed_with_roots(
    kind: &str,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
) -> bool {
    resolve_builtin_harness_executable_with_roots(kind, None, env, host_roots).is_ok()
}

fn probe_harness_headed_launchable_for(kind: &str, installed: bool, is_windows: bool) -> bool {
    if !installed {
        return false;
    }
    if is_windows && matches!(kind, "claude" | "agy") {
        // Headed Claude and Antigravity rely on Unix shell hooks not yet ported to Windows.
        return false;
    }
    true
}

fn probe_harness_headed_launchable_with_roots(
    kind: &str,
    installed: bool,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
    is_windows: bool,
) -> bool {
    if !probe_harness_headed_launchable_for(kind, installed, is_windows) {
        return false;
    }
    if kind == "opencode" {
        if let Ok(bin) = resolve_builtin_harness_executable_with_roots(kind, None, env, host_roots)
        {
            if nexus_harness_opencode::opencode_requires_headless_mode(&bin) {
                return false;
            }
        }
    }
    true
}

fn probe_harness_headless_launchable(
    kind: &str,
    installed: bool,
    env: &[(String, String)],
) -> bool {
    if !installed {
        return false;
    }
    match kind {
        "claude" => nexus_harness_claude::claude_command_in_context(None, env).is_ok(),
        "codex" | "agy" | "opencode" | "hermes" => true,
        _ => false,
    }
}

/// Compute host harness availability using the provided launch environment context (`env`).
pub async fn compute_harness_availability_with_env(
    state: &AppState,
    env: &[(String, String)],
    now_ms: i64,
) -> HarnessAvailabilityResponse {
    compute_harness_availability_with_env_and_roots(
        state,
        env,
        &HostUserRoots::from_process_env(),
        now_ms,
    )
    .await
}

/// Same as [`compute_harness_availability_with_env`] with explicit [`HostUserRoots`] for test
/// isolation.
pub async fn compute_harness_availability_with_env_and_roots(
    state: &AppState,
    env: &[(String, String)],
    host_roots: &HostUserRoots,
    now_ms: i64,
) -> HarnessAvailabilityResponse {
    let known_signed_in = collect_known_signed_in_harnesses(state).await;
    let harnesses = BUILTIN_HARNESS_KINDS
        .iter()
        .map(|&kind| {
            let installed = probe_harness_installed_with_roots(kind, env, host_roots);
            let headed = probe_harness_headed_launchable_with_roots(
                kind,
                installed,
                env,
                host_roots,
                cfg!(windows),
            );
            let headless = probe_harness_headless_launchable(kind, installed, env);
            let signed_in_state = if installed && known_signed_in.contains(kind) {
                HarnessSignedInState::SignedIn
            } else {
                HarnessSignedInState::Unknown
            };
            HarnessAvailabilityEntry {
                kind: kind.to_string(),
                installed,
                version: None,
                launchable: HarnessLaunchability { headed, headless },
                signed_in_state,
            }
        })
        .collect();
    HarnessAvailabilityResponse {
        checked_at_ms: now_ms,
        harnesses,
    }
}

impl AppState {
    /// Return cached (5 s TTL) read-only availability for all built-in harnesses on this host.
    pub async fn harness_availability(&self) -> Result<HarnessAvailabilityResponse, ContractError> {
        let now_ms = nexus_common::now();
        let key = cache_fingerprint(self.nexus_home_path());
        {
            let cache = availability_cache()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = cache.get(&key) {
                if now_ms < entry.expires_at_ms {
                    return Ok(entry.response.clone());
                }
            }
        }

        let launch_env = daemon_launch_base_env();
        let response = compute_harness_availability_with_env(self, &launch_env, now_ms).await;
        {
            let mut cache = availability_cache()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if cache.len() > 32 {
                cache.retain(|_, v| v.expires_at_ms > now_ms);
            }
            cache.insert(
                key,
                CachedAvailability {
                    response: response.clone(),
                    expires_at_ms: now_ms.saturating_add(AVAILABILITY_CACHE_TTL_MS),
                },
            );
        }
        if let Some(opencode_entry) = response.harnesses.iter().find(|h| h.kind == "opencode") {
            super::harness_models::prewarm_opencode_models_if_cold(
                self.nexus_home_path(),
                opencode_entry,
                launch_env,
            );
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::Arc;

    fn make_executable(dir: &Path, name: &str) {
        let path = dir.join(name);
        fs::write(&path, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    fn clear_harness_override_env() -> crate::cli::ambient::TestEnvGuard {
        crate::cli::ambient::TestEnvGuard::cleared(&[
            "NEXUS_CLAUDE_BIN",
            "CLAUDE_CODE_EXECUTABLE",
            "NEXUS_CODEX_BIN",
            "CODEX_PATH",
            "NEXUS_OPENCODE_BIN",
            "NEXUS_AGY_BIN",
            "NEXUS_ANTIGRAVITY_BIN",
            "NEXUS_HERMES_BIN",
            "NEXUS_CLAUDE_ACP_CMD",
            "NEXUS_CLAUDE_ACP_PACKAGE",
        ])
    }

    async fn test_state() -> (tempfile::TempDir, AppState) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(
            nexus_store::Store::open(db_path.to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire(store, &cfg);
        (dir, state)
    }

    #[tokio::test]
    async fn empty_path_reports_all_five_harnesses_uninstalled_and_unknown_without_leaking_paths() {
        let _env = clear_harness_override_env();
        let (_dir, state) = test_state().await;
        let env = vec![("PATH".to_string(), String::new())];
        let resp = compute_harness_availability_with_env(&state, &env, 1_700_000_000_000).await;
        assert_eq!(resp.checked_at_ms, 1_700_000_000_000);
        let kinds: Vec<&str> = resp.harnesses.iter().map(|h| h.kind.as_str()).collect();
        assert_eq!(kinds, vec!["claude", "codex", "agy", "opencode", "hermes"]);
        for h in &resp.harnesses {
            assert!(!h.installed, "{} should not be installed", h.kind);
            assert_eq!(h.version, None);
            assert!(!h.launchable.headed);
            assert!(!h.launchable.headless);
            assert_eq!(h.signed_in_state, HarnessSignedInState::Unknown);
        }
    }

    #[tokio::test]
    async fn installed_binaries_launchability_signed_in_metadata_and_no_path_leak() {
        let _env = clear_harness_override_env();
        let (dir, state) = test_state().await;
        let fake_bin = dir.path().join("secret-local-bin-dir");
        fs::create_dir_all(&fake_bin).unwrap();
        let exe_suffix = if cfg!(windows) { ".exe" } else { "" };
        make_executable(&fake_bin, &format!("claude{exe_suffix}"));
        make_executable(&fake_bin, &format!("codex{exe_suffix}"));
        make_executable(&fake_bin, &format!("agy{exe_suffix}"));

        // Seed non-secret managed account for claude and active runtime login handle for agy.
        state
            .store
            .conn
            .execute(
                "CREATE TABLE IF NOT EXISTS accounts_items (account_id TEXT PRIMARY KEY, harness TEXT NOT NULL)",
                (),
            )
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "INSERT INTO accounts_items (account_id, harness) VALUES ('acc_1', 'claude')",
                (),
            )
            .await
            .unwrap();
        nexus_store::repos::Agents::new(&state.store)
            .create(nexus_store::repos::NewAgent {
                agent_id: "agt_agy_avail".into(),
                project: "default".into(),
                name: Some("agy-avail".into()),
                default_harness: Some("antigravity".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        nexus_store::repos::AgentRuntimes::new(&state.store)
            .create(nexus_store::repos::NewAgentRuntime {
                runtime_id: "s_agy_avail".into(),
                agent_id: "agt_agy_avail".into(),
                harness: "antigravity".into(),
                cwd: None,
                transport: Some("acp".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        nexus_store::repos::AgentRuntimes::new(&state.store)
            .set_account_login_handle("s_agy_avail", Some("user@example.test"))
            .await
            .unwrap();

        let env_without_acp = vec![("PATH".to_string(), fake_bin.to_string_lossy().into_owned())];
        let resp = compute_harness_availability_with_env_and_roots(
            &state,
            &env_without_acp,
            &HostUserRoots::empty(),
            1_700_000_001_000,
        )
        .await;

        let by_kind: HashMap<&str, &HarnessAvailabilityEntry> = resp
            .harnesses
            .iter()
            .map(|h| (h.kind.as_str(), h))
            .collect();

        // claude installed, headed=!cfg!(windows), signed_in from accounts_items
        assert!(by_kind["claude"].installed);
        assert_eq!(by_kind["claude"].launchable.headed, !cfg!(windows));
        assert_eq!(
            by_kind["claude"].signed_in_state,
            HarnessSignedInState::SignedIn
        );

        // codex installed, headed=true, headless=true, signed_in_state=unknown (never guesses signed_out)
        assert!(by_kind["codex"].installed);
        assert!(by_kind["codex"].launchable.headed);
        assert!(by_kind["codex"].launchable.headless);
        assert_eq!(
            by_kind["codex"].signed_in_state,
            HarnessSignedInState::Unknown
        );

        // agy installed, signed_in via active runtime login handle ("antigravity" normalized to "agy")
        assert!(by_kind["agy"].installed);
        assert_eq!(by_kind["agy"].launchable.headed, !cfg!(windows));
        assert!(by_kind["agy"].launchable.headless);
        assert_eq!(
            by_kind["agy"].signed_in_state,
            HarnessSignedInState::SignedIn
        );

        // opencode & hermes not installed
        assert!(!by_kind["opencode"].installed);
        assert!(!by_kind["hermes"].installed);

        // Wire JSON must NEVER expose local filesystem paths or email handles
        let json_str = serde_json::to_string(&resp).unwrap();
        assert!(!json_str.contains("secret-local-bin-dir"));
        assert!(!json_str.contains("user@example.test"));
        assert!(json_str.contains("\"signedInState\":\"signed_in\""));
        assert!(json_str.contains("\"signedInState\":\"unknown\""));

        // Adding claude-agent-acp on PATH makes claude headless=true
        make_executable(&fake_bin, &format!("claude-agent-acp{exe_suffix}"));
        let resp_with_acp = compute_harness_availability_with_env_and_roots(
            &state,
            &env_without_acp,
            &HostUserRoots::empty(),
            1_700_000_002_000,
        )
        .await;
        let claude_acp = resp_with_acp
            .harnesses
            .iter()
            .find(|h| h.kind == "claude")
            .unwrap();
        assert!(claude_acp.launchable.headless);
    }

    #[tokio::test]
    async fn harness_availability_caches_response_within_ttl() {
        let _env = clear_harness_override_env();
        let (_dir, state) = test_state().await;
        let first = state.harness_availability().await.unwrap();
        let second = state.harness_availability().await.unwrap();
        assert_eq!(first.checked_at_ms, second.checked_at_ms);
        assert_eq!(first.harnesses, second.harnesses);
    }

    #[tokio::test]
    async fn split_authority_reads_accounts_items_from_persistent_identity_db() {
        let _env = clear_harness_override_env();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let store = Arc::new(
            nexus_store::DaemonStore::open(&cfg.daemon_store_path())
                .await
                .unwrap()
                .compatibility_store(),
        );
        let state = AppState::wire(store, &cfg);

        // Seed `accounts_items` strictly in the persistent identity DB (matching PluginDbEngine).
        state
            .store
            .identity_conn()
            .execute(
                "CREATE TABLE IF NOT EXISTS accounts_items (account_id TEXT PRIMARY KEY, harness TEXT NOT NULL)",
                (),
            )
            .await
            .unwrap();
        state
            .store
            .identity_conn()
            .execute(
                "INSERT INTO accounts_items (account_id, harness) VALUES ('acc_split_1', 'claude')",
                (),
            )
            .await
            .unwrap();
        // Verify transport DB (`store.conn`) is separate and does not hold `accounts_items`.
        assert!(
            state
                .store
                .conn
                .query("SELECT harness FROM accounts_items", ())
                .await
                .is_err(),
            "transport DB must not contain persistent plugin accounts_items table"
        );

        let fake_bin = dir.path().join("bin");
        fs::create_dir_all(&fake_bin).unwrap();
        let exe_suffix = if cfg!(windows) { ".exe" } else { "" };
        make_executable(&fake_bin, &format!("claude{exe_suffix}"));
        make_executable(&fake_bin, &format!("codex{exe_suffix}"));

        let env = vec![("PATH".to_string(), fake_bin.to_string_lossy().into_owned())];
        let resp = compute_harness_availability_with_env_and_roots(
            &state,
            &env,
            &HostUserRoots::empty(),
            1_700_000_003_000,
        )
        .await;
        let by_kind: HashMap<&str, &HarnessAvailabilityEntry> = resp
            .harnesses
            .iter()
            .map(|h| (h.kind.as_str(), h))
            .collect();
        assert_eq!(
            by_kind["claude"].signed_in_state,
            HarnessSignedInState::SignedIn
        );
        assert_eq!(
            by_kind["codex"].signed_in_state,
            HarnessSignedInState::Unknown
        );
    }

    #[test]
    fn windows_reports_headed_false_for_claude_and_agy_until_hooks_exist() {
        assert!(!probe_harness_headed_launchable_for("claude", true, true));
        assert!(!probe_harness_headed_launchable_for("agy", true, true));
        assert!(probe_harness_headed_launchable_for("codex", true, true));
        assert!(probe_harness_headed_launchable_for("opencode", true, true));
        assert!(probe_harness_headed_launchable_for("claude", true, false));
        assert!(probe_harness_headed_launchable_for("agy", true, false));
        assert!(!probe_harness_headed_launchable_for("codex", false, false));
    }

    #[cfg(unix)]
    #[test]
    fn newer_opencode_reports_headed_false_and_headless_true() {
        use std::os::unix::fs::PermissionsExt;
        let _env = clear_harness_override_env();
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let oc = bin_dir.join("opencode");
        // Version discovery reads the adjacent marker without running the program.
        std::fs::write(&oc, "#!/bin/sh\nexit 1\n").unwrap();
        let marker = oc.with_extension("version");
        std::fs::write(&marker, "2.6.7").unwrap();
        let mut perms = std::fs::metadata(&oc).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&oc, perms).unwrap();
        let env = vec![("PATH".to_string(), bin_dir.to_string_lossy().into_owned())];
        let roots = HostUserRoots {
            home: Some(dir.path().to_path_buf()),
            ..HostUserRoots::default()
        };
        assert!(!probe_harness_headed_launchable_with_roots(
            "opencode", true, &env, &roots, false
        ));
        assert!(!probe_harness_headed_launchable_with_roots(
            "opencode", true, &env, &roots, true
        ));
        std::fs::write(&marker, "1.14.3").unwrap();
        assert!(probe_harness_headed_launchable_with_roots(
            "opencode", true, &env, &roots, false
        ));
    }

    #[test]
    fn dir_mtime_marker_changes_when_user_bin_dir_is_created_and_populated() {
        let dir = tempfile::tempdir().unwrap();
        let opencode_bin = dir.path().join(".opencode").join("bin");
        let missing = dir_mtime_marker(&opencode_bin);
        assert_eq!(missing, "missing");

        fs::create_dir_all(&opencode_bin).unwrap();
        let created = dir_mtime_marker(&opencode_bin);
        assert_ne!(created, "missing");

        let exe_suffix = if cfg!(windows) { ".exe" } else { "" };
        make_executable(&opencode_bin, &format!("opencode{exe_suffix}"));
        let populated = dir_mtime_marker(&opencode_bin);
        assert_ne!(populated, "missing");
    }

    #[tokio::test]
    async fn with_nexus_cli_path_availability_and_launch_agree_for_all_five_harnesses_installed_after_boot(
    ) {
        let _env = clear_harness_override_env();
        let (dir, state) = test_state().await;
        let runtime_bin = dir.path().join("runtime").join("bin");
        let empty_system_path = dir.path().join("system-path");
        let host_home = dir.path().join("host-home");
        let isolated_account_home = dir.path().join("isolated-account-home");
        for d in [
            &runtime_bin,
            &empty_system_path,
            &host_home,
            &isolated_account_home,
        ] {
            fs::create_dir_all(d).unwrap();
        }
        let exe_suffix = if cfg!(windows) { ".exe" } else { "" };
        let fake_nexus = runtime_bin.join(format!("nexus{exe_suffix}"));
        make_executable(&runtime_bin, &format!("nexus{exe_suffix}"));

        // Build the exact daemon launch env produced by `with_nexus_cli_path` (sets PATH, no HOME).
        let launch_env = crate::daemon::pty_supervisor::with_nexus_cli_path_from(
            Vec::new(),
            fake_nexus.to_str().unwrap(),
            empty_system_path.to_str().unwrap(),
        );
        assert!(launch_env.iter().any(|(k, _)| k == "PATH"));
        assert!(!launch_env
            .iter()
            .any(|(k, _)| k == "HOME" || k == "USERPROFILE"));

        let host_roots = HostUserRoots {
            home: Some(host_home.clone()),
            user_profile: Some(host_home.clone()),
            ..HostUserRoots::empty()
        };

        // 1. Before installation: availability and launch resolver both report missing for all 5.
        let before = compute_harness_availability_with_env_and_roots(
            &state,
            &launch_env,
            &host_roots,
            1_700_000_010_000,
        )
        .await;
        for kind in BUILTIN_HARNESS_KINDS {
            let entry = before.harnesses.iter().find(|h| h.kind == kind).unwrap();
            assert!(
                !entry.installed,
                "{kind} should not be installed before install"
            );
            assert!(
                resolve_builtin_harness_executable_with_roots(kind, None, &launch_env, &host_roots)
                    .is_err(),
                "{kind} launch resolver must agree before install"
            );
        }

        // 2. Simulate post-start installation into standard per-user folders without changing PATH.
        let installed_bins = [
            ("claude", host_home.join(".local").join("bin")),
            ("codex", host_home.join(".cargo").join("bin")),
            ("agy", host_home.join(".local").join("bin")),
            ("opencode", host_home.join(".opencode").join("bin")),
            ("hermes", host_home.join(".hermes").join("bin")),
        ];
        for (kind, bin_dir) in &installed_bins {
            fs::create_dir_all(bin_dir).unwrap();
            let target = bin_dir.join(format!("{kind}{exe_suffix}"));
            #[cfg(unix)]
            {
                make_executable(bin_dir, &format!("{kind}{exe_suffix}"));
            }
            #[cfg(windows)]
            {
                let mut pe = vec![0u8; 0x100];
                pe[0] = b'M';
                pe[1] = b'Z';
                pe[0x3c..0x40].copy_from_slice(&0x80u32.to_le_bytes());
                pe[0x80..0x84].copy_from_slice(b"PE\0\0");
                fs::write(&target, &pe).unwrap();
            }
            let _ = target;
        }

        // 3. After installation: availability and launch resolver both succeed for all 5.
        let after = compute_harness_availability_with_env_and_roots(
            &state,
            &launch_env,
            &host_roots,
            1_700_000_011_000,
        )
        .await;
        let mut isolated_launch_env = launch_env.clone();
        isolated_launch_env.push((
            "HOME".to_string(),
            isolated_account_home.to_string_lossy().into_owned(),
        ));
        isolated_launch_env.push((
            "USERPROFILE".to_string(),
            isolated_account_home.to_string_lossy().into_owned(),
        ));

        for (kind, _) in &installed_bins {
            let entry = after.harnesses.iter().find(|h| h.kind == *kind).unwrap();
            assert!(
                entry.installed,
                "{kind} should be reported installed after post-start install"
            );
            let resolved =
                resolve_builtin_harness_executable_with_roots(kind, None, &launch_env, &host_roots)
                    .unwrap_or_else(|e| {
                        panic!("{kind} launch resolver failed with with_nexus_cli_path env: {e}")
                    });
            assert!(resolved.is_file(), "{kind} resolved path must exist");

            // 4. Isolated account HOME in launch env still discovers the host binary.
            let resolved_isolated = resolve_builtin_harness_executable_with_roots(
                kind,
                None,
                &isolated_launch_env,
                &host_roots,
            )
            .unwrap_or_else(|e| {
                panic!("{kind} launch resolver failed under isolated account HOME: {e}")
            });
            assert_eq!(resolved_isolated, resolved);
        }

        // 5. Explicitly empty PATH still fails closed for both availability and launch.
        let empty_path_env = vec![("PATH".to_string(), String::new())];
        let empty_resp = compute_harness_availability_with_env_and_roots(
            &state,
            &empty_path_env,
            &host_roots,
            1_700_000_012_000,
        )
        .await;
        for kind in BUILTIN_HARNESS_KINDS {
            let entry = empty_resp
                .harnesses
                .iter()
                .find(|h| h.kind == kind)
                .unwrap();
            assert!(!entry.installed, "{kind} must fail closed on empty PATH");
            assert!(resolve_builtin_harness_executable_with_roots(
                kind,
                None,
                &empty_path_env,
                &host_roots
            )
            .is_err());
        }
    }
}
