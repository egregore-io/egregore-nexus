use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::MuxError;

/// On-disk discovery manifest written atomically (`0600` on Unix) by `nexus mux-host`
/// at `<nexus_home>/mux/<safe_session_id>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MuxManifest {
    pub session_id: String,
    pub pid: u32,
    pub child_pid: Option<u32>,
    pub scope_unit: Option<String>,
    pub socket_path: String,
    pub token: String,
    pub protocol_version: u32,
    pub cols: u16,
    pub rows: u16,
    pub created_at_ms: u64,
    /// Canonical binary path of the `nexus mux-host` build that owns this PTY (T-1864).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_exe: Option<String>,
    /// Package/release version of the `nexus mux-host` build that owns this PTY (T-1864).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_version: Option<String>,
}

impl MuxManifest {
    /// Return the owning `mux-host` executable path, falling back to `/proc/<pid>/exe` on Linux
    /// for pre-T-1864 manifests (e.g. an older `desktop-*` runtime still hosting a live PTY).
    pub fn resolved_host_exe(&self) -> Option<String> {
        if let Some(exe) = self
            .host_exe
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(exe.to_string());
        }
        #[cfg(target_os = "linux")]
        {
            if let Ok(path) = fs::read_link(format!("/proc/{}/exe", self.pid)) {
                let text = path.to_string_lossy();
                let cleaned = text.strip_suffix(" (deleted)").unwrap_or(&text).trim();
                if !cleaned.is_empty() {
                    return Some(cleaned.to_string());
                }
            }
        }
        None
    }
}

/// Sanitize a session ID into a compact filesystem- and socket-safe identifier.
///
/// Caps the sanitized prefix and appends a short SHA-256 digest when characters were
/// rewritten or truncated so distinct session IDs never collide and Unix domain socket
/// paths stay well below macOS's 104-byte `sun_path` limit.
pub fn safe_session_id(session_id: &str) -> String {
    let mut sanitized = String::with_capacity(session_id.len().min(40));
    let mut modified = false;
    for ch in session_id.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            sanitized.push(ch);
        } else {
            sanitized.push('-');
            modified = true;
        }
    }
    if sanitized.is_empty() {
        sanitized.push_str("session");
        modified = true;
    }
    const MAX_RAW_LEN: usize = 36;
    if sanitized.len() > MAX_RAW_LEN || modified {
        let digest = Sha256::digest(session_id.as_bytes());
        let suffix = format!(
            "{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            digest[0], digest[1], digest[2], digest[3], digest[4], digest[5]
        );
        let prefix: String = sanitized.chars().take(24).collect();
        format!("{prefix}-{suffix}")
    } else {
        sanitized
    }
}

/// Return the platform IPC endpoint path for a `mux-host` session, namespaced by
/// both `nexus_home` and `session_id` so isolated `NEXUS_HOME` instances can never
/// collide on `/tmp` or Windows Named Pipes.
pub fn mux_socket_path(nexus_home: &Path, session_id: &str) -> String {
    let canonical_home = fs::canonicalize(nexus_home).unwrap_or_else(|_| nexus_home.to_path_buf());
    let mut hasher = Sha256::new();
    hasher.update(canonical_home.to_string_lossy().as_bytes());
    hasher.update(b"\0");
    hasher.update(session_id.as_bytes());
    let digest = hasher.finalize();
    let ns = format!(
        "{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5]
    );
    let safe_prefix: String = safe_session_id(session_id).chars().take(20).collect();

    #[cfg(windows)]
    {
        format!(r"\\.\pipe\nexus-mux-{ns}-{safe_prefix}")
    }
    #[cfg(not(windows))]
    {
        let dir = std::env::temp_dir();
        let candidate = dir.join(format!("nxm-{ns}-{safe_prefix}.sock"));
        let candidate_str = candidate.to_string_lossy().into_owned();
        // macOS sun_path max is 104 bytes; fall back to /tmp if TMPDIR is deeply nested.
        if candidate_str.len() >= 96 {
            PathBuf::from("/tmp")
                .join(format!("nxm-{ns}-{safe_prefix}.sock"))
                .to_string_lossy()
                .into_owned()
        } else {
            candidate_str
        }
    }
}

/// Return the manifest directory `<nexus_home>/mux`.
pub fn mux_manifest_dir(nexus_home: &Path) -> PathBuf {
    nexus_home.join("mux")
}

/// Return the manifest file path `<nexus_home>/mux/<safe_session_id>.json`.
pub fn manifest_path(nexus_home: &Path, session_id: &str) -> PathBuf {
    mux_manifest_dir(nexus_home).join(format!("{}.json", safe_session_id(session_id)))
}

/// Atomically persist a `MuxManifest` with `0600` permissions on Unix.
pub fn write_manifest(nexus_home: &Path, manifest: &MuxManifest) -> Result<PathBuf, MuxError> {
    let dir = mux_manifest_dir(nexus_home);
    fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
    }

    let final_path = manifest_path(nexus_home, &manifest.session_id);
    let tmp_path = dir.join(format!(
        ".{}.{}.tmp",
        safe_session_id(&manifest.session_id),
        std::process::id()
    ));
    let bytes = serde_json::to_vec_pretty(manifest)
        .map_err(|e| MuxError::InvalidManifest(e.to_string()))?;

    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&tmp_path)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        fs::write(&tmp_path, &bytes)?;
    }

    fs::rename(&tmp_path, &final_path)?;
    Ok(final_path)
}

/// Read and parse a `MuxManifest` for `session_id`.
pub fn read_manifest(nexus_home: &Path, session_id: &str) -> Result<Option<MuxManifest>, MuxError> {
    let path = manifest_path(nexus_home, session_id);
    match fs::read(&path) {
        Ok(bytes) => {
            let manifest: MuxManifest = serde_json::from_slice(&bytes)
                .map_err(|e| MuxError::InvalidManifest(format!("{}: {e}", path.display())))?;
            Ok(Some(manifest))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(MuxError::Io(err)),
    }
}

/// Remove a session's manifest if present (idempotent).
pub fn remove_manifest(nexus_home: &Path, session_id: &str) -> Result<(), MuxError> {
    let path = manifest_path(nexus_home, session_id);
    match fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(MuxError::Io(err)),
    }
}

/// List all valid manifests currently present under `<nexus_home>/mux`.
pub fn list_manifests(nexus_home: &Path) -> Result<Vec<MuxManifest>, MuxError> {
    let dir = mux_manifest_dir(nexus_home);
    let entries = match fs::read_dir(&dir) {
        Ok(e) => e,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(MuxError::Io(err)),
    };
    let mut manifests = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        if let Ok(bytes) = fs::read(&path) {
            if let Ok(manifest) = serde_json::from_slice::<MuxManifest>(&bytes) {
                manifests.push(manifest);
            }
        }
    }
    Ok(manifests)
}
