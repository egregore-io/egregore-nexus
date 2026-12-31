//! T-1241 Slice 1: verified OS peer provenance classification, daemon-stamped sender-kind
//! verification, per-gap enforcement switches (all OFF / log-only by default), and structured
//! `auth.identity.would_deny` / `auth.provenance.would_change` audit telemetry.
//!
//! Security invariants:
//! - `verified_kind` is computed strictly from OS-verified peer credentials (`SO_PEERCRED` /
//!   `GetNamedPipeClientProcessId`, `/proc/<pid>/{stat,cmdline,cgroup,exe}`) and daemon-owned
//!   session/forwarder records. Nothing supplied by the caller on the wire can set or elevate it.
//! - Every new T-1241 enforcement gate defaults to `false` (log-only): every caller in the T-1225
//!   inventory keeps working uninterrupted while emitting exact structured telemetry so rollout
//!   happens one gap at a time with independent off-switches.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use nexus_common::now;
use nexus_contracts::enums::Kind;
use serde::{Deserialize, Serialize};

use crate::operator_provenance::{PeerCredentialsSummary, ProcessProvenanceProbe};

const MAX_AUDIT_RING_EVENTS: usize = 512;
const POLICY_FILENAME: &str = "process_identity_policy.json";
pub const POLICY_SCHEMA_VERSION: u32 = 2;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedPolicyFile {
    #[serde(default)]
    schema_version: u32,
    #[serde(flatten)]
    policy: ProcessIdentityPolicy,
}

/// Result of reading `<nexus_home>/process_identity_policy.json` without applying transient
/// `NEXUS_ENFORCE_*` environment overrides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyLoadReport {
    pub persisted: ProcessIdentityPolicy,
    pub legacy_policy_ignored: bool,
    pub legacy_disabled_gates: Vec<&'static str>,
    pub unreadable_policy: bool,
}

/// Per-gap process identity enforcement switches. Every switch defaults to `true` (enforced);
/// each switch can be rolled back individually via `NEXUS_ENFORCE_*=0` or
/// `process_identity_policy.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessIdentityPolicy {
    /// Enforce fail-closed process ancestry (dead root, PID reuse, stopped/missing root, Windows
    /// named-pipe ancestry) on bound session handles. Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_process_ancestry: bool,
    /// Enforce Ed25519 session key proof on direct agent/client-key IPC calls (refuse bare
    /// `NEXUS_CLIENT_KEY` without proof). Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_session_key_proof: bool,
    /// Enforce interactive foreground TTY + interactive shell parent requirement for implicit
    /// `local-operator` callers (refuse systemd units and non-interactive scripts falling through
    /// as operator). Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_operator_tty: bool,
    /// Enforce daemon-stamped sender kind (`human`, `agent`, `system`) + `via`/`node` from verified
    /// OS proof, overriding any caller-supplied wire `kind`. Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_provenance_kind: bool,
    /// Enforce script/service auto-registration & attribution: non-interactive scripts and
    /// systemd services calling as `local-operator` are auto-registered (or matched to their
    /// registered system identity), attributed as `Kind::System` / `Tier::System` (never human operator),
    /// and denied if revoked. Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_script_identity: bool,
    /// Enforce default unregistered-script warning envelope: wrap messages sent by
    /// unregistered or content-changed scripts in `<nexus-script source="..." registered="false">`.
    /// Manually registered unchanged scripts (`nexus admin scripts --register`) carry no wrapper.
    /// Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_script_envelope: bool,
    /// Enforce session mint verification: require every client-key session to hold an
    /// active, cryptographically valid, ticket-matched session mint. Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_session_mint: bool,
    /// Enforce CAS head succession & predecessor retirement on session rollover.
    /// Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_session_succession: bool,
    /// Enforce fork & unminted participant isolation (separate fork identity / lowest-tier
    /// untrusted wrap). Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_fork_isolation: bool,
    /// Enforce workspace-vs-process cwd split, Nexus-storage path refusal (including
    /// symlink aliases), fail-loud resume on missing/inaccessible workspace, and API/WS cwd
    /// sanitization. Default: `true`.
    #[serde(default = "default_true")]
    pub enforce_workspace_cwd: bool,
}

fn default_true() -> bool {
    true
}

impl Default for ProcessIdentityPolicy {
    fn default() -> Self {
        Self {
            enforce_process_ancestry: true,
            enforce_session_key_proof: true,
            enforce_operator_tty: true,
            enforce_provenance_kind: true,
            enforce_script_identity: true,
            enforce_script_envelope: true,
            enforce_session_mint: true,
            enforce_session_succession: true,
            enforce_fork_isolation: true,
            enforce_workspace_cwd: true,
        }
    }
}

fn parse_env_bool_from(raw: Option<String>) -> Option<bool> {
    let raw = raw?;
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

impl ProcessIdentityPolicy {
    /// Return a policy with every enforcement switch disabled (log-only mode).
    pub const fn log_only() -> Self {
        Self {
            enforce_process_ancestry: false,
            enforce_session_key_proof: false,
            enforce_operator_tty: false,
            enforce_provenance_kind: false,
            enforce_script_identity: false,
            enforce_script_envelope: false,
            enforce_session_mint: false,
            enforce_session_succession: false,
            enforce_fork_isolation: false,
            enforce_workspace_cwd: false,
        }
    }

    /// Return the camelCase names of every enforcement switch currently disabled.
    pub fn disabled_gates(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if !self.enforce_process_ancestry {
            out.push("enforceProcessAncestry");
        }
        if !self.enforce_session_key_proof {
            out.push("enforceSessionKeyProof");
        }
        if !self.enforce_operator_tty {
            out.push("enforceOperatorTty");
        }
        if !self.enforce_provenance_kind {
            out.push("enforceProvenanceKind");
        }
        if !self.enforce_script_identity {
            out.push("enforceScriptIdentity");
        }
        if !self.enforce_script_envelope {
            out.push("enforceScriptEnvelope");
        }
        if !self.enforce_session_mint {
            out.push("enforceSessionMint");
        }
        if !self.enforce_session_succession {
            out.push("enforceSessionSuccession");
        }
        if !self.enforce_fork_isolation {
            out.push("enforceForkIsolation");
        }
        if !self.enforce_workspace_cwd {
            out.push("enforceWorkspaceCwd");
        }
        out
    }

    /// Read the persisted policy file without applying environment overrides. Legacy policy files
    /// saved before `schemaVersion: 2` persisted all default-false switches together, so they are
    /// reported and reset to all-enabled rather than silently disabling enforcement on upgrade.
    pub fn load_persisted(nexus_home: &Path) -> PolicyLoadReport {
        let path = nexus_home.join(POLICY_FILENAME);
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return PolicyLoadReport {
                    persisted: Self::default(),
                    legacy_policy_ignored: false,
                    legacy_disabled_gates: Vec::new(),
                    unreadable_policy: false,
                };
            }
            Err(err) => {
                tracing::warn!(
                    target: "nexus::auth",
                    path = %path.display(),
                    %err,
                    "auth.identity.policy_unreadable"
                );
                return PolicyLoadReport {
                    persisted: Self::default(),
                    legacy_policy_ignored: false,
                    legacy_disabled_gates: Vec::new(),
                    unreadable_policy: true,
                };
            }
        };
        let parsed: PersistedPolicyFile = match serde_json::from_slice(&bytes) {
            Ok(p) => p,
            Err(err) => {
                tracing::warn!(
                    target: "nexus::auth",
                    path = %path.display(),
                    %err,
                    "auth.identity.policy_unreadable"
                );
                return PolicyLoadReport {
                    persisted: Self::default(),
                    legacy_policy_ignored: false,
                    legacy_disabled_gates: Vec::new(),
                    unreadable_policy: true,
                };
            }
        };
        if parsed.schema_version < POLICY_SCHEMA_VERSION {
            let legacy_disabled_gates = parsed.policy.disabled_gates();
            tracing::warn!(
                target: "nexus::auth",
                schema_version = parsed.schema_version,
                legacy_disabled_gates = ?legacy_disabled_gates,
                "auth.identity.legacy_policy_ignored"
            );
            return PolicyLoadReport {
                persisted: Self::default(),
                legacy_policy_ignored: true,
                legacy_disabled_gates,
                unreadable_policy: false,
            };
        }
        let disabled = parsed.policy.disabled_gates();
        if !disabled.is_empty() {
            tracing::warn!(
                target: "nexus::auth",
                disabled_gates = ?disabled,
                "auth.identity.gates_disabled"
            );
        }
        PolicyLoadReport {
            persisted: parsed.policy,
            legacy_policy_ignored: false,
            legacy_disabled_gates: Vec::new(),
            unreadable_policy: false,
        }
    }

    /// Load per-gap switches from `<nexus_home>/process_identity_policy.json` (if present) with
    /// optional environment overrides. Defaults to all-`true` when absent, unreadable, legacy
    /// (`schemaVersion < 2`), or when a field is omitted; explicit `false` in a current policy
    /// file or `NEXUS_ENFORCE_*=0` disables individual switches.
    pub fn load(nexus_home: &Path) -> Self {
        Self::load_with_env(nexus_home, |name| std::env::var(name).ok())
    }

    fn load_with_env(nexus_home: &Path, get_env: impl Fn(&str) -> Option<String>) -> Self {
        let report = Self::load_persisted(nexus_home);
        let overrides = Self::env_overrides_with(get_env);
        let effective = overrides.apply(report.persisted);
        let disabled = effective.disabled_gates();
        if !disabled.is_empty() && !overrides.is_empty() {
            tracing::warn!(
                target: "nexus::auth",
                disabled_gates = ?disabled,
                "auth.identity.env_overrides_active"
            );
        }
        effective
    }

    /// Report any `NEXUS_ENFORCE_*` environment overrides currently active in the daemon process.
    pub fn env_overrides() -> ProcessIdentityPolicyPatch {
        Self::env_overrides_with(|name| std::env::var(name).ok())
    }

    fn env_overrides_with(get_env: impl Fn(&str) -> Option<String>) -> ProcessIdentityPolicyPatch {
        ProcessIdentityPolicyPatch {
            enforce_process_ancestry: parse_env_bool_from(get_env("NEXUS_ENFORCE_PROCESS_ANCESTRY")),
            enforce_session_key_proof: parse_env_bool_from(get_env("NEXUS_ENFORCE_SESSION_KEY_PROOF")),
            enforce_operator_tty: parse_env_bool_from(get_env("NEXUS_ENFORCE_OPERATOR_TTY")),
            enforce_provenance_kind: parse_env_bool_from(get_env("NEXUS_ENFORCE_PROVENANCE_KIND")),
            enforce_script_identity: parse_env_bool_from(get_env("NEXUS_ENFORCE_SCRIPT_IDENTITY")),
            enforce_script_envelope: parse_env_bool_from(get_env("NEXUS_ENFORCE_SCRIPT_ENVELOPE")),
            enforce_session_mint: parse_env_bool_from(get_env("NEXUS_ENFORCE_SESSION_MINT")),
            enforce_session_succession: parse_env_bool_from(get_env("NEXUS_ENFORCE_SESSION_SUCCESSION")),
            enforce_fork_isolation: parse_env_bool_from(get_env("NEXUS_ENFORCE_FORK_ISOLATION")),
            enforce_workspace_cwd: parse_env_bool_from(get_env("NEXUS_ENFORCE_WORKSPACE_CWD")),
        }
    }

    /// Persist policy atomically to `<nexus_home>/process_identity_policy.json` (mode `0600`,
    /// `O_NOFOLLOW`, `sync_data`, atomic rename).
    pub fn save_atomic(&self, nexus_home: &Path) -> std::io::Result<()> {
        use std::io::Write as _;
        std::fs::create_dir_all(nexus_home)?;
        let target = nexus_home.join(POLICY_FILENAME);
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let tmp = nexus_home.join(format!("{POLICY_FILENAME}.tmp.{}.{suffix}", std::process::id()));
        let wrapped = PersistedPolicyFile {
            schema_version: POLICY_SCHEMA_VERSION,
            policy: *self,
        };
        let bytes = serde_json::to_vec_pretty(&wrapped)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let write_res = (|| -> std::io::Result<()> {
            let mut file = opts.open(&tmp)?;
            file.write_all(&bytes)?;
            file.write_all(b"\n")?;
            file.sync_data()?;
            Ok(())
        })();
        if let Err(err) = write_res {
            let _ = std::fs::remove_file(&tmp);
            return Err(err);
        }
        if let Err(err) = std::fs::rename(&tmp, &target) {
            let _ = std::fs::remove_file(&tmp);
            return Err(err);
        }
        Ok(())
    }
}

/// Partial update patch for [`ProcessIdentityPolicy`] submitted via Lens/Gateway
/// (`local.auth.identity_policy.set`). Unknown fields are strictly rejected.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProcessIdentityPolicyPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_process_ancestry: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_session_key_proof: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_operator_tty: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_provenance_kind: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_script_identity: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_script_envelope: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_session_mint: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_session_succession: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_fork_isolation: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_workspace_cwd: Option<bool>,
}

impl ProcessIdentityPolicyPatch {
    pub fn is_empty(&self) -> bool {
        self.enforce_process_ancestry.is_none()
            && self.enforce_session_key_proof.is_none()
            && self.enforce_operator_tty.is_none()
            && self.enforce_provenance_kind.is_none()
            && self.enforce_script_identity.is_none()
            && self.enforce_script_envelope.is_none()
            && self.enforce_session_mint.is_none()
            && self.enforce_session_succession.is_none()
            && self.enforce_fork_isolation.is_none()
            && self.enforce_workspace_cwd.is_none()
    }

    /// Returns `true` if this patch enables any switch that is currently `false`.
    pub fn enables_any(&self, current: &ProcessIdentityPolicy) -> bool {
        (self.enforce_process_ancestry == Some(true) && !current.enforce_process_ancestry)
            || (self.enforce_session_key_proof == Some(true) && !current.enforce_session_key_proof)
            || (self.enforce_operator_tty == Some(true) && !current.enforce_operator_tty)
            || (self.enforce_provenance_kind == Some(true) && !current.enforce_provenance_kind)
            || (self.enforce_script_identity == Some(true) && !current.enforce_script_identity)
            || (self.enforce_script_envelope == Some(true) && !current.enforce_script_envelope)
            || (self.enforce_session_mint == Some(true) && !current.enforce_session_mint)
            || (self.enforce_session_succession == Some(true) && !current.enforce_session_succession)
            || (self.enforce_fork_isolation == Some(true) && !current.enforce_fork_isolation)
            || (self.enforce_workspace_cwd == Some(true) && !current.enforce_workspace_cwd)
    }

    pub fn apply(&self, mut current: ProcessIdentityPolicy) -> ProcessIdentityPolicy {
        if let Some(v) = self.enforce_process_ancestry {
            current.enforce_process_ancestry = v;
        }
        if let Some(v) = self.enforce_session_key_proof {
            current.enforce_session_key_proof = v;
        }
        if let Some(v) = self.enforce_operator_tty {
            current.enforce_operator_tty = v;
        }
        if let Some(v) = self.enforce_provenance_kind {
            current.enforce_provenance_kind = v;
        }
        if let Some(v) = self.enforce_script_identity {
            current.enforce_script_identity = v;
        }
        if let Some(v) = self.enforce_script_envelope {
            current.enforce_script_envelope = v;
        }
        if let Some(v) = self.enforce_session_mint {
            current.enforce_session_mint = v;
        }
        if let Some(v) = self.enforce_session_succession {
            current.enforce_session_succession = v;
        }
        if let Some(v) = self.enforce_fork_isolation {
            current.enforce_fork_isolation = v;
        }
        if let Some(v) = self.enforce_workspace_cwd {
            current.enforce_workspace_cwd = v;
        }
        current
    }
}

/// Result of checking a direct OS socket peer's executable / script against a registered
/// [`crate::daemon::system_identities`] fingerprint (`path` + `sha256`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemFingerprintVerification {
    Matched,
    Mismatch { reason: &'static str },
}

/// Verify that the OS-verified peer process (`peer.exe` or script argument in `peer.cmdline`)
/// matches the registered system identity's canonical file path and SHA-256 digest.
///
/// Never trusts caller-supplied wire fields — relies solely on OS peer inspection plus on-disk
/// SHA-256 verification of the matched regular file.
pub fn verify_peer_system_fingerprint(
    expected_path: &str,
    expected_sha256: &str,
    peer: &PeerCredentialsSummary,
    probe: &dyn ProcessProvenanceProbe,
) -> SystemFingerprintVerification {
    let expected_canon = match std::fs::canonicalize(expected_path) {
        Ok(p) => p,
        Err(_) => {
            return SystemFingerprintVerification::Mismatch {
                reason: "registered_path_missing",
            }
        }
    };
    let expected_hex = expected_sha256.trim().to_ascii_lowercase();
    if expected_hex.len() != 64 || !expected_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return SystemFingerprintVerification::Mismatch {
            reason: "invalid_registered_sha256",
        };
    }

    let mut matched_candidate: Option<PathBuf> = None;
    if let Some(exe) = peer.exe.as_deref() {
        if let Ok(canon) = std::fs::canonicalize(exe) {
            if canon == expected_canon {
                matched_candidate = Some(canon);
            }
        }
    }
    if matched_candidate.is_none() {
        if let Some(pid) = peer.pid {
            if let Ok(snapshot) = probe.inspect_process(pid) {
                for arg in &snapshot.cmdline {
                    if arg.is_empty() || arg.starts_with('-') {
                        continue;
                    }
                    if let Ok(canon) = std::fs::canonicalize(arg) {
                        if canon == expected_canon {
                            matched_candidate = Some(canon);
                            break;
                        }
                    }
                }
            }
        }
    }
    let Some(candidate) = matched_candidate else {
        return SystemFingerprintVerification::Mismatch {
            reason: "peer_path_mismatch",
        };
    };
    match crate::operator_provenance::compute_file_sha256(&candidate) {
        Some(actual_hex) if actual_hex == expected_hex => SystemFingerprintVerification::Matched,
        Some(_) => SystemFingerprintVerification::Mismatch {
            reason: "peer_sha256_mismatch",
        },
        None => SystemFingerprintVerification::Mismatch {
            reason: "peer_file_unreadable",
        },
    }
}

/// Daemon-verified sender kind derived strictly from OS proof & daemon state (never caller wire).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifiedSenderKind {
    HumanOperator,
    Agent,
    System,
    Unknown,
}

impl VerifiedSenderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HumanOperator => "human",
            Self::Agent => "agent",
            Self::System => "system",
            Self::Unknown => "unknown",
        }
    }

    pub fn to_contract_kind(self) -> Option<Kind> {
        match self {
            Self::HumanOperator => Some(Kind::Human),
            Self::Agent => Some(Kind::Agent),
            Self::System => Some(Kind::System),
            Self::Unknown => None,
        }
    }
}

/// Inputs from daemon-owned state (never caller-supplied wire fields) used to classify sender kind.
#[derive(Debug, Clone, Copy, Default)]
pub struct VerifiedClassificationInputs<'a> {
    pub is_gateway_forwarder: bool,
    pub is_mcp_hub_forwarder: bool,
    /// Registered plugin ID of the verified `mcp.hub` capability forwarder, sourced from the
    /// plugin registry rather than hardcoded in Core.
    pub mcp_hub_plugin_id: Option<&'a str>,
    pub has_registered_system_identity: bool,
    pub has_matched_agent_session: bool,
}

/// Classify sender kind strictly from OS-verified peer credentials and daemon-owned session/forwarder
/// state. Nothing supplied by the caller on the wire enters this calculation.
pub fn classify_verified_sender_kind(
    creds: &PeerCredentialsSummary,
    inputs: VerifiedClassificationInputs<'_>,
) -> (VerifiedSenderKind, &'static str) {
    if creds.pid.is_none() {
        return (VerifiedSenderKind::Unknown, "no_os_peer_provenance");
    }
    if inputs.is_gateway_forwarder {
        return (VerifiedSenderKind::System, "gateway_service");
    }
    if inputs.is_mcp_hub_forwarder {
        return (VerifiedSenderKind::System, "mcp_hub_service");
    }
    if inputs.has_registered_system_identity {
        return (VerifiedSenderKind::System, "registered_system_identity");
    }
    if creds.systemd_unit.is_some() {
        return (VerifiedSenderKind::System, "systemd_unit");
    }
    if creds.cgroup_scope.is_some() {
        return (VerifiedSenderKind::Agent, "managed_agent_scope");
    }
    if creds.harness_ancestor.is_some() {
        return (VerifiedSenderKind::Agent, "harness_ancestor");
    }
    if inputs.has_matched_agent_session {
        return (VerifiedSenderKind::Agent, "agent_session_binding");
    }
    if creds.parent_is_interactive_shell == Some(false) && creds.script_path.is_some() {
        return (VerifiedSenderKind::System, "script_parent");
    }
    match (creds.has_tty, creds.is_foreground_tty) {
        (Some(true), Some(true)) | (Some(true), None) => {
            if creds.parent_is_interactive_shell == Some(false) {
                (VerifiedSenderKind::System, "non_interactive_shell_parent")
            } else {
                (VerifiedSenderKind::HumanOperator, "interactive_foreground_shell")
            }
        }
        (Some(false), _) => (VerifiedSenderKind::System, "non_tty_local_process"),
        (Some(true), Some(false)) => (VerifiedSenderKind::System, "background_tty_process"),
        (None, _) => {
            if creds.parent_is_interactive_shell == Some(false) {
                (VerifiedSenderKind::System, "non_interactive_shell_parent")
            } else {
                (VerifiedSenderKind::HumanOperator, "local_uid_tty_unavailable")
            }
        }
    }
}

/// Evaluate whether an implicit `local-operator` peer fails the interactive foreground shell + TTY
/// check (T-1225: counts as HumanOperator only when the caller has a terminal, is the foreground job, and
/// its parent is an interactive shell).
pub fn check_operator_tty_reason(creds: &PeerCredentialsSummary) -> Option<&'static str> {
    if creds.pid.is_none() {
        return None;
    }
    if creds.systemd_unit.is_some() {
        return Some("systemd_unit_operator_fallback");
    }
    match (creds.has_tty, creds.is_foreground_tty) {
        (Some(false), _) => return Some("no_controlling_tty"),
        (Some(true), Some(false)) => return Some("background_process_group"),
        _ => {}
    }
    if creds.parent_is_interactive_shell == Some(false) {
        return Some("non_interactive_shell_parent");
    }
    None
}

/// Derive the daemon-verified `via` surface token strictly from OS peer proof and daemon state
/// (T-940). Never reads caller-supplied wire fields.
pub fn classify_verified_via<'a>(
    creds: &PeerCredentialsSummary,
    inputs: VerifiedClassificationInputs<'a>,
) -> Option<&'a str> {
    if creds.pid.is_none() {
        return None;
    }
    if inputs.is_gateway_forwarder {
        return None;
    }
    if inputs.is_mcp_hub_forwarder {
        return inputs.mcp_hub_plugin_id;
    }
    if creds.systemd_unit.is_some() {
        return Some("systemd");
    }
    if creds.script_path.is_some()
        || creds.parent_is_interactive_shell == Some(false)
        || creds.has_tty == Some(false)
        || creds.is_foreground_tty == Some(false)
    {
        return Some("cli-script");
    }
    if inputs.has_registered_system_identity {
        return Some("sdk");
    }
    Some("cli")
}

/// Derive `(display_name, fingerprint_path)` for an OS-detected local script or systemd service
/// (T-1225). Never reads caller-supplied `--source` or wire fields.
pub fn derive_script_identity(creds: &PeerCredentialsSummary) -> Option<(String, String)> {
    if let Some(path) = creds
        .script_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some((path.to_string(), path.to_string()));
    }
    if let Some(unit) = creds
        .systemd_unit
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let stem = unit
            .strip_suffix(".service")
            .or_else(|| unit.strip_suffix(".timer"))
            .unwrap_or(unit);
        return Some((stem.to_string(), format!("/systemd/{unit}")));
    }
    if let Some(exe) = creds
        .exe
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some((exe.to_string(), exe.to_string()));
    }
    None
}

fn escape_script_attr(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\r' | '\n' | '\t' => out.push(' '),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

/// Wrap an unregistered (or content-changed) script's message body in the T-1225 default policy
/// envelope: `<nexus-script source="..." registered="false">…</nexus-script>`.
pub fn wrap_script_warning_envelope(
    source: &str,
    registered: bool,
    content_changed: bool,
    body: &str,
) -> String {
    let escaped = escape_script_attr(source);
    let reg = if registered { "true" } else { "false" };
    if content_changed {
        format!(
            "<nexus-script source=\"{escaped}\" registered=\"{reg}\" content_changed=\"true\">{body}</nexus-script>"
        )
    } else {
        format!("<nexus-script source=\"{escaped}\" registered=\"{reg}\">{body}</nexus-script>")
    }
}

/// Format a contract [`Kind`] as a stable lowercase audit token.
pub fn contract_kind_label(kind: Kind) -> &'static str {
    kind.as_str()
}

/// Determine whether the daemon-verified sender kind differs from the wire-claimed caller kind.
pub fn provenance_kind_mismatch(
    claimed_kind: Kind,
    verified_kind: VerifiedSenderKind,
) -> Option<Kind> {
    let expected = verified_kind.to_contract_kind()?;
    (expected != claimed_kind.canonical()).then_some(expected)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityAuditEventKind {
    WouldDeny,
    Denied,
    ProvenanceWouldChange,
    ProvenanceEnforced,
    ScriptWouldAttribute,
    ScriptAttributed,
    MintWouldDeny,
    MintDenied,
}

/// One structured audit record emitted by T-1241 verification hooks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityAuditEvent {
    pub event_kind: IdentityAuditEventKind,
    pub gap: String,
    pub reason: String,
    pub method: String,
    pub enforced: bool,
    pub claimed_name: Option<String>,
    pub claimed_kind: Option<String>,
    pub verified_kind: String,
    pub classification_basis: String,
    pub session_id: Option<String>,
    pub peer: PeerCredentialsSummary,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityAuditCounts {
    pub would_deny: u64,
    pub denied: u64,
    pub provenance_would_change: u64,
    pub provenance_enforced: u64,
    #[serde(default)]
    pub script_would_attribute: u64,
    #[serde(default)]
    pub script_attributed: u64,
    #[serde(default)]
    pub mint_would_deny: u64,
    #[serde(default)]
    pub mint_denied: u64,
    #[serde(default)]
    pub mint_warnings: u64,
    #[serde(default)]
    pub would_deny_by_reason: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    pub mint_would_deny_by_reason: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    pub mint_warning_reasons: std::collections::BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityAuditSnapshot {
    pub counts: IdentityAuditCounts,
    pub events: Vec<IdentityAuditEvent>,
}

const AUTH_SHADOW_SUMMARY_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
const AUTH_SHADOW_SUMMARY_FLUSH_CALLS: u64 = 500;
const AUTH_SHADOW_SUMMARY_MAX_KEYS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AuthShadowSummaryKey {
    claimed_name: String,
    method: String,
    verified_kind: &'static str,
    gaps: String,
}

#[derive(Debug, Clone)]
struct AuthShadowWindowState {
    window_started: std::time::Instant,
    suppressed_count: u64,
}

#[derive(Default)]
struct AuditorInner {
    counts: IdentityAuditCounts,
    events: VecDeque<IdentityAuditEvent>,
    shadow_summary_windows: std::collections::HashMap<AuthShadowSummaryKey, AuthShadowWindowState>,
}

/// Thread-safe structured logger and bounded ring buffer for T-1241 identity audit telemetry.
#[derive(Default)]
pub struct ProcessIdentityAuditor {
    inner: Mutex<AuditorInner>,
}

impl ProcessIdentityAuditor {
    pub fn new() -> Self {
        Self::default()
    }

    /// Decide whether an `auth.shadow.summary` WARN should be emitted now or suppressed into a
    /// periodic per-key rollup window. Returns `Some((suppressed_count, window_secs))` when a log
    /// line should be emitted (`suppressed_count == 0` on first sight of a key, or `> 0` on
    /// window/count flush) and `None` when suppressed.
    fn should_emit_shadow_summary(
        &self,
        key: AuthShadowSummaryKey,
        now: std::time::Instant,
    ) -> Option<(u64, u64)> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let bucket_key = if guard.shadow_summary_windows.contains_key(&key)
            || guard.shadow_summary_windows.len() < AUTH_SHADOW_SUMMARY_MAX_KEYS
        {
            key
        } else {
            AuthShadowSummaryKey {
                claimed_name: "_other".to_string(),
                method: "_other".to_string(),
                verified_kind: "other",
                gaps: "_other".to_string(),
            }
        };

        if let Some(state) = guard.shadow_summary_windows.get_mut(&bucket_key) {
            state.suppressed_count = state.suppressed_count.saturating_add(1);
            let elapsed = now.saturating_duration_since(state.window_started);
            if elapsed >= AUTH_SHADOW_SUMMARY_FLUSH_INTERVAL
                || state.suppressed_count >= AUTH_SHADOW_SUMMARY_FLUSH_CALLS
            {
                let suppressed = state.suppressed_count;
                let window_secs = elapsed.as_secs();
                state.suppressed_count = 0;
                state.window_started = now;
                return Some((suppressed, window_secs));
            }
            return None;
        }

        guard.shadow_summary_windows.insert(
            bucket_key,
            AuthShadowWindowState {
                window_started: now,
                suppressed_count: 0,
            },
        );
        Some((0, 0))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_gate_event(
        &self,
        enforced: bool,
        gap: &str,
        reason: &str,
        method: &str,
        claimed_name: Option<&str>,
        claimed_kind: Option<Kind>,
        verified_kind: VerifiedSenderKind,
        classification_basis: &str,
        session_id: Option<&str>,
        peer: &PeerCredentialsSummary,
    ) {
        let event_kind = if enforced {
            IdentityAuditEventKind::Denied
        } else {
            IdentityAuditEventKind::WouldDeny
        };
        let claimed_kind_str = claimed_kind.map(contract_kind_label);
        if enforced {
            tracing::warn!(
                target: "nexus::auth",
                gap,
                reason,
                method,
                enforced = true,
                pid = ?peer.pid,
                uid = ?peer.uid,
                exe = ?peer.exe,
                comm = ?peer.comm,
                systemd_unit = ?peer.systemd_unit,
                cgroup_scope = ?peer.cgroup_scope,
                harness_ancestor = ?peer.harness_ancestor,
                has_tty = ?peer.has_tty,
                is_foreground_tty = ?peer.is_foreground_tty,
                claimed_name = ?claimed_name,
                claimed_kind = ?claimed_kind_str,
                verified_kind = verified_kind.as_str(),
                classification_basis,
                session_id = ?session_id,
                "auth.identity.denied"
            );
        } else {
            tracing::warn!(
                target: "nexus::auth",
                gap,
                reason,
                method,
                enforced = false,
                pid = ?peer.pid,
                uid = ?peer.uid,
                exe = ?peer.exe,
                comm = ?peer.comm,
                systemd_unit = ?peer.systemd_unit,
                cgroup_scope = ?peer.cgroup_scope,
                harness_ancestor = ?peer.harness_ancestor,
                has_tty = ?peer.has_tty,
                is_foreground_tty = ?peer.is_foreground_tty,
                claimed_name = ?claimed_name,
                claimed_kind = ?claimed_kind_str,
                verified_kind = verified_kind.as_str(),
                classification_basis,
                session_id = ?session_id,
                "auth.identity.would_deny"
            );
        }
        self.push(IdentityAuditEvent {
            event_kind,
            gap: gap.to_string(),
            reason: reason.to_string(),
            method: method.to_string(),
            enforced,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: claimed_kind_str.map(ToString::to_string),
            verified_kind: verified_kind.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: session_id.map(ToString::to_string),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_provenance_event(
        &self,
        enforced: bool,
        method: &str,
        claimed_name: Option<&str>,
        claimed_kind: Kind,
        verified_kind: VerifiedSenderKind,
        classification_basis: &str,
        session_id: Option<&str>,
        peer: &PeerCredentialsSummary,
    ) {
        let event_kind = if enforced {
            IdentityAuditEventKind::ProvenanceEnforced
        } else {
            IdentityAuditEventKind::ProvenanceWouldChange
        };
        let claimed_str = contract_kind_label(claimed_kind);
        if enforced {
            tracing::warn!(
                target: "nexus::auth",
                gap = "provenance_kind",
                reason = "verified_sender_kind_mismatch",
                method,
                enforced = true,
                pid = ?peer.pid,
                uid = ?peer.uid,
                exe = ?peer.exe,
                comm = ?peer.comm,
                systemd_unit = ?peer.systemd_unit,
                cgroup_scope = ?peer.cgroup_scope,
                harness_ancestor = ?peer.harness_ancestor,
                has_tty = ?peer.has_tty,
                is_foreground_tty = ?peer.is_foreground_tty,
                claimed_name = ?claimed_name,
                claimed_kind = claimed_str,
                verified_kind = verified_kind.as_str(),
                classification_basis,
                session_id = ?session_id,
                "auth.provenance.enforced"
            );
        } else {
            tracing::warn!(
                target: "nexus::auth",
                gap = "provenance_kind",
                reason = "verified_sender_kind_mismatch",
                method,
                enforced = false,
                pid = ?peer.pid,
                uid = ?peer.uid,
                exe = ?peer.exe,
                comm = ?peer.comm,
                systemd_unit = ?peer.systemd_unit,
                cgroup_scope = ?peer.cgroup_scope,
                harness_ancestor = ?peer.harness_ancestor,
                has_tty = ?peer.has_tty,
                is_foreground_tty = ?peer.is_foreground_tty,
                claimed_name = ?claimed_name,
                claimed_kind = claimed_str,
                verified_kind = verified_kind.as_str(),
                classification_basis,
                session_id = ?session_id,
                "auth.provenance.would_change"
            );
        }
        self.push(IdentityAuditEvent {
            event_kind,
            gap: "provenance_kind".to_string(),
            reason: "verified_sender_kind_mismatch".to_string(),
            method: method.to_string(),
            enforced,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: Some(claimed_str.to_string()),
            verified_kind: verified_kind.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: session_id.map(ToString::to_string),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_script_event(
        &self,
        enforced: bool,
        reason: &str,
        method: &str,
        script_identity_name: &str,
        claimed_name: Option<&str>,
        claimed_kind: Option<Kind>,
        classification_basis: &str,
        peer: &PeerCredentialsSummary,
    ) {
        let event_kind = if enforced {
            IdentityAuditEventKind::ScriptAttributed
        } else {
            IdentityAuditEventKind::ScriptWouldAttribute
        };
        let claimed_kind_str = claimed_kind.map(contract_kind_label);
        if enforced {
            tracing::info!(
                target: "nexus::auth",
                gap = "script_identity",
                reason,
                method,
                enforced = true,
                script_identity = script_identity_name,
                script_path = ?peer.script_path,
                script_sha256 = ?peer.script_sha256,
                pid = ?peer.pid,
                uid = ?peer.uid,
                systemd_unit = ?peer.systemd_unit,
                claimed_name = ?claimed_name,
                claimed_kind = ?claimed_kind_str,
                classification_basis,
                "auth.script.attributed"
            );
        } else {
            tracing::warn!(
                target: "nexus::auth",
                gap = "script_identity",
                reason,
                method,
                enforced = false,
                script_identity = script_identity_name,
                script_path = ?peer.script_path,
                script_sha256 = ?peer.script_sha256,
                pid = ?peer.pid,
                uid = ?peer.uid,
                systemd_unit = ?peer.systemd_unit,
                claimed_name = ?claimed_name,
                claimed_kind = ?claimed_kind_str,
                classification_basis,
                "auth.script.would_attribute"
            );
        }
        self.push(IdentityAuditEvent {
            event_kind,
            gap: "script_identity".to_string(),
            reason: reason.to_string(),
            method: method.to_string(),
            enforced,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: claimed_kind_str.map(ToString::to_string),
            verified_kind: VerifiedSenderKind::System.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: Some(script_identity_name.to_string()),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_mint_event(
        &self,
        enforced: bool,
        reason: &str,
        method: &str,
        claimed_name: Option<&str>,
        claimed_kind: Option<Kind>,
        verified_kind: VerifiedSenderKind,
        classification_basis: &str,
        session_id: Option<&str>,
        peer: &PeerCredentialsSummary,
    ) {
        let event_kind = if enforced {
            IdentityAuditEventKind::MintDenied
        } else {
            IdentityAuditEventKind::MintWouldDeny
        };
        let claimed_kind_str = claimed_kind.map(contract_kind_label);
        if enforced {
            tracing::warn!(
                target: "nexus::auth",
                gap = "session_mint",
                reason,
                method,
                enforced = true,
                pid = ?peer.pid,
                uid = ?peer.uid,
                claimed_name = ?claimed_name,
                claimed_kind = ?claimed_kind_str,
                verified_kind = verified_kind.as_str(),
                classification_basis,
                session_id = ?session_id,
                "auth.mint.denied"
            );
        } else {
            tracing::warn!(
                target: "nexus::auth",
                gap = "session_mint",
                reason,
                method,
                enforced = false,
                pid = ?peer.pid,
                uid = ?peer.uid,
                claimed_name = ?claimed_name,
                claimed_kind = ?claimed_kind_str,
                verified_kind = verified_kind.as_str(),
                classification_basis,
                session_id = ?session_id,
                "auth.mint.would_deny"
            );
        }
        self.push(IdentityAuditEvent {
            event_kind,
            gap: "session_mint".to_string(),
            reason: reason.to_string(),
            method: method.to_string(),
            enforced,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: claimed_kind_str.map(ToString::to_string),
            verified_kind: verified_kind.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: session_id.map(ToString::to_string),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }

    fn push(&self, event: IdentityAuditEvent) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match event.event_kind {
            IdentityAuditEventKind::WouldDeny => {
                guard.counts.would_deny += 1;
                *guard
                    .counts
                    .would_deny_by_reason
                    .entry(event.reason.clone())
                    .or_insert(0) += 1;
            }
            IdentityAuditEventKind::Denied => guard.counts.denied += 1,
            IdentityAuditEventKind::ProvenanceWouldChange => {
                guard.counts.provenance_would_change += 1
            }
            IdentityAuditEventKind::ProvenanceEnforced => guard.counts.provenance_enforced += 1,
            IdentityAuditEventKind::ScriptWouldAttribute => {
                guard.counts.script_would_attribute += 1
            }
            IdentityAuditEventKind::ScriptAttributed => guard.counts.script_attributed += 1,
            IdentityAuditEventKind::MintWouldDeny => {
                guard.counts.mint_would_deny += 1;
                *guard
                    .counts
                    .mint_would_deny_by_reason
                    .entry(event.reason.clone())
                    .or_insert(0) += 1;
            }
            IdentityAuditEventKind::MintDenied => guard.counts.mint_denied += 1,
        }
        if guard.events.len() >= MAX_AUDIT_RING_EVENTS {
            guard.events.pop_front();
        }
        guard.events.push_back(event);
    }

    /// Record a session-mint signing failure so daemon health visibly surfaces it while
    /// enforcement is still in log-only mode.
    pub fn record_mint_warning(&self, reason: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.counts.mint_warnings += 1;
        *guard
            .counts
            .mint_warning_reasons
            .entry(reason.to_string())
            .or_insert(0) += 1;
    }

    pub fn begin_request<'a>(&'a self) -> AuthShadowBatch<'a> {
        AuthShadowBatch {
            auditor: self,
            findings: Vec::new(),
            method: None,
            claimed_name: None,
            claimed_kind: None,
            verified_kind: None,
            classification_basis: None,
            session_id: None,
            script_identity: None,
            peer: None,
        }
    }

    pub fn snapshot(&self, limit: usize) -> IdentityAuditSnapshot {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cap = limit.clamp(1, MAX_AUDIT_RING_EVENTS);
        let events = guard
            .events
            .iter()
            .rev()
            .take(cap)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        IdentityAuditSnapshot {
            counts: guard.counts.clone(),
            events,
        }
    }
}

struct AuthShadowFinding {
    event: &'static str,
    gap: String,
    reason: String,
}

/// Per-IPC-request collector that collapses multiple log-only shadow WARNs (`would_deny`,
/// `would_change`, `would_attribute`, `mint.would_deny`) into a single `auth.shadow.summary`
/// WARN line on drop while preserving every per-gap counter and ring-buffer entry in
/// [`ProcessIdentityAuditor`] and emitting enforced decisions immediately (T-2061).
pub struct AuthShadowBatch<'a> {
    auditor: &'a ProcessIdentityAuditor,
    findings: Vec<AuthShadowFinding>,
    method: Option<String>,
    claimed_name: Option<String>,
    claimed_kind: Option<&'static str>,
    verified_kind: Option<&'static str>,
    classification_basis: Option<String>,
    session_id: Option<String>,
    script_identity: Option<String>,
    peer: Option<PeerCredentialsSummary>,
}

impl AuthShadowBatch<'_> {
    #[allow(clippy::too_many_arguments)]
    fn record_shadow_metadata(
        &mut self,
        method: &str,
        claimed_name: Option<&str>,
        claimed_kind: Option<&'static str>,
        verified_kind: &'static str,
        classification_basis: &str,
        session_id: Option<&str>,
        script_identity: Option<&str>,
        peer: &PeerCredentialsSummary,
    ) {
        if self.method.is_none() {
            self.method = Some(method.to_string());
        }
        if self.claimed_name.is_none() {
            self.claimed_name = claimed_name.map(ToString::to_string);
        }
        if self.claimed_kind.is_none() {
            self.claimed_kind = claimed_kind;
        }
        if self.verified_kind.is_none() {
            self.verified_kind = Some(verified_kind);
        }
        if self.classification_basis.is_none() {
            self.classification_basis = Some(classification_basis.to_string());
        }
        if self.session_id.is_none() {
            self.session_id = session_id.map(ToString::to_string);
        }
        if self.script_identity.is_none() {
            self.script_identity = script_identity.map(ToString::to_string);
        }
        if self.peer.is_none() {
            self.peer = Some(peer.clone());
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_gate_event(
        &mut self,
        enforced: bool,
        gap: &str,
        reason: &str,
        method: &str,
        claimed_name: Option<&str>,
        claimed_kind: Option<Kind>,
        verified_kind: VerifiedSenderKind,
        classification_basis: &str,
        session_id: Option<&str>,
        peer: &PeerCredentialsSummary,
    ) {
        if enforced {
            self.auditor.record_gate_event(
                true,
                gap,
                reason,
                method,
                claimed_name,
                claimed_kind,
                verified_kind,
                classification_basis,
                session_id,
                peer,
            );
            return;
        }
        let claimed_kind_str = claimed_kind.map(contract_kind_label);
        self.record_shadow_metadata(
            method,
            claimed_name,
            claimed_kind_str,
            verified_kind.as_str(),
            classification_basis,
            session_id,
            None,
            peer,
        );
        self.findings.push(AuthShadowFinding {
            event: "auth.identity.would_deny",
            gap: gap.to_string(),
            reason: reason.to_string(),
        });
        self.auditor.push(IdentityAuditEvent {
            event_kind: IdentityAuditEventKind::WouldDeny,
            gap: gap.to_string(),
            reason: reason.to_string(),
            method: method.to_string(),
            enforced: false,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: claimed_kind_str.map(ToString::to_string),
            verified_kind: verified_kind.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: session_id.map(ToString::to_string),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_provenance_event(
        &mut self,
        enforced: bool,
        method: &str,
        claimed_name: Option<&str>,
        claimed_kind: Kind,
        verified_kind: VerifiedSenderKind,
        classification_basis: &str,
        session_id: Option<&str>,
        peer: &PeerCredentialsSummary,
    ) {
        if enforced {
            self.auditor.record_provenance_event(
                true,
                method,
                claimed_name,
                claimed_kind,
                verified_kind,
                classification_basis,
                session_id,
                peer,
            );
            return;
        }
        let claimed_str = contract_kind_label(claimed_kind);
        self.record_shadow_metadata(
            method,
            claimed_name,
            Some(claimed_str),
            verified_kind.as_str(),
            classification_basis,
            session_id,
            None,
            peer,
        );
        self.findings.push(AuthShadowFinding {
            event: "auth.provenance.would_change",
            gap: "provenance_kind".to_string(),
            reason: "verified_sender_kind_mismatch".to_string(),
        });
        self.auditor.push(IdentityAuditEvent {
            event_kind: IdentityAuditEventKind::ProvenanceWouldChange,
            gap: "provenance_kind".to_string(),
            reason: "verified_sender_kind_mismatch".to_string(),
            method: method.to_string(),
            enforced: false,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: Some(claimed_str.to_string()),
            verified_kind: verified_kind.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: session_id.map(ToString::to_string),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_script_event(
        &mut self,
        enforced: bool,
        reason: &str,
        method: &str,
        script_identity_name: &str,
        claimed_name: Option<&str>,
        claimed_kind: Option<Kind>,
        classification_basis: &str,
        peer: &PeerCredentialsSummary,
    ) {
        if enforced {
            self.auditor.record_script_event(
                true,
                reason,
                method,
                script_identity_name,
                claimed_name,
                claimed_kind,
                classification_basis,
                peer,
            );
            return;
        }
        let claimed_kind_str = claimed_kind.map(contract_kind_label);
        self.record_shadow_metadata(
            method,
            claimed_name,
            claimed_kind_str,
            VerifiedSenderKind::System.as_str(),
            classification_basis,
            Some(script_identity_name),
            Some(script_identity_name),
            peer,
        );
        self.findings.push(AuthShadowFinding {
            event: "auth.script.would_attribute",
            gap: "script_identity".to_string(),
            reason: reason.to_string(),
        });
        self.auditor.push(IdentityAuditEvent {
            event_kind: IdentityAuditEventKind::ScriptWouldAttribute,
            gap: "script_identity".to_string(),
            reason: reason.to_string(),
            method: method.to_string(),
            enforced: false,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: claimed_kind_str.map(ToString::to_string),
            verified_kind: VerifiedSenderKind::System.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: Some(script_identity_name.to_string()),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_mint_event(
        &mut self,
        enforced: bool,
        reason: &str,
        method: &str,
        claimed_name: Option<&str>,
        claimed_kind: Option<Kind>,
        verified_kind: VerifiedSenderKind,
        classification_basis: &str,
        session_id: Option<&str>,
        peer: &PeerCredentialsSummary,
    ) {
        if enforced {
            self.auditor.record_mint_event(
                true,
                reason,
                method,
                claimed_name,
                claimed_kind,
                verified_kind,
                classification_basis,
                session_id,
                peer,
            );
            return;
        }
        let claimed_kind_str = claimed_kind.map(contract_kind_label);
        self.record_shadow_metadata(
            method,
            claimed_name,
            claimed_kind_str,
            verified_kind.as_str(),
            classification_basis,
            session_id,
            None,
            peer,
        );
        self.findings.push(AuthShadowFinding {
            event: "auth.mint.would_deny",
            gap: "session_mint".to_string(),
            reason: reason.to_string(),
        });
        self.auditor.push(IdentityAuditEvent {
            event_kind: IdentityAuditEventKind::MintWouldDeny,
            gap: "session_mint".to_string(),
            reason: reason.to_string(),
            method: method.to_string(),
            enforced: false,
            claimed_name: claimed_name.map(ToString::to_string),
            claimed_kind: claimed_kind_str.map(ToString::to_string),
            verified_kind: verified_kind.as_str().to_string(),
            classification_basis: classification_basis.to_string(),
            session_id: session_id.map(ToString::to_string),
            peer: peer.clone(),
            timestamp_ms: now(),
        });
    }
}

impl Drop for AuthShadowBatch<'_> {
    fn drop(&mut self) {
        if self.findings.is_empty() {
            return;
        }
        let peer = self.peer.as_ref();
        let count = self.findings.len();
        let events = self
            .findings
            .iter()
            .map(|f| f.event)
            .collect::<Vec<_>>()
            .join(",");
        let gaps = self
            .findings
            .iter()
            .map(|f| f.gap.as_str())
            .collect::<Vec<_>>()
            .join(",");
        let reasons = self
            .findings
            .iter()
            .map(|f| f.reason.as_str())
            .collect::<Vec<_>>()
            .join(",");
        let summary_key = AuthShadowSummaryKey {
            claimed_name: self.claimed_name.clone().unwrap_or_default(),
            method: self.method.clone().unwrap_or_default(),
            verified_kind: self.verified_kind.unwrap_or("unknown"),
            gaps: gaps.clone(),
        };
        let Some((suppressed_count, window_secs)) = self
            .auditor
            .should_emit_shadow_summary(summary_key, std::time::Instant::now())
        else {
            return;
        };
        tracing::warn!(
            target: "nexus::auth",
            count,
            suppressed_count,
            window_secs,
            events = %events,
            gaps = %gaps,
            reasons = %reasons,
            method = self.method.as_deref().unwrap_or(""),
            enforced = false,
            pid = ?peer.and_then(|p| p.pid),
            uid = ?peer.and_then(|p| p.uid),
            exe = ?peer.and_then(|p| p.exe.as_deref()),
            comm = ?peer.and_then(|p| p.comm.as_deref()),
            systemd_unit = ?peer.and_then(|p| p.systemd_unit.as_deref()),
            cgroup_scope = ?peer.and_then(|p| p.cgroup_scope.as_deref()),
            harness_ancestor = ?peer.and_then(|p| p.harness_ancestor.as_deref()),
            has_tty = ?peer.and_then(|p| p.has_tty),
            is_foreground_tty = ?peer.and_then(|p| p.is_foreground_tty),
            claimed_name = ?self.claimed_name.as_deref(),
            claimed_kind = ?self.claimed_kind,
            verified_kind = self.verified_kind.unwrap_or("unknown"),
            classification_basis = self.classification_basis.as_deref().unwrap_or(""),
            session_id = ?self.session_id.as_deref(),
            script_identity = ?self.script_identity.as_deref(),
            script_path = ?peer.and_then(|p| p.script_path.as_deref()),
            script_sha256 = ?peer.and_then(|p| p.script_sha256.as_deref()),
            "auth.shadow.summary"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_has_all_switches_on() {
        let p = ProcessIdentityPolicy::default();
        assert!(p.enforce_process_ancestry);
        assert!(p.enforce_session_key_proof);
        assert!(p.enforce_operator_tty);
        assert!(p.enforce_provenance_kind);
        assert!(p.enforce_script_identity);
        assert!(p.enforce_script_envelope);
        assert!(p.enforce_session_mint);
        assert!(p.enforce_session_succession);
        assert!(p.enforce_fork_isolation);
        assert!(p.enforce_workspace_cwd);

        let off = ProcessIdentityPolicy::log_only();
        assert!(!off.enforce_process_ancestry);
        assert!(!off.enforce_session_key_proof);
        assert!(!off.enforce_operator_tty);
        assert!(!off.enforce_provenance_kind);
        assert!(!off.enforce_script_identity);
        assert!(!off.enforce_script_envelope);
        assert!(!off.enforce_session_mint);
        assert!(!off.enforce_session_succession);
        assert!(!off.enforce_fork_isolation);
        assert!(!off.enforce_workspace_cwd);

        // Partial policy JSON keeps omitted fields enabled while honoring explicit false.
        let parsed: ProcessIdentityPolicy =
            serde_json::from_str(r#"{"enforceOperatorTty": false}"#).unwrap();
        assert!(!parsed.enforce_operator_tty);
        assert!(parsed.enforce_process_ancestry);
        assert!(parsed.enforce_session_key_proof);
        assert!(parsed.enforce_provenance_kind);
        assert!(parsed.enforce_script_identity);
        assert!(parsed.enforce_script_envelope);
        assert!(parsed.enforce_session_mint);
        assert!(parsed.enforce_session_succession);
        assert!(parsed.enforce_fork_isolation);
        assert!(parsed.enforce_workspace_cwd);
    }

    #[test]
    fn patch_covers_all_ten_switches() {
        let empty = ProcessIdentityPolicyPatch::default();
        assert!(empty.is_empty());
        assert!(!empty.enables_any(&ProcessIdentityPolicy::log_only()));

        let patch: ProcessIdentityPolicyPatch = serde_json::from_str(
            r#"{"enforceScriptIdentity": true, "enforceWorkspaceCwd": false}"#,
        )
        .unwrap();
        assert!(!patch.is_empty());
        assert!(patch.enables_any(&ProcessIdentityPolicy::log_only()));
        assert!(!patch.enables_any(&ProcessIdentityPolicy::default()));

        let applied = patch.apply(ProcessIdentityPolicy::default());
        assert!(applied.enforce_script_identity);
        assert!(!applied.enforce_workspace_cwd);
        assert!(applied.enforce_session_mint);
    }

    #[test]
    fn each_env_switch_rolls_back_only_itself() {
        let missing = std::path::Path::new("/nonexistent/nexus-home-policy-test");
        let vars: [(&str, fn(&ProcessIdentityPolicy) -> bool); 10] = [
            ("NEXUS_ENFORCE_PROCESS_ANCESTRY", |p| p.enforce_process_ancestry),
            ("NEXUS_ENFORCE_SESSION_KEY_PROOF", |p| p.enforce_session_key_proof),
            ("NEXUS_ENFORCE_OPERATOR_TTY", |p| p.enforce_operator_tty),
            ("NEXUS_ENFORCE_PROVENANCE_KIND", |p| p.enforce_provenance_kind),
            ("NEXUS_ENFORCE_SCRIPT_IDENTITY", |p| p.enforce_script_identity),
            ("NEXUS_ENFORCE_SCRIPT_ENVELOPE", |p| p.enforce_script_envelope),
            ("NEXUS_ENFORCE_SESSION_MINT", |p| p.enforce_session_mint),
            ("NEXUS_ENFORCE_SESSION_SUCCESSION", |p| p.enforce_session_succession),
            ("NEXUS_ENFORCE_FORK_ISOLATION", |p| p.enforce_fork_isolation),
            ("NEXUS_ENFORCE_WORKSPACE_CWD", |p| p.enforce_workspace_cwd),
        ];
        for (target_var, getter) in vars {
            let get_env = |name: &str| (name == target_var).then(|| "0".to_string());
            let loaded = ProcessIdentityPolicy::load_with_env(missing, get_env);
            let overrides = ProcessIdentityPolicy::env_overrides_with(get_env);
            assert!(!overrides.is_empty(), "{target_var} should appear in env_overrides");
            assert!(!getter(&loaded), "{target_var}=0 must disable its switch");
            for (other_var, other_getter) in vars {
                if other_var != target_var {
                    assert!(
                        other_getter(&loaded),
                        "{target_var}=0 must not disable {other_var}"
                    );
                }
            }
        }
    }

    #[test]
    fn upgrade_distinguishes_legacy_unreadable_explicit_and_env_override() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(POLICY_FILENAME);

        // 1. Absent file -> all on.
        let absent = ProcessIdentityPolicy::load_persisted(dir.path());
        assert_eq!(absent.persisted, ProcessIdentityPolicy::default());
        assert!(!absent.legacy_policy_ignored);
        assert!(!absent.unreadable_policy);
        assert!(absent.persisted.disabled_gates().is_empty());

        // 2. Corrupt/unreadable file -> all on, flagged unreadable.
        std::fs::write(&path, b"{not valid json").unwrap();
        let corrupt = ProcessIdentityPolicy::load_persisted(dir.path());
        assert_eq!(corrupt.persisted, ProcessIdentityPolicy::default());
        assert!(corrupt.unreadable_policy);
        assert!(!corrupt.legacy_policy_ignored);

        // 3. Legacy 0.3.9 file without schemaVersion -> reset to all on, reported visibly.
        let legacy_json = serde_json::json!({
            "enforceProcessAncestry": true,
            "enforceSessionKeyProof": false,
            "enforceOperatorTty": false,
            "enforceProvenanceKind": false,
            "enforceScriptIdentity": false,
            "enforceScriptEnvelope": false,
            "enforceSessionMint": false,
            "enforceSessionSuccession": false,
            "enforceForkIsolation": false,
            "enforceWorkspaceCwd": false
        });
        std::fs::write(&path, serde_json::to_vec(&legacy_json).unwrap()).unwrap();
        let legacy = ProcessIdentityPolicy::load_persisted(dir.path());
        assert_eq!(legacy.persisted, ProcessIdentityPolicy::default());
        assert!(legacy.legacy_policy_ignored);
        assert_eq!(legacy.legacy_disabled_gates.len(), 9);

        // 4. Explicit current policy (schemaVersion: 2) preserves disabled switch visibly.
        let current = ProcessIdentityPolicy {
            enforce_operator_tty: false,
            ..ProcessIdentityPolicy::default()
        };
        current.save_atomic(dir.path()).unwrap();
        let reloaded = ProcessIdentityPolicy::load_persisted(dir.path());
        assert!(!reloaded.legacy_policy_ignored);
        assert!(!reloaded.persisted.enforce_operator_tty);
        assert!(reloaded.persisted.enforce_session_mint);
        assert_eq!(reloaded.persisted.disabled_gates(), vec!["enforceOperatorTty"]);

        // 5. Temporary env override applied on top of persisted policy does not mutate persisted.
        let patch: ProcessIdentityPolicyPatch =
            serde_json::from_str(r#"{"enforceWorkspaceCwd": false}"#).unwrap();
        let env_fn = |name: &str| {
            (name == "NEXUS_ENFORCE_SESSION_MINT").then(|| "0".to_string())
        };
        let next_persisted = patch.apply(reloaded.persisted);
        next_persisted.save_atomic(dir.path()).unwrap();
        let effective = ProcessIdentityPolicy::env_overrides_with(env_fn).apply(next_persisted);
        assert!(!effective.enforce_session_mint);
        assert!(!effective.enforce_workspace_cwd);
        let after = ProcessIdentityPolicy::load_persisted(dir.path());
        assert!(
            after.persisted.enforce_session_mint,
            "temporary env rollback must not be persisted by unrelated edits"
        );
        assert!(!after.persisted.enforce_workspace_cwd);
    }

    #[test]
    fn verified_sender_kind_distinguishes_systemd_scripts_agents_and_interactive_human() {
        // Systemd user timer/service -> System
        let systemd = PeerCredentialsSummary {
            pid: Some(200),
            uid: Some(1000),
            systemd_unit: Some("triage-review-check-reminder.service".into()),
            has_tty: Some(false),
            is_foreground_tty: Some(false),
            ..Default::default()
        };
        assert_eq!(
            classify_verified_sender_kind(&systemd, VerifiedClassificationInputs::default()),
            (VerifiedSenderKind::System, "systemd_unit")
        );
        assert_eq!(
            check_operator_tty_reason(&systemd),
            Some("systemd_unit_operator_fallback")
        );

        // Non-TTY background script (e.g. notify-install.sh) -> System
        let script = PeerCredentialsSummary {
            pid: Some(201),
            uid: Some(1000),
            comm: Some("notify-install.sh".into()),
            has_tty: Some(false),
            is_foreground_tty: Some(false),
            ..Default::default()
        };
        assert_eq!(
            classify_verified_sender_kind(&script, VerifiedClassificationInputs::default()),
            (VerifiedSenderKind::System, "non_tty_local_process")
        );
        assert_eq!(check_operator_tty_reason(&script), Some("no_controlling_tty"));

        // Script run INSIDE the operator's foreground terminal (12-20 notify-install.sh incident!) -> System!
        let fg_script = PeerCredentialsSummary {
            pid: Some(205),
            uid: Some(1000),
            comm: Some("nexus".into()),
            has_tty: Some(true),
            is_foreground_tty: Some(true),
            parent_pid: Some(204),
            parent_comm: Some("bash".into()),
            parent_is_interactive_shell: Some(false),
            script_path: Some("/home/owner/.local/state/triage-tools/notify-install.sh".into()),
            ..Default::default()
        };
        assert_eq!(
            classify_verified_sender_kind(&fg_script, VerifiedClassificationInputs::default()),
            (VerifiedSenderKind::System, "script_parent")
        );
        assert_eq!(
            check_operator_tty_reason(&fg_script),
            Some("non_interactive_shell_parent")
        );

        // Managed agent scope -> Agent
        let agent = PeerCredentialsSummary {
            pid: Some(202),
            uid: Some(1000),
            cgroup_scope: Some("nexus-acp-kernel-100-1.scope".into()),
            has_tty: Some(false),
            is_foreground_tty: Some(false),
            ..Default::default()
        };
        assert_eq!(
            classify_verified_sender_kind(&agent, VerifiedClassificationInputs::default()),
            (VerifiedSenderKind::Agent, "managed_agent_scope")
        );

        // Human operator in an interactive foreground terminal (parent is interactive bash) -> HumanOperator!
        let operator_peer = PeerCredentialsSummary {
            pid: Some(203),
            uid: Some(1000),
            comm: Some("nexus".into()),
            has_tty: Some(true),
            is_foreground_tty: Some(true),
            parent_pid: Some(199),
            parent_comm: Some("bash".into()),
            parent_is_interactive_shell: Some(true),
            ..Default::default()
        };
        assert_eq!(
            classify_verified_sender_kind(&operator_peer, VerifiedClassificationInputs::default()),
            (VerifiedSenderKind::HumanOperator, "interactive_foreground_shell")
        );
        assert_eq!(check_operator_tty_reason(&operator_peer), None);
    }

    #[test]
    fn auth_shadow_batch_collapses_four_warns_into_one_summary_and_preserves_counts() {
        use std::sync::{Arc, Mutex};
        use tracing::field::{Field, Visit};

        #[derive(Default)]
        struct Capture(Arc<Mutex<Vec<(String, String, String)>>>);

        struct MsgVisitor {
            message: String,
            gaps: String,
            reasons: String,
        }
        impl Visit for MsgVisitor {
            fn record_str(&mut self, field: &Field, value: &str) {
                match field.name() {
                    "message" => self.message = value.to_string(),
                    "gaps" => self.gaps = value.to_string(),
                    "reasons" => self.reasons = value.to_string(),
                    _ => {}
                }
            }
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                match field.name() {
                    "message" => self.message = format!("{value:?}").trim_matches('"').to_string(),
                    "gaps" => self.gaps = format!("{value:?}").trim_matches('"').to_string(),
                    "reasons" => self.reasons = format!("{value:?}").trim_matches('"').to_string(),
                    _ => {}
                }
            }
        }

        impl tracing::Subscriber for Capture {
            fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
                meta.target() == "nexus::auth"
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                if event.metadata().target() != "nexus::auth" {
                    return;
                }
                let mut v = MsgVisitor {
                    message: String::new(),
                    gaps: String::new(),
                    reasons: String::new(),
                };
                event.record(&mut v);
                self.0.lock().unwrap().push((v.message, v.gaps, v.reasons));
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = Capture(captured.clone());
        let auditor = ProcessIdentityAuditor::new();
        let peer = PeerCredentialsSummary {
            pid: Some(4242),
            uid: Some(1000),
            systemd_unit: Some("box-outbox-relay.service".into()),
            ..Default::default()
        };

        tracing::subscriber::with_default(subscriber, || {
            // 1. Empty batch emits zero lines.
            {
                let _empty = auditor.begin_request();
            }
            assert!(captured.lock().unwrap().is_empty());

            // 2. Four shadow findings in one request emit exactly ONE `auth.shadow.summary` WARN.
            {
                let mut batch = auditor.begin_request();
                batch.record_gate_event(
                    false,
                    "process_ancestry",
                    "missing_or_stopped_root",
                    "command:\"inbox.subscription_next\"",
                    Some("box-outbox"),
                    Some(Kind::Agent),
                    VerifiedSenderKind::System,
                    "systemd_unit",
                    Some("s_box"),
                    &peer,
                );
                batch.record_gate_event(
                    false,
                    "session_key_proof",
                    "bare_client_key_without_session_proof",
                    "command:\"inbox.subscription_next\"",
                    Some("box-outbox"),
                    Some(Kind::Agent),
                    VerifiedSenderKind::System,
                    "systemd_unit",
                    Some("s_box"),
                    &peer,
                );
                batch.record_mint_event(
                    false,
                    "unminted_session",
                    "command:\"inbox.subscription_next\"",
                    Some("box-outbox"),
                    Some(Kind::Agent),
                    VerifiedSenderKind::System,
                    "systemd_unit",
                    Some("s_box"),
                    &peer,
                );
                batch.record_provenance_event(
                    false,
                    "command:\"inbox.subscription_next\"",
                    Some("box-outbox"),
                    Kind::Agent,
                    VerifiedSenderKind::System,
                    "systemd_unit",
                    Some("s_box"),
                    &peer,
                );
            }

            // 3. Enforced denial emits immediately and does not emit an extra shadow summary.
            {
                let mut batch = auditor.begin_request();
                batch.record_gate_event(
                    true,
                    "process_ancestry",
                    "not_descendant",
                    "whoami",
                    Some("triage"),
                    Some(Kind::Agent),
                    VerifiedSenderKind::Agent,
                    "managed_agent_scope",
                    Some("s_triage"),
                    &peer,
                );
            }
        });

        let events = captured.lock().unwrap().clone();
        assert_eq!(events.len(), 2, "expected 1 shadow summary + 1 enforced denial, got {events:?}");
        assert_eq!(events[0].0, "auth.shadow.summary");
        assert_eq!(
            events[0].1,
            "process_ancestry,session_key_proof,session_mint,provenance_kind"
        );
        assert_eq!(
            events[0].2,
            "missing_or_stopped_root,bare_client_key_without_session_proof,unminted_session,verified_sender_kind_mismatch"
        );
        assert_eq!(events[1].0, "auth.identity.denied");

        let snap = auditor.snapshot(16);
        assert_eq!(snap.counts.would_deny, 2);
        assert_eq!(snap.counts.mint_would_deny, 1);
        assert_eq!(snap.counts.provenance_would_change, 1);
        assert_eq!(snap.counts.denied, 1);
        assert_eq!(snap.events.len(), 5);
    }

    #[test]
    fn auth_shadow_summary_aggregates_repeated_requests_and_flushes_on_window_or_cap() {
        let auditor = ProcessIdentityAuditor::new();
        let start = std::time::Instant::now();
        let key = AuthShadowSummaryKey {
            claimed_name: "lens".into(),
            method: "bus.send".into(),
            verified_kind: "system",
            gaps: "operator_tty,script_identity,provenance_kind".into(),
        };

        // First occurrence emits immediately (suppressed_count=0).
        assert_eq!(
            auditor.should_emit_shadow_summary(key.clone(), start),
            Some((0, 0))
        );

        // Next 352 occurrences within 59s are suppressed (simulating 353 calls/min = 5.9/s).
        for i in 1..353u64 {
            let t = start + std::time::Duration::from_millis(i * 160);
            assert_eq!(
                auditor.should_emit_shadow_summary(key.clone(), t),
                None,
                "repeat #{i} within 60s window must be suppressed"
            );
        }

        // At 60s, the next occurrence flushes the aggregated count in a single WARN row.
        assert_eq!(
            auditor.should_emit_shadow_summary(
                key.clone(),
                start + std::time::Duration::from_secs(60),
            ),
            Some((353, 60))
        );

        // Distinct caller/method key emits immediately without waiting on the first key's window.
        let other_key = AuthShadowSummaryKey {
            claimed_name: "box-outbox".into(),
            method: "command:\"inbox.subscription_next\"".into(),
            verified_kind: "system",
            gaps: "process_ancestry,session_key_proof".into(),
        };
        assert_eq!(
            auditor.should_emit_shadow_summary(other_key, start + std::time::Duration::from_secs(1)),
            Some((0, 0))
        );
    }
}
