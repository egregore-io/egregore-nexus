//! External non-Nexus holder detection and sole-owner automatic takeover (T-1864).
//!
//! ## Supported Harnesses & Exact Identity Signal Table (Invariant: NEVER substrings!)
//!
//! Takeover supports **exactly 3 harnesses** (`claude`, `codex`, `agy`). Any other harness is
//! unsupported and refused cleanly without killing any process.
//!
//! | Harness | Exact Identity Signal (never substrings) | Shared Daemon / Ambiguity Policy |
//! |---|---|---|
//! | `claude` | 1. Live exact CLI flag value (`--session-id <EXACT>`, `--resume <EXACT>`, `-r <EXACT>`, strictly before `--`), OR<br>2. Live open FD pointing to the exact canonical transcript file (`expected_transcript_path` or exact basename `<native_session_id>.jsonl`), OR<br>3. Birth-identity-fenced `SessionStart` hook payload (`bridge/hooks.jsonl`) matching exact `session_id`, `pid`, AND kernel `starttime_ticks` (optional `cmdline_digest`) recorded at bind time, with no contradicting live CLI/FD. A historical hook `pid` without `starttime_ticks` is NEVER accepted alone. | `claude.exe daemon run` is NEVER matched directly (even with a matching FD). `claude bg-pty-host` is NEVER matched by 8-char `/pty/<prefix>.sock` alone; only included when verified `ppid` of an exact-matched `claude.exe` holder with matching UUID prefix and zero unrelated children. Orphan transient `daemon run` + idle `bg-spare`s are included ONLY when all non-spare children belong to the exact-matched set and zero excluded Nexus PIDs share the daemon. Helper exclusivity is re-verified against live `/proc` children before BOTH `SIGTERM` and `SIGKILL`. Fail closed on ambiguity. |
//! | `agy` (`antigravity`) | Exact argv token immediately following `--conversation` (or `--conversation=<EXACT>`), stopping at `--`. Never a substring in argv/prompt text. | Fail closed on ambiguity. |
//! | `codex` | Live open FD pointing to the exact full rollout file path (`expected_rollout_path`, canonicalized), OR a birth-identity-fenced app-server thread registry binding (`pid` + `starttime_ticks`, never a bare historical persisted `app_server_pid`) with no contradicting live rollout FD. Never argv substrings. | Fail closed on ambiguity. |
//! | All others | Unsupported — refused cleanly with a clear reason; nothing is scanned or killed. | Fail closed. |
//!
//! ## Process-Lifetime Fencing (Linux)
//!
//! Every detected holder records a [`ProcessIdentityFence`] (`pid`, `/proc/<pid>/stat` field 22
//! `starttime_ticks`, and `cmdline_digest`). Before sending `SIGTERM` or escalating to `SIGKILL`:
//! 1. Open a Linux `pidfd` (`SYS_pidfd_open`) for `holder.pid`.
//! 2. AFTER opening `pidfd` (eliminating TOCTOU), re-verify `starttime_ticks`, `cmdline_digest`,
//!    and exact per-harness identity proof against `/proc/<pid>`.
//! 3. Send `SIGTERM` via `SYS_pidfd_send_signal` (never raw numeric `kill(pid)`).
//! 4. Before escalating to `SIGKILL`, re-verify `starttime_ticks` + `cmdline_digest` + exact
//!    identity proof: if PID was reused (`starttime_ticks` changed) return cleanly without
//!    `SIGKILL`; if the same process changed session/cmdline refuse `SIGKILL` with an error!

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nexus_common::sha256_hex;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ports::ContractError;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_store::types::SessionRow;
use serde::{Deserialize, Serialize};

use crate::daemon::AppState;

/// Exact prefix used in `ContractError::message` when an unregistered conversation is held by an
/// active interactive process and awaits either operator takeover or natural holder exit.
/// Both `is_non_terminal_revive_hold_error` and `nexus_dispatch` hold deliveries (never terminal).
pub const EXTERNAL_HOLDER_INTERACTIVE_HOLD_MESSAGE: &str =
    "external holder active in interactive terminal; awaiting takeover or exit";

/// Exact prefix used when external-holder detection encounters ambiguity and fails closed.
pub const EXTERNAL_HOLDER_AMBIGUOUS_MESSAGE: &str =
    "ambiguous external holder; refusing unsafe takeover";

/// Idle threshold (seconds) beyond which even a TTY-attached unregistered holder is treated as
/// stale/idle and taken over automatically.
pub const UNREGISTERED_HOLDER_IDLE_SECS: u64 = 60;

/// Grace period after SIGTERM before escalating to SIGKILL during safe holder stop.
pub const DEFAULT_HOLDER_STOP_GRACE: Duration = Duration::from_secs(3);

/// The 3 supported external-holder takeover harnesses (exact-signal contract).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupportedTakeoverHarness {
    Claude,
    Codex,
    Agy,
}

impl SupportedTakeoverHarness {
    /// Normalize a harness token into one of the 3 supported takeover harnesses, or `None` if
    /// takeover is unsupported for this harness.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "claude" | "claude-code" => Some(Self::Claude),
            "codex" => Some(Self::Codex),
            "agy" | "antigravity" => Some(Self::Agy),
            _ => None,
        }
    }

    pub fn canonical_name(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Agy => "agy",
        }
    }
}

/// Process-lifetime identity fence captured when a holder is discovered and re-verified before
/// both `SIGTERM` and `SIGKILL` escalation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessIdentityFence {
    pub pid: u32,
    /// Field 22 (`starttime`) from `/proc/<pid>/stat` (boot-relative clock ticks).
    pub starttime_ticks: u64,
    /// SHA-256 hex digest of the exact raw `/proc/<pid>/cmdline` bytes captured at scan time.
    pub cmdline_digest: String,
    /// Canonical `/proc/<pid>/exe` target when readable.
    #[serde(default)]
    pub exe_path: Option<String>,
}

/// Exact proof category that authorized identifying a process as a conversation holder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HolderProofKind {
    /// Claude `SessionStart` hook payload reported exact `session_id` and `pid`.
    ClaudeSessionStartHook,
    /// Claude exact CLI flag (`--session-id`, `--resume`, `-r`) value matched `native_session_id`.
    ClaudeExactCliFlag,
    /// Claude open FD pointed to the exact transcript `<session>.jsonl` file.
    ClaudeExactTranscriptFd,
    /// Verified Claude `bg-pty-host` parent wrapper owning ONLY the exact-matched `claude.exe`.
    ClaudeVerifiedBgPtyHost,
    /// Orphan transient Claude `daemon run` / idle `bg-spare` hosting ZERO unrelated sessions.
    ClaudeOrphanTransientDaemonOrSpare,
    /// Antigravity (`agy`) exact argv token following `--conversation`.
    AgyExactConversationArg,
    /// Codex open FD matched exact full rollout file path for `native_thread_id`.
    CodexExactRolloutFd,
    /// Codex app-server's own thread registry (`codex_runtime_state`) recorded this non-Nexus PID.
    CodexAppServerRegistry,
}

/// Snapshot of a non-Nexus process holding an agent's native conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHolderInfo {
    pub pid: u32,
    pub harness: String,
    pub command: String,
    pub terminal: Option<String>,
    pub interactive: bool,
    pub stale_or_idle: bool,
    pub native_session_id: String,
    pub proof: HolderProofKind,
    pub fence: ProcessIdentityFence,
}

/// Birth-identity-fenced PID recorded at bind / `SessionStart` time.
///
/// A bare historical numeric PID without `starttime_ticks` is NEVER accepted on its own because
/// the PID can be reused by a different Claude/Codex process BEFORE the holder scan runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedHolderPid {
    pub pid: u32,
    /// Required kernel process birth identity (`/proc/<pid>/stat` field 22) recorded when the
    /// session bound to this PID.
    pub starttime_ticks: u64,
    /// Optional SHA-256 hex digest of raw `/proc/<pid>/cmdline` captured at bind time.
    pub cmdline_digest: Option<String>,
}

/// Additional exact-proof context supplied to [`scan_external_holders_in_proc_checked`] and
/// [`verify_holder_fence_in_proc`].
#[derive(Debug, Clone, Default)]
pub struct HolderProofContext<'a> {
    /// Exact expected transcript (Claude) or rollout (Codex) file path.
    pub expected_file_path: Option<&'a Path>,
    /// Birth-fenced PID reported by Claude's `SessionStart` hook (`pid` + `starttime_ticks`).
    /// Legacy hooks with only a numeric `pid` MUST NOT populate this field.
    pub claude_hook_binding: Option<RecordedHolderPid>,
    /// Birth-fenced non-Nexus Codex app-server PID recorded in Codex's own thread registry
    /// (`pid` + `starttime_ticks`). Persisted `app_server_pid` without birth identity MUST NOT
    /// populate this field.
    pub codex_registry_binding: Option<RecordedHolderPid>,
    /// Nexus-owned / excluded PIDs that must NEVER be touched (also checked when revalidating
    /// Claude helper exclusivity before `SIGTERM` and `SIGKILL`).
    pub excluded_pids: Option<&'a HashSet<u32>>,
}

/// Ambiguity detected during external-holder scanning; callers MUST fail closed (never signal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HolderScanAmbiguity {
    pub reason: String,
}

impl std::fmt::Display for HolderScanAmbiguity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

/// Active interactive holder tracked for doctor / Lens / Gateway visibility.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveExternalHolderRecord {
    pub session_id: String,
    pub agent_id: Option<String>,
    pub agent_name: Option<String>,
    pub holder: ExternalHolderInfo,
    pub detected_at_ms: i64,
}

/// Policy decision for a detected non-Nexus holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolderDecision {
    AutoTakeover { reason: &'static str },
    AskOperatorTakeover,
}

/// Outcome of a process-lifetime-fenced stop attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopHolderOutcome {
    /// Target process exited cleanly after `SIGTERM` (or was already gone).
    StoppedGracefully,
    /// Target process required verified `SIGKILL` escalation through its `pidfd`.
    StoppedForced,
    /// Target process had already exited or its PID was reused (`starttime_ticks` changed);
    /// zero signals were sent to the replacement process.
    AlreadyExitedOrPidReused,
}

static ACTIVE_HOLDERS: OnceLock<Mutex<HashMap<String, ActiveExternalHolderRecord>>> =
    OnceLock::new();
static ACTIVE_WATCHERS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn holders_map() -> &'static Mutex<HashMap<String, ActiveExternalHolderRecord>> {
    ACTIVE_HOLDERS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn watchers_set() -> &'static Mutex<HashSet<String>> {
    ACTIVE_WATCHERS.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Read the active external holder record for a session, if any.
pub fn active_for_session(session_id: &SessionId) -> Option<ActiveExternalHolderRecord> {
    holders_map()
        .lock()
        .ok()
        .and_then(|map| map.get(&session_id.0).cloned())
}

/// Record an active external holder for a session.
pub fn record_active_holder(record: ActiveExternalHolderRecord) {
    if let Ok(mut map) = holders_map().lock() {
        map.insert(record.session_id.clone(), record);
    }
}

/// Clear any active external holder record for a session. Returns `true` if one existed.
pub fn clear_for_session(session_id: &SessionId) -> bool {
    holders_map()
        .lock()
        .ok()
        .and_then(|mut map| map.remove(&session_id.0))
        .is_some()
}

/// Decide whether Nexus takes over automatically or surfaces a one-click operator `Take over`.
///
/// - Registered identity -> ALWAYS `AutoTakeover` (sole-owner rule, no interactive exception).
/// - Unregistered conversation -> `AutoTakeover` when idle/stale, `AskOperatorTakeover` only when
///   attached to an active interactive user session.
pub fn decide_holder_action(
    registered_identity: bool,
    holder: &ExternalHolderInfo,
) -> HolderDecision {
    if registered_identity {
        HolderDecision::AutoTakeover {
            reason: "registered_identity_sole_owner",
        }
    } else if holder.stale_or_idle {
        HolderDecision::AutoTakeover {
            reason: "unregistered_idle_or_stale_holder",
        }
    } else {
        HolderDecision::AskOperatorTakeover
    }
}

/// Harness executable tokens matched against `/proc/<pid>/cmdline`.
fn cmdline_matches_harness(argv: &[String], harness: SupportedTakeoverHarness) -> bool {
    if argv.is_empty() {
        return false;
    }
    let tokens: &[&str] = match harness {
        SupportedTakeoverHarness::Claude => &["claude"],
        SupportedTakeoverHarness::Codex => &["codex"],
        SupportedTakeoverHarness::Agy => &["agy", "antigravity"],
    };
    let check_arg = |arg: &str| {
        let base_raw = Path::new(arg)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(arg)
            .to_ascii_lowercase();
        // Strip `.exe` so Linux native `claude.exe` matches `claude`.
        let base = base_raw.strip_suffix(".exe").unwrap_or(&base_raw);
        tokens
            .iter()
            .any(|t| base == *t || base.starts_with(&format!("{t}-")))
    };
    if check_arg(&argv[0]) {
        return true;
    }
    // Wrapper runtimes (`node /path/to/claude`, `env agy ...`)
    if argv.len() >= 2 {
        let first = Path::new(&argv[0])
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if matches!(
            first.as_str(),
            "node" | "nodejs" | "bun" | "deno" | "python" | "python3" | "env"
        ) && argv.iter().skip(1).take(3).any(|a| check_arg(a))
        {
            return true;
        }
    }
    false
}

/// Extract the 8-hex-char prefix of a UUID session id (used ONLY to cross-check a `bg-pty-host`
/// parent whose direct `claude.exe` child ALREADY passed exact full `native_session_id` proof).
fn claude_short_session_prefix(native_session_id: &str) -> Option<&str> {
    let prefix = native_session_id.split('-').next()?;
    if prefix.len() == 8 && prefix.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(prefix)
    } else {
        None
    }
}

fn is_claude_bg_pty_host(argv: &[String]) -> bool {
    argv.iter()
        .any(|a| a == "bg-pty-host" || a == "--bg-pty-host")
}

fn is_claude_bg_spare(argv: &[String]) -> bool {
    argv.iter().any(|a| a == "bg-spare" || a == "--bg-spare")
}

fn is_claude_daemon_run(argv: &[String]) -> bool {
    argv.windows(2).any(|w| w[0] == "daemon" && w[1] == "run")
}

fn is_claude_transient_daemon_run(argv: &[String]) -> bool {
    is_claude_daemon_run(argv)
        && argv
            .windows(2)
            .any(|w| w[0] == "--origin" && w[1] == "transient")
}

/// Exact CLI flag-value extraction stopping at `--`. NEVER matches substrings in prompt text!
fn argv_has_exact_flag_value(argv: &[String], flags: &[&str], expected: &str) -> bool {
    let mut i = 1;
    while i < argv.len() {
        let arg = &argv[i];
        if arg == "--" {
            break;
        }
        for &flag in flags {
            if arg == flag {
                if let Some(val) = argv.get(i + 1) {
                    if val == expected {
                        return true;
                    }
                }
            } else if flag.starts_with("--") {
                if let Some(rest) = arg.strip_prefix(flag).and_then(|s| s.strip_prefix('=')) {
                    if rest == expected {
                        return true;
                    }
                }
            }
        }
        i += 1;
    }
    false
}

fn paths_match_exact(candidate: &Path, expected: &Path) -> bool {
    if candidate == expected {
        return true;
    }
    match (
        std::fs::canonicalize(candidate),
        std::fs::canonicalize(expected),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Check whether `argv` carries an explicit flag in `flags` (before `--`) whose value is
/// DIFFERENT from `expected_value` (live contradiction guard against reused/switched sessions).
fn argv_has_conflicting_flag_value(argv: &[String], flags: &[&str], expected_value: &str) -> bool {
    let mut i = 1usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        if arg == "--" {
            break;
        }
        for flag in flags {
            if arg == *flag {
                if let Some(next) = argv.get(i + 1) {
                    if !next.trim().is_empty() && next != expected_value {
                        return true;
                    }
                }
            }
            if let Some(rest) = arg.strip_prefix(flag).and_then(|s| s.strip_prefix('=')) {
                if !rest.trim().is_empty() && rest != expected_value {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

/// Check whether a birth-identity-fenced binding (`pid` + `starttime_ticks` + optional
/// `cmdline_digest`) matches the LIVE process snapshot. Rejects zero `starttime_ticks` so
/// uninitialized/historical records can never slip through.
fn recorded_binding_matches_live(
    binding: &RecordedHolderPid,
    pid: u32,
    live_starttime_ticks: u64,
    live_cmdline_digest: &str,
) -> bool {
    if binding.pid != pid
        || binding.starttime_ticks == 0
        || binding.starttime_ticks != live_starttime_ticks
    {
        return false;
    }
    if let Some(ref expected_digest) = binding.cmdline_digest {
        if expected_digest != live_cmdline_digest {
            return false;
        }
    }
    true
}

const MAX_PROC_FD_SCAN: usize = 4096;

#[derive(Debug, Clone, Copy, Default)]
struct SessionFdScan {
    /// Process holds an exact open FD for the target transcript / rollout file.
    saw_target: bool,
    /// Process holds an open FD for a DIFFERENT session/thread transcript or rollout file.
    saw_other: bool,
    /// Open FD table exceeded `MAX_PROC_FD_SCAN` so exclusivity could not be proven.
    truncated: bool,
    /// `/proc/<pid>/fd` could not be read completely (`read_dir`, entry iteration, or `read_link`
    /// returned an error) so a hidden unrelated transcript/rollout could not be ruled out.
    incomplete: bool,
}

/// Scan ALL open FDs of `proc_pid_dir/fd` (up to `MAX_PROC_FD_SCAN`) without short-circuiting on
/// the first match and without silently dropping I/O errors so a shared multi-session/multi-thread
/// holder OR an unreadable `/proc/<pid>/fd` table is ALWAYS detected and refused fail-closed.
fn scan_proc_session_fds(
    proc_pid_dir: &Path,
    harness: SupportedTakeoverHarness,
    native_session_id: &str,
    expected_file_path: Option<&Path>,
) -> SessionFdScan {
    let entries = match std::fs::read_dir(proc_pid_dir.join("fd")) {
        Ok(e) => e,
        Err(_) => {
            return SessionFdScan {
                incomplete: true,
                ..SessionFdScan::default()
            };
        }
    };
    let expected_claude_name = format!("{native_session_id}.jsonl");
    let mut scan = SessionFdScan::default();
    let mut count = 0usize;
    for entry_res in entries {
        count += 1;
        if count > MAX_PROC_FD_SCAN {
            scan.truncated = true;
            break;
        }
        let Ok(entry) = entry_res else {
            scan.incomplete = true;
            continue;
        };
        let Ok(target) = std::fs::read_link(entry.path()) else {
            scan.incomplete = true;
            continue;
        };
        let Some(fname) = target.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        match harness {
            SupportedTakeoverHarness::Claude => {
                let is_target = if let Some(expected) = expected_file_path {
                    paths_match_exact(&target, expected)
                } else {
                    fname == expected_claude_name
                };
                if is_target {
                    scan.saw_target = true;
                    continue;
                }
                if fname.ends_with(".jsonl") && fname != expected_claude_name {
                    // Only treat UUID-shaped Claude transcript files as another session.
                    let stem = fname.trim_end_matches(".jsonl");
                    if stem.len() >= 16 && stem.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
                        scan.saw_other = true;
                    }
                }
            }
            SupportedTakeoverHarness::Codex => {
                if let Some(expected) = expected_file_path {
                    if paths_match_exact(&target, expected) {
                        scan.saw_target = true;
                        continue;
                    }
                }
                if fname.starts_with("rollout-") && fname.ends_with(".jsonl") {
                    if let Some(expected) = expected_file_path {
                        if !paths_match_exact(&target, expected) {
                            scan.saw_other = true;
                        }
                    } else if !fname.contains(native_session_id) {
                        scan.saw_other = true;
                    }
                }
            }
            SupportedTakeoverHarness::Agy => {}
        }
    }
    scan
}

/// Result of evaluating a process's exact per-harness direct-holder proof.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DirectHolderProof {
    NotMatched,
    Matched(HolderProofKind),
    /// Process holds the target session AND another session/thread simultaneously (or its FD table
    /// could not be exhaustively verified) — MUST FAIL CLOSED both at scan and before signals!
    Ambiguous(String),
}

/// Evaluate the harness's OWN exact identity signal (never substrings!).
///
/// Shared Claude `daemon run` and `bg-pty-host` / `bg-spare` helper processes NEVER match directly
/// here — even if they hold an open FD!
///
/// Multi-session/multi-thread holders (e.g. a shared `codex app-server` holding two rollout FDs
/// open simultaneously) ALWAYS return [`DirectHolderProof::Ambiguous`] so callers fail closed
/// without signaling unrelated live work.
///
/// Historical hook / persisted registry PIDs are NEVER accepted by numeric PID alone: they must
/// match the LIVE process's `starttime_ticks` (and optional `cmdline_digest`) recorded at bind
/// time AND must not be contradicted by live CLI flags or open session FDs.
fn prove_exact_direct_holder(
    harness: SupportedTakeoverHarness,
    pid: u32,
    live_starttime_ticks: u64,
    live_cmdline_digest: &str,
    proc_pid_dir: &Path,
    argv: &[String],
    native_session_id: &str,
    ctx: &HolderProofContext<'_>,
) -> DirectHolderProof {
    match harness {
        SupportedTakeoverHarness::Claude => {
            // Shared daemon & background helpers are NEVER direct holders even if they inherit FDs.
            if is_claude_daemon_run(argv) || is_claude_bg_pty_host(argv) || is_claude_bg_spare(argv)
            {
                return DirectHolderProof::NotMatched;
            }
            let fds = scan_proc_session_fds(
                proc_pid_dir,
                harness,
                native_session_id,
                ctx.expected_file_path,
            );
            let cli_match = argv_has_exact_flag_value(
                argv,
                &["--session-id", "--resume", "-r"],
                native_session_id,
            );
            let hook_match = ctx.claude_hook_binding.as_ref().is_some_and(|binding| {
                recorded_binding_matches_live(
                    binding,
                    pid,
                    live_starttime_ticks,
                    live_cmdline_digest,
                ) && !argv_has_conflicting_flag_value(
                    argv,
                    &["--session-id", "--resume", "-r"],
                    native_session_id,
                )
            });

            if !cli_match && !fds.saw_target && !hook_match {
                return DirectHolderProof::NotMatched;
            }
            if fds.saw_other {
                return DirectHolderProof::Ambiguous(format!(
                    "claude pid {pid} holds another session transcript open alongside {native_session_id}"
                ));
            }
            if fds.incomplete {
                return DirectHolderProof::Ambiguous(format!(
                    "claude pid {pid} /proc/{pid}/fd scan incomplete or unreadable; cannot prove single-session exclusivity"
                ));
            }
            if fds.truncated {
                return DirectHolderProof::Ambiguous(format!(
                    "claude pid {pid} open FD table exceeded {MAX_PROC_FD_SCAN} entries; cannot prove single-session exclusivity"
                ));
            }
            if cli_match {
                DirectHolderProof::Matched(HolderProofKind::ClaudeExactCliFlag)
            } else if fds.saw_target {
                DirectHolderProof::Matched(HolderProofKind::ClaudeExactTranscriptFd)
            } else {
                DirectHolderProof::Matched(HolderProofKind::ClaudeSessionStartHook)
            }
        }
        SupportedTakeoverHarness::Agy => {
            // Exact whole argv token after `--conversation` (or `--conversation=<uuid>`), before `--`.
            if argv_has_exact_flag_value(argv, &["--conversation"], native_session_id) {
                DirectHolderProof::Matched(HolderProofKind::AgyExactConversationArg)
            } else {
                DirectHolderProof::NotMatched
            }
        }
        SupportedTakeoverHarness::Codex => {
            let fds = scan_proc_session_fds(
                proc_pid_dir,
                harness,
                native_session_id,
                ctx.expected_file_path,
            );
            let registry_match = ctx.codex_registry_binding.as_ref().is_some_and(|binding| {
                recorded_binding_matches_live(
                    binding,
                    pid,
                    live_starttime_ticks,
                    live_cmdline_digest,
                )
            });

            if !fds.saw_target && !registry_match {
                return DirectHolderProof::NotMatched;
            }
            if fds.saw_other {
                return DirectHolderProof::Ambiguous(format!(
                    "codex pid {pid} holds another thread rollout open alongside {native_session_id} (shared multi-thread holder)"
                ));
            }
            if fds.incomplete {
                return DirectHolderProof::Ambiguous(format!(
                    "codex pid {pid} /proc/{pid}/fd scan incomplete or unreadable; cannot prove single-thread exclusivity"
                ));
            }
            if fds.truncated {
                return DirectHolderProof::Ambiguous(format!(
                    "codex pid {pid} open FD table exceeded {MAX_PROC_FD_SCAN} entries; cannot prove single-thread exclusivity"
                ));
            }
            if fds.saw_target {
                DirectHolderProof::Matched(HolderProofKind::CodexExactRolloutFd)
            } else {
                DirectHolderProof::Matched(HolderProofKind::CodexAppServerRegistry)
            }
        }
    }
}

/// Sanitize an argv vector for structured warn logging (no secret flag values, bounded length).
pub fn sanitize_command_summary(argv: &[String]) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(argv.len().min(12));
    let mut redact_next = false;
    for arg in argv.iter().take(12) {
        if redact_next {
            parts.push("[REDACTED]".into());
            redact_next = false;
            continue;
        }
        let lower = arg.to_ascii_lowercase();
        if lower.contains("token")
            || lower.contains("secret")
            || lower.contains("api-key")
            || lower.contains("apikey")
            || lower.contains("password")
            || lower.contains("auth")
        {
            if let Some((flag, _)) = arg.split_once('=') {
                parts.push(format!("{flag}=[REDACTED]"));
            } else {
                parts.push(arg.clone());
                redact_next = true;
            }
            continue;
        }
        parts.push(arg.clone());
    }
    let joined = parts.join(" ");
    if joined.len() > 256 {
        format!("{}...", &joined[..253])
    } else {
        joined
    }
}

/// Parsed fields from Linux `/proc/<pid>/stat` (fields after last `)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ParsedProcStat {
    state: char,
    ppid: u32,
    tty_nr: i64,
    starttime_ticks: u64,
}

/// Parse `(state, ppid, tty_nr, starttime_ticks)` from Linux `/proc/<pid>/stat`.
///
/// Per `proc(5)`: after the last `)`, fields are 0-indexed as:
/// `[0]=state(f3)`, `[1]=ppid(f4)`, `[2]=pgrp(f5)`, `[3]=session(f6)`, `[4]=tty_nr(f7)`,
/// ..., `[19]=starttime(f22)`.
fn parse_proc_stat(stat_contents: &str) -> Option<ParsedProcStat> {
    let after_comm = stat_contents.rsplit_once(')')?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    let state = fields.first()?.chars().next()?;
    let ppid = fields.get(1)?.parse::<u32>().ok()?;
    let tty_nr = fields.get(4)?.parse::<i64>().ok()?;
    let starttime_ticks = fields.get(19)?.parse::<u64>().ok()?;
    Some(ParsedProcStat {
        state,
        ppid,
        tty_nr,
        starttime_ticks,
    })
}

fn read_proc_terminal(
    proc_pid_dir: &Path,
    parsed_stat: Option<ParsedProcStat>,
) -> (Option<String>, bool) {
    let has_controlling_tty = parsed_stat.is_some_and(|s| s.tty_nr != 0);
    let fd0_target = std::fs::read_link(proc_pid_dir.join("fd/0"))
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
        .filter(|p| p.starts_with("/dev/pts/") || p.starts_with("/dev/tty"));
    let has_tty = has_controlling_tty || fd0_target.is_some();
    let terminal = fd0_target.or_else(|| {
        if has_controlling_tty {
            Some("tty".to_string())
        } else {
            None
        }
    });
    (terminal, has_tty)
}

/// Scan a `/proc`-compatible filesystem for non-Nexus processes holding `native_session_id` using
/// strict per-harness exact signals. Fails closed (`Err(HolderScanAmbiguity)`) on any ambiguous
/// ownership relationship rather than risking killing unrelated work.
pub fn scan_external_holders_in_proc_checked(
    proc_root: &Path,
    harness: SupportedTakeoverHarness,
    native_session_id: &str,
    excluded_pids: &HashSet<u32>,
    ctx: &HolderProofContext<'_>,
    now_secs: u64,
) -> Result<Vec<ExternalHolderInfo>, HolderScanAmbiguity> {
    let trimmed = native_session_id.trim();
    if trimmed.len() < 6 {
        return Ok(Vec::new());
    }
    let transcript_stale = ctx
        .expected_file_path
        .and_then(|p| std::fs::metadata(p).ok())
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| now_secs.saturating_sub(d.as_secs()) > UNREGISTERED_HOLDER_IDLE_SECS)
        .unwrap_or(false);

    let Ok(entries) = std::fs::read_dir(proc_root) else {
        return Ok(Vec::new());
    };

    struct ProcSnap {
        pid: u32,
        ppid: u32,
        argv: Vec<String>,
        cmdline_digest: String,
        starttime_ticks: u64,
        exe_path: Option<String>,
        terminal: Option<String>,
        has_tty: bool,
        direct_proof: Option<HolderProofKind>,
    }

    // Track ALL readable process parent links (including excluded Nexus PIDs) so we can verify
    // that a candidate `bg-pty-host` or transient `daemon run` hosts ZERO unrelated children!
    let mut all_children_by_ppid: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut unreadable_child_pids: HashSet<u32> = HashSet::new();
    let mut harness_procs: HashMap<u32, ProcSnap> = HashMap::new();

    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Ok(pid) = name.parse::<u32>() else {
            continue;
        };
        let pid_dir = entry.path();
        let Some(parsed_stat) = std::fs::read_to_string(pid_dir.join("stat"))
            .ok()
            .and_then(|s| parse_proc_stat(&s))
        else {
            unreadable_child_pids.insert(pid);
            continue;
        };
        if parsed_stat.state == 'Z' || parsed_stat.state == 'X' {
            continue;
        }
        all_children_by_ppid
            .entry(parsed_stat.ppid)
            .or_default()
            .push(pid);

        if excluded_pids.contains(&pid) {
            continue;
        }
        let Ok(raw_cmdline) = std::fs::read(pid_dir.join("cmdline")) else {
            unreadable_child_pids.insert(pid);
            continue;
        };
        if raw_cmdline.is_empty() {
            continue;
        }
        let argv: Vec<String> = raw_cmdline
            .split(|&b| b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| String::from_utf8_lossy(s).into_owned())
            .collect();
        if !cmdline_matches_harness(&argv, harness) {
            continue;
        }
        let cmdline_digest = sha256_hex(&raw_cmdline);
        let exe_path = std::fs::read_link(pid_dir.join("exe"))
            .ok()
            .map(|p| p.to_string_lossy().into_owned());
        let (terminal, has_tty) = read_proc_terminal(&pid_dir, Some(parsed_stat));
        let direct_proof = match prove_exact_direct_holder(
            harness,
            pid,
            parsed_stat.starttime_ticks,
            &cmdline_digest,
            &pid_dir,
            &argv,
            trimmed,
            ctx,
        ) {
            DirectHolderProof::Matched(proof) => Some(proof),
            DirectHolderProof::NotMatched => None,
            DirectHolderProof::Ambiguous(reason) => {
                return Err(HolderScanAmbiguity { reason });
            }
        };

        harness_procs.insert(
            pid,
            ProcSnap {
                pid,
                ppid: parsed_stat.ppid,
                argv,
                cmdline_digest,
                starttime_ticks: parsed_stat.starttime_ticks,
                exe_path,
                terminal,
                has_tty,
                direct_proof,
            },
        );
    }

    // Collect ONLY exact direct holders first.
    let mut matched: HashMap<u32, HolderProofKind> = harness_procs
        .values()
        .filter_map(|p| p.direct_proof.clone().map(|proof| (p.pid, proof)))
        .collect();

    if matched.is_empty() {
        return Ok(Vec::new());
    }

    // Claude-only parent-wrapper & orphan-transient-daemon cleanup:
    // - NEVER blindly expand to arbitrary children.
    // - Include `bg-pty-host` parent ONLY if EVERY child of that `bg-pty-host` is already an
    //   exact-matched holder (and if it carries `/pty/<prefix>.sock`, `<prefix>` matches the full
    //   session UUID prefix).
    // - Include transient `claude.exe daemon run` + its idle `bg-spare` wrappers ONLY when EVERY
    //   child of that daemon is either in `matched` or a pure idle `/spare/` wrapper, AND ZERO
    //   excluded Nexus PIDs or unreadable PIDs sit under that daemon.
    if harness == SupportedTakeoverHarness::Claude {
        let short_prefix = claude_short_session_prefix(trimmed);
        let initial_direct: Vec<u32> = matched.keys().copied().collect();
        let mut candidate_daemons: HashSet<u32> = HashSet::new();

        for pid in initial_direct {
            let Some(snap) = harness_procs.get(&pid) else {
                continue;
            };
            let Some(parent) = harness_procs.get(&snap.ppid) else {
                continue;
            };
            if is_claude_bg_pty_host(&parent.argv) {
                // Verify prefix agreement if socket path is present.
                let sock_prefix_ok = match short_prefix {
                    Some(prefix) => {
                        let expected_sock = format!("/pty/{prefix}.sock");
                        let has_any_pty_sock = parent.argv.iter().any(|a| a.contains("/pty/"));
                        !has_any_pty_sock || parent.argv.iter().any(|a| a.contains(&expected_sock))
                    }
                    None => !parent.argv.iter().any(|a| a.contains("/pty/")),
                };
                if !sock_prefix_ok {
                    return Err(HolderScanAmbiguity {
                        reason: format!(
                            "Claude bg-pty-host pid {} socket disagrees with session {}",
                            parent.pid, trimmed
                        ),
                    });
                }
                let parent_children = all_children_by_ppid
                    .get(&parent.pid)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                let all_children_matched = !parent_children.is_empty()
                    && parent_children
                        .iter()
                        .all(|cid| matched.contains_key(cid) && !excluded_pids.contains(cid));
                if all_children_matched {
                    matched.insert(parent.pid, HolderProofKind::ClaudeVerifiedBgPtyHost);
                    if let Some(gp) = harness_procs.get(&parent.ppid) {
                        if is_claude_transient_daemon_run(&gp.argv) {
                            candidate_daemons.insert(gp.pid);
                        }
                    }
                } else {
                    return Err(HolderScanAmbiguity {
                        reason: format!(
                            "Claude bg-pty-host pid {} has unrelated or excluded child processes",
                            parent.pid
                        ),
                    });
                }
            } else if is_claude_transient_daemon_run(&parent.argv) {
                candidate_daemons.insert(parent.pid);
            }
        }

        for daemon_pid in candidate_daemons {
            if excluded_pids.contains(&daemon_pid) {
                continue;
            }
            let children = all_children_by_ppid
                .get(&daemon_pid)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let mut safe_to_clean_daemon = true;
            let mut spare_pids: Vec<u32> = Vec::new();
            for &child_pid in children {
                if matched.contains_key(&child_pid) {
                    continue;
                }
                if excluded_pids.contains(&child_pid) || unreadable_child_pids.contains(&child_pid)
                {
                    safe_to_clean_daemon = false;
                    break;
                }
                let Some(child_snap) = harness_procs.get(&child_pid) else {
                    // Non-Claude or unrelated child under the daemon -> shared daemon, DO NOT TOUCH!
                    safe_to_clean_daemon = false;
                    break;
                };
                let is_pure_spare_host = is_claude_bg_spare(&child_snap.argv)
                    || (is_claude_bg_pty_host(&child_snap.argv)
                        && child_snap.argv.iter().any(|a| a.contains("/spare/")));
                if !is_pure_spare_host {
                    safe_to_clean_daemon = false;
                    break;
                }
                // Check grandchildren of spare host: every grandchild must be a pure `bg-spare`.
                let grand_children = all_children_by_ppid
                    .get(&child_pid)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                for &gpid in grand_children {
                    if excluded_pids.contains(&gpid) || unreadable_child_pids.contains(&gpid) {
                        safe_to_clean_daemon = false;
                        break;
                    }
                    let Some(gsnap) = harness_procs.get(&gpid) else {
                        safe_to_clean_daemon = false;
                        break;
                    };
                    if !is_claude_bg_spare(&gsnap.argv) {
                        safe_to_clean_daemon = false;
                        break;
                    }
                    spare_pids.push(gpid);
                }
                if !safe_to_clean_daemon {
                    break;
                }
                spare_pids.push(child_pid);
            }
            if safe_to_clean_daemon {
                matched.insert(
                    daemon_pid,
                    HolderProofKind::ClaudeOrphanTransientDaemonOrSpare,
                );
                for spid in spare_pids {
                    matched.insert(spid, HolderProofKind::ClaudeOrphanTransientDaemonOrSpare);
                }
            }
        }
    }

    let mut found: Vec<ExternalHolderInfo> = matched
        .into_iter()
        .filter_map(|(pid, proof)| {
            let snap = harness_procs.get(&pid)?;
            let is_bg_helper = matches!(
                proof,
                HolderProofKind::ClaudeVerifiedBgPtyHost
                    | HolderProofKind::ClaudeOrphanTransientDaemonOrSpare
            );
            let interactive = snap.has_tty && !transcript_stale && !is_bg_helper;
            Some(ExternalHolderInfo {
                pid: snap.pid,
                harness: harness.canonical_name().to_string(),
                command: sanitize_command_summary(&snap.argv),
                terminal: snap.terminal.clone(),
                interactive,
                stale_or_idle: !interactive,
                native_session_id: trimmed.to_string(),
                proof,
                fence: ProcessIdentityFence {
                    pid: snap.pid,
                    starttime_ticks: snap.starttime_ticks,
                    cmdline_digest: snap.cmdline_digest.clone(),
                    exe_path: snap.exe_path.clone(),
                },
            })
        })
        .collect();
    // Stop leaf session processes before parent wrappers, and transient daemon last.
    found.sort_by_key(|h| {
        let rank: u8 = match h.proof {
            HolderProofKind::ClaudeOrphanTransientDaemonOrSpare
                if h.command.contains("daemon run") =>
            {
                3
            }
            HolderProofKind::ClaudeOrphanTransientDaemonOrSpare => 2,
            HolderProofKind::ClaudeVerifiedBgPtyHost => 1,
            _ => 0,
        };
        (rank, h.pid)
    });
    Ok(found)
}

/// Check whether `pid` is still alive with the exact same `starttime_ticks` in `proc_root`.
pub fn is_pid_alive_with_starttime(proc_root: &Path, pid: u32, expected_starttime: u64) -> bool {
    if pid == 0 {
        return false;
    }
    let stat_path = proc_root.join(pid.to_string()).join("stat");
    match std::fs::read_to_string(stat_path) {
        Ok(stat) => match parse_proc_stat(&stat) {
            Some(parsed) => {
                parsed.state != 'Z'
                    && parsed.state != 'X'
                    && parsed.starttime_ticks == expected_starttime
            }
            None => false,
        },
        Err(_) => false,
    }
}

/// Check whether `pid` is still alive on Linux (not gone and not a zombie).
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let stat_path = PathBuf::from(format!("/proc/{pid}/stat"));
    match std::fs::read_to_string(stat_path) {
        Ok(stat) => {
            parse_proc_stat(&stat).is_some_and(|parsed| parsed.state != 'Z' && parsed.state != 'X')
        }
        Err(_) => false,
    }
}

/// Reason a process-lifetime / identity recheck refused signaling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FenceCheckStatus {
    /// Exact same kernel process (`starttime_ticks`), exact same cmdline, and exact session proof.
    Verified,
    /// Original process exited or PID was reused by a different process (`starttime_ticks` changed).
    ExitedOrPidReused,
    /// Same `starttime_ticks`, but cmdline or session ownership changed — MUST REFUSE signal!
    IdentityOrSessionChanged(String),
}

/// Re-verify live child-tree exclusivity for a Claude helper (`bg-pty-host`, `bg-spare`, or
/// orphan transient `daemon run`) RIGHT BEFORE issuing `SIGTERM` or escalating to `SIGKILL`.
///
/// Prevents a race where a transient daemon or `bg-pty-host` was exclusive at scan time but
/// spawned/attached an unrelated child process before the signal was delivered.
fn reverify_claude_helper_exclusivity_in_proc(
    proc_root: &Path,
    holder: &ExternalHolderInfo,
    holder_argv: &[String],
    ctx: &HolderProofContext<'_>,
) -> Result<(), String> {
    let Ok(entries) = std::fs::read_dir(proc_root) else {
        return Err(format!(
            "unable to read proc root '{}' to reverify helper pid {}",
            proc_root.display(),
            holder.pid
        ));
    };

    struct LiveChild {
        pid: u32,
        starttime_ticks: u64,
        cmdline_digest: String,
        argv: Vec<String>,
        pid_dir: PathBuf,
    }

    let mut children_by_ppid: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut live_procs: HashMap<u32, LiveChild> = HashMap::new();
    let mut unreadable_pids: HashSet<u32> = HashSet::new();

    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        if pid == 0 {
            continue;
        }
        let pid_dir = entry.path();
        let Ok(stat_raw) = std::fs::read_to_string(pid_dir.join("stat")) else {
            continue;
        };
        let Some(parsed_stat) = parse_proc_stat(&stat_raw) else {
            continue;
        };
        if parsed_stat.state == 'Z' || parsed_stat.state == 'X' {
            continue;
        }
        children_by_ppid
            .entry(parsed_stat.ppid)
            .or_default()
            .push(pid);
        let Ok(raw_cmdline) = std::fs::read(pid_dir.join("cmdline")) else {
            unreadable_pids.insert(pid);
            continue;
        };
        if raw_cmdline.is_empty() {
            continue;
        }
        let argv: Vec<String> = raw_cmdline
            .split(|&b| b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| String::from_utf8_lossy(s).into_owned())
            .collect();
        let cmdline_digest = sha256_hex(&raw_cmdline);
        live_procs.insert(
            pid,
            LiveChild {
                pid,
                starttime_ticks: parsed_stat.starttime_ticks,
                cmdline_digest,
                argv,
                pid_dir,
            },
        );
    }

    let is_excluded = |pid: u32| ctx.excluded_pids.is_some_and(|e| e.contains(&pid));
    if is_excluded(holder.pid) {
        return Err(format!("Claude helper pid {} is now excluded", holder.pid));
    }
    let short_prefix = claude_short_session_prefix(&holder.native_session_id);
    let bg_pty_host_matches_target_sock = |argv: &[String]| -> bool {
        match short_prefix {
            Some(prefix) => {
                let expected_sock = format!("/pty/{prefix}.sock");
                let has_any_pty_sock = argv.iter().any(|a| a.contains("/pty/"));
                !has_any_pty_sock || argv.iter().any(|a| a.contains(&expected_sock))
            }
            None => !argv.iter().any(|a| a.contains("/pty/")),
        }
    };

    let check_direct_target_child = |cid: u32| -> Result<(), String> {
        if is_excluded(cid) || unreadable_pids.contains(&cid) {
            return Err(format!(
                "Claude helper pid {} has excluded or unreadable child pid {}",
                holder.pid, cid
            ));
        }
        let Some(child) = live_procs.get(&cid) else {
            return Err(format!(
                "Claude helper pid {} has unverified child pid {}",
                holder.pid, cid
            ));
        };
        if !cmdline_matches_harness(&child.argv, SupportedTakeoverHarness::Claude) {
            return Err(format!(
                "Claude helper pid {} gained non-Claude child pid {}",
                holder.pid, cid
            ));
        }
        match prove_exact_direct_holder(
            SupportedTakeoverHarness::Claude,
            child.pid,
            child.starttime_ticks,
            &child.cmdline_digest,
            &child.pid_dir,
            &child.argv,
            &holder.native_session_id,
            ctx,
        ) {
            DirectHolderProof::Matched(_) => Ok(()),
            DirectHolderProof::Ambiguous(reason) => Err(reason),
            DirectHolderProof::NotMatched => Err(format!(
                "Claude helper pid {} gained unrelated Claude child pid {} before signal",
                holder.pid, cid
            )),
        }
    };

    let direct_children = children_by_ppid
        .get(&holder.pid)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    match holder.proof {
        HolderProofKind::ClaudeVerifiedBgPtyHost => {
            if !is_claude_bg_pty_host(holder_argv) || !bg_pty_host_matches_target_sock(holder_argv)
            {
                return Err(format!(
                    "Claude bg-pty-host pid {} no longer matches session {}",
                    holder.pid, holder.native_session_id
                ));
            }
            // Zero live children is valid (the leaf session process is stopped first); any STILL
            // live child MUST be a verified exact holder of this exact session.
            for &cid in direct_children {
                check_direct_target_child(cid)?;
            }
            Ok(())
        }
        HolderProofKind::ClaudeOrphanTransientDaemonOrSpare => {
            if is_claude_transient_daemon_run(holder_argv) {
                for &cid in direct_children {
                    if is_excluded(cid) || unreadable_pids.contains(&cid) {
                        return Err(format!(
                            "Claude transient daemon pid {} gained excluded or unreadable child pid {}",
                            holder.pid, cid
                        ));
                    }
                    let Some(child) = live_procs.get(&cid) else {
                        return Err(format!(
                            "Claude transient daemon pid {} gained unverified child pid {}",
                            holder.pid, cid
                        ));
                    };
                    if !cmdline_matches_harness(&child.argv, SupportedTakeoverHarness::Claude) {
                        return Err(format!(
                            "Claude transient daemon pid {} gained non-Claude child pid {}",
                            holder.pid, cid
                        ));
                    }
                    // 1. Direct exact holder of the target session?
                    match prove_exact_direct_holder(
                        SupportedTakeoverHarness::Claude,
                        child.pid,
                        child.starttime_ticks,
                        &child.cmdline_digest,
                        &child.pid_dir,
                        &child.argv,
                        &holder.native_session_id,
                        ctx,
                    ) {
                        DirectHolderProof::Matched(_) => continue,
                        DirectHolderProof::Ambiguous(reason) => return Err(reason),
                        DirectHolderProof::NotMatched => {}
                    }
                    // 2. Pure idle `bg-spare` (with zero live grandchildren)?
                    let grand_children =
                        children_by_ppid.get(&cid).map(Vec::as_slice).unwrap_or(&[]);
                    if is_claude_bg_spare(&child.argv) {
                        if !grand_children.is_empty() {
                            return Err(format!(
                                "Claude transient daemon pid {} spare child pid {} gained active child processes",
                                holder.pid, cid
                            ));
                        }
                        continue;
                    }
                    // 3. Pure `/spare/` `bg-pty-host` whose live grandchildren are ALL pure idle `bg-spare`s?
                    if is_claude_bg_pty_host(&child.argv)
                        && child.argv.iter().any(|a| a.contains("/spare/"))
                    {
                        for &gpid in grand_children {
                            if is_excluded(gpid) || unreadable_pids.contains(&gpid) {
                                return Err(format!(
                                    "Claude transient daemon pid {} spare host {} gained excluded/unreadable child {}",
                                    holder.pid, cid, gpid
                                ));
                            }
                            let Some(gchild) = live_procs.get(&gpid) else {
                                return Err(format!(
                                    "Claude transient daemon pid {} spare host {} gained unverified child {}",
                                    holder.pid, cid, gpid
                                ));
                            };
                            if !is_claude_bg_spare(&gchild.argv)
                                || !children_by_ppid
                                    .get(&gpid)
                                    .map(Vec::is_empty)
                                    .unwrap_or(true)
                            {
                                return Err(format!(
                                    "Claude transient daemon pid {} spare host {} gained non-spare child {}",
                                    holder.pid, cid, gpid
                                ));
                            }
                        }
                        continue;
                    }
                    // 4. Target session's own `bg-pty-host` whose live grandchildren are ALL exact
                    //    holders of the target session?
                    if is_claude_bg_pty_host(&child.argv)
                        && bg_pty_host_matches_target_sock(&child.argv)
                    {
                        for &gpid in grand_children {
                            check_direct_target_child(gpid)?;
                        }
                        continue;
                    }
                    return Err(format!(
                        "Claude transient daemon pid {} gained unrelated child pid {} before signal",
                        holder.pid, cid
                    ));
                }
                Ok(())
            } else if is_claude_bg_pty_host(holder_argv)
                && holder_argv.iter().any(|a| a.contains("/spare/"))
            {
                for &cid in direct_children {
                    if is_excluded(cid) || unreadable_pids.contains(&cid) {
                        return Err(format!(
                            "Claude spare host pid {} gained excluded or unreadable child pid {}",
                            holder.pid, cid
                        ));
                    }
                    let Some(child) = live_procs.get(&cid) else {
                        return Err(format!(
                            "Claude spare host pid {} gained unverified child pid {}",
                            holder.pid, cid
                        ));
                    };
                    if !is_claude_bg_spare(&child.argv)
                        || !children_by_ppid
                            .get(&cid)
                            .map(Vec::is_empty)
                            .unwrap_or(true)
                    {
                        return Err(format!(
                            "Claude spare host pid {} gained non-spare child pid {} before signal",
                            holder.pid, cid
                        ));
                    }
                }
                Ok(())
            } else if is_claude_bg_spare(holder_argv) {
                if !direct_children.is_empty() {
                    return Err(format!(
                        "Claude bg-spare pid {} was claimed and gained child pid {} before signal",
                        holder.pid, direct_children[0]
                    ));
                }
                Ok(())
            } else {
                Err(format!(
                    "pid {} no longer matches expected Claude helper role",
                    holder.pid
                ))
            }
        }
        _ => Ok(()),
    }
}

/// Re-verify `holder.fence` (`starttime_ticks` + `cmdline_digest`) AND exact per-harness identity
/// proof (including live child-tree exclusivity for Claude helpers!) against `proc_root/<pid>`
/// before issuing `SIGTERM` or escalating to `SIGKILL`.
pub fn verify_holder_fence_in_proc(
    proc_root: &Path,
    holder: &ExternalHolderInfo,
    ctx: &HolderProofContext<'_>,
) -> FenceCheckStatus {
    let pid_dir = proc_root.join(holder.pid.to_string());
    let Ok(stat_raw) = std::fs::read_to_string(pid_dir.join("stat")) else {
        return FenceCheckStatus::ExitedOrPidReused;
    };
    let Some(parsed_stat) = parse_proc_stat(&stat_raw) else {
        return FenceCheckStatus::ExitedOrPidReused;
    };
    if parsed_stat.state == 'Z' || parsed_stat.state == 'X' {
        return FenceCheckStatus::ExitedOrPidReused;
    }
    if parsed_stat.starttime_ticks != holder.fence.starttime_ticks {
        return FenceCheckStatus::ExitedOrPidReused;
    }
    let Ok(raw_cmdline) = std::fs::read(pid_dir.join("cmdline")) else {
        return FenceCheckStatus::ExitedOrPidReused;
    };
    if raw_cmdline.is_empty() {
        return FenceCheckStatus::ExitedOrPidReused;
    }
    let current_digest = sha256_hex(&raw_cmdline);
    if current_digest != holder.fence.cmdline_digest {
        return FenceCheckStatus::IdentityOrSessionChanged(format!(
            "pid {} cmdline digest changed before signal",
            holder.pid
        ));
    }
    let argv: Vec<String> = raw_cmdline
        .split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .collect();
    let Some(harness) = SupportedTakeoverHarness::parse(&holder.harness) else {
        return FenceCheckStatus::IdentityOrSessionChanged(format!(
            "unsupported harness '{}'",
            holder.harness
        ));
    };
    if !cmdline_matches_harness(&argv, harness) {
        return FenceCheckStatus::IdentityOrSessionChanged(format!(
            "pid {} no longer matches harness {}",
            holder.pid, holder.harness
        ));
    }
    // Re-confirm exact ownership BEFORE BOTH SIGTERM and SIGKILL:
    // - Direct holders must still prove exact ownership of `holder.native_session_id` (with live
    //   `starttime_ticks` + `cmdline_digest` + non-contradicting CLI/FDs).
    // - Claude helpers (`bg-pty-host`, `bg-spare`, orphan transient `daemon run`) must STILL have
    //   an exclusive child tree with ZERO unrelated/excluded/unreadable children!
    let is_helper = matches!(
        holder.proof,
        HolderProofKind::ClaudeVerifiedBgPtyHost
            | HolderProofKind::ClaudeOrphanTransientDaemonOrSpare
    );
    if is_helper {
        if let Err(reason) =
            reverify_claude_helper_exclusivity_in_proc(proc_root, holder, &argv, ctx)
        {
            return FenceCheckStatus::IdentityOrSessionChanged(reason);
        }
    } else {
        match prove_exact_direct_holder(
            harness,
            holder.pid,
            parsed_stat.starttime_ticks,
            &current_digest,
            &pid_dir,
            &argv,
            &holder.native_session_id,
            ctx,
        ) {
            DirectHolderProof::Matched(_) => {}
            DirectHolderProof::Ambiguous(reason) => {
                return FenceCheckStatus::IdentityOrSessionChanged(reason);
            }
            DirectHolderProof::NotMatched => {
                return FenceCheckStatus::IdentityOrSessionChanged(format!(
                    "pid {} no longer proves exact ownership of session {}",
                    holder.pid, holder.native_session_id
                ));
            }
        }
    }
    FenceCheckStatus::Verified
}

#[cfg(target_os = "linux")]
struct OwnedPidFd(std::os::unix::io::RawFd);

#[cfg(target_os = "linux")]
impl OwnedPidFd {
    fn open(pid: u32) -> Result<Self, std::io::Error> {
        // SAFETY: Linux `pidfd_open(pid, 0)` binds an FD to this kernel process incarnation.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
        if fd < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(Self(fd as std::os::unix::io::RawFd))
        }
    }

    fn send_signal(&self, sig: libc::c_int) -> Result<(), std::io::Error> {
        // SAFETY: `pidfd_send_signal` targets ONLY the exact kernel process bound to `self.0`,
        // returning `ESRCH` if that process exited even when the numeric PID has been reused.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.0,
                sig,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            )
        };
        if rc != 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for OwnedPidFd {
    fn drop(&mut self) {
        // SAFETY: closing our owned pidfd.
        unsafe {
            libc::close(self.0);
        }
    }
}

/// Testable process-lifetime-fenced stop routine:
/// 1. Verifies fence before `SIGTERM` (never signals if PID reused or session changed).
/// 2. Waits up to `grace` polling `starttime_ticks`-fenced liveness.
/// 3. Re-verifies fence BEFORE `SIGKILL` escalation (never escalates if PID reused or session changed).
#[cfg(any(target_os = "linux", all(test, unix)))]
async fn stop_holder_fenced_with_sender<F>(
    proc_root: &Path,
    holder: &ExternalHolderInfo,
    ctx: &HolderProofContext<'_>,
    grace: Duration,
    mut send_sig: F,
) -> Result<StopHolderOutcome, String>
where
    F: FnMut(i32) -> Result<bool, String>, // returns Ok(true) if delivered, Ok(false) if ESRCH
{
    match verify_holder_fence_in_proc(proc_root, holder, ctx) {
        FenceCheckStatus::ExitedOrPidReused => {
            return Ok(StopHolderOutcome::AlreadyExitedOrPidReused);
        }
        FenceCheckStatus::IdentityOrSessionChanged(reason) => {
            return Err(format!("refusing SIGTERM before takeover: {reason}"));
        }
        FenceCheckStatus::Verified => {}
    }

    let delivered_term = send_sig(libc::SIGTERM)?;
    if !delivered_term {
        return Ok(StopHolderOutcome::AlreadyExitedOrPidReused);
    }

    let deadline = tokio::time::Instant::now() + grace;
    while tokio::time::Instant::now() < deadline {
        if !is_pid_alive_with_starttime(proc_root, holder.pid, holder.fence.starttime_ticks) {
            return Ok(StopHolderOutcome::StoppedGracefully);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Recheck process lifetime (`starttime_ticks`) AND session identity BEFORE SIGKILL escalation!
    match verify_holder_fence_in_proc(proc_root, holder, ctx) {
        FenceCheckStatus::ExitedOrPidReused => {
            return Ok(StopHolderOutcome::AlreadyExitedOrPidReused);
        }
        FenceCheckStatus::IdentityOrSessionChanged(reason) => {
            return Err(format!("refusing SIGKILL escalation: {reason}"));
        }
        FenceCheckStatus::Verified => {}
    }

    let delivered_kill = send_sig(libc::SIGKILL)?;
    if !delivered_kill {
        return Ok(StopHolderOutcome::AlreadyExitedOrPidReused);
    }

    let kill_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while tokio::time::Instant::now() < kill_deadline {
        if !is_pid_alive_with_starttime(proc_root, holder.pid, holder.fence.starttime_ticks) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Ok(StopHolderOutcome::StoppedForced)
}

/// Safely stop an external holder process using Linux `pidfd` + `starttime_ticks` + exact session
/// identity recheck before both `SIGTERM` and `SIGKILL` escalation.
pub async fn stop_holder_safely_fenced(
    holder: &ExternalHolderInfo,
    ctx: &HolderProofContext<'_>,
    grace: Duration,
) -> Result<StopHolderOutcome, String> {
    if holder.pid == 0 || holder.pid == std::process::id() {
        return Err(format!(
            "refusing to signal invalid or self pid {}",
            holder.pid
        ));
    }
    #[cfg(target_os = "linux")]
    {
        // Open pidfd FIRST, then verify `/proc/<pid>` starttime + cmdline + exact session proof
        // inside `stop_holder_fenced_with_sender` to eliminate the open-vs-check TOCTOU window.
        let pidfd = match OwnedPidFd::open(holder.pid) {
            Ok(fd) => fd,
            Err(err) if err.raw_os_error() == Some(libc::ESRCH) => {
                return Ok(StopHolderOutcome::AlreadyExitedOrPidReused);
            }
            Err(err) => {
                return Err(format!("pidfd_open({}) failed: {err}", holder.pid));
            }
        };
        stop_holder_fenced_with_sender(Path::new("/proc"), holder, ctx, grace, |sig| {
            match pidfd.send_signal(sig) {
                Ok(()) => Ok(true),
                Err(err) if err.raw_os_error() == Some(libc::ESRCH) => Ok(false),
                Err(err) => Err(format!(
                    "pidfd_send_signal(pid={}, sig={sig}) failed: {err}",
                    holder.pid
                )),
            }
        })
        .await
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (ctx, grace);
        Err("fenced pidfd external holder stop is only supported on Linux".into())
    }
}

async fn emit_holder_update(
    state: &AppState,
    session_id: &SessionId,
    agent_id: Option<&str>,
    holder: Option<&ExternalHolderInfo>,
) {
    let Some(wiring) = state.loop_wiring.as_ref() else {
        return;
    };
    let ts = nexus_common::now();
    let payload = if let Some(h) = holder {
        serde_json::json!({
            "kind": "external_holder",
            "agentId": agent_id,
            "harness": h.harness,
            "externalHolder": {
                "pid": h.pid,
                "harness": h.harness,
                "command": h.command,
                "terminal": h.terminal,
                "interactive": h.interactive,
                "nativeSessionId": h.native_session_id,
                "detectedAtMs": ts,
            },
            "externalHolderCleared": false,
            "ts": ts,
        })
    } else {
        serde_json::json!({
            "kind": "external_holder_cleared",
            "agentId": agent_id,
            "externalHolder": serde_json::Value::Null,
            "externalHolderCleared": true,
            "ts": ts,
        })
    };
    wiring
        .events
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::DeliveryStatus,
            data: payload,
        })
        .await;
}

/// Emit post-revive / post-takeover cleanup signals so Gateway and Lens immediately clear any
/// stale `'not taking input'` (`not_responding`) banners, external-holder notices, and orphaned
/// open tool calls left behind by a dead or taken-over process (T-1864).
pub async fn emit_runtime_revived_cleanup(
    state: &AppState,
    session_id: &SessionId,
    agent_id: Option<&str>,
) {
    let _ = clear_for_session(session_id);
    let ts = nexus_common::now();
    state.activity_liveness.record_turn_ended(&session_id.0, ts);
    let Some(wiring) = state.loop_wiring.as_ref() else {
        return;
    };
    wiring
        .events
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::DeliveryStatus,
            data: serde_json::json!({
                "kind": "runtime_revived",
                "agentId": agent_id,
                "externalHolder": serde_json::Value::Null,
                "externalHolderCleared": true,
                "clearStaleTools": true,
                "clearNotResponding": true,
                "ts": ts,
            }),
        })
        .await;
}

/// Spawn a deduplicated watcher that revives the session immediately when an interactive
/// unregistered holder exits on its own (fenced on exact `starttime_ticks`).
fn ensure_holder_exit_watcher(
    state: AppState,
    session_id: SessionId,
    holder_pid: u32,
    starttime_ticks: u64,
) {
    {
        let Ok(mut set) = watchers_set().lock() else {
            return;
        };
        if !set.insert(session_id.0.clone()) {
            return;
        }
    }
    tokio::spawn(async move {
        let mut ticks = 0u32;
        while ticks < 3600 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            ticks += 1;
            if !is_pid_alive_with_starttime(Path::new("/proc"), holder_pid, starttime_ticks) {
                let cleared = clear_for_session(&session_id);
                if cleared {
                    tracing::info!(
                        target: "nexus::revive",
                        event = "runtime.external_holder.exited",
                        session_id = %session_id,
                        pid = holder_pid,
                        starttime_ticks,
                        "external holder exited; triggering immediate revival in Nexus"
                    );
                    emit_holder_update(&state, &session_id, None, None).await;
                    let _ = state.resume_registered_session(&session_id, None).await;
                }
                break;
            }
            if active_for_session(&session_id).is_none() {
                break;
            }
        }
        if let Ok(mut set) = watchers_set().lock() {
            set.remove(&session_id.0);
        }
    });
}

/// Read the latest birth-identity-fenced `SessionStart` hook record in Claude's bridge
/// `hooks.jsonl` for `native_session_id`.
///
/// Requires BOTH `pid` (> 1) AND non-zero `starttime_ticks` recorded at `SessionStart` time.
/// Legacy hook records carrying only a numeric `pid` without `starttime_ticks` return `None` so
/// a PID reused by a different Claude session BEFORE the scan can NEVER get a fresh fence.
fn read_claude_session_start_hook_binding(
    nexus_home: &str,
    session_id: &SessionId,
    native_session_id: &str,
) -> Option<RecordedHolderPid> {
    let hooks_path = Path::new(nexus_home)
        .join("claude-sessions")
        .join(&session_id.0)
        .join("bridge")
        .join("hooks.jsonl");
    let raw = std::fs::read_to_string(hooks_path).ok()?;
    for line in raw.lines().rev().take(256) {
        let Ok(val) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let event_name = val.get("event").and_then(|v| v.as_str()).or_else(|| {
            val.get("payload")
                .and_then(|p| p.get("hook_event_name"))
                .and_then(|v| v.as_str())
        });
        if event_name != Some("SessionStart") {
            continue;
        }
        let sid = val.get("session_id").and_then(|v| v.as_str()).or_else(|| {
            val.get("payload")
                .and_then(|p| p.get("session_id"))
                .and_then(|v| v.as_str())
        });
        if sid != Some(native_session_id) {
            continue;
        }
        let pid = val
            .get("pid")
            .and_then(|v| v.as_u64())
            .or_else(|| {
                val.get("payload")
                    .and_then(|p| p.get("pid"))
                    .and_then(|v| v.as_u64())
            })
            .and_then(|p| u32::try_from(p).ok())
            .filter(|&p| p > 1);
        let starttime_ticks = val
            .get("starttime_ticks")
            .and_then(|v| v.as_u64())
            .or_else(|| val.get("proc_starttime_ticks").and_then(|v| v.as_u64()))
            .or_else(|| {
                val.get("payload")
                    .and_then(|p| {
                        p.get("starttime_ticks")
                            .or_else(|| p.get("proc_starttime_ticks"))
                    })
                    .and_then(|v| v.as_u64())
            })
            .filter(|&st| st > 0);
        let cmdline_digest = val
            .get("cmdline_digest")
            .and_then(|v| v.as_str())
            .or_else(|| {
                val.get("payload")
                    .and_then(|p| p.get("cmdline_digest"))
                    .and_then(|v| v.as_str())
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let (Some(pid), Some(starttime_ticks)) = (pid, starttime_ticks) {
            return Some(RecordedHolderPid {
                pid,
                starttime_ticks,
                cmdline_digest,
            });
        }
        // Historical record for this session lacked `starttime_ticks` -> fail closed (do not fall
        // back to an even older hook record).
        return None;
    }
    None
}

struct NativeHolderLookup {
    native_id: Option<String>,
    expected_file_path: Option<PathBuf>,
    claude_hook_binding: Option<RecordedHolderPid>,
    codex_registry_binding: Option<RecordedHolderPid>,
}

/// Resolve native session ID and exact per-harness identity artifacts for holder scanning.
async fn lookup_native_conversation_ref(
    state: &AppState,
    row: &SessionRow,
    harness: SupportedTakeoverHarness,
) -> NativeHolderLookup {
    let mut native_id = row
        .harness_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut expected_file_path: Option<PathBuf> = None;
    let mut claude_hook_binding: Option<RecordedHolderPid> = None;
    let codex_registry_binding: Option<RecordedHolderPid> = None;

    match harness {
        SupportedTakeoverHarness::Claude => {
            if let Ok(Some(cs)) =
                nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&state.store)
                    .find_by_runtime_id(&row.session_id)
                    .await
            {
                if native_id.is_none() {
                    native_id = cs.claude_session_id;
                }
                if let Some(tp) = cs.transcript_path {
                    expected_file_path = Some(PathBuf::from(tp));
                }
            }
            if let Some(ref nid) = native_id {
                claude_hook_binding = read_claude_session_start_hook_binding(
                    state.nexus_home(),
                    &row.session_id,
                    nid,
                );
            }
        }
        SupportedTakeoverHarness::Codex => {
            let mut stored_codex_home: Option<PathBuf> = None;
            if let Ok(Some(cs)) =
                nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&state.store)
                    .find_by_runtime_id(&row.session_id)
                    .await
            {
                if native_id.is_none() {
                    native_id = cs.codex_thread_id;
                }
                stored_codex_home = cs.codex_home;
                if let Some(rp) = cs.rollout_path {
                    expected_file_path = Some(rp);
                }
                // NOTE (T-1864 r5): `cs.app_server_pid` is a bare persisted numeric PID with no
                // birth `starttime_ticks`. We intentionally DO NOT construct a
                // `RecordedHolderPid` from it, because the PID could have been reused by a
                // different Codex process before our scan ran. Codex holders therefore require
                // live exact rollout FD proof (`CodexExactRolloutFd`) unless a birth-fenced
                // `(pid, starttime_ticks)` binding is recorded at bind time.
            }
            if expected_file_path.is_none() {
                if let Some(ref tid) = native_id {
                    for home in crate::daemon::proxy_control::codex_route::candidate_codex_homes(
                        &[],
                        stored_codex_home.as_deref(),
                    ) {
                        if let Some(found) =
                            nexus_harness_codex::rollout_trim::find_codex_rollout_path(&home, tid)
                        {
                            expected_file_path = Some(found);
                            break;
                        }
                    }
                }
            }
        }
        SupportedTakeoverHarness::Agy => {}
    }

    NativeHolderLookup {
        native_id,
        expected_file_path,
        claude_hook_binding,
        codex_registry_binding,
    }
}

/// Inspect and enforce external-holder policy right before reviving a runtime in Nexus.
///
/// - Only `claude`, `codex`, and `agy` are supported for takeover (sole-owner takeover rule). Any other
///   harness refuses explicit operator takeover cleanly without killing anything.
/// - Registered identities (`row.agent_id.is_some()`): automatically stops verified non-Nexus
///   holders using `pidfd` + `starttime_ticks` + exact identity rechecks, logs at `warn`, and
///   returns `Ok(())`.
/// - Unregistered conversations: automatically takes over verified idle/stale holders; for active
///   interactive holders returns a non-terminal hold error unless `force_operator_takeover` is set.
/// - Ambiguous ownership ALWAYS fails closed without signaling any process.
pub async fn resolve_external_holders_before_revive(
    state: &AppState,
    row: &SessionRow,
    harness: &str,
    force_operator_takeover: bool,
) -> Result<(), ContractError> {
    let Some(supported) = SupportedTakeoverHarness::parse(harness) else {
        if force_operator_takeover {
            return Err(ContractError {
                code: -32602,
                message: format!(
                    "external holder takeover is unsupported for harness '{harness}'; only claude, codex, and agy are supported"
                ),
            });
        }
        return Ok(());
    };

    let lookup = lookup_native_conversation_ref(state, row, supported).await;
    let Some(native_id) = lookup.native_id else {
        return Ok(());
    };

    let mut excluded: HashSet<u32> = HashSet::new();
    excluded.insert(std::process::id());
    if let Some(sup) = state.pty.as_ref() {
        if let Some(pid) = sup.bound_harness_pid(&row.session_id) {
            excluded.insert(pid);
        }
    }

    let proof_ctx = HolderProofContext {
        expected_file_path: lookup.expected_file_path.as_deref(),
        claude_hook_binding: lookup.claude_hook_binding,
        codex_registry_binding: lookup.codex_registry_binding,
        excluded_pids: Some(&excluded),
    };

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let holders = match scan_external_holders_in_proc_checked(
        Path::new("/proc"),
        supported,
        &native_id,
        &excluded,
        &proof_ctx,
        now_secs,
    ) {
        Ok(holders) => holders,
        Err(ambiguity) => {
            tracing::warn!(
                target: "nexus::revive",
                event = "runtime.external_holder.ambiguous",
                outcome = "fail",
                session_id = %row.session_id,
                agent = row.name.as_deref().unwrap_or(""),
                harness = supported.canonical_name(),
                native_session_id = %native_id,
                reason = %ambiguity,
                "refusing unsafe takeover because external holder ownership is ambiguous"
            );
            return Err(ContractError {
                code: -32004,
                message: format!("{EXTERNAL_HOLDER_AMBIGUOUS_MESSAGE}: {ambiguity}"),
            });
        }
    };

    if holders.is_empty() {
        if clear_for_session(&row.session_id) {
            emit_holder_update(state, &row.session_id, row.agent_id.as_deref(), None).await;
        }
        return Ok(());
    }

    let registered_identity = row
        .agent_id
        .as_deref()
        .is_some_and(|id| !id.trim().is_empty());

    for holder in holders {
        let decision = if force_operator_takeover {
            HolderDecision::AutoTakeover {
                reason: "operator_takeover",
            }
        } else {
            decide_holder_action(registered_identity, &holder)
        };
        match decision {
            HolderDecision::AutoTakeover { reason } => {
                tracing::warn!(
                    target: "nexus::revive",
                    event = "runtime.external_holder.auto_takeover",
                    outcome = "ok",
                    session_id = %row.session_id,
                    agent_id = row.agent_id.as_deref().unwrap_or(""),
                    agent = row.name.as_deref().unwrap_or(""),
                    harness = %holder.harness,
                    native_session_id = %holder.native_session_id,
                    pid = holder.pid,
                    starttime_ticks = holder.fence.starttime_ticks,
                    proof = ?holder.proof,
                    command = %holder.command,
                    terminal = holder.terminal.as_deref().unwrap_or("none"),
                    reason,
                    "stopping verified non-Nexus conversation holder via pidfd before revive"
                );
                if let Err(err) =
                    stop_holder_safely_fenced(&holder, &proof_ctx, DEFAULT_HOLDER_STOP_GRACE).await
                {
                    tracing::warn!(
                        target: "nexus::revive",
                        event = "runtime.external_holder.stop_failed",
                        outcome = "fail",
                        session_id = %row.session_id,
                        pid = holder.pid,
                        error = %err,
                        "failed to stop non-Nexus conversation holder"
                    );
                    return Err(ContractError {
                        code: -32004,
                        message: format!(
                            "external holder pid {} could not be stopped safely: {err}",
                            holder.pid
                        ),
                    });
                }
            }
            HolderDecision::AskOperatorTakeover => {
                let detected_at_ms = nexus_common::now();
                tracing::warn!(
                    target: "nexus::revive",
                    event = "runtime.external_holder.detected",
                    outcome = "held",
                    session_id = %row.session_id,
                    agent = row.name.as_deref().unwrap_or(""),
                    harness = %holder.harness,
                    native_session_id = %holder.native_session_id,
                    pid = holder.pid,
                    starttime_ticks = holder.fence.starttime_ticks,
                    proof = ?holder.proof,
                    command = %holder.command,
                    terminal = holder.terminal.as_deref().unwrap_or("none"),
                    "unregistered conversation is open in an active interactive terminal; holding deliveries until takeover or exit"
                );
                record_active_holder(ActiveExternalHolderRecord {
                    session_id: row.session_id.0.clone(),
                    agent_id: row.agent_id.clone(),
                    agent_name: row.name.clone(),
                    holder: holder.clone(),
                    detected_at_ms,
                });
                emit_holder_update(
                    state,
                    &row.session_id,
                    row.agent_id.as_deref(),
                    Some(&holder),
                )
                .await;
                ensure_holder_exit_watcher(
                    state.clone(),
                    row.session_id.clone(),
                    holder.pid,
                    holder.fence.starttime_ticks,
                );
                return Err(ContractError {
                    code: -32004,
                    message: format!(
                        "{EXTERNAL_HOLDER_INTERACTIVE_HOLD_MESSAGE}: pid {} ({})",
                        holder.pid, holder.command
                    ),
                });
            }
        }
    }

    if clear_for_session(&row.session_id) {
        emit_holder_update(state, &row.session_id, row.agent_id.as_deref(), None).await;
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    /// Write a `/proc/<pid>` fixture with realistic Linux `stat` (22+ fields including `starttime`).
    fn fake_proc_entry_full(
        root: &Path,
        pid: u32,
        ppid: u32,
        comm: &str,
        argv: &[&str],
        tty_nr: i64,
        starttime_ticks: u64,
        fds: &[(&str, &str)],
    ) {
        let dir = root.join(pid.to_string());
        let _ = fs::remove_dir_all(dir.join("fd"));
        fs::create_dir_all(dir.join("fd")).unwrap();
        let mut cmd = Vec::new();
        for a in argv {
            cmd.extend_from_slice(a.as_bytes());
            cmd.push(0);
        }
        fs::write(dir.join("cmdline"), cmd).unwrap();
        // Fields after `)`: [0]=state [1]=ppid [2]=pgrp [3]=session [4]=tty_nr
        // [5]=tpgid [6..=14]=9 zeros [15]=prio(20) [16]=nice(0) [17]=threads(1) [18]=itreal(0) [19]=starttime
        let stat_line = format!(
            "{pid} ({comm}) S {ppid} {pid} {pid} {tty_nr} -1 0 0 0 0 0 0 0 0 0 20 0 1 0 {starttime_ticks} 0 0\n"
        );
        fs::write(dir.join("stat"), stat_line).unwrap();
        for (fd_name, target) in fds {
            let link_path = dir.join("fd").join(fd_name);
            let _ = fs::remove_file(&link_path);
            let _ = symlink(target, link_path);
        }
    }

    fn dummy_holder(pid: u32, interactive: bool) -> ExternalHolderInfo {
        ExternalHolderInfo {
            pid,
            harness: "claude".into(),
            command: "claude --resume 12345678-aaaa-bbbb-cccc-1234567890ab".into(),
            terminal: interactive.then(|| "/dev/pts/3".into()),
            interactive,
            stale_or_idle: !interactive,
            native_session_id: "12345678-aaaa-bbbb-cccc-1234567890ab".into(),
            proof: HolderProofKind::ClaudeExactCliFlag,
            fence: ProcessIdentityFence {
                pid,
                starttime_ticks: 9999,
                cmdline_digest: "deadbeef".into(),
                exe_path: None,
            },
        }
    }

    #[test]
    fn registered_identity_always_auto_takes_over_even_interactive_tty() {
        let holder = dummy_holder(4242, true);
        assert_eq!(
            decide_holder_action(true, &holder),
            HolderDecision::AutoTakeover {
                reason: "registered_identity_sole_owner"
            }
        );
    }

    #[test]
    fn unregistered_idle_holder_auto_takes_over_interactive_asks_operator() {
        assert_eq!(
            decide_holder_action(false, &dummy_holder(1001, false)),
            HolderDecision::AutoTakeover {
                reason: "unregistered_idle_or_stale_holder"
            }
        );
        assert_eq!(
            decide_holder_action(false, &dummy_holder(1001, true)),
            HolderDecision::AskOperatorTakeover
        );
    }

    #[test]
    fn claude_exact_proof_ignores_prompt_substring_shared_daemon_fd_and_bare_8char_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let native_id = "9364a9e3-1239-4cfb-b378-471f1fb0d799";
        let transcript = tmp.path().join(format!("{native_id}.jsonl"));
        fs::write(&transcript, "{}\n").unwrap();

        // 1. Unrelated Claude process whose prompt text mentions native_id -> MUST NOT MATCH!
        fake_proc_entry_full(
            tmp.path(),
            5010,
            1,
            "claude",
            &[
                "/usr/local/bin/claude",
                "-p",
                &format!("please inspect session {native_id} logs"),
            ],
            34821,
            1000,
            &[("0", "/dev/pts/1")],
        );
        // 2. Unrelated Claude process mentioning native_id after `--` -> MUST NOT MATCH!
        fake_proc_entry_full(
            tmp.path(),
            5011,
            1,
            "claude",
            &["/usr/local/bin/claude", "--", "--resume", native_id],
            0,
            1001,
            &[],
        );
        // 3. Shared `claude.exe daemon run` holding a matching FD -> MUST NEVER MATCH DIRECTLY!
        fake_proc_entry_full(
            tmp.path(),
            5012,
            1,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "daemon", "run"],
            0,
            1002,
            &[("9", transcript.to_str().unwrap())],
        );
        // 4. Bare `claude bg-pty-host` with 8-char prefix socket and NO verified child -> MUST NOT MATCH!
        fake_proc_entry_full(
            tmp.path(),
            5013,
            5012,
            "claude",
            &[
                "claude",
                "bg-pty-host",
                "--bg-pty-host",
                "/tmp/cc-daemon-1000/311d3230/pty/9364a9e3.sock",
            ],
            0,
            1003,
            &[],
        );

        let ctx = HolderProofContext {
            expected_file_path: Some(&transcript),
            claude_hook_binding: None,
            codex_registry_binding: None,
            excluded_pids: None,
        };
        let found = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            native_id,
            &HashSet::new(),
            &ctx,
            1_700_000_000,
        )
        .expect("scan must succeed cleanly");
        assert!(
            found.is_empty(),
            "prompt substrings, post-`--` args, shared daemon FDs, and bare 8-char prefixes must NOT match: {found:?}"
        );

        // 5. Exact `--session-id` / transcript FD / SessionStart hook pid DO match!
        fake_proc_entry_full(
            tmp.path(),
            5020,
            1,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "--session-id", native_id],
            34822,
            1020,
            &[("0", "/dev/pts/5")],
        );
        fake_proc_entry_full(
            tmp.path(),
            5021,
            1,
            "claude",
            &["/usr/local/bin/claude"],
            0,
            1021,
            &[("7", transcript.to_str().unwrap())],
        );
        fake_proc_entry_full(
            tmp.path(),
            5022,
            1,
            "claude",
            &["/usr/local/bin/claude"],
            0,
            1022,
            &[],
        );
        let ctx_with_hook = HolderProofContext {
            expected_file_path: Some(&transcript),
            claude_hook_binding: Some(RecordedHolderPid {
                pid: 5022,
                starttime_ticks: 1022,
                cmdline_digest: None,
            }),
            codex_registry_binding: None,
            excluded_pids: None,
        };
        let matched = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            native_id,
            &HashSet::new(),
            &ctx_with_hook,
            1_700_000_000,
        )
        .unwrap();
        let by_pid: HashMap<u32, HolderProofKind> =
            matched.iter().map(|h| (h.pid, h.proof.clone())).collect();
        assert_eq!(
            by_pid.get(&5020),
            Some(&HolderProofKind::ClaudeExactCliFlag)
        );
        assert_eq!(
            by_pid.get(&5021),
            Some(&HolderProofKind::ClaudeExactTranscriptFd)
        );
        assert_eq!(
            by_pid.get(&5022),
            Some(&HolderProofKind::ClaudeSessionStartHook)
        );
        assert_eq!(by_pid.len(), 3);
    }

    #[test]
    fn agy_exact_conversation_token_rejects_prompt_and_substrings() {
        let tmp = tempfile::tempdir().unwrap();
        let conv_id = "4720722b-7b65-4de6-b110-c9d66bc748e2";

        // Prompt containing UUID substring -> MUST NOT MATCH.
        fake_proc_entry_full(
            tmp.path(),
            7001,
            1,
            "agy",
            &["/usr/local/bin/agy", "-p", &format!("check {conv_id}")],
            0,
            2001,
            &[],
        );
        // Partial substring after --conversation -> MUST NOT MATCH.
        fake_proc_entry_full(
            tmp.path(),
            7002,
            1,
            "agy",
            &[
                "/usr/local/bin/agy",
                "--conversation",
                &format!("{conv_id}-extra"),
            ],
            0,
            2002,
            &[],
        );
        // After `--` -> MUST NOT MATCH.
        fake_proc_entry_full(
            tmp.path(),
            7003,
            1,
            "agy",
            &["/usr/local/bin/agy", "--", "--conversation", conv_id],
            0,
            2003,
            &[],
        );
        // Exact `--conversation <uuid>` -> MUST MATCH.
        fake_proc_entry_full(
            tmp.path(),
            7004,
            1,
            "agy",
            &["/usr/local/bin/agy", "--conversation", conv_id],
            0,
            2004,
            &[],
        );
        // Exact `--conversation=<uuid>` -> MUST MATCH.
        fake_proc_entry_full(
            tmp.path(),
            7005,
            1,
            "antigravity",
            &[
                "/usr/local/bin/antigravity",
                &format!("--conversation={conv_id}"),
            ],
            0,
            2005,
            &[],
        );

        let found = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Agy,
            conv_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .unwrap();
        let pids: Vec<u32> = found.iter().map(|h| h.pid).collect();
        assert_eq!(pids, vec![7004, 7005]);
        assert!(found
            .iter()
            .all(|h| h.proof == HolderProofKind::AgyExactConversationArg));
    }

    #[test]
    fn codex_exact_rollout_fd_and_registry_reject_argv_substrings() {
        let tmp = tempfile::tempdir().unwrap();
        let tid = "01a273a1-f10c-7be0-a26e-474f5f489454";
        let rollout = tmp.path().join(format!("rollout-2026-12-14-{tid}.jsonl"));
        let unrelated = tmp.path().join(format!("note-about-{tid}.txt"));
        fs::write(&rollout, "{}\n").unwrap();
        fs::write(&unrelated, "notes\n").unwrap();

        // Argv substring only -> MUST NOT MATCH.
        fake_proc_entry_full(
            tmp.path(),
            8001,
            1,
            "codex",
            &["/usr/bin/codex", "exec", &format!("debug thread {tid}")],
            0,
            3001,
            &[("4", unrelated.to_str().unwrap())],
        );
        // Exact full rollout path open FD -> MUST MATCH.
        fake_proc_entry_full(
            tmp.path(),
            8002,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            3002,
            &[("8", rollout.to_str().unwrap())],
        );
        // App-server registry PID -> MUST MATCH.
        fake_proc_entry_full(
            tmp.path(),
            8003,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            3003,
            &[],
        );

        let ctx = HolderProofContext {
            expected_file_path: Some(&rollout),
            claude_hook_binding: None,
            codex_registry_binding: Some(RecordedHolderPid {
                pid: 8003,
                starttime_ticks: 3003,
                cmdline_digest: None,
            }),
            excluded_pids: None,
        };
        let found = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Codex,
            tid,
            &HashSet::new(),
            &ctx,
            1_700_000_000,
        )
        .unwrap();
        let by_pid: HashMap<u32, HolderProofKind> =
            found.iter().map(|h| (h.pid, h.proof.clone())).collect();
        assert_eq!(
            by_pid.get(&8002),
            Some(&HolderProofKind::CodexExactRolloutFd)
        );
        assert_eq!(
            by_pid.get(&8003),
            Some(&HolderProofKind::CodexAppServerRegistry)
        );
        assert_eq!(by_pid.len(), 2);
    }

    #[test]
    fn unsupported_harnesses_parse_none_and_never_match() {
        assert_eq!(
            SupportedTakeoverHarness::parse("claude"),
            Some(SupportedTakeoverHarness::Claude)
        );
        assert_eq!(
            SupportedTakeoverHarness::parse("codex"),
            Some(SupportedTakeoverHarness::Codex)
        );
        assert_eq!(
            SupportedTakeoverHarness::parse("agy"),
            Some(SupportedTakeoverHarness::Agy)
        );
        assert_eq!(
            SupportedTakeoverHarness::parse("antigravity"),
            Some(SupportedTakeoverHarness::Agy)
        );
        assert_eq!(SupportedTakeoverHarness::parse("opencode"), None);
        assert_eq!(SupportedTakeoverHarness::parse("hermes"), None);
        assert_eq!(SupportedTakeoverHarness::parse("custom"), None);
    }

    #[test]
    fn claude_verified_bg_pty_host_and_orphan_transient_daemon_vs_shared_daemon() {
        let tmp = tempfile::tempdir().unwrap();
        let native_id = "9364a9e3-1239-4cfb-b378-471f1fb0d799";

        fake_proc_entry_full(
            tmp.path(),
            6000,
            1,
            "claude.exe",
            &[
                "/opt/claude/bin/claude.exe",
                "daemon",
                "run",
                "--origin",
                "transient",
            ],
            0,
            4000,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6001,
            6000,
            "claude",
            &[
                "claude",
                "bg-pty-host",
                "--bg-pty-host",
                "/tmp/cc-daemon-1000/311d3230/pty/9364a9e3.sock",
            ],
            0,
            4001,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6002,
            6001,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "--session-id", native_id],
            0,
            4002,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6003,
            6000,
            "claude",
            &[
                "claude",
                "bg-pty-host",
                "--bg-pty-host",
                "/tmp/cc-daemon-1000/311d3230/spare/a7b3617b.pty.sock",
            ],
            0,
            4003,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6004,
            6003,
            "claude",
            &[
                "claude",
                "bg-spare",
                "--bg-spare",
                "/tmp/cc-daemon-1000/311d3230/spare/a7b3617b.claim.sock",
            ],
            0,
            4004,
            &[],
        );

        let found = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            native_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .unwrap();
        let pids: HashSet<u32> = found.iter().map(|h| h.pid).collect();
        assert!(pids.contains(&6002));
        assert!(pids.contains(&6001));
        assert!(pids.contains(&6003));
        assert!(pids.contains(&6004));
        assert!(pids.contains(&6000));
        assert_eq!(found.last().map(|h| h.pid), Some(6000));

        // Add an unrelated active Claude session under daemon 6000 -> daemon 6000 & spares excluded!
        fake_proc_entry_full(
            tmp.path(),
            6010,
            6000,
            "claude",
            &[
                "claude",
                "bg-pty-host",
                "--bg-pty-host",
                "/tmp/cc-daemon-1000/311d3230/pty/deadbeef.sock",
            ],
            0,
            4010,
            &[],
        );
        let shared = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            native_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .unwrap();
        let shared_pids: HashSet<u32> = shared.iter().map(|h| h.pid).collect();
        assert!(shared_pids.contains(&6002));
        assert!(shared_pids.contains(&6001));
        assert!(!shared_pids.contains(&6000));
        assert!(!shared_pids.contains(&6003));
        assert!(!shared_pids.contains(&6004));
        assert!(!shared_pids.contains(&6010));

        // Add an unrelated child directly inside bg-pty-host 6001 -> fail closed with ambiguity!
        fake_proc_entry_full(
            tmp.path(),
            6011,
            6001,
            "bash",
            &["bash", "-c", "unrelated"],
            0,
            4011,
            &[],
        );
        let err = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            native_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .expect_err("ambiguous bg-pty-host with unrelated child must fail closed");
        assert!(err.reason.contains("unrelated or excluded child"));
    }

    #[tokio::test]
    async fn fenced_stop_refuses_pid_reuse_and_changed_session_before_sigkill() {
        let tmp = tempfile::tempdir().unwrap();
        let native_id = "9364a9e3-1239-4cfb-b378-471f1fb0d799";
        let other_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

        // Build exact holder fixture at starttime 5000.
        fake_proc_entry_full(
            tmp.path(),
            9100,
            1,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "--session-id", native_id],
            0,
            5000,
            &[],
        );
        let holders = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            native_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .unwrap();
        assert_eq!(holders.len(), 1);
        let holder = &holders[0];
        assert_eq!(holder.fence.starttime_ticks, 5000);

        // Case 1: PID reuse BEFORE SIGTERM (starttime_ticks changed to 5999) -> ZERO signals sent!
        fake_proc_entry_full(
            tmp.path(),
            9100,
            1,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "--session-id", native_id],
            0,
            5999,
            &[],
        );
        let mut sent = Vec::new();
        let outcome = stop_holder_fenced_with_sender(
            tmp.path(),
            holder,
            &HolderProofContext::default(),
            Duration::from_millis(40),
            |sig| {
                sent.push(sig);
                Ok(true)
            },
        )
        .await
        .expect("PID reuse before TERM must exit cleanly without signaling");
        assert_eq!(outcome, StopHolderOutcome::AlreadyExitedOrPidReused);
        assert!(sent.is_empty(), "zero signals may be sent on PID reuse");

        // Case 2: PID reuse DURING grace period (after TERM, before SIGKILL) -> TERM only, ZERO SIGKILL!
        fake_proc_entry_full(
            tmp.path(),
            9100,
            1,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "--session-id", native_id],
            0,
            5000,
            &[],
        );
        let mut sent2 = Vec::new();
        let proc_dir_for_cb = tmp.path().to_path_buf();
        let outcome2 = stop_holder_fenced_with_sender(
            tmp.path(),
            holder,
            &HolderProofContext::default(),
            Duration::from_millis(60),
            |sig| {
                sent2.push(sig);
                if sig == libc::SIGTERM {
                    // Simulate process exiting and a brand-new process reusing PID 9100 with new starttime!
                    fake_proc_entry_full(
                        &proc_dir_for_cb,
                        9100,
                        1,
                        "postgres",
                        &["postgres", "-D", "/var/lib/pg"],
                        0,
                        7777,
                        &[],
                    );
                }
                Ok(true)
            },
        )
        .await
        .expect("PID reuse during grace must stop without SIGKILL");
        assert_eq!(sent2, vec![libc::SIGTERM]);
        assert_eq!(outcome2, StopHolderOutcome::StoppedGracefully);

        // Case 3: Same starttime_ticks, but process changed session (or swapped open FD) before SIGKILL!
        // Use Codex exact rollout FD proof so cmdline stays identical while FD swaps to another thread.
        let rollout_a = tmp.path().join("rollout-2026-12-14-01a273a1-aaaa.jsonl");
        let rollout_b = tmp.path().join("rollout-2026-12-14-01a273a1-bbbb.jsonl");
        fs::write(&rollout_a, "{}\n").unwrap();
        fs::write(&rollout_b, "{}\n").unwrap();
        fake_proc_entry_full(
            tmp.path(),
            9200,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            6000,
            &[("7", rollout_a.to_str().unwrap())],
        );
        let codex_ctx = HolderProofContext {
            expected_file_path: Some(&rollout_a),
            claude_hook_binding: None,
            codex_registry_binding: None,
            excluded_pids: None,
        };
        let codex_holders = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Codex,
            "01a273a1-aaaa",
            &HashSet::new(),
            &codex_ctx,
            1_700_000_000,
        )
        .unwrap();
        assert_eq!(codex_holders.len(), 1);
        let codex_holder = &codex_holders[0];
        let mut sent3 = Vec::new();
        let proc_dir_for_cb2 = tmp.path().to_path_buf();
        let rollout_b_str = rollout_b.to_str().unwrap().to_string();
        let err3 = stop_holder_fenced_with_sender(
            tmp.path(),
            codex_holder,
            &codex_ctx,
            Duration::from_millis(60),
            |sig| {
                sent3.push(sig);
                if sig == libc::SIGTERM {
                    // Same PID, same starttime, same cmdline, but FD switched to rollout_b!
                    fake_proc_entry_full(
                        &proc_dir_for_cb2,
                        9200,
                        1,
                        "codex",
                        &["/usr/bin/codex", "app-server"],
                        0,
                        6000,
                        &[("7", &rollout_b_str)],
                    );
                }
                Ok(true)
            },
        )
        .await
        .expect_err("changed session before SIGKILL must refuse escalation");
        assert_eq!(sent3, vec![libc::SIGTERM]);
        assert!(
            err3.contains("refusing SIGKILL escalation"),
            "unexpected error: {err3}"
        );
        let _ = other_id;
    }

    #[test]
    fn sanitize_command_summary_redacts_secret_flags() {
        let argv = vec![
            "claude".into(),
            "--resume".into(),
            "sess-123".into(),
            "--api-key".into(),
            "sk-secret-value".into(),
            "--token=tok-secret".into(),
        ];
        let summary = sanitize_command_summary(&argv);
        assert!(!summary.contains("sk-secret-value"));
        assert!(!summary.contains("tok-secret"));
        assert!(summary.contains("--resume sess-123"));
        assert!(summary.contains("[REDACTED]"));
    }

    #[test]
    fn pre_scan_pid_reuse_rejects_historical_claude_hook_and_codex_registry_pids() {
        let tmp = tempfile::tempdir().unwrap();
        let nexus_home = tmp.path().join("nexus-home");
        let proc_root = tmp.path().join("proc");
        fs::create_dir_all(&proc_root).unwrap();

        let target_claude_id = "9364a9e3-1239-4cfb-b378-471f1fb0d799";
        let other_claude_id = "11111111-2222-3333-4444-555555555555";
        let session_id = SessionId("s_test_claude".to_string());
        let hooks_dir = nexus_home
            .join("claude-sessions")
            .join(&session_id.0)
            .join("bridge");
        fs::create_dir_all(&hooks_dir).unwrap();

        // 1. Legacy historical SessionStart hook with ONLY numeric `pid` (no `starttime_ticks`)
        //    MUST return None so a reused PID before scan cannot get a fresh fence.
        fs::write(
            hooks_dir.join("hooks.jsonl"),
            format!(
                "{{\"event\":\"SessionStart\",\"session_id\":\"{target_claude_id}\",\"pid\":5100}}\n"
            ),
        )
        .unwrap();
        assert!(
            read_claude_session_start_hook_binding(
                nexus_home.to_str().unwrap(),
                &session_id,
                target_claude_id
            )
            .is_none(),
            "historical hook PID without starttime_ticks must never be accepted"
        );

        // 2. Birth-fenced SessionStart hook (pid 5100, starttime_ticks 1000) when PID 5100 was
        //    reused BEFORE the scan by a DIFFERENT Claude process (starttime_ticks 2000) ->
        //    MUST NOT match!
        fs::write(
            hooks_dir.join("hooks.jsonl"),
            format!(
                "{{\"event\":\"SessionStart\",\"session_id\":\"{target_claude_id}\",\"pid\":5100,\"starttime_ticks\":1000}}\n"
            ),
        )
        .unwrap();
        let claude_binding = read_claude_session_start_hook_binding(
            nexus_home.to_str().unwrap(),
            &session_id,
            target_claude_id,
        )
        .expect("hook with non-zero starttime_ticks parses into RecordedHolderPid");
        assert_eq!(claude_binding.pid, 5100);
        assert_eq!(claude_binding.starttime_ticks, 1000);

        // Process reusing PID 5100 BEFORE scan (new starttime_ticks = 2000).
        fake_proc_entry_full(
            &proc_root,
            5100,
            1,
            "claude",
            &["/usr/local/bin/claude"],
            0,
            2000,
            &[],
        );
        let claude_ctx = HolderProofContext {
            expected_file_path: None,
            claude_hook_binding: Some(claude_binding.clone()),
            codex_registry_binding: None,
            excluded_pids: None,
        };
        let reused_claude = scan_external_holders_in_proc_checked(
            &proc_root,
            SupportedTakeoverHarness::Claude,
            target_claude_id,
            &HashSet::new(),
            &claude_ctx,
            1_700_000_000,
        )
        .unwrap();
        assert!(
            reused_claude.is_empty(),
            "pre-scan PID reuse (starttime 1000 -> 2000) must never match: {reused_claude:?}"
        );

        // 3. Even if starttime_ticks matches, a contradicting live `--session-id <other>` flag
        //    MUST reject the binding!
        fake_proc_entry_full(
            &proc_root,
            5100,
            1,
            "claude",
            &["/usr/local/bin/claude", "--session-id", other_claude_id],
            0,
            1000,
            &[],
        );
        let contradicted_claude = scan_external_holders_in_proc_checked(
            &proc_root,
            SupportedTakeoverHarness::Claude,
            target_claude_id,
            &HashSet::new(),
            &claude_ctx,
            1_700_000_000,
        )
        .unwrap();
        assert!(contradicted_claude.is_empty());

        // 4. Codex birth-fenced registry binding (pid 8100, starttime 3000) when PID 8100 was
        //    reused BEFORE scan by a different Codex app-server (starttime 4000) -> MUST NOT match!
        let target_tid = "01a273a1-f10c-7be0-a26e-474f5f489454";
        let other_tid = "99999999-aaaa-bbbb-cccc-dddddddddddd";
        let target_rollout = tmp
            .path()
            .join(format!("rollout-2026-12-14-{target_tid}.jsonl"));
        let other_rollout = tmp
            .path()
            .join(format!("rollout-2026-12-14-{other_tid}.jsonl"));
        fs::write(&target_rollout, "{}\n").unwrap();
        fs::write(&other_rollout, "{}\n").unwrap();

        fake_proc_entry_full(
            &proc_root,
            8100,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            4000,
            &[],
        );
        let codex_ctx = HolderProofContext {
            expected_file_path: Some(&target_rollout),
            claude_hook_binding: None,
            codex_registry_binding: Some(RecordedHolderPid {
                pid: 8100,
                starttime_ticks: 3000,
                cmdline_digest: None,
            }),
            excluded_pids: None,
        };
        let reused_codex = scan_external_holders_in_proc_checked(
            &proc_root,
            SupportedTakeoverHarness::Codex,
            target_tid,
            &HashSet::new(),
            &codex_ctx,
            1_700_000_000,
        )
        .unwrap();
        assert!(
            reused_codex.is_empty(),
            "pre-scan Codex PID reuse (starttime 3000 -> 4000) must never match: {reused_codex:?}"
        );

        // 5. Same starttime_ticks (3000) for Codex, but live FD holds a DIFFERENT rollout -> rejected!
        fake_proc_entry_full(
            &proc_root,
            8100,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            3000,
            &[("7", other_rollout.to_str().unwrap())],
        );
        let switched_codex = scan_external_holders_in_proc_checked(
            &proc_root,
            SupportedTakeoverHarness::Codex,
            target_tid,
            &HashSet::new(),
            &codex_ctx,
            1_700_000_000,
        );
        assert!(
            switched_codex.is_err(),
            "same starttime_ticks with another rollout FD open must fail closed: {switched_codex:?}"
        );
    }

    #[tokio::test]
    async fn multi_thread_codex_and_claude_holders_refused_at_scan_and_between_term_and_kill() {
        let tmp = tempfile::tempdir().unwrap();
        let target_tid = "01a273a1-f10c-7be0-a26e-474f5f489454";
        let other_tid = "99999999-aaaa-bbbb-cccc-dddddddddddd";
        let target_rollout = tmp
            .path()
            .join(format!("rollout-2026-12-14-{target_tid}.jsonl"));
        let other_rollout = tmp
            .path()
            .join(format!("rollout-2026-12-14-{other_tid}.jsonl"));
        fs::write(&target_rollout, "{}\n").unwrap();
        fs::write(&other_rollout, "{}\n").unwrap();

        // 1. Shared Codex app-server holding BOTH target AND other rollout initially ->
        //    MUST fail closed at scan time (never return a killable holder)!
        fake_proc_entry_full(
            tmp.path(),
            8500,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            7000,
            &[
                ("7", target_rollout.to_str().unwrap()),
                ("8", other_rollout.to_str().unwrap()),
            ],
        );
        let codex_ctx = HolderProofContext {
            expected_file_path: Some(&target_rollout),
            claude_hook_binding: None,
            codex_registry_binding: None,
            excluded_pids: None,
        };
        let err_initial = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Codex,
            target_tid,
            &HashSet::new(),
            &codex_ctx,
            1_700_000_000,
        )
        .expect_err("multi-thread Codex app-server holding target+other must be refused at scan");
        assert!(
            err_initial.reason.contains("shared multi-thread holder"),
            "unexpected reason: {}",
            err_initial.reason
        );

        // 2. Also refused when matched via birth-fenced registry binding + target+other open!
        let codex_reg_ctx = HolderProofContext {
            expected_file_path: Some(&target_rollout),
            claude_hook_binding: None,
            codex_registry_binding: Some(RecordedHolderPid {
                pid: 8500,
                starttime_ticks: 7000,
                cmdline_digest: None,
            }),
            excluded_pids: None,
        };
        assert!(scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Codex,
            target_tid,
            &HashSet::new(),
            &codex_reg_ctx,
            1_700_000_000,
        )
        .is_err());

        // 3. Single-thread Codex app-server holding ONLY target at scan, then opens a SECOND
        //    rollout BETWEEN scan and SIGTERM -> refuses SIGTERM with ZERO signals!
        fake_proc_entry_full(
            tmp.path(),
            8500,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            7000,
            &[("7", target_rollout.to_str().unwrap())],
        );
        let single_holders = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Codex,
            target_tid,
            &HashSet::new(),
            &codex_ctx,
            1_700_000_000,
        )
        .unwrap();
        assert_eq!(single_holders.len(), 1);
        let holder = &single_holders[0];

        fake_proc_entry_full(
            tmp.path(),
            8500,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            7000,
            &[
                ("7", target_rollout.to_str().unwrap()),
                ("8", other_rollout.to_str().unwrap()),
            ],
        );
        let mut sigs_pre_term = Vec::new();
        let err_pre_term = stop_holder_fenced_with_sender(
            tmp.path(),
            holder,
            &codex_ctx,
            Duration::from_millis(40),
            |sig| {
                sigs_pre_term.push(sig);
                Ok(true)
            },
        )
        .await
        .expect_err("second rollout opened before SIGTERM must refuse signal");
        assert!(sigs_pre_term.is_empty());
        assert!(err_pre_term.contains("refusing SIGTERM"));

        // 4. Single-thread Codex app-server at SIGTERM, then opens a SECOND rollout BETWEEN
        //    SIGTERM and SIGKILL -> sends ONLY SIGTERM, refuses SIGKILL escalation!
        fake_proc_entry_full(
            tmp.path(),
            8500,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            7000,
            &[("7", target_rollout.to_str().unwrap())],
        );
        let mut sigs_term_only = Vec::new();
        let proc_dir_cb = tmp.path().to_path_buf();
        let target_str = target_rollout.to_str().unwrap().to_string();
        let other_str = other_rollout.to_str().unwrap().to_string();
        let err_pre_kill = stop_holder_fenced_with_sender(
            tmp.path(),
            holder,
            &codex_ctx,
            Duration::from_millis(60),
            |sig| {
                sigs_term_only.push(sig);
                if sig == libc::SIGTERM {
                    fake_proc_entry_full(
                        &proc_dir_cb,
                        8500,
                        1,
                        "codex",
                        &["/usr/bin/codex", "app-server"],
                        0,
                        7000,
                        &[("7", &target_str), ("8", &other_str)],
                    );
                }
                Ok(true)
            },
        )
        .await
        .expect_err("second rollout opened between TERM and KILL must refuse SIGKILL");
        assert_eq!(sigs_term_only, vec![libc::SIGTERM]);
        assert!(err_pre_kill.contains("refusing SIGKILL escalation"));

        // 5. Claude process holding BOTH target and another session transcript -> refused at scan!
        let c_target = "9364a9e3-1239-4cfb-b378-471f1fb0d799";
        let c_other = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
        let c_target_path = tmp.path().join(format!("{c_target}.jsonl"));
        let c_other_path = tmp.path().join(format!("{c_other}.jsonl"));
        fs::write(&c_target_path, "{}\n").unwrap();
        fs::write(&c_other_path, "{}\n").unwrap();
        fake_proc_entry_full(
            tmp.path(),
            8600,
            1,
            "claude",
            &["/usr/local/bin/claude", "--session-id", c_target],
            0,
            7100,
            &[
                ("6", c_target_path.to_str().unwrap()),
                ("7", c_other_path.to_str().unwrap()),
            ],
        );
        let claude_ctx = HolderProofContext {
            expected_file_path: Some(&c_target_path),
            claude_hook_binding: None,
            codex_registry_binding: None,
            excluded_pids: None,
        };
        assert!(scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            c_target,
            &HashSet::new(),
            &claude_ctx,
            1_700_000_000,
        )
        .is_err());
    }

    #[tokio::test]
    async fn unreadable_fd_dir_or_link_marks_matched_holder_ambiguous_at_scan_and_pre_signal() {
        let tmp = tempfile::tempdir().unwrap();
        let claude_id = "9364a9e3-1239-4cfb-b378-471f1fb0d799";

        // 1. Claude `--resume <target>` whose `fd/` directory is missing/unreadable -> Ambiguous!
        fake_proc_entry_full(
            tmp.path(),
            8701,
            1,
            "claude",
            &["/usr/local/bin/claude", "--resume", claude_id],
            0,
            7201,
            &[],
        );
        fs::remove_dir_all(tmp.path().join("8701/fd")).unwrap();
        let err_missing_fd_dir = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            claude_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .expect_err("inaccessible/missing fd dir for matched Claude --resume must fail closed");
        assert!(
            err_missing_fd_dir
                .reason
                .contains("incomplete or unreadable"),
            "unexpected reason: {}",
            err_missing_fd_dir.reason
        );

        // 2. Claude `--resume <target>` with an unreadable/non-symlink entry inside `fd/` ->
        //    `read_link` fails -> Ambiguous!
        fake_proc_entry_full(
            tmp.path(),
            8701,
            1,
            "claude",
            &["/usr/local/bin/claude", "--resume", claude_id],
            0,
            7201,
            &[],
        );
        fs::write(tmp.path().join("8701/fd/9"), b"not-a-symlink").unwrap();
        let err_bad_link = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            claude_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .expect_err("unreadable fd link for matched Claude --resume must fail closed");
        assert!(err_bad_link.reason.contains("incomplete or unreadable"));

        // 3. Codex birth-fenced registry match with unreadable/missing `fd/` -> Ambiguous!
        let tid = "01a273a1-f10c-7be0-a26e-474f5f489454";
        fake_proc_entry_full(
            tmp.path(),
            8702,
            1,
            "codex",
            &["/usr/bin/codex", "app-server"],
            0,
            7202,
            &[],
        );
        fs::remove_dir_all(tmp.path().join("8702/fd")).unwrap();
        let codex_reg_ctx = HolderProofContext {
            expected_file_path: None,
            claude_hook_binding: None,
            codex_registry_binding: Some(RecordedHolderPid {
                pid: 8702,
                starttime_ticks: 7202,
                cmdline_digest: None,
            }),
            excluded_pids: None,
        };
        let err_codex_fd = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Codex,
            tid,
            &HashSet::new(),
            &codex_reg_ctx,
            1_700_000_000,
        )
        .expect_err("inaccessible fd dir for birth-fenced Codex registry match must fail closed");
        assert!(err_codex_fd.reason.contains("incomplete or unreadable"));
        fs::remove_dir_all(tmp.path().join("8702")).unwrap();

        // 4. Readable at scan & SIGTERM, then `fd/` becomes unreadable BEFORE SIGKILL ->
        //    SIGTERM only, ZERO SIGKILL escalation!
        fake_proc_entry_full(
            tmp.path(),
            8701,
            1,
            "claude",
            &["/usr/local/bin/claude", "--resume", claude_id],
            0,
            7201,
            &[],
        );
        let holders = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            claude_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .unwrap();
        assert_eq!(holders.len(), 1);
        let holder = &holders[0];
        let mut sigs = Vec::new();
        let proc_dir_cb = tmp.path().to_path_buf();
        let err_kill = stop_holder_fenced_with_sender(
            tmp.path(),
            holder,
            &HolderProofContext::default(),
            Duration::from_millis(60),
            |sig| {
                sigs.push(sig);
                if sig == libc::SIGTERM {
                    // Make fd/ unreadable before SIGKILL escalation.
                    let _ = fs::write(proc_dir_cb.join("8701/fd/12"), b"unreadable-link");
                }
                Ok(true)
            },
        )
        .await
        .expect_err("unreadable fd link before SIGKILL must refuse escalation");
        assert_eq!(sigs, vec![libc::SIGTERM]);
        assert!(err_kill.contains("refusing SIGKILL escalation"));
    }

    #[tokio::test]
    async fn helper_exclusivity_rechecked_before_sigterm_and_sigkill() {
        let tmp = tempfile::tempdir().unwrap();
        let native_id = "9364a9e3-1239-4cfb-b378-471f1fb0d799";

        // Exclusive Claude transient daemon tree at scan time:
        //   6000 daemon run --origin transient
        //     ├── 6001 bg-pty-host (/pty/9364a9e3.sock) -> 6002 claude.exe --session-id <native_id>
        //     └── 6003 bg-pty-host (/spare/a7b3617b.pty.sock) -> 6004 bg-spare
        fake_proc_entry_full(
            tmp.path(),
            6000,
            1,
            "claude.exe",
            &[
                "/opt/claude/bin/claude.exe",
                "daemon",
                "run",
                "--origin",
                "transient",
            ],
            0,
            4000,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6001,
            6000,
            "claude",
            &[
                "claude",
                "bg-pty-host",
                "--bg-pty-host",
                "/tmp/cc-daemon-1000/311d3230/pty/9364a9e3.sock",
            ],
            0,
            4001,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6002,
            6001,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "--session-id", native_id],
            0,
            4002,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6003,
            6000,
            "claude",
            &[
                "claude",
                "bg-pty-host",
                "--bg-pty-host",
                "/tmp/cc-daemon-1000/311d3230/spare/a7b3617b.pty.sock",
            ],
            0,
            4003,
            &[],
        );
        fake_proc_entry_full(
            tmp.path(),
            6004,
            6003,
            "claude",
            &[
                "claude",
                "bg-spare",
                "--bg-spare",
                "/tmp/cc-daemon-1000/311d3230/spare/a7b3617b.claim.sock",
            ],
            0,
            4004,
            &[],
        );

        let holders = scan_external_holders_in_proc_checked(
            tmp.path(),
            SupportedTakeoverHarness::Claude,
            native_id,
            &HashSet::new(),
            &HolderProofContext::default(),
            1_700_000_000,
        )
        .unwrap();
        let daemon_holder = holders.iter().find(|h| h.pid == 6000).unwrap().clone();
        let pty_host_holder = holders.iter().find(|h| h.pid == 6001).unwrap().clone();
        let spare_holder = holders.iter().find(|h| h.pid == 6004).unwrap().clone();

        // Case A: A new unrelated session spawns under transient daemon 6000 BETWEEN scan and
        // SIGTERM -> MUST refuse SIGTERM with ZERO signals!
        fake_proc_entry_full(
            tmp.path(),
            6099,
            6000,
            "claude",
            &[
                "claude",
                "bg-pty-host",
                "--bg-pty-host",
                "/tmp/cc-daemon-1000/311d3230/pty/deadbeef.sock",
            ],
            0,
            4099,
            &[],
        );
        let mut sigs_a = Vec::new();
        let err_a = stop_holder_fenced_with_sender(
            tmp.path(),
            &daemon_holder,
            &HolderProofContext::default(),
            Duration::from_millis(40),
            |sig| {
                sigs_a.push(sig);
                Ok(true)
            },
        )
        .await
        .expect_err("transient daemon that gained an unrelated child must refuse SIGTERM");
        assert!(sigs_a.is_empty(), "zero signals may be sent: {sigs_a:?}");
        assert!(err_a.contains("refusing SIGTERM"), "unexpected: {err_a}");
        fs::remove_dir_all(tmp.path().join("6099")).unwrap();

        // Case B: A new unrelated child spawns under bg-pty-host 6001 BETWEEN scan and SIGTERM ->
        // MUST refuse SIGTERM with ZERO signals!
        fake_proc_entry_full(
            tmp.path(),
            6098,
            6001,
            "bash",
            &["bash", "-c", "unrelated-work"],
            0,
            4098,
            &[],
        );
        let mut sigs_b = Vec::new();
        let err_b = stop_holder_fenced_with_sender(
            tmp.path(),
            &pty_host_holder,
            &HolderProofContext::default(),
            Duration::from_millis(40),
            |sig| {
                sigs_b.push(sig);
                Ok(true)
            },
        )
        .await
        .expect_err("bg-pty-host that gained an unrelated child must refuse SIGTERM");
        assert!(sigs_b.is_empty());
        assert!(err_b.contains("refusing SIGTERM"), "unexpected: {err_b}");
        fs::remove_dir_all(tmp.path().join("6098")).unwrap();

        // Case C: Idle bg-spare 6004 is claimed and spawns a child between scan and SIGTERM ->
        // MUST refuse SIGTERM with ZERO signals!
        fake_proc_entry_full(
            tmp.path(),
            6096,
            6004,
            "claude.exe",
            &["/opt/claude/bin/claude.exe", "--session-id", "other-sess"],
            0,
            4096,
            &[],
        );
        let mut sigs_c = Vec::new();
        let err_c = stop_holder_fenced_with_sender(
            tmp.path(),
            &spare_holder,
            &HolderProofContext::default(),
            Duration::from_millis(40),
            |sig| {
                sigs_c.push(sig);
                Ok(true)
            },
        )
        .await
        .expect_err("claimed bg-spare with active child must refuse SIGTERM");
        assert!(sigs_c.is_empty());
        assert!(err_c.contains("refusing SIGTERM"), "unexpected: {err_c}");
        fs::remove_dir_all(tmp.path().join("6096")).unwrap();

        // Case D: Daemon 6000 is exclusive at SIGTERM, then an unrelated child spawns under 6000
        // DURING grace period BEFORE SIGKILL -> emits ONLY SIGTERM, refuses SIGKILL!
        let mut sigs_d = Vec::new();
        let proc_dir_cb = tmp.path().to_path_buf();
        let err_d = stop_holder_fenced_with_sender(
            tmp.path(),
            &daemon_holder,
            &HolderProofContext::default(),
            Duration::from_millis(60),
            |sig| {
                sigs_d.push(sig);
                if sig == libc::SIGTERM {
                    fake_proc_entry_full(
                        &proc_dir_cb,
                        6097,
                        6000,
                        "claude",
                        &[
                            "claude",
                            "bg-pty-host",
                            "--bg-pty-host",
                            "/tmp/cc-daemon-1000/311d3230/pty/cafebabe.sock",
                        ],
                        0,
                        4097,
                        &[],
                    );
                }
                Ok(true)
            },
        )
        .await
        .expect_err(
            "transient daemon that gained an unrelated child before SIGKILL must refuse escalation",
        );
        assert_eq!(sigs_d, vec![libc::SIGTERM]);
        assert!(
            err_d.contains("refusing SIGKILL escalation"),
            "unexpected: {err_d}"
        );
        fs::remove_dir_all(tmp.path().join("6097")).unwrap();

        // Case E: After leaf 6002 has exited (stopped first), bg-pty-host 6001 and exclusive
        // daemon 6000 still verify cleanly!
        fs::remove_dir_all(tmp.path().join("6002")).unwrap();
        assert_eq!(
            verify_holder_fence_in_proc(
                tmp.path(),
                &pty_host_holder,
                &HolderProofContext::default()
            ),
            FenceCheckStatus::Verified
        );
        assert_eq!(
            verify_holder_fence_in_proc(tmp.path(), &daemon_holder, &HolderProofContext::default()),
            FenceCheckStatus::Verified
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stop_holder_safely_fenced_terminates_live_process_via_pidfd() {
        // Spawn a real dummy process whose argv carries an exact agy `--conversation` token.
        let conv_id = "4720722b-7b65-4de6-b110-c9d66bc748e2";
        let mut py = std::process::Command::new("python3")
            .args([
                "-c",
                "import time, sys; time.sleep(30)",
                "agy",
                "--conversation",
                conv_id,
            ])
            .spawn()
            .expect("spawn live python3 agy fixture");
        let pid = py.id();
        // Wait briefly for exec to populate /proc/<pid>/cmdline.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut found = Vec::new();
        while tokio::time::Instant::now() < deadline {
            found = scan_external_holders_in_proc_checked(
                Path::new("/proc"),
                SupportedTakeoverHarness::Agy,
                conv_id,
                &HashSet::new(),
                &HolderProofContext::default(),
                1_700_000_000,
            )
            .unwrap();
            if found.iter().any(|h| h.pid == pid) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let holder = found
            .into_iter()
            .find(|h| h.pid == pid)
            .expect("live python3 agy fixture must be matched by exact --conversation token");

        let reaper = std::thread::spawn(move || {
            let _ = py.wait();
        });
        let outcome = stop_holder_safely_fenced(
            &holder,
            &HolderProofContext::default(),
            Duration::from_millis(800),
        )
        .await
        .expect("fenced pidfd stop must terminate live holder cleanly");
        reaper.join().unwrap();
        assert_eq!(outcome, StopHolderOutcome::StoppedGracefully);
        assert!(!is_pid_alive_with_starttime(
            Path::new("/proc"),
            pid,
            holder.fence.starttime_ticks
        ));
    }
}
