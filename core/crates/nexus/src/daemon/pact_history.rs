//! Read-only PACT saved-history reader for `session.history` and `session.history.block`.
//!
//! Enables Lens and bridge clients to read arbitrarily large (e.g. 300 MB) `.pact` chats directly
//! through Nexus Core without the Gateway:
//! - Discovers the enabled `recording.pact` / `proxy.record` recorder binary and opens `.pact`
//!   files strictly read-only via `hook-service --root <hooks> --read-only` (concurrency-bounded,
//!   minimal allowlisted environment, O(page) backwards cursor reads pinned to `snapshot`).
//! - Ports Gateway's `activeBranch.ts` rewind pruning (`supersedesClientMessageId`,
//!   `supersedesClientMessageIds[]`, `parentUuid`, cross-page carry-over, and successor peek) so
//!   rewound turns remain immutable in `.pact` while active views hide superseded turns.
//! - Joins seamlessly behind Core's SQLite hot-window turns, deduplicating by `(helperId, stepId)`,
//!   `(helperId, stepNumber)`, and `clientMessageId`, while keeping `stepNumber: null` on legacy
//!   unnumbered chats (never inventing synthetic step numbers).
//! - Encodes O(1) PACT block pointers (`pact:<b64url>`) so `session.history.block` fetches
//!   un-truncated >16 KiB blocks without scanning the `.pact` file.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use nexus_contracts::{codes, RpcError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Semaphore;

use crate::cli::plugin_registry::{load_registry, plugins_root, sha256_file, PluginState};
use crate::daemon::session_views::normalize_history_block;

pub const RECORDER_READ_ENDPOINT_FILENAME: &str = "recorder-read-endpoint.json";
const MAX_READ_ENDPOINT_FILE_BYTES: u64 = 16 * 1024;
const MAX_CONCURRENT_PACT_READERS: usize = 4;
const MAX_CONCURRENT_TURN_SAVED_READERS: usize = 1;
const TURN_SAVED_MAX_PAGES: usize = 24;
const PACT_READER_TIMEOUT: Duration = Duration::from_secs(15);
const RECORDER_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const POOLED_READ_CONN_IDLE_TTL: Duration = Duration::from_secs(25);
const PACT_CHUNK_LIMIT: usize = 60;
const PACT_MAX_CHUNKS_PER_PAGE: usize = 4;
const PACT_MAX_SCAN_CHUNKS: usize = 64;
const MAX_CARRIED_SUPERSEDED: usize = 256;
const MAX_CARRIED_SEAM_ITEMS: usize = 512;
const MAX_BLOCK_FETCH_SPAN: usize = 32;
const DEFAULT_GATEWAY_ORIGIN: &str = "http://127.0.0.1:4100";

static PACT_READER_SEMAPHORE: OnceLock<Semaphore> = OnceLock::new();
static PACT_TURN_SAVED_SEMAPHORE: OnceLock<Semaphore> = OnceLock::new();
static VERIFIED_BINARY_SHA_CACHE: OnceLock<Mutex<HashMap<PathBuf, (Option<SystemTime>, u64, String)>>> =
    OnceLock::new();

#[cfg(unix)]
type RecorderReadStream = tokio::net::UnixStream;
#[cfg(windows)]
type RecorderReadStream = tokio::net::windows::named_pipe::NamedPipeClient;

struct PooledReadConn {
    address: String,
    generation: String,
    stream: RecorderReadStream,
    last_used: Instant,
}

static RECORDER_READ_POOL: OnceLock<tokio::sync::Mutex<Vec<PooledReadConn>>> = OnceLock::new();

fn read_conn_pool() -> &'static tokio::sync::Mutex<Vec<PooledReadConn>> {
    RECORDER_READ_POOL.get_or_init(|| tokio::sync::Mutex::new(Vec::new()))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecorderReadEndpoint {
    version: u32,
    transport: String,
    address: String,
    #[serde(default)]
    generation: String,
}

pub(crate) fn recorder_unavailable_error(reason: &str, message: impl Into<String>) -> RpcError {
    RpcError {
        code: codes::INTERNAL_ERROR,
        message: message.into(),
        data: Some(json!({ "recorderUnavailable": reason })),
    }
}

pub(crate) fn is_recorder_unavailable_error(err: &RpcError) -> Option<&str> {
    err.data
        .as_ref()
        .and_then(|d| d.get("recorderUnavailable"))
        .and_then(Value::as_str)
}

fn reader_semaphore() -> &'static Semaphore {
    PACT_READER_SEMAPHORE.get_or_init(|| Semaphore::new(MAX_CONCURRENT_PACT_READERS))
}

fn turn_saved_semaphore() -> &'static Semaphore {
    PACT_TURN_SAVED_SEMAPHORE.get_or_init(|| Semaphore::new(MAX_CONCURRENT_TURN_SAVED_READERS))
}

fn cached_binary_sha256(path: &Path) -> Option<String> {
    let meta = std::fs::metadata(path).ok()?;
    let mtime = meta.modified().ok();
    let len = meta.len();
    let cache = VERIFIED_BINARY_SHA_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = cache.lock() {
        if let Some((cached_mtime, cached_len, cached_sha)) = guard.get(path) {
            if *cached_mtime == mtime && *cached_len == len {
                return Some(cached_sha.clone());
            }
        }
    }
    let computed = sha256_file(path).ok()?;
    if let Ok(mut guard) = cache.lock() {
        if guard.len() > 16 {
            guard.clear();
        }
        guard.insert(path.to_path_buf(), (mtime, len, computed.clone()));
    }
    Some(computed)
}

#[derive(Debug, Clone)]
pub(crate) struct PactReaderConfig {
    pub binary: PathBuf,
    pub hooks_root: PathBuf,
    pub gateway_origin: String,
    pub grant_issuer: Option<crate::daemon::pact_recorder::ReadGrantIssuer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OriginCursorEntry {
    pub gw: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Box<PactPageCursor>>,
    #[serde(default)]
    pub exhausted: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PactPageCursor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gw: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seam_step: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seam_turn_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seam_cids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seam_step_ids: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seam_step_nums: Vec<(String, u64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sup_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sup_parents: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub continued_turn_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub continued_turn_floors: Vec<(String, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continued_legacy_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub multi_origins: Vec<OriginCursorEntry>,
}

impl PactPageCursor {
    /// Strip carried seam dedup sets from this cursor and any nested `multi_origins` children.
    /// Used whenever an outer `PactPageCursor` or `MergedHistoryCursor` already owns the single
    /// authoritative seam sets and passes them down via `SeamContext`.
    pub(crate) fn strip_seams(&mut self) {
        self.seam_turn_ids.clear();
        self.seam_cids.clear();
        self.seam_step_ids.clear();
        self.seam_step_nums.clear();
        self.strip_nested_seams();
    }

    /// Strip carried seam dedup sets from nested `multi_origins` children while keeping this
    /// outer cursor's own seam sets intact.
    pub(crate) fn strip_nested_seams(&mut self) {
        for origin in &mut self.multi_origins {
            if let Some(child) = origin.cursor.as_deref_mut() {
                child.strip_seams();
            }
        }
    }

    /// Enforce a serialized JSON byte cap by stripping nested seam duplicates, dropping the
    /// oldest seam entries proportionally from the front of the carried vectors, and (only if
    /// still over budget) trimming carried `sup_ids` / `sup_parents` until within `max_json_bytes`.
    pub(crate) fn trim_to_json_budget(&mut self, max_json_bytes: usize) {
        self.strip_nested_seams();
        trim_seam_vecs_to_budget(
            self,
            |cur| {
                (
                    &mut cur.seam_cids,
                    &mut cur.seam_step_ids,
                    &mut cur.seam_step_nums,
                    &mut cur.seam_turn_ids,
                )
            },
            max_json_bytes,
        );
        self.trim_superseded_to_budget(max_json_bytes);
    }

    pub(crate) fn trim_superseded_to_budget(&mut self, max_json_bytes: usize) {
        for _ in 0..32 {
            if serde_json::to_string(self).map_or(0, |s| s.len()) <= max_json_bytes {
                break;
            }
            let mut changed = false;
            changed |= trim_vec_back_quarter(&mut self.sup_ids);
            changed |= trim_vec_back_quarter(&mut self.sup_parents);
            for origin in &mut self.multi_origins {
                if let Some(child) = origin.cursor.as_deref_mut() {
                    changed |= trim_vec_back_quarter(&mut child.sup_ids);
                    changed |= trim_vec_back_quarter(&mut child.sup_parents);
                }
            }
            if !changed {
                break;
            }
        }
    }
}

pub(crate) fn trim_vec_back_quarter<T>(vec: &mut Vec<T>) -> bool {
    if vec.is_empty() {
        return false;
    }
    let drop_n = (vec.len() / 4).max(1);
    let new_len = vec.len().saturating_sub(drop_n);
    vec.truncate(new_len);
    true
}

pub(crate) fn trim_seam_vecs_to_budget<T: Serialize>(
    cursor: &mut T,
    mut get_vecs: impl FnMut(
        &mut T,
    ) -> (
        &mut Vec<String>,
        &mut Vec<(String, String)>,
        &mut Vec<(String, u64)>,
        &mut Vec<String>,
    ),
    max_json_bytes: usize,
) {
    for _ in 0..32 {
        if serde_json::to_string(&*cursor).map_or(0, |s| s.len()) <= max_json_bytes {
            break;
        }
        let (cids, step_ids, step_nums, turn_ids) = get_vecs(cursor);
        let max_len = cids
            .len()
            .max(step_ids.len())
            .max(step_nums.len())
            .max(turn_ids.len());
        if max_len == 0 {
            break;
        }
        let target_len = if max_len <= 4 {
            max_len - 1
        } else {
            (max_len * 3) / 4
        };
        if cids.len() > target_len {
            let excess = cids.len() - target_len;
            cids.drain(..excess);
        }
        if step_ids.len() > target_len {
            let excess = step_ids.len() - target_len;
            step_ids.drain(..excess);
        }
        if step_nums.len() > target_len {
            let excess = step_nums.len() - target_len;
            step_nums.drain(..excess);
        }
        if turn_ids.len() > target_len {
            let excess = turn_ids.len() - target_len;
            turn_ids.drain(..excess);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PactBlockPointer {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub a: Option<String>,
    pub d: String,
    pub l: usize,
    pub r: String,
    pub aid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gw: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cid: Option<String>,
    #[serde(default)]
    pub finalized: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct SeamContext {
    pub seen_turn_ids: HashSet<String>,
    pub seen_cids: HashSet<String>,
    pub seen_step_ids: HashSet<(String, String)>,
    pub seen_step_nums: HashSet<(String, u64)>,
    pub open_main_steps: HashSet<u64>,
}

#[derive(Debug, Clone)]
pub(crate) struct PactTurnItem {
    pub turn_json: Value,
    pub canonical_turn_id: Option<String>,
    pub complete: bool,
    pub first_piece_seq: Option<u64>,
    pub max_piece_seq: Option<u64>,
    pub started_at: i64,
    pub last_step: Option<u64>,
    pub finished_main_steps: Vec<u64>,
    pub unfinished_main_steps: Vec<u64>,
    pub client_message_ids: Vec<String>,
    pub step_id_keys: Vec<(String, String)>,
    pub step_num_keys: Vec<(String, u64)>,
    pub before_cursor: Option<PactPageCursor>,
    pub has_older: bool,
    pub continues_before: bool,
}

#[derive(Debug)]
pub(crate) struct PactHistoryPageResult {
    pub turns: Vec<Value>,
    pub turn_items: Vec<PactTurnItem>,
    pub finished_main_steps: Vec<u64>,
    pub unfinished_main_steps: Vec<u64>,
    pub has_more: bool,
    pub next_cursor: Option<PactPageCursor>,
    pub resume_cursor: Option<PactPageCursor>,
}

pub(crate) enum PactOlderProbe {
    Found(PactPageCursor),
    Eof,
}

pub(crate) fn initial_pact_cursor_from_seam(seam: &SeamContext) -> PactPageCursor {
    PactPageCursor {
        c: None,
        gw: None,
        seam_step: None,
        seam_turn_ids: seam
            .seen_turn_ids
            .iter()
            .take(MAX_CARRIED_SEAM_ITEMS)
            .cloned()
            .collect(),
        seam_cids: seam
            .seen_cids
            .iter()
            .take(MAX_CARRIED_SEAM_ITEMS)
            .cloned()
            .collect(),
        seam_step_ids: seam
            .seen_step_ids
            .iter()
            .take(MAX_CARRIED_SEAM_ITEMS)
            .cloned()
            .collect(),
        seam_step_nums: seam
            .seen_step_nums
            .iter()
            .take(MAX_CARRIED_SEAM_ITEMS)
            .cloned()
            .collect(),
        sup_ids: Vec::new(),
        sup_parents: Vec::new(),
        continued_turn_ids: Vec::new(),
        continued_turn_floors: Vec::new(),
        continued_legacy_turn_id: None,
        multi_origins: Vec::new(),
    }
}

#[derive(Debug, Clone)]
struct CursorMeta {
    source: String,
    identity: String,
    snapshot: u64,
}

#[derive(Debug, Clone)]
struct RawPactPage {
    records: Vec<Value>,
    before: Option<String>,
    after: Option<String>,
    has_before: bool,
    has_after: bool,
    cursor_meta: Option<CursorMeta>,
}

pub(crate) fn encode_pact_block_id(ptr: &PactBlockPointer) -> String {
    let raw = serde_json::to_vec(ptr).unwrap_or_default();
    format!("pact:{}", URL_SAFE_NO_PAD.encode(raw))
}

pub(crate) fn decode_pact_block_id(block_id: &str) -> Option<PactBlockPointer> {
    let encoded = block_id.strip_prefix("pact:")?;
    if encoded.is_empty() || encoded.len() > 8192 {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD.decode(encoded.as_bytes()).ok()?;
    let ptr: PactBlockPointer = serde_json::from_slice(&bytes).ok()?;
    if !matches!(ptr.d.as_str(), "before" | "after")
        || ptr.l == 0
        || ptr.l > MAX_BLOCK_FETCH_SPAN
        || ptr.r.trim().is_empty()
        || ptr.aid.trim().is_empty()
    {
        return None;
    }
    Some(ptr)
}

pub(crate) fn check_executable_binary(path: &Path) -> bool {
    if !path.is_absolute() {
        return false;
    }
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mode = meta.permissions().mode();
        if (mode & 0o111) == 0 || (mode & 0o022) != 0 {
            return false;
        }
        let uid = unsafe { libc::geteuid() };
        if meta.uid() != 0 && meta.uid() != uid {
            return false;
        }
    }
    true
}

fn recording_error(reason: &str) -> RpcError {
    RpcError {
        code: codes::INTERNAL_ERROR,
        message: format!("PACT history unavailable: {reason}"),
        data: None,
    }
}

pub(super) fn configured_root(home: &Path) -> Result<Option<PathBuf>, RpcError> {
    let file = home.join("nexus.toml");
    let invalid = || recording_error("check [recording] root in nexus.toml");
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(recording_error("cannot read nexus.toml")),
    };
    let config: toml::Value = toml::from_str(&text).map_err(|_| invalid())?;
    let Some(section) = config.get("recording") else { return Ok(None) };
    let root = section.as_table().ok_or_else(invalid)?.get("root");
    let Some(value) = root else { return Ok(None) };
    let path = PathBuf::from(value.as_str().ok_or_else(invalid)?);
    if !path.is_absolute() || path.components().any(|c| c == std::path::Component::ParentDir) {
        return Err(invalid());
    }
    Ok(Some(path))
}

pub(crate) fn resolve_gateway_origin(hooks_root: &Path) -> String {
    if let Ok(raw) = std::env::var("NEXUS_RECORDING_GATEWAY_URL") {
        let trimmed = raw.trim().trim_end_matches('/');
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    for candidate in [
        hooks_root.join(".gateway-recording.json"),
        hooks_root
            .parent()
            .map(|p| p.join(".gateway-recording.json"))
            .unwrap_or_default(),
    ] {
        if let Ok(bytes) = std::fs::read(&candidate) {
            if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
                if let Some(gw) = val
                    .get("gateway")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return gw.trim_end_matches('/').to_string();
                }
            }
        }
    }
    DEFAULT_GATEWAY_ORIGIN.to_string()
}

pub(crate) fn discover_plugin_recorder_binary(
    nexus_home: &Path,
    registry: &crate::cli::plugin_registry::PluginRegistryFile,
) -> Option<PathBuf> {
    let canon_plugins_root = std::fs::canonicalize(plugins_root(nexus_home)).ok()?;
    for record in registry.plugins.values() {
        if record.state != PluginState::Enabled {
            continue;
        }
        let has_cap = record
            .manifest
            .capabilities
            .iter()
            .any(|c| c == "recording.pact");
        if !has_cap {
            continue;
        }
        let rel_bin = record.manifest.binary.trim();
        if rel_bin.is_empty()
            || Path::new(rel_bin).is_absolute()
            || rel_bin.split(['/', '\\']).any(|seg| seg == "..")
        {
            continue;
        }
        let Some(expected_sha) = record.manifest.files.get(rel_bin) else {
            continue;
        };
        let install_dir = PathBuf::from(&record.install_dir);
        let Ok(canon_install) = std::fs::canonicalize(&install_dir) else {
            continue;
        };
        if !canon_install.starts_with(&canon_plugins_root) || canon_install == canon_plugins_root {
            continue;
        }
        let candidate = install_dir.join(rel_bin);
        if !check_executable_binary(&candidate) {
            continue;
        }
        let Ok(canon_bin) = std::fs::canonicalize(&candidate) else {
            continue;
        };
        if !canon_bin.starts_with(&canon_install) {
            continue;
        }
        let actual_sha = match cached_binary_sha256(&canon_bin) {
            Some(sha) if sha.eq_ignore_ascii_case(expected_sha) => sha,
            _ => {
                // Re-hash directly on mismatch so an in-place upgrade that lands on the same
                // filesystem mtime tick and byte length never fails against a stale cache entry.
                let Ok(fresh) = sha256_file(&canon_bin) else {
                    continue;
                };
                if let Ok(meta) = std::fs::metadata(&canon_bin) {
                    if let Ok(mut guard) = VERIFIED_BINARY_SHA_CACHE
                        .get_or_init(|| Mutex::new(HashMap::new()))
                        .lock()
                    {
                        guard.insert(
                            canon_bin.clone(),
                            (meta.modified().ok(), meta.len(), fresh.clone()),
                        );
                    }
                }
                fresh
            }
        };
        if actual_sha.eq_ignore_ascii_case(expected_sha) {
            return Some(canon_bin);
        }
    }
    None
}

pub(crate) fn resolve_pact_reader_config(
    nexus_home: &Path,
) -> Result<Option<PactReaderConfig>, RpcError> {
    resolve_pact_reader_config_with_active(nexus_home, None, None)
}

/// Resolve the active PACT reader configuration. When the daemon has an active running PACT
/// recorder attached, binds reads to that running recorder's `hooks_root` and off-disk
/// `ReadGrantIssuer` until restart so `nexus.toml` root changes cannot hide live writes.
pub(crate) fn resolve_pact_reader_config_with_active(
    nexus_home: &Path,
    active_binding: Option<(Option<PathBuf>, crate::daemon::pact_recorder::ReadGrantIssuer)>,
    active_hooks_root: Option<PathBuf>,
) -> Result<Option<PactReaderConfig>, RpcError> {
    let (binding_root, grant_issuer) = match active_binding {
        Some((r, issuer)) => (r, Some(issuer)),
        None => (None, None),
    };
    let pinned_hooks_root = active_hooks_root.or(binding_root);
    if let Some(hooks_root) = pinned_hooks_root {
        if !std::fs::symlink_metadata(&hooks_root).is_ok_and(|m| m.is_dir())
            || std::fs::read_dir(&hooks_root).is_err()
        {
            return Err(recorder_unavailable_error(
                "recorder_not_running",
                "active history recorder directory is missing or unreadable",
            ));
        }
        let gateway_origin = resolve_gateway_origin(&hooks_root);
        return Ok(Some(PactReaderConfig {
            binary: PathBuf::new(),
            hooks_root,
            gateway_origin,
            grant_issuer,
        }));
    }

    let configured = configured_root(nexus_home)?;
    let registry = load_registry(nexus_home)
        .map_err(|_| recording_error("cannot read the recorder registry"))?;
    let installed = registry.plugins.values().any(|p| {
        p.manifest
            .capabilities
            .iter()
            .any(|c| c == "recording.pact")
    });
    let explicit = std::env::var_os("NEXUS_RECORDING_BINARY").map(PathBuf::from);
    if !installed && configured.is_none() && explicit.is_none() {
        return Ok(None);
    }
    let root = configured.unwrap_or_else(|| nexus_home.join("recordings"));
    let hooks_root = root.join("hooks");
    for dir in [&root, &hooks_root] {
        if !std::fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir())
            || std::fs::read_dir(dir).is_err()
        {
            return Err(recorder_unavailable_error(
                "recorder_not_running",
                "history recorder directory is missing or unreadable",
            ));
        }
    }
    let binary = match explicit {
        Some(path) => check_executable_binary(&path).then_some(path),
        None => discover_plugin_recorder_binary(nexus_home, &registry),
    }
    .ok_or_else(|| {
        recorder_unavailable_error(
            "recorder_disabled",
            "history recorder plugin is disabled, missing, or failed verification",
        )
    })?;
    let gateway_origin = resolve_gateway_origin(&hooks_root);
    Ok(Some(PactReaderConfig {
        binary,
        hooks_root,
        gateway_origin,
        grant_issuer,
    }))
}

fn decode_cursor_meta(cursor_b64: &str) -> Option<CursorMeta> {
    let raw = URL_SAFE_NO_PAD.decode(cursor_b64.as_bytes()).ok()?;
    let val: Value = serde_json::from_slice(&raw).ok()?;
    let source = val.get("source")?.as_str()?.to_string();
    let identity = val.get("identity")?.as_str()?.to_string();
    let snapshot = val.get("snapshot")?.as_u64()?;
    Some(CursorMeta {
        source,
        identity,
        snapshot,
    })
}

/// Encode an exact `hook-service` cursor for any row inside a validated PACT page, using the
/// canonical key order (`cursor`, `identity`, `snapshot`, `source`, `version`) expected by
/// `nexus-pact-recorder`'s `cursor_decode`.
fn encode_row_cursor(meta: &CursorMeta, row: &Value) -> Option<String> {
    let revision = row.get("revision")?.as_u64()?;
    let ordinal = row.get("ordinal")?.as_u64()?;
    let record_id = row
        .get("record")
        .and_then(|r| r.get("record_id"))
        .and_then(Value::as_str)?;
    // serde_json::Map preserves sorted BTreeMap order by default (no preserve_order feature),
    // matching `nexus-pact-recorder`'s canonical JSON encoder.
    let payload = json!({
        "cursor": {
            "ordinal": ordinal,
            "record_id": record_id,
            "revision": revision,
        },
        "identity": meta.identity,
        "snapshot": meta.snapshot,
        "source": meta.source,
        "version": 1,
    });
    let bytes = serde_json::to_vec(&payload).ok()?;
    Some(URL_SAFE_NO_PAD.encode(bytes))
}

/// Discover all recorded `gateway` origin strings for `agent_id` from small `manifest.json`
/// files under `hooks_root` (`nexus_agent_*` and legacy `nexus_hook_*`), starting with
/// `default_origin`. Ensures chats recorded on any Gateway port (or with Gateway OFF) stay
/// readable without modifying legacy `.pact` files.
fn discover_agent_gateway_origins(
    hooks_root: &Path,
    agent_id: &str,
    default_origin: &str,
) -> Result<Vec<String>, RpcError> {
    let mut origins = Vec::new();
    let default_trimmed = default_origin.trim().trim_end_matches('/');
    if !default_trimmed.is_empty() {
        origins.push(default_trimmed.to_string());
    }
    let unreadable = |_| recording_error("cannot read recording directories or manifests");
    for entry in std::fs::read_dir(hooks_root).map_err(unreadable)? {
        let entry = entry.map_err(unreadable)?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with("nexus_agent_") && !name_str.starts_with("nexus_hook_") {
            continue;
        }
        let dir_path = entry.path();
        let meta = std::fs::symlink_metadata(&dir_path).map_err(unreadable)?;
        if !meta.is_dir() {
            continue;
        }
        let manifest_path = dir_path.join("manifest.json");
        let meta = match std::fs::symlink_metadata(&manifest_path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(unreadable(e)),
        };
        if !meta.is_file() || meta.len() > 32 * 1024 {
            return Err(recording_error("unsafe or oversized recording manifest"));
        }
        let bytes = std::fs::read(&manifest_path).map_err(unreadable)?;
        let val: Value = serde_json::from_slice(&bytes)
            .map_err(|_| recording_error("invalid recording manifest"))?;
        let manifest_agent = val
            .get("agent_id")
            .or_else(|| val.get("agentId"))
            .or_else(|| val.get("binding").and_then(|b| b.get("agentId")))
            .and_then(Value::as_str);
        if manifest_agent != Some(agent_id) {
            continue;
        }
        if let Some(gw) = val
            .get("gateway")
            .or_else(|| val.get("binding").and_then(|b| b.get("gateway")))
            .and_then(Value::as_str)
            .map(|s| s.trim().trim_end_matches('/'))
            .filter(|s| !s.is_empty())
        {
            if !origins.iter().any(|o| o == gw) {
                origins.push(gw.to_string());
            }
        }
    }
    if origins.len() > 2 {
        origins[1..].sort();
    }
    Ok(origins)
}

async fn query_hook_service_page(
    cfg: &PactReaderConfig,
    gateway_origin: &str,
    agent_id: &str,
    session_id: &str,
    cursor: Option<&str>,
    direction: &str,
    limit: usize,
) -> Result<RawPactPage, RpcError> {
    query_hook_service_page_on_semaphore(
        cfg,
        gateway_origin,
        agent_id,
        session_id,
        cursor,
        direction,
        limit,
        Some(reader_semaphore()),
    )
    .await
}

fn load_recorder_read_endpoint(hooks_root: &Path) -> Result<RecorderReadEndpoint, RpcError> {
    let path = hooks_root.join(RECORDER_READ_ENDPOINT_FILENAME);
    let meta = match std::fs::symlink_metadata(&path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(recorder_unavailable_error(
                "recorder_not_running",
                "history recorder read endpoint is not active",
            ));
        }
        Err(err) => {
            return Err(recorder_unavailable_error(
                "recorder_unavailable",
                format!("cannot inspect recorder read endpoint: {err}"),
            ));
        }
    };
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_READ_ENDPOINT_FILE_BYTES {
        return Err(recorder_unavailable_error(
            "recorder_unavailable",
            "history recorder read endpoint descriptor is invalid",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let uid = unsafe { libc::geteuid() };
        if meta.uid() != uid || (meta.mode() & 0o077) != 0 {
            return Err(recorder_unavailable_error(
                "recorder_unavailable",
                "history recorder read endpoint permissions are unsafe",
            ));
        }
    }
    let bytes = std::fs::read(&path).map_err(|err| {
        recorder_unavailable_error(
            "recorder_unavailable",
            format!("cannot read recorder read endpoint: {err}"),
        )
    })?;
    let ep: RecorderReadEndpoint = serde_json::from_slice(&bytes).map_err(|err| {
        recorder_unavailable_error(
            "recorder_unavailable",
            format!("invalid recorder read endpoint JSON: {err}"),
        )
    })?;
    if ep.version != 1 || ep.address.trim().is_empty() || ep.generation.trim().is_empty() {
        return Err(recorder_unavailable_error(
            "recorder_unavailable",
            "incomplete recorder read endpoint descriptor",
        ));
    }
    Ok(ep)
}

#[cfg(unix)]
async fn connect_recorder_read_stream(ep: &RecorderReadEndpoint) -> Result<RecorderReadStream, RpcError> {
    if ep.transport != "unix" {
        return Err(recorder_unavailable_error(
            "recorder_unavailable",
            "unsupported recorder read transport",
        ));
    }
    tokio::time::timeout(
        RECORDER_CONNECT_TIMEOUT,
        tokio::net::UnixStream::connect(&ep.address),
    )
    .await
    .map_err(|_| {
        recorder_unavailable_error(
            "recorder_not_running",
            "timed out connecting to history recorder",
        )
    })?
    .map_err(|err| {
        recorder_unavailable_error(
            "recorder_not_running",
            format!("history recorder is not accepting connections: {err}"),
        )
    })
}

#[cfg(windows)]
async fn connect_recorder_read_stream(ep: &RecorderReadEndpoint) -> Result<RecorderReadStream, RpcError> {
    if ep.transport != "pipe" {
        return Err(recorder_unavailable_error(
            "recorder_unavailable",
            "unsupported recorder read transport",
        ));
    }
    tokio::net::windows::named_pipe::ClientOptions::new()
        .open(&ep.address)
        .map_err(|err| {
            recorder_unavailable_error(
                "recorder_not_running",
                format!("history recorder pipe is not accepting connections: {err}"),
            )
        })
}

async fn take_pooled_read_conn(ep: &RecorderReadEndpoint) -> Option<RecorderReadStream> {
    let mut pool = read_conn_pool().lock().await;
    let now = Instant::now();
    pool.retain(|c| now.duration_since(c.last_used) < POOLED_READ_CONN_IDLE_TTL);
    if let Some(pos) = pool
        .iter()
        .position(|c| c.address == ep.address && c.generation == ep.generation)
    {
        Some(pool.swap_remove(pos).stream)
    } else {
        None
    }
}

async fn return_pooled_read_conn(ep: &RecorderReadEndpoint, stream: RecorderReadStream) {
    let mut pool = read_conn_pool().lock().await;
    let now = Instant::now();
    pool.retain(|c| now.duration_since(c.last_used) < POOLED_READ_CONN_IDLE_TTL);
    if pool.len() < MAX_CONCURRENT_PACT_READERS {
        pool.push(PooledReadConn {
            address: ep.address.clone(),
            generation: ep.generation.clone(),
            stream,
            last_used: now,
        });
    }
}

async fn send_read_request_on_stream(
    stream: &mut RecorderReadStream,
    line: &[u8],
) -> Result<String, std::io::Error> {
    stream.write_all(line).await?;
    stream.flush().await?;
    let mut reader = BufReader::new(stream);
    let mut resp_line = String::new();
    let n = reader.read_line(&mut resp_line).await?;
    if n == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "history recorder closed connection before replying",
        ));
    }
    Ok(resp_line)
}

#[allow(clippy::too_many_arguments)]
async fn query_hook_service_page_on_semaphore(
    cfg: &PactReaderConfig,
    gateway_origin: &str,
    agent_id: &str,
    session_id: &str,
    cursor: Option<&str>,
    direction: &str,
    limit: usize,
    semaphore: Option<&'static Semaphore>,
) -> Result<RawPactPage, RpcError> {
    let _permit = match semaphore {
        Some(sem) => Some(
            tokio::time::timeout(PACT_READER_TIMEOUT, sem.acquire())
                .await
                .map_err(|_| {
                    recorder_unavailable_error(
                        "recorder_unavailable",
                        "timed out waiting for history reader slot",
                    )
                })?
                .map_err(|_| {
                    recorder_unavailable_error(
                        "recorder_unavailable",
                        "history reader semaphore closed",
                    )
                })?,
        ),
        None => None,
    };

    let Some(grant_issuer) = cfg.grant_issuer.as_ref() else {
        return Err(recorder_unavailable_error(
            "recorder_not_running",
            "history recorder read authorization is not active",
        ));
    };

    let build_line = |ep: &RecorderReadEndpoint| -> Result<Vec<u8>, RpcError> {
        if ep.generation != grant_issuer.generation() {
            return Err(recorder_unavailable_error(
                "recorder_unavailable",
                "history recorder generation mismatch",
            ));
        }
        let req_id = format!("core_hist_{}", uuid::Uuid::new_v4().simple());
        let grant = grant_issuer.issue_grant(
            gateway_origin,
            agent_id,
            session_id,
            "history",
            &req_id,
        );
        let request = json!({
            "version": 1,
            "request_id": req_id,
            "grant": grant,
            "op": "history",
            "binding": {
                "gateway": gateway_origin,
                "agentId": agent_id,
                "sessionId": session_id,
            },
            "query": {
                "cursor": cursor,
                "direction": direction,
                "limit": limit.clamp(1, 200),
            }
        });
        let mut line = serde_json::to_vec(&request).map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("failed to encode history query: {e}"),
            data: None,
        })?;
        line.push(b'\n');
        Ok(line)
    };

    let read_fut = async {
        let mut ep = load_recorder_read_endpoint(&cfg.hooks_root)?;
        let (mut stream, reused) = match take_pooled_read_conn(&ep).await {
            Some(s) => (s, true),
            None => (connect_recorder_read_stream(&ep).await?, false),
        };
        let line = build_line(&ep)?;
        let resp_line = match send_read_request_on_stream(&mut stream, &line).await {
            Ok(resp) => {
                return_pooled_read_conn(&ep, stream).await;
                resp
            }
            Err(_io_err) if reused => {
                // Reused idle connection went stale (e.g. recorder restarted or idle timeout):
                // reload descriptor and retry once on a fresh connection with a new single-use grant.
                drop(stream);
                ep = load_recorder_read_endpoint(&cfg.hooks_root)?;
                let mut fresh = connect_recorder_read_stream(&ep).await?;
                let fresh_line = build_line(&ep)?;
                let resp = send_read_request_on_stream(&mut fresh, &fresh_line)
                    .await
                    .map_err(|e| {
                        recorder_unavailable_error(
                            "recorder_unavailable",
                            format!("history recorder disconnected during read: {e}"),
                        )
                    })?;
                return_pooled_read_conn(&ep, fresh).await;
                resp
            }
            Err(io_err) => {
                return Err(recorder_unavailable_error(
                    "recorder_unavailable",
                    format!("history recorder disconnected during read: {io_err}"),
                ));
            }
        };

        let parsed: Value = serde_json::from_str(resp_line.trim()).map_err(|e| RpcError {
            code: codes::INTERNAL_ERROR,
            message: format!("invalid history recorder response JSON: {e}"),
            data: None,
        })?;
        if parsed.get("ok").and_then(Value::as_bool) != Some(true) {
            let err_code = parsed
                .get("error")
                .and_then(|e| e.get("code"))
                .and_then(Value::as_str)
                .unwrap_or("read_failed");
            if err_code == "unauthorized" {
                return Err(recorder_unavailable_error(
                    "recorder_unavailable",
                    "history recorder rejected authentication token",
                ));
            }
            return Err(RpcError {
                code: if err_code == "invalid_cursor" {
                    codes::INVALID_PARAMS
                } else {
                    codes::INTERNAL_ERROR
                },
                message: format!("history recorder error: {err_code}"),
                data: None,
            });
        }
        let result = parsed.get("result").ok_or_else(|| RpcError {
            code: codes::INTERNAL_ERROR,
            message: "history recorder missing result".to_string(),
            data: None,
        })?;
        let records = result
            .get("records")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let before = result
            .get("before")
            .and_then(Value::as_str)
            .map(str::to_string);
        let after = result
            .get("after")
            .and_then(Value::as_str)
            .map(str::to_string);
        let has_before = result
            .get("has_before")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let has_after = result
            .get("has_after")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        // Validate strictly increasing (revision, ordinal) order (matches directReader.ts).
        let mut prev_pos: Option<(u64, u64)> = None;
        for row in &records {
            let rev = row.get("revision").and_then(Value::as_u64).unwrap_or(0);
            let ord = row.get("ordinal").and_then(Value::as_u64).unwrap_or(0);
            if rev == 0 || ord >= 16_384 {
                return Err(RpcError {
                    code: codes::INTERNAL_ERROR,
                    message: "history row has invalid revision/ordinal".to_string(),
                    data: None,
                });
            }
            if let Some((pr, po)) = prev_pos {
                if rev < pr || (rev == pr && ord <= po) {
                    return Err(RpcError {
                        code: codes::INTERNAL_ERROR,
                        message: "history page records are out of order".to_string(),
                        data: None,
                    });
                }
            }
            prev_pos = Some((rev, ord));
        }

        let cursor_meta = before
            .as_deref()
            .and_then(decode_cursor_meta)
            .or_else(|| after.as_deref().and_then(decode_cursor_meta));

        Ok(RawPactPage {
            records,
            before,
            after,
            has_before,
            has_after,
            cursor_meta,
        })
    };

    tokio::time::timeout(PACT_READER_TIMEOUT, read_fut)
        .await
        .map_err(|_| {
            recorder_unavailable_error(
                "recorder_unavailable",
                "history recorder request timed out",
            )
        })?
}

/// Adaptive wrapper around `query_hook_service_page` that halves `limit` down to `1` if
/// `hook-service` refuses a dense chunk of multi-hundred-KiB messages with `frame_too_large`.
async fn query_hook_service_page_adaptive(
    cfg: &PactReaderConfig,
    gateway_origin: &str,
    agent_id: &str,
    session_id: &str,
    cursor: Option<&str>,
    direction: &str,
    initial_limit: usize,
) -> Result<RawPactPage, RpcError> {
    query_hook_service_page_adaptive_on_semaphore(
        cfg,
        gateway_origin,
        agent_id,
        session_id,
        cursor,
        direction,
        initial_limit,
        Some(reader_semaphore()),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn query_hook_service_page_adaptive_on_semaphore(
    cfg: &PactReaderConfig,
    gateway_origin: &str,
    agent_id: &str,
    session_id: &str,
    cursor: Option<&str>,
    direction: &str,
    initial_limit: usize,
    semaphore: Option<&'static Semaphore>,
) -> Result<RawPactPage, RpcError> {
    let mut limit = initial_limit.clamp(1, 200);
    loop {
        match query_hook_service_page_on_semaphore(
            cfg,
            gateway_origin,
            agent_id,
            session_id,
            cursor,
            direction,
            limit,
            semaphore,
        )
        .await
        {
            Ok(page) => return Ok(page),
            Err(err) if limit > 1 && err.message.contains("frame_too_large") => {
                limit = (limit / 2).max(1);
            }
            Err(err) => return Err(err),
        }
    }
}

// record_auxiliary_blocks writes proxy evidence without a chat turn or
// piece sequence. Older archives lack trafficKind. Require the producer's
// envelope (or an explicit harness:check origin): an unknown origin by itself
// is valid foreground chat. Helper-lane auxiliary checks may still carry
// helperId from the recorder feed, so only turn/sequence/client keys scope a
// row into chat history.
fn is_unscoped_proxy_auxiliary(doc: &Value) -> bool {
    let Some(data) = doc.get("data").and_then(Value::as_object) else {
        return false;
    };
    if !matches!(doc["kind"].as_str(), Some("text" | "tool_call" | "user_input")) {
        return false;
    }
    if [
        "turnId", "turn_id", "pieceSeq", "piece_seq", "clientMessageId", "client_message_id",
    ]
    .iter()
    .any(|key| {
        data.get(*key).is_some_and(|v| {
            !v.is_null() && v.as_str().map_or(true, |s| !s.trim().is_empty())
        })
    })
    {
        return false;
    }
    let origin = data.get("turnOrigin").and_then(Value::as_str);
    if origin == Some("harness:check")
        || data.get("trafficKind").and_then(Value::as_str) == Some("check")
    {
        return true;
    }
    data.get("source").and_then(Value::as_str) == Some("seen")
        && data.get("exchangeId").and_then(Value::as_str)
            .is_some_and(|id| !id.trim().is_empty())
        && data.get("attempt").and_then(Value::as_u64).is_some()
        && origin.is_some_and(|o| o == "unknown" || o.starts_with("harness:"))
}

fn extract_hook_document(row: &Value) -> Option<&Value> {
    row.get("hook")
        .and_then(|h| h.get("document"))
        .or_else(|| {
            row.get("record")
                .and_then(|r| r.get("payload"))
                .and_then(|p| p.get("event"))
                .and_then(|e| e.get("document"))
        })
        // Apply the same projection to history pages, expanded blocks and
        // completion scans. Physical records stay in place for cursor spans.
        .filter(|doc| !is_unscoped_proxy_auxiliary(doc))
}

fn non_empty_str(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

#[derive(Debug, Default)]
struct UserInputLineage {
    client_message_id: Option<String>,
    parent_uuid: Option<String>,
    supersedes: Vec<String>,
}

// Cursor lineage uses the original foreground IDs for backwards compatibility.
// A helper can independently reuse a client ID or fork from the same parent.
pub(super) fn lineage_key(helper: Option<&str>, id: String) -> String {
    match helper {
        Some(lane) => format!("\0{}:{lane}{id}", lane.len()),
        None if id.starts_with('\0') => format!("\x000:{id}"),
        None => id,
    }
}

fn extract_user_input_lineage(row: &Value) -> Option<UserInputLineage> {
    let doc = extract_hook_document(row)?;
    if doc.get("kind").and_then(Value::as_str) != Some("user_input") {
        return None;
    }
    let data = doc.get("data")?.as_object()?;
    let client_message_id = non_empty_str(data.get("clientMessageId"))
        .or_else(|| non_empty_str(data.get("client_message_id")));
    let parent_uuid = non_empty_str(data.get("parentUuid"));
    let mut supersedes = Vec::new();
    if let Some(one) = non_empty_str(data.get("supersedesClientMessageId")) {
        supersedes.push(one);
    }
    if let Some(arr) = data.get("supersedesClientMessageIds").and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = non_empty_str(Some(item)) {
                if !supersedes.contains(&s) {
                    supersedes.push(s);
                }
            }
        }
    }
    if client_message_id.is_none() && parent_uuid.is_none() && supersedes.is_empty() {
        return None;
    }
    let helper = row_helper_id(data);
    let scoped = |id| lineage_key(helper.as_deref(), id);
    Some(UserInputLineage {
        client_message_id: client_message_id.map(scoped),
        parent_uuid: parent_uuid.map(scoped),
        supersedes: supersedes.into_iter().map(scoped).collect(),
    })
}

fn trailing_entry_needs_successor_peek(rows: &[Value]) -> bool {
    rows.last()
        .and_then(extract_user_input_lineage)
        .is_some_and(|l| l.parent_uuid.is_some() || l.client_message_id.is_some())
}

/// Active-branch pruning (exact Rust port of Gateway's `activeBranch.ts` + cross-page carry-over
/// + whole-turn pruning so rewound assistant replies are never glued onto an earlier turn).
/// Returns `(kept_orig_indices, next_sup_ids, next_sup_parents)` while never mutating PACT storage.
fn prune_superseded_pact_rows(
    rows: &[Value],
    carried_sup_ids: &[String],
    carried_sup_parents: &[String],
    successor: Option<&Value>,
) -> (Vec<usize>, Vec<String>, Vec<String>) {
    let lineages: Vec<Option<UserInputLineage>> =
        rows.iter().map(extract_user_input_lineage).collect();

    let mut superseded_ids: HashSet<String> = carried_sup_ids.iter().cloned().collect();
    let mut latest_by_parent: HashMap<String, usize> = HashMap::new();
    for p in carried_sup_parents {
        latest_by_parent.insert(p.clone(), usize::MAX);
    }

    for (idx, info) in lineages.iter().enumerate() {
        let Some(info) = info else { continue };
        for s in &info.supersedes {
            superseded_ids.insert(s.clone());
        }
        if let Some(ref parent) = info.parent_uuid {
            latest_by_parent
                .entry(parent.clone())
                .and_modify(|cur| {
                    if *cur != usize::MAX && idx > *cur {
                        *cur = idx;
                    }
                })
                .or_insert(idx);
        }
    }

    if let Some(next_row) = successor {
        if let Some(next_info) = extract_user_input_lineage(next_row) {
            for s in next_info.supersedes {
                superseded_ids.insert(s);
            }
            if let Some(parent) = next_info.parent_uuid {
                latest_by_parent.insert(parent, usize::MAX);
            }
        }
    }

    let mut kept_indices = Vec::with_capacity(rows.len());
    let mut skipping_superseded_turn = false;
    for (idx, row) in rows.iter().enumerate() {
        if is_user_input_row(row) {
            skipping_superseded_turn = false;
            if let Some(ref info) = lineages[idx] {
                let dropped_by_cid = info
                    .client_message_id
                    .as_ref()
                    .is_some_and(|cid| superseded_ids.contains(cid));
                let dropped_by_parent = info
                    .parent_uuid
                    .as_ref()
                    .and_then(|p| latest_by_parent.get(p))
                    .is_some_and(|&latest| latest > idx);
                if dropped_by_cid || dropped_by_parent {
                    skipping_superseded_turn = true;
                    continue;
                }
            }
        } else if skipping_superseded_turn {
            continue;
        }
        kept_indices.push(idx);
    }

    // Carry bounded active-branch suppression sets into older pages.
    let next_sup_ids: Vec<String> = superseded_ids
        .into_iter()
        .take(MAX_CARRIED_SUPERSEDED)
        .collect();
    let next_sup_parents: Vec<String> = latest_by_parent
        .into_keys()
        .take(MAX_CARRIED_SUPERSEDED)
        .collect();

    (kept_indices, next_sup_ids, next_sup_parents)
}

fn row_timestamp_ms(row: &Value, data: &Map<String, Value>) -> i64 {
    data.get("timestampMs")
        .or_else(|| data.get("startedAt"))
        .or_else(|| data.get("endedAt"))
        .and_then(Value::as_i64)
        .filter(|&v| v > 0)
        .or_else(|| row.get("created_at_ms").and_then(Value::as_i64).filter(|&v| v > 0))
        .or_else(|| {
            row.get("created_at_ns")
                .and_then(Value::as_u64)
                .map(|ns| (ns / 1_000_000) as i64)
                .filter(|&v| v > 0)
        })
        .unwrap_or(0)
}

fn row_record_id(row: &Value) -> String {
    row.get("record")
        .and_then(|r| r.get("record_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn row_rev_ord(row: &Value) -> (u64, u64) {
    (
        row.get("revision").and_then(Value::as_u64).unwrap_or(0),
        row.get("ordinal").and_then(Value::as_u64).unwrap_or(0),
    )
}

fn is_user_input_row(row: &Value) -> bool {
    extract_hook_document(row)
        .and_then(|d| d.get("kind"))
        .and_then(Value::as_str)
        == Some("user_input")
}

#[derive(Debug, Clone)]
struct BuiltPactTurn {
    turn_json: Value,
    /// Authoritative Core-stamped `turnId` (`turn_<uuid>`), or `None` for legacy pre-turnId rows.
    canonical_turn_id: Option<String>,
    /// True for legacy pre-pieceSeq turns and for stamped turns with complete `1..=n` committed.
    complete: bool,
    /// True when this turn slice did not reach its beginning (`pieceSeq > 1` or non-user start)
    /// and earlier records exist in the recorder.
    continues_before: bool,
    /// Lowest positive `pieceSeq` observed in this slice (if stamped).
    first_piece_seq: Option<u64>,
    /// Highest positive `pieceSeq` observed in this slice (if stamped).
    max_piece_seq: Option<u64>,
    /// First (oldest) raw PACT row belonging to this turn, used to construct the exact `nextBefore`
    /// cursor when this turn is the oldest turn returned on a page.
    first_row: Value,
    /// Last (newest) raw index in `raw_rows` belonging to this turn. Used to order interleaved
    /// turns (e.g. a helper turn nested inside a foreground turn) and anchor page cursors without
    /// cutting off rows of un-emitted older turns.
    last_raw_idx: usize,
    finished_main_steps: Vec<u64>,
    unfinished_main_steps: Vec<u64>,
    client_message_ids: Vec<String>,
    main_steps: Vec<u64>,
    step_id_keys: Vec<(String, String)>,
    step_num_keys: Vec<(String, u64)>,
}

fn build_block_pointer_for_row(
    rows: &[Value],
    idx: usize,
    span_len: usize,
    meta: Option<&CursorMeta>,
    agent_id: &str,
    gateway_origin: &str,
    call_id: Option<String>,
    finalized: bool,
) -> String {
    let target_id = row_record_id(&rows[idx]);
    if let Some(m) = meta {
        if idx > 0 {
            if let Some(prev_cursor) = encode_row_cursor(m, &rows[idx - 1]) {
                return encode_pact_block_id(&PactBlockPointer {
                    a: Some(prev_cursor),
                    d: "after".to_string(),
                    l: span_len.clamp(1, MAX_BLOCK_FETCH_SPAN),
                    r: target_id,
                    aid: agent_id.to_string(),
                    gw: Some(gateway_origin.to_string()),
                    cid: call_id,
                    finalized,
                });
            }
        }
        let after_idx = idx.saturating_add(span_len);
        if after_idx < rows.len() {
            if let Some(next_cursor) = encode_row_cursor(m, &rows[after_idx]) {
                return encode_pact_block_id(&PactBlockPointer {
                    a: Some(next_cursor),
                    d: "before".to_string(),
                    l: span_len.clamp(1, MAX_BLOCK_FETCH_SPAN),
                    r: target_id,
                    aid: agent_id.to_string(),
                    gw: Some(gateway_origin.to_string()),
                    cid: call_id,
                    finalized,
                });
            }
        }
        // Single-row or full-window span (e.g. a 1-row .pact file): fetch from tail with `a: None`.
        return encode_pact_block_id(&PactBlockPointer {
            a: None,
            d: "before".to_string(),
            l: rows.len().clamp(1, MAX_BLOCK_FETCH_SPAN),
            r: target_id,
            aid: agent_id.to_string(),
            gw: Some(gateway_origin.to_string()),
            cid: call_id,
            finalized,
        });
    }
    let (rev, ord) = row_rev_ord(&rows[idx]);
    format!("pact_inline:{rev}:{ord}")
}

fn extract_step_meta(data: &Map<String, Value>) -> (Option<u64>, Option<String>, Option<String>) {
    let step_number = data
        .get("stepNumber")
        .or_else(|| data.get("step_number"))
        .and_then(Value::as_u64);
    let step_id = non_empty_str(data.get("stepId").or_else(|| data.get("step_id")));
    let helper_id = non_empty_str(data.get("helperId").or_else(|| data.get("helper_id")));
    (step_number, step_id, helper_id)
}

/// Convert a single chronological raw PACT hook row into a raw content block map before
/// `normalize_history_block`.
fn raw_block_from_hook_doc(kind: &str, data: &Map<String, Value>, ts: i64) -> Option<Map<String, Value>> {
    let mut b = Map::new();
    let (step_num, step_id, helper_id) = extract_step_meta(data);
    if let Some(s) = step_num {
        b.insert("stepNumber".into(), json!(s));
    }
    if let Some(sid) = step_id {
        b.insert("stepId".into(), Value::String(sid));
    }
    if let Some(hid) = helper_id {
        b.insert("helperId".into(), Value::String(hid));
    }
    if let Some(seq) = data
        .get("pieceSeq")
        .or_else(|| data.get("piece_seq"))
        .and_then(Value::as_u64)
    {
        b.insert("pieceSeq".into(), json!(seq));
    }
    if ts > 0 {
        b.insert("createdAt".into(), json!(ts));
    }

    match kind {
        "user_input" => {
            let text = data.get("text").and_then(Value::as_str).unwrap_or("");
            b.insert("type".into(), Value::String("text".into()));
            b.insert("text".into(), Value::String(text.to_string()));
            if let Some(cid) = non_empty_str(data.get("clientMessageId"))
                .or_else(|| non_empty_str(data.get("client_message_id")))
            {
                b.insert("clientMessageId".into(), Value::String(cid));
            }
            if let Some(p) = non_empty_str(data.get("parentUuid")) {
                b.insert("parentUuid".into(), Value::String(p));
            }
            if let Some(origin) = non_empty_str(data.get("turnOrigin"))
                .or_else(|| non_empty_str(data.get("turn_origin")))
            {
                b.insert("turnOrigin".into(), Value::String(origin));
            }
            if data.get("isMeta").and_then(Value::as_bool) == Some(true)
                || data.get("is_meta").and_then(Value::as_bool) == Some(true)
            {
                b.insert("isMeta".into(), Value::Bool(true));
            }
            if let Some(wakeup) = non_empty_str(data.get("wakeupSource"))
                .or_else(|| non_empty_str(data.get("wakeup_source")))
            {
                b.insert("wakeupSource".into(), Value::String(wakeup));
            }
            Some(b)
        }
        "thinking" => {
            let text = data.get("text").and_then(Value::as_str).unwrap_or("");
            if text.is_empty() {
                return None;
            }
            b.insert("type".into(), Value::String("thinking".into()));
            b.insert("text".into(), Value::String(text.to_string()));
            Some(b)
        }
        "text" => {
            let text = data.get("text").and_then(Value::as_str).unwrap_or("");
            if text.is_empty() {
                return None;
            }
            b.insert("type".into(), Value::String("text".into()));
            b.insert("text".into(), Value::String(text.to_string()));
            Some(b)
        }
        "tool_call" => {
            b.insert("type".into(), Value::String("tool_call".into()));
            let call_id = non_empty_str(data.get("id"))
                .or_else(|| non_empty_str(data.get("callId")))
                .or_else(|| non_empty_str(data.get("toolCallId")));
            let name = non_empty_str(data.get("tool"))
                .or_else(|| non_empty_str(data.get("name")))
                .or_else(|| non_empty_str(data.get("title")))
                .unwrap_or_else(|| "tool".to_string());
            if let Some(cid) = call_id {
                b.insert("callId".into(), Value::String(cid.clone()));
                b.insert("id".into(), Value::String(cid));
            }
            b.insert("name".into(), Value::String(name.clone()));
            b.insert("tool".into(), Value::String(name));
            if let Some(inp) = data
                .get("input")
                .or_else(|| data.get("args"))
                .or_else(|| data.get("rawInput"))
                .or_else(|| data.get("arguments"))
            {
                b.insert("input".into(), inp.clone());
            }
            if let Some(out) = data
                .get("output")
                .or_else(|| data.get("result"))
                .or_else(|| data.get("rawOutput"))
                .or_else(|| data.get("content"))
            {
                b.insert("output".into(), out.clone());
                b.insert("result".into(), out.clone());
            }
            if data.get("isError").and_then(Value::as_bool) == Some(true)
                || data.get("is_error").and_then(Value::as_bool) == Some(true)
            {
                b.insert("isError".into(), Value::Bool(true));
            }
            if let Some(status) = non_empty_str(data.get("status")) {
                b.insert("status".into(), Value::String(status));
            }
            if let Some(title) = non_empty_str(data.get("title")) {
                b.insert("title".into(), Value::String(title));
            }
            Some(b)
        }
        "turn_error" | "error" | "delivery_status" => {
            if kind == "delivery_status"
                && data.get("kind").and_then(Value::as_str) != Some("turn_error")
                && data
                    .get("pieceSeq")
                    .or_else(|| data.get("piece_seq"))
                    .is_none()
            {
                return None;
            }
            let text = non_empty_str(data.get("message"))
                .or_else(|| non_empty_str(data.get("error")))
                .or_else(|| non_empty_str(data.get("text")))
                .or_else(|| non_empty_str(data.get("detail")))
                .or_else(|| non_empty_str(data.get("reason")))?;
            b.insert("type".into(), Value::String("turn_error".into()));
            b.insert("text".into(), Value::String(text));
            if let Some(code) = non_empty_str(data.get("code")) {
                b.insert("code".into(), Value::String(code));
            }
            Some(b)
        }
        "plan" => {
            b.insert("type".into(), Value::String("plan".into()));
            if let Some(t) = data.get("text").and_then(Value::as_str) {
                b.insert("text".into(), Value::String(t.to_string()));
            }
            if let Some(entries) = data.get("entries") {
                b.insert("entries".into(), entries.clone());
            }
            Some(b)
        }
        "compaction" => {
            let op_id = non_empty_str(data.get("operationId"))?;
            let phase = non_empty_str(data.get("phase"))?;
            b.insert("type".into(), Value::String("compaction".into()));
            b.insert("operationId".into(), Value::String(op_id));
            b.insert("phase".into(), Value::String(phase));
            for field in [
                "source",
                "trigger",
                "summary",
                "detail",
                "startedAt",
                "endedAt",
                "durationMs",
                "preTokens",
                "postTokens",
            ] {
                if let Some(v) = data.get(field) {
                    if !v.is_null() {
                        b.insert(field.into(), v.clone());
                    }
                }
            }
            Some(b)
        }
        _ => None,
    }
}

// A tool or a prompt may separate the two phases. Only the observed
// compaction sequences belong to the merged block, never the whole span.
fn merge_compaction_block(block: &mut Map<String, Value>, mut update: Map<String, Value>) {
    if let Some(seq) = update.remove("pieceSeq") {
        let first = block.entry("pieceSeq").or_insert_with(|| seq.clone()).clone();
        if first != seq {
            let coverage = block.entry("pieceSeqs").or_insert_with(|| json!([first]));
            if let Some(seqs) = coverage.as_array_mut() {
                if !seqs.contains(&seq) {
                    seqs.push(seq);
                }
            }
        }
    }
    block.extend(update.into_iter().filter(|(_, value)| !value.is_null()));
}

fn extract_stamped_turn_id(row: &Value) -> Option<String> {
    stamped_document_turn_id(extract_hook_document(row)?)
}

fn stamped_document_turn_id(doc: &Value) -> Option<String> {
    let data = doc.get("data")?.as_object()?;
    non_empty_str(data.get("turnId").or_else(|| data.get("turn_id")))
}

fn extract_piece_seq(row: &Value) -> Option<u64> {
    let doc = extract_hook_document(row)?;
    let data = doc.get("data")?.as_object()?;
    data.get("pieceSeq")
        .or_else(|| data.get("piece_seq"))
        .and_then(Value::as_u64)
}

fn extract_piece_count(data: &Map<String, Value>) -> Option<u64> {
    data.get("pieceCount")
        .or_else(|| data.get("piece_count"))
        .and_then(Value::as_u64)
}

fn chunk_starts_clean_turn_boundary(chunk: &[Value]) -> bool {
    let Some(first) = chunk.first() else {
        return false;
    };
    if extract_stamped_turn_id(first).is_some() {
        return extract_piece_seq(first) == Some(1);
    }
    is_user_input_row(first)
}

fn origin_id_prefix(gateway_origin: &str) -> String {
    let trimmed = gateway_origin.trim().trim_end_matches('/');
    if trimmed.is_empty() || trimmed == DEFAULT_GATEWAY_ORIGIN {
        return String::new();
    }
    // Deterministic 64-bit FNV-1a hash so unrelated turns at (rev 1, ord 0) from different
    // recorder origins never collide on `turnId` or message `id`.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in trimmed.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{:016x}_", hash)
}

/// Group chronological active PACT `hook.v1` rows into structured `turns[]` matching
/// `session.history`'s wire contract (returned in chronological oldest->newest order here;
/// caller reverses to newest-first).
///
/// `raw_rows` is the full unpruned chronological PACT slice; `kept_indices` lists the active
/// indices in `raw_rows` after rewind pruning so block pointers always anchor on exact physical
/// PACT neighbors even across pruned gaps.
fn group_pact_rows_into_turns(
    raw_rows: &[Value],
    kept_indices: &[usize],
    meta: Option<&CursorMeta>,
    agent_id: &str,
    gateway_origin: &str,
    has_newer_turns: bool,
) -> Vec<BuiltPactTurn> {
    if kept_indices.is_empty() {
        return Vec::new();
    }

    // Partition chronological active rows into turn groups:
    // - Rows carrying Core's stamped `turnId` group strictly by `turnId` even across intervening
    //   helper/subagent turns recorded in the same session stream.
    // - Legacy rows without `turnId` fall back to starting a new turn at each `user_input`.
    let mut turn_groups: Vec<Vec<usize>> = Vec::new();
    let mut stamped_group_idx: HashMap<String, usize> = HashMap::new();
    let mut cur_legacy_group: Option<usize> = None;
    let mut max_kept_raw_idx = 0;
    for &raw_idx in kept_indices {
        let row = &raw_rows[raw_idx];
        let Some(doc) = extract_hook_document(row) else {
            continue;
        };
        max_kept_raw_idx = raw_idx;
        if let Some(tid) = stamped_document_turn_id(doc) {
            cur_legacy_group = None;
            if let Some(&gidx) = stamped_group_idx.get(&tid) {
                turn_groups[gidx].push(raw_idx);
            } else {
                let gidx = turn_groups.len();
                stamped_group_idx.insert(tid, gidx);
                turn_groups.push(vec![raw_idx]);
            }
        } else if cur_legacy_group.is_none() || is_user_input_row(row) {
            let gidx = turn_groups.len();
            cur_legacy_group = Some(gidx);
            turn_groups.push(vec![raw_idx]);
        } else if let Some(gidx) = cur_legacy_group {
            turn_groups[gidx].push(raw_idx);
        }
    }

    let origin_prefix = origin_id_prefix(gateway_origin);
    let mut built_turns = Vec::with_capacity(turn_groups.len());
    for slice_indices in turn_groups {
        let first_row = raw_rows[slice_indices[0]].clone();
        let last_raw_idx = *slice_indices.last().unwrap_or(&slice_indices[0]);
        let (first_rev, first_ord) = row_rev_ord(&first_row);
        let canonical_turn_id = extract_stamped_turn_id(&first_row);
        let turn_id = canonical_turn_id
            .clone()
            .unwrap_or_else(|| format!("pact_turn_{origin_prefix}{first_rev}_{first_ord}"));

        let mut turn_started_at: i64 = 0;
        let mut turn_finalized_at: Option<i64> = None;
        let mut turn_finalized = false;
        let mut turn_aborted = false;
        let mut has_piece_seq_contract = false;
        let mut seen_seq_payloads: HashMap<u64, (String, Value)> = HashMap::new();
        let mut seq_conflict = false;
        let mut explicit_incomplete = false;
        let mut explicit_dropped = false;
        let mut committed_end_n: Option<u64> = None;
        let mut first_step: Option<u64> = None;
        let mut last_step: Option<u64> = None;
        let mut finished_main_steps = Vec::new();
        let mut unfinished_main_steps = Vec::new();
        let mut client_message_ids = Vec::new();
        let mut main_steps = Vec::new();
        let mut step_id_keys = Vec::new();
        let mut step_num_keys = Vec::new();

        // Pre-scan for `turn_end`, `delivery_status`, and exact `1..=n` piece completeness.
        for &raw_idx in &slice_indices {
            let row = &raw_rows[raw_idx];
            let Some(doc) = extract_hook_document(row) else {
                continue;
            };
            let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
            let Some(data) = doc.get("data").and_then(Value::as_object) else {
                continue;
            };
            let ts = row_timestamp_ms(row, data);
            if turn_started_at == 0 && ts > 0 {
                turn_started_at = ts;
            }
            let row_dropped = data.get("dropped").and_then(Value::as_bool) == Some(true)
                || doc.get("dropped").and_then(Value::as_bool) == Some(true)
                || data
                    .get("droppedCount")
                    .or_else(|| data.get("dropped_count"))
                    .and_then(Value::as_u64)
                    .is_some_and(|n| n > 0);
            if row_dropped {
                explicit_dropped = true;
                explicit_incomplete = true;
            }
            if data.get("incomplete").and_then(Value::as_bool) == Some(true)
                || doc.get("incomplete").and_then(Value::as_bool) == Some(true)
                || data.get("incompleteContinuation").and_then(Value::as_bool) == Some(true)
                || data.get("status").and_then(Value::as_str) == Some("incomplete")
            {
                explicit_incomplete = true;
            }
            let seq_opt = data
                .get("pieceSeq")
                .or_else(|| data.get("piece_seq"))
                .and_then(Value::as_u64);
            let count_opt = extract_piece_count(data);
            if seq_opt.is_some() || count_opt.is_some() {
                has_piece_seq_contract = true;
            }
            if let Some(seq) = seq_opt {
                if seq == 0 {
                    seq_conflict = true;
                } else {
                    let sig = (kind.to_string(), Value::Object(data.clone()));
                    if let Some(existing) = seen_seq_payloads.get(&seq) {
                        if existing != &sig {
                            seq_conflict = true;
                        }
                    } else {
                        seen_seq_payloads.insert(seq, sig);
                    }
                }
            }
            if kind == "turn_end" {
                turn_finalized = true;
                if ts > 0 {
                    turn_finalized_at = Some(ts);
                }
                if let (Some(seq), Some(count)) = (seq_opt, count_opt) {
                    if seq >= 1 && seq == count {
                        if let Some(prev_n) = committed_end_n {
                            if prev_n != count {
                                seq_conflict = true;
                            }
                        } else {
                            committed_end_n = Some(count);
                        }
                    } else {
                        seq_conflict = true;
                    }
                }
                let is_aborted_label = |v: Option<&str>| {
                    v.map(|s| s.trim().to_ascii_lowercase())
                        .is_some_and(|s| {
                            matches!(
                                s.as_str(),
                                "interrupted"
                                    | "aborted"
                                    | "cancelled"
                                    | "canceled"
                                    | "stopped"
                                    | "failed"
                                    | "interrupted_handoff"
                            )
                        })
                };
                if data.get("ok").and_then(Value::as_bool) == Some(false)
                    || is_aborted_label(data.get("status").and_then(Value::as_str))
                    || is_aborted_label(data.get("reason").and_then(Value::as_str))
                    || is_aborted_label(
                        data.get("stopReason")
                            .or_else(|| data.get("stop_reason"))
                            .and_then(Value::as_str),
                    )
                    || is_aborted_label(data.get("outcome").and_then(Value::as_str))
                {
                    turn_aborted = true;
                }
            } else if kind == "delivery_status"
                && data.get("status").and_then(Value::as_str) == Some("request_stopped_by_hook")
            {
                turn_finalized = true;
                turn_aborted = true;
                if ts > 0 {
                    turn_finalized_at = Some(ts);
                }
            }
        }
        let (turn_complete, expected_pieces, missing_pieces) =
            if canonical_turn_id.is_some() && has_piece_seq_contract {
                match committed_end_n {
                    Some(n) if !seq_conflict && !explicit_incomplete => {
                        let missing: Vec<u64> = (1..=n)
                            .filter(|s| !seen_seq_payloads.contains_key(s))
                            .take(64)
                            .collect();
                        let complete = missing.is_empty() && seen_seq_payloads.len() == n as usize;
                        (complete, Some(n), missing)
                    }
                    Some(n) => {
                        let missing: Vec<u64> = (1..=n)
                            .filter(|s| !seen_seq_payloads.contains_key(s))
                            .take(64)
                            .collect();
                        (false, Some(n), missing)
                    }
                    None => (false, None, Vec::new()),
                }
            } else if explicit_incomplete {
                (false, None, Vec::new())
            } else {
                (true, None, Vec::new())
            };
        // Historical PACT turns without an explicit trailing `turn_end` are finalized if followed
        // by a later turn; keep `turn_finalized` true when `turn_finalized_at.is_some()` or
        // when the turn has a later sibling turn in this slice sequence.
        if !turn_finalized && (last_raw_idx < max_kept_raw_idx || has_newer_turns) {
            turn_finalized = true;
        }

        let mut messages: Vec<Value> = Vec::new();
        let mut msg_ordinal: i64 = 0;

        // Assistant block accumulation (merges streaming `tool_call` updates by `callId` and
        // collapses matched `compaction` `started`+`ended` pairs cleanly).
        struct PendingAssistantBlock {
            raw: Map<String, Value>,
            first_raw_idx: usize,
            last_raw_idx: usize,
            call_id: Option<String>,
        }
        let mut assistant_blocks: Vec<PendingAssistantBlock> = Vec::new();
        let mut assistant_created_at: i64 = 0;
        let mut tool_index_by_call_id: HashMap<String, usize> = HashMap::new();
        let mut compaction_index_by_key: HashMap<String, usize> = HashMap::new();
        let mut emitted_piece_seqs: HashSet<u64> = HashSet::new();

        for &raw_idx in &slice_indices {
            let row = &raw_rows[raw_idx];
            let Some(doc) = extract_hook_document(row) else {
                continue;
            };
            let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
            let Some(data) = doc.get("data").and_then(Value::as_object) else {
                continue;
            };
            // Skip identical `pieceSeq` retries so a retried recording never doubles text or blocks.
            if canonical_turn_id.is_some() {
                if let Some(seq) = data
                    .get("pieceSeq")
                    .or_else(|| data.get("piece_seq"))
                    .and_then(Value::as_u64)
                {
                    if seq > 0 && !emitted_piece_seqs.insert(seq) {
                        if seen_seq_payloads.get(&seq)
                            == Some(&(kind.to_string(), Value::Object(data.clone())))
                        {
                            continue;
                        }
                    }
                }
            }
            // Skip auxiliary non-chat traffic if present in older PACT files.
            // Unscoped `trafficKind: "check"` is filtered at extract_hook_document
            // before turn grouping so it never splits a legacy prompt from its answer.
            if let Some(tk) = data.get("trafficKind").and_then(Value::as_str) {
                if matches!(tk, "title" | "summary" | "helper") {
                    continue;
                }
            }
            let ts = row_timestamp_ms(row, data);

            if kind == "user_input" {
                let Some(raw_block) = raw_block_from_hook_doc(kind, data, ts) else {
                    continue;
                };
                let cid = raw_block
                    .get("clientMessageId")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if let Some(ref c) = cid {
                    client_message_ids.push(lineage_key(row_helper_id(data).as_deref(), c.clone()));
                }
                let block_id = build_block_pointer_for_row(
                    raw_rows,
                    raw_idx,
                    1,
                    meta,
                    agent_id,
                    gateway_origin,
                    None,
                    true,
                );
                let normalized = normalize_history_block(
                    Value::Object(raw_block),
                    &block_id,
                    true,
                    true,
                );
                record_block_step_accounting(
                    &normalized,
                    &mut first_step,
                    &mut last_step,
                    &mut finished_main_steps,
                    &mut unfinished_main_steps,
                    &mut main_steps,
                    &mut step_id_keys,
                    &mut step_num_keys,
                );
                let (r_rev, r_ord) = row_rev_ord(row);
                let author = non_empty_str(data.get("author"))
                    .or_else(|| non_empty_str(data.get("sender")))
                    .map(Value::String)
                    .unwrap_or(Value::Null);
                messages.push(json!({
                    "id": format!("pact_u_{origin_prefix}{r_rev}_{r_ord}"),
                    "ordinal": msg_ordinal,
                    "role": "user",
                    "author": author,
                    "clientMessageId": cid,
                    "createdAt": ts,
                    "finalizedAt": ts,
                    "blocks": [normalized],
                }));
                msg_ordinal += 1;
                continue;
            }

            if kind == "turn_end" {
                continue;
            }
            if kind == "delivery_status"
                && data.get("kind").and_then(Value::as_str) != Some("turn_error")
                && data
                    .get("pieceSeq")
                    .or_else(|| data.get("piece_seq"))
                    .is_none()
            {
                continue;
            }

            let Some(raw_block) = raw_block_from_hook_doc(kind, data, ts) else {
                continue;
            };
            if assistant_created_at == 0 && ts > 0 {
                assistant_created_at = ts;
            }

            if kind == "tool_call" {
                let cid = raw_block
                    .get("callId")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if let Some(ref key) = cid {
                    if let Some(&existing_pos) = tool_index_by_call_id.get(key) {
                        let slot = &mut assistant_blocks[existing_pos];
                        let incoming_seq = raw_block.get("pieceSeq").and_then(Value::as_u64);
                        for (k, v) in raw_block {
                            if v.is_null() || k == "pieceSeq" {
                                continue;
                            }
                            if matches!(k.as_str(), "tool" | "name" | "toolName") {
                                let incoming = v.as_str().map(str::trim).unwrap_or("");
                                let existing = slot
                                    .raw
                                    .get(&k)
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .unwrap_or("");
                                let incoming_generic =
                                    incoming.is_empty() || incoming.eq_ignore_ascii_case("tool");
                                let existing_real =
                                    !existing.is_empty() && !existing.eq_ignore_ascii_case("tool");
                                if incoming_generic && existing_real {
                                    continue;
                                }
                            }
                            slot.raw.insert(k, v);
                        }
                        if let Some(seq) = incoming_seq {
                            let mut seqs: Vec<u64> = slot
                                .raw
                                .get("pieceSeqs")
                                .and_then(Value::as_array)
                                .map(|arr| arr.iter().filter_map(Value::as_u64).collect())
                                .unwrap_or_else(|| {
                                    slot.raw
                                        .get("pieceSeq")
                                        .and_then(Value::as_u64)
                                        .into_iter()
                                        .collect()
                                });
                            if !seqs.contains(&seq) {
                                seqs.push(seq);
                            }
                            slot.raw.insert("pieceSeqs".into(), json!(seqs));
                        }
                        slot.last_raw_idx = raw_idx;
                        continue;
                    }
                    tool_index_by_call_id.insert(key.clone(), assistant_blocks.len());
                }
                assistant_blocks.push(PendingAssistantBlock {
                    raw: raw_block,
                    first_raw_idx: raw_idx,
                    last_raw_idx: raw_idx,
                    call_id: cid,
                });
                continue;
            }

            if kind == "compaction" {
                let op_id = raw_block
                    .get("operationId")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let src = raw_block
                    .get("source")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let phase = raw_block
                    .get("phase")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let key = format!("{src}\0{op_id}");
                if phase == "started" {
                    compaction_index_by_key.insert(key, assistant_blocks.len());
                    assistant_blocks.push(PendingAssistantBlock {
                        raw: raw_block,
                        first_raw_idx: raw_idx,
                        last_raw_idx: raw_idx,
                        call_id: None,
                    });
                } else if matches!(phase, "ended" | "cleared") {
                    if let Some(&pos) = compaction_index_by_key.get(&key) {
                        let slot = &mut assistant_blocks[pos];
                        merge_compaction_block(&mut slot.raw, raw_block);
                        slot.last_raw_idx = raw_idx;
                    }
                    // Fail-closed: unmatched `ended` without `started` is dropped, matching Lens.
                }
                continue;
            }

            // Adjacent unkeyed streaming `text` / `thinking` deltas with matching step/helper merge
            // cleanly for complete turns (and legacy unstamped turns). For incomplete turns that
            // carry `pieceSeq`, NEVER combine adjacent pieces into one block so Lens can merge
            // PACT and WAL by exact `(turnId, pieceSeq)` without overwriting or doubling text.
            if matches!(kind, "text" | "thinking") {
                if let Some(prev) = assistant_blocks.last_mut() {
                    let same_kind = prev.raw.get("type").and_then(Value::as_str) == Some(kind);
                    let same_step = prev.raw.get("stepNumber") == raw_block.get("stepNumber")
                        && prev.raw.get("helperId") == raw_block.get("helperId");
                    let within_span = raw_idx.saturating_sub(prev.first_raw_idx) + 1 <= MAX_BLOCK_FETCH_SPAN;
                    let prev_has_seq = prev.raw.get("pieceSeq").and_then(Value::as_u64).is_some()
                        || prev.raw.get("pieceSeqs").and_then(Value::as_array).is_some();
                    let next_seq = raw_block.get("pieceSeq").and_then(Value::as_u64);
                    let allow_merge = turn_complete || (!prev_has_seq && next_seq.is_none());
                    if same_kind && same_step && within_span && allow_merge {
                        if let Some(extra) = raw_block.get("text").and_then(Value::as_str) {
                            let existing = prev
                                .raw
                                .get("text")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            prev.raw
                                .insert("text".into(), Value::String(format!("{existing}{extra}")));
                            if let Some(seq) = next_seq {
                                let mut seqs: Vec<u64> = prev
                                    .raw
                                    .get("pieceSeqs")
                                    .and_then(Value::as_array)
                                    .map(|arr| arr.iter().filter_map(Value::as_u64).collect())
                                    .unwrap_or_else(|| {
                                        prev.raw
                                            .get("pieceSeq")
                                            .and_then(Value::as_u64)
                                            .into_iter()
                                            .collect()
                                    });
                                if !seqs.contains(&seq) {
                                    seqs.push(seq);
                                }
                                prev.raw.insert("pieceSeqs".into(), json!(seqs));
                            }
                            prev.last_raw_idx = raw_idx;
                            continue;
                        }
                    }
                }
            }

            assistant_blocks.push(PendingAssistantBlock {
                raw: raw_block,
                first_raw_idx: raw_idx,
                last_raw_idx: raw_idx,
                call_id: None,
            });
        }

        if !assistant_blocks.is_empty() {
            let (first_a_rev, first_a_ord) = row_rev_ord(&raw_rows[assistant_blocks[0].first_raw_idx]);
            let mut normalized_blocks = Vec::with_capacity(assistant_blocks.len());
            for pb in assistant_blocks {
                let span = pb.last_raw_idx.saturating_sub(pb.first_raw_idx) + 1;
                let block_id = build_block_pointer_for_row(
                    raw_rows,
                    pb.first_raw_idx,
                    span,
                    meta,
                    agent_id,
                    gateway_origin,
                    pb.call_id,
                    turn_finalized,
                );
                let normalized = normalize_history_block(
                    Value::Object(pb.raw),
                    &block_id,
                    turn_finalized,
                    true,
                );
                record_block_step_accounting(
                    &normalized,
                    &mut first_step,
                    &mut last_step,
                    &mut finished_main_steps,
                    &mut unfinished_main_steps,
                    &mut main_steps,
                    &mut step_id_keys,
                    &mut step_num_keys,
                );
                normalized_blocks.push(normalized);
            }
            let a_ts = if assistant_created_at > 0 {
                assistant_created_at
            } else {
                turn_started_at
            };
            messages.push(json!({
                "id": format!("pact_a_{origin_prefix}{first_a_rev}_{first_a_ord}"),
                "ordinal": msg_ordinal,
                "role": "assistant",
                "author": Value::Null,
                "clientMessageId": Value::Null,
                "createdAt": a_ts,
                "finalizedAt": if turn_finalized { turn_finalized_at.or(Some(a_ts)) } else { None },
                "blocks": normalized_blocks,
            }));
        }

        if messages.is_empty() {
            continue;
        }

        let status = if turn_aborted {
            "aborted"
        } else if turn_finalized {
            "finalized"
        } else {
            "streaming"
        };

        let mut turn_obj = json!({
            "turnId": turn_id,
            "status": status,
            "complete": turn_complete,
            "firstStep": first_step,
            "lastStep": last_step,
            "startedAt": turn_started_at,
            "finalizedAt": turn_finalized_at,
            "messages": messages,
        });
        if let Some(n) = expected_pieces {
            turn_obj["expectedPieces"] = json!(n);
        }
        if !missing_pieces.is_empty() {
            turn_obj["missingPieces"] = json!(missing_pieces);
        }
        if explicit_incomplete {
            turn_obj["incomplete"] = json!(true);
        }
        if explicit_dropped {
            turn_obj["dropped"] = json!(true);
        }

        let first_piece_seq = seen_seq_payloads.keys().copied().min();
        let max_piece_seq = seen_seq_payloads.keys().copied().max();
        built_turns.push(BuiltPactTurn {
            turn_json: turn_obj,
            canonical_turn_id,
            complete: turn_complete,
            continues_before: false,
            first_piece_seq,
            max_piece_seq,
            first_row,
            last_raw_idx,
            finished_main_steps,
            unfinished_main_steps,
            client_message_ids,
            main_steps,
            step_id_keys,
            step_num_keys,
        });
    }

    // Order chronologically by `last_raw_idx` so a helper turn nested inside a foreground turn
    // sits before the foreground turn's completion and page cursors never cut off its tail.
    built_turns.sort_by_key(|t| t.last_raw_idx);
    built_turns
}

#[allow(clippy::too_many_arguments)]
fn record_block_step_accounting(
    normalized: &Value,
    first_step: &mut Option<u64>,
    last_step: &mut Option<u64>,
    finished_main_steps: &mut Vec<u64>,
    unfinished_main_steps: &mut Vec<u64>,
    main_steps: &mut Vec<u64>,
    step_id_keys: &mut Vec<(String, String)>,
    step_num_keys: &mut Vec<(String, u64)>,
) {
    let helper_key = normalized
        .get("helperId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if let Some(sid) = normalized
        .get("stepId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        step_id_keys.push((helper_key.clone(), sid.to_string()));
    }
    if let Some(s) = normalized.get("stepNumber").and_then(Value::as_u64) {
        step_num_keys.push((helper_key.clone(), s));
        if helper_key.is_empty() {
            main_steps.push(s);
            *first_step = Some(first_step.map_or(s, |cur| cur.min(s)));
            *last_step = Some(last_step.map_or(s, |cur| cur.max(s)));
            let is_finished = normalized
                .get("finished")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if is_finished {
                finished_main_steps.push(s);
            } else {
                unfinished_main_steps.push(s);
            }
        }
    }
}

fn turn_overlaps_seam(turn: &BuiltPactTurn, seam: &SeamContext) -> bool {
    if let Some(ref tid) = turn.canonical_turn_id {
        if seam.seen_turn_ids.contains(tid) {
            return true;
        }
        // Stamped turns deduplicate strictly by `turnId` (plus currently open live steps on page 1).
        if !seam.open_main_steps.is_empty()
            && !turn.main_steps.is_empty()
            && turn.main_steps.iter().all(|s| seam.open_main_steps.contains(s))
        {
            return true;
        }
        return false;
    }
    if turn
        .client_message_ids
        .iter()
        .any(|cid| seam.seen_cids.contains(cid))
    {
        return true;
    }
    if turn
        .step_id_keys
        .iter()
        .any(|k| seam.seen_step_ids.contains(k))
    {
        return true;
    }
    if turn
        .step_num_keys
        .iter()
        .any(|k| seam.seen_step_nums.contains(k))
    {
        return true;
    }
    if !seam.open_main_steps.is_empty()
        && !turn.main_steps.is_empty()
        && turn.main_steps.iter().all(|s| seam.open_main_steps.contains(s))
    {
        return true;
    }
    false
}

fn item_overlaps_positive_identity(
    cids: &[String],
    step_ids: &[(String, String)],
    step_nums: &[(String, u64)],
    seen_cids: &HashSet<String>,
    seen_step_ids: &HashSet<(String, String)>,
    seen_step_nums: &HashSet<(String, u64)>,
) -> bool {
    cids.iter().any(|cid| seen_cids.contains(cid))
        || step_ids.iter().any(|k| seen_step_ids.contains(k))
        || step_nums.iter().any(|k| seen_step_nums.contains(k))
}

pub struct MergeStreamEntry<'a> {
    pub stream_idx: usize,
    pub item_idx: usize,
    pub turn_id: Option<&'a str>,
    pub complete: bool,
    pub continues_before: bool,
    pub started_at: i64,
    pub last_step: Option<u64>,
    pub cids: &'a [String],
    pub step_ids: &'a [(String, String)],
    pub step_nums: &'a [(String, u64)],
}

/// Merge a page of pre-sorted newest-first items from `stream_count` independent history streams
/// into up to `limit` deduplicated items in canonical descending `(started_at, last_step,
/// complete, stream_idx, item_idx)` order.
///
/// Stamped turns (`turn_id.is_some()`) deduplicate strictly by `turn_id`, always preferring a
/// `complete: true` recording over an incomplete one (never unioning holes across files). Legacy
/// pre-turnId rows fall back to positive `(clientMessageId, stepId, stepNumber)` identity.
///
/// Unfinished slices (`continues_before: true`) deduplicate against same-page twins via
/// page-local sets but are NOT persisted into carried `seen_*` sets until their beginning is
/// reached, so older slices on subsequent pages are never discarded.
///
/// Returns `(emitted_positions, contiguous_consumed_per_stream)` where each stream cursor may ONLY
/// advance across its contiguous consumed prefix (`0..contiguous_consumed_per_stream[s]`), so a
/// duplicate behind an un-emitted item can never skip that un-emitted item.
#[allow(clippy::too_many_arguments)]
pub fn merge_k_way_page<'a>(
    stream_count: usize,
    stream_lens: &[usize],
    mut candidates: Vec<MergeStreamEntry<'a>>,
    limit: usize,
    seen_turn_ids: &mut HashSet<String>,
    seen_turn_ids_order: &mut Vec<String>,
    seen_cids: &mut HashSet<String>,
    seen_cids_order: &mut Vec<String>,
    seen_step_ids: &mut HashSet<(String, String)>,
    seen_step_ids_order: &mut Vec<(String, String)>,
    seen_step_nums: &mut HashSet<(String, u64)>,
    seen_step_nums_order: &mut Vec<(String, u64)>,
    cap: usize,
) -> (Vec<(usize, usize)>, Vec<usize>) {
    // If a complete recording exists for a stamped `turn_id`, align any incomplete twin's sort
    // key to it so the complete recording always sorts first and wins.
    let mut complete_key_by_turn: HashMap<String, (i64, Option<u64>)> = HashMap::new();
    for c in &candidates {
        if let Some(tid) = c.turn_id {
            if c.complete && !c.continues_before {
                complete_key_by_turn
                    .entry(tid.to_string())
                    .or_insert((c.started_at, c.last_step));
            }
        }
    }
    for c in &mut candidates {
        if !c.complete {
            if let Some(tid) = c.turn_id {
                if let Some(&(ts, step)) = complete_key_by_turn.get(tid) {
                    c.started_at = ts;
                    c.last_step = step;
                }
            }
        }
    }

    candidates.sort_by(|a, b| {
        b.started_at
            .cmp(&a.started_at)
            .then_with(|| b.last_step.unwrap_or(0).cmp(&a.last_step.unwrap_or(0)))
            .then_with(|| b.complete.cmp(&a.complete))
            .then_with(|| a.stream_idx.cmp(&b.stream_idx))
            .then_with(|| a.item_idx.cmp(&b.item_idx))
    });

    let mut consumed: Vec<Vec<bool>> = (0..stream_count)
        .map(|s| vec![false; stream_lens.get(s).copied().unwrap_or(0)])
        .collect();
    let mut emitted: Vec<(usize, usize)> = Vec::with_capacity(limit);
    let mut page_seen_turn_ids: HashSet<String> = HashSet::new();
    let mut page_seen_cids: HashSet<String> = HashSet::new();
    let mut page_seen_step_ids: HashSet<(String, String)> = HashSet::new();
    let mut page_seen_step_nums: HashSet<(String, u64)> = HashSet::new();

    for cand in candidates {
        let is_dup = if let Some(tid) = cand.turn_id {
            seen_turn_ids.contains(tid) || page_seen_turn_ids.contains(tid)
        } else {
            item_overlaps_positive_identity(
                cand.cids,
                cand.step_ids,
                cand.step_nums,
                seen_cids,
                seen_step_ids,
                seen_step_nums,
            ) || item_overlaps_positive_identity(
                cand.cids,
                cand.step_ids,
                cand.step_nums,
                &page_seen_cids,
                &page_seen_step_ids,
                &page_seen_step_nums,
            )
        };
        if is_dup {
            consumed[cand.stream_idx][cand.item_idx] = true;
            continue;
        }
        if emitted.len() >= limit {
            continue;
        }
        if let Some(tid) = cand.turn_id {
            page_seen_turn_ids.insert(tid.to_string());
        }
        for cid in cand.cids {
            page_seen_cids.insert(cid.clone());
        }
        for k in cand.step_ids {
            page_seen_step_ids.insert(k.clone());
        }
        for k in cand.step_nums {
            page_seen_step_nums.insert(k.clone());
        }
        if !cand.continues_before {
            if let Some(tid) = cand.turn_id {
                push_bounded_recent(seen_turn_ids_order, seen_turn_ids, tid.to_string(), cap);
            }
            for cid in cand.cids {
                push_bounded_recent(seen_cids_order, seen_cids, cid.clone(), cap);
            }
            for k in cand.step_ids {
                push_bounded_recent(seen_step_ids_order, seen_step_ids, k.clone(), cap);
            }
            for k in cand.step_nums {
                push_bounded_recent(seen_step_nums_order, seen_step_nums, k.clone(), cap);
            }
        }
        consumed[cand.stream_idx][cand.item_idx] = true;
        emitted.push((cand.stream_idx, cand.item_idx));
    }

    let prefixes: Vec<usize> = consumed
        .iter()
        .map(|flags| flags.iter().take_while(|&&c| c).count())
        .collect();
    (emitted, prefixes)
}

fn push_bounded_recent<T: Eq + std::hash::Hash + Clone>(
    order: &mut Vec<T>,
    set: &mut HashSet<T>,
    item: T,
    cap: usize,
) {
    if set.insert(item.clone()) {
        order.push(item);
        if order.len() > cap {
            let overflow = order.len() - cap;
            order.drain(0..overflow);
        }
    }
}

fn record_positive_identity_ordered(
    cids: &[String],
    step_ids: &[(String, String)],
    step_nums: &[(String, u64)],
    seen_cids: &mut HashSet<String>,
    seen_cids_order: &mut Vec<String>,
    seen_step_ids: &mut HashSet<(String, String)>,
    seen_step_ids_order: &mut Vec<(String, String)>,
    seen_step_nums: &mut HashSet<(String, u64)>,
    seen_step_nums_order: &mut Vec<(String, u64)>,
) {
    for cid in cids {
        push_bounded_recent(seen_cids_order, seen_cids, cid.clone(), MAX_CARRIED_SEAM_ITEMS);
    }
    for k in step_ids {
        push_bounded_recent(
            seen_step_ids_order,
            seen_step_ids,
            k.clone(),
            MAX_CARRIED_SEAM_ITEMS,
        );
    }
    for k in step_nums {
        push_bounded_recent(
            seen_step_nums_order,
            seen_step_nums,
            k.clone(),
            MAX_CARRIED_SEAM_ITEMS,
        );
    }
}

/// Probe whether PACT contains at least one saved turn not already covered by `seam`
/// (or still has unread older chunks past the per-call scan budget).
/// Propagates reader errors instead of treating them as EOF.
#[allow(dead_code)]
pub(crate) async fn pact_probe_older_turns(
    cfg: &PactReaderConfig,
    agent_id: &str,
    session_id: &str,
    seam: &SeamContext,
) -> Result<PactOlderProbe, RpcError> {
    let page = fetch_pact_turns_page(cfg, agent_id, session_id, 1, None, seam).await?;
    if !page.turns.is_empty() {
        let resume = page
            .resume_cursor
            .unwrap_or_else(|| initial_pact_cursor_from_seam(seam));
        Ok(PactOlderProbe::Found(resume))
    } else if page.has_more {
        let next = page
            .next_cursor
            .unwrap_or_else(|| initial_pact_cursor_from_seam(seam));
        Ok(PactOlderProbe::Found(next))
    } else {
        Ok(PactOlderProbe::Eof)
    }
}

/// Fetch up to `limit_turns` saved turns backwards from PACT starting at `cursor` (`None` = tail),
/// pruning superseded rewind branches, deduplicating against `seam` by positive identity, and
/// returning turns newest-first. When a session spans multiple recorder origins (e.g. recorder
/// switched mid-session), merges all discovered origins chronologically with one canonical
/// recording per turn.
pub(crate) async fn fetch_pact_turns_page(
    cfg: &PactReaderConfig,
    agent_id: &str,
    session_id: &str,
    limit_turns: usize,
    cursor: Option<&PactPageCursor>,
    seam: &SeamContext,
) -> Result<PactHistoryPageResult, RpcError> {
    if let Some(c) = cursor {
        if !c.multi_origins.is_empty() {
            return fetch_pact_turns_page_multi_origin(
                cfg,
                agent_id,
                session_id,
                limit_turns,
                c.multi_origins.clone(),
                Some(c),
                seam,
            )
            .await;
        }
        let gw = c
            .gw
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| cfg.gateway_origin.clone());
        return fetch_pact_turns_page_single_origin(
            cfg,
            &gw,
            agent_id,
            session_id,
            limit_turns,
            Some(c),
            seam,
            false,
        )
        .await;
    }

    let candidate_gateways =
        discover_agent_gateway_origins(&cfg.hooks_root, agent_id, &cfg.gateway_origin)?;
    if candidate_gateways.len() > 1 {
        let initial_origins: Vec<OriginCursorEntry> = candidate_gateways
            .into_iter()
            .map(|gw| OriginCursorEntry {
                gw,
                cursor: None,
                exhausted: false,
            })
            .collect();
        return fetch_pact_turns_page_multi_origin(
            cfg,
            agent_id,
            session_id,
            limit_turns,
            initial_origins,
            None,
            seam,
        )
        .await;
    }

    let gw = candidate_gateways
        .into_iter()
        .next()
        .unwrap_or_else(|| cfg.gateway_origin.clone());
    fetch_pact_turns_page_single_origin(
        cfg,
        &gw,
        agent_id,
        session_id,
        limit_turns,
        None,
        seam,
        false,
    )
    .await
}

async fn fetch_pact_turns_page_multi_origin(
    cfg: &PactReaderConfig,
    agent_id: &str,
    session_id: &str,
    limit_turns: usize,
    mut origin_states: Vec<OriginCursorEntry>,
    parent_cursor: Option<&PactPageCursor>,
    seam: &SeamContext,
) -> Result<PactHistoryPageResult, RpcError> {
    let mut combined_seam = seam.clone();
    let mut seen_turn_ids: HashSet<String> = HashSet::new();
    let mut seen_turn_ids_order: Vec<String> = Vec::new();
    let mut seen_cids: HashSet<String> = HashSet::new();
    let mut seen_cids_order: Vec<String> = Vec::new();
    let mut seen_step_ids: HashSet<(String, String)> = HashSet::new();
    let mut seen_step_ids_order: Vec<(String, String)> = Vec::new();
    let mut seen_step_nums: HashSet<(String, u64)> = HashSet::new();
    let mut seen_step_nums_order: Vec<(String, u64)> = Vec::new();
    let mut parent_continued_turn_ids: Vec<String> = Vec::new();
    let mut parent_continued_turn_floors: HashMap<String, u64> = HashMap::new();

    for tid in &seam.seen_turn_ids {
        push_bounded_recent(&mut seen_turn_ids_order, &mut seen_turn_ids, tid.clone(), MAX_CARRIED_SEAM_ITEMS);
    }
    for cid in &seam.seen_cids {
        push_bounded_recent(&mut seen_cids_order, &mut seen_cids, cid.clone(), MAX_CARRIED_SEAM_ITEMS);
    }
    for pair in &seam.seen_step_ids {
        push_bounded_recent(&mut seen_step_ids_order, &mut seen_step_ids, pair.clone(), MAX_CARRIED_SEAM_ITEMS);
    }
    for pair in &seam.seen_step_nums {
        push_bounded_recent(&mut seen_step_nums_order, &mut seen_step_nums, pair.clone(), MAX_CARRIED_SEAM_ITEMS);
    }
    if let Some(c) = parent_cursor {
        for tid in c.seam_turn_ids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_turn_ids.insert(tid.clone());
            push_bounded_recent(&mut seen_turn_ids_order, &mut seen_turn_ids, tid.clone(), MAX_CARRIED_SEAM_ITEMS);
        }
        for cid in c.seam_cids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_cids.insert(cid.clone());
            push_bounded_recent(&mut seen_cids_order, &mut seen_cids, cid.clone(), MAX_CARRIED_SEAM_ITEMS);
        }
        for pair in c.seam_step_ids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_step_ids.insert(pair.clone());
            push_bounded_recent(&mut seen_step_ids_order, &mut seen_step_ids, pair.clone(), MAX_CARRIED_SEAM_ITEMS);
        }
        for pair in c.seam_step_nums.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_step_nums.insert(pair.clone());
            push_bounded_recent(&mut seen_step_nums_order, &mut seen_step_nums, pair.clone(), MAX_CARRIED_SEAM_ITEMS);
        }
        for tid in c.continued_turn_ids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            if !parent_continued_turn_ids.iter().any(|existing| existing == tid) {
                parent_continued_turn_ids.push(tid.clone());
            }
        }
        for (tid, floor) in c.continued_turn_floors.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            parent_continued_turn_floors
                .entry(tid.clone())
                .and_modify(|f| *f = (*f).min(*floor))
                .or_insert(*floor);
        }
    }

    struct OriginCandidate {
        origin_idx: usize,
        item_idx: usize,
        sort_started_at: i64,
        sort_last_step: Option<u64>,
        item: PactTurnItem,
    }

    let mut per_origin_pages: Vec<Option<PactHistoryPageResult>> =
        (0..origin_states.len()).map(|_| None).collect();
    let mut per_origin_consumed: Vec<Vec<bool>> =
        (0..origin_states.len()).map(|_| Vec::new()).collect();
    let mut candidates: Vec<OriginCandidate> = Vec::new();
    let active_origin_flags: Vec<bool> = origin_states.iter().map(|e| !e.exhausted).collect();

    for (origin_idx, entry) in origin_states.iter_mut().enumerate() {
        if entry.exhausted {
            continue;
        }
        let other_origins_unexhausted = active_origin_flags
            .iter()
            .enumerate()
            .any(|(i, &active)| i != origin_idx && active);
        let child_cursor_owned: Option<PactPageCursor> = if entry.cursor.is_some()
            || !parent_continued_turn_ids.is_empty()
            || !parent_continued_turn_floors.is_empty()
        {
            let mut cur = entry
                .cursor
                .as_deref()
                .cloned()
                .unwrap_or_else(|| PactPageCursor {
                    gw: Some(entry.gw.clone()),
                    ..Default::default()
                });
            for tid in &parent_continued_turn_ids {
                if !cur.continued_turn_ids.iter().any(|existing| existing == tid) {
                    cur.continued_turn_ids.push(tid.clone());
                }
            }
            let mut merged_floors: HashMap<String, u64> =
                cur.continued_turn_floors.iter().cloned().collect();
            for (tid, &floor) in &parent_continued_turn_floors {
                merged_floors
                    .entry(tid.clone())
                    .and_modify(|f| *f = (*f).min(floor))
                    .or_insert(floor);
            }
            let mut floor_vec: Vec<(String, u64)> = merged_floors.into_iter().collect();
            floor_vec.sort_by(|a, b| a.0.cmp(&b.0));
            cur.continued_turn_floors = floor_vec;
            Some(cur)
        } else {
            None
        };
        let page = fetch_pact_turns_page_single_origin(
            cfg,
            &entry.gw,
            agent_id,
            session_id,
            limit_turns,
            child_cursor_owned.as_ref(),
            &combined_seam,
            other_origins_unexhausted,
        )
        .await?;
        if page.turn_items.is_empty() && !page.has_more {
            entry.exhausted = true;
            entry.cursor = None;
        } else {
            per_origin_consumed[origin_idx] = vec![false; page.turn_items.len()];
            for (item_idx, item) in page.turn_items.iter().cloned().enumerate() {
                candidates.push(OriginCandidate {
                    origin_idx,
                    item_idx,
                    sort_started_at: item.started_at,
                    sort_last_step: item.last_step,
                    item,
                });
            }
            per_origin_pages[origin_idx] = Some(page);
        }
    }

    // If an origin reached EOF on a partial slice only because another origin was unexhausted
    // before the query, clear `continues_before` if all other origins turned out exhausted too.
    for cand in &mut candidates {
        if cand.item.continues_before && !cand.item.has_older {
            let other_has_data = origin_states
                .iter()
                .enumerate()
                .any(|(i, e)| i != cand.origin_idx && !e.exhausted);
            if !other_has_data {
                cand.item.continues_before = false;
                if let Some(obj) = cand.item.turn_json.as_object_mut() {
                    obj.remove("continuesBefore");
                }
            }
        }
    }

    // If a complete recording exists for a stamped `turnId`, align any incomplete twin's sort
    // key to it so the complete recording always sorts first and wins (never unioning holes).
    // For sliced twins of the same stamped turn across multiple origins, align the highest
    // `max_piece_seq` slice to the maximum timestamp among its twins so newer pieces always
    // emit before older pieces even under cross-origin clock skew (while keeping the sort
    // comparator strictly transitive).
    let mut complete_key_by_turn: HashMap<String, (i64, Option<u64>)> = HashMap::new();
    let mut sliced_top_by_turn: HashMap<String, (i64, u64)> = HashMap::new();
    for c in &candidates {
        if let Some(ref tid) = c.item.canonical_turn_id {
            if c.item.complete && !c.item.continues_before {
                complete_key_by_turn
                    .entry(tid.clone())
                    .or_insert((c.item.started_at, c.item.last_step));
            } else {
                let seq = c.item.max_piece_seq.unwrap_or(0);
                sliced_top_by_turn
                    .entry(tid.clone())
                    .and_modify(|(max_ts, max_seq)| {
                        *max_ts = (*max_ts).max(c.item.started_at);
                        *max_seq = (*max_seq).max(seq);
                    })
                    .or_insert((c.item.started_at, seq));
            }
        }
    }
    for c in &mut candidates {
        if let Some(ref tid) = c.item.canonical_turn_id {
            if !c.item.complete {
                if let Some(&(ts, step)) = complete_key_by_turn.get(tid) {
                    c.sort_started_at = ts;
                    c.sort_last_step = step;
                } else if let Some(&(max_ts, max_seq)) = sliced_top_by_turn.get(tid) {
                    if c.item.max_piece_seq.unwrap_or(0) == max_seq {
                        c.sort_started_at = max_ts;
                    }
                }
            }
        }
    }

    // Sort newest-first; prefer `complete: true`, then higher `max_piece_seq`, then origin order.
    candidates.sort_by(|a, b| {
        b.sort_started_at
            .cmp(&a.sort_started_at)
            .then_with(|| {
                b.sort_last_step
                    .unwrap_or(0)
                    .cmp(&a.sort_last_step.unwrap_or(0))
            })
            .then_with(|| b.item.complete.cmp(&a.item.complete))
            .then_with(|| {
                b.item
                    .max_piece_seq
                    .unwrap_or(0)
                    .cmp(&a.item.max_piece_seq.unwrap_or(0))
            })
            .then_with(|| a.origin_idx.cmp(&b.origin_idx))
            .then_with(|| a.item_idx.cmp(&b.item_idx))
    });

    let compute_snapshot = |base: &[OriginCursorEntry],
                            consumed_flags: &[Vec<bool>],
                            pages: &[Option<PactHistoryPageResult>]|
     -> Vec<OriginCursorEntry> {
        let mut snap = base.to_vec();
        for (oidx, entry) in snap.iter_mut().enumerate() {
            let contiguous = consumed_flags[oidx].iter().take_while(|&&c| c).count();
            if contiguous > 0 {
                if let Some(ref page) = pages[oidx] {
                    let last_consumed = &page.turn_items[contiguous - 1];
                    if last_consumed.has_older && last_consumed.before_cursor.is_some() {
                        let mut child = last_consumed.before_cursor.clone().unwrap();
                        child.strip_seams();
                        entry.cursor = Some(Box::new(child));
                        entry.exhausted = false;
                    } else {
                        entry.cursor = None;
                        entry.exhausted = true;
                    }
                }
            } else if let Some(ref page) = pages[oidx] {
                if page.turn_items.is_empty() && page.has_more && page.next_cursor.is_some() {
                    let mut child = page.next_cursor.clone().unwrap();
                    child.strip_seams();
                    entry.cursor = Some(Box::new(child));
                }
            }
            if let Some(child) = entry.cursor.as_deref_mut() {
                child.strip_seams();
            }
        }
        snap
    };

    let mut selected_items: Vec<PactTurnItem> = Vec::with_capacity(limit_turns);
    let mut page_emitted_sliced_turns: HashSet<String> = HashSet::new();
    let mut emitted_states_after: Vec<(
        Vec<OriginCursorEntry>,
        Vec<String>,
        Vec<String>,
        Vec<(String, String)>,
        Vec<(String, u64)>,
        Vec<String>,
        Vec<(String, u64)>,
    )> = Vec::new();

    for cand in candidates {
        if let Some(ref tid) = cand.item.canonical_turn_id {
            if seen_turn_ids.contains(tid) {
                per_origin_consumed[cand.origin_idx][cand.item_idx] = true;
                continue;
            }
            if page_emitted_sliced_turns.contains(tid) {
                // Leave older slices of a turn already sliced on this page unconsumed in their
                // origin so the next page emits them in chronological reverse order with the
                // updated `continued_turn_floors` boundary.
                continue;
            }
        } else if item_overlaps_positive_identity(
            &cand.item.client_message_ids,
            &cand.item.step_id_keys,
            &cand.item.step_num_keys,
            &seen_cids,
            &seen_step_ids,
            &seen_step_nums,
        ) {
            per_origin_consumed[cand.origin_idx][cand.item_idx] = true;
            continue;
        }
        if selected_items.len() >= limit_turns {
            continue;
        }
        if cand.item.continues_before {
            if let Some(ref tid) = cand.item.canonical_turn_id {
                page_emitted_sliced_turns.insert(tid.clone());
                if !parent_continued_turn_ids.iter().any(|existing| existing == tid) {
                    parent_continued_turn_ids.push(tid.clone());
                }
                if let Some(first_seq) = cand.item.first_piece_seq {
                    parent_continued_turn_floors
                        .entry(tid.clone())
                        .and_modify(|f| *f = (*f).min(first_seq))
                        .or_insert(first_seq);
                }
            }
        } else {
            if let Some(ref tid) = cand.item.canonical_turn_id {
                push_bounded_recent(
                    &mut seen_turn_ids_order,
                    &mut seen_turn_ids,
                    tid.clone(),
                    MAX_CARRIED_SEAM_ITEMS,
                );
                parent_continued_turn_ids.retain(|existing| existing != tid);
                parent_continued_turn_floors.remove(tid);
            }
            record_positive_identity_ordered(
                &cand.item.client_message_ids,
                &cand.item.step_id_keys,
                &cand.item.step_num_keys,
                &mut seen_cids,
                &mut seen_cids_order,
                &mut seen_step_ids,
                &mut seen_step_ids_order,
                &mut seen_step_nums,
                &mut seen_step_nums_order,
            );
        }
        per_origin_consumed[cand.origin_idx][cand.item_idx] = true;
        selected_items.push(cand.item);

        let snap = compute_snapshot(&origin_states, &per_origin_consumed, &per_origin_pages);
        let mut floors_snap: Vec<(String, u64)> = parent_continued_turn_floors
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect();
        floors_snap.sort_by(|a, b| a.0.cmp(&b.0));
        emitted_states_after.push((
            snap,
            seen_turn_ids_order.clone(),
            seen_cids_order.clone(),
            seen_step_ids_order.clone(),
            seen_step_nums_order.clone(),
            parent_continued_turn_ids.clone(),
            floors_snap,
        ));
    }

    origin_states = compute_snapshot(&origin_states, &per_origin_consumed, &per_origin_pages);

    // Attach accurate multi-origin before_cursor to each selected item.
    for (idx, item) in selected_items.iter_mut().enumerate() {
        if let Some((snap, st, sc, ssi, ssn, cont_ids, cont_floors)) =
            emitted_states_after.get(idx)
        {
            let any_more = snap.iter().any(|e| !e.exhausted);
            item.has_older = any_more;
            item.before_cursor = if any_more {
                Some(PactPageCursor {
                    c: None,
                    gw: None,
                    seam_step: None,
                    seam_turn_ids: st.clone(),
                    seam_cids: sc.clone(),
                    seam_step_ids: ssi.clone(),
                    seam_step_nums: ssn.clone(),
                    sup_ids: Vec::new(),
                    sup_parents: Vec::new(),
                    continued_turn_ids: cont_ids.clone(),
                    continued_turn_floors: cont_floors.clone(),
                    continued_legacy_turn_id: None,
                    multi_origins: snap.clone(),
                })
            } else {
                None
            };
        }
    }

    let has_more = origin_states.iter().any(|e| !e.exhausted);
    let mut final_floors: Vec<(String, u64)> = parent_continued_turn_floors.into_iter().collect();
    final_floors.sort_by(|a, b| a.0.cmp(&b.0));
    let next_cursor = if has_more {
        Some(PactPageCursor {
            c: None,
            gw: None,
            seam_step: None,
            seam_turn_ids: seen_turn_ids_order,
            seam_cids: seen_cids_order,
            seam_step_ids: seen_step_ids_order,
            seam_step_nums: seen_step_nums_order,
            sup_ids: Vec::new(),
            sup_parents: Vec::new(),
            continued_turn_ids: parent_continued_turn_ids,
            continued_turn_floors: final_floors,
            continued_legacy_turn_id: None,
            multi_origins: origin_states,
        })
    } else {
        None
    };

    let mut finished_main_steps = Vec::new();
    let mut unfinished_main_steps = Vec::new();
    let mut turns_out = Vec::with_capacity(selected_items.len());
    for item in &selected_items {
        finished_main_steps.extend_from_slice(&item.finished_main_steps);
        unfinished_main_steps.extend_from_slice(&item.unfinished_main_steps);
        turns_out.push(item.turn_json.clone());
    }

    Ok(PactHistoryPageResult {
        turns: turns_out,
        turn_items: selected_items,
        finished_main_steps,
        unfinished_main_steps,
        has_more,
        next_cursor,
        resume_cursor: None,
    })
}

fn filter_indices_below_continued_floors(
    rows: &[Value],
    kept_indices: &[usize],
    floors: &HashMap<String, u64>,
) -> Vec<usize> {
    if floors.is_empty() {
        return kept_indices.to_vec();
    }
    kept_indices
        .iter()
        .copied()
        .filter(|&idx| {
            let row = &rows[idx];
            if let Some(tid) = extract_stamped_turn_id(row) {
                if let Some(&floor) = floors.get(&tid) {
                    if let Some(seq) = extract_piece_seq(row) {
                        if seq >= floor {
                            return false;
                        }
                    }
                }
            }
            true
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn fetch_pact_turns_page_single_origin(
    cfg: &PactReaderConfig,
    resolved_gateway: &str,
    agent_id: &str,
    session_id: &str,
    limit_turns: usize,
    cursor: Option<&PactPageCursor>,
    seam: &SeamContext,
    allow_cross_origin_continuation: bool,
) -> Result<PactHistoryPageResult, RpcError> {
    let mut combined_seam = seam.clone();
    let mut carried_sup_ids: Vec<String> = Vec::new();
    let mut carried_sup_parents: Vec<String> = Vec::new();
    let mut incoming_continued_turn_ids: HashSet<String> = HashSet::new();
    let mut incoming_continued_floors: HashMap<String, u64> = HashMap::new();
    let mut incoming_continued_legacy_turn_id: Option<String> = None;
    let mut next_raw_cursor: Option<String> = None;

    if let Some(c) = cursor {
        if let Some(ref raw_c) = c.c {
            if raw_c.len() > 4096 {
                return Err(RpcError {
                    code: codes::INVALID_PARAMS,
                    message: "history cursor exceeds maximum length".to_string(),
                    data: None,
                });
            }
            next_raw_cursor = Some(raw_c.clone());
        }
        for tid in c.seam_turn_ids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_turn_ids.insert(tid.clone());
        }
        for cid in c.seam_cids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_cids.insert(cid.clone());
        }
        for pair in c.seam_step_ids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_step_ids.insert(pair.clone());
        }
        for pair in c.seam_step_nums.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            combined_seam.seen_step_nums.insert(pair.clone());
        }
        carried_sup_ids = c
            .sup_ids
            .iter()
            .take(MAX_CARRIED_SUPERSEDED)
            .cloned()
            .collect();
        carried_sup_parents = c
            .sup_parents
            .iter()
            .take(MAX_CARRIED_SUPERSEDED)
            .cloned()
            .collect();
        for tid in c.continued_turn_ids.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            incoming_continued_turn_ids.insert(tid.clone());
        }
        for (tid, floor) in c.continued_turn_floors.iter().take(MAX_CARRIED_SEAM_ITEMS) {
            incoming_continued_floors
                .entry(tid.clone())
                .and_modify(|f| *f = (*f).min(*floor))
                .or_insert(*floor);
        }
        incoming_continued_legacy_turn_id = c.continued_legacy_turn_id.clone();
    }

    let resolved_gateway = resolved_gateway.to_string();

    // Fetch raw chunks backwards within a tight bounded budget. Never walk back to the start of a
    // long turn before returning page 1: if a single turn fills the chunk window without reaching
    // its beginning, stop immediately and return its newest slice with `continuesBefore: true`.
    let mut chunks_newest_to_oldest: Vec<Vec<Value>> = Vec::new();
    let mut cursor_meta: Option<CursorMeta> = None;
    let mut file_has_before = false;
    let mut newest_successor: Option<Value> = None;
    let mut resume_cursor: Option<PactPageCursor> = None;

    for chunk_idx in 0..PACT_MAX_SCAN_CHUNKS {
        let page = query_hook_service_page_adaptive(
            cfg,
            &resolved_gateway,
            agent_id,
            session_id,
            next_raw_cursor.as_deref(),
            "before",
            PACT_CHUNK_LIMIT,
        )
        .await?;

        if chunk_idx == 0 {
            if page.has_after
                && page.after.is_some()
                && trailing_entry_needs_successor_peek(&page.records)
            {
                if let Ok(peek) = query_hook_service_page(
                    cfg,
                    &resolved_gateway,
                    agent_id,
                    session_id,
                    page.after.as_deref(),
                    "after",
                    1,
                )
                .await
                {
                    newest_successor = peek.records.into_iter().next();
                }
            }
        }

        if cursor_meta.is_none() {
            cursor_meta = page.cursor_meta.clone();
        }
        file_has_before = page.has_before;
        next_raw_cursor = page.before.clone();

        if page.records.is_empty() {
            file_has_before = false;
            break;
        }

        let oldest_starts_with_user = chunk_starts_clean_turn_boundary(&page.records);
        chunks_newest_to_oldest.push(page.records);

        if !file_has_before {
            break;
        }

        let at_window_cap = chunks_newest_to_oldest.len() >= PACT_MAX_CHUNKS_PER_PAGE;
        if oldest_starts_with_user || at_window_cap {
            let mut probe_rows: Vec<Value> = Vec::new();
            for chunk in chunks_newest_to_oldest.iter().rev() {
                probe_rows.extend(chunk.iter().cloned());
            }
            let (kept_idx, _, _) = prune_superseded_pact_rows(
                &probe_rows,
                &carried_sup_ids,
                &carried_sup_parents,
                newest_successor.as_ref(),
            );
            let kept_idx = filter_indices_below_continued_floors(
                &probe_rows,
                &kept_idx,
                &incoming_continued_floors,
            );
            let grouped = group_pact_rows_into_turns(
                &probe_rows,
                &kept_idx,
                None,
                agent_id,
                &resolved_gateway,
                true,
            );
            let usable_turns: Vec<&BuiltPactTurn> = grouped
                .iter()
                .filter(|t| !turn_overlaps_seam(t, &combined_seam))
                .collect();
            let usable_count = usable_turns.len();
            if oldest_starts_with_user && usable_count > limit_turns {
                break;
            }
            if at_window_cap {
                if usable_count > 0 {
                    // Never keep scanning past the page chunk budget waiting for a turn's start;
                    // any partial oldest turn is emitted with `continuesBefore: true` + cursor.
                    break;
                }
                // All records in this window overlapped SQLite or were superseded by a rewind.
                // Preserve any leading non-user fragment from the oldest chunk so a split turn
                // is never cut in half, fold lineage from discarded rows, and keep scanning.
                let mut sup_id_set: HashSet<String> = carried_sup_ids.iter().cloned().collect();
                let mut sup_parent_set: HashSet<String> =
                    carried_sup_parents.iter().cloned().collect();
                if let Some(next_row) = newest_successor.take() {
                    if let Some(info) = extract_user_input_lineage(&next_row) {
                        for s in info.supersedes {
                            sup_id_set.insert(s);
                        }
                        if let Some(p) = info.parent_uuid {
                            sup_parent_set.insert(p);
                        }
                    }
                }
                let oldest_chunk = chunks_newest_to_oldest.pop().unwrap_or_default();
                let first_user_idx = oldest_chunk.iter().position(is_user_input_row);
                let mut retained_fragment: Option<Vec<Value>> = None;
                let mut clean_boundary_cursor: Option<String> = None;

                for chunk in &chunks_newest_to_oldest {
                    for row in chunk {
                        if let Some(info) = extract_user_input_lineage(row) {
                            for s in info.supersedes {
                                sup_id_set.insert(s);
                            }
                            if let Some(p) = info.parent_uuid {
                                sup_parent_set.insert(p);
                            }
                        }
                    }
                }
                match first_user_idx {
                    Some(0) => {
                        for row in &oldest_chunk {
                            if let Some(info) = extract_user_input_lineage(row) {
                                for s in info.supersedes {
                                    sup_id_set.insert(s);
                                }
                                if let Some(p) = info.parent_uuid {
                                    sup_parent_set.insert(p);
                                }
                            }
                        }
                        clean_boundary_cursor = next_raw_cursor.clone();
                    }
                    Some(idx) => {
                        for row in &oldest_chunk[idx..] {
                            if let Some(info) = extract_user_input_lineage(row) {
                                for s in info.supersedes {
                                    sup_id_set.insert(s);
                                }
                                if let Some(p) = info.parent_uuid {
                                    sup_parent_set.insert(p);
                                }
                            }
                        }
                        clean_boundary_cursor = cursor_meta
                            .as_ref()
                            .and_then(|m| encode_row_cursor(m, &oldest_chunk[idx]));
                        retained_fragment = Some(oldest_chunk[..idx].to_vec());
                    }
                    None => {
                        for row in &oldest_chunk {
                            if let Some(info) = extract_user_input_lineage(row) {
                                for s in info.supersedes {
                                    sup_id_set.insert(s);
                                }
                                if let Some(p) = info.parent_uuid {
                                    sup_parent_set.insert(p);
                                }
                            }
                        }
                        clean_boundary_cursor = next_raw_cursor.clone();
                    }
                }

                carried_sup_ids = sup_id_set.into_iter().take(MAX_CARRIED_SUPERSEDED).collect();
                carried_sup_parents = sup_parent_set
                    .into_iter()
                    .take(MAX_CARRIED_SUPERSEDED)
                    .collect();
                chunks_newest_to_oldest.clear();
                if let Some(frag) = retained_fragment {
                    chunks_newest_to_oldest.push(frag);
                }
                if let Some(bc) = clean_boundary_cursor {
                    resume_cursor = Some(PactPageCursor {
                        c: Some(bc),
                        gw: Some(resolved_gateway.clone()),
                        seam_step: None,
                        seam_turn_ids: combined_seam
                            .seen_turn_ids
                            .iter()
                            .take(MAX_CARRIED_SEAM_ITEMS)
                            .cloned()
                            .collect(),
                        seam_cids: combined_seam
                            .seen_cids
                            .iter()
                            .take(MAX_CARRIED_SEAM_ITEMS)
                            .cloned()
                            .collect(),
                        seam_step_ids: combined_seam
                            .seen_step_ids
                            .iter()
                            .take(MAX_CARRIED_SEAM_ITEMS)
                            .cloned()
                            .collect(),
                        seam_step_nums: combined_seam
                            .seen_step_nums
                            .iter()
                            .take(MAX_CARRIED_SEAM_ITEMS)
                            .cloned()
                            .collect(),
                        sup_ids: carried_sup_ids.clone(),
                        sup_parents: carried_sup_parents.clone(),
                        continued_turn_ids: incoming_continued_turn_ids.iter().cloned().collect(),
                        continued_turn_floors: incoming_continued_floors
                            .iter()
                            .map(|(k, &v)| (k.clone(), v))
                            .collect(),
                        continued_legacy_turn_id: incoming_continued_legacy_turn_id.clone(),
                        multi_origins: Vec::new(),
                    });
                }
            }
        }
    }

    // Concatenate fetched chunks into strictly chronological (oldest -> newest) order.
    let mut chronological: Vec<Value> = Vec::new();
    for chunk in chunks_newest_to_oldest.into_iter().rev() {
        chronological.extend(chunk);
    }

    if chronological.is_empty() {
        let next_cursor = if file_has_before {
            next_raw_cursor.map(|c| PactPageCursor {
                c: Some(c),
                gw: Some(resolved_gateway.clone()),
                seam_step: None,
                seam_turn_ids: combined_seam
                    .seen_turn_ids
                    .iter()
                    .take(MAX_CARRIED_SEAM_ITEMS)
                    .cloned()
                    .collect(),
                seam_cids: combined_seam
                    .seen_cids
                    .iter()
                    .take(MAX_CARRIED_SEAM_ITEMS)
                    .cloned()
                    .collect(),
                seam_step_ids: combined_seam
                    .seen_step_ids
                    .iter()
                    .take(MAX_CARRIED_SEAM_ITEMS)
                    .cloned()
                    .collect(),
                seam_step_nums: combined_seam
                    .seen_step_nums
                    .iter()
                    .take(MAX_CARRIED_SEAM_ITEMS)
                    .cloned()
                    .collect(),
                sup_ids: carried_sup_ids,
                sup_parents: carried_sup_parents,
                continued_turn_ids: incoming_continued_turn_ids.iter().cloned().collect(),
                continued_turn_floors: incoming_continued_floors
                    .iter()
                    .map(|(k, &v)| (k.clone(), v))
                    .collect(),
                continued_legacy_turn_id: incoming_continued_legacy_turn_id.clone(),
                multi_origins: Vec::new(),
            })
        } else {
            None
        };
        return Ok(PactHistoryPageResult {
            turns: Vec::new(),
            turn_items: Vec::new(),
            finished_main_steps: Vec::new(),
            unfinished_main_steps: Vec::new(),
            has_more: next_cursor.is_some(),
            next_cursor,
            resume_cursor,
        });
    }

    let (kept_indices, _, _) = prune_superseded_pact_rows(
        &chronological,
        &carried_sup_ids,
        &carried_sup_parents,
        newest_successor.as_ref(),
    );
    let kept_indices = filter_indices_below_continued_floors(
        &chronological,
        &kept_indices,
        &incoming_continued_floors,
    );

    let has_newer_turns = cursor.is_some()
        || newest_successor.is_some()
        || !combined_seam.seen_turn_ids.is_empty()
        || !combined_seam.seen_cids.is_empty()
        || !combined_seam.seen_step_ids.is_empty()
        || !combined_seam.seen_step_nums.is_empty();
    let grouped_chronological = group_pact_rows_into_turns(
        &chronological,
        &kept_indices,
        cursor_meta.as_ref(),
        agent_id,
        &resolved_gateway,
        has_newer_turns,
    );
    // Filter out turns already covered by positive identity / openTurn above the seam.
    // Drop a leading incomplete fragment ONLY when we already have > limit_turns complete turns
    // after it; otherwise keep it and mark `continuesBefore: true` so long turns return their
    // newest slice immediately and load earlier slices via `nextBefore`.
    let mut grouped_complete = grouped_chronological;
    if file_has_before && grouped_complete.len() > limit_turns {
        let leading_incomplete = grouped_complete.first().is_some_and(|t| {
            if t.canonical_turn_id.is_some() {
                t.first_piece_seq.is_some_and(|s| s > 1)
            } else {
                !is_user_input_row(&t.first_row)
            }
        });
        if leading_incomplete {
            grouped_complete.remove(0);
        }
    }
    let mut deduped_chronological: Vec<BuiltPactTurn> = grouped_complete
        .into_iter()
        .filter(|t| !turn_overlaps_seam(t, &combined_seam))
        .collect();

    let last_idx = deduped_chronological.len().saturating_sub(1);
    for (idx, turn) in deduped_chronological.iter_mut().enumerate() {
        if idx == last_idx && turn.canonical_turn_id.is_none() {
            if let Some(ref legacy_tid) = incoming_continued_legacy_turn_id {
                if let Some(obj) = turn.turn_json.as_object_mut() {
                    obj.insert("turnId".to_string(), json!(legacy_tid));
                }
            }
        }
        // Check EVERY stamped turn (not just `idx == 0`), because a short nested helper turn B
        // finishing before giant foreground turn A sorts at `idx == 0` while A sits at `idx == 1`
        // with `first_piece_seq > 1`.
        let is_missing_start = if turn.canonical_turn_id.is_some() {
            (file_has_before || allow_cross_origin_continuation)
                && turn.first_piece_seq.is_some_and(|s| s > 1)
        } else {
            file_has_before && idx == 0 && !is_user_input_row(&turn.first_row)
        };
        let turn_id_str = turn
            .canonical_turn_id
            .as_deref()
            .or_else(|| turn.turn_json.get("turnId").and_then(Value::as_str));
        let continues_after = turn_id_str
            .is_some_and(|tid| incoming_continued_turn_ids.contains(tid))
            || (idx == last_idx
                && turn.canonical_turn_id.is_none()
                && incoming_continued_legacy_turn_id.is_some());
        if is_missing_start {
            turn.continues_before = true;
            turn.complete = false;
            if let Some(obj) = turn.turn_json.as_object_mut() {
                obj.insert("continuesBefore".to_string(), json!(true));
                obj.insert("complete".to_string(), json!(false));
                obj.remove("missingPieces");
            }
        }
        if continues_after {
            if let Some(obj) = turn.turn_json.as_object_mut() {
                obj.insert("continuesAfter".to_string(), json!(true));
                obj.remove("missingPieces");
            }
        }
    }

    // Reverse to newest-first and take at most `limit_turns`.
    let total_available = deduped_chronological.len();
    let take_count = total_available.min(limit_turns);
    let skipped_older_in_buffer = total_available.saturating_sub(take_count);

    let selected_newest_first: Vec<&BuiltPactTurn> = deduped_chronological
        .iter()
        .rev()
        .take(take_count)
        .collect();

    let has_more = skipped_older_in_buffer > 0 || file_has_before;

    let carried_seam_turn_ids: Vec<String> = combined_seam
        .seen_turn_ids
        .iter()
        .take(MAX_CARRIED_SEAM_ITEMS)
        .cloned()
        .collect();
    let carried_seam_cids: Vec<String> = combined_seam
        .seen_cids
        .iter()
        .take(MAX_CARRIED_SEAM_ITEMS)
        .cloned()
        .collect();
    let carried_seam_step_ids: Vec<(String, String)> = combined_seam
        .seen_step_ids
        .iter()
        .take(MAX_CARRIED_SEAM_ITEMS)
        .cloned()
        .collect();
    let carried_seam_step_nums: Vec<(String, u64)> = combined_seam
        .seen_step_nums
        .iter()
        .take(MAX_CARRIED_SEAM_ITEMS)
        .cloned()
        .collect();

    // Helper to build an exact `PactPageCursor` anchored right before `cutoff_turn` (or right
    // after `prev_unemitted` when a nested helper turn sits inside an emitted foreground turn).
    let build_cursor_before = |cutoff_turn: Option<&BuiltPactTurn>,
                               prev_unemitted: Option<&BuiltPactTurn>,
                               emitted_prefix: &[&BuiltPactTurn]|
     -> Option<PactPageCursor> {
        let anchor_row: Option<&Value> = prev_unemitted
            .and_then(|older| chronological.get(older.last_raw_idx + 1))
            .or_else(|| {
                emitted_prefix
                    .iter()
                    .map(|t| &t.first_row)
                    .min_by_key(|r| row_rev_ord(r))
            })
            .or_else(|| cutoff_turn.map(|oldest| &oldest.first_row));
        let cutoff_key = anchor_row.map(row_rev_ord);
        let mut next_sup_id_set: HashSet<String> = carried_sup_ids.iter().cloned().collect();
        let mut next_sup_parent_set: HashSet<String> =
            carried_sup_parents.iter().cloned().collect();
        if let Some(next_row) = newest_successor.as_ref() {
            if let Some(info) = extract_user_input_lineage(next_row) {
                for s in info.supersedes {
                    next_sup_id_set.insert(s);
                }
                if let Some(p) = info.parent_uuid {
                    next_sup_parent_set.insert(p);
                }
            }
        }
        for row in &chronological {
            if let Some(cutoff) = cutoff_key {
                if row_rev_ord(row) < cutoff {
                    continue;
                }
            }
            if let Some(info) = extract_user_input_lineage(row) {
                for s in info.supersedes {
                    next_sup_id_set.insert(s);
                }
                if let Some(p) = info.parent_uuid {
                    next_sup_parent_set.insert(p);
                }
            }
        }
        let next_sup_ids: Vec<String> = next_sup_id_set
            .into_iter()
            .take(MAX_CARRIED_SUPERSEDED)
            .collect();
        let next_sup_parents: Vec<String> = next_sup_parent_set
            .into_iter()
            .take(MAX_CARRIED_SUPERSEDED)
            .collect();

        let anchor_cursor = anchor_row
            .and_then(|row| {
                cursor_meta
                    .as_ref()
                    .and_then(|m| encode_row_cursor(m, row))
            })
            .or_else(|| {
                let idx = chronological.iter().position(is_user_input_row)?;
                if idx > 0 {
                    cursor_meta
                        .as_ref()
                        .and_then(|m| encode_row_cursor(m, &chronological[idx]))
                } else {
                    None
                }
            })
            .or_else(|| next_raw_cursor.clone());

        let mut next_seam_turn_ids = carried_seam_turn_ids.clone();
        let mut next_seam_turn_set: HashSet<String> =
            next_seam_turn_ids.iter().cloned().collect();
        let mut next_continued_turn_ids: Vec<String> =
            incoming_continued_turn_ids.iter().cloned().collect();
        let mut next_continued_floors: HashMap<String, u64> = incoming_continued_floors.clone();
        let mut next_continued_legacy_turn_id: Option<String> = None;
        for t in emitted_prefix {
            if t.continues_before {
                if let Some(ref tid) = t.canonical_turn_id {
                    if !next_continued_turn_ids.iter().any(|existing| existing == tid) {
                        next_continued_turn_ids.push(tid.clone());
                    }
                    if let Some(first_seq) = t.first_piece_seq {
                        next_continued_floors
                            .entry(tid.clone())
                            .and_modify(|f| *f = (*f).min(first_seq))
                            .or_insert(first_seq);
                    }
                } else if let Some(tid) = t.turn_json.get("turnId").and_then(Value::as_str) {
                    next_continued_legacy_turn_id = Some(tid.to_string());
                }
            } else if let Some(ref tid) = t.canonical_turn_id {
                next_continued_turn_ids.retain(|existing| existing != tid);
                next_continued_floors.remove(tid);
                push_bounded_recent(
                    &mut next_seam_turn_ids,
                    &mut next_seam_turn_set,
                    tid.clone(),
                    MAX_CARRIED_SEAM_ITEMS,
                );
            }
        }
        next_continued_turn_ids.sort();
        let mut next_continued_floors_vec: Vec<(String, u64)> =
            next_continued_floors.into_iter().collect();
        next_continued_floors_vec.sort_by(|a, b| a.0.cmp(&b.0));

        anchor_cursor.map(|c| PactPageCursor {
            c: Some(c),
            gw: Some(resolved_gateway.clone()),
            seam_step: None,
            seam_turn_ids: next_seam_turn_ids,
            seam_cids: carried_seam_cids.clone(),
            seam_step_ids: carried_seam_step_ids.clone(),
            seam_step_nums: carried_seam_step_nums.clone(),
            sup_ids: next_sup_ids,
            sup_parents: next_sup_parents,
            continued_turn_ids: next_continued_turn_ids,
            continued_turn_floors: next_continued_floors_vec,
            continued_legacy_turn_id: next_continued_legacy_turn_id,
            multi_origins: Vec::new(),
        })
    };

    let mut finished_main_steps = Vec::new();
    let mut unfinished_main_steps = Vec::new();
    let mut turns_out = Vec::with_capacity(selected_newest_first.len());
    let mut turn_items = Vec::with_capacity(selected_newest_first.len());
    for (idx, t) in selected_newest_first.iter().enumerate() {
        finished_main_steps.extend_from_slice(&t.finished_main_steps);
        unfinished_main_steps.extend_from_slice(&t.unfinished_main_steps);
        turns_out.push(t.turn_json.clone());
        let item_has_older = (idx + 1 < selected_newest_first.len()) || has_more;
        let chrono_idx = total_available - 1 - idx;
        let prev_unemitted = chrono_idx
            .checked_sub(1)
            .and_then(|i| deduped_chronological.get(i));
        let item_before_cursor = if item_has_older {
            build_cursor_before(Some(t), prev_unemitted, &selected_newest_first[..=idx])
        } else {
            None
        };
        let started_at = t
            .turn_json
            .get("startedAt")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let last_step = t.turn_json.get("lastStep").and_then(Value::as_u64);
        turn_items.push(PactTurnItem {
            turn_json: t.turn_json.clone(),
            canonical_turn_id: t.canonical_turn_id.clone(),
            complete: t.complete,
            first_piece_seq: t.first_piece_seq,
            max_piece_seq: t.max_piece_seq,
            started_at,
            last_step,
            finished_main_steps: t.finished_main_steps.clone(),
            unfinished_main_steps: t.unfinished_main_steps.clone(),
            client_message_ids: t.client_message_ids.clone(),
            step_id_keys: t.step_id_keys.clone(),
            step_num_keys: t.step_num_keys.clone(),
            before_cursor: item_before_cursor,
            has_older: item_has_older,
            continues_before: t.continues_before,
        });
    }

    let next_cursor = if has_more {
        let prev_unemitted = skipped_older_in_buffer
            .checked_sub(1)
            .and_then(|i| deduped_chronological.get(i));
        build_cursor_before(
            selected_newest_first.last().copied(),
            prev_unemitted,
            &selected_newest_first,
        )
    } else {
        None
    };

    Ok(PactHistoryPageResult {
        turns: turns_out,
        turn_items,
        finished_main_steps,
        unfinished_main_steps,
        has_more,
        next_cursor,
        resume_cursor,
    })
}

/// Fetch a single full (un-truncated) saved PACT block in O(1) time by its `pact:<b64url>` blockId.
pub(crate) async fn fetch_pact_history_block(
    cfg: &PactReaderConfig,
    session_id: &str,
    authorized_agent_id: Option<&str>,
    block_id: &str,
) -> Result<Value, RpcError> {
    let ptr = decode_pact_block_id(block_id).ok_or_else(|| RpcError {
        code: codes::INVALID_PARAMS,
        message: "invalid PACT blockId format".to_string(),
        data: None,
    })?;
    if let Some(expected_aid) = authorized_agent_id {
        if expected_aid != ptr.aid {
            return Err(RpcError {
                code: codes::FORBIDDEN,
                message: "PACT blockId does not belong to target session agent".to_string(),
                data: None,
            });
        }
    }

    let gw = ptr.gw.as_deref().unwrap_or(&cfg.gateway_origin);
    let page = query_hook_service_page(
        cfg,
        gw,
        &ptr.aid,
        session_id,
        ptr.a.as_deref(),
        &ptr.d,
        ptr.l,
    )
    .await?;

    if page.records.is_empty() {
        return Err(RpcError {
            code: codes::NOT_FOUND,
            message: format!("PACT history block not found: {block_id}"),
            data: None,
        });
    }

    reconstruct_pact_block(&page.records, &ptr, block_id)
}

fn reconstruct_pact_block(
    records: &[Value],
    ptr: &PactBlockPointer,
    block_id: &str,
) -> Result<Value, RpcError> {
    // Reconstruct the exact block (handling merged streaming text/thinking deltas and tool updates).
    let mut merged: Option<Map<String, Value>> = None;
    let mut matched_kind: Option<String> = None;

    for row in records {
        let rec_id = row_record_id(row);
        let Some(doc) = extract_hook_document(row) else {
            continue;
        };
        let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
        let Some(data) = doc.get("data").and_then(Value::as_object) else {
            continue;
        };
        let ts = row_timestamp_ms(row, data);

        if merged.is_none() {
            if rec_id != ptr.r {
                continue;
            }
            let Some(raw_block) = raw_block_from_hook_doc(kind, data, ts) else {
                continue;
            };
            merged = Some(raw_block);
            matched_kind = Some(kind.to_string());
            continue;
        }

        let Some(ref mut cur) = merged else { break };
        match matched_kind.as_deref() {
            Some("tool_call") if kind == "tool_call" => {
                let row_cid = non_empty_str(data.get("id"))
                    .or_else(|| non_empty_str(data.get("callId")))
                    .or_else(|| non_empty_str(data.get("toolCallId")));
                if ptr.cid.is_some() && row_cid == ptr.cid {
                    if let Some(upd) = raw_block_from_hook_doc(kind, data, ts) {
                        for (k, v) in upd {
                            if !v.is_null() {
                                cur.insert(k, v);
                            }
                        }
                    }
                }
            }
            Some("compaction") if kind == "compaction" => {
                if cur.get("operationId") == data.get("operationId")
                    && cur.get("source") == data.get("source")
                {
                    if let Some(upd) = raw_block_from_hook_doc(kind, data, ts) {
                        merge_compaction_block(cur, upd);
                    }
                }
            }
            Some(k) if matches!(k, "text" | "thinking") => {
                let (row_step, _, row_helper) = extract_step_meta(data);
                let cur_step = cur.get("stepNumber").and_then(Value::as_u64);
                let cur_helper = non_empty_str(cur.get("helperId"));
                if kind == k && row_step == cur_step && row_helper == cur_helper {
                    let next_seq = data
                        .get("pieceSeq")
                        .or_else(|| data.get("piece_seq"))
                        .and_then(Value::as_u64);
                    if let Some(seq) = next_seq {
                        let mut seqs: Vec<u64> = cur
                            .get("pieceSeqs")
                            .and_then(Value::as_array)
                            .map(|arr| arr.iter().filter_map(Value::as_u64).collect())
                            .unwrap_or_else(|| {
                                cur.get("pieceSeq")
                                    .and_then(Value::as_u64)
                                    .into_iter()
                                    .collect()
                            });
                        if seqs.contains(&seq) {
                            continue;
                        }
                        seqs.push(seq);
                        cur.insert("pieceSeqs".into(), json!(seqs));
                    }
                    if let Some(extra) = data.get("text").and_then(Value::as_str) {
                        let existing = cur
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        cur.insert("text".into(), Value::String(format!("{existing}{extra}")));
                    }
                } else {
                    break;
                }
            }
            _ => {}
        }
    }

    let raw_block = merged.ok_or_else(|| RpcError {
        code: codes::NOT_FOUND,
        message: format!("PACT history block record not found: {block_id}"),
        data: None,
    })?;

    let full_block = normalize_history_block(
        Value::Object(raw_block),
        block_id,
        ptr.finalized,
        false,
    );
    Ok(full_block)
}

#[derive(Debug, Clone, Default)]
pub(crate) struct TurnSavedQuery {
    pub helper_id: Option<String>,
    pub turn_id: Option<String>,
    pub step: Option<u64>,
    pub step_id: Option<String>,
    pub client_message_id: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct TurnSavedResult {
    pub status: &'static str,
    pub saved: bool,
    pub source: &'static str,
    pub reason: &'static str,
    pub turn_id: Option<String>,
    pub expected_pieces: Option<u64>,
    pub recorded_pieces: Option<u64>,
    pub missing_pieces: Vec<u64>,
    pub step: Option<u64>,
    pub contiguous_finished_step: Option<u64>,
    pub finalized_at: Option<i64>,
}

#[allow(dead_code)]
struct ScannedPactTurn {
    derived_turn_id: String,
    turn_ids: HashSet<String>,
    step_ids: HashSet<String>,
    client_message_ids: HashSet<String>,
    steps: HashSet<u64>,
    max_step: Option<u64>,
    finalized: bool,
    finalized_at: Option<i64>,
}

fn clean_opt_token(v: Option<&str>) -> Option<String> {
    v.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn row_helper_id(data: &Map<String, Value>) -> Option<String> {
    non_empty_str(data.get("helperId").or_else(|| data.get("helper_id")))
}

fn scan_stream_turns_from_rows(
    chronological_rows: &[Value],
    target_helper_id: Option<&str>,
) -> Vec<ScannedPactTurn> {
    let mut filtered_indices: Vec<usize> = Vec::new();
    for (idx, row) in chronological_rows.iter().enumerate() {
        let Some(doc) = extract_hook_document(row) else {
            continue;
        };
        let Some(data) = doc.get("data").and_then(Value::as_object) else {
            continue;
        };
        if data.get("pieceSeq").is_none()
            && data
                .get("trafficKind")
                .and_then(Value::as_str)
                .is_some_and(|tk| matches!(tk, "title" | "summary" | "helper"))
        {
            continue;
        }
        let rh = row_helper_id(data);
        if rh.as_deref() != target_helper_id {
            continue;
        }
        filtered_indices.push(idx);
    }
    if filtered_indices.is_empty() {
        return Vec::new();
    }

    // Partition stream rows into turn slices: a new turn starts at each `user_input`
    // (when the current slice is non-empty) and closes right after an explicit `turn_end`
    // or `request_stopped_by_hook` marker so finalization never bleeds into a later partial turn.
    let mut slices: Vec<Vec<usize>> = Vec::new();
    let mut current: Vec<usize> = Vec::new();
    for idx in filtered_indices {
        let row = &chronological_rows[idx];
        let Some(doc) = extract_hook_document(row) else {
            continue;
        };
        let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
        let data = doc.get("data").and_then(Value::as_object);
        let is_end = kind == "turn_end"
            || (kind == "delivery_status"
                && data
                    .and_then(|d| d.get("status"))
                    .and_then(Value::as_str)
                    == Some("request_stopped_by_hook"));
        if kind == "user_input" && !current.is_empty() {
            slices.push(std::mem::take(&mut current));
        }
        current.push(idx);
        if is_end {
            slices.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        slices.push(current);
    }

    let mut turns = Vec::with_capacity(slices.len());
    for slice in slices {
        let first_row = &chronological_rows[slice[0]];
        let (first_rev, first_ord) = row_rev_ord(first_row);
        let derived_turn_id = format!("pact_turn_{first_rev}_{first_ord}");
        let mut turn_ids = HashSet::new();
        turn_ids.insert(derived_turn_id.clone());
        let mut step_ids = HashSet::new();
        let mut client_message_ids = HashSet::new();
        let mut steps = HashSet::new();
        let mut max_step: Option<u64> = None;
        let mut finalized = false;
        let mut finalized_at: Option<i64> = None;

        for idx in slice {
            let row = &chronological_rows[idx];
            let Some(doc) = extract_hook_document(row) else {
                continue;
            };
            let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
            let Some(data) = doc.get("data").and_then(Value::as_object) else {
                continue;
            };
            if let Some(tid) = non_empty_str(data.get("turnId").or_else(|| data.get("turn_id"))) {
                turn_ids.insert(tid);
            }
            if let Some(sid) = non_empty_str(data.get("stepId").or_else(|| data.get("step_id"))) {
                step_ids.insert(sid);
            }
            if let Some(cid) = non_empty_str(
                data.get("clientMessageId")
                    .or_else(|| data.get("client_message_id")),
            ) {
                client_message_ids.insert(cid);
            }
            if let Some(step_num) = data
                .get("stepNumber")
                .or_else(|| data.get("step_number"))
                .and_then(Value::as_u64)
            {
                steps.insert(step_num);
                max_step = Some(max_step.map_or(step_num, |m| m.max(step_num)));
            }
            let ts = row_timestamp_ms(row, data);
            if kind == "turn_end"
                || (kind == "delivery_status"
                    && data.get("status").and_then(Value::as_str)
                        == Some("request_stopped_by_hook"))
            {
                finalized = true;
                if ts > 0 {
                    finalized_at = Some(ts);
                }
            }
        }
        turns.push(ScannedPactTurn {
            derived_turn_id,
            turn_ids,
            step_ids,
            client_message_ids,
            steps,
            max_step,
            finalized,
            finalized_at,
        });
    }
    turns
}

fn compute_contiguous_finished_step(turns: &[ScannedPactTurn]) -> Option<u64> {
    let min_unfinished = turns
        .iter()
        .filter(|t| !t.finalized)
        .flat_map(|t| t.steps.iter().copied())
        .min();
    turns
        .iter()
        .filter(|t| t.finalized)
        .flat_map(|t| t.steps.iter().copied())
        .filter(|&s| min_unfinished.is_none_or(|u| s < u))
        .max()
}

const MAX_REPORTED_MISSING_PIECES: usize = 128;

fn canonical_piece_fingerprint(kind: &str, data: &Map<String, Value>) -> String {
    // Compare canonicalized `(kind, data)` so identical retries count once while conflicting
    // payloads at the same `pieceSeq` are detected as incomplete.
    let mut keys: Vec<&String> = data.keys().collect();
    keys.sort();
    let mut normalized = Map::new();
    for k in keys {
        if let Some(v) = data.get(k) {
            normalized.insert(k.clone(), v.clone());
        }
    }
    serde_json::to_string(&json!({ "k": kind, "d": normalized })).unwrap_or_default()
}

struct SingleRecordingTurnAudit {
    matched_any: bool,
    saw_legacy_without_turn_id: bool,
    recorded_by_seq: HashMap<u64, String>,
    conflicting_seq: bool,
    expected_pieces: Option<u64>,
    has_valid_turn_end: bool,
    marked_incomplete: bool,
    max_step: Option<u64>,
    finalized_at: Option<i64>,
}

fn audit_turn_in_single_recording(
    rows: &[Value],
    target_turn_id: &str,
    target_helper_id: Option<&str>,
) -> SingleRecordingTurnAudit {
    let mut audit = SingleRecordingTurnAudit {
        matched_any: false,
        saw_legacy_without_turn_id: false,
        recorded_by_seq: HashMap::new(),
        conflicting_seq: false,
        expected_pieces: None,
        has_valid_turn_end: false,
        marked_incomplete: false,
        max_step: None,
        finalized_at: None,
    };

    for row in rows {
        let Some(doc) = extract_hook_document(row) else {
            continue;
        };
        let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
        let Some(data) = doc.get("data").and_then(Value::as_object) else {
            continue;
        };
        if data.get("pieceSeq").is_none()
            && data
                .get("trafficKind")
                .and_then(Value::as_str)
                .is_some_and(|tk| matches!(tk, "title" | "summary" | "helper"))
        {
            continue;
        }
        let rh = row_helper_id(data);
        if rh.as_deref() != target_helper_id {
            continue;
        }
        let row_tid = non_empty_str(data.get("turnId").or_else(|| data.get("turn_id")));
        let Some(tid) = row_tid else {
            if matches!(
                kind,
                "user_input" | "text" | "thinking" | "tool_call" | "plan" | "turn_end"
            ) {
                audit.saw_legacy_without_turn_id = true;
            }
            continue;
        };
        if tid != target_turn_id {
            continue;
        }

        audit.matched_any = true;
        if let Some(step_num) = data
            .get("stepNumber")
            .or_else(|| data.get("step_number"))
            .and_then(Value::as_u64)
        {
            audit.max_step = Some(audit.max_step.map_or(step_num, |m| m.max(step_num)));
        }

        if data.get("incomplete").and_then(Value::as_bool) == Some(true)
            || doc.get("incomplete").and_then(Value::as_bool) == Some(true)
            || data.get("incompleteContinuation").and_then(Value::as_bool) == Some(true)
            || data.get("dropped").and_then(Value::as_bool) == Some(true)
            || doc.get("dropped").and_then(Value::as_bool) == Some(true)
            || data
                .get("droppedCount")
                .or_else(|| data.get("dropped_count"))
                .and_then(Value::as_u64)
                .is_some_and(|n| n > 0)
            || data.get("status").and_then(Value::as_str) == Some("incomplete")
        {
            audit.marked_incomplete = true;
        }

        if data.get("lateAfterEnd").and_then(Value::as_bool) == Some(true)
            || data.get("scopedAfterEnd").and_then(Value::as_bool) == Some(true)
        {
            continue;
        }

        let piece_seq = data
            .get("pieceSeq")
            .or_else(|| data.get("piece_seq"))
            .and_then(Value::as_u64)
            .filter(|&s| s >= 1);

        if let Some(seq) = piece_seq {
            let fp = canonical_piece_fingerprint(kind, data);
            if let Some(existing) = audit.recorded_by_seq.get(&seq) {
                if existing != &fp {
                    audit.conflicting_seq = true;
                }
            } else {
                audit.recorded_by_seq.insert(seq, fp);
            }
        }

        if kind == "turn_end" {
            let piece_count = data
                .get("pieceCount")
                .or_else(|| data.get("piece_count"))
                .and_then(Value::as_u64)
                .filter(|&n| n >= 1);
            if let (Some(seq), Some(n)) = (piece_seq, piece_count) {
                if seq == n {
                    if let Some(prev_n) = audit.expected_pieces {
                        if prev_n != n {
                            audit.conflicting_seq = true;
                        }
                    } else {
                        audit.expected_pieces = Some(n);
                    }
                    audit.has_valid_turn_end = true;
                    let ts = row_timestamp_ms(row, data);
                    if ts > 0 {
                        audit.finalized_at = Some(ts);
                    }
                } else {
                    audit.marked_incomplete = true;
                }
            } else {
                audit.marked_incomplete = true;
            }
        }
    }

    audit
}

fn evaluate_single_recording_audit(
    audit: &SingleRecordingTurnAudit,
    target_turn_id: &str,
    contiguous_finished_step: Option<u64>,
) -> Option<TurnSavedResult> {
    if !audit.matched_any {
        return None;
    }
    let recorded_count = audit.recorded_by_seq.len() as u64;
    let Some(expected) = audit.expected_pieces else {
        return Some(TurnSavedResult {
            status: "incomplete",
            saved: false,
            source: "pact",
            reason: if audit.marked_incomplete {
                "incomplete_turn"
            } else {
                "turn_not_finalized"
            },
            turn_id: Some(target_turn_id.to_string()),
            expected_pieces: None,
            recorded_pieces: Some(recorded_count),
            missing_pieces: Vec::new(),
            step: audit.max_step,
            contiguous_finished_step,
            finalized_at: None,
        });
    };

    let mut missing = Vec::new();
    let mut missing_total = 0u64;
    for k in 1..=expected {
        if !audit.recorded_by_seq.contains_key(&k) {
            missing_total = missing_total.saturating_add(1);
            if missing.len() < MAX_REPORTED_MISSING_PIECES {
                missing.push(k);
            }
        }
    }
    let has_out_of_range = audit.recorded_by_seq.keys().any(|&s| s == 0 || s > expected);
    if audit.has_valid_turn_end
        && !audit.marked_incomplete
        && !audit.conflicting_seq
        && missing_total == 0
        && !has_out_of_range
    {
        return Some(TurnSavedResult {
            status: "saved",
            saved: true,
            source: "pact",
            reason: "complete_1_to_n",
            turn_id: Some(target_turn_id.to_string()),
            expected_pieces: Some(expected),
            recorded_pieces: Some(recorded_count),
            missing_pieces: Vec::new(),
            step: audit.max_step,
            contiguous_finished_step,
            finalized_at: audit.finalized_at,
        });
    }

    let reason = if audit.conflicting_seq {
        "conflicting_piece_seq"
    } else if audit.marked_incomplete || has_out_of_range {
        "incomplete_turn"
    } else if !audit.has_valid_turn_end {
        "turn_not_finalized"
    } else {
        "missing_pieces"
    };

    Some(TurnSavedResult {
        status: "incomplete",
        saved: false,
        source: "pact",
        reason,
        turn_id: Some(target_turn_id.to_string()),
        expected_pieces: Some(expected),
        recorded_pieces: Some(recorded_count),
        missing_pieces: missing,
        step: audit.max_step,
        contiguous_finished_step,
        finalized_at: None,
    })
}

/// Durably answer `"is turn X of session Y saved?"` strictly by exact `turnId` from a single
/// `.pact` recording on disk via `nexus-pact-recorder --read-only`.
///
/// - Never matches by step, slot, or `clientMessageId`.
/// - Never unions holes across separate recording files/origins.
/// - Scans without an arbitrary 6-page cap so older missed receipts are always found.
/// - Returns `status: "saved", saved: true` ONLY when a single recording holds a committed
///   `turn_end` with `pieceSeq == pieceCount == n` (`n >= 1`), zero conflicts, no `incomplete` /
///   `incompleteContinuation` / `dropped` flags, and every distinct `pieceSeq` in `1..=n`.
/// - Returns `status: "unknown", saved: false, reason: "legacy_no_turn_id"` for legacy recordings
///   without `turnId` — NEVER `saved: true`.
pub(crate) async fn check_pact_turn_saved(
    nexus_home: &Path,
    agent_id: &str,
    session_id: &str,
    query: &TurnSavedQuery,
) -> Result<TurnSavedResult, RpcError> {
    check_pact_turn_saved_with_active(nexus_home, None, None, agent_id, session_id, query).await
}

pub(crate) async fn check_pact_turn_saved_with_active(
    nexus_home: &Path,
    active_binding: Option<(Option<PathBuf>, crate::daemon::pact_recorder::ReadGrantIssuer)>,
    active_hooks_root: Option<PathBuf>,
    agent_id: &str,
    session_id: &str,
    query: &TurnSavedQuery,
) -> Result<TurnSavedResult, RpcError> {
    let Some(cfg) = resolve_pact_reader_config_with_active(
        nexus_home,
        active_binding,
        active_hooks_root,
    )? else {
        let target_turn_id = clean_opt_token(query.turn_id.as_deref());
        let missing_id = target_turn_id.is_none();
        return Ok(TurnSavedResult {
            status: if missing_id { "unknown" } else { "not_found" },
            saved: false,
            source: "none",
            reason: if missing_id {
                "missing_turn_id"
            } else {
                "no_recording"
            },
            turn_id: target_turn_id,
            expected_pieces: None,
            recorded_pieces: None,
            missing_pieces: Vec::new(),
            step: query.step,
            contiguous_finished_step: None,
            finalized_at: None,
        });
    };
    Ok(check_pact_turn_saved_with_cfg(&cfg, agent_id, session_id, query).await)
}

async fn check_pact_turn_saved_with_cfg(
    cfg: &PactReaderConfig,
    agent_id: &str,
    session_id: &str,
    query: &TurnSavedQuery,
) -> TurnSavedResult {
    let helper_id = clean_opt_token(query.helper_id.as_deref());
    let Some(target_turn_id) = clean_opt_token(query.turn_id.as_deref()) else {
        return TurnSavedResult {
            status: "unknown",
            saved: false,
            source: "none",
            reason: "missing_turn_id",
            turn_id: None,
            expected_pieces: None,
            recorded_pieces: None,
            missing_pieces: Vec::new(),
            step: query.step,
            contiguous_finished_step: None,
            finalized_at: None,
        };
    };

    // Isolate background `session.turn_saved` probes onto a single dedicated reader permit so
    // they can never starve interactive `session.history` readers on `PACT_READER_SEMAPHORE`.
    let _turn_saved_permit =
        match tokio::time::timeout(PACT_READER_TIMEOUT, turn_saved_semaphore().acquire()).await {
            Ok(Ok(permit)) => permit,
            _ => {
                return TurnSavedResult {
                    status: "unknown",
                    saved: false,
                    source: "pact",
                    reason: "reader_busy",
                    turn_id: Some(target_turn_id),
                    expected_pieces: None,
                    recorded_pieces: None,
                    missing_pieces: Vec::new(),
                    step: query.step,
                    contiguous_finished_step: None,
                    finalized_at: None,
                };
            }
        };

    const PAGE_LIMIT: usize = 200;

    let origins = discover_agent_gateway_origins(&cfg.hooks_root, agent_id, &cfg.gateway_origin);
    let mut saw_any_rows = false;
    let mut saw_legacy_without_turn_id = false;
    let mut saw_reader_error = origins.is_err();
    let origins = origins.unwrap_or_default();
    let mut hit_scan_bound = false;
    let mut first_incomplete: Option<TurnSavedResult> = None;

    for origin in origins {
        let mut cursor: Option<String> = None;
        let mut seen_cursors: HashSet<String> = HashSet::new();
        let mut origin_matched_rows: Vec<Value> = Vec::new();
        let mut origin_legacy_without_tid = false;
        let mut seen_target_in_origin = false;
        let mut best_contiguous_step: Option<u64> = None;

        for page_idx in 0..TURN_SAVED_MAX_PAGES {
            let page = match query_hook_service_page_adaptive_on_semaphore(
                cfg,
                &origin,
                agent_id,
                session_id,
                cursor.as_deref(),
                "before",
                PAGE_LIMIT,
                None,
            )
            .await
            {
                Ok(p) => p,
                Err(err) => {
                    if !err.message.contains("recording_missing") {
                        saw_reader_error = true;
                    }
                    break;
                }
            };
            if page.records.is_empty() {
                break;
            }
            saw_any_rows = true;

            if page_idx == 0 {
                let tail_turns = scan_stream_turns_from_rows(&page.records, None);
                best_contiguous_step = compute_contiguous_finished_step(&tail_turns);
            }

            let mut matched_this_page = false;
            for row in &page.records {
                let Some(doc) = extract_hook_document(row) else {
                    continue;
                };
                let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
                let Some(data) = doc.get("data").and_then(Value::as_object) else {
                    continue;
                };
                let rh = row_helper_id(data);
                if rh.as_deref() != helper_id.as_deref() {
                    continue;
                }
                match non_empty_str(data.get("turnId").or_else(|| data.get("turn_id"))) {
                    Some(tid) if tid == target_turn_id => {
                        origin_matched_rows.push(row.clone());
                        matched_this_page = true;
                        seen_target_in_origin = true;
                    }
                    Some(_) => {}
                    None => {
                        if matches!(
                            kind,
                            "user_input"
                                | "text"
                                | "thinking"
                                | "tool_call"
                                | "plan"
                                | "turn_end"
                        ) {
                            origin_legacy_without_tid = true;
                        }
                    }
                }
            }

            // Early exit once we have already found the turn and evaluated it complete,
            // keeping tail checks O(1) page while still scanning across page boundaries when a
            // long turn spans multiple pages.
            if seen_target_in_origin && !matched_this_page {
                let audit = audit_turn_in_single_recording(
                    &origin_matched_rows,
                    &target_turn_id,
                    helper_id.as_deref(),
                );
                if let Some(eval) = evaluate_single_recording_audit(
                    &audit,
                    &target_turn_id,
                    best_contiguous_step,
                ) {
                    if eval.saved {
                        return eval;
                    }
                }
            } else if matched_this_page {
                let audit = audit_turn_in_single_recording(
                    &origin_matched_rows,
                    &target_turn_id,
                    helper_id.as_deref(),
                );
                if let Some(eval) = evaluate_single_recording_audit(
                    &audit,
                    &target_turn_id,
                    best_contiguous_step,
                ) {
                    if eval.saved {
                        return eval;
                    }
                }
            }

            let has_more = page.has_before && page.before.is_some();
            if !has_more {
                break;
            }
            if page_idx + 1 >= TURN_SAVED_MAX_PAGES {
                hit_scan_bound = true;
                break;
            }
            let next_cursor = page.before.unwrap();
            if !seen_cursors.insert(next_cursor.clone()) {
                break;
            }
            cursor = Some(next_cursor);
        }

        if origin_legacy_without_tid {
            saw_legacy_without_turn_id = true;
        }
        if !origin_matched_rows.is_empty() {
            let audit = audit_turn_in_single_recording(
                &origin_matched_rows,
                &target_turn_id,
                helper_id.as_deref(),
            );
            if let Some(eval) =
                evaluate_single_recording_audit(&audit, &target_turn_id, best_contiguous_step)
            {
                if eval.saved {
                    return eval;
                }
                if first_incomplete.is_none() {
                    first_incomplete = Some(eval);
                }
            }
        }
    }

    if let Some(incomplete) = first_incomplete {
        return incomplete;
    }

    if saw_reader_error {
        return TurnSavedResult {
            status: "unknown",
            saved: false,
            source: "pact",
            reason: "reader_error",
            turn_id: Some(target_turn_id),
            expected_pieces: None,
            recorded_pieces: None,
            missing_pieces: Vec::new(),
            step: query.step,
            contiguous_finished_step: None,
            finalized_at: None,
        };
    }

    if hit_scan_bound {
        return TurnSavedResult {
            status: "unknown",
            saved: false,
            source: "pact",
            reason: "scan_bound_exceeded",
            turn_id: Some(target_turn_id),
            expected_pieces: None,
            recorded_pieces: None,
            missing_pieces: Vec::new(),
            step: query.step,
            contiguous_finished_step: None,
            finalized_at: None,
        };
    }

    if saw_legacy_without_turn_id {
        return TurnSavedResult {
            status: "unknown",
            saved: false,
            source: "pact",
            reason: "legacy_no_turn_id",
            turn_id: Some(target_turn_id),
            expected_pieces: None,
            recorded_pieces: None,
            missing_pieces: Vec::new(),
            step: query.step,
            contiguous_finished_step: None,
            finalized_at: None,
        };
    }

    TurnSavedResult {
        status: "not_found",
        saved: false,
        source: if saw_any_rows { "pact" } else { "none" },
        reason: if saw_any_rows {
            "not_found"
        } else {
            "no_recording"
        },
        turn_id: Some(target_turn_id),
        expected_pieces: None,
        recorded_pieces: None,
        missing_pieces: Vec::new(),
        step: query.step,
        contiguous_finished_step: None,
        finalized_at: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_hook_row(rev: u64, ord: u64, rec_id: &str, kind: &str, data: Value) -> Value {
        json!({
            "branch_id": "main",
            "revision": rev,
            "ordinal": ord,
            "created_at_ms": 1_700_000_000_000i64 + (rev as i64) * 1000,
            "record": {
                "record_id": rec_id,
                "kind": "nexus.recording.hook.v1",
                "payload": {
                    "event": {
                        "protocol": "nexus.agent-hook/v1",
                        "document": {
                            "kind": kind,
                            "data": data,
                        }
                    }
                }
            }
        })
    }

    #[test]
    fn active_branch_prunes_multi_turn_rewind_and_cross_page_parent_uuid() {
        let rows = vec![
            mk_hook_row(1, 0, "hook_alpha", "user_input", json!({ "text": "turn one", "clientMessageId": "proxy_user:ex_alpha:0" })),
            mk_hook_row(1, 1, "hook_alpha_reply", "text", json!({ "text": "answer one" })),
            mk_hook_row(2, 0, "hook_beta", "user_input", json!({ "text": "turn two old", "clientMessageId": "proxy_user:ex_beta:0", "parentUuid": "proxy_user:ex_alpha:0" })),
            mk_hook_row(2, 1, "hook_beta_reply", "text", json!({ "text": "rewound answer two" })),
            mk_hook_row(3, 0, "hook_gamma", "user_input", json!({ "text": "turn three old", "clientMessageId": "proxy_user:ex_gamma:0", "parentUuid": "proxy_user:ex_beta:0" })),
            mk_hook_row(3, 1, "hook_gamma_reply", "text", json!({ "text": "rewound answer three" })),
            mk_hook_row(
                4,
                0,
                "hook_delta",
                "user_input",
                json!({
                    "text": "turn two replacement",
                    "clientMessageId": "proxy_user:ex_delta:0",
                    "parentUuid": "proxy_user:ex_alpha:0",
                    "supersedesClientMessageId": "proxy_user:ex_beta:0",
                    "supersedesClientMessageIds": ["proxy_user:ex_beta:0", "proxy_user:ex_gamma:0"],
                }),
            ),
            mk_hook_row(4, 1, "hook_delta_reply", "text", json!({ "text": "replacement answer" })),
        ];
        let (kept_idx, sup_ids, sup_parents) = prune_superseded_pact_rows(&rows, &[], &[], None);
        let texts: Vec<&str> = kept_idx
            .iter()
            .filter_map(|&i| extract_hook_document(&rows[i])?.get("data")?.get("text")?.as_str())
            .collect();
        assert_eq!(
            texts,
            vec!["turn one", "answer one", "turn two replacement", "replacement answer"]
        );
        assert!(sup_ids.contains(&"proxy_user:ex_beta:0".to_string()));
        assert!(sup_ids.contains(&"proxy_user:ex_gamma:0".to_string()));
        assert!(sup_parents.contains(&"proxy_user:ex_alpha:0".to_string()));

        // Cross-page carry-over: older page carrying an obsolete sibling sharing parentUuid is pruned
        // along with its assistant reply.
        let older_page = vec![
            mk_hook_row(
                1,
                1,
                "hook_stale",
                "user_input",
                json!({ "text": "stale sibling", "clientMessageId": "proxy_user:ex_old:0", "parentUuid": "proxy_user:ex_alpha:0" }),
            ),
            mk_hook_row(1, 2, "hook_stale_reply", "text", json!({ "text": "stale reply" })),
        ];
        let (older_kept, _, _) =
            prune_superseded_pact_rows(&older_page, &sup_ids, &sup_parents, None);
        assert!(older_kept.is_empty());
    }

    #[test]
    fn auxiliary_proxy_report_never_becomes_legacy_assistant_blocks() {
        let mut rows = vec![
            mk_hook_row(1, 0, "old-p", "user_input", json!({
                "text": "legacy prompt", "turnOrigin": "unknown"
            })),
            // Legacy unscoped check between prompt and answer must NOT start a group
            // or split the legacy prompt from its answer.
            mk_hook_row(2, 0, "old-chk", "user_input", json!({
                "text": "quota", "trafficKind": "check"
            })),
            mk_hook_row(3, 0, "old", "text", json!({
                "text": "legacy answer", "turnOrigin": "unknown"
            })),
        ];
        // The helper's native answer and the parent notification are interleaved
        // with unscoped proxy deltas, including a word across a fetch boundary.
        let mut push = |kind: &str, data: Value| {
            let rev = rows.len() as u64 + 1;
            rows.push(mk_hook_row(rev, 0, &format!("r{rev}"), kind, data));
        };
        push("user_input", json!({"turnId":"parent", "text":"<task-notification>done</task-notification>"}));
        push("text", json!({"turnId":"helper-turn", "helperId":"helper", "text":"pictures"}));
        for i in 0..=MAX_BLOCK_FETCH_SPAN {
            let text = if i == MAX_BLOCK_FETCH_SPAN { "ures" } else { "pict" };
            push("text", json!({
                "source":"seen", "recordingSource":"seen", "exchangeId":"aux",
                "attempt":0, "turnOrigin":"unknown", "stepNumber":42, "text":text
            }));
        }
        // Scoped check-labeled row using snake_case scope keys must survive
        // grouping, stream scanning, and single-recording turn audits.
        push("user_input", json!({
            "turn_id":"user-quota", "piece_seq":1, "client_message_id":"cm-quota",
            "trafficKind":"check", "turnOrigin":"operator", "text":"quota"
        }));
        push("text", json!({
            "turnId":"main", "source":"seen", "exchangeId":"chat", "attempt":1,
            "turnOrigin":"unknown", "text":"actual answer"
        }));

        push("user_input", json!({
            "source":"seen", "exchangeId":"aux-next", "attempt":0,
            "turnOrigin":"harness:subagent", "text":"internal task"
        }));
        push("user_input", json!({
            "source":"seen", "exchangeId":"aux-helper-check", "attempt":1,
            "helperId":"helper", "turnOrigin":"unknown", "text":"quota"
        }));
        push("user_input", json!({
            "turnOrigin":"harness:check", "text":"quota"
        }));
        let indices: Vec<_> = (0..rows.len()).collect();
        let turns = group_pact_rows_into_turns(&rows, &indices, None, "agent", DEFAULT_GATEWAY_ORIGIN, false);
        // Legacy prompt and answer stayed together in one turn (not split by unscoped check).
        let legacy_turn = turns.iter().find(|t| {
            t.turn_json["messages"].as_array().unwrap().iter().any(|m| {
                m["blocks"].as_array().unwrap().iter().any(|b| b["text"] == "legacy prompt")
            })
        }).expect("legacy turn present");
        assert!(
            legacy_turn.turn_json["messages"].as_array().unwrap().iter().any(|m| {
                m["role"] == "assistant"
                    && m["blocks"].as_array().unwrap().iter().any(|b| b["text"] == "legacy answer")
            }),
            "unscoped trafficKind=check split legacy prompt from its answer"
        );
        let answers: Vec<_> = turns.iter()
            .flat_map(|t| t.turn_json["messages"].as_array().unwrap())
            .filter(|m| m["role"] == "assistant")
            .flat_map(|m| m["blocks"].as_array().unwrap())
            .filter(|b| b["helperId"].is_null())
            .map(|b| b["text"].as_str().unwrap())
            .collect();
        assert_eq!(answers, ["legacy answer", "actual answer"]);
        let prompts: Vec<_> = turns.iter()
            .flat_map(|t| t.turn_json["messages"].as_array().unwrap())
            .filter(|m| m["role"] == "user")
            .flat_map(|m| m["blocks"].as_array().unwrap())
            .filter_map(|b| b["text"].as_str())
            .collect();
        assert_eq!(prompts, ["legacy prompt", "<task-notification>done</task-notification>", "quota"]);
        let last = &turns.last().unwrap().turn_json;
        assert_eq!(last["turnId"], "main");
        assert_eq!(last["status"], "streaming");
        assert!(turns.iter().any(|t| t.turn_json["turnId"] == "user-quota"));
        assert!(turns.iter().any(|t| t.turn_json["turnId"] == "helper-turn"));
        assert!(turns.iter().any(|t| t.turn_json["turnId"] == "parent"));
        let scanned = scan_stream_turns_from_rows(&rows, None);
        assert!(scanned.iter().any(|t| t.turn_ids.contains("user-quota")));
        let audited = audit_turn_in_single_recording(&rows, "user-quota", None);
        assert!(audited.matched_any && audited.recorded_by_seq.contains_key(&1));
    }

    #[test]
    fn group_pact_rows_preserves_null_legacy_steps_merges_tools_and_pairs_compaction() {
        let big_text = "x".repeat(20 * 1024);
        let rows = vec![
            mk_hook_row(1, 0, "rec_alpha", "user_input", json!({ "text": "legacy prompt", "clientMessageId": "cm_alpha" })),
            mk_hook_row(1, 1, "rec_beta", "thinking", json!({ "text": "thinking part" })),
            mk_hook_row(1, 2, "rec_gamma", "tool_call", json!({ "id": "call_alpha", "tool": "Bash", "input": { "cmd": "ls" }, "status": "running" })),
            mk_hook_row(1, 3, "rec_delta", "tool_call", json!({ "id": "call_alpha", "tool": "Bash", "output": "ok.txt", "status": "completed" })),
            mk_hook_row(1, 4, "rec_epsilon", "text", json!({ "text": big_text })),
            mk_hook_row(1, 5, "rec_zeta", "compaction", json!({ "operationId": "cmp_alpha", "phase": "started", "source": "seen", "startedAt": 1000 })),
            mk_hook_row(1, 6, "rec_eta", "compaction", json!({ "operationId": "cmp_alpha", "phase": "ended", "source": "seen", "startedAt": 1000, "endedAt": 2000, "summary": "brief summary" })),
            mk_hook_row(1, 7, "rec_theta", "turn_end", json!({ "ok": true })),
        ];
        let meta = CursorMeta {
            source: "src_abc".into(),
            identity: "fid_abc".into(),
            snapshot: 1,
        };
        let all_idx: Vec<usize> = (0..rows.len()).collect();
        let turns = group_pact_rows_into_turns(&rows, &all_idx, Some(&meta), "a_test", DEFAULT_GATEWAY_ORIGIN, false);
        assert_eq!(turns.len(), 1);
        let t = &turns[0].turn_json;
        assert_eq!(t["status"], "finalized");
        assert!(t["firstStep"].is_null(), "legacy unnumbered turn must keep firstStep null");
        assert!(t["lastStep"].is_null(), "legacy unnumbered turn must keep lastStep null");
        let msgs = t["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0]["role"], "user");
        assert!(msgs[0]["blocks"][0]["stepNumber"].is_null());

        let assistant_blocks = msgs[1]["blocks"].as_array().unwrap();
        // thinking + merged tool_call + truncated text + paired compaction = 4 blocks (no turn_end!)
        assert_eq!(assistant_blocks.len(), 4);
        assert_eq!(assistant_blocks[0]["type"], "thinking");
        assert_eq!(assistant_blocks[1]["type"], "tool_call");
        assert_eq!(assistant_blocks[1]["status"], "completed");
        assert_eq!(assistant_blocks[1]["output"], "ok.txt");
        assert_eq!(assistant_blocks[2]["type"], "text");
        assert_eq!(assistant_blocks[2]["truncated"], true);
        assert_eq!(assistant_blocks[2]["fullBytes"], 20 * 1024);
        assert!(assistant_blocks[2]["blockId"].as_str().unwrap().starts_with("pact:"));
        assert_eq!(assistant_blocks[3]["type"], "compaction");
        assert_eq!(assistant_blocks[3]["phase"], "ended");
        assert_eq!(assistant_blocks[3]["summary"], "brief summary");
    }

    #[test]
    fn compaction_pair_keeps_both_sequences_without_claiming_an_intervening_tool() {
        for phase in ["cleared", "ended"] {
            let episode = |seq: u64, phase: &str| {
                json!({
                    "turnId": "turn_active", "pieceSeq": seq,
                    "source": "native", "operationId": "episode", "phase": phase
                })
            };
            let rows = vec![
                mk_hook_row(1, 0, "start", "compaction", episode(297, "started")),
                mk_hook_row(1, 1, "tool", "tool_call", json!({
                    "turnId": "turn_active", "pieceSeq": 298,
                    "id": "call", "tool": "read", "status": "completed"
                })),
                mk_hook_row(1, 2, "finish", "compaction", episode(299, phase)),
            ];
            let meta = CursorMeta {
                source: "src_abc".into(),
                identity: "fid_abc".into(),
                snapshot: 1,
            };
            let turns = group_pact_rows_into_turns(
                &rows, &[0, 1, 2], Some(&meta), "a_test", DEFAULT_GATEWAY_ORIGIN, false,
            );
            let blocks = &turns[0].turn_json["messages"][0]["blocks"];
            assert_eq!(blocks[1]["pieceSeq"], 298);
            let id = blocks[0]["blockId"].as_str().unwrap();
            let ptr = decode_pact_block_id(id).unwrap();
            let expanded = reconstruct_pact_block(&rows, &ptr, id).unwrap();
            for block in [&blocks[0], &expanded] {
                assert_eq!(block["phase"], phase);
                assert_eq!(block["pieceSeq"], 297);
                assert_eq!(block["pieceSeqs"], json!([297, 299]));
            }
        }
    }

    #[test]
    fn seam_dedup_skips_overlapping_steps_and_cids() {
        let rows = vec![
            mk_hook_row(1, 0, "rec_old_u", "user_input", json!({ "text": "old turn", "clientMessageId": "cm_old", "stepNumber": 10 })),
            mk_hook_row(1, 1, "rec_old_a", "text", json!({ "text": "old answer", "stepNumber": 11 })),
            mk_hook_row(1, 2, "rec_old_end", "turn_end", json!({ "ok": true })),
            mk_hook_row(2, 0, "rec_seam_u", "user_input", json!({ "text": "seam turn", "clientMessageId": "cm_seam", "stepNumber": 12 })),
            mk_hook_row(2, 1, "rec_seam_a", "text", json!({ "text": "seam answer", "stepNumber": 13 })),
            mk_hook_row(2, 2, "rec_seam_end", "turn_end", json!({ "ok": true })),
        ];
        let all_idx: Vec<usize> = (0..rows.len()).collect();
        let turns = group_pact_rows_into_turns(&rows, &all_idx, None, "a_test", DEFAULT_GATEWAY_ORIGIN, false);
        assert_eq!(turns.len(), 2);
        let seam = SeamContext {
            seen_cids: HashSet::from(["cm_seam".to_string()]),
            ..SeamContext::default()
        };
        assert!(!turn_overlaps_seam(&turns[0], &seam));
        assert!(turn_overlaps_seam(&turns[1], &seam));
    }

    #[test]
    fn pact_block_pointer_roundtrips_cleanly() {
        let ptr = PactBlockPointer {
            a: Some("eyJ2ZXJzaW9uIjoxfQ".into()),
            d: "after".into(),
            l: 2,
            r: "rec_sample".into(),
            aid: "a_alpha".into(),
            gw: Some("http://127.0.0.1:4195".into()),
            cid: Some("call_omega".into()),
            finalized: true,
        };
        let encoded = encode_pact_block_id(&ptr);
        assert!(encoded.starts_with("pact:"));
        let decoded = decode_pact_block_id(&encoded).expect("decode pointer");
        assert_eq!(decoded.a, ptr.a);
        assert_eq!(decoded.d, "after");
        assert_eq!(decoded.l, 2);
        assert_eq!(decoded.r, "rec_sample");
        assert_eq!(decoded.aid, "a_alpha");
        assert_eq!(decoded.cid.as_deref(), Some("call_omega"));
        assert!(decoded.finalized);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn turn_saved_storm_never_starves_history_and_reports_bound_and_reader_errors() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let hooks_root = dir.path().join("hooks");
        std::fs::create_dir_all(&hooks_root).unwrap();
        std::fs::set_permissions(&hooks_root, std::fs::Permissions::from_mode(0o700)).unwrap();

        // Pre-generate 5 newest-first pages for 300 turns (60 turns = 180 rows per page).
        // Page 0 = turns 240..299 (newest), Page 4 = turns 0..59 (oldest).
        let mut storm_pages: Vec<Value> = Vec::with_capacity(5);
        for page_idx in 0..5usize {
            let start_turn = (4 - page_idx) * 60;
            let end_turn = start_turn + 60;
            let mut records = Vec::with_capacity(180);
            for t in start_turn..end_turn {
                let rev = (t as u64) + 1;
                let tid = format!("turn_{t:03}");
                records.push(mk_hook_row(
                    rev,
                    0,
                    &format!("r_{t}_1"),
                    "user_input",
                    json!({ "turnId": tid, "pieceSeq": 1, "text": format!("prompt {t}") }),
                ));
                records.push(mk_hook_row(
                    rev,
                    1,
                    &format!("r_{t}_2"),
                    "text",
                    json!({ "turnId": tid, "pieceSeq": 2, "text": format!("reply {t}") }),
                ));
                records.push(mk_hook_row(
                    rev,
                    2,
                    &format!("r_{t}_3"),
                    "turn_end",
                    json!({ "turnId": tid, "pieceSeq": 3, "pieceCount": 3, "ok": true }),
                ));
            }
            let has_before = page_idx < 4;
            let before = if has_before {
                Value::String(format!("p{}", page_idx + 1))
            } else {
                Value::Null
            };
            storm_pages.push(json!({
                "ok": true,
                "result": {
                    "records": records,
                    "before": before,
                    "after": Value::Null,
                    "has_before": has_before,
                    "has_after": page_idx > 0
                }
            }));
        }

        // One-row dummy page for s_bound (always advertises another cursor).
        let bound_row = mk_hook_row(
            1,
            0,
            "r_bound_1",
            "text",
            json!({ "turnId": "turn_other", "pieceSeq": 1, "text": "other" }),
        );

        let sock_path = hooks_root.join("recorder-read.sock");
        let grant_secret = [0x42u8; 32];
        let grant_issuer = crate::daemon::pact_recorder::ReadGrantIssuer::new(
            "gen-storm".to_string(),
            grant_secret,
        );
        let ep_path = hooks_root.join(RECORDER_READ_ENDPOINT_FILENAME);
        std::fs::write(
            &ep_path,
            serde_json::to_vec(&json!({
                "version": 1,
                "transport": "unix",
                "address": sock_path.to_string_lossy(),
                "generation": "gen-storm",
                "pid": std::process::id(),
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::set_permissions(&ep_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let storm_pages = std::sync::Arc::new(storm_pages);
        let bound_row = std::sync::Arc::new(bound_row);
        let verifier = grant_issuer.clone();
        let seen_nonces = std::sync::Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));
        let server_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let pages = std::sync::Arc::clone(&storm_pages);
                let brow = std::sync::Arc::clone(&bound_row);
                let ver = verifier.clone();
                let nonces = std::sync::Arc::clone(&seen_nonces);
                tokio::spawn(async move {
                    let (r, mut w) = tokio::io::split(stream);
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                            break;
                        };
                        let gw = req["binding"]["gateway"].as_str().unwrap_or("");
                        let aid = req["binding"]["agentId"].as_str().unwrap_or("");
                        let sid = req["binding"]["sessionId"].as_str().unwrap_or("");
                        let op = req["op"].as_str().unwrap_or("");
                        let rid = req["request_id"].as_str().unwrap_or("");
                        let auth_ok = match ver.verify_grant_for_request(
                            &req["grant"],
                            gw,
                            aid,
                            sid,
                            op,
                            rid,
                        ) {
                            Ok(nonce) => nonces.lock().unwrap().insert(nonce),
                            Err(_) => false,
                        };
                        let cur = req["query"]["cursor"].as_str().unwrap_or("");
                        let resp = if !auth_ok {
                            json!({"ok": false, "error": {"code": "unauthorized"}})
                        } else if sid == "s_error" {
                            json!({"ok": false, "error": {"code": "io_error"}})
                        } else if sid == "s_bound" {
                            let idx: u64 = cur
                                .strip_prefix('b')
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(0);
                            json!({
                                "ok": true,
                                "result": {
                                    "records": [brow.as_ref()],
                                    "before": format!("b{}", idx + 1),
                                    "after": Value::Null,
                                    "has_before": true,
                                    "has_after": false
                                }
                            })
                        } else {
                            tokio::time::sleep(Duration::from_millis(150)).await;
                            let idx: usize = cur
                                .strip_prefix('p')
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(0);
                            pages.get(idx).cloned().unwrap_or_else(|| pages[0].clone())
                        };
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        if w.write_all(&out).await.is_err() || w.flush().await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let cfg = PactReaderConfig {
            binary: PathBuf::from("/bin/true"),
            hooks_root,
            gateway_origin: DEFAULT_GATEWAY_ORIGIN.to_string(),
            grant_issuer: Some(grant_issuer),
        };

        // 1. 20 concurrent turn_saved calls scanning 300 turns must NOT starve interactive history.
        let mut bg = Vec::new();
        for i in 0..20usize {
            let cfg_c = cfg.clone();
            bg.push(tokio::spawn(async move {
                check_pact_turn_saved_with_cfg(
                    &cfg_c,
                    "a_storm",
                    "s_storm",
                    &TurnSavedQuery {
                        helper_id: None,
                        turn_id: Some(format!("turn_missing_{i}")),
                        client_message_id: None,
                        step_id: None,
                        step: None,
                    },
                )
                .await
            }));
        }
        // Let the 20 turn_saved tasks queue up on their dedicated 1-permit semaphore.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let t0 = std::time::Instant::now();
        let hist_page = query_hook_service_page(
            &cfg,
            DEFAULT_GATEWAY_ORIGIN,
            "a_storm",
            "s_storm",
            None,
            "before",
            200,
        )
        .await
        .expect("interactive history read must succeed immediately during turn_saved storm");
        let elapsed = t0.elapsed();
        assert_eq!(hist_page.records.len(), 180);
        assert!(
            elapsed < Duration::from_secs(1),
            "interactive history took {:?} (>= 1s) during 20 concurrent turn_saved calls",
            elapsed
        );

        // Cancel remaining storm tasks so the unit test finishes quickly.
        for h in bg {
            h.abort();
        }
        tokio::time::sleep(Duration::from_millis(200)).await;

        // 2. Newest-first check finds turn_299 immediately as saved.
        let newest = check_pact_turn_saved_with_cfg(
            &cfg,
            "a_storm",
            "s_storm",
            &TurnSavedQuery {
                helper_id: None,
                turn_id: Some("turn_299".into()),
                client_message_id: None,
                step_id: None,
                step: None,
            },
        )
        .await;
        assert_eq!(newest.status, "saved");
        assert!(newest.saved);
        assert_eq!(newest.expected_pieces, Some(3));
        assert_eq!(newest.recorded_pieces, Some(3));

        // 3. Reader error returns unknown / reader_error (never false not_found).
        let err_res = check_pact_turn_saved_with_cfg(
            &cfg,
            "a_storm",
            "s_error",
            &TurnSavedQuery {
                helper_id: None,
                turn_id: Some("turn_any".into()),
                client_message_id: None,
                step_id: None,
                step: None,
            },
        )
        .await;
        assert_eq!(err_res.status, "unknown");
        assert!(!err_res.saved);
        assert_eq!(err_res.reason, "reader_error");

        // 4. Exceeding TURN_SAVED_MAX_PAGES stops at the bound and returns scan_bound_exceeded.
        let bound_res = check_pact_turn_saved_with_cfg(
            &cfg,
            "a_storm",
            "s_bound",
            &TurnSavedQuery {
                helper_id: None,
                turn_id: Some("turn_too_old".into()),
                client_message_id: None,
                step_id: None,
                step: None,
            },
        )
        .await;
        assert_eq!(bound_res.status, "unknown");
        assert!(!bound_res.saved);
        assert_eq!(bound_res.reason, "scan_bound_exceeded");
        server_task.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ten_thousand_record_single_turn_returns_newest_slice_under_100ms_and_pages_back_to_start()
    {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let hooks_root = dir.path().join("hooks");
        std::fs::create_dir_all(&hooks_root).unwrap();
        std::fs::set_permissions(&hooks_root, std::fs::Permissions::from_mode(0o700)).unwrap();

        let total_records: usize = 10_000;
        let rows: std::sync::Arc<Vec<Value>> = std::sync::Arc::new(
            (1..=total_records)
                .map(|seq| {
                    let kind = if seq == 1 {
                        "user_input"
                    } else if seq == total_records {
                        "turn_end"
                    } else {
                        "text"
                    };
                    let data = if seq == 1 {
                        json!({
                            "turnId": "turn-giant",
                            "pieceSeq": seq,
                            "text": "giant turn initial prompt"
                        })
                    } else if seq == total_records {
                        json!({
                            "turnId": "turn-giant",
                            "pieceSeq": seq,
                            "pieceCount": total_records,
                            "ok": true
                        })
                    } else {
                        json!({
                            "turnId": "turn-giant",
                            "pieceSeq": seq,
                            "text": format!("segment {seq}")
                        })
                    };
                    mk_hook_row(seq as u64, 0, &format!("rec_{seq:05}"), kind, data)
                })
                .collect(),
        );
        let encode_test_cursor = move |row: &Value| -> String {
            let payload = json!({
                "cursor": {
                    "ordinal": row["ordinal"],
                    "record_id": row["record"]["record_id"],
                    "revision": row["revision"],
                },
                "identity": "id_giant",
                "snapshot": total_records as u64,
                "source": "src_giant",
                "version": 1,
            });
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap())
        };

        let sock_path = hooks_root.join("recorder-read.sock");
        let grant_issuer = crate::daemon::pact_recorder::ReadGrantIssuer::new(
            "gen-giant".to_string(),
            [0x55u8; 32],
        );
        let ep_path = hooks_root.join(RECORDER_READ_ENDPOINT_FILENAME);
        std::fs::write(
            &ep_path,
            serde_json::to_vec(&json!({
                "version": 1,
                "transport": "unix",
                "address": sock_path.to_string_lossy(),
                "generation": "gen-giant",
                "pid": std::process::id(),
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::set_permissions(&ep_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let rows_srv = std::sync::Arc::clone(&rows);
        let query_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let query_count_srv = std::sync::Arc::clone(&query_count);
        let server_dead = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server_dead_srv = std::sync::Arc::clone(&server_dead);
        let verifier = grant_issuer.clone();
        let seen_nonces = std::sync::Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));
        let server_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let rows_c = std::sync::Arc::clone(&rows_srv);
                let qc = std::sync::Arc::clone(&query_count_srv);
                let dead_c = std::sync::Arc::clone(&server_dead_srv);
                let ver = verifier.clone();
                let nonces = std::sync::Arc::clone(&seen_nonces);
                tokio::spawn(async move {
                    let (r, mut w) = tokio::io::split(stream);
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 || dead_c.load(std::sync::atomic::Ordering::Acquire) {
                            break;
                        }
                        let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                            break;
                        };
                        let gw = req["binding"]["gateway"].as_str().unwrap_or("");
                        let aid = req["binding"]["agentId"].as_str().unwrap_or("");
                        let sid = req["binding"]["sessionId"].as_str().unwrap_or("");
                        let op = req["op"].as_str().unwrap_or("");
                        let rid = req["request_id"].as_str().unwrap_or("");
                        let auth_ok = match ver.verify_grant_for_request(
                            &req["grant"],
                            gw,
                            aid,
                            sid,
                            op,
                            rid,
                        ) {
                            Ok(nonce) => nonces.lock().unwrap().insert(nonce),
                            Err(_) => false,
                        };
                        if !auth_ok {
                            let mut out = serde_json::to_vec(&json!({
                                "ok": false,
                                "error": { "code": "unauthorized" }
                            }))
                            .unwrap();
                            out.push(b'\n');
                            let _ = w.write_all(&out).await;
                            let _ = w.flush().await;
                            continue;
                        }
                        qc.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        let limit = req["query"]["limit"].as_u64().unwrap_or(60) as usize;
                        let cursor = req["query"]["cursor"].as_str();
                        let end_idx = match cursor {
                            None => rows_c.len(),
                            Some(c_b64) => {
                                let raw = URL_SAFE_NO_PAD.decode(c_b64.as_bytes()).unwrap();
                                let v: Value = serde_json::from_slice(&raw).unwrap();
                                let rev = v["cursor"]["revision"].as_u64().unwrap() as usize;
                                rev.saturating_sub(1).min(rows_c.len())
                            }
                        };
                        let start_idx = end_idx.saturating_sub(limit);
                        let slice = &rows_c[start_idx..end_idx];
                        let before = slice.first().map(|r| encode_test_cursor(r));
                        let after = slice.last().map(|r| encode_test_cursor(r));
                        let resp = json!({
                            "ok": true,
                            "result": {
                                "records": slice,
                                "before": before,
                                "after": after,
                                "has_before": start_idx > 0,
                                "has_after": end_idx < rows_c.len(),
                            }
                        });
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        if w.write_all(&out).await.is_err() || w.flush().await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let cfg = PactReaderConfig {
            binary: PathBuf::from("/bin/true"),
            hooks_root,
            gateway_origin: DEFAULT_GATEWAY_ORIGIN.to_string(),
            grant_issuer: Some(grant_issuer),
        };

        let t0 = std::time::Instant::now();
        let page1 = fetch_pact_turns_page(
            &cfg,
            "a_giant",
            "s_giant",
            20,
            None,
            &SeamContext::default(),
        )
        .await
        .expect("page 1 of 10,000-record turn");
        let elapsed = t0.elapsed();
        eprintln!("10k-record single turn first page completed in {:?}", elapsed);
        let budget = if cfg!(debug_assertions) {
            Duration::from_millis(500)
        } else {
            Duration::from_millis(100)
        };
        assert!(
            elapsed < budget,
            "first page of 10,000-record turn must complete within {:?}, took {:?}",
            budget,
            elapsed
        );
        assert_eq!(
            query_count.load(std::sync::atomic::Ordering::Acquire),
            PACT_MAX_CHUNKS_PER_PAGE,
            "first page of a 10,000-record turn must stop strictly at PACT_MAX_CHUNKS_PER_PAGE"
        );
        assert_eq!(page1.turns.len(), 1);
        let t1 = &page1.turns[0];
        assert_eq!(t1["turnId"], "turn-giant");
        assert_eq!(t1["status"], "finalized");
        assert_eq!(t1["continuesBefore"], true);
        assert!(t1.get("continuesAfter").is_none());
        assert!(t1.get("missingPieces").is_none());
        assert!(
            t1["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|m| m["role"] != "user"),
            "newest slice must not fabricate user input before reaching its actual slice"
        );
        assert!(page1.has_more);
        let cursor1 = page1.next_cursor.as_ref().expect("nextBefore cursor");
        assert!(
            !cursor1.seam_turn_ids.iter().any(|id| id == "turn-giant"),
            "sliced turnId must stay out of seam_turn_ids so older slices load"
        );
        assert!(cursor1
            .continued_turn_ids
            .iter()
            .any(|id| id == "turn-giant"));

        // Page 2 loads the next older slice of the SAME turnId with distinct message ID and
        // both `continuesBefore: true` and `continuesAfter: true`.
        let page2 = fetch_pact_turns_page(
            &cfg,
            "a_giant",
            "s_giant",
            20,
            Some(cursor1),
            &SeamContext::default(),
        )
        .await
        .expect("page 2 of 10,000-record turn");
        assert_eq!(page2.turns.len(), 1);
        let t2 = &page2.turns[0];
        assert_eq!(t2["turnId"], "turn-giant");
        assert_eq!(t2["continuesBefore"], true);
        assert_eq!(t2["continuesAfter"], true);
        assert!(t2.get("missingPieces").is_none());
        assert_ne!(
            t1["messages"][0]["id"], t2["messages"][0]["id"],
            "distinct slices of the same turn must have distinct stable message IDs"
        );

        // Jump cursor directly to row 45 so the final oldest slice reaches `pieceSeq == 1`
        // (`user_input`), verifying user input appears ONLY in its actual slice and
        // `continuesBefore` clears while `continuesAfter` remains true.
        let mut near_start = cursor1.clone();
        near_start.c = Some(encode_test_cursor(&rows[44]));
        let oldest_page = fetch_pact_turns_page(
            &cfg,
            "a_giant",
            "s_giant",
            20,
            Some(&near_start),
            &SeamContext::default(),
        )
        .await
        .expect("oldest slice of 10,000-record turn");
        assert_eq!(oldest_page.turns.len(), 1);
        let t_old = &oldest_page.turns[0];
        assert_eq!(t_old["turnId"], "turn-giant");
        assert!(t_old.get("continuesBefore").is_none());
        assert_eq!(t_old["continuesAfter"], true);
        assert_eq!(t_old["messages"][0]["role"], "user");
        assert_eq!(
            t_old["messages"][0]["blocks"][0]["text"],
            "giant turn initial prompt"
        );
        assert!(!oldest_page.has_more);

        // Killing the recorder server causes subsequent reads to fail fast with recorderUnavailable
        // (well under 100ms, never waiting 15s).
        server_dead.store(true, std::sync::atomic::Ordering::Release);
        server_task.abort();
        let _ = std::fs::remove_file(&sock_path);
        let t_kill = std::time::Instant::now();
        let err = fetch_pact_turns_page(
            &cfg,
            "a_giant",
            "s_giant",
            20,
            None,
            &SeamContext::default(),
        )
        .await
        .expect_err("killed recorder must return unavailable error immediately");
        assert!(
            t_kill.elapsed() < Duration::from_millis(500),
            "killed recorder must fail fast, took {:?}",
            t_kill.elapsed()
        );
        assert!(
            is_recorder_unavailable_error(&err).is_some(),
            "killed recorder error must be tagged recorderUnavailable, got {err:?}"
        );
    }

    #[cfg(unix)]
    fn collect_turn_piece_seqs(turn: &Value) -> Vec<u64> {
        let mut seqs = Vec::new();
        for msg in turn["messages"].as_array().into_iter().flatten() {
            for blk in msg["blocks"].as_array().into_iter().flatten() {
                if let Some(arr) = blk.get("pieceSeqs").and_then(Value::as_array) {
                    for v in arr {
                        if let Some(s) = v.as_u64() {
                            seqs.push(s);
                        }
                    }
                } else if let Some(s) = blk.get("pieceSeq").and_then(Value::as_u64) {
                    seqs.push(s);
                }
            }
        }
        seqs
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ten_thousand_record_single_turn_split_across_two_origins_pages_every_piece_once() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let hooks_root = dir.path().join("hooks");
        std::fs::create_dir_all(&hooks_root).unwrap();
        std::fs::set_permissions(&hooks_root, std::fs::Permissions::from_mode(0o700)).unwrap();

        let origin_new = "http://127.0.0.1:4101";
        let origin_old = "http://127.0.0.1:4102";
        for (idx, gw) in [origin_new, origin_old].iter().enumerate() {
            let d = hooks_root.join(format!("nexus_agent_multi_{idx}"));
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(
                d.join("manifest.json"),
                serde_json::to_vec(&json!({
                    "agent_id": "a_multi_10k",
                    "gateway": gw,
                }))
                .unwrap(),
            )
            .unwrap();
        }

        let total_records: u64 = 10_000;
        let mk_piece_row = |rev: u64, seq: u64| -> Value {
            let kind = if seq == 1 {
                "user_input"
            } else if seq == total_records {
                "turn_end"
            } else {
                "text"
            };
            let data = if seq == 1 {
                json!({
                    "turnId": "turn-cross-origin",
                    "pieceSeq": seq,
                    "text": "initial multi-origin prompt",
                    "ts": 1_700_000_000_000i64 + (seq as i64) * 10
                })
            } else if seq == total_records {
                json!({
                    "turnId": "turn-cross-origin",
                    "pieceSeq": seq,
                    "pieceCount": total_records,
                    "ok": true,
                    "ts": 1_700_000_000_000i64 + (seq as i64) * 10
                })
            } else {
                json!({
                    "turnId": "turn-cross-origin",
                    "pieceSeq": seq,
                    "text": format!("p{seq}"),
                    "ts": 1_700_000_000_000i64 + (seq as i64) * 10
                })
            };
            mk_hook_row(rev, 0, &format!("rec_{seq:05}_{rev}"), kind, data)
        };

        // Origin 1 holds pieces 5001..=10000; Origin 2 holds pieces 1..=5005 (5 overlapping boundary pieces).
        let rows_new: Vec<Value> = (5001..=total_records)
            .enumerate()
            .map(|(i, seq)| mk_piece_row((i as u64) + 1, seq))
            .collect();
        let rows_old: Vec<Value> = (1..=5005u64)
            .enumerate()
            .map(|(i, seq)| mk_piece_row((i as u64) + 1, seq))
            .collect();

        let mut by_origin: HashMap<String, Vec<Value>> = HashMap::new();
        by_origin.insert(origin_new.to_string(), rows_new);
        by_origin.insert(origin_old.to_string(), rows_old);
        let by_origin = std::sync::Arc::new(by_origin);

        let sock_path = hooks_root.join("recorder-read.sock");
        let grant_issuer = crate::daemon::pact_recorder::ReadGrantIssuer::new(
            "gen-multi-10k".to_string(),
            [0x66u8; 32],
        );
        let ep_path = hooks_root.join(RECORDER_READ_ENDPOINT_FILENAME);
        std::fs::write(
            &ep_path,
            serde_json::to_vec(&json!({
                "version": 1,
                "transport": "unix",
                "address": sock_path.to_string_lossy(),
                "generation": "gen-multi-10k",
                "pid": std::process::id(),
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::set_permissions(&ep_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let verifier = grant_issuer.clone();
        let seen_nonces = std::sync::Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));
        let server_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let origins_c = std::sync::Arc::clone(&by_origin);
                let ver = verifier.clone();
                let nonces = std::sync::Arc::clone(&seen_nonces);
                tokio::spawn(async move {
                    let (r, mut w) = tokio::io::split(stream);
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                            break;
                        };
                        let gw = req["binding"]["gateway"].as_str().unwrap_or("");
                        let aid = req["binding"]["agentId"].as_str().unwrap_or("");
                        let sid = req["binding"]["sessionId"].as_str().unwrap_or("");
                        let op = req["op"].as_str().unwrap_or("");
                        let rid = req["request_id"].as_str().unwrap_or("");
                        let auth_ok = match ver.verify_grant_for_request(
                            &req["grant"],
                            gw,
                            aid,
                            sid,
                            op,
                            rid,
                        ) {
                            Ok(nonce) => nonces.lock().unwrap().insert(nonce),
                            Err(_) => false,
                        };
                        if !auth_ok {
                            let mut out = serde_json::to_vec(&json!({
                                "ok": false,
                                "error": { "code": "unauthorized" }
                            }))
                            .unwrap();
                            out.push(b'\n');
                            let _ = w.write_all(&out).await;
                            let _ = w.flush().await;
                            continue;
                        }
                        let rows_c = origins_c.get(gw).map(Vec::as_slice).unwrap_or(&[]);
                        let limit = req["query"]["limit"].as_u64().unwrap_or(60) as usize;
                        let cursor = req["query"]["cursor"].as_str();
                        let end_idx = match cursor {
                            None => rows_c.len(),
                            Some(c_b64) => {
                                let raw = URL_SAFE_NO_PAD.decode(c_b64.as_bytes()).unwrap();
                                let v: Value = serde_json::from_slice(&raw).unwrap();
                                let rev = v["cursor"]["revision"].as_u64().unwrap() as usize;
                                rev.saturating_sub(1).min(rows_c.len())
                            }
                        };
                        let start_idx = end_idx.saturating_sub(limit);
                        let slice = &rows_c[start_idx..end_idx];
                        let snap = rows_c.len() as u64;
                        let enc = |row: &Value| -> String {
                            let payload = json!({
                                "cursor": {
                                    "ordinal": row["ordinal"],
                                    "record_id": row["record"]["record_id"],
                                    "revision": row["revision"],
                                },
                                "identity": format!("id_{gw}"),
                                "snapshot": snap,
                                "source": format!("src_{gw}"),
                                "version": 1,
                            });
                            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap())
                        };
                        let resp = json!({
                            "ok": true,
                            "result": {
                                "records": slice,
                                "before": slice.first().map(enc),
                                "after": slice.last().map(enc),
                                "has_before": start_idx > 0,
                                "has_after": end_idx < rows_c.len(),
                            }
                        });
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        if w.write_all(&out).await.is_err() || w.flush().await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let cfg = PactReaderConfig {
            binary: PathBuf::from("/bin/true"),
            hooks_root,
            gateway_origin: origin_new.to_string(),
            grant_issuer: Some(grant_issuer),
        };

        let mut cursor: Option<PactPageCursor> = None;
        let mut seen_piece_counts: HashMap<u64, usize> = HashMap::new();
        let mut seen_msg_ids: HashSet<String> = HashSet::new();
        let mut pages_loaded = 0usize;
        let mut user_input_pages = 0usize;
        let t0 = std::time::Instant::now();
        loop {
            let page = fetch_pact_turns_page(
                &cfg,
                "a_multi_10k",
                "s_multi_10k",
                20,
                cursor.as_ref(),
                &SeamContext::default(),
            )
            .await
            .expect("multi-origin page");
            if pages_loaded == 0 {
                let first_elapsed = t0.elapsed();
                eprintln!(
                    "multi-origin 10k-record single turn first page completed in {:?}",
                    first_elapsed
                );
                let budget = if cfg!(debug_assertions) {
                    Duration::from_millis(1_000)
                } else {
                    Duration::from_millis(100)
                };
                assert!(
                    first_elapsed < budget,
                    "multi-origin 10k first page took {:?} (budget {:?})",
                    first_elapsed,
                    budget
                );
            }
            pages_loaded += 1;
            assert!(pages_loaded <= 100, "pagination loop did not terminate");
            for turn in &page.turns {
                assert_eq!(turn["turnId"], "turn-cross-origin");
                for msg in turn["messages"].as_array().into_iter().flatten() {
                    let mid = msg["id"].as_str().expect("message id").to_string();
                    assert!(
                        seen_msg_ids.insert(mid.clone()),
                        "duplicate message id across pages: {mid}"
                    );
                    if msg["role"] == "user" {
                        user_input_pages += 1;
                    }
                }
                for seq in collect_turn_piece_seqs(turn) {
                    *seen_piece_counts.entry(seq).or_insert(0) += 1;
                }
            }
            if !page.has_more {
                break;
            }
            cursor = page.next_cursor;
            assert!(cursor.is_some(), "has_more true must supply next_cursor");
        }
        server_task.abort();

        assert_eq!(user_input_pages, 1, "user input must appear in exactly one slice");
        assert_eq!(
            seen_piece_counts.len(),
            (total_records - 1) as usize,
            "must cover all 9,999 content pieces (1..=9999) across both origins"
        );
        for seq in 1..total_records {
            assert_eq!(
                seen_piece_counts.get(&seq).copied().unwrap_or(0),
                1,
                "pieceSeq {seq} must appear exactly once across all multi-origin pages"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn short_nested_helper_finishing_before_giant_turn_never_truncates_or_duplicates() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let hooks_root = dir.path().join("hooks");
        std::fs::create_dir_all(&hooks_root).unwrap();
        std::fs::set_permissions(&hooks_root, std::fs::Permissions::from_mode(0o700)).unwrap();

        // Build chronological rows:
        // - Giant turn A: pieceSeq 1..=300
        // - Short nested helper B: pieceSeq 1..=3 (finishes inside giant A)
        // - Giant turn A: pieceSeq 301..=600 (turn_end at 600)
        let mut raw_rows: Vec<Value> = Vec::new();
        let mut rev = 1u64;
        for seq in 1..=300u64 {
            let kind = if seq == 1 { "user_input" } else { "text" };
            raw_rows.push(mk_hook_row(
                rev,
                0,
                &format!("ra_{seq}"),
                kind,
                json!({
                    "turnId": "turn-giant-a",
                    "pieceSeq": seq,
                    "text": format!("a{seq}"),
                }),
            ));
            rev += 1;
        }
        raw_rows.push(mk_hook_row(
            rev,
            0,
            "rb_1",
            "user_input",
            json!({ "turnId": "turn-helper-b", "helperId": "helper-1", "pieceSeq": 1, "text": "helper prompt" }),
        ));
        rev += 1;
        raw_rows.push(mk_hook_row(
            rev,
            0,
            "rb_2",
            "text",
            json!({ "turnId": "turn-helper-b", "helperId": "helper-1", "pieceSeq": 2, "text": "helper reply" }),
        ));
        rev += 1;
        raw_rows.push(mk_hook_row(
            rev,
            0,
            "rb_3",
            "turn_end",
            json!({ "turnId": "turn-helper-b", "helperId": "helper-1", "pieceSeq": 3, "pieceCount": 3, "ok": true }),
        ));
        rev += 1;
        for seq in 301..=600u64 {
            let kind = if seq == 600 { "turn_end" } else { "text" };
            let data = if seq == 600 {
                json!({ "turnId": "turn-giant-a", "pieceSeq": 600, "pieceCount": 600, "ok": true })
            } else {
                json!({ "turnId": "turn-giant-a", "pieceSeq": seq, "text": format!("a{seq}") })
            };
            raw_rows.push(mk_hook_row(rev, 0, &format!("ra_{seq}"), kind, data));
            rev += 1;
        }

        let rows_arc = std::sync::Arc::new(raw_rows);
        let sock_path = hooks_root.join("recorder-read.sock");
        let grant_issuer = crate::daemon::pact_recorder::ReadGrantIssuer::new(
            "gen-nested".to_string(),
            [0x77u8; 32],
        );
        let ep_path = hooks_root.join(RECORDER_READ_ENDPOINT_FILENAME);
        std::fs::write(
            &ep_path,
            serde_json::to_vec(&json!({
                "version": 1,
                "transport": "unix",
                "address": sock_path.to_string_lossy(),
                "generation": "gen-nested",
                "pid": std::process::id(),
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::set_permissions(&ep_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let verifier = grant_issuer.clone();
        let seen_nonces = std::sync::Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));
        let server_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let rows_c = std::sync::Arc::clone(&rows_arc);
                let ver = verifier.clone();
                let nonces = std::sync::Arc::clone(&seen_nonces);
                tokio::spawn(async move {
                    let (r, mut w) = tokio::io::split(stream);
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        let Ok(n) = reader.read_line(&mut line).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let Ok(req) = serde_json::from_str::<Value>(line.trim()) else {
                            break;
                        };
                        let gw = req["binding"]["gateway"].as_str().unwrap_or("");
                        let aid = req["binding"]["agentId"].as_str().unwrap_or("");
                        let sid = req["binding"]["sessionId"].as_str().unwrap_or("");
                        let op = req["op"].as_str().unwrap_or("");
                        let rid = req["request_id"].as_str().unwrap_or("");
                        let auth_ok = match ver.verify_grant_for_request(
                            &req["grant"],
                            gw,
                            aid,
                            sid,
                            op,
                            rid,
                        ) {
                            Ok(nonce) => nonces.lock().unwrap().insert(nonce),
                            Err(_) => false,
                        };
                        if !auth_ok {
                            let mut out = serde_json::to_vec(&json!({
                                "ok": false,
                                "error": { "code": "unauthorized" }
                            }))
                            .unwrap();
                            out.push(b'\n');
                            let _ = w.write_all(&out).await;
                            let _ = w.flush().await;
                            continue;
                        }
                        let limit = req["query"]["limit"].as_u64().unwrap_or(60) as usize;
                        let cursor = req["query"]["cursor"].as_str();
                        let end_idx = match cursor {
                            None => rows_c.len(),
                            Some(c_b64) => {
                                let raw = URL_SAFE_NO_PAD.decode(c_b64.as_bytes()).unwrap();
                                let v: Value = serde_json::from_slice(&raw).unwrap();
                                let rev = v["cursor"]["revision"].as_u64().unwrap() as usize;
                                rev.saturating_sub(1).min(rows_c.len())
                            }
                        };
                        let start_idx = end_idx.saturating_sub(limit);
                        let slice = &rows_c[start_idx..end_idx];
                        let snap = rows_c.len() as u64;
                        let enc = |row: &Value| -> String {
                            let payload = json!({
                                "cursor": {
                                    "ordinal": row["ordinal"],
                                    "record_id": row["record"]["record_id"],
                                    "revision": row["revision"],
                                },
                                "identity": "id_nested",
                                "snapshot": snap,
                                "source": "src_nested",
                                "version": 1,
                            });
                            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap())
                        };
                        let resp = json!({
                            "ok": true,
                            "result": {
                                "records": slice,
                                "before": slice.first().map(enc),
                                "after": slice.last().map(enc),
                                "has_before": start_idx > 0,
                                "has_after": end_idx < rows_c.len(),
                            }
                        });
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        if w.write_all(&out).await.is_err() || w.flush().await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let cfg = PactReaderConfig {
            binary: PathBuf::from("/bin/true"),
            hooks_root,
            gateway_origin: DEFAULT_GATEWAY_ORIGIN.to_string(),
            grant_issuer: Some(grant_issuer),
        };

        for limit_turns in [20usize, 1usize] {
            let mut cursor: Option<PactPageCursor> = None;
            let mut giant_counts: HashMap<u64, usize> = HashMap::new();
            let mut helper_counts: HashMap<u64, usize> = HashMap::new();
            let mut pages = 0usize;
            loop {
                let page = fetch_pact_turns_page(
                    &cfg,
                    "a_nested",
                    "s_nested",
                    limit_turns,
                    cursor.as_ref(),
                    &SeamContext::default(),
                )
                .await
                .expect("nested helper page");
                pages += 1;
                assert!(pages <= 50, "pagination loop did not terminate");
                for turn in &page.turns {
                    let tid = turn["turnId"].as_str().unwrap_or("");
                    for seq in collect_turn_piece_seqs(turn) {
                        if tid == "turn-giant-a" {
                            *giant_counts.entry(seq).or_insert(0) += 1;
                        } else if tid == "turn-helper-b" {
                            *helper_counts.entry(seq).or_insert(0) += 1;
                        } else {
                            panic!("unexpected turnId: {tid}");
                        }
                    }
                }
                if !page.has_more {
                    break;
                }
                cursor = page.next_cursor;
            }
            for seq in 1..600u64 {
                assert_eq!(
                    giant_counts.get(&seq).copied().unwrap_or(0),
                    1,
                    "limit={limit_turns}: giant turn pieceSeq {seq} must appear exactly once"
                );
            }
            for seq in 1..=2u64 {
                assert_eq!(
                    helper_counts.get(&seq).copied().unwrap_or(0),
                    1,
                    "limit={limit_turns}: nested helper pieceSeq {seq} must appear exactly once"
                );
            }
        }
        server_task.abort();
    }
}
