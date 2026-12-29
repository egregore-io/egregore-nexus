//! Non-blocking pre-session harness model catalog (`harness.models`).
//!
//! Serves cached model lists per `(harness, version, account)` immediately without delaying
//! page load or spawning foreground processes. Cold or stale entries trigger a single-flight
//! background refresh while returning immediately with `refreshing: true`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use nexus_contracts::ContractError;
use nexus_harness_core::{
    resolve_harness_executable_in_context_with_roots,
    resolve_opencode_executable_in_context_with_roots, resolve_windows_cmd_launch_spec,
    HostUserRoots,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::harness_availability::{HarnessAvailabilityEntry, HarnessSignedInState};
use crate::daemon::AppState;

const CACHE_FILENAME: &str = "harness-models-cache.json";
const CACHE_SCHEMA_VERSION: u32 = 2;
const MAX_OPENCODE_MODELS_JSON_BYTES: u64 = 16 * 1024 * 1024;
const CACHE_FRESH_TTL_MS: i64 = 15 * 60 * 1000;
const FAILED_PROBE_BACKOFF_MS: i64 = 30_000;
const PROBE_TIMEOUT: Duration = Duration::from_secs(12);
const HOST_ACCOUNT_KEY: &str = "host";

/// Canonical effort ordering from lowest to highest.
const CANONICAL_EFFORT_ORDER: &[&str] = &["minimal", "low", "medium", "high", "xhigh", "max"];

/// Preferred free OpenCode model when present in the discovered catalog.
const OPENCODE_PREFERRED_FREE_MODEL: &str = "opencode/big-pickle";

/// Request payload for daemon IPC `"harness.models"` and `GET /api/v1/harnesses/:kind/models`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessModelsRequest {
    pub kind: String,
    #[serde(default)]
    pub refresh: bool,
}

/// Authoritative availability status for a harness's pre-session model list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessModelsStatus {
    Ok,
    NotInstalled,
    SignInRequired,
    Unsupported,
    Unavailable,
}

/// One selectable model entry in a pre-session harness catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessModelOption {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_sign_in: Option<bool>,
    #[serde(default)]
    pub efforts: Vec<String>,
    pub default_effort: Option<String>,
}

/// Response payload for daemon IPC `"harness.models"` and `GET /api/v1/harnesses/:kind/models`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessModelsResponse {
    pub kind: String,
    pub version: Option<String>,
    pub status: HarnessModelsStatus,
    pub refreshing: bool,
    pub checked_at_ms: i64,
    pub cached_at_ms: Option<i64>,
    pub default_model: Option<String>,
    pub default_effort: Option<String>,
    pub suggested_model: Option<String>,
    #[serde(default)]
    pub suggested_by_provider: BTreeMap<String, String>,
    pub models: Vec<HarnessModelOption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedHarnessModelsEntry {
    kind: String,
    version: String,
    account_key: String,
    cached_at_ms: i64,
    default_model: Option<String>,
    default_effort: Option<String>,
    suggested_model: Option<String>,
    #[serde(default)]
    suggested_by_provider: BTreeMap<String, String>,
    models: Vec<HarnessModelOption>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DiskHarnessModelsCache {
    schema_version: u32,
    #[serde(default)]
    entries: BTreeMap<String, CachedHarnessModelsEntry>,
}

#[derive(Default)]
struct MemoryModelsCache {
    loaded_paths: HashSet<PathBuf>,
    entries_by_path: HashMap<PathBuf, BTreeMap<String, CachedHarnessModelsEntry>>,
    in_flight: HashSet<String>,
    failed_at_ms: HashMap<String, i64>,
}

fn memory_cache() -> &'static Mutex<MemoryModelsCache> {
    static CACHE: OnceLock<Mutex<MemoryModelsCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(MemoryModelsCache::default()))
}

fn cache_file_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join("runtime").join(CACHE_FILENAME)
}

fn cache_key(kind: &str, version: Option<&str>, account_key: &str) -> String {
    let ver = version
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or("unknown");
    format!("{kind}:{ver}:{account_key}")
}

fn canonical_models_kind(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "claude" | "claude-code" => Some("claude"),
        "codex" => Some("codex"),
        "agy" | "antigravity" => Some("agy"),
        "opencode" => Some("opencode"),
        "hermes" => Some("hermes"),
        "pi" => Some("pi"),
        _ => None,
    }
}

fn supports_prelaunch_catalog(kind: &str) -> bool {
    matches!(kind, "opencode" | "agy" | "claude" | "codex")
}

/// Sort effort tokens from lowest to highest (`minimal` -> `low` -> `medium` -> `high` -> `xhigh` -> `max`),
/// deduplicating while preserving any non-standard effort names after canonical ones.
pub fn sort_efforts_low_to_high(efforts: Vec<String>) -> Vec<String> {
    let mut canonical: Vec<(usize, String)> = Vec::new();
    let mut custom: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for raw in efforts {
        let token = raw.trim().to_ascii_lowercase();
        if token.is_empty() || !seen.insert(token.clone()) {
            continue;
        }
        if let Some(pos) = CANONICAL_EFFORT_ORDER.iter().position(|c| *c == token) {
            canonical.push((pos, token));
        } else {
            custom.push(token);
        }
    }
    canonical.sort_by_key(|(pos, _)| *pos);
    let mut out: Vec<String> = canonical.into_iter().map(|(_, t)| t).collect();
    out.extend(custom);
    out
}

fn load_disk_cache(path: &Path) -> BTreeMap<String, CachedHarnessModelsEntry> {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    let Ok(parsed) = serde_json::from_str::<DiskHarnessModelsCache>(&raw) else {
        return BTreeMap::new();
    };
    if parsed.schema_version != CACHE_SCHEMA_VERSION {
        return BTreeMap::new();
    }
    parsed.entries
}

static DISK_WRITE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

fn disk_write_lock() -> &'static Mutex<()> {
    DISK_WRITE_LOCK.get_or_init(|| Mutex::new(()))
}

fn save_disk_cache(path: &Path, entries: &BTreeMap<String, CachedHarnessModelsEntry>) {
    if let Some(parent) = path.parent() {
        if std::fs::create_dir_all(parent).is_err() {
            return;
        }
    }
    let payload = DiskHarnessModelsCache {
        schema_version: CACHE_SCHEMA_VERSION,
        entries: entries.clone(),
    };
    let Ok(bytes) = serde_json::to_vec_pretty(&payload) else {
        return;
    };
    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.tmp.{}.{seq}", std::process::id()));
    if std::fs::write(&tmp, &bytes).is_err() {
        return;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    if std::fs::rename(&tmp, path).is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

fn read_cached_entry(path: &Path, key: &str) -> Option<CachedHarnessModelsEntry> {
    let mut guard = memory_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if guard.loaded_paths.insert(path.to_path_buf()) {
        let disk = load_disk_cache(path);
        guard.entries_by_path.insert(path.to_path_buf(), disk);
    }
    guard
        .entries_by_path
        .get(path)
        .and_then(|map| map.get(key))
        .cloned()
}

fn write_cached_entry(path: &Path, key: String, entry: CachedHarnessModelsEntry) {
    {
        let mut guard = memory_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.loaded_paths.insert(path.to_path_buf()) {
            let disk = load_disk_cache(path);
            guard.entries_by_path.insert(path.to_path_buf(), disk);
        }
        guard
            .entries_by_path
            .entry(path.to_path_buf())
            .or_default()
            .insert(key.clone(), entry);
        guard.failed_at_ms.remove(&key);
    }
    // Serialize disk writes and re-snapshot the latest in-memory map under the write lock
    // so concurrent refreshes cannot collide on temp files or overwrite newer entries with older ones.
    let _disk_guard = disk_write_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let latest_snapshot = {
        let guard = memory_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.entries_by_path.get(path).cloned().unwrap_or_default()
    };
    save_disk_cache(path, &latest_snapshot);
}

fn is_in_flight(flight_key: &str) -> bool {
    memory_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .in_flight
        .contains(flight_key)
}

fn recently_failed(flight_key: &str, now_ms: i64) -> bool {
    memory_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .failed_at_ms
        .get(flight_key)
        .is_some_and(|failed_at| now_ms.saturating_sub(*failed_at) < FAILED_PROBE_BACKOFF_MS)
}

fn try_claim_in_flight(flight_key: &str) -> bool {
    memory_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .in_flight
        .insert(flight_key.to_string())
}

fn release_in_flight(flight_key: &str, failed_at_ms: Option<i64>) {
    let mut guard = memory_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.in_flight.remove(flight_key);
    if let Some(ts) = failed_at_ms {
        guard.failed_at_ms.insert(flight_key.to_string(), ts);
    }
}

/// Clear all cached pre-session harness model lists (e.g. after install, sign-in, or tests).
pub fn invalidate_harness_models_cache(nexus_home: &Path) {
    let path = cache_file_path(nexus_home);
    let mut guard = memory_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.entries_by_path.remove(&path);
    guard.loaded_paths.remove(&path);
    guard.failed_at_ms.clear();
}

/// Format a human-readable model label from an OpenCode model slug (e.g. `"big-pickle"` -> `"Big Pickle"`).
pub fn format_opencode_model_name(slug: &str) -> String {
    let trimmed = slug.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let is_free_suffix = trimmed.ends_with("-free");
    let core = trimmed.strip_suffix("-free").unwrap_or(trimmed);
    let mut parts = Vec::new();
    for part in core.split(['-', '_']) {
        if part.is_empty() {
            continue;
        }
        let lower = part.to_ascii_lowercase();
        let formatted = match lower.as_str() {
            "deepseek" => "DeepSeek".to_string(),
            "gpt" => "GPT".to_string(),
            "vl" => "VL".to_string(),
            "ai" => "AI".to_string(),
            "glm" => "GLM".to_string(),
            "qwen" => "Qwen".to_string(),
            "o1" | "o3" | "o4" => lower,
            _ if lower.starts_with('v')
                && lower.len() > 1
                && lower.as_bytes()[1].is_ascii_digit() =>
            {
                lower
            }
            _ => {
                let mut chars = part.chars();
                match chars.next() {
                    Some(first) => {
                        let mut s = first.to_uppercase().to_string();
                        s.push_str(chars.as_str());
                        s
                    }
                    None => String::new(),
                }
            }
        };
        parts.push(formatted);
    }
    let mut label = parts.join(" ");
    if is_free_suffix && !label.is_empty() {
        label.push_str(" (Free)");
    }
    if label.is_empty() {
        trimmed.to_string()
    } else {
        label
    }
}

fn is_opencode_free_model(provider: &str, slug: &str) -> bool {
    if !provider.eq_ignore_ascii_case("opencode") && !provider.eq_ignore_ascii_case("opencode-go") {
        return false;
    }
    let lower = slug.to_ascii_lowercase();
    lower == "big-pickle" || lower.ends_with("-free") || lower.contains("-free-")
}

/// Optional per-model metadata passively read from OpenCode's local cached `models.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenCodeCatalogMeta {
    pub name: Option<String>,
    pub tool_call: Option<bool>,
    pub text_chat: Option<bool>,
    pub status: Option<String>,
    pub experimental: bool,
    pub release_date: Option<String>,
    pub free_by_cost: Option<bool>,
}

/// Map keyed by canonical `"<provider>/<slug>"` (lowercased) -> catalog metadata.
pub type OpenCodeCatalogIndex = HashMap<String, OpenCodeCatalogMeta>;

fn parse_opencode_models_catalog_json(raw: &str) -> OpenCodeCatalogIndex {
    let mut index = OpenCodeCatalogIndex::new();
    let Ok(root) = serde_json::from_str::<serde_json::Value>(raw) else {
        return index;
    };
    let Some(providers) = root.as_object() else {
        return index;
    };
    for (provider_id, provider_val) in providers {
        let Some(models_obj) = provider_val
            .get("models")
            .and_then(serde_json::Value::as_object)
        else {
            continue;
        };
        let provider_lower = provider_id.trim().to_ascii_lowercase();
        for (model_key, model_val) in models_obj {
            let slug = model_val
                .get("id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(model_key.as_str());
            let key = format!("{provider_lower}/{}", slug.to_ascii_lowercase());
            let name = model_val
                .get("name")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let tool_call = model_val
                .get("tool_call")
                .and_then(serde_json::Value::as_bool);
            let text_chat = model_val.get("modalities").map(|m| {
                let has_text = |arr: Option<&Vec<serde_json::Value>>| {
                    arr.is_some_and(|items| {
                        items
                            .iter()
                            .filter_map(serde_json::Value::as_str)
                            .any(|t| t.eq_ignore_ascii_case("text"))
                    })
                };
                let input_ok = has_text(m.get("input").and_then(serde_json::Value::as_array));
                let output_ok = has_text(m.get("output").and_then(serde_json::Value::as_array));
                input_ok && output_ok
            });
            let status = model_val
                .get("status")
                .and_then(serde_json::Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty());
            let experimental = model_val
                .get("experimental")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let release_date = model_val
                .get("release_date")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let free_by_cost = model_val.get("cost").and_then(|c| {
                let input = c.get("input").and_then(serde_json::Value::as_f64)?;
                let output = c.get("output").and_then(serde_json::Value::as_f64)?;
                Some(input == 0.0 && output == 0.0)
            });
            index.insert(
                key,
                OpenCodeCatalogMeta {
                    name,
                    tool_call,
                    text_chat,
                    status,
                    experimental,
                    release_date,
                    free_by_cost,
                },
            );
        }
    }
    index
}

fn load_opencode_models_catalog_index(roots: &HostUserRoots) -> OpenCodeCatalogIndex {
    let mut candidates = Vec::new();
    if let Ok(xdg_cache) = std::env::var("XDG_CACHE_HOME") {
        if !xdg_cache.trim().is_empty() {
            candidates.push(
                PathBuf::from(xdg_cache)
                    .join("opencode")
                    .join("models.json"),
            );
        }
    }
    if let Some(home) = roots.home.as_ref() {
        candidates.push(home.join(".cache").join("opencode").join("models.json"));
    }
    if let Some(profile) = roots.user_profile.as_ref() {
        candidates.push(profile.join(".cache").join("opencode").join("models.json"));
    }
    if let Some(local_app_data) = roots.local_app_data.as_ref() {
        candidates.push(local_app_data.join("opencode").join("models.json"));
    }
    for path in candidates {
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        if !meta.is_file() || meta.len() > MAX_OPENCODE_MODELS_JSON_BYTES {
            continue;
        }
        if let Ok(raw) = std::fs::read_to_string(&path) {
            let index = parse_opencode_models_catalog_json(&raw);
            if !index.is_empty() {
                return index;
            }
        }
    }
    OpenCodeCatalogIndex::new()
}

fn is_disallowed_suggestion_slug(slug: &str, name: &str) -> bool {
    let lower_slug = slug.to_ascii_lowercase();
    let lower_name = name.to_ascii_lowercase();
    let tokens: Vec<&str> = lower_slug
        .split(['-', '_', '/', '.', ':', ' '])
        .filter(|t| !t.is_empty())
        .collect();
    let name_tokens: Vec<&str> = lower_name
        .split(['-', '_', '/', '.', ':', ' ', '(', ')'])
        .filter(|t| !t.is_empty())
        .collect();
    let bad_tokens = [
        "preview",
        "alpha",
        "beta",
        "exp",
        "experimental",
        "nightly",
        "canary",
        "contributor",
        "embed",
        "embedding",
        "embeddings",
        "tts",
        "whisper",
        "transcribe",
        "transcription",
        "realtime",
        "audio",
        "speech",
        "image",
        "imagen",
        "sora",
        "veo",
        "moderation",
        "rerank",
        "ocr",
        "deprecated",
    ];
    if tokens.iter().any(|t| bad_tokens.contains(t))
        || name_tokens.iter().any(|t| bad_tokens.contains(t))
    {
        return true;
    }
    lower_slug.contains("dall-e") || lower_slug.contains("text-embedding")
}

fn is_budget_or_fast_tier_slug(slug: &str) -> bool {
    let lower = slug.to_ascii_lowercase();
    lower.split(['-', '_', '/', '.', ':']).any(|tok| {
        matches!(
            tok,
            "mini" | "nano" | "flash" | "lite" | "haiku" | "fast" | "small"
        )
    })
}

/// Deterministically choose one chat+tool-capable default model per signed-in OpenCode provider.
///
/// Rules:
/// - Must be a chat model that supports tool calls (excluding image, speech, embedding, preview,
///   alpha, beta, experimental, and deprecated models).
/// - For `opencode` and `opencode-go`, suggests a paid (non-free) model unlocked by sign-in rather
///   than Big Pickle or free-tier models; if only free models exist, the provider is omitted so
///   `suggestedModel` remains the free fallback.
/// - Providers with no fitting signed-in model are omitted.
/// - Same input always produces the exact same choice, guaranteed to be an `id` in `models`.
pub fn compute_opencode_suggested_by_provider(
    models: &[HarnessModelOption],
    catalog: Option<&OpenCodeCatalogIndex>,
) -> BTreeMap<String, String> {
    let mut by_provider: BTreeMap<
        String,
        Vec<(&HarnessModelOption, Option<&OpenCodeCatalogMeta>)>,
    > = BTreeMap::new();

    for model in models {
        if model.requires_sign_in == Some(true) {
            continue;
        }
        let Some(provider) = model
            .provider
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        else {
            continue;
        };
        let slug = model
            .id
            .split_once('/')
            .map(|(_, s)| s)
            .unwrap_or(model.id.as_str());
        let meta = catalog.and_then(|idx| idx.get(&model.id.to_ascii_lowercase()));

        if is_disallowed_suggestion_slug(slug, &model.name) {
            continue;
        }
        if let Some(m) = meta {
            if m.tool_call != Some(true) {
                continue;
            }
            if m.text_chat == Some(false) {
                continue;
            }
            if m.experimental {
                continue;
            }
            if matches!(
                m.status.as_deref(),
                Some("deprecated" | "alpha" | "beta" | "preview")
            ) {
                continue;
            }
        }
        let is_opencode_owned = provider.eq_ignore_ascii_case("opencode")
            || provider.eq_ignore_ascii_case("opencode-go");
        if is_opencode_owned {
            let is_free = model.free == Some(true)
                || meta.and_then(|m| m.free_by_cost) == Some(true)
                || is_opencode_free_model(provider, slug);
            if is_free {
                continue;
            }
        }
        by_provider
            .entry(provider.to_string())
            .or_default()
            .push((model, meta));
    }

    let mut out = BTreeMap::new();
    for (provider, mut candidates) in by_provider {
        candidates.sort_by(|(a_model, a_meta), (b_model, b_meta)| {
            let a_slug = a_model
                .id
                .split_once('/')
                .map(|(_, s)| s)
                .unwrap_or(a_model.id.as_str());
            let b_slug = b_model
                .id
                .split_once('/')
                .map(|(_, s)| s)
                .unwrap_or(b_model.id.as_str());
            let a_tier = u8::from(is_budget_or_fast_tier_slug(a_slug));
            let b_tier = u8::from(is_budget_or_fast_tier_slug(b_slug));
            let a_date = a_meta.and_then(|m| m.release_date.as_deref()).unwrap_or("");
            let b_date = b_meta.and_then(|m| m.release_date.as_deref()).unwrap_or("");
            a_tier
                .cmp(&b_tier)
                .then_with(|| b_date.cmp(a_date))
                .then_with(|| a_model.id.cmp(&b_model.id))
        });
        if let Some((best, _)) = candidates.first() {
            out.insert(provider, best.id.clone());
        }
    }
    out
}

/// Parse stdout from `opencode models [--standalone]` with optional cached OpenCode catalog
/// metadata into structured model entries, a free `suggested_model`, and deterministic
/// `suggested_by_provider` choices.
pub fn parse_opencode_models_output_with_metadata(
    stdout: &str,
    catalog: Option<&OpenCodeCatalogIndex>,
) -> (
    Vec<HarnessModelOption>,
    Option<String>,
    BTreeMap<String, String>,
) {
    let mut models = Vec::new();
    let mut seen = HashSet::new();

    for raw_line in stdout.lines() {
        let line = raw_line.trim();
        if line.is_empty()
            || line.starts_with('{')
            || line.starts_with('}')
            || line.starts_with('[')
            || line.starts_with(']')
            || line.starts_with('"')
            || line.contains(char::is_whitespace)
        {
            continue;
        }
        let Some((provider, slug)) = line.split_once('/') else {
            continue;
        };
        if provider.is_empty()
            || slug.is_empty()
            || provider.contains(':')
            || !seen.insert(line.to_string())
        {
            continue;
        }
        let meta = catalog.and_then(|idx| idx.get(&line.to_ascii_lowercase()));
        let free = is_opencode_free_model(provider, slug)
            || ((provider.eq_ignore_ascii_case("opencode")
                || provider.eq_ignore_ascii_case("opencode-go"))
                && meta.and_then(|m| m.free_by_cost) == Some(true));
        let name = meta
            .and_then(|m| m.name.clone())
            .unwrap_or_else(|| format_opencode_model_name(slug));
        models.push(HarnessModelOption {
            id: line.to_string(),
            name,
            provider: Some(provider.to_string()),
            free: Some(free),
            // `opencode models` only lists free models + already-authenticated providers.
            requires_sign_in: Some(false),
            efforts: Vec::new(),
            default_effort: None,
        });
    }

    let suggested = pick_opencode_suggested_model(&models);
    let suggested_by_provider = compute_opencode_suggested_by_provider(&models, catalog);
    (models, suggested, suggested_by_provider)
}

/// Parse stdout from `opencode models [--standalone]` into structured model entries and
/// pick the suggested free model (guaranteed to appear in `models` when present).
pub fn parse_opencode_models_output(stdout: &str) -> (Vec<HarnessModelOption>, Option<String>) {
    let (models, suggested, _) = parse_opencode_models_output_with_metadata(stdout, None);
    (models, suggested)
}

/// Pick the suggested free OpenCode model, guaranteed to be an exact `id` inside `models`.
pub fn pick_opencode_suggested_model(models: &[HarnessModelOption]) -> Option<String> {
    if let Some(preferred) = models
        .iter()
        .find(|m| m.id == OPENCODE_PREFERRED_FREE_MODEL && m.free == Some(true))
    {
        return Some(preferred.id.clone());
    }
    models
        .iter()
        .find(|m| m.free == Some(true))
        .map(|m| m.id.clone())
}

/// Read an explicit `"model"` default from `opencode.json` if configured.
pub fn read_opencode_configured_default(roots: &HostUserRoots) -> Option<String> {
    let mut candidates = Vec::new();
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        if !xdg.trim().is_empty() {
            candidates.push(PathBuf::from(xdg).join("opencode").join("opencode.json"));
        }
    }
    if let Some(home) = roots.home.as_ref() {
        candidates.push(home.join(".config").join("opencode").join("opencode.json"));
    }
    if let Some(app_data) = roots.app_data.as_ref() {
        candidates.push(app_data.join("opencode").join("opencode.json"));
    }
    for path in candidates {
        let Ok(raw) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
            continue;
        };
        if let Some(model) = val
            .get("model")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|m| !m.is_empty())
        {
            return Some(model.to_string());
        }
    }
    None
}

/// Read explicit `model` and `model_reasoning_effort` defaults from `~/.codex/config.toml`
/// (or `$CODEX_HOME/config.toml`).
pub fn read_codex_configured_defaults(roots: &HostUserRoots) -> (Option<String>, Option<String>) {
    let mut candidates = Vec::new();
    if let Ok(codex_home) = std::env::var("CODEX_HOME") {
        if !codex_home.trim().is_empty() {
            candidates.push(PathBuf::from(codex_home).join("config.toml"));
        }
    }
    if let Some(home) = roots.home.as_ref() {
        candidates.push(home.join(".codex").join("config.toml"));
    }
    for path in candidates {
        let Ok(raw) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Ok(doc) = raw.parse::<toml::Table>() else {
            continue;
        };
        let model = doc
            .get("model")
            .and_then(toml::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let effort = doc
            .get("model_reasoning_effort")
            .and_then(toml::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        if model.is_some() || effort.is_some() {
            return (model, effort);
        }
    }
    (None, None)
}

/// Convert folded Antigravity `ModelCatalog` into pre-session `HarnessModelOption` entries
/// with efforts sorted low -> high.
pub fn agy_catalog_to_options(
    catalog: &nexus_harness_antigravity::native::model_selection::ModelCatalog,
) -> Vec<HarnessModelOption> {
    let json = catalog.json();
    let Some(options) = json.get("options").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    options
        .iter()
        .filter_map(|item| {
            let id = item.get("modelId")?.as_str()?.trim();
            let name = item.get("name")?.as_str()?.trim();
            if id.is_empty() || name.is_empty() {
                return None;
            }
            let raw_efforts: Vec<String> = item
                .get("efforts")
                .and_then(serde_json::Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            Some(HarnessModelOption {
                id: id.to_string(),
                name: name.to_string(),
                provider: Some("google".to_string()),
                free: Some(false),
                requires_sign_in: Some(false),
                efforts: sort_efforts_low_to_high(raw_efforts),
                default_effort: None,
            })
        })
        .collect()
}

/// Convert a cached Claude `ModelCatalog` into pre-session `HarnessModelOption` entries
/// with efforts sorted low -> high.
pub fn claude_catalog_to_options(
    catalog: &nexus_harness_claude::native::model_catalog::ModelCatalog,
) -> Vec<HarnessModelOption> {
    catalog
        .options
        .iter()
        .map(|opt| HarnessModelOption {
            id: opt.model_id.clone(),
            name: opt.name.clone(),
            provider: Some("anthropic".to_string()),
            free: Some(false),
            requires_sign_in: Some(false),
            efforts: sort_efforts_low_to_high(opt.efforts.clone()),
            default_effort: None,
        })
        .collect()
}

/// Parse one Codex `model/list` `data` array into pre-session `HarnessModelOption` entries,
/// sorting efforts low -> high and preserving per-model `defaultReasoningEffort` when reported.
pub fn parse_codex_model_list_data(data: &[serde_json::Value]) -> Vec<HarnessModelOption> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for entry in data {
        if entry
            .get("hidden")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            continue;
        }
        let Some(model_id) = entry
            .get("model")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if !seen.insert(model_id.to_string()) {
            continue;
        }
        let name = entry
            .get("displayName")
            .or_else(|| entry.get("display_name"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(model_id);
        let raw_efforts: Vec<String> = entry
            .get("supportedReasoningEfforts")
            .or_else(|| entry.get("supported_reasoning_efforts"))
            .and_then(serde_json::Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        item.get("reasoningEffort")
                            .or_else(|| item.get("reasoning_effort"))
                            .and_then(serde_json::Value::as_str)
                            .or_else(|| item.as_str())
                            .map(str::to_string)
                    })
                    .collect()
            })
            .unwrap_or_default();
        let efforts = sort_efforts_low_to_high(raw_efforts);
        let default_effort = entry
            .get("defaultReasoningEffort")
            .or_else(|| entry.get("default_reasoning_effort"))
            .and_then(serde_json::Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty() && (efforts.is_empty() || efforts.iter().any(|e| e == s)));
        out.push(HarnessModelOption {
            id: model_id.to_string(),
            name: name.to_string(),
            provider: Some("openai".to_string()),
            free: Some(false),
            requires_sign_in: Some(false),
            efforts,
            default_effort,
        });
    }
    out
}

fn configure_hidden_background_command(cmd: &mut tokio::process::Command) {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
}

async fn run_opencode_models_probe(
    env: &[(String, String)],
    roots: &HostUserRoots,
) -> Option<CachedHarnessModelsEntry> {
    let exe_str = resolve_opencode_executable_in_context_with_roots(None, env, roots).ok()?;

    let run_with_args = |args: Vec<String>| {
        let exe_str = exe_str.clone();
        async move {
            let launch_spec =
                resolve_windows_cmd_launch_spec(&exe_str, &args, None, &[], cfg!(windows)).ok()?;
            let mut cmd =
                tokio::process::Command::from(nexus_harness_core::build_std_command(&launch_spec));
            configure_hidden_background_command(&mut cmd);
            tokio::time::timeout(PROBE_TIMEOUT, cmd.output())
                .await
                .ok()?
                .ok()
        }
    };

    let output = match run_with_args(vec!["models".into(), "--standalone".into()]).await {
        Some(out) if out.status.success() => out,
        _ => {
            let fallback = run_with_args(vec!["models".into()]).await?;
            if !fallback.status.success() {
                return None;
            }
            fallback
        }
    };
    let stdout = std::str::from_utf8(&output.stdout).ok()?;
    let catalog = load_opencode_models_catalog_index(roots);
    let catalog_ref = (!catalog.is_empty()).then_some(&catalog);
    let (models, suggested_model, suggested_by_provider) =
        parse_opencode_models_output_with_metadata(stdout, catalog_ref);
    if models.is_empty() {
        return None;
    }
    let default_model = read_opencode_configured_default(roots);
    Some(CachedHarnessModelsEntry {
        kind: "opencode".to_string(),
        version: String::new(),
        account_key: HOST_ACCOUNT_KEY.to_string(),
        cached_at_ms: nexus_common::now(),
        default_model,
        default_effort: None,
        suggested_model,
        suggested_by_provider,
        models,
    })
}

async fn run_agy_models_probe() -> Option<CachedHarnessModelsEntry> {
    let catalog = nexus_harness_antigravity::native::model_selection::discover().await?;
    let models = agy_catalog_to_options(&catalog);
    if models.is_empty() {
        return None;
    }
    Some(CachedHarnessModelsEntry {
        kind: "agy".to_string(),
        version: String::new(),
        account_key: HOST_ACCOUNT_KEY.to_string(),
        cached_at_ms: nexus_common::now(),
        default_model: None,
        default_effort: None,
        suggested_model: None,
        suggested_by_provider: BTreeMap::new(),
        models,
    })
}

fn fresh_claude_disk_cache_entry(
    cache: &nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache,
    version: &str,
    account_key: &str,
    now_ms: i64,
    force_refresh: bool,
) -> Option<CachedHarnessModelsEntry> {
    if force_refresh {
        return None;
    }
    let wanted = nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::cache_key(
        version,
        account_key,
    );
    let entry = cache.entries_snapshot().into_iter().find(|e| {
        nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::cache_key(
            &e.claude_version,
            &e.account_key,
        ) == wanted
    })?;
    if now_ms.saturating_sub(entry.fetched_at_ms) >= CACHE_FRESH_TTL_MS {
        return None;
    }
    let models = claude_catalog_to_options(&entry.catalog);
    if models.is_empty() {
        return None;
    }
    Some(CachedHarnessModelsEntry {
        kind: "claude".to_string(),
        version: version.to_string(),
        account_key: account_key.to_string(),
        cached_at_ms: entry.fetched_at_ms,
        default_model: None,
        default_effort: None,
        suggested_model: None,
        suggested_by_provider: BTreeMap::new(),
        models,
    })
}

async fn run_claude_models_probe(
    nexus_home: &Path,
    version: Option<&str>,
    account_key: &str,
    force_refresh: bool,
) -> Option<CachedHarnessModelsEntry> {
    let cache = nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::load_or_new(
        nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::default_path(nexus_home),
    );
    let now_ms = nexus_common::now();
    if let Some(ver) = version {
        if let Some(fresh) =
            fresh_claude_disk_cache_entry(&cache, ver, account_key, now_ms, force_refresh)
        {
            return Some(fresh);
        }
    }
    let ctx = nexus_harness_claude::native::model_catalog::ClaudeProbeContext::default();
    let (resolved_ver, catalog) = if force_refresh {
        cache.refresh(&ctx, account_key).await.ok()?
    } else {
        let should_refresh = version.is_some_and(|ver| {
            let wanted = nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::cache_key(
                ver,
                account_key,
            );
            cache.entries_snapshot().into_iter().any(|e| {
                nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::cache_key(
                    &e.claude_version,
                    &e.account_key,
                ) == wanted
                    && now_ms.saturating_sub(e.fetched_at_ms) >= CACHE_FRESH_TTL_MS
            })
        });
        if should_refresh {
            cache.refresh(&ctx, account_key).await.ok()?
        } else {
            cache.get_or_discover(&ctx, version, account_key).await?
        }
    };
    let models = claude_catalog_to_options(&catalog);
    if models.is_empty() {
        return None;
    }
    Some(CachedHarnessModelsEntry {
        kind: "claude".to_string(),
        version: resolved_ver,
        account_key: account_key.to_string(),
        cached_at_ms: nexus_common::now(),
        default_model: None,
        default_effort: None,
        suggested_model: None,
        suggested_by_provider: BTreeMap::new(),
        models,
    })
}

async fn run_codex_models_probe(
    env: &[(String, String)],
    roots: &HostUserRoots,
) -> Option<CachedHarnessModelsEntry> {
    let exe = resolve_harness_executable_in_context_with_roots("codex", None, env, roots).ok()?;
    let args = vec!["app-server".to_string()];
    let launch_spec =
        resolve_windows_cmd_launch_spec(&exe.to_string_lossy(), &args, None, &[], cfg!(windows))
            .ok()?;
    let mut cmd =
        tokio::process::Command::from(nexus_harness_core::build_std_command(&launch_spec));
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let mut child = cmd.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let stdout = child.stdout.take()?;
    let mut reader = BufReader::new(stdout).lines();

    let probe = async {
        let init_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": { "name": "nexus", "version": env!("CARGO_PKG_VERSION") },
                "capabilities": {}
            }
        });
        stdin
            .write_all(format!("{init_req}\n").as_bytes())
            .await
            .ok()?;
        stdin.flush().await.ok()?;

        // Wait for initialize response (id == 1).
        loop {
            let line = reader.next_line().await.ok()??;
            let Ok(msg) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            if msg.get("id").and_then(serde_json::Value::as_i64) == Some(1) {
                if msg.get("error").is_some() {
                    return None;
                }
                break;
            }
        }

        let initialized = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "initialized",
            "params": {}
        });
        let list_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "model/list",
            "params": { "includeHidden": false, "limit": 100 }
        });
        stdin
            .write_all(format!("{initialized}\n{list_req}\n").as_bytes())
            .await
            .ok()?;
        stdin.flush().await.ok()?;

        loop {
            let line = reader.next_line().await.ok()??;
            let Ok(msg) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            if msg.get("id").and_then(serde_json::Value::as_i64) == Some(2) {
                if msg.get("error").is_some() {
                    return None;
                }
                let data = msg
                    .get("result")
                    .and_then(|r| r.get("data"))
                    .and_then(serde_json::Value::as_array)?;
                let models = parse_codex_model_list_data(data);
                if models.is_empty() {
                    return None;
                }
                return Some(models);
            }
        }
    };

    let models = tokio::time::timeout(PROBE_TIMEOUT, probe).await.ok()??;
    let _ = child.kill().await;
    let (default_model, default_effort) = read_codex_configured_defaults(roots);
    Some(CachedHarnessModelsEntry {
        kind: "codex".to_string(),
        version: String::new(),
        account_key: HOST_ACCOUNT_KEY.to_string(),
        cached_at_ms: nexus_common::now(),
        default_model,
        default_effort,
        suggested_model: None,
        suggested_by_provider: BTreeMap::new(),
        models,
    })
}

fn spawn_background_models_refresh(
    nexus_home: PathBuf,
    kind: &'static str,
    version: Option<String>,
    account_key: String,
    env: Vec<(String, String)>,
    force_refresh: bool,
) -> bool {
    let key = cache_key(kind, version.as_deref(), &account_key);
    let cache_path = cache_file_path(&nexus_home);
    let flight_key = format!("{}::{}", cache_path.display(), key);
    if !try_claim_in_flight(&flight_key) {
        return true;
    }

    tokio::spawn(async move {
        let roots = HostUserRoots::from_process_env();
        let probed = match kind {
            "opencode" => run_opencode_models_probe(&env, &roots).await,
            "agy" => run_agy_models_probe().await,
            "claude" => {
                run_claude_models_probe(
                    &nexus_home,
                    version.as_deref(),
                    &account_key,
                    force_refresh,
                )
                .await
            }
            "codex" => run_codex_models_probe(&env, &roots).await,
            _ => None,
        };
        match probed {
            Some(mut entry) => {
                entry.kind = kind.to_string();
                if entry.version.is_empty() {
                    entry.version = version.unwrap_or_else(|| "unknown".to_string());
                }
                entry.account_key = account_key;
                write_cached_entry(&cache_path, key, entry);
                release_in_flight(&flight_key, None);
            }
            None => {
                release_in_flight(&flight_key, Some(nexus_common::now()));
            }
        }
    });
    true
}

/// Opportunistically pre-warm OpenCode's pre-session model cache in the background when
/// availability sees OpenCode is installed and cache is cold. Never blocks the caller.
pub(crate) fn prewarm_opencode_models_if_cold(
    nexus_home: &Path,
    entry: &HarnessAvailabilityEntry,
    env: Vec<(String, String)>,
) {
    if !entry.installed || entry.kind != "opencode" {
        return;
    }
    let key = cache_key("opencode", entry.version.as_deref(), HOST_ACCOUNT_KEY);
    let path = cache_file_path(nexus_home);
    if read_cached_entry(&path, &key).is_some() {
        return;
    }
    let flight_key = format!("{}::{}", path.display(), key);
    let now_ms = nexus_common::now();
    if is_in_flight(&flight_key) || recently_failed(&flight_key, now_ms) {
        return;
    }
    spawn_background_models_refresh(
        nexus_home.to_path_buf(),
        "opencode",
        entry.version.clone(),
        HOST_ACCOUNT_KEY.to_string(),
        env,
        false,
    );
}

/// Look up any cached pre-session `HarnessModelOption` list for `(kind, version)` without
/// spawning a subprocess. Used for optional launch-time `agy` slug/effort resolution.
pub(crate) fn cached_models_for_harness(
    nexus_home: &Path,
    kind: &str,
) -> Option<Vec<HarnessModelOption>> {
    let path = cache_file_path(nexus_home);
    let mut guard = memory_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if guard.loaded_paths.insert(path.clone()) {
        let disk = load_disk_cache(&path);
        guard.entries_by_path.insert(path.clone(), disk);
    }
    let prefix = format!("{kind}:");
    guard
        .entries_by_path
        .get(&path)?
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .max_by_key(|(_, entry)| entry.cached_at_ms)
        .map(|(_, entry)| entry.models.clone())
}

impl AppState {
    /// Non-blocking pre-session model catalog lookup for one harness (`harness.models`).
    pub async fn harness_models(
        &self,
        req: HarnessModelsRequest,
    ) -> Result<HarnessModelsResponse, ContractError> {
        let now_ms = nexus_common::now();
        let raw_kind = req.kind.trim();
        if raw_kind.is_empty() {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "harness kind is required".into(),
            });
        }
        let Some(kind) = canonical_models_kind(raw_kind) else {
            return Ok(HarnessModelsResponse {
                kind: raw_kind.to_ascii_lowercase(),
                version: None,
                status: HarnessModelsStatus::Unsupported,
                refreshing: false,
                checked_at_ms: now_ms,
                cached_at_ms: None,
                default_model: None,
                default_effort: None,
                suggested_model: None,
                suggested_by_provider: BTreeMap::new(),
                models: Vec::new(),
            });
        };

        let availability = self.harness_availability().await?;
        let avail_entry = availability
            .harnesses
            .iter()
            .find(|entry| entry.kind == kind);

        if !supports_prelaunch_catalog(kind) {
            return Ok(HarnessModelsResponse {
                kind: kind.to_string(),
                version: avail_entry.and_then(|e| e.version.clone()),
                status: HarnessModelsStatus::Unsupported,
                refreshing: false,
                checked_at_ms: now_ms,
                cached_at_ms: None,
                default_model: None,
                default_effort: None,
                suggested_model: None,
                suggested_by_provider: BTreeMap::new(),
                models: Vec::new(),
            });
        }

        let Some(entry) = avail_entry else {
            return Ok(HarnessModelsResponse {
                kind: kind.to_string(),
                version: None,
                status: HarnessModelsStatus::NotInstalled,
                refreshing: false,
                checked_at_ms: now_ms,
                cached_at_ms: None,
                default_model: None,
                default_effort: None,
                suggested_model: None,
                suggested_by_provider: BTreeMap::new(),
                models: Vec::new(),
            });
        };

        if !entry.installed {
            return Ok(HarnessModelsResponse {
                kind: kind.to_string(),
                version: None,
                status: HarnessModelsStatus::NotInstalled,
                refreshing: false,
                checked_at_ms: now_ms,
                cached_at_ms: None,
                default_model: None,
                default_effort: None,
                suggested_model: None,
                suggested_by_provider: BTreeMap::new(),
                models: Vec::new(),
            });
        }

        if entry.signed_in_state == HarnessSignedInState::SignedOut && kind != "opencode" {
            return Ok(HarnessModelsResponse {
                kind: kind.to_string(),
                version: entry.version.clone(),
                status: HarnessModelsStatus::SignInRequired,
                refreshing: false,
                checked_at_ms: now_ms,
                cached_at_ms: None,
                default_model: None,
                default_effort: None,
                suggested_model: None,
                suggested_by_provider: BTreeMap::new(),
                models: Vec::new(),
            });
        }

        let nexus_home = PathBuf::from(self.nexus_home());
        let account_key = HOST_ACCOUNT_KEY.to_string();
        let key = cache_key(kind, entry.version.as_deref(), &account_key);
        let cache_path = cache_file_path(&nexus_home);
        let flight_key = format!("{}::{}", cache_path.display(), key);

        // Fast-path: check in-memory/disk cache, plus Claude's dedicated on-disk catalog cache.
        let mut cached = read_cached_entry(&cache_path, &key);
        if cached.is_none() && kind == "claude" {
            if let Some(ver) = entry.version.as_deref() {
                let claude_cache =
                    nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::load_or_new(
                        nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::default_path(
                            &nexus_home,
                        ),
                    );
                let wanted =
                    nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::cache_key(
                        ver,
                        &account_key,
                    );
                if let Some(found) = claude_cache.entries_snapshot().into_iter().find(|e| {
                    nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache::cache_key(
                        &e.claude_version,
                        &e.account_key,
                    ) == wanted
                }) {
                    let models = claude_catalog_to_options(&found.catalog);
                    if !models.is_empty() {
                        cached = Some(CachedHarnessModelsEntry {
                            kind: "claude".to_string(),
                            version: ver.to_string(),
                            account_key: account_key.clone(),
                            cached_at_ms: found.fetched_at_ms,
                            default_model: None,
                            default_effort: None,
                            suggested_model: None,
                            suggested_by_provider: BTreeMap::new(),
                            models,
                        });
                    }
                }
            }
        }

        let launch_env = super::harness_availability::daemon_launch_base_env();
        if let Some(hit) = cached {
            let stale = now_ms.saturating_sub(hit.cached_at_ms) >= CACHE_FRESH_TTL_MS;
            let refreshing = if req.refresh || stale {
                spawn_background_models_refresh(
                    nexus_home,
                    kind,
                    entry.version.clone(),
                    account_key,
                    launch_env,
                    true,
                )
            } else {
                is_in_flight(&flight_key)
            };
            return Ok(HarnessModelsResponse {
                kind: kind.to_string(),
                version: entry.version.clone(),
                status: HarnessModelsStatus::Ok,
                refreshing,
                checked_at_ms: now_ms,
                cached_at_ms: Some(hit.cached_at_ms),
                default_model: hit.default_model,
                default_effort: hit.default_effort,
                suggested_model: hit.suggested_model,
                suggested_by_provider: hit.suggested_by_provider,
                models: hit.models,
            });
        }

        // Cold cache: never block the request; start a single-flight background probe unless in backoff.
        let refreshing = if req.refresh || !recently_failed(&flight_key, now_ms) {
            spawn_background_models_refresh(
                nexus_home,
                kind,
                entry.version.clone(),
                account_key,
                launch_env,
                req.refresh,
            )
        } else {
            is_in_flight(&flight_key)
        };

        let (default_model, default_effort) = match kind {
            "opencode" => (
                read_opencode_configured_default(&HostUserRoots::from_process_env()),
                None,
            ),
            "codex" => read_codex_configured_defaults(&HostUserRoots::from_process_env()),
            _ => (None, None),
        };

        Ok(HarnessModelsResponse {
            kind: kind.to_string(),
            version: entry.version.clone(),
            status: HarnessModelsStatus::Unavailable,
            refreshing,
            checked_at_ms: now_ms,
            cached_at_ms: None,
            default_model,
            default_effort,
            suggested_model: None,
            suggested_by_provider: BTreeMap::new(),
            models: Vec::new(),
        })
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/harness_models.rs"]
mod tests;
