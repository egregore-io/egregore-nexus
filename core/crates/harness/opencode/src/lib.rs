//! OpenCode-owned native launch and resurrection policy.

pub mod fork;
pub mod hooks;
pub mod model_selection;
pub mod plugin_bridge;
pub mod plugin_files;
pub mod storage;
/// Self-contained native serve/attach launcher; bytes copied into each captured runtime.
pub const SERVE_SOURCE: &str = include_str!("serve.mjs");
/// The harness id OpenCode runtimes and their children are attributed under.
pub const HARNESS_ID: &str = "opencode";
/// Clear refusal shown when a headed terminal launch targets OpenCode 2 or newer.
pub const OPENCODE_HEADED_UNSUPPORTED_MESSAGE: &str =
    "OpenCode 2 cannot run in a terminal here yet. Start it without a terminal.";

/// Extract the major version number from `opencode --version` output.
pub fn parse_opencode_major_version(raw: &str) -> Option<u32> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    for token in trimmed.split(|c: char| c.is_whitespace() || c == ',' || c == ';') {
        let candidate = token
            .trim_start_matches(['v', 'V'])
            .trim_end_matches(|c: char| !c.is_ascii_alphanumeric() && c != '.' && c != '-');
        if let Some((major_str, rest)) = candidate.split_once('.') {
            if !major_str.is_empty()
                && major_str.bytes().all(|b| b.is_ascii_digit())
                && rest.bytes().next().is_some_and(|b| b.is_ascii_digit())
            {
                return major_str.parse::<u32>().ok();
            }
        }
    }
    None
}

const MAX_OPENCODE_PACKAGE_JSON_BYTES: u64 = 64 * 1024;
const MAX_OPENCODE_VERSION_FILE_BYTES: u64 = 64;

fn is_opencode_package_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    lower == "opencode"
        || lower == "opencode-ai"
        || lower.starts_with("opencode-")
        || lower.starts_with("@opencode/")
}

fn read_major_version_from_marker(path: &std::path::Path) -> Option<u32> {
    use std::io::Read;
    let meta = std::fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_OPENCODE_VERSION_FILE_BYTES {
        return None;
    }
    let file = std::fs::File::open(path).ok()?;
    let mut raw = Vec::new();
    file.take(MAX_OPENCODE_VERSION_FILE_BYTES + 1)
        .read_to_end(&mut raw)
        .ok()?;
    if raw.len() as u64 > MAX_OPENCODE_VERSION_FILE_BYTES {
        return None;
    }
    parse_opencode_major_version(std::str::from_utf8(&raw).ok()?)
}

fn read_major_version_from_package_json(path: &std::path::Path) -> Option<u32> {
    use std::io::Read;
    let meta = std::fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_OPENCODE_PACKAGE_JSON_BYTES {
        return None;
    }
    let file = std::fs::File::open(path).ok()?;
    let mut raw = Vec::new();
    file.take(MAX_OPENCODE_PACKAGE_JSON_BYTES + 1)
        .read_to_end(&mut raw)
        .ok()?;
    if raw.len() as u64 > MAX_OPENCODE_PACKAGE_JSON_BYTES {
        return None;
    }
    let doc: serde_json::Value = serde_json::from_slice(&raw).ok()?;
    let name = doc.get("name").and_then(serde_json::Value::as_str)?;
    if !is_opencode_package_name(name) {
        return None;
    }
    let version = doc.get("version").and_then(serde_json::Value::as_str)?;
    parse_opencode_major_version(version)
}

fn push_package_json_candidates(
    base_dir: &std::path::Path,
    candidates: &mut Vec<std::path::PathBuf>,
) {
    candidates.push(base_dir.join("package.json"));
    candidates.push(base_dir.join("node_modules/opencode-ai/package.json"));
    candidates.push(base_dir.join("node_modules/@opencode/cli/package.json"));
    if let Some(parent) = base_dir.parent() {
        candidates.push(parent.join("package.json"));
        candidates.push(parent.join("lib/node_modules/opencode-ai/package.json"));
        candidates.push(parent.join("lib/node_modules/@opencode/cli/package.json"));
        candidates.push(parent.join("node_modules/opencode-ai/package.json"));
        candidates.push(parent.join("node_modules/@opencode/cli/package.json"));
    }
}

/// Detect the OpenCode major version strictly from an adjacent `opencode.version` marker (written
/// by Lens on standalone downloads) or nearby `package.json` metadata without spawning the
/// executable. Checks all metadata for the resolved symlink target before any lexical fallback
/// directory. Returns `None` when unknown so callers proceed as before.
pub fn detect_opencode_major_version(bin: &std::path::Path) -> Option<u32> {
    let mut dirs = Vec::new();
    if let Ok(resolved) = std::fs::canonicalize(bin) {
        if let Some(dir) = resolved.parent().filter(|p| !p.as_os_str().is_empty()) {
            dirs.push(dir.to_path_buf());
        }
    }
    if let Some(dir) = bin.parent().filter(|p| !p.as_os_str().is_empty()) {
        if !dirs.iter().any(|existing| existing == dir) {
            dirs.push(dir.to_path_buf());
        }
    }
    for dir in &dirs {
        if let Some(major) = read_major_version_from_marker(&dir.join("opencode.version")) {
            return Some(major);
        }
        let mut candidates = Vec::new();
        push_package_json_candidates(dir, &mut candidates);
        for candidate in candidates {
            if let Some(major) = read_major_version_from_package_json(&candidate) {
                return Some(major);
            }
        }
    }
    None
}

/// Return `true` when the resolved OpenCode binary reports major version 2 or newer.
pub fn opencode_requires_headless_mode(bin: &std::path::Path) -> bool {
    detect_opencode_major_version(bin).is_some_and(|major| major >= 2)
}

use nexus_harness_core::{
    native_harness_program, Harness, HarnessError, HarnessHookCapabilities, HarnessMode,
    HeadedRuntimeKind, NativeProcessPlatform, NativeResumeEvidence, NativeResumePlan,
    NativeResumeStore, ResumeStyle,
};

/// Headed OpenCode integration through its native plugin bridge.
#[derive(Debug, Clone, Copy)]
pub struct OpenCodeHarness;

impl Harness for OpenCodeHarness {
    fn program(&self) -> &'static str {
        native_harness_program(self.agent_token(), NativeProcessPlatform::current())
            .expect("built-in harness has a native headed executable")
    }

    fn agent_token(&self) -> &'static str {
        "opencode"
    }

    fn headed_runtime_kind(&self) -> HeadedRuntimeKind {
        HeadedRuntimeKind::OpenCodePlugin
    }

    fn display_name(&self) -> &'static str {
        "OpenCode"
    }

    fn hook_capabilities(&self, mode: HarnessMode) -> HarnessHookCapabilities {
        hooks::opencode_hook_capabilities(mode)
    }

    fn has_native_thread_binding(&self) -> bool {
        true
    }

    fn resume_style(&self) -> ResumeStyle {
        ResumeStyle::Flag(&["-s"])
    }

    fn native_resume_plan(
        &self,
        evidence: NativeResumeEvidence<'_>,
    ) -> Result<NativeResumePlan, HarnessError> {
        let mut selected = None;
        for key in [
            evidence.binding_key,
            evidence.capsule_key,
            evidence.observed_key,
            evidence.legacy_key,
        ]
        .into_iter()
        .flatten()
        .filter(|key| !key.is_empty())
        {
            if selected.is_some_and(|selected| selected != key) {
                return Err(invalid_resume("conflicting stored native session ids"));
            }
            selected = Some(key);
        }
        let native_key =
            selected.ok_or_else(|| invalid_resume("missing stored native session id"))?;
        if evidence
            .requested_key
            .is_some_and(|requested| requested != native_key)
        {
            return Err(invalid_resume(
                "requested native session differs from the runtime's stored session",
            ));
        }
        Ok(NativeResumePlan {
            native_key: native_key.to_string(),
            argv: vec!["-s".to_string(), native_key.to_string()],
            store: NativeResumeStore::OriginalRuntime,
        })
    }

    fn capture_resurrection_key(
        &self,
        requested: Option<&str>,
        reported: Option<&str>,
    ) -> Result<Option<String>, HarnessError> {
        let ready_key = reported
            .filter(|key| !key.is_empty())
            .ok_or_else(|| invalid_resume("native readiness did not report a session id"))?;
        if requested.is_some_and(|requested| requested != ready_key) {
            return Err(invalid_resume(
                "native ready session differs from the requested session",
            ));
        }
        Ok(Some(ready_key.to_string()))
    }

    fn requested_native_resume_key<'a>(
        &self,
        args: &'a [String],
    ) -> Result<Option<&'a str>, HarnessError> {
        let mut selected = None;
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            if arg.starts_with("-s=") {
                return Err(invalid_resume("unsupported -s= syntax; use -s VALUE"));
            }
            let key = if arg == "--session" || arg == "-s" {
                let key = args
                    .next()
                    .ok_or_else(|| invalid_resume("explicit session flag has no value"))?
                    .as_str();
                if key.starts_with('-') {
                    return Err(invalid_resume(
                        "explicit session flag is followed by an option instead of a value",
                    ));
                }
                Some(key)
            } else {
                arg.strip_prefix("--session=")
            };
            if let Some(key) = key {
                if key.is_empty() {
                    return Err(invalid_resume("explicit session flag has an empty value"));
                }
                if selected.is_some_and(|selected| selected != key) {
                    return Err(invalid_resume("conflicting explicit native session ids"));
                }
                selected = Some(key);
            }
        }
        Ok(selected)
    }

    fn is_resume_or_reuse_tail(&self, args: &[String]) -> bool {
        args.iter().any(|arg| {
            matches!(
                arg.as_str(),
                "--session" | "-s" | "--continue" | "-c" | "continue"
            ) || arg.starts_with("--session=")
                || arg.starts_with("-s=")
        })
    }

    fn launch_spec(
        &self,
        _agent_root: &str,
        _session_id: &str,
        requested_cwd: Option<String>,
        _is_resume: bool,
    ) -> nexus_harness_core::HarnessLaunchSpec {
        let cwd = match requested_cwd {
            Some(ref d) if !d.trim().is_empty() => d.clone(),
            _ => neutral_non_nexus_fallback_cwd(),
        };
        nexus_harness_core::HarnessLaunchSpec {
            cwd,
            private_cwd: false,
            extra_args: Vec::new(),
        }
    }
}

/// Neutral fallback working directory when no workspace `cwd` is requested (T-1865 Slice 4).
/// Never falls back to `~/.nexus/agents/<id>` or any Nexus internal storage directory.
fn neutral_non_nexus_fallback_cwd() -> String {
    let nexus_home = nexus_common::resolve_nexus_home();
    for var in ["HOME", "USERPROFILE"] {
        if let Ok(val) = std::env::var(var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() && !std::path::Path::new(trimmed).starts_with(&nexus_home) {
                return trimmed.to_string();
            }
        }
    }
    std::env::temp_dir().to_string_lossy().into_owned()
}

fn invalid_resume(reason: &str) -> HarnessError {
    HarnessError::InvalidResume(format!(
        "cannot resume OpenCode: {reason}; refusing a fresh conversation"
    ))
}
