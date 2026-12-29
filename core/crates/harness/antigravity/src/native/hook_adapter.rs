//! Synchronous `PreToolUse` hook translator for headed Antigravity (`agy 1.6.1+`) (`T-1918`).
//!
//! Primary headed permission path: `agy`'s launch-local plugin `PreToolUse` command hook sends
//! each tool request to Nexus's `HookDecisionBroker` (`hook-decisions/hook-decisions.sock`) as
//! structured JSON. Nexus evaluates central policy (auto-approve, `nexus-bus` allowlist,
//! `settings.json` allow/deny rules, or an interactive Lens card) and replies with:
//! - `{"decision": "auto_approve"}` when approved by policy or operator;
//! - `{"decision": "deny", "reason": "..."}` when explicitly denied by operator;
//! - `{"fallback": true}` (empty hook stdout, exit 0) for interactive UI tools, safe in-workspace
//!   read-only tools, timeouts, or broker unavailability so `agy`'s native TUI remains authoritative.

use std::path::{Component, Path};
use std::sync::Arc;

use nexus_harness_core::{
    AcpMapping, DecisionCancelReason, ElicitationDecisionOutcome, HarnessHookRecord, HarnessMode,
    HookKind, PermissionDecisionOutcome, PermissionOptionKindSpec, PermissionOptionSpec,
    PermissionRequestRecord, SynchronousHookTranslator, TranslatedHookRequest,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Map, Value};

use crate::native::approval::agy_approval_options;

/// Maximum UTF-8 characters retained in human-facing titles/summaries.
const MAX_TITLE_CHARS: usize = 200;

/// Maximum UTF-8 characters retained for individual bounded `rawInput` string fields.
const MAX_RAW_INPUT_STR_CHARS: usize = 512;

/// Antigravity internal/interactive tools whose native TUI must stay untouched by `PreToolUse`.
const BYPASS_INTERACTIVE_TOOLS: &[&str] = &[
    "ask_user_question",
    "AskUserQuestion",
    "ask_question",
    "update_steps",
    "notify_user",
    "task_boundary",
];

/// Read-only inspection tools that bypass Lens prompting when every target path is strictly inside
/// `workspacePaths` and does not touch sensitive dotfiles/credentials.
const READ_ONLY_WORKSPACE_TOOLS: &[&str] = &[
    "read_file",
    "view_file",
    "view_file_outline",
    "view_code_item",
    "list_dir",
    "find_by_name",
    "grep_search",
    "read_terminal",
    "command_status",
];

/// Concrete [`SynchronousHookTranslator`] for headed Antigravity (`agy`) `PreToolUse` hooks.
#[derive(Debug, Clone, Copy, Default)]
pub struct AntigravitySynchronousHookTranslator;

/// Construct a shared [`SynchronousHookTranslator`] for Antigravity (`agy`).
pub fn antigravity_synchronous_hook_translator() -> Arc<dyn SynchronousHookTranslator> {
    Arc::new(AntigravitySynchronousHookTranslator)
}

impl SynchronousHookTranslator for AntigravitySynchronousHookTranslator {
    fn harness_id(&self) -> &'static str {
        crate::HARNESS_ID
    }

    fn translate_request(
        &self,
        event: &str,
        payload: &Value,
        session_id: &str,
        runtime_id: &str,
        request_id: &str,
        recorded_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Result<TranslatedHookRequest, String> {
        if event != "PreToolUse" {
            return Err(format!(
                "unsupported Antigravity synchronous hook event '{event}'"
            ));
        }

        let tool_call = payload
            .get("toolCall")
            .or_else(|| payload.get("tool_call"))
            .and_then(Value::as_object)
            .ok_or_else(|| "PreToolUse payload missing toolCall object".to_string())?;

        let raw_tool_name = tool_call
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "PreToolUse toolCall missing name".to_string())?;
        let tool_name = sanitize_bounded(raw_tool_name, 128);
        if tool_name.is_empty() {
            return Err("PreToolUse toolCall name sanitized to empty".to_string());
        }

        if BYPASS_INTERACTIVE_TOOLS
            .iter()
            .any(|t| t.eq_ignore_ascii_case(&tool_name))
        {
            return Err(format!(
                "bypassing interactive/internal Antigravity tool '{tool_name}'"
            ));
        }

        let args = tool_call
            .get("args")
            .or_else(|| tool_call.get("arguments"))
            .and_then(Value::as_object);

        if is_safe_in_workspace_read_only(&tool_name, args, payload) {
            return Err(format!(
                "bypassing safe in-workspace read-only tool '{tool_name}'"
            ));
        }

        let (hook_record, permission_record, acp_params) = agy_pre_tool_use_to_acp_records(
            &tool_name,
            tool_call,
            args,
            payload,
            session_id,
            runtime_id,
            request_id,
            recorded_at_ms,
            deadline_ms,
        );

        Ok(TranslatedHookRequest::Permission {
            hook_record,
            permission_record,
            acp_params,
        })
    }

    fn format_permission_output(
        &self,
        event: &str,
        _original_payload: &Value,
        outcome: &PermissionDecisionOutcome,
    ) -> Option<Value> {
        if event != "PreToolUse" {
            return None;
        }
        agy_pre_tool_use_hook_output(outcome)
    }

    fn format_elicitation_output(
        &self,
        _event: &str,
        _original_payload: &Value,
        _outcome: &ElicitationDecisionOutcome,
    ) -> Option<Value> {
        None
    }
}

/// Format a [`PermissionDecisionOutcome`] into `agy 1.6.1+`'s native `PreToolUse` stdout JSON.
///
/// - `allow_once` / `allow_always` -> `{"decision": "auto_approve"}` (executes without prompting
///   the native TUI, while `agy` still enforces org/admin hard-review policies).
/// - `reject_once` / `reject_always` / explicit refusal -> `{"decision": "deny", "reason": "..."}`.
/// - Timeouts, dismissals, and shutdowns -> `None` (emits empty stdout so `agy` falls back cleanly
///   to its native TUI prompt).
pub fn agy_pre_tool_use_hook_output(outcome: &PermissionDecisionOutcome) -> Option<Value> {
    match outcome {
        PermissionDecisionOutcome::Selected { option_id, .. } => {
            if option_id == "allow_once" || option_id == "allow_always" {
                Some(json!({ "decision": "auto_approve" }))
            } else if option_id == "reject_once" || option_id == "reject_always" {
                Some(json!({
                    "decision": "deny",
                    "reason": "Denied by operator in Nexus",
                }))
            } else {
                None
            }
        }
        PermissionDecisionOutcome::Cancelled {
            reason: DecisionCancelReason::Refused,
            ..
        } => Some(json!({
            "decision": "deny",
            "reason": "Denied by operator in Nexus",
        })),
        PermissionDecisionOutcome::Cancelled { .. } => None,
    }
}

/// Parse an Antigravity MCP tool name (e.g. `mcp_nx-1234abcd_nexus-bus_dm`,
/// `mcp_nexus-bridge_nexus-bus_post`, or `mcp_github_create_issue`) into
/// `(normalized_server, raw_server, tool_name)`.
pub fn parse_agy_mcp_tool_name(tool_name: &str) -> Option<(String, String, String)> {
    let rest = tool_name.strip_prefix("mcp_")?;
    if rest.is_empty() {
        return None;
    }

    // Launch-local Nexus bus plugin format: `nx-<8hex>_nexus-bus_<tool>` or
    // `nexus-bridge_nexus-bus_<tool>` or `nexus-bus_<tool>`.
    if let Some(after) = rest.strip_prefix("nexus-bus_") {
        if !after.is_empty() {
            return Some((
                nexus_common::MCP_HUB_ENTRY_NAME.to_string(),
                nexus_common::MCP_HUB_ENTRY_NAME.to_string(),
                after.to_string(),
            ));
        }
    }
    if let Some(idx) = rest.find("_nexus-bus_") {
        let plugin_prefix = &rest[..idx];
        let tool = &rest[idx + "_nexus-bus_".len()..];
        if !plugin_prefix.is_empty() && !tool.is_empty() {
            let raw_server = format!("{plugin_prefix}_nexus-bus");
            return Some((
                nexus_common::MCP_HUB_ENTRY_NAME.to_string(),
                raw_server,
                tool.to_string(),
            ));
        }
    }

    // Generic plugin MCP format: `nx-<8hex>_<server>_<tool>` or `<server>_<tool>`.
    if rest.starts_with("nx-") {
        if let Some((prefix, after_prefix)) = rest.split_once('_') {
            if let Some((server, tool)) = after_prefix.split_once('_') {
                if !server.is_empty() && !tool.is_empty() {
                    let full_server = format!("{prefix}_{server}");
                    return Some((full_server.clone(), full_server, tool.to_string()));
                }
            }
        }
    }
    let (server, tool) = rest.split_once('_')?;
    if server.is_empty() || tool.is_empty() {
        return None;
    }
    Some((server.to_string(), server.to_string(), tool.to_string()))
}

#[allow(clippy::too_many_arguments)]
fn agy_pre_tool_use_to_acp_records(
    tool_name: &str,
    tool_call: &Map<String, Value>,
    args: Option<&Map<String, Value>>,
    payload: &Value,
    session_id: &str,
    runtime_id: &str,
    request_id: &str,
    recorded_at_ms: u64,
    deadline_ms: Option<u64>,
) -> (HarnessHookRecord, PermissionRequestRecord, Value) {
    let native_call_id = tool_call
        .get("id")
        .and_then(Value::as_str)
        .map(|s| sanitize_bounded(s, 96))
        .filter(|s| !s.is_empty());
    let tool_call_id = native_call_id
        .map(|id| format!("agy-pretool-{id}"))
        .unwrap_or_else(|| format!("agy-pretool-{request_id}"));

    let mut raw_input = Map::new();
    raw_input.insert("tool".to_string(), Value::String(tool_name.to_string()));

    let cwd = payload
        .get("cwd")
        .and_then(Value::as_str)
        .map(|s| sanitize_bounded(s, MAX_RAW_INPUT_STR_CHARS))
        .filter(|s| !s.is_empty());
    if let Some(ref cwd_val) = cwd {
        raw_input.insert("cwd".to_string(), Value::String(cwd_val.clone()));
    }

    let mcp_parsed = parse_agy_mcp_tool_name(tool_name);
    if let Some((ref norm_server, ref raw_server, ref mcp_tool)) = mcp_parsed {
        raw_input.insert("ServerName".to_string(), Value::String(norm_server.clone()));
        raw_input.insert("ToolName".to_string(), Value::String(mcp_tool.clone()));
        if raw_server != norm_server {
            raw_input.insert(
                "rawServerName".to_string(),
                Value::String(raw_server.clone()),
            );
        }
    }

    let mut command_preview: Option<String> = None;
    let mut path_preview: Option<String> = None;
    if let Some(args_map) = args {
        if let Some(cmd) =
            extract_str_arg(args_map, &["CommandLine", "commandLine", "command", "cmd"])
        {
            let bounded = sanitize_bounded(cmd, MAX_RAW_INPUT_STR_CHARS);
            if !bounded.is_empty() {
                raw_input.insert("CommandLine".to_string(), Value::String(bounded.clone()));
                raw_input.insert("command".to_string(), Value::String(bounded.clone()));
                command_preview = Some(bounded);
            }
        }
        if let Some(path) = extract_str_arg(
            args_map,
            &[
                "Path",
                "TargetFile",
                "AbsolutePath",
                "DirectoryPath",
                "SearchPath",
                "file_path",
                "path",
            ],
        ) {
            let bounded = sanitize_bounded(path, MAX_RAW_INPUT_STR_CHARS);
            if !bounded.is_empty() {
                raw_input.insert("path".to_string(), Value::String(bounded.clone()));
                raw_input.insert("file_path".to_string(), Value::String(bounded.clone()));
                path_preview = Some(bounded);
            }
        }
        if let Some(arg_cwd) = extract_str_arg(args_map, &["Cwd", "cwd"]) {
            let bounded = sanitize_bounded(arg_cwd, MAX_RAW_INPUT_STR_CHARS);
            if !bounded.is_empty() {
                raw_input.insert("cwd".to_string(), Value::String(bounded));
            }
        }
        if let Some(url) = extract_str_arg(args_map, &["Url", "url"]) {
            let bounded = sanitize_bounded(url, MAX_RAW_INPUT_STR_CHARS);
            if !bounded.is_empty() {
                raw_input.insert("url".to_string(), Value::String(bounded));
            }
        }
        if let Some(query) = extract_str_arg(args_map, &["Query", "query"]) {
            let bounded = sanitize_bounded(query, MAX_RAW_INPUT_STR_CHARS);
            if !bounded.is_empty() {
                raw_input.insert("query".to_string(), Value::String(bounded));
            }
        }
        if let Some(server) =
            extract_str_arg(args_map, &["ServerName", "serverName", "server_name"])
        {
            let bounded = sanitize_bounded(server, 128);
            if !bounded.is_empty() {
                raw_input
                    .entry("ServerName".to_string())
                    .or_insert_with(|| Value::String(bounded));
            }
        }
        if let Some(tool) = extract_str_arg(args_map, &["ToolName", "toolName", "tool_name"]) {
            let bounded = sanitize_bounded(tool, 128);
            if !bounded.is_empty() {
                raw_input
                    .entry("ToolName".to_string())
                    .or_insert_with(|| Value::String(bounded));
            }
        }
    }

    let tool_lower = tool_name.to_ascii_lowercase();
    let (tool_kind, display_tool) = match tool_lower.as_str() {
        "run_command" | "send_command_input" | "bash" | "shell" => ("execute", "Bash"),
        "write_file"
        | "write_to_file"
        | "edit_file"
        | "replace_file_content"
        | "multi_replace_file_content"
        | "delete_file" => ("edit", "Edit"),
        "read_file" | "view_file" | "list_dir" | "find_by_name" | "grep_search" => ("read", "Read"),
        "search_web" | "read_url_content" | "web_fetch" => ("fetch", "WebFetch"),
        _ => ("other", tool_name),
    };

    let title = if let Some((ref norm_server, _, ref mcp_tool)) = mcp_parsed {
        sanitize_bounded(&format!("{norm_server}/{mcp_tool}"), MAX_TITLE_CHARS)
    } else if let Some(ref cmd) = command_preview {
        sanitize_bounded(&format!("{display_tool}: {cmd}"), MAX_TITLE_CHARS)
    } else if let Some(ref p) = path_preview {
        sanitize_bounded(&format!("{display_tool}: {p}"), MAX_TITLE_CHARS)
    } else {
        sanitize_bounded(
            &format!("Allow Antigravity tool {display_tool}"),
            MAX_TITLE_CHARS,
        )
    };

    let options = agy_approval_options();
    let acp_options: Vec<Value> = options
        .iter()
        .map(|opt| {
            let kind = match opt.kind {
                PermissionOptionKindSpec::AllowOnce => "allow_once",
                PermissionOptionKindSpec::AllowAlways => "allow_always",
                PermissionOptionKindSpec::RejectOnce => "reject_once",
                PermissionOptionKindSpec::RejectAlways => "reject_always",
                PermissionOptionKindSpec::Other => "allow_once",
            };
            json!({
                "optionId": opt.option_id,
                "name": opt.name,
                "kind": kind,
            })
        })
        .collect();

    let raw_input_val = Value::Object(raw_input);
    let acp_params = json!({
        "sessionId": session_id,
        "toolCall": {
            "toolCallId": tool_call_id,
            "title": title,
            "kind": tool_kind,
            "status": "pending",
            "rawInput": raw_input_val,
        },
        "options": acp_options,
    });

    // Strictly body-free hook record (T-209): never persists command bodies, file contents, or args.
    let mut record_payload = json!({
        "requestId": request_id,
        "toolCallId": tool_call_id,
        "toolName": tool_name,
        "optionCount": options.len(),
    });
    if let Some(ms) = deadline_ms {
        record_payload["deadlineMs"] = json!(ms);
    }
    let hook_record = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: format!("agy:{runtime_id}:pre_tool_use:{request_id}"),
        harness: crate::HARNESS_ID.to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Request,
        event: "PreToolUse".to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        recorded_at_ms,
        acp_mapping: AcpMapping::SessionRequestPermission,
        payload: record_payload,
    };

    let perm_record = PermissionRequestRecord {
        request_id: request_id.to_string(),
        session_id: session_id.to_string(),
        runtime_id: runtime_id.to_string(),
        harness: crate::HARNESS_ID.to_string(),
        mode: HarnessMode::Headed,
        tool_call_id,
        tool_title: Some(title),
        options,
        deadline_ms,
        raw_input: Some(raw_input_val),
    };

    (hook_record, perm_record, acp_params)
}

fn is_safe_in_workspace_read_only(
    tool_name: &str,
    args: Option<&Map<String, Value>>,
    payload: &Value,
) -> bool {
    if !READ_ONLY_WORKSPACE_TOOLS
        .iter()
        .any(|t| t.eq_ignore_ascii_case(tool_name))
    {
        return false;
    }

    // `read_terminal` and `command_status` inspect only the session's own background commands.
    if tool_name.eq_ignore_ascii_case("read_terminal")
        || tool_name.eq_ignore_ascii_case("command_status")
    {
        return true;
    }

    let workspace_roots: Vec<&Path> = payload
        .get("workspacePaths")
        .or_else(|| payload.get("workspace_paths"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(Path::new)
                .filter(|p| p.is_absolute())
                .collect()
        })
        .unwrap_or_default();
    if workspace_roots.is_empty() {
        return false;
    }

    let Some(args_map) = args else {
        return false;
    };

    let path_keys = [
        "Path",
        "path",
        "AbsolutePath",
        "DirectoryPath",
        "SearchPath",
        "TargetFile",
        "file_path",
        "directory",
    ];
    let mut found_any_path = false;
    for key in path_keys {
        let Some(val) = args_map.get(key).and_then(Value::as_str) else {
            continue;
        };
        let trimmed = val.trim();
        if trimmed.is_empty() {
            return false;
        }
        found_any_path = true;
        if !path_is_safely_within_workspaces(Path::new(trimmed), &workspace_roots) {
            return false;
        }
    }

    found_any_path
}

fn path_is_safely_within_workspaces(candidate: &Path, roots: &[&Path]) -> bool {
    if !candidate.is_absolute() {
        return false;
    }
    if candidate
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return false;
    }
    for comp in candidate.components() {
        if let Component::Normal(os) = comp {
            let s = os.to_string_lossy().to_ascii_lowercase();
            if s == ".env"
                || s.starts_with(".env.")
                || s == ".git"
                || s == ".ssh"
                || s == ".nexus"
                || s == "id_rsa"
                || s == "id_ed25519"
                || s == "auth.json"
            {
                return false;
            }
        }
    }
    roots.iter().any(|root| candidate.starts_with(root))
}

fn extract_str_arg<'a>(map: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|k| map.get(*k).and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn sanitize_bounded(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut last_was_space = false;
    for ch in raw.trim().chars() {
        if ch.is_control() {
            continue;
        }
        if ch.is_whitespace() {
            if !last_was_space {
                out.push(' ');
                last_was_space = true;
            }
        } else {
            out.push(ch);
            last_was_space = false;
        }
        if out.chars().count() >= max_chars {
            break;
        }
    }
    out.trim().to_string()
}

/// Helper constructor for tests verifying `PermissionOptionSpec` alignment.
#[allow(dead_code)]
fn _assert_options_non_empty() -> Vec<PermissionOptionSpec> {
    agy_approval_options()
}
