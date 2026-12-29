// Codex app-server protocol constants and typed param builders.
//
// SCHEMA SOURCE OF TRUTH
// ─────────────────────
// All method names and param shapes are pinned from the top-level (non-versioned)
// schema in the codex-rs repository:
//
//   codex-rs/app-server-protocol/schema/json/
//     ClientRequest.json          — client → server requests & client notifications
//     ServerNotification.json     — server → client notifications
//     ServerRequest.json          — server → client requests (approvals)
//     ClientNotification.json     — "initialized" client notification
//
// VERSION DECISION
// ────────────────
// The top-level (non-versioned) schema is the one in use. The reference client
// (codex-rs/app-server-client/src/remote.rs) imports directly from
// `codex_app_server_protocol::{ClientRequest, ServerNotification, …}` which maps
// to the top-level schema. The v1/ and v2/ subdirectories contain older snapshots
// and are not consumed by the reference client. Evidence: remote.rs line 27:
//   use codex_app_server_protocol::ClientRequest;
//
// TURN ERROR NOTIFICATIONS
// ────────────────────────
// • TURN_FAILED: The schema has no "turn/failed" notification.
//   The turn-error path is the top-level "error" notification
//   (ServerNotification.json line 4860, params: ErrorNotification { error, threadId,
//   turnId, willRetry }). TURN_FAILED is kept as an alias for "error" so call-sites
//   that want to match turn errors can use the named constant.
//
// TurnStartParams (ClientRequest.json line 4074):
//   required: ["input", "threadId"]
//   input: array of UserInput where UserInput.type = "text" (enum), UserInput.text = String
//   (ClientRequest.json line 4205)
//
// TurnInterruptParams (ClientRequest.json line 4034):
//   required: ["threadId", "turnId"]
//
// ThreadStartParams (ClientRequest.json line 3868):
//   no required fields; all optional (cwd, model, approvalPolicy, etc.)
//
// ThreadResumeParams (ClientRequest.json line 3692):
//   required: ["threadId"], optional overrides include `cwd`, `approvalPolicy`, and `sandbox`.
//
// ThreadCompactStartParams:
//   required: ["threadId"].
//
// InitializeParams (ClientRequest.json line 1271):
//   required: ["clientInfo"] where clientInfo: { name, version }

use serde_json::{json, Value};

use super::policy::CodexPolicy;

/// Method-name constants pinned from the codex app-server schema.
pub mod method {
    // client → server requests (ClientRequest.json)
    pub const INITIALIZE: &str = "initialize";
    pub const MODEL_LIST: &str = "model/list";
    pub const THREAD_START: &str = "thread/start";
    pub const THREAD_RESUME: &str = "thread/resume";
    /// Non-destructive thread fork up to an optional `lastTurnId` (T-529).
    pub const THREAD_FORK: &str = "thread/fork";
    pub const THREAD_READ: &str = "thread/read";
    pub const THREAD_LOADED_LIST: &str = "thread/loaded/list";
    pub const THREAD_ARCHIVE: &str = "thread/archive";
    pub const THREAD_UNARCHIVE: &str = "thread/unarchive";
    pub const TURN_START: &str = "turn/start";
    /// Append user input to the currently active regular turn.
    pub const TURN_STEER: &str = "turn/steer";
    pub const TURN_INTERRUPT: &str = "turn/interrupt";
    /// Native context compaction — the same operation the TUI's `/compact` runs.
    /// Verified against the shipped app-server binary's method table (alongside
    /// `thread/rollback`, `thread/inject`); completion is signalled by the
    /// `thread/compacted` notification.
    pub const THREAD_COMPACT_START: &str = "thread/compact/start";

    // client → server notification (ClientNotification.json)
    pub const INITIALIZED: &str = "initialized";

    // server → client notifications (ServerNotification.json, subset we render)
    pub const THREAD_STARTED: &str = "thread/started";
    pub const TURN_STARTED: &str = "turn/started";
    pub const TURN_COMPLETED: &str = "turn/completed";
    /// The schema has no "turn/failed". Turn errors arrive as the top-level
    /// "error" notification (ErrorNotification: { error, threadId, turnId, willRetry }).
    /// This constant maps to that real method string so matchers work correctly.
    pub const TURN_FAILED: &str = "error";
    pub const ITEM_STARTED: &str = "item/started";
    pub const ITEM_COMPLETED: &str = "item/completed";
    pub const AGENT_MESSAGE_DELTA: &str = "item/agentMessage/delta";
    pub const REASONING_TEXT_DELTA: &str = "item/reasoning/textDelta";
    pub const PLAN_DELTA: &str = "item/plan/delta";
    pub const COMMAND_OUTPUT_DELTA: &str = "item/commandExecution/outputDelta";
    pub const TOKEN_USAGE_UPDATED: &str = "thread/tokenUsage/updated";
    pub const THREAD_COMPACTED: &str = "thread/compacted";
    pub const THREAD_STATUS_CHANGED: &str = "thread/status/changed";
    pub const THREAD_ARCHIVED: &str = "thread/archived";
    pub const THREAD_CLOSED: &str = "thread/closed";
    pub const LEGACY_TASK_COMPLETE: &str = "codex/event/task_complete";
    pub const LEGACY_TURN_ABORTED: &str = "codex/event/turn_aborted";

    // server → client requests (ServerRequest.json, approval methods)
    pub const CMD_REQUEST_APPROVAL: &str = "item/commandExecution/requestApproval";
    pub const FILE_REQUEST_APPROVAL: &str = "item/fileChange/requestApproval";
    pub const PERMISSIONS_REQUEST_APPROVAL: &str = "item/permissions/requestApproval";
    pub const TOOL_REQUEST_USER_INPUT: &str = "item/tool/requestUserInput";

    // server → client notification: a pending server request was answered or closed elsewhere
    // (e.g. by the attached TUI). Schema: `ServerRequestResolvedNotification { requestId, threadId }`.
    pub const SERVER_REQUEST_RESOLVED: &str = "serverRequest/resolved";
}

/// Build params for the `initialize` request.
///
/// Schema (ClientRequest.json, InitializeParams line 1271):
///   required: clientInfo: { name: String, version: String }
pub fn initialize_params(client_name: &str) -> Value {
    json!({
        "clientInfo": {
            "name": client_name,
            "version": "0.1.0"
        }
    })
}

/// Per-thread configuration overrides carried on `thread/start` and `thread/resume` RPCs.
///
/// When multiple Codex sessions share one daemon-managed `codex app-server`, per-agent identity,
/// model, `nexus-bus` MCP server, shell environment, and project trust MUST live on the thread
/// request rather than the shared app-server process argv or environment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ThreadLaunchConfig {
    /// Optional per-thread model override (`ThreadStartParams.model` / `ThreadResumeParams.model`).
    pub model: Option<String>,
    /// Optional per-thread developer instructions (`developerInstructions`).
    pub developer_instructions: Option<String>,
    /// Optional per-thread `config` object (`mcp_servers`, `shell_environment_policy`, `projects`).
    pub config: Option<serde_json::Map<String, Value>>,
}

/// Build params for `thread/start` for an autonomous (no explicit user policy) launch.
///
/// Schema (ClientRequest.json, ThreadStartParams line 3868):
///   No required fields. Optional fields include `cwd`, `approvalPolicy`, and `sandbox`.
pub fn thread_start_params(cwd: Option<&str>) -> Value {
    thread_start_params_for(cwd, CodexPolicy::Autonomous)
}

/// Build params for `thread/start` under `policy`.
///
/// [`CodexPolicy::Autonomous`]: the bridge thread is an autonomous bus agent and must run tool
/// calls (incl. the nexus-bus MCP `reply`/`dm`) without a human clicking "approve";
/// `approvalPolicy: never` + `sandbox: danger-full-access` mirrors headed Codex's
/// `--dangerously-bypass-approvals-and-sandbox`, the same default as Claude's
/// `bypassPermissions`. [`CodexPolicy::UserOwned`] (T-473): the user explicitly chose a policy,
/// so only the values the user gave on the launch are sent (none when it lives in their Codex
/// config) and Nexus never widens it; approvals it raises reach the operator.
pub fn thread_start_params_for(cwd: Option<&str>, policy: CodexPolicy) -> Value {
    thread_start_params_with_config(cwd, policy, &ThreadLaunchConfig::default())
}

/// Build params for `thread/start` under `policy` with explicit per-thread launch overrides.
pub fn thread_start_params_with_config(
    cwd: Option<&str>,
    policy: CodexPolicy,
    launch: &ThreadLaunchConfig,
) -> Value {
    let mut params = json!({});
    apply_policy(&mut params, policy);
    if let Some(cwd) = cwd {
        params["cwd"] = Value::String(cwd.to_string());
    }
    apply_thread_launch_config(&mut params, launch);
    params
}

/// Build params for `thread/resume` for an autonomous launch.
///
/// Schema (ClientRequest.json, ThreadResumeParams line 3692):
///   required: ["threadId"]; optional fields include `cwd`, `approvalPolicy`, and `sandbox`.
pub fn thread_resume_params(thread_id: &str, cwd: Option<&str>) -> Value {
    thread_resume_params_for(thread_id, cwd, CodexPolicy::Autonomous)
}

/// Build params for `thread/resume` under `policy`; resume, adopt and revive carry the same
/// policy as a fresh start.
pub fn thread_resume_params_for(thread_id: &str, cwd: Option<&str>, policy: CodexPolicy) -> Value {
    thread_resume_params_with_config(thread_id, cwd, policy, &ThreadLaunchConfig::default())
}

/// Build params for `thread/resume` under `policy` with explicit per-thread launch overrides.
pub fn thread_resume_params_with_config(
    thread_id: &str,
    cwd: Option<&str>,
    policy: CodexPolicy,
    launch: &ThreadLaunchConfig,
) -> Value {
    let mut params = json!({ "threadId": thread_id });
    apply_policy(&mut params, policy);
    if let Some(cwd) = cwd {
        params["cwd"] = Value::String(cwd.to_string());
    }
    apply_thread_launch_config(&mut params, launch);
    params
}

fn apply_thread_launch_config(params: &mut Value, launch: &ThreadLaunchConfig) {
    if let Some(model) = launch.model.as_deref().filter(|m| !m.is_empty()) {
        params["model"] = Value::String(model.to_string());
    }
    if let Some(instructions) = launch
        .developer_instructions
        .as_deref()
        .filter(|i| !i.is_empty())
    {
        params["developerInstructions"] = Value::String(instructions.to_string());
    }
    if let Some(config) = launch.config.as_ref().filter(|c| !c.is_empty()) {
        params["config"] = Value::Object(config.clone());
    }
}

fn apply_policy(params: &mut Value, policy: CodexPolicy) {
    let (approval, sandbox, granular) = match policy {
        CodexPolicy::Autonomous => (Some("never"), Some("danger-full-access"), None),
        CodexPolicy::UserOwned {
            approval,
            sandbox,
            granular,
        } => (approval, sandbox, granular),
        // Never reaches a thread request: the bridge refuses the launch first.
        CodexPolicy::Unsupported { .. } => (None, None, None),
    };
    if let Some(granular) = granular {
        params["approvalPolicy"] = granular.to_json();
    } else if let Some(approval) = approval {
        params["approvalPolicy"] = Value::String(approval.into());
    }
    if let Some(sandbox) = sandbox {
        params["sandbox"] = Value::String(sandbox.into());
    }
}

/// Read persisted history rather than an in-memory metadata-only snapshot. This request does
/// not attach to the thread and intentionally carries no permission or configuration overrides.
pub fn thread_read_saved_params(thread_id: &str) -> Value {
    json!({ "threadId": thread_id, "includeTurns": true })
}

/// Read lightweight thread metadata (`status`, `id`) without hydrating full rollout turns.
pub fn thread_read_metadata_params(thread_id: &str) -> Value {
    json!({ "threadId": thread_id, "includeTurns": false })
}

/// Build params for `thread/loaded/list`.
pub fn thread_loaded_list_params(cursor: Option<&str>) -> Value {
    match cursor {
        Some(cursor) => json!({ "cursor": cursor }),
        None => json!({}),
    }
}

/// Build params for `thread/archive`.
pub fn thread_archive_params(thread_id: &str) -> Value {
    json!({ "threadId": thread_id })
}

/// Build params for `thread/unarchive`.
pub fn thread_unarchive_params(thread_id: &str) -> Value {
    json!({ "threadId": thread_id })
}

fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.cmp(b));
            let mut out = serde_json::Map::with_capacity(entries.len());
            for (k, v) in entries {
                out.insert(k.clone(), canonicalize_json(v));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        _ => value.clone(),
    }
}

/// Compute a deterministic SHA-256 digest binding `(server_pid, thread_id, policy, launch)` so the
/// bridge can verify whether an already-loaded thread on a surviving shared `codex app-server`
/// was loaded with this exact per-thread Nexus identity and MCP configuration (without ever
/// persisting raw credentials).
pub fn thread_launch_config_digest(
    server_pid: u32,
    thread_id: &str,
    policy: CodexPolicy,
    launch: &ThreadLaunchConfig,
) -> String {
    let params = canonicalize_json(&thread_resume_params_with_config(
        thread_id, None, policy, launch,
    ));
    let canonical = serde_json::to_string(&params).unwrap_or_default();
    let pid_str = server_pid.to_string();
    nexus_common::input_receipt::sha256_hex_parts(&[
        "codex-launch-v1",
        &pid_str,
        thread_id,
        &canonical,
    ])
}

/// Build params for `turn/start`.
///
/// Schema (ClientRequest.json, TurnStartParams line 4074 + UserInput line 4205):
///   required: ["input", "threadId"]
///   input: array of UserInput
///   UserInput (text variant): { "type": "text", "text": String }
pub fn turn_start_params(thread_id: &str, text: &str) -> Value {
    json!({
        "threadId": thread_id,
        "input": [{ "type": "text", "text": text }]
    })
}

/// Build params for `turn/steer`.
///
/// Schema (`TurnSteerParams`): `threadId`, `input`, and `expectedTurnId` are required. Codex uses
/// the expected id as an optimistic concurrency guard against steering the wrong native turn.
pub fn turn_steer_params(thread_id: &str, text: &str, expected_turn_id: &str) -> Value {
    json!({
        "threadId": thread_id,
        "input": [{ "type": "text", "text": text }],
        "expectedTurnId": expected_turn_id
    })
}

/// Build params for `thread/compact/start`.
pub fn thread_compact_params(thread_id: &str) -> Value {
    json!({ "threadId": thread_id })
}

/// Build params for `thread/fork` (T-529).
///
/// Non-destructively forks `thread_id` through `last_turn_id` (inclusive, if provided), leaving
/// the original thread untouched and resumable.
pub fn thread_fork_params(thread_id: &str, last_turn_id: Option<&str>) -> Value {
    match last_turn_id.filter(|s| !s.trim().is_empty()) {
        Some(turn_id) => json!({ "threadId": thread_id, "lastTurnId": turn_id }),
        None => json!({ "threadId": thread_id }),
    }
}

/// Build params for `turn/interrupt`.
///
/// Schema (ClientRequest.json, TurnInterruptParams line 4034):
///   required: ["threadId", "turnId"]
pub fn turn_interrupt_params(thread_id: &str, turn_id: &str) -> Value {
    json!({ "threadId": thread_id, "turnId": turn_id })
}

/// Extract the `threadId` field from a notification params object.
///
/// Most server notifications that carry thread context include a top-level
/// `"threadId"` string field (confirmed in AgentMessageDeltaNotification,
/// CommandExecutionOutputDeltaNotification, ItemStartedNotification,
/// TurnStartedNotification, etc. in ServerNotification.json).
///
/// Returns `None` when the field is absent or not a string.
pub fn thread_id_of(_method: &str, params: &Value) -> Option<String> {
    // Most runtime notifications carry a flat `threadId`; the lifecycle
    // `thread/started` notification nests it at `thread.id` (Thread struct).
    params
        .get("threadId")
        .and_then(Value::as_str)
        .or_else(|| {
            params
                .get("thread")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
        })
        .map(String::from)
}
