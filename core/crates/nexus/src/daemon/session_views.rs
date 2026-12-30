//! Read-only core views for the agent roster (`agents.roster`) and materialized session history
//! (`session.history`, `session.history.block`).
//!
//! Every snapshot carries the current ephemeral `livePosition { bootId, liveSeq }` captured before
//! reading the store so callers that subscribe to the live stream first can join subsequent live
//! events without a hole and detect daemon restarts by `bootId`.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use nexus_contracts::ids::SessionId;
use nexus_contracts::{Caller, Presence, RpcError, Tier};
use nexus_store::repos::{AgentRuntimes, AgentSessionMessages, Agents, Sessions};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::daemon::pact_history::{
    fetch_pact_history_block, fetch_pact_turns_page, is_recorder_unavailable_error,
    merge_k_way_page, resolve_pact_reader_config_with_active, trim_seam_vecs_to_budget,
    trim_vec_back_quarter, MergeStreamEntry, PactPageCursor, SeamContext,
};
use crate::daemon::AppState;

const DEFAULT_HISTORY_LIMIT_TURNS: usize = 20;
const MAX_HISTORY_LIMIT_TURNS: usize = 100;
const MAX_HISTORY_BLOCK_BYTES: usize = 16 * 1024;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgentsRosterRequest {
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    include_disabled: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionHistoryRequest {
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    limit_turns: Option<usize>,
    #[serde(default)]
    before: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionHistoryBlockRequest {
    session_id: String,
    block_id: String,
}

fn require_operator_or_admin(caller: &Caller, method: &str) -> Result<(), RpcError> {
    if caller.tier == Tier::Admin
        || crate::daemon::system_identities::is_local_program_read_caller(caller)
    {
        return Ok(());
    }
    Err(RpcError {
        code: nexus_contracts::codes::FORBIDDEN,
        message: format!("{method} requires operator or admin authority"),
        data: None,
    })
}

/// Returns `true` strictly for a genuine verified human operator (local operator, including the
/// supervised local `live.stream` Lens bridge acting on the operator's behalf over daemon IPC, a
/// verified Gateway owner passkey session, or a verified owner peer link). Never admits ordinary
/// or privileged (`Tier::Admin`) agents, `Tier::System` / local-program-read callers, or remote
/// devices.
pub(crate) fn is_history_operator_caller(caller: &Caller) -> bool {
    super::routing::is_local_operator_caller(caller)
        || super::device_authority::is_verified_gateway_owner_caller(caller)
        || super::device_authority::is_verified_owner_peer_caller(caller)
}

pub(crate) fn require_history_access(
    caller: &Caller,
    target_session_id: &str,
    authoritative_agent_id: Option<&str>,
    method: &str,
) -> Result<(), RpcError> {
    if is_history_operator_caller(caller) {
        return Ok(());
    }
    // Non-operator callers (including privileged `Tier::Admin` agents and `Tier::System` callers)
    // must match the authoritative session owner resolved from Nexus's own store. Unknown session
    // ownership is denied fail-closed.
    if let (Some(c_aid), Some(t_aid)) = (caller.agent_id.as_ref(), authoritative_agent_id) {
        if c_aid.0 == t_aid {
            return Ok(());
        }
    }
    let _ = target_session_id;
    Err(RpcError {
        code: nexus_contracts::codes::FORBIDDEN,
        message: format!("{method} requires operator authority or matching verified session owner"),
        data: None,
    })
}

/// `agents.roster`: atomic read-only snapshot of all agents, people, and system entries
/// (including offline agents so their chats can be opened) paired with the current live stream
/// position `{ bootId, liveSeq }`.
pub async fn handle_agents_roster(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    require_operator_or_admin(caller, "agents.roster")?;
    handle_agents_roster_inner(state, Some(caller.name.as_str()), params).await
}

/// Server-verified sibling `nexus-tray` service entry point for read-only `agents.roster`.
pub(crate) async fn handle_agents_roster_for_verified_tray(
    state: &AppState,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    handle_agents_roster_inner(state, None, params).await
}

async fn handle_agents_roster_inner(
    state: &AppState,
    local_operator_name: Option<&str>,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: AgentsRosterRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: format!("invalid agents.roster params: {e}"),
            data: None,
        })?,
        _ => AgentsRosterRequest::default(),
    };

    // Capture livePosition BEFORE reading SQLite + live state so any live.agent_status emitted
    // concurrently has liveSeq > livePosition.liveSeq and is never missed.
    let (boot_id, live_seq) = state.core_events.current_live_position();

    let project_filter = req
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let agents_repo = Agents::new(&state.store);
    let runtimes_repo = AgentRuntimes::new(&state.store);
    let sessions_repo = Sessions::new(&state.store);

    let agent_rows = agents_repo
        .list(project_filter, req.include_disabled)
        .await
        .map_err(|e| RpcError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("failed to list agents: {e}"),
            data: None,
        })?;

    // Live readers already share a single event-driven doctor scan. A standalone
    // roster still needs a snapshot, without any per-chat privileged request.
    let expired = state.core_events.health_deadline.borrow()
        .is_some_and(|due| due <= nexus_common::now());
    if expired || !state.core_events.has_health_subscriber() {
        Box::pin(state.publish_agent_health_snapshot(None)).await;
    }

    let runtime_roots = runtimes_repo
        .list_active_runtime_pids()
        .await
        .unwrap_or_default();
    let subagents_registry = state.subagents.clone();
    let subagents_by_runtime = tokio::task::spawn_blocking(move || {
        subagents_registry.snapshot_all(&runtime_roots)
    })
    .await
    .unwrap_or_default();
    let supervision_by_owner = state
        .identity_admin
        .supervision_snapshot()
        .await
        .unwrap_or_default();

    let mut open_questions_by_session: HashMap<String, Vec<Value>> = HashMap::new();
    if let Some(broker) = state
        .hook_decisions
        .as_ref()
        .or_else(|| state.shared_hook_decisions.get())
    {
        for item in broker.open_pending_all() {
            let title = item
                .params
                .get("title")
                .or_else(|| item.params.get("question"))
                .or_else(|| item.params.get("message"))
                .and_then(Value::as_str)
                .map(str::to_string);
            open_questions_by_session
                .entry(item.session_id.clone())
                .or_default()
                .push(json!({
                    "decisionId": item.request_id,
                    "kind": item.method,
                    "title": title,
                    "createdAt": item.created_at_ms,
                }));
        }
    }

    let mut out = Vec::with_capacity(agent_rows.len());
    for row in agent_rows {
        let kind = if row.agent_id.starts_with("h_") {
            "human"
        } else if row.tier.eq_ignore_ascii_case("system") {
            "system"
        } else {
            "agent"
        };
        let active_rt = runtimes_repo
            .active_for_agent(&row.agent_id)
            .await
            .map_err(|e| RpcError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: format!("failed to load active runtime: {e}"),
                data: None,
            })?;

        let latest_rt = if active_rt.is_some() {
            active_rt.clone()
        } else {
            runtimes_repo
                .list_for_agent(&row.agent_id, true)
                .await
                .unwrap_or_default()
                .into_iter()
                .next()
        };

        let session_id = latest_rt.as_ref().map(|rt| rt.runtime_id.clone());
        let session_row = match session_id.as_deref() {
            Some(sid) => sessions_repo
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
                .ok()
                .flatten(),
            None => None,
        };

        let is_active = active_rt
            .as_ref()
            .is_some_and(|rt| rt.active && rt.stopped_at.is_none());
        let mut live_subagents = if is_active {
            session_id
                .as_deref()
                .and_then(|sid| subagents_by_runtime.get(sid))
                .cloned()
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let background_tasks =
            crate::daemon::idle::background_tasks_wire_count(&live_subagents).unwrap_or(0);
        live_subagents.retain(|entry| !entry.kind.is_background_process());
        let open_questions = session_id
            .as_deref()
            .and_then(|sid| open_questions_by_session.get(sid))
            .cloned()
            .unwrap_or_default();

        let (turn_active, working_since) = if is_active {
            if let Some(sid) = session_id.as_deref() {
                let (_, open_turn, _) = state.core_events.open_turn_snapshot_for_session(sid);
                match open_turn {
                    Some(ot) if ot.get("ended").and_then(Value::as_bool) != Some(true) => (
                        true,
                        ot.get("startedAt").and_then(Value::as_i64),
                    ),
                    _ => (false, None),
                }
            } else {
                (false, None)
            }
        } else {
            (false, None)
        };

        let stored_presence = active_rt
            .as_ref()
            .map(|rt| {
                rt.presence
                    .as_deref()
                    .map(|p| nexus_common::presence::presence_from_token(Some(p)))
                    .unwrap_or(if is_active {
                        Presence::Online
                    } else {
                        Presence::Offline
                    })
            })
            .unwrap_or(Presence::Offline);

        let paused = session_row.as_ref().is_some_and(|s| s.paused);
        let presence = map_roster_presence(
            is_active,
            stored_presence,
            turn_active,
            background_tasks > 0,
            paused,
            !open_questions.is_empty(),
        );

        let harness = latest_rt
            .as_ref()
            .map(|rt| rt.harness.clone())
            .or_else(|| row.default_harness.clone());

        let transport = latest_rt
            .as_ref()
            .and_then(|rt| rt.transport.as_deref())
            .or_else(|| session_row.as_ref().and_then(|s| s.transport.as_deref()));
        let mode = resolve_roster_mode(transport, row.metadata_json.as_deref());

        let metadata: Value = row
            .metadata_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        let computer_name = extract_metadata_string(
            row.metadata_json.as_deref(),
            &["computerName", "nodeName", "node"],
        );
        let remote_name = extract_metadata_string(
            row.metadata_json.as_deref(),
            &["remoteName", "remote_name"],
        );
        let computer = if computer_name.is_some() {
            "linked"
        } else {
            "local"
        };
        let avatar = extract_avatar(row.metadata_json.as_deref());
        let model_report = latest_rt.as_ref().and_then(|rt| rt.model_report.as_ref());
        let account_id = model_report
            .and_then(extract_telemetry_account_id)
            .or_else(|| {
                extract_metadata_string(row.metadata_json.as_deref(), &["accountId", "account_id"])
            });
        let supervision_report = session_id.as_ref().and_then(|sid| {
            supervision_by_owner
                .get(&(sid.clone(), row.agent_id.clone()))
                .cloned()
        });
        let current_work = if is_active {
            session_row
                .as_ref()
                .and_then(|s| s.current_work.clone())
                .filter(|s| !s.trim().is_empty())
        } else {
            None
        };
        let cwd = latest_rt
            .as_ref()
            .and_then(|rt| rt.cwd.clone())
            .or_else(|| session_row.as_ref().and_then(|s| s.cwd.clone()));
        let started_at = latest_rt.as_ref().map(|rt| rt.started_at);
        let stopped_at = latest_rt.as_ref().and_then(|rt| rt.stopped_at);
        let incarnation_revision = latest_rt.as_ref().map(|rt| rt.model_report_revision);
        let (model, running_model, effort, running_effort) = latest_rt
            .as_ref()
            .and_then(|rt| rt.model_report.as_ref())
            .map(extract_model_and_effort)
            .unwrap_or((None, None, None, None));
        let login_allowed = is_active && presence != "offline";
        let account_login_handle = if login_allowed {
            latest_rt.as_ref().and_then(|rt| rt.account_login_handle.clone())
        } else {
            None
        };
        let account_login_name = if login_allowed {
            latest_rt
                .as_ref()
                .and_then(|rt| rt.account_login_name.clone())
                .or_else(|| account_login_handle.clone())
        } else {
            None
        };
        let last_active_at = latest_rt
            .as_ref()
            .and_then(|rt| rt.last_heartbeat.or(rt.stopped_at).or(Some(rt.started_at)))
            .or(Some(row.created_at));

        let mut entry = Map::new();
        entry.insert("agentId".into(), json!(row.agent_id));
        entry.insert("sessionId".into(), json!(session_id));
        entry.insert("runtimeId".into(), json!(session_id));
        if kind == "agent" && computer == "local" {
            let health = session_id.as_deref()
                .and_then(|sid| state.core_events.health_for(&row.agent_id, sid))
                .unwrap_or_else(|| json!({"state":"unknown","reasons":[]}));
            entry.insert("health".into(), health);
        }
        entry.insert("identity".into(), json!(row.agent_id));
        entry.insert("kind".into(), json!(kind));
        entry.insert("name".into(), json!(row.name.unwrap_or_default()));
        entry.insert("harness".into(), json!(harness));
        entry.insert("transport".into(), json!(transport));
        entry.insert("mode".into(), json!(mode));
        entry.insert("role".into(), json!(row.role));
        entry.insert("tier".into(), json!(row.tier));
        entry.insert("metadata".into(), metadata);
        entry.insert("computer".into(), json!(computer));
        entry.insert("computerName".into(), json!(computer_name));
        entry.insert("node".into(), json!(computer_name));
        entry.insert("remoteName".into(), json!(remote_name));
        entry.insert("project".into(), json!(row.project));
        entry.insert("cwd".into(), json!(cwd));
        entry.insert("avatar".into(), json!(avatar));
        entry.insert("presence".into(), json!(presence));
        entry.insert("active".into(), json!(is_active));
        entry.insert("paused".into(), json!(paused));
        entry.insert("currentWork".into(), json!(current_work));
        entry.insert("turnActive".into(), json!(turn_active));
        entry.insert("workingSince".into(), json!(working_since));
        entry.insert("startedAt".into(), json!(started_at));
        entry.insert("stoppedAt".into(), json!(stopped_at));
        entry.insert("stopReason".into(), Value::Null);
        entry.insert(
            "incarnation".into(),
            json!(session_id.as_ref().map(|id| json!({ "id": id, "startedAt": started_at }))),
        );
        entry.insert("incarnationRevision".into(), json!(incarnation_revision));
        entry.insert("backgroundTasks".into(), json!(background_tasks));
        entry.insert("subagents".into(), json!(live_subagents));
        entry.insert("openQuestions".into(), json!(open_questions));
        entry.insert("model".into(), json!(model));
        entry.insert("runningModel".into(), json!(running_model));
        entry.insert("effort".into(), json!(effort));
        entry.insert("runningEffort".into(), json!(running_effort));
        entry.insert("modelReport".into(), json!(model_report));
        entry.insert("supervisionReport".into(), json!(supervision_report));
        entry.insert("accountLoginName".into(), json!(account_login_name));
        entry.insert("accountLoginHandle".into(), json!(account_login_handle));
        entry.insert("accountId".into(), json!(account_id));
        entry.insert("lastActiveAt".into(), json!(last_active_at));
        let recording_state = if kind == "agent" {
            compute_session_recording_state(
                state,
                session_id.as_deref(),
                harness.as_deref(),
                is_active,
                row.metadata_json.as_deref(),
            )
        } else {
            Value::Null
        };
        entry.insert("recordingState".into(), recording_state);
        out.push(Value::Object(entry));
    }

    let node_id = nexus_common::derive_node_id().ok();
    Ok(json!({
        "daemonBootId": boot_id,
        "nodeId": node_id,
        "localOperatorName": local_operator_name,
        "livePosition": {
            "bootId": boot_id,
            "liveSeq": live_seq,
        },
        "agents": out,
    }))
}

/// `session.history`: return a page of materialized turns (newest first) for a session, together
/// with `livePosition { bootId, liveSeq }`, `contiguousFinishedStep`, per-block `(stepNumber,
/// stepId, helperId, callId, finished, truncated)`, opaque `nextBefore` cursor, and on the first
/// page the currently open turn from `CoreEventHub`.
pub async fn handle_session_history(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: SessionHistoryRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: format!("invalid session.history params: {e}"),
            data: None,
        })?,
        _ => SessionHistoryRequest::default(),
    };

    let (session_id, agent_id) = resolve_history_target(state, caller, &req).await?;
    require_history_access(caller, &session_id, agent_id.as_deref(), "session.history")?;
    let limit_turns = req
        .limit_turns
        .unwrap_or(DEFAULT_HISTORY_LIMIT_TURNS)
        .clamp(1, MAX_HISTORY_LIMIT_TURNS);

    let active_read_binding = state.active_pact_read_binding();
    let active_hooks_root = state.active_pact_hooks_root();
    let ((boot_id, live_seq), open_turn, open_steps) = state
        .core_events
        .open_turn_snapshot_for_session(&session_id);
    if let Some(page) = super::chat_history::page(
        &state.store,
        Path::new(state.nexus_home()),
        active_read_binding.clone(),
        active_hooks_root.clone(),
        &session_id,
        agent_id.as_deref(),
        req.before.as_deref(),
        limit_turns,
    )
    .await?
    {
        let mut finished = Vec::new();
        let mut unfinished = open_steps.clone();
        for turn in &page.turns {
            for msg in turn["messages"].as_array().into_iter().flatten() {
                for block in msg["blocks"].as_array().into_iter().flatten() {
                    if block["helperId"].as_str().is_some() {
                        continue;
                    }
                    if let Some(n) = block["stepNumber"].as_u64() {
                        if block["finished"] == true {
                            finished.push(n);
                        } else {
                            unfinished.push(n);
                        }
                    }
                }
            }
        }
        let recording = if page.source == "sqlite" && req.before.is_none() {
            json!({"recording":true,"mode":"sqlite","reason":null,"message":null})
        } else {
            compute_recording_state_for_history(state, &session_id, agent_id.as_deref()).await
        };
        return Ok(json!({
            "daemonBootId":boot_id,"sessionId":session_id,"agentId":agent_id,
            "livePosition":{"bootId":boot_id,"liveSeq":live_seq},
            "contiguousFinishedStep":compute_contiguous_finished_step(&finished,&unfinished),
            "recordingState":recording,"recordingSourceVersion":1,"recordingSource":page.source,
            "historySource":page.history_source,"historySourceReason":page.history_source_reason,
            "recordingSegmentId":page.segment,"turns":page.turns,
            "openTurn":if req.before.is_none(){open_turn}else{None},
            "hasMore":page.next.is_some(),"nextBefore":page.next,"nextCursor":page.next,
        }));
    }

    let before_cursor = match req
        .before
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(decode_history_cursor(raw).ok_or_else(|| RpcError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "invalid session.history before cursor".to_string(),
            data: None,
        })?),
        None => None,
    };

    let mut finished_main_steps: Vec<u64> = Vec::new();
    let mut unfinished_main_steps: Vec<u64> = open_steps.clone();
    let mut turn_values: Vec<Value> = Vec::new();
    let mut has_more = false;
    let mut next_before: Option<String> = None;

    let mut history_source: &'static str = "plain";
    let mut history_source_reason: Option<String> = None;

    let pact_cfg = match resolve_pact_reader_config_with_active(
        Path::new(state.nexus_home()),
        active_read_binding,
        active_hooks_root,
    ) {
        Ok(Some(cfg)) => Some(cfg),
        Ok(None) => {
            history_source_reason = Some("recorder_not_installed".to_string());
            None
        }
        Err(err) => {
            if let Some(reason) = is_recorder_unavailable_error(&err) {
                history_source_reason = Some(reason.to_string());
                None
            } else {
                return Err(err);
            }
        }
    };

    if let Some(cfg) = pact_cfg.as_ref() {
        let aid = agent_id.as_deref().ok_or_else(|| RpcError {
            code: nexus_contracts::codes::NOT_FOUND,
            message: "history unavailable: session has no agent identity".into(),
            data: None,
        })?;
        let (
            pact_cursor_in,
            pact_exhausted_in,
            sql_cursor_in,
            sql_exhausted_in,
            mut seen_turn_ids_order,
            mut seen_cids_order,
            mut seen_step_ids_order,
            mut seen_step_nums_order,
        ) = match &before_cursor {
            None => (
                None,
                false,
                None,
                false,
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            Some(HistoryCursor::Pact(pc)) => (
                Some(pc.clone()),
                false,
                None,
                true,
                pc.seam_turn_ids.clone(),
                pc.seam_cids.clone(),
                pc.seam_step_ids.clone(),
                pc.seam_step_nums.clone(),
            ),
            Some(HistoryCursor::Sql {
                started_at,
                first_ev,
                turn_id,
            }) => (
                None,
                true,
                Some(SqlCursor {
                    started_at: *started_at,
                    first_ev: *first_ev,
                    turn_id: turn_id.clone(),
                }),
                false,
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            Some(HistoryCursor::Merged(mc)) => (
                mc.pact.clone(),
                mc.pact_exhausted,
                mc.sql.clone(),
                mc.sql_exhausted,
                mc.seen_turn_ids.clone(),
                mc.seen_cids.clone(),
                mc.seen_step_ids.clone(),
                mc.seen_step_nums.clone(),
            ),
        };

        const MAX_MERGED_SEAM_ITEMS: usize = 512;
        let mut seen_turn_ids: HashSet<String> = seen_turn_ids_order.iter().cloned().collect();
        let mut seen_cids: HashSet<String> = seen_cids_order.iter().cloned().collect();
        let mut seen_step_ids: HashSet<(String, String)> =
            seen_step_ids_order.iter().cloned().collect();
        let mut seen_step_nums: HashSet<(String, u64)> =
            seen_step_nums_order.iter().cloned().collect();

        let pact_seam = SeamContext {
            seen_turn_ids: seen_turn_ids.clone(),
            seen_cids: seen_cids.clone(),
            seen_step_ids: seen_step_ids.clone(),
            seen_step_nums: seen_step_nums.clone(),
            open_main_steps: if before_cursor.is_none() {
                open_steps.iter().copied().collect()
            } else {
                HashSet::new()
            },
        };

        // 1. Query the running history recorder plugin first. If it is not running or gets killed
        // mid-read, fall back immediately to plain SQLite history with an explicit neutral reason.
        let pact_page_opt = if pact_exhausted_in {
            None
        } else {
            match fetch_pact_turns_page(
                cfg,
                aid,
                &session_id,
                limit_turns,
                pact_cursor_in.as_ref(),
                &pact_seam,
            )
            .await
            {
                Ok(page) => {
                    history_source = "recorder";
                    history_source_reason = None;
                    Some(page)
                }
                Err(err) => {
                    if let Some(reason) = is_recorder_unavailable_error(&err) {
                        history_source = "plain";
                        history_source_reason = Some(reason.to_string());
                        None
                    } else {
                        return Err(err);
                    }
                }
            }
        };

        // 2. Read legacy SQL rows (read-only; empty on split stores unless pre-existing rows).
        // Never restart an already-exhausted SQL stream from `None` when the recorder goes down
        // mid-pagination; doing so would repeat newest SQL turns after page 1.
        let (sql_items, sql_has_more) = if sql_exhausted_in {
            (Vec::new(), false)
        } else {
            let sql_before_ref = sql_cursor_in
                .as_ref()
                .map(|c| (c.started_at, c.first_ev, c.turn_id.as_str()));
            load_sql_turns_page(&state.store, &session_id, sql_before_ref, limit_turns).await?
        };

        // Fast path: no legacy SQL rows -> return PACT directly.
        if sql_items.is_empty() && !sql_has_more {
            if let Some(pact_page) = pact_page_opt {
                finished_main_steps.extend(pact_page.finished_main_steps);
                unfinished_main_steps.extend(pact_page.unfinished_main_steps);
                turn_values.extend(pact_page.turns);
                has_more = pact_page.has_more;
                next_before = pact_page.next_cursor.as_ref().map(encode_pact_cursor);
            }
        } else {
            // Merge PACT (primary) and legacy SQL (read-only) chronologically by positive identity.
            let (pact_items, pact_page_has_more, pact_page_next_cursor) = match pact_page_opt {
                None => (Vec::new(), false, None),
                Some(p) => (p.turn_items, p.has_more, p.next_cursor),
            };

            let mut candidates: Vec<MergeStreamEntry<'_>> =
                Vec::with_capacity(pact_items.len() + sql_items.len());
            for (idx, item) in pact_items.iter().enumerate() {
                candidates.push(MergeStreamEntry {
                    stream_idx: 0,
                    item_idx: idx,
                    turn_id: item.canonical_turn_id.as_deref(),
                    complete: item.complete,
                    continues_before: item.continues_before,
                    started_at: item.started_at,
                    last_step: item.last_step,
                    cids: &item.client_message_ids,
                    step_ids: &item.step_id_keys,
                    step_nums: &item.step_num_keys,
                });
            }
            for (idx, item) in sql_items.iter().enumerate() {
                // Full PACT always wins over legacy SQL on positive-identity matches regardless
                // of small `startedAt` skew (e.g. a legacy SQL tail stamped 1ms later than PACT).
                let matching_pact = pact_items.iter().find(|p| {
                    item.client_message_ids
                        .iter()
                        .any(|c| p.client_message_ids.contains(c))
                        || item
                            .step_id_keys
                            .iter()
                            .any(|k| p.step_id_keys.contains(k))
                        || item
                            .step_num_keys
                            .iter()
                            .any(|k| p.step_num_keys.contains(k))
                });
                let (sort_started_at, sort_last_step) = match matching_pact {
                    Some(p) => (p.started_at, p.last_step),
                    None => (item.started_at, item.last_step),
                };
                candidates.push(MergeStreamEntry {
                    stream_idx: 1,
                    item_idx: idx,
                    turn_id: None,
                    // A finalized SQL twin covers the entire unstamped fragment. Let it
                    // win the tie so its full identity survives into subsequent pages.
                    // Stamped slices must continue by piece sequence as usual.
                    complete: item.finalized && matching_pact.is_some_and(|p| {
                        p.canonical_turn_id.is_none() && p.continues_before
                    }),
                    continues_before: false,
                    started_at: sort_started_at,
                    last_step: sort_last_step,
                    cids: &item.client_message_ids,
                    step_ids: &item.step_id_keys,
                    step_nums: &item.step_num_keys,
                });
            }

            let stream_lens = [pact_items.len(), sql_items.len()];
            let (emitted, prefixes) = merge_k_way_page(
                2,
                &stream_lens,
                candidates,
                limit_turns,
                &mut seen_turn_ids,
                &mut seen_turn_ids_order,
                &mut seen_cids,
                &mut seen_cids_order,
                &mut seen_step_ids,
                &mut seen_step_ids_order,
                &mut seen_step_nums,
                &mut seen_step_nums_order,
                MAX_MERGED_SEAM_ITEMS,
            );
            for &(stream_idx, item_idx) in &emitted {
                if stream_idx == 0 {
                    let t = &pact_items[item_idx];
                    finished_main_steps.extend_from_slice(&t.finished_main_steps);
                    unfinished_main_steps.extend_from_slice(&t.unfinished_main_steps);
                    turn_values.push(t.turn_json.clone());
                } else {
                    let t = &sql_items[item_idx];
                    finished_main_steps.extend_from_slice(&t.finished_main_steps);
                    unfinished_main_steps.extend_from_slice(&t.unfinished_main_steps);
                    turn_values.push(t.turn_json.clone());
                }
            }

            let pact_prefix = prefixes[0];
            let (next_pact, next_pact_exhausted) = if pact_exhausted_in {
                (None, true)
            } else if pact_prefix > 0 {
                let consumed = &pact_items[pact_prefix - 1];
                if consumed.has_older && consumed.before_cursor.is_some() {
                    (consumed.before_cursor.clone(), false)
                } else {
                    (None, true)
                }
            } else if pact_items.is_empty() {
                if pact_page_has_more && pact_page_next_cursor.is_some() {
                    (pact_page_next_cursor, false)
                } else {
                    (None, true)
                }
            } else {
                // PACT had unemitted turns older than this page; keep its input cursor.
                (pact_cursor_in, false)
            };

            let sql_prefix = prefixes[1];
            let (next_sql, next_sql_exhausted) = if sql_exhausted_in {
                (None, true)
            } else if sql_prefix > 0 {
                let consumed = &sql_items[sql_prefix - 1];
                let sql_has_older = (sql_prefix < sql_items.len()) || sql_has_more;
                if sql_has_older {
                    (
                        Some(SqlCursor {
                            started_at: consumed.started_at,
                            first_ev: consumed.first_ev,
                            turn_id: consumed.turn_id.clone(),
                        }),
                        false,
                    )
                } else {
                    (None, true)
                }
            } else if sql_items.is_empty() && !sql_has_more {
                (None, true)
            } else {
                // SQL had unemitted turns older than this page; keep its input cursor.
                (sql_cursor_in, false)
            };

            let mut next_pact = next_pact;
            if let Some(ref mut pact_cur) = next_pact {
                // `MergedHistoryCursor` already owns the single authoritative seam sets and
                // passes them to `fetch_pact_turns_page` via `SeamContext`.
                pact_cur.strip_seams();
                // A skipped legacy fragment must not lend its synthetic ID to the
                // next unrelated turn after all of its older chunks are filtered.
                if pact_prefix > 0 {
                    let tail = &pact_items[pact_prefix - 1];
                    if tail.continues_before
                        && tail.canonical_turn_id.is_none()
                        && !emitted.contains(&(0, pact_prefix - 1))
                    {
                        pact_cur.continued_legacy_turn_id = None;
                    }
                }
            }

            has_more = !next_pact_exhausted || !next_sql_exhausted;
            if has_more {
                next_before = Some(encode_merged_cursor(&MergedHistoryCursor {
                    pact: next_pact,
                    pact_exhausted: next_pact_exhausted,
                    sql: next_sql,
                    sql_exhausted: next_sql_exhausted,
                    seen_turn_ids: seen_turn_ids_order,
                    seen_cids: seen_cids_order,
                    seen_step_ids: seen_step_ids_order,
                    seen_step_nums: seen_step_nums_order,
                }));
            }
        }
    } else {
        // No configured or installed PACT recorder: SQLite-only read path.
        // Never restart an already-exhausted SQL stream from `None` if the recorder was disabled
        // or went offline between page 1 and page 2.
        let sql_already_exhausted = match &before_cursor {
            Some(HistoryCursor::Pact(_)) => true,
            Some(HistoryCursor::Merged(mc)) => mc.sql_exhausted,
            _ => false,
        };
        if !sql_already_exhausted {
            let sql_before_ref = match &before_cursor {
                Some(HistoryCursor::Sql {
                    started_at,
                    first_ev,
                    turn_id,
                }) => Some((*started_at, *first_ev, turn_id.as_str())),
                Some(HistoryCursor::Merged(mc)) => mc
                    .sql
                    .as_ref()
                    .map(|c| (c.started_at, c.first_ev, c.turn_id.as_str())),
                _ => None,
            };
            let (sql_items, sql_has_more) =
                load_sql_turns_page(&state.store, &session_id, sql_before_ref, limit_turns).await?;
            for item in &sql_items {
                finished_main_steps.extend_from_slice(&item.finished_main_steps);
                unfinished_main_steps.extend_from_slice(&item.unfinished_main_steps);
                turn_values.push(item.turn_json.clone());
            }
            if sql_has_more {
                has_more = true;
                next_before = sql_items
                    .last()
                    .map(|t| encode_turn_cursor(t.started_at, t.first_ev, &t.turn_id));
            }
        }
    }

    let contiguous_finished_step =
        compute_contiguous_finished_step(&finished_main_steps, &unfinished_main_steps);

    let open_turn_out = if before_cursor.is_none() {
        open_turn
    } else {
        None
    };

    let recording_state =
        compute_recording_state_for_history(state, &session_id, agent_id.as_deref()).await;

    Ok(json!({
        "daemonBootId": boot_id,
        "sessionId": session_id,
        "agentId": agent_id,
        "livePosition": {
            "bootId": boot_id,
            "liveSeq": live_seq,
        },
        "contiguousFinishedStep": contiguous_finished_step,
        "recordingState": recording_state,
        "recordingSource": if history_source == "recorder" { "pact" } else { "sqlite" },
        "historySource": history_source,
        "historySourceReason": history_source_reason,
        "turns": turn_values,
        "openTurn": open_turn_out,
        "hasMore": has_more,
        "nextBefore": next_before,
        "nextCursor": next_before,
    }))
}

/// `session.history.block`: fetch a single saved block in full (un-truncated) by its `blockId`.
pub async fn handle_session_history_block(
    state: &AppState,
    caller: &Caller,
    params: Option<&Value>,
) -> Result<Value, RpcError> {
    let req: SessionHistoryBlockRequest = match params {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone()).map_err(|e| RpcError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: format!("invalid session.history.block params: {e}"),
            data: None,
        })?,
        _ => {
            return Err(RpcError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "session.history.block requires sessionId and blockId".to_string(),
                data: None,
            })
        }
    };

    let sid = req.session_id.trim();
    if sid.is_empty() {
        return Err(RpcError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "session.history.block requires non-empty sessionId".to_string(),
            data: None,
        });
    }
    let target_agent_id = resolve_agent_id_for_session(&state.store, sid).await;
    require_history_access(
        caller,
        sid,
        target_agent_id.as_deref(),
        "session.history.block",
    )?;

    if req.block_id.starts_with("plain:") && state.store.has_split_authority() {
        let block = super::chat_history::block(&state.store, sid, &req.block_id).await?;
        return Ok(json!({"sessionId":sid,"blockId":req.block_id,"block":block}));
    }
    if req.block_id.starts_with("pact:") {
        let active_read_binding = state.active_pact_read_binding();
        let active_hooks_root = state.active_pact_hooks_root();
        let cfg = resolve_pact_reader_config_with_active(
            Path::new(state.nexus_home()),
            active_read_binding,
            active_hooks_root,
        )?
        .ok_or_else(|| RpcError {
            code: nexus_contracts::codes::NOT_FOUND,
            message: "PACT history reader is unavailable".to_string(),
            data: None,
        })?;
        let full_block = fetch_pact_history_block(
            &cfg,
            sid,
            target_agent_id.as_deref(),
            &req.block_id,
        )
        .await?;
        return Ok(json!({
            "sessionId": sid,
            "blockId": req.block_id,
            "block": full_block,
        }));
    }

    let (msg_id, idx_str) = req.block_id.rsplit_once(':').ok_or_else(|| RpcError {
        code: nexus_contracts::codes::INVALID_PARAMS,
        message: "invalid blockId format".to_string(),
        data: None,
    })?;
    let block_idx: usize = idx_str.parse().map_err(|_| RpcError {
        code: nexus_contracts::codes::INVALID_PARAMS,
        message: "invalid blockId index".to_string(),
        data: None,
    })?;

    let repo = AgentSessionMessages::new(&state.store);
    let msg = repo
        .message_by_id(&SessionId(sid.to_string()), msg_id)
        .await
        .map_err(|e| RpcError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("failed to load message: {e}"),
            data: None,
        })?
        .ok_or_else(|| RpcError {
            code: nexus_contracts::codes::NOT_FOUND,
            message: format!("history block not found: {}", req.block_id),
            data: None,
        })?;

    let raw_blocks = parse_content_blocks(&msg.content_json);
    let raw_block = raw_blocks.into_iter().nth(block_idx).ok_or_else(|| RpcError {
        code: nexus_contracts::codes::NOT_FOUND,
        message: format!("history block index out of range: {}", req.block_id),
        data: None,
    })?;
    let msg_finalized = msg.status != "streaming" && msg.finalized_at.is_some();
    let full_block = normalize_history_block(raw_block, &req.block_id, msg_finalized, false);

    Ok(json!({
        "sessionId": sid,
        "blockId": req.block_id,
        "block": full_block,
    }))
}

pub(crate) async fn resolve_agent_id_for_session(
    store: &nexus_store::Store,
    sid: &str,
) -> Option<String> {
    if let Some(aid) = Sessions::new(store)
        .find_by_session_id(&SessionId(sid.to_string()))
        .await
        .ok()
        .flatten()
        .and_then(|s| s.agent_id)
    {
        return Some(aid);
    }
    AgentRuntimes::new(store)
        .find_by_runtime_id(sid)
        .await
        .ok()
        .flatten()
        .map(|rt| rt.agent_id)
}

async fn resolve_history_target(
    state: &AppState,
    caller: &Caller,
    req: &SessionHistoryRequest,
) -> Result<(String, Option<String>), RpcError> {
    if let Some(sid) = req
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let authoritative_agent_id = resolve_agent_id_for_session(&state.store, sid).await;
        if let Some(req_aid) = req
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if authoritative_agent_id.as_deref() != Some(req_aid) {
                return Err(RpcError {
                    code: nexus_contracts::codes::FORBIDDEN,
                    message: "session.history agentId does not match authoritative session owner"
                        .to_string(),
                    data: None,
                });
            }
        }
        require_history_access(
            caller,
            sid,
            authoritative_agent_id.as_deref(),
            "session.history",
        )?;
        return Ok((sid.to_string(), authoritative_agent_id));
    }

    let agents_repo = Agents::new(&state.store);
    let agent_row = if let Some(aid) = req
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        agents_repo.find_by_id(aid).await.map_err(|e| RpcError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("failed to resolve agentId: {e}"),
            data: None,
        })?
    } else if let Some(name) = req.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        agents_repo
            .find_by_project_name(&caller.project, name)
            .await
            .map_err(|e| RpcError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: format!("failed to resolve agent name: {e}"),
                data: None,
            })?
    } else {
        return Err(RpcError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "session.history requires sessionId, agentId, or name".to_string(),
            data: None,
        });
    };

    let Some(row) = agent_row else {
        if !is_history_operator_caller(caller) {
            return Err(RpcError {
                code: nexus_contracts::codes::FORBIDDEN,
                message: "session.history requires operator authority or matching verified session owner"
                    .to_string(),
                data: None,
            });
        }
        return Err(RpcError {
            code: nexus_contracts::codes::NOT_FOUND,
            message: "agent not found".to_string(),
            data: None,
        });
    };

    require_history_access(caller, "", Some(&row.agent_id), "session.history")?;

    let runtimes = AgentRuntimes::new(&state.store);
    let rt = if let Some(active) = runtimes.active_for_agent(&row.agent_id).await.ok().flatten() {
        Some(active)
    } else {
        runtimes
            .list_for_agent(&row.agent_id, true)
            .await
            .unwrap_or_default()
            .into_iter()
            .next()
    };

    let Some(rt) = rt else {
        return Err(RpcError {
            code: nexus_contracts::codes::NOT_FOUND,
            message: format!("agent {} has no recorded session", row.agent_id),
            data: None,
        });
    };

    Ok((rt.runtime_id, Some(row.agent_id)))
}

const NOT_RECORDING_MESSAGE: &str = "This chat is not being recorded";

fn is_proxy_supported_harness(harness: &str) -> bool {
    matches!(
        harness.trim().to_ascii_lowercase().as_str(),
        "claude" | "codex" | "agy" | "antigravity" | "opencode" | "hermes" | "pi"
    )
}

fn has_enabled_direct_proxy_recorder(nexus_home: &Path) -> bool {
    let reg_path = nexus_home
        .join("plugins")
        .join(crate::cli::plugin_registry::PLUGIN_REGISTRY_FILENAME);
    let Ok(bytes) = std::fs::read(&reg_path) else {
        return false;
    };
    let Ok(root) = serde_json::from_slice::<Value>(&bytes) else {
        return false;
    };
    let Some(plugins) = root.get("plugins").and_then(Value::as_object) else {
        return false;
    };
    for rec in plugins.values() {
        let state_str = rec.get("state").and_then(Value::as_str).unwrap_or("");
        if !state_str.eq_ignore_ascii_case("enabled") {
            continue;
        }
        if rec.get("lastFailure").is_some_and(|v| !v.is_null()) {
            continue;
        }
        let Some(manifest) = rec.get("manifest") else {
            continue;
        };
        let provides_proxy_record = manifest
            .get("provides")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter().any(|entry| {
                    entry
                        .get("point")
                        .and_then(Value::as_str)
                        .is_some_and(|p| p == "proxy.record")
                })
            });
        let cap_proxy_record = manifest
            .get("capabilities")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .any(|c| c.as_str().is_some_and(|s| s == "proxy.record"))
            });
        if provides_proxy_record || cap_proxy_record {
            return true;
        }
    }
    false
}

/// Truthful recording state for an agent chat, so Lens can warn clearly whenever a chat is not
/// being recorded (Gateway disconnected/off without an active direct-proxy recorder, proxy
/// disabled, legacy proxy slot, direct fallback, or unsupported harness).
pub fn compute_session_recording_state(
    state: &AppState,
    session_id: Option<&str>,
    harness: Option<&str>,
    is_active: bool,
    agent_metadata_json: Option<&str>,
) -> Value {
    use crate::daemon::proxy_control::lifecycle::{ProxyMode, ProxySlot};
    use crate::daemon::proxy_control::policy;

    // While an authenticated Gateway agent-hook observer is actively connected to Nexus, the
    // Gateway hook recorder covers agent chats independently of the proxy slot.
    if state
        .ws
        .gateway_stream_publisher()
        .is_some_and(|gw| gw.has_recording_hook())
    {
        return json!({
            "recording": true,
            "mode": "gateway",
            "reason": Value::Null,
            "message": Value::Null,
        });
    }

    let not_recording = |reason: &str| {
        json!({
            "recording": false,
            "mode": "none",
            "reason": reason,
            "message": NOT_RECORDING_MESSAGE,
        })
    };

    if let Some(h) = harness.map(str::trim).filter(|s| !s.is_empty()) {
        if !is_proxy_supported_harness(h) {
            return not_recording("unsupported_harness");
        }
    }

    let agent_proxy_enabled =
        nexus_store::repos::resolve_agent_proxy_enabled(agent_metadata_json);
    if !agent_proxy_enabled
        || !policy::proxy_enabled_env()
        || harness.is_some_and(policy::harness_explicit_disable)
    {
        return not_recording("proxy_off");
    }

    let configured_slot =
        ProxySlot::parse(nexus_store::repos::resolve_agent_proxy_choice(agent_metadata_json))
            .unwrap_or(ProxySlot::Generic);
    let live_slot = if is_active {
        session_id.and_then(|sid| state.session_proxy_slot(&SessionId(sid.to_string())))
    } else {
        None
    };
    let effective_slot = live_slot.unwrap_or(configured_slot);
    if effective_slot != ProxySlot::Generic {
        return not_recording("legacy_proxy_slot");
    }

    if !state.generic_proxy_lifecycle.is_global_enabled()
        || state.generic_proxy_lifecycle.mode() == ProxyMode::Off
    {
        return not_recording("proxy_off");
    }

    if state.generic_proxy_lifecycle.mode() != ProxyMode::On {
        return not_recording("proxy_unavailable");
    }

    if !has_enabled_direct_proxy_recorder(Path::new(state.nexus_home())) {
        return not_recording("recorder_unavailable");
    }

    if is_active {
        if let Some(sid) = session_id {
            if !state.has_attached_proxy_route(&SessionId(sid.to_string())) {
                return not_recording("proxy_fallback_direct");
            }
        }
    }

    json!({
        "recording": true,
        "mode": "proxy_direct",
        "reason": Value::Null,
        "message": Value::Null,
    })
}

async fn compute_recording_state_for_history(
    state: &AppState,
    session_id: &str,
    agent_id: Option<&str>,
) -> Value {
    let agent_row = match agent_id {
        Some(aid) => Agents::new(&state.store).find_by_id(aid).await.ok().flatten(),
        None => None,
    };
    let active_rt = match agent_id {
        Some(aid) => AgentRuntimes::new(&state.store)
            .active_for_agent(aid)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let session_row = Sessions::new(&state.store)
        .find_by_session_id(&SessionId(session_id.to_string()))
        .await
        .ok()
        .flatten();
    let is_active = active_rt
        .as_ref()
        .is_some_and(|rt| rt.runtime_id == session_id && rt.active && rt.stopped_at.is_none());
    let harness = active_rt
        .as_ref()
        .filter(|rt| rt.runtime_id == session_id)
        .map(|rt| rt.harness.clone())
        .or_else(|| {
            session_row
                .as_ref()
                .and_then(|s| s.agent.clone())
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| agent_row.as_ref().and_then(|a| a.default_harness.clone()));

    compute_session_recording_state(
        state,
        Some(session_id),
        harness.as_deref(),
        is_active,
        agent_row.as_ref().and_then(|a| a.metadata_json.as_deref()),
    )
}

fn map_roster_presence(
    is_active: bool,
    stored: Presence,
    turn_active: bool,
    has_bg_tasks: bool,
    paused: bool,
    has_open_questions: bool,
) -> &'static str {
    if !is_active {
        return "offline";
    }
    match stored {
        Presence::Offline => "offline",
        Presence::NeedsSetup => "sign_in",
        Presence::NotResponding | Presence::QuotaExhausted => "errored",
        Presence::Busy => {
            if has_open_questions {
                "waiting"
            } else {
                "busy"
            }
        }
        Presence::Online => {
            if has_open_questions || paused {
                "waiting"
            } else if turn_active || has_bg_tasks {
                "busy"
            } else {
                "online"
            }
        }
    }
}

fn resolve_roster_mode(transport: Option<&str>, metadata_json: Option<&str>) -> &'static str {
    if let Some(t) = transport {
        if matches!(
            t,
            "acp" | "codex-appserver" | "opencode-server" | "headless"
        ) {
            return "headless";
        }
        if matches!(t, "pty" | "tmux" | "headed") {
            return "headed";
        }
    }
    match extract_metadata_string(metadata_json, &["launchMode", "defaultMode", "mode"]) {
        Some(m) if m.eq_ignore_ascii_case("headless") => "headless",
        _ => "headed",
    }
}

fn extract_metadata_string(metadata_json: Option<&str>, keys: &[&str]) -> Option<String> {
    let raw = metadata_json?;
    let parsed: Value = serde_json::from_str(raw).ok()?;
    for key in keys {
        if let Some(s) = parsed
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

fn extract_avatar(metadata_json: Option<&str>) -> Option<String> {
    extract_metadata_string(metadata_json, &["avatar", "avatarUrl"])
}

fn extract_telemetry_account_id(
    report: &nexus_contracts::model_report::RuntimeModelReport,
) -> Option<String> {
    let val = serde_json::to_value(report).ok()?;
    let telemetry = val.get("telemetry")?;
    for path in [
        &["quota", "accountId"][..],
        &["account", "accountId"][..],
        &["accountId"][..],
    ] {
        let mut cursor = telemetry;
        for key in path {
            let Some(next) = cursor.get(*key) else {
                cursor = &Value::Null;
                break;
            };
            cursor = next;
        }
        if let Some(s) = cursor
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

pub(crate) fn extract_model_and_effort_from_value(
    val: &Value,
) -> (Option<String>, Option<String>, Option<String>, Option<String>) {
    let pick_model = |slot: &str| -> Option<String> {
        let entry = val.get(slot)?;
        if entry.get("status").and_then(Value::as_str) == Some("observed") {
            if let Some(model_id) = entry
                .get("observation")
                .and_then(|obs| obs.get("modelId").or_else(|| obs.get("model")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(model_id.to_string());
            }
        }
        entry
            .get("model")
            .or_else(|| entry.get("modelId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let pick_effort = |slot: &str| -> Option<String> {
        let entry = val.get(slot)?;
        if entry.get("status").and_then(Value::as_str) == Some("observed") {
            if let Some(effort) = entry
                .get("observation")
                .and_then(|obs| obs.get("effort"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(effort.to_string());
            }
        }
        entry
            .get("effort")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let configured_model = pick_model("configured");
    let running_model = pick_model("responseReported")
        .or_else(|| pick_model("turnSelected"))
        .or_else(|| configured_model.clone());
    let configured_effort = pick_effort("configured");
    let running_effort = pick_effort("responseReported")
        .or_else(|| pick_effort("turnSelected"))
        .or_else(|| configured_effort.clone());
    (
        configured_model.or_else(|| running_model.clone()),
        running_model,
        configured_effort.or_else(|| running_effort.clone()),
        running_effort,
    )
}

fn extract_model_and_effort(
    report: &nexus_contracts::model_report::RuntimeModelReport,
) -> (Option<String>, Option<String>, Option<String>, Option<String>) {
    let Ok(val) = serde_json::to_value(report) else {
        return (None, None, None, None);
    };
    extract_model_and_effort_from_value(&val)
}

#[derive(Debug, Clone)]
struct SqlTurnItem {
    finalized: bool,
    turn_json: Value,
    started_at: i64,
    first_ev: i64,
    turn_id: String,
    last_step: Option<u64>,
    finished_main_steps: Vec<u64>,
    unfinished_main_steps: Vec<u64>,
    client_message_ids: Vec<String>,
    step_id_keys: Vec<(String, String)>,
    step_num_keys: Vec<(String, u64)>,
}

async fn load_sql_turns_page(
    store: &nexus_store::Store,
    session_id: &str,
    before: Option<(i64, i64, &str)>,
    limit_turns: usize,
) -> Result<(Vec<SqlTurnItem>, bool), RpcError> {
    let repo = AgentSessionMessages::new(store);
    let (turns, sql_has_more) = repo
        .turns_page_for_session(&SessionId(session_id.to_string()), before, limit_turns as i64)
        .await
        .map_err(|e| RpcError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("failed to query session turns: {e}"),
            data: None,
        })?;

    if turns.is_empty() {
        return Ok((Vec::new(), sql_has_more));
    }

    let turn_ids: Vec<String> = turns.iter().map(|t| t.id.clone()).collect();
    let messages = repo
        .messages_for_turns(&turn_ids)
        .await
        .map_err(|e| RpcError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("failed to query session messages: {e}"),
            data: None,
        })?;

    let mut messages_by_turn: HashMap<String, Vec<nexus_store::repos::AgentSessionMessageRow>> =
        HashMap::new();
    for msg in messages {
        messages_by_turn
            .entry(msg.turn_id.clone())
            .or_default()
            .push(msg);
    }

    let mut items = Vec::with_capacity(turns.len());
    for turn in turns {
        let turn_is_finalized = turn.status != "streaming" && turn.finalized_at.is_some();
        let turn_msgs = messages_by_turn.remove(&turn.id).unwrap_or_default();
        let mut first_step: Option<u64> = None;
        let mut last_step: Option<u64> = None;
        let mut finished_main_steps = Vec::new();
        let mut unfinished_main_steps = Vec::new();
        let mut client_message_ids = Vec::new();
        let mut step_id_keys = Vec::new();
        let mut step_num_keys = Vec::new();
        let mut msg_values = Vec::with_capacity(turn_msgs.len());

        for msg in turn_msgs {
            let msg_finalized =
                turn_is_finalized || (msg.status != "streaming" && msg.finalized_at.is_some());
            let raw_blocks = parse_content_blocks(&msg.content_json);
            let mut block_values = Vec::with_capacity(raw_blocks.len());
            let mut client_message_id = None;

            for (idx, raw_block) in raw_blocks.into_iter().enumerate() {
                let block_id = format!("{}:{idx}", msg.id);
                let normalized = normalize_history_block(raw_block, &block_id, msg_finalized, true);
                let step_num = normalized.get("stepNumber").and_then(Value::as_u64);
                let step_id = normalized
                    .get("stepId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let helper_id = normalized
                    .get("helperId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                // Use the same lane as PACT even when no step ID or number exists.
                // The wire ID remains the original value from the first matching block.
                if let Some(cid) = normalized["clientMessageId"]
                    .as_str()
                    .or_else(|| normalized["client_message_id"].as_str())
                    .filter(|id| !id.trim().is_empty())
                {
                    client_message_id.get_or_insert_with(|| cid.to_owned());
                    client_message_ids.push(super::pact_history::lineage_key(
                        helper_id.map(str::trim).filter(|id| !id.is_empty()),
                        cid.trim().to_owned(),
                    ));
                }
                let helper_key = helper_id.unwrap_or("").to_string();
                let is_finished = normalized
                    .get("finished")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);

                if let Some(sid_str) = step_id {
                    step_id_keys.push((helper_key.clone(), sid_str.to_string()));
                }
                if let Some(s) = step_num {
                    step_num_keys.push((helper_key, s));
                    if helper_id.is_none() {
                        first_step = Some(first_step.map_or(s, |cur| cur.min(s)));
                        last_step = Some(last_step.map_or(s, |cur| cur.max(s)));
                        if is_finished {
                            finished_main_steps.push(s);
                        } else {
                            unfinished_main_steps.push(s);
                        }
                    }
                }
                block_values.push(normalized);
            }

            msg_values.push(json!({
                "id": msg.id,
                "ordinal": msg.ordinal,
                "role": msg.role,
                "author": msg.author,
                "clientMessageId": client_message_id,
                "createdAt": msg.created_at,
                "finalizedAt": msg.finalized_at,
                "blocks": block_values,
            }));
        }

        let turn_json = json!({
            "turnId": turn.id,
            "status": turn.status,
            "firstStep": first_step,
            "lastStep": last_step,
            "startedAt": turn.started_at,
            "finalizedAt": turn.finalized_at,
            "messages": msg_values,
        });
        items.push(SqlTurnItem {
            finalized: turn_is_finalized,
            turn_json,
            started_at: turn.started_at,
            first_ev: turn.first_stream_event_id,
            turn_id: turn.id,
            last_step,
            finished_main_steps,
            unfinished_main_steps,
            client_message_ids,
            step_id_keys,
            step_num_keys,
        });
    }

    Ok((items, sql_has_more))
}

fn parse_content_blocks(content_json: &str) -> Vec<Value> {
    let Ok(parsed) = serde_json::from_str::<Value>(content_json) else {
        return Vec::new();
    };
    parsed
        .get("blocks")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn is_tool_status_unfinished(status: Option<&str>) -> bool {
    matches!(
        status,
        Some("running") | Some("pending") | Some("in_progress") | Some("streaming")
    )
}

pub(crate) fn normalize_history_block(
    raw: Value,
    block_id: &str,
    msg_finalized: bool,
    apply_truncation: bool,
) -> Value {
    let mut obj = match raw {
        Value::Object(map) => map,
        other => {
            let mut m = Map::new();
            m.insert("type".into(), Value::String("text".into()));
            m.insert("text".into(), Value::String(other.to_string()));
            m
        }
    };

    let block_type = obj
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("text")
        .to_string();

    let step_number = obj
        .get("stepNumber")
        .or_else(|| obj.get("step_number"))
        .and_then(Value::as_u64);
    let step_id = obj
        .get("stepId")
        .or_else(|| obj.get("step_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let helper_id = obj
        .get("helperId")
        .or_else(|| obj.get("helper_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let call_id = if block_type == "tool_call" {
        obj.get("callId")
            .or_else(|| obj.get("id"))
            .or_else(|| obj.get("toolCallId"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    } else {
        None
    };

    let finished = if block_type == "tool_call" {
        let status = obj.get("status").and_then(Value::as_str);
        msg_finalized && !is_tool_status_unfinished(status)
    } else {
        msg_finalized
    };

    let mut truncated = false;
    let mut full_bytes: Option<usize> = None;
    if apply_truncation {
        for field in ["output", "result", "text"] {
            if let Some(s) = obj.get(field).and_then(Value::as_str) {
                if s.len() > MAX_HISTORY_BLOCK_BYTES {
                    let full_len = s.len();
                    let cut = floor_char_boundary(s, MAX_HISTORY_BLOCK_BYTES);
                    let preview = s[..cut].to_string();
                    obj.insert(field.to_string(), Value::String(preview));
                    truncated = true;
                    full_bytes = Some(full_bytes.map_or(full_len, |cur| cur.max(full_len)));
                }
            }
        }
    }

    obj.insert("blockId".into(), Value::String(block_id.to_string()));
    obj.insert(
        "stepNumber".into(),
        step_number.map_or(Value::Null, |n| Value::Number(n.into())),
    );
    obj.insert("stepId".into(), step_id.map_or(Value::Null, Value::String));
    obj.insert(
        "helperId".into(),
        helper_id.map_or(Value::Null, Value::String),
    );
    obj.insert("callId".into(), call_id.map_or(Value::Null, Value::String));
    obj.insert("finished".into(), Value::Bool(finished));
    obj.insert("finalized".into(), Value::Bool(finished));
    obj.insert("truncated".into(), Value::Bool(truncated));
    if let Some(bytes) = full_bytes {
        obj.insert("fullBytes".into(), Value::Number((bytes as u64).into()));
    }
    Value::Object(obj)
}

fn floor_char_boundary(s: &str, max_bytes: usize) -> usize {
    if max_bytes >= s.len() {
        return s.len();
    }
    let mut idx = max_bytes;
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

/// Compute the highest finished main-stream step number strictly below any unfinished or open step.
/// If step 7 is finished while step 6 is still running, this returns at most 5 (never 7).
fn compute_contiguous_finished_step(
    finished_steps: &[u64],
    unfinished_steps: &[u64],
) -> Option<u64> {
    let min_open = unfinished_steps.iter().copied().min();
    finished_steps
        .iter()
        .copied()
        .filter(|&s| min_open.is_none_or(|open| s < open))
        .max()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SqlCursor {
    started_at: i64,
    first_ev: i64,
    turn_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MergedHistoryCursor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pact: Option<PactPageCursor>,
    #[serde(default)]
    pact_exhausted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql: Option<SqlCursor>,
    #[serde(default)]
    sql_exhausted: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seen_turn_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seen_cids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seen_step_ids: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seen_step_nums: Vec<(String, u64)>,
}

enum HistoryCursor {
    Sql {
        started_at: i64,
        first_ev: i64,
        turn_id: String,
    },
    Pact(PactPageCursor),
    Merged(MergedHistoryCursor),
}

const MAX_HISTORY_CURSOR_WIRE_BYTES: usize = 64 * 1024;
/// Raw JSON byte budget before base64url encoding (~1.34x expansion -> <= 44 KiB wire, well below
/// `MAX_HISTORY_CURSOR_WIRE_BYTES`).
const MAX_HISTORY_CURSOR_JSON_BYTES: usize = 32 * 1024;

impl MergedHistoryCursor {
    fn trim_to_json_budget(&mut self, max_json_bytes: usize) {
        if let Some(ref mut pact) = self.pact {
            pact.strip_seams();
        }
        trim_seam_vecs_to_budget(
            self,
            |cur| {
                (
                    &mut cur.seen_cids,
                    &mut cur.seen_step_ids,
                    &mut cur.seen_step_nums,
                    &mut cur.seen_turn_ids,
                )
            },
            max_json_bytes,
        );
        for _ in 0..32 {
            if serde_json::to_string(&*self).map_or(0, |s| s.len()) <= max_json_bytes {
                break;
            }
            let Some(ref mut pact) = self.pact else {
                break;
            };
            let mut changed = false;
            changed |= trim_vec_back_quarter(&mut pact.sup_ids);
            changed |= trim_vec_back_quarter(&mut pact.sup_parents);
            for origin in &mut pact.multi_origins {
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

fn encode_turn_cursor(started_at: i64, first_stream_event_id: i64, turn_id: &str) -> String {
    let raw = format!("{started_at}:{first_stream_event_id}:{turn_id}");
    hex_encode(raw.as_bytes())
}

fn encode_pact_cursor(cursor: &PactPageCursor) -> String {
    let mut bounded = cursor.clone();
    bounded.trim_to_json_budget(MAX_HISTORY_CURSOR_JSON_BYTES);
    let payload = serde_json::to_string(&bounded).unwrap_or_else(|_| "{}".to_string());
    let raw = format!("pact:{payload}");
    format!("b64:{}", URL_SAFE_NO_PAD.encode(raw.as_bytes()))
}

fn encode_merged_cursor(cursor: &MergedHistoryCursor) -> String {
    let mut bounded = cursor.clone();
    bounded.trim_to_json_budget(MAX_HISTORY_CURSOR_JSON_BYTES);
    let payload = serde_json::to_string(&bounded).unwrap_or_else(|_| "{}".to_string());
    let raw = format!("merged:{payload}");
    format!("b64:{}", URL_SAFE_NO_PAD.encode(raw.as_bytes()))
}

fn decode_history_cursor(cursor: &str) -> Option<HistoryCursor> {
    if cursor.is_empty() || cursor.len() > MAX_HISTORY_CURSOR_WIRE_BYTES {
        return None;
    }
    let bytes = if let Some(b64) = cursor.strip_prefix("b64:") {
        URL_SAFE_NO_PAD.decode(b64.as_bytes()).ok()?
    } else {
        hex_decode(cursor)?
    };
    let raw = String::from_utf8(bytes).ok()?;
    if let Some(json_str) = raw.strip_prefix("merged:") {
        let parsed: MergedHistoryCursor = serde_json::from_str(json_str).ok()?;
        return Some(HistoryCursor::Merged(parsed));
    }
    if let Some(json_str) = raw.strip_prefix("pact:") {
        let parsed: PactPageCursor = serde_json::from_str(json_str).ok()?;
        return Some(HistoryCursor::Pact(parsed));
    }
    let mut parts = raw.splitn(3, ':');
    let started_at: i64 = parts.next()?.parse().ok()?;
    let first_ev: i64 = parts.next()?.parse().ok()?;
    let turn_id = parts.next()?.to_string();
    if turn_id.is_empty() {
        return None;
    }
    Some(HistoryCursor::Sql {
        started_at,
        first_ev,
        turn_id,
    })
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for pair in bytes.chunks_exact(2) {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

#[cfg(test)]
mod model_extract_tests {
    use super::*;

    #[test]
    fn extract_model_and_effort_reads_observed_model_id() {
        let acp_report = json!({
            "backend": "claude.acp",
            "observerActive": true,
            "configured": {
                "status": "observed",
                "capability": "supported",
                "observation": { "modelId": "standin-default", "source": "claude.acp.config_options", "observedAt": 1 }
            },
            "turnSelected": { "status": "unknown", "capability": "unverified" },
            "responseReported": { "status": "unknown", "capability": "unverified" }
        });
        let (model, running, _, _) = extract_model_and_effort_from_value(&acp_report);
        assert_eq!(model.as_deref(), Some("standin-default"));
        assert_eq!(running.as_deref(), Some("standin-default"));

        let headed_report = json!({
            "backend": "claude.transcript",
            "observerActive": true,
            "configured": { "status": "unknown", "capability": "supported" },
            "turnSelected": { "status": "unknown", "capability": "unverified" },
            "responseReported": {
                "status": "observed",
                "capability": "supported",
                "observation": { "modelId": "standin-claude", "source": "claude.transcript.assistant", "observedAt": 2 }
            }
        });
        let (model, running, _, _) = extract_model_and_effort_from_value(&headed_report);
        assert_eq!(model.as_deref(), Some("standin-claude"));
        assert_eq!(running.as_deref(), Some("standin-claude"));
    }
}
