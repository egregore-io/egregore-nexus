//! A hermetic **fake ACP agent** harness — a real subprocess that speaks the genuine
//! Agent Client Protocol wire format over stdio, built on the same `agent-client-protocol`
//! SDK the production adapters use. The integration tests in `tests/` spawn this binary in
//! place of a real `claude`/`codex` so the full `open → inject → stream` path is exercised
//! end to end **without a model and without network**.
//!
//! Protocol behaviour (deliberately tiny but spec-correct, and faithful to the real
//! codex-acp turn lifecycle):
//! - `initialize` — replies `InitializeResponse` advertising `load_session` so the resume path
//!   can be tested.
//! - `session/new` — replies a fixed `NewSessionResponse { session_id: "fake-session-1" }`.
//! - `session/load` — replies an empty `LoadSessionResponse` (resume handshake).
//! - `session/prompt` — reproduces the real agent turn lifecycle: it streams **several**
//!   `session/update` `AgentMessageChunk`s (partial text, one notification at a time, yielding
//!   between them so each is a distinct dispatch-loop iteration exactly like a live multi-chunk
//!   turn), interleaves an `AgentThoughtChunk` + a non-text `Plan` update (which the client must
//!   ignore, never mistake for content), and ONLY THEN replies
//!   `PromptResponse { stop_reason: EndTurn }`. The `PromptResponse`'s `StopReason` is the
//!   canonical ACP turn-end signal (the same one real codex-acp emits at `response.completed`);
//!   a client that does not key off it — e.g. one that drains its chunk buffer before the prompt
//!   request resolves — will either hang or surface an empty/partial reply. The reply text is
//!   selected by env var so the same harness exercises the inbound-relay path AND the OUTBOUND
//!   parse+route path:
//!     - default                       → `"echo: " + <prompt body>` (the original behaviour: lets a
//!       test assert the prompt was delivered *and* updates were relayed),
//!     - `FAKE_ACP_REPLY=envelope`     → an outbound envelope `"<nexus to=\"$FAKE_ACP_REPLY_TO\">"
//!       + $FAKE_ACP_REPLY_BODY + "</nexus>"` (default target `boss`, default body `pong`) — the
//!       daemon must parse this and `BusPort::send` it as a DM from the agent,
//!     - `FAKE_ACP_REPLY=bare`         → a bare `$FAKE_ACP_REPLY_BODY` (default `pong`) with NO
//!       envelope — the daemon must default-route it as a DM back to the turn's sender.
//!     - `FAKE_ACP_REPLY=coalesced`    → one `AgentMessageChunk` containing the entire reply body,
//!       matching real ACP bridges that coalesce a completed response.
//!     - `FAKE_ACP_REPLY=passthrough`  → the full renderable `session/update` stream, in order
//!       (`AvailableCommandsUpdate → AgentThoughtChunk → ToolCall → ToolCallUpdate(completed) →
//!       AgentMessageChunk → turn-end`), for the ACP pass-through e2e: the daemon must relay these
//!       as ordered tagged `agent.update` events (`Commands, Thinking, ToolCall, ToolCall, Text`).
//!
//!   Normal modes split the reply across **multiple** `AgentMessageChunk`s; `coalesced` deliberately
//!   emits one. Both are followed by the turn-end `PromptResponse`, covering provider framing on
//!   either side of Nexus's bounded text-delta normalization.
//!
//! Fault injection (drive the adapter's failure/liveness paths):
//! - `FAKE_ACP_FAIL_INIT=1` — make `initialize` never respond (the client's handshake then times
//!   out / sees the pipe close), which drives the adapter's init-failure path.
//! - `FAKE_ACP_FAIL_SESSION_NEW=1` — make `session/new` never respond after initialization.
//! - `FAKE_ACP_ADVERTISE_COMMANDS=1` — advertise `compact`/`clear` via `available_commands_update`
//!   right after `session/new`, as real harnesses do.
//! - `FAKE_ACP_FAIL_SESSION_LOAD=1` — make `session/load` never respond after initialization.
//! - `FAKE_ACP_NO_TURN_END=1` — on `session/prompt`, stream the full turn's chunks as usual but
//!   then **never respond** to the prompt request (no `PromptResponse`/turn-end). This reproduces
//!   the live `codex-acp` failure mode where the model turn completes on the wire (chunks flow,
//!   the bridge goes idle) yet the turn-end signal never reaches the client. The engine must treat
//!   this as a bounded wait that errors out, NOT an unbounded hang that wedges the per-agent loop.
//! - `FAKE_ACP_NO_TURN_END_ONCE=<path>` — only the **first** turn omits the turn-end signal; every
//!   turn after it completes normally. Keyed off the marker file at `<path>` (created on the first
//!   prompt) so it is per-child and stable across this process's turns. Drives the **recovery**
//!   path: after the engine bounds + errors the wedged first turn and the per-agent loop re-parks,
//!   a subsequent turn must complete and route — proving the loop was not permanently wedged.
//! - `FAKE_ACP_PROMPT_ERROR_DATA=<json>` — return a structured ACP error from `session/prompt`
//!   before streaming. Adapter tests use this to prove provider-limit classification happens before
//!   `session/prompt failed: ...` stringification.
//! - `FAKE_ACP_PROMPT_ERROR_MESSAGE=<text>` — return an internal ACP error whose message is the
//!   exact supplied text. This models bridges that encode their diagnostic in `error.message`.
//! - `FAKE_ACP_PROMPT_ERROR_THEN_REPLY_MS=<milliseconds>` — when paired with
//!   `FAKE_ACP_PROMPT_ERROR_DATA`, return the scripted prompt error first, then emit the configured
//!   reply chunks after the delay. This reproduces a bridge handoff that appends the replacement
//!   prompt but answers the old request with a diagnostic before the replacement model turn emits.
//! - `FAKE_ACP_HERMES_QUEUE_PROMOTE_MS=<milliseconds>` — reproduce Hermes 0.17's busy-session
//!   behavior: answer the incoming prompt immediately with `EndTurn` plus a "Queued for the next
//!   turn" agent update, then later emit the exact prompt as a `UserMessageChunk` followed by a
//!   model reply. The immediate response is only an in-process queue acknowledgement and must not
//!   settle observed Nexus delivery before the promoted prompt reaches model context.
//! - `FAKE_ACP_HERMES_QUEUE_UNRELATED_TEXT=1` — precede that private queue ACK with renderable
//!   output from an unrelated turn; this cannot prove completion of the queued prompt.
//! - `FAKE_ACP_USAGE=<input>,<output>` — attach end-turn token usage to the prompt response. This
//!   proves a silent harness turn can still carry provider-side evidence that input was consumed.
//! - `FAKE_ACP_SPAWN_CHILD=1` — spawn a long-lived child in the same process group. Engine kill
//!   tests use this to prove shutdown reaches the whole ACP process tree, not just this wrapper.
//! - `FAKE_ACP_CHILD_IGNORE_TERM=1` — make that child ignore `SIGTERM`. This exercises the
//!   process-group escalation path after the wrapper itself has already exited.
//! - `FAKE_ACP_RAW_NEW` / `FAKE_ACP_RAW_LOAD` — exact JSON success bodies for metadata tests,
//!   bypassing tolerant typed serialization. `FAKE_ACP_MODEL_RESPONSE_GATE` parks their replies;
//!   `FAKE_ACP_MODEL_RESPONSE_WITNESS` emits a typed notification after the raw response.
//! - `FAKE_ACP_RAW_MODEL_UPDATES` — JSON array of exact session/update parameters emitted before
//!   the existing prompt response. Does not change the existing prompt/steer output contract.
//! - `FAKE_ACP_SESSION_PROTOCOL=1` — opt into the independent, lossless ACP v1 peer in
//!   `session_protocol`; none of the SDK fixture behavior above changes by default.

#[path = "fake_acp_agent/session_protocol.rs"]
mod session_protocol;

use agent_client_protocol::schema::v1::{
    AgentCapabilities, AvailableCommand, AvailableCommandsUpdate, ContentBlock, ContentChunk,
    InitializeRequest, InitializeResponse, LoadSessionRequest, LoadSessionResponse,
    NewSessionRequest, NewSessionResponse, PermissionOption, Plan, PromptRequest, PromptResponse,
    RequestPermissionRequest, ResumeSessionRequest, ResumeSessionResponse, SessionId,
    SessionNotification, SessionResumeCapabilities, SessionUpdate, StopReason, TextContent,
    ToolCall, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, Usage,
};
use agent_client_protocol::{
    Agent, Client, ConnectionTo, Dispatch, Handled, Result, UntypedMessage,
};

const FAKE_SESSION_ID: &str = "fake-session-1";

fn trigger_once(var: &str) -> bool {
    std::env::var(var).ok().is_some_and(|path| {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .is_ok()
    })
}

fn end_turn_response() -> PromptResponse {
    let reason = if std::env::var("FAKE_ACP_CANCELLED_RESPONSE").is_ok()
        || trigger_once("FAKE_ACP_CANCELLED_ONCE")
    {
        StopReason::Cancelled
    } else {
        StopReason::EndTurn
    };
    let response = PromptResponse::new(reason);
    let Ok(raw) = std::env::var("FAKE_ACP_USAGE") else {
        return response;
    };
    let mut fields = raw.split(',');
    let input = fields
        .next()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let output = fields
        .next()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    response.usage(Usage::new(input + output, input, output))
}

/// Hermetic entered/release gate; only disposable test children receive these paths.
async fn fixture_gate(variable: &str) {
    if let Ok(path) = std::env::var(variable) {
        std::fs::write(format!("{path}.entered"), b"entered").unwrap();
        while !std::path::Path::new(&format!("{path}.release")).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

/// Pull the concatenated text out of a prompt's content blocks.
fn prompt_text(req: &PromptRequest) -> String {
    req.prompt
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text(t) => Some(t.text.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("")
}

/// Build one `AgentMessageChunk` carrying `text` for `session_id` (the agent's streamed reply).
fn message_chunk(session_id: SessionId, text: &str) -> SessionNotification {
    SessionNotification::new(
        session_id,
        SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(
            text,
        )))),
    )
}

/// Build one `AgentThoughtChunk` (internal reasoning) — a non-reply `session/update` the client
/// must NOT splice into the relayed answer. Real agents interleave these during a turn.
fn thought_chunk(session_id: SessionId, text: &str) -> SessionNotification {
    SessionNotification::new(
        session_id,
        SessionUpdate::AgentThoughtChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(
            text,
        )))),
    )
}

/// Build a `Plan` `session/update` — another non-text variant the client must ignore. Its presence
/// mid-turn proves the turn-end detector keys off `StopReason`, not "any update arrived".
fn plan_update(session_id: SessionId) -> SessionNotification {
    SessionNotification::new(session_id, SessionUpdate::Plan(Plan::new(vec![])))
}

/// Build an `AvailableCommandsUpdate` advertising the harness's own slash commands — the discover
/// side of the pass-through. The daemon relays it as `agent.update` kind `commands`.
fn available_commands_update(session_id: SessionId) -> SessionNotification {
    SessionNotification::new(
        session_id,
        SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(vec![
            AvailableCommand::new("compact", "Compact the conversation context"),
            AvailableCommand::new("clear", "Clear the conversation"),
        ])),
    )
}

/// Build the user-message echo Hermes emits when a prompt previously held in its private busy
/// queue is promoted into the next actual model turn.
fn user_message_chunk(session_id: SessionId, text: &str) -> SessionNotification {
    SessionNotification::new(
        session_id,
        SessionUpdate::UserMessageChunk(ContentChunk::new(ContentBlock::Text(TextContent::new(
            text,
        )))),
    )
}

/// Build a `ToolCall` `session/update` (a tool call starting) — relayed as `agent.update` kind
/// `tool_call`. Keyed by `tool_call_id` so the client can merge the later `ToolCallUpdate`.
fn tool_call_update(session_id: SessionId) -> SessionNotification {
    SessionNotification::new(
        session_id,
        SessionUpdate::ToolCall(
            ToolCall::new("tc_fake_1", "Read README.md").status(ToolCallStatus::InProgress),
        ),
    )
}

/// Build a `ToolCallUpdate` `session/update` (the same tool call, now completed) — relayed as a
/// second `agent.update` kind `tool_call` with the same id, which the UI merges in place.
fn tool_call_completed_update(session_id: SessionId) -> SessionNotification {
    SessionNotification::new(
        session_id,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "tc_fake_1",
            ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
        )),
    )
}

/// The scripted reply chunks for one turn, selected by the `FAKE_ACP_REPLY` env var (see the module
/// docs). Returned as a `Vec` of chunks so the harness streams the answer incrementally across
/// several `AgentMessageChunk`s — never as one clean blob.
fn scripted_reply(prompt_body: &str) -> Vec<String> {
    let body = std::env::var("FAKE_ACP_REPLY_BODY").unwrap_or_else(|_| "pong".to_string());
    match std::env::var("FAKE_ACP_REPLY").as_deref() {
        Ok("envelope") => {
            // An OUTBOUND `<nexus to="…">` envelope the daemon must parse + route as a DM.
            let to = std::env::var("FAKE_ACP_REPLY_TO").unwrap_or_else(|_| "boss".to_string());
            // Split across two chunks to prove the daemon reassembles the stream before parsing.
            vec![format!("<nexus to=\"{to}\">"), format!("{body}</nexus>")]
        }
        Ok("bare") => {
            // A bare reply (no envelope) → the daemon must default-route it to the turn's sender.
            // Still split into multiple chunks so the bare-reply path also reassembles a stream.
            split_into_chunks(&body)
        }
        Ok("coalesced") => vec![body],
        // Default: echo the prompt back (original behaviour; inbound-relay assertion).
        _ => vec!["echo: ".to_string(), prompt_body.to_string()],
    }
}

/// Split `text` into at most three non-empty chunks so a single-token reply still streams across
/// multiple `AgentMessageChunk`s. A real turn rarely arrives as one chunk; modelling that keeps the
/// client's stream-reassembly + turn-end detection honest.
fn split_into_chunks(text: &str) -> Vec<String> {
    if text.is_empty() {
        return vec![String::new()];
    }
    let chars: Vec<char> = text.chars().collect();
    let parts = chars.len().min(3).max(1);
    let per = chars.len().div_ceil(parts);
    chars
        .chunks(per)
        .map(|c| c.iter().collect::<String>())
        .collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    if std::env::var("FAKE_ACP_SESSION_PROTOCOL").as_deref() == Ok("1") {
        return session_protocol::run()
            .await
            .map_err(|_| agent_client_protocol::util::internal_error("raw ACP fixture failed"));
    }
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
    let _spawned_child = if std::env::var("FAKE_ACP_SPAWN_CHILD").is_ok() {
        let mut command = if std::env::var("FAKE_ACP_CHILD_IGNORE_TERM").is_ok() {
            let mut command = std::process::Command::new("sh");
            command.args(["-c", "trap '' TERM; exec sleep 60"]);
            command
        } else {
            let mut command = std::process::Command::new("sleep");
            command.arg("60");
            command
        };
        command
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .ok()
    } else {
        None
    };

    // Byte transport over our own stdin/stdout — the parent adapter is the ACP client.
    let transport = agent_client_protocol::ByteStreams::new(
        tokio::io::stdout().compat_write(),
        tokio::io::stdin().compat(),
    );
    let busy_turn_active = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let busy_prompt_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pending_tool_turn_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    Agent
        .builder()
        .name("fake-acp-agent")
        .on_receive_dispatch(
            async move |dispatch: Dispatch, cx: ConnectionTo<Client>| {
                if let Dispatch::Notification(ref notification) = dispatch {
                    if notification.method == "session/cancel" {
                        if let Ok(path) = std::env::var("FAKE_ACP_CANCEL_JOURNAL") {
                            use std::io::Write;
                            let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path)
                                .map_err(agent_client_protocol::util::internal_error)?;
                            writeln!(file, "session/cancel").map_err(agent_client_protocol::util::internal_error)?;
                        }
                    }
                }
                if let Dispatch::Request(request, responder) = dispatch {
                    if request.method == "session/prompt" {
                        if let Ok(path) = std::env::var("FAKE_ACP_PROMPT_JOURNAL") {
                            use std::io::Write;
                            let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path)
                                .map_err(agent_client_protocol::util::internal_error)?;
                            writeln!(file, "prompt").map_err(agent_client_protocol::util::internal_error)?;
                        }
                    }
                    // Opt-in bridge fixture: method names only, never request/config bodies.
                    let startup_config_fixture = std::env::var("FAKE_ACP_BRIDGE_STARTUP_CONFIG").as_deref() == Ok("1");
                    if startup_config_fixture {
                        if let Ok(path) = std::env::var("FAKE_ACP_METHOD_JOURNAL") {
                            use std::io::Write;
                            let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path)
                                .map_err(agent_client_protocol::util::internal_error)?;
                            writeln!(file, "{}", request.method).map_err(agent_client_protocol::util::internal_error)?;
                        }
                    }
                    if request.method == "_session/steering" {
                        if let Ok(path) = std::env::var("FAKE_ACP_STEER_LOG") {
                            use std::io::Write;
                            let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path)
                                .map_err(agent_client_protocol::util::internal_error)?;
                            writeln!(file, "{}", request.params).map_err(agent_client_protocol::util::internal_error)?;
                        }
                        let mode = std::env::var("FAKE_ACP_STEER_MODE").unwrap_or_else(|_| "unsupported".into());
                        match mode.as_str() {
                            "injected" => {
                                let _ = responder.respond(serde_json::json!({"outcome": "injected"}));
                                return Ok(Handled::Yes);
                            }
                            "prompt_required" => {
                                let _ = responder.respond(serde_json::json!({"outcome": "promptRequired", "reason": "noRunningTurn"}));
                                return Ok(Handled::Yes);
                            }
                            "auto" => {
                                if busy_turn_active.load(std::sync::atomic::Ordering::SeqCst) {
                                    let _ = responder.respond(serde_json::json!({"outcome": "injected"}));
                                } else {
                                    let _ = responder.respond(serde_json::json!({"outcome": "promptRequired", "reason": "noRunningTurn"}));
                                }
                                return Ok(Handled::Yes);
                            }
                            "malformed" => {
                                let _ = responder.respond(serde_json::json!({"unexpected": true}));
                                return Ok(Handled::Yes);
                            }
                            "hang" => {
                                tokio::spawn(async move {
                                    let _keep = responder;
                                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                                });
                                return Ok(Handled::Yes);
                            }
                            _ => {
                                return Err(agent_client_protocol::Error::new(
                                    -32601,
                                    "method not found: _session/steering",
                                ));
                            }
                        }
                    }
                    if request.method == "session/prompt"
                        && std::env::var("FAKE_ACP_BUSY_PROMPT").is_ok()
                    {
                        // A provider permitting concurrent configuration/steering must keep reading its
                        // input while the prompt is unresolved, unlike the serial legacy fixture.
                        let prompt_seq =
                            busy_prompt_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        let hang_nth: Option<usize> = std::env::var("FAKE_ACP_BUSY_HANG_NTH_PROMPT")
                            .ok()
                            .and_then(|v| v.parse().ok());
                        if hang_nth == Some(prompt_seq) {
                            tokio::spawn(async move {
                                let _keep = responder;
                                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                            });
                            return Ok(Handled::Yes);
                        }
                        let active_flag = busy_turn_active.clone();
                        let cx_clone = cx.clone();
                        tokio::spawn(async move {
                            active_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                            let ticks: usize = std::env::var("FAKE_ACP_BUSY_STREAM_TICKS")
                                .ok()
                                .and_then(|v| v.parse().ok())
                                .unwrap_or(0);
                            let interval_ms: u64 = std::env::var("FAKE_ACP_BUSY_STREAM_INTERVAL_MS")
                                .ok()
                                .and_then(|v| v.parse().ok())
                                .unwrap_or(50);
                            if ticks > 0 {
                                for idx in 0..ticks {
                                    let _ = cx_clone.send_notification(message_chunk(
                                        SessionId::new(FAKE_SESSION_ID),
                                        &format!("tick-{idx} "),
                                    ));
                                    tokio::time::sleep(std::time::Duration::from_millis(interval_ms)).await;
                                }
                            } else if std::env::var("FAKE_ACP_BUSY_EMIT_FIRST_EVENT").is_ok() {
                                let _ = cx_clone.send_notification(message_chunk(
                                    SessionId::new(FAKE_SESSION_ID),
                                    "working...",
                                ));
                            }
                            fixture_gate("FAKE_ACP_PROMPT_GATE").await;
                            active_flag.store(false, std::sync::atomic::Ordering::SeqCst);
                            let _ = responder.respond(serde_json::json!({"stopReason":"end_turn"}));
                        });
                        return Ok(Handled::Yes);
                    }
                    let variable = match request.method.as_str() {
                        "initialize" => Some("FAKE_ACP_RAW_INITIALIZE"),
                        "session/set_config_option" => Some("FAKE_ACP_RAW_CONFIG_REPLY"),
                        "session/set_mode" => Some("FAKE_ACP_RAW_MODE_REPLY"),
                        "session/new" => Some("FAKE_ACP_RAW_NEW"),
                        "session/load" => Some("FAKE_ACP_RAW_LOAD"),
                        "session/resume" => Some("FAKE_ACP_RAW_RESUME"),
                        "session/prompt" => Some("FAKE_ACP_RAW_PROMPT"),
                        _ => None,
                    };
                    let raw = variable.and_then(|key| std::env::var(key).ok()).or_else(|| {
                        if !startup_config_fixture || !matches!(request.method.as_str(), "session/new" | "session/load")
                            || std::env::var("FAKE_ACP_FAIL_LOAD").is_ok() { return None; }
                        let config: serde_json::Value = std::env::var("CODEX_CONFIG").ok()
                            .and_then(|raw| serde_json::from_str(&raw).ok()).unwrap_or_default();
                        let model = config["model"].as_str().unwrap_or("startup-astra");
                        let effort = config["model_reasoning_effort"].as_str().unwrap_or("medium");
                        Some(serde_json::json!({
                            "sessionId": FAKE_SESSION_ID,
                            "_meta": {"fixtureProcessConfigPreserved": config["approval_policy"] == "on-request" && config["fixture_preserved"] == true},
                            "models": {"currentModelId": format!("{model}[{effort}]"), "availableModels": [
                                {"modelId":"startup-astra[high]","name":"Startup Astra"},
                                {"modelId":"restored-sol[high]","name":"Restored Sol"}
                            ]},
                            "configOptions": [{"id":"model","name":"Model","category":"model","type":"select",
                                "currentValue":model,"options":[
                                    {"value":"startup-astra","name":"Startup Astra"},
                                    {"value":"restored-sol","name":"Restored Sol"}
                                ]}]
                        }).to_string())
                    });
                    if let Some(raw) = raw {
                        if request.method.starts_with("session/set_") {
                            fixture_gate("FAKE_ACP_SETTER_GATE").await;
                            if let Ok(message) = std::env::var("FAKE_ACP_SETTER_ERROR") {
                                let data = std::env::var("FAKE_ACP_SETTER_ERROR_DATA")
                                    .ok()
                                    .and_then(|value| serde_json::from_str(&value).ok());
                                return Err(
                                    agent_client_protocol::Error::new(-32042, message).data(data)
                                );
                            }
                            if let Ok(raw) = std::env::var("FAKE_ACP_SETTER_UPDATES") {
                                let updates: Vec<serde_json::Value> = serde_json::from_str(&raw)
                                    .map_err(agent_client_protocol::util::internal_error)?;
                                for update in updates {
                                    cx.send_notification(UntypedMessage::new(
                                        "session/update",
                                        update,
                                    )?)?;
                                }
                            }
                        }
                        // Raw native fixture bodies must not pass through the SDK's tolerant
                        // typed serializer before the client receives them.
                        let payload = serde_json::from_str(&raw)
                            .map_err(agent_client_protocol::util::internal_error)?;
                        if request.method == "session/prompt" {
                            fixture_gate("FAKE_ACP_PROMPT_RESPONSE_GATE").await;
                            if let Ok(raw) = std::env::var("FAKE_ACP_RAW_MODEL_UPDATES") {
                                let updates: Vec<serde_json::Value> = serde_json::from_str(&raw)
                                    .map_err(agent_client_protocol::util::internal_error)?;
                                for update in updates {
                                    cx.send_notification(UntypedMessage::new(
                                        "session/update",
                                        update,
                                    )?)?;
                                }
                            }
                        } else {
                            fixture_gate("FAKE_ACP_MODEL_RESPONSE_GATE").await;
                        }
                        responder.respond(payload)?;
                        if matches!(
                            request.method.as_str(),
                            "session/new" | "session/load" | "session/resume"
                        ) {
                            if let Ok(raw) = std::env::var("FAKE_ACP_OPEN_UPDATES") {
                                let updates: Vec<serde_json::Value> = serde_json::from_str(&raw)
                                    .map_err(agent_client_protocol::util::internal_error)?;
                                for update in updates {
                                    cx.send_notification(UntypedMessage::new(
                                        "session/update",
                                        update,
                                    )?)?;
                                }
                            }
                        }
                        if let Ok(witness) = std::env::var("FAKE_ACP_MODEL_RESPONSE_WITNESS") {
                            // Serialized after the raw reply: consuming this ordinary typed
                            // notification witnesses that the earlier raw dispatch was processed.
                            cx.send_notification(message_chunk(
                                SessionId::new("fixture-witness"),
                                &witness,
                            ))?;
                        }
                        return Ok(Handled::Yes);
                    }
                    return Ok(Handled::No {
                        message: Dispatch::Request(request, responder),
                        retry: false,
                    });
                }
                Ok(Handled::No {
                    message: dispatch,
                    retry: false,
                })
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
        .on_receive_request(
            async move |initialize: InitializeRequest, responder, _cx| {
                if std::env::var("FAKE_ACP_FAIL_INIT").is_ok() {
                    // Never respond: leave initialize unanswered so the client times out.
                    return Ok(());
                }
                let mut caps = AgentCapabilities::new();
                caps.load_session = true; // advertise load_session support for the load-resume test
                if std::env::var("FAKE_ACP_ADVERTISE_RESUME").is_ok() {
                    caps.session_capabilities.resume = Some(SessionResumeCapabilities::new());
                }
                responder.respond(
                    InitializeResponse::new(initialize.protocol_version).agent_capabilities(caps),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |_req: NewSessionRequest, responder, cx: ConnectionTo<Client>| {
                if std::env::var("FAKE_ACP_FAIL_SESSION_NEW").is_ok() {
                    return Ok(());
                }
                let result = responder.respond(NewSessionResponse::new(FAKE_SESSION_ID));
                // Real harnesses (agy, claude-agent-acp, OpenCode) advertise their slash commands
                // right after `session/new`, before any prompt.
                if std::env::var("FAKE_ACP_ADVERTISE_COMMANDS").as_deref() == Ok("1") {
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        let _ = cx.send_notification(available_commands_update(SessionId::new(FAKE_SESSION_ID)));
                    });
                }
                result
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: LoadSessionRequest, responder, cx: ConnectionTo<Client>| {
                if std::env::var("FAKE_ACP_FAIL_SESSION_LOAD").is_ok() {
                    return Ok(());
                }
                // Fault injection: a harness whose stored resume key is stale (the live boot
                // reality after a daemon/process restart — the ACP session is gone) answers
                // `session/load` with an error ("Resource not found"). The engine must fall back to
                // a fresh `session/new` ON THE SAME, still-live connection. `session/new` keeps
                // working, so the fallback yields a usable session.
                if std::env::var("FAKE_ACP_FAIL_LOAD").is_ok() {
                    let _ = responder; // error is returned, not responded
                    return Err(agent_client_protocol::util::internal_error(
                        "Resource not found",
                    ));
                }
                let replay = std::env::var("FAKE_ACP_LOAD_REPLAY_BODY")
                    .ok()
                    .filter(|body| !body.is_empty());
                let replay_delay_ms = std::env::var("FAKE_ACP_LOAD_REPLAY_DELAY_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(25);
                if let Some(delay_ms) = std::env::var("FAKE_ACP_LOAD_DELAY_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                {
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
                let session_id = req.session_id.clone();
                let result = responder.respond(LoadSessionResponse::new());
                if let Some(body) = replay {
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(replay_delay_ms)).await;
                        let _ = cx.send_notification(message_chunk(session_id, &body));
                    });
                }
                result
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |_req: ResumeSessionRequest, responder, _cx: ConnectionTo<Client>| {
                if std::env::var("FAKE_ACP_FAIL_SESSION_RESUME").is_ok() {
                    return Ok(());
                }
                if std::env::var("FAKE_ACP_FAIL_RESUME").is_ok() {
                    let _ = responder;
                    return Err(agent_client_protocol::util::internal_error(
                        "Resource not found",
                    ));
                }
                responder.respond(ResumeSessionResponse::new())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |req: PromptRequest, responder, cx: ConnectionTo<Client>| {
                let session_id = req.session_id.clone();
                let body = prompt_text(&req);
                fixture_gate("FAKE_ACP_PROMPT_GATE").await;
                if let Ok(raw) = std::env::var("FAKE_ACP_RAW_MODEL_UPDATES") {
                    let updates: Vec<serde_json::Value> = serde_json::from_str(&raw)
                        .map_err(agent_client_protocol::util::internal_error)?;
                    for update in updates {
                        cx.send_notification(UntypedMessage::new("session/update", update)?)?;
                    }
                }
                if std::env::var("FAKE_ACP_ECHO_USER").is_ok() {
                    let _ = cx.send_notification(user_message_chunk(session_id.clone(), &body));
                }
                if let Some(delay_ms) = std::env::var("FAKE_ACP_PROMPT_DELAY_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                {
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
                let error_gate = std::env::var("FAKE_ACP_PROMPT_ERROR_ONCE").is_err()
                    || trigger_once("FAKE_ACP_PROMPT_ERROR_ONCE");
                let prompt_error = if error_gate {
                    std::env::var("FAKE_ACP_PROMPT_ERROR_MESSAGE")
                        .ok()
                        .map(|message| agent_client_protocol::Error::new(-32603, message))
                        .or_else(|| {
                            std::env::var("FAKE_ACP_PROMPT_ERROR_DATA").ok().map(|raw| {
                                let data = serde_json::from_str::<serde_json::Value>(&raw)
                                    .unwrap_or_else(|_| serde_json::Value::String(raw));
                                agent_client_protocol::Error::internal_error().data(data)
                            })
                        })
                } else {
                    None
                };
                if let Some(error) = prompt_error {
                    fixture_gate("FAKE_ACP_PROMPT_ERROR_GATE").await;
                    let result = responder.respond_with_error(error);
                    if let Some(delay_ms) = std::env::var("FAKE_ACP_PROMPT_ERROR_THEN_REPLY_MS")
                        .ok()
                        .and_then(|raw| raw.parse::<u64>().ok())
                    {
                        let reply_chunks: Vec<String> = scripted_reply(&body)
                            .into_iter()
                            .filter(|chunk| !chunk.is_empty())
                            .collect();
                        tokio::spawn(async move {
                            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                            for chunk in reply_chunks {
                                let _ =
                                    cx.send_notification(message_chunk(session_id.clone(), &chunk));
                                tokio::task::yield_now().await;
                            }
                        });
                    }
                    return result;
                }

                if std::env::var("FAKE_ACP_PROMPT_ERROR").as_deref()
                    == Ok("opencode_provider_limit")
                {
                    return Err(agent_client_protocol::Error::internal_error().data(
                        serde_json::json!({
                            "providerError": {
                                "harness": "opencode",
                                "reason": "rate_limit",
                                "retryAfterMs": 1200,
                                "provider": "openrouter",
                                "model": "free-model"
                            }
                        }),
                    ));
                }

                if let Some(exit_after_ms) = std::env::var("FAKE_ACP_HERMES_QUEUE_EXIT_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                {
                    let _ = cx.send_notification(message_chunk(
                        session_id.clone(),
                        "Queued for the next turn. (1 queued)",
                    ));
                    let result = responder.respond(end_turn_response());
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(exit_after_ms)).await;
                        std::process::exit(1);
                    });
                    return result;
                }

                if let Some(exit_after_ms) = std::env::var("FAKE_ACP_PENDING_TOOL_EXIT_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                {
                    let _ = cx.send_notification(tool_call_update(session_id.clone()));
                    tokio::spawn(async move {
                        let _keep_responder = responder;
                        tokio::time::sleep(std::time::Duration::from_millis(exit_after_ms)).await;
                        std::process::exit(1);
                    });
                    return Ok(());
                }

                if std::env::var("FAKE_ACP_PENDING_TOOL_FIRST_THEN_SILENT").as_deref() == Ok("1") {
                    let turn_num = pending_tool_turn_count
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if turn_num == 0 {
                        let _ = cx.send_notification(tool_call_update(session_id.clone()));
                    } else if turn_num == 1
                        && std::env::var("FAKE_ACP_SEND_LATE_UPDATE_ON_SILENT").as_deref()
                            == Ok("1")
                    {
                        // Repeatedly emit late InProgress ToolCallUpdate for Turn 0's tool ID
                        // (`tc_fake_1`) every 50 ms for 1 s during silent Turn 1 to verify turn
                        // isolation excludes stale updates from progress, quiescence, and output.
                        let sid = session_id.clone();
                        let cx_bg = cx.clone();
                        tokio::spawn(async move {
                            for _ in 0..20 {
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                                let _ = cx_bg.send_notification(SessionNotification::new(
                                    sid.clone(),
                                    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                                        "tc_fake_1",
                                        ToolCallUpdateFields::new()
                                            .status(ToolCallStatus::InProgress),
                                    )),
                                ));
                            }
                        });
                    } else if turn_num == 2
                        && std::env::var("FAKE_ACP_SEND_LATE_UPDATE_ON_SILENT").as_deref()
                            == Ok("1")
                    {
                        // Turn 2 opens a genuinely new tool call ID, stays silent past timeout,
                        // then completes and replies.
                        let _ = cx.send_notification(SessionNotification::new(
                            session_id.clone(),
                            SessionUpdate::ToolCall(
                                ToolCall::new("tc_fake_new_b", "Build package")
                                    .status(ToolCallStatus::InProgress),
                            ),
                        ));
                        let sid = session_id.clone();
                        let cx_bg = cx.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(std::time::Duration::from_millis(320)).await;
                            let _ = cx_bg.send_notification(SessionNotification::new(
                                sid.clone(),
                                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                                    "tc_fake_new_b",
                                    ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                                )),
                            ));
                            let _ = cx_bg
                                .send_notification(message_chunk(sid, "completed new tool"));
                            let _ = responder.respond(end_turn_response());
                        });
                        return Ok(());
                    }
                    // Park the responder without ever sending a terminal tool update or response.
                    tokio::spawn(async move {
                        let _keep_responder = responder;
                        std::future::pending::<()>().await;
                    });
                    return Ok(());
                }

                if let Some(hold_ms) = std::env::var("FAKE_ACP_IMMEDIATE_PENDING_TOOL_HOLD_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                {
                    // Emit InProgress ToolCall immediately upon prompt receipt (zero delay) to
                    // verify observed submission armed tool tracking before prompt write commit.
                    let _ = cx.send_notification(SessionNotification::new(
                        session_id.clone(),
                        SessionUpdate::ToolCall(
                            ToolCall::new("tc_immediate_obs", "Long tool")
                                .status(ToolCallStatus::InProgress),
                        ),
                    ));
                    let sid = session_id.clone();
                    let cx_bg = cx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(hold_ms)).await;
                        let _ = cx_bg.send_notification(SessionNotification::new(
                            sid.clone(),
                            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                                "tc_immediate_obs",
                                ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                            )),
                        ));
                        let _ = cx_bg
                            .send_notification(message_chunk(sid, "immediate tool finished"));
                        let _ = responder.respond(end_turn_response());
                    });
                    return Ok(());
                }

                if let Some(promote_after_ms) = std::env::var("FAKE_ACP_HERMES_QUEUE_PROMOTE_MS")
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                {
                    // Hermes 0.17 returns this response while the prompt exists only in its own
                    // process-local queue. If the daemon restarts now, that queue disappears. The
                    // later UserMessageChunk is the first causal signal that Hermes promoted the
                    // exact prompt into a new model turn.
                    if std::env::var_os("FAKE_ACP_HERMES_QUEUE_UNRELATED_TEXT").is_some() {
                        let _ = cx.send_notification(message_chunk(
                            session_id.clone(),
                            "unrelated previous turn output",
                        ));
                    }
                    let _ = cx.send_notification(message_chunk(
                        session_id.clone(),
                        "Queued for the next turn. (1 queued)",
                    ));
                    let result = responder.respond(end_turn_response());
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(promote_after_ms))
                            .await;
                        let _ = cx.send_notification(user_message_chunk(session_id.clone(), &body));
                        tokio::task::yield_now().await;
                        let _ = cx
                            .send_notification(message_chunk(session_id, "promoted Hermes reply"));
                    });
                    return result;
                }

                // Pass-through e2e mode: stream the FULL renderable
                // session/update stream, in order, exactly as a real harness would over a turn —
                //   AvailableCommandsUpdate → AgentThoughtChunk → ToolCall → ToolCallUpdate(completed)
                //   → AgentMessageChunk → turn-end.
                // The daemon must relay these as ordered `agent.update` events
                // (Commands, Thinking, ToolCall, ToolCall(updated), Text). Yield between each so they
                // land as distinct dispatch-loop iterations like a live multi-event turn.
                if std::env::var("FAKE_ACP_REPLY").as_deref() == Ok("passthrough") {
                    let _ = cx.send_notification(available_commands_update(session_id.clone()));
                    tokio::task::yield_now().await;
                    let _ = cx.send_notification(thought_chunk(
                        session_id.clone(),
                        "considering the request",
                    ));
                    tokio::task::yield_now().await;
                    let _ = cx.send_notification(tool_call_update(session_id.clone()));
                    tokio::task::yield_now().await;
                    let _ = cx.send_notification(tool_call_completed_update(session_id.clone()));
                    tokio::task::yield_now().await;
                    let _ = cx.send_notification(message_chunk(session_id.clone(), "all done"));
                    tokio::task::yield_now().await;
                    return responder.respond(end_turn_response());
                }

                // Reproduce a real, multi-chunk model turn:
                //  1. interleave a non-reply thought + plan update (must be ignored by the client),
                //  2. stream the (env-selected) answer across SEVERAL AgentMessageChunks, yielding
                //     between each so they land as distinct dispatch-loop iterations,
                //  3. ONLY THEN respond with the PromptResponse — whose StopReason is the canonical
                //     ACP turn-end. A client that drains its buffer before this response resolves
                //     (instead of keying off the StopReason) will hang or relay a partial/empty reply.
                //
                // An EMPTY reply body must produce a turn that streams **nothing renderable at all**
                // — no chunks, and (under the full-stream pass-through, where thinking/plan ARE
                // renderable stream events) no decorative thought/plan either — so the no-content
                // liveness path stays exercisable: a turn with zero stream activity that never ends
                // must hit the hard ceiling, not be mistaken for a quiescent (content-then-idle)
                // turn. So the thought + plan are sent only when there is actual reply content.
                let reply_chunks: Vec<String> = scripted_reply(&body)
                    .into_iter()
                    .filter(|c| !c.is_empty())
                    .collect();
                let has_content = !reply_chunks.is_empty();

                if has_content {
                    let _ = cx.send_notification(thought_chunk(session_id.clone(), "(thinking…)"));
                    tokio::task::yield_now().await;
                }

                for chunk in &reply_chunks {
                    let _ = cx.send_notification(message_chunk(session_id.clone(), chunk));
                    // Yield so the client's dispatch loop processes each chunk separately, exactly
                    // as it would for a real turn streamed over the wire.
                    tokio::task::yield_now().await;
                }

                if has_content {
                    let _ = cx.send_notification(plan_update(session_id.clone()));
                    tokio::task::yield_now().await;
                }

                // Fault injection: a harness that STREAMS a full turn's chunks but never delivers
                // the turn-end signal (no `PromptResponse`). This reproduces the live `codex-acp`
                // failure mode — the model turn looks complete on the wire (chunks flowed) yet the
                // `session/prompt` request is left open forever. A client that keys turn-end off the
                // prompt response (correct) must time out and surface an error; a client with no
                // bound on that wait hangs the turn — and the per-agent loop — indefinitely.
                let omit_turn_end_once = std::env::var("FAKE_ACP_NO_TURN_END_ONCE")
                    .ok()
                    .is_some_and(|path| {
                        match std::fs::OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(path)
                        {
                            Ok(_) => true,
                            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                                false
                            }
                            Err(error) => {
                                panic!("creating one-shot no-turn-end marker failed: {error}")
                            }
                        }
                    });
                if std::env::var("FAKE_ACP_NO_TURN_END").is_ok() || omit_turn_end_once {
                    if let Some(interval_ms) = std::env::var("FAKE_ACP_HANG_USAGE_INTERVAL_MS")
                        .ok()
                        .and_then(|raw| raw.parse::<u64>().ok())
                        .filter(|&ms| ms > 0)
                    {
                        let usage_cx = cx.clone();
                        let usage_session = session_id.clone();
                        tokio::spawn(async move {
                            for tick in 1_u64..=30 {
                                tokio::time::sleep(std::time::Duration::from_millis(interval_ms))
                                    .await;
                                let _ = usage_cx.send_notification(SessionNotification::new(
                                    usage_session.clone(),
                                    SessionUpdate::UsageUpdate(
                                        agent_client_protocol::schema::v1::UsageUpdate::new(
                                            tick, 200_000,
                                        ),
                                    ),
                                ));
                            }
                        });
                    }
                    return Ok(());
                }

                if let Ok(raw_permission) = std::env::var("FAKE_ACP_PERMISSION") {
                    let spec: serde_json::Value = serde_json::from_str(&raw_permission)
                        .expect("FAKE_ACP_PERMISSION must be valid JSON");
                    let tool_call_id = spec
                        .get("toolCallId")
                        .and_then(serde_json::Value::as_str)
                        .expect("FAKE_ACP_PERMISSION must include string toolCallId")
                        .to_string();
                    let title = spec
                        .get("title")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string);
                    let options: Vec<PermissionOption> = match spec.get("options") {
                        Some(value) => serde_json::from_value(value.clone())
                            .expect("FAKE_ACP_PERMISSION.options must be valid PermissionOption[]"),
                        None => Vec::new(),
                    };
                    let mut fields = ToolCallUpdateFields::new();
                    if let Some(title) = title {
                        fields = fields.title(title);
                    }
                    if let Some(raw_input) = spec.get("rawInput") {
                        fields = fields.raw_input(raw_input.clone());
                    }
                    let outcome_path = std::env::var("FAKE_ACP_PERMISSION_OUTCOME_PATH").ok();
                    return cx
                        .send_request(RequestPermissionRequest::new(
                            session_id,
                            ToolCallUpdate::new(tool_call_id, fields),
                            options,
                        ))
                        .on_receiving_result(async move |result| {
                            let response = result?;
                            if let Some(path) = outcome_path {
                                let json = serde_json::to_string(&response)
                                    .expect("RequestPermissionResponse serializes");
                                std::fs::write(path, json)
                                    .expect("write FAKE_ACP_PERMISSION_OUTCOME_PATH");
                            }
                            responder.respond(end_turn_response())
                        });
                }

                // Turn-end: the PromptResponse carrying StopReason::EndTurn. This is what real
                // codex-acp sends at `response.completed`; it is the signal the client MUST use to
                // know the turn is over.
                if std::env::var_os("FAKE_ACP_RESPONSE_GATE").is_some() {
                    // Notifications and requests share ordered transport/dispatch. The harmless
                    // permission round-trip proves prior updates were ingested by Nexus before
                    // publishing the marker, not merely queued by this child. Register and return:
                    // awaiting block_task here would deadlock the ACP incoming dispatch loop.
                    return cx
                        .send_request(RequestPermissionRequest::new(
                            session_id,
                            ToolCallUpdate::new(
                                "fixture_ingestion_barrier",
                                ToolCallUpdateFields::new(),
                            ),
                            vec![],
                        ))
                        .on_receiving_result(async move |result| {
                            result?;
                            fixture_gate("FAKE_ACP_RESPONSE_GATE").await;
                            responder.respond(end_turn_response())
                        });
                }
                responder.respond(end_turn_response())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_dispatch(
            async move |message: Dispatch, cx: ConnectionTo<Client>| {
                // Preserve the SDK's normal routing for our fixture-only permission response.
                if let Dispatch::Response(result, router) = message {
                    return router.respond_with_result(result);
                }
                message.respond_with_error(
                    agent_client_protocol::util::internal_error(
                        "fake-acp-agent: unhandled message",
                    ),
                    cx,
                )
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
        .connect_to(transport)
        .await
}
