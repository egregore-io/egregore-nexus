//! Integration tests for Claude Code headed request hooks (`PermissionRequest`, `AskUserQuestion`,
//! and `Elicitation`) (`T-118` / `T-341` Slice 2C r5):
//! - Settings registration + explicit vendor `timeout` alongside the 7 listener hooks
//! - Standard ACP v1 translation (`session/request_permission`, `elicitation/create`)
//! - `AskUserQuestion` single-select, multi-select, multi-question, free-text `"Other"`, and
//!   `updatedInput.answers` formatting + fail-closed decline/cancel/empty-answers
//! - Body-free `HarnessHookRecord`, `PermissionRequestRecord`, and `request_hooks.jsonl`
//! - Real Python producer controls closing Paul's HOLD `cac4fe4` `R1/P2` (absolute end-to-end
//!   deadline across contended `.lock`, slow stdin, slow trickle socket reply) and `R2/P2`
//!   (pre-allocation stdin cap, pre-send frame cap, newline-free response cap, bounded log compaction)

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus_contracts::acp::AcpMessage;
use nexus_contracts::SessionId;
use nexus_harness_claude::native::bridge::{write_bridge_identity, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::hook_adapter::{
    claude_ask_user_question_hook_output, claude_ask_user_question_to_acp_records,
    claude_elicitation_hook_output, claude_elicitation_to_acp_records,
    claude_permission_hook_output, claude_permission_request_to_acp_records,
    claude_synchronous_hook_translator,
};
use nexus_harness_claude::native::hooks::{
    hook_command, request_hook_log_path, settings_hooks, CLAUDE_MAX_HOOK_TIMEOUT_SECS, HOOK_EVENTS,
    MAX_REQUEST_HOOK_LOG_BYTES, MAX_REQUEST_HOOK_LOG_ENTRIES, REQUEST_HOOK_BRIDGE_PY,
    REQUEST_HOOK_EVENTS,
};
use nexus_harness_claude::ClaudeHarness;
use nexus_harness_core::{
    AcpMapping, CapabilitySupport, DecisionCancelReason, ElicitationDecisionOutcome, Harness,
    HarnessMode, HookKind, PermissionDecisionOutcome, TranslatedHookRequest,
};
use serde_json::{json, Value};

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(label: &str) -> TempDir {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "t118-slice2c-r5-{label}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    TempDir(dir)
}

fn run_hook_with_stdin(
    cmd_str: &str,
    envs: &[(&str, &str)],
    stdin_bytes: &[u8],
) -> std::process::Output {
    let mut cmd = Command::new("sh");
    cmd.arg("-lc").arg(cmd_str);
    cmd.env_remove("NEXUS_HOOK_DECISIONS_ENDPOINT")
        .env_remove("NEXUS_STATE_DIR")
        .env_remove("NEXUS_HOME")
        .env_remove("NEXUS_HOOK_DECISION_TIMEOUT_MS");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hook command");
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(stdin_bytes);
    }
    child.wait_with_output().expect("wait hook command")
}

#[test]
fn settings_hooks_and_capabilities_register_claude_request_hooks_with_explicit_timeout() {
    let dir = temp_dir("settings");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_req_caps".into()));
    let hooks = settings_hooks(&paths.bridge_dir);

    for event in HOOK_EVENTS.iter().chain(REQUEST_HOOK_EVENTS.iter()) {
        assert!(hooks[*event].is_array(), "missing hook event {event}");
    }
    assert!(REQUEST_HOOK_EVENTS.contains(&"PermissionRequest"));
    assert!(REQUEST_HOOK_EVENTS.contains(&"Elicitation"));

    // Request hooks declare CLAUDE_MAX_HOOK_TIMEOUT_SECS (~24.85 days, below 32-bit int ms overflow).
    for event in REQUEST_HOOK_EVENTS {
        let entry = &hooks[*event][0]["hooks"][0];
        assert_eq!(
            entry["timeout"].as_u64(),
            Some(CLAUDE_MAX_HOOK_TIMEOUT_SECS),
            "request hook {event} must declare max safe Claude timeout in seconds"
        );
        assert_eq!(CLAUDE_MAX_HOOK_TIMEOUT_SECS, 2_147_483);
        let cmd = entry["command"].as_str().unwrap();
        assert!(
            cmd.contains("request_hooks.jsonl"),
            "request hook {event} must target dedicated bounded request_hooks.jsonl"
        );
    }

    let caps = ClaudeHarness.hook_capabilities(HarnessMode::Headed);
    assert_eq!(
        caps.support_for(HookKind::Request, "PermissionRequest"),
        CapabilitySupport::Native
    );
    assert_eq!(
        caps.acp_mapping_for(HookKind::Request, "PermissionRequest"),
        AcpMapping::SessionRequestPermission
    );
    assert_eq!(
        caps.support_for(HookKind::Request, "Elicitation"),
        CapabilitySupport::Native
    );
    assert_eq!(
        caps.acp_mapping_for(HookKind::Request, "Elicitation"),
        AcpMapping::ElicitationCreate
    );
    assert!(ClaudeHarness.synchronous_hook_translator().is_some());
}

#[test]
fn claude_permission_request_translates_to_valid_acp_v1_and_body_free_records() {
    let payload = json!({
        "session_id": "claude-native-1",
        "tool_name": "Bash",
        "tool_use_id": "toolu_01ABC",
        "tool_input": {
            "command": "curl -H 'Authorization: Bearer SECRET_TOKEN_999' https://example.com"
        }
    });

    let (hook_record, perm_record, acp_params) = claude_permission_request_to_acp_records(
        &payload,
        "s_claude_1",
        "s_claude_1",
        "req_perm_1",
        1_700_000_000,
        Some(25_000),
    );

    let envelope = json!({
        "jsonrpc": "2.0",
        "id": "req_perm_1",
        "method": "session/request_permission",
        "params": acp_params,
    });
    AcpMessage::parse(1, &serde_json::to_string(&envelope).unwrap())
        .expect("PermissionRequest params must validate as standard ACP v1");

    let hook_json = serde_json::to_string(&hook_record).unwrap();
    let perm_json = serde_json::to_string(&perm_record).unwrap();
    assert!(!hook_json.contains("SECRET_TOKEN_999"));
    assert!(!perm_json.contains("SECRET_TOKEN_999"));
    assert_eq!(hook_record.kind, HookKind::Request);
    assert_eq!(hook_record.event, "PermissionRequest");
    assert_eq!(
        hook_record.acp_mapping,
        AcpMapping::SessionRequestPermission
    );

    let allow_out = claude_permission_hook_output(&PermissionDecisionOutcome::Selected {
        option_id: "allow_once".to_string(),
        answered_by: "lens".to_string(),
    })
    .expect("allow output");
    assert_eq!(
        allow_out,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "PermissionRequest",
                "decision": { "behavior": "allow" }
            }
        })
    );

    let deny_out = claude_permission_hook_output(&PermissionDecisionOutcome::Selected {
        option_id: "reject_once".to_string(),
        answered_by: "lens".to_string(),
    })
    .expect("deny output");
    assert_eq!(
        deny_out,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "PermissionRequest",
                "decision": { "behavior": "deny", "message": "Denied in Lens" }
            }
        })
    );

    assert!(
        claude_permission_hook_output(&PermissionDecisionOutcome::Cancelled {
            reason: DecisionCancelReason::Timeout,
            answered_by: "timeout".to_string(),
        })
        .is_none()
    );
    assert!(
        claude_permission_hook_output(&PermissionDecisionOutcome::Cancelled {
            reason: DecisionCancelReason::Dismissed,
            answered_by: "tui".to_string(),
        })
        .is_none()
    );
}

#[test]
fn claude_ask_user_question_translates_to_acp_v1_elicitation_and_formats_updated_input() {
    let payload = json!({
        "session_id": "claude-native-ask",
        "tool_name": "AskUserQuestion",
        "tool_input": {
            "title": "Architecture choice (SECRET_ASK_TITLE)",
            "questions": [
                {
                    "question": "Which database should we use? (SECRET_ASK_Q0)",
                    "header": "Database",
                    "multiSelect": false,
                    "options": [
                        { "label": "PostgreSQL", "description": "Relational ACID store" },
                        { "label": "SQLite", "description": "Embedded single-file DB" }
                    ]
                },
                {
                    "question": "Which middleware layers should we enable?",
                    "header": "Middleware",
                    "multiSelect": true,
                    "options": [
                        { "label": "Auth", "description": "Bearer token validation" },
                        { "label": "Metrics", "description": "Prometheus counters" }
                    ]
                },
                {
                    "question": "Any deployment notes?",
                    "header": "Notes",
                    "kind": "text"
                }
            ]
        }
    });

    let translator = claude_synchronous_hook_translator();
    let translated = translator
        .translate_request(
            "PermissionRequest",
            &payload,
            "s_ask_1",
            "s_ask_1",
            "req_ask_1",
            1_700_000_000,
            Some(25_000),
        )
        .expect("AskUserQuestion must translate via PermissionRequest");
    let TranslatedHookRequest::Elicitation {
        hook_record,
        permission_record,
        acp_params,
    } = translated
    else {
        panic!("AskUserQuestion must translate to Elicitation, never plain Permission");
    };

    // Must validate as 100% standard ACP v1 `elicitation/create` (`ElicitationSchema`).
    let envelope = json!({
        "jsonrpc": "2.0",
        "id": "req_ask_1",
        "method": "elicitation/create",
        "params": acp_params,
    });
    AcpMessage::parse(1, &serde_json::to_string(&envelope).unwrap())
        .expect("AskUserQuestion elicitation must validate as standard ACP v1");

    // Verify exact schema structure for single-select, multi-select, _other, and text.
    let props = acp_params["requestedSchema"]["properties"]
        .as_object()
        .unwrap();
    assert_eq!(props["question_0"]["type"], "string");
    assert_eq!(props["question_0"]["oneOf"][0]["const"], "PostgreSQL");
    assert_eq!(
        props["question_0"]["oneOf"][0]["_meta"]["description"],
        "Relational ACID store"
    );
    assert_eq!(props["question_0_other"]["type"], "string");
    assert_eq!(props["question_0_other"]["title"], "Database (Other)");
    assert_eq!(
        props["question_0_other"]["description"],
        "Type your own answer..."
    );
    assert_eq!(props["question_1"]["type"], "array");
    assert_eq!(props["question_1"]["items"]["anyOf"][0]["const"], "Auth");
    assert_eq!(props["question_1_other"]["type"], "string");
    assert_eq!(props["question_1_other"]["title"], "Middleware (Other)");
    assert_eq!(
        props["question_1_other"]["description"],
        "Type your own answer..."
    );
    assert_eq!(props["question_2"]["type"], "string");
    assert!(props.get("question_2_other").is_none());

    // Strictly body-free records.
    let hook_json = serde_json::to_string(&hook_record).unwrap();
    let perm_json = serde_json::to_string(&permission_record).unwrap();
    assert!(!hook_json.contains("SECRET_ASK_TITLE"));
    assert!(!hook_json.contains("SECRET_ASK_Q0"));
    assert!(!perm_json.contains("SECRET_ASK_Q0"));

    // Accept with single-select _other override, multi-select array + _other, and text note.
    let accepted = translator
        .format_elicitation_output(
            "PermissionRequest",
            &payload,
            &ElicitationDecisionOutcome::Answered {
                action: "accept".to_string(),
                content: Some(json!({
                    "question_0": "PostgreSQL",
                    "question_0_other": "DuckDB",
                    "question_1": ["Auth", "Metrics"],
                    "question_1_other": "Tracing",
                    "question_2": "Blue-green rollout"
                })),
                answered_by: "lens".to_string(),
            },
        )
        .expect("accepted AskUserQuestion output");
    assert_eq!(
        accepted["hookSpecificOutput"]["hookEventName"],
        "PermissionRequest"
    );
    assert_eq!(
        accepted["hookSpecificOutput"]["decision"]["behavior"],
        "allow"
    );
    let answers = &accepted["hookSpecificOutput"]["decision"]["updatedInput"]["answers"];
    assert_eq!(
        answers["Which database should we use? (SECRET_ASK_Q0)"],
        "DuckDB"
    );
    assert_eq!(
        answers["Which middleware layers should we enable?"],
        "Auth, Metrics, Tracing"
    );
    assert_eq!(answers["Any deployment notes?"], "Blue-green rollout");

    // PreToolUse compatibility formatting also preserves updatedInput.answers.
    let pre_tool_out = claude_ask_user_question_hook_output(
        "PreToolUse",
        &payload,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": "SQLite" })),
            answered_by: "lens".to_string(),
        },
    )
    .expect("PreToolUse output");
    assert_eq!(
        pre_tool_out["hookSpecificOutput"]["hookEventName"],
        "PreToolUse"
    );
    assert_eq!(
        pre_tool_out["hookSpecificOutput"]["permissionDecision"],
        "allow"
    );
    assert_eq!(
        pre_tool_out["hookSpecificOutput"]["updatedInput"]["answers"]
            ["Which database should we use? (SECRET_ASK_Q0)"],
        "SQLite"
    );

    // Empty accept fails closed (None -> empty stdout, never injects `answers: {}`).
    assert!(claude_ask_user_question_hook_output(
        "PermissionRequest",
        &payload,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({})),
            answered_by: "lens".to_string(),
        },
    )
    .is_none());

    // Decline / Cancel deny cleanly.
    let declined = claude_ask_user_question_hook_output(
        "PermissionRequest",
        &payload,
        &ElicitationDecisionOutcome::Answered {
            action: "decline".to_string(),
            content: None,
            answered_by: "lens".to_string(),
        },
    )
    .expect("declined output");
    assert_eq!(
        declined,
        json!({
            "hookSpecificOutput": {
                "hookEventName": "PermissionRequest",
                "decision": {
                    "behavior": "deny",
                    "message": "Cancelled in Lens"
                }
            }
        })
    );

    // Malformed AskUserQuestion (empty questions) fails closed.
    let bad = json!({
        "session_id": "s",
        "tool_name": "AskUserQuestion",
        "tool_input": { "questions": [] }
    });
    assert!(claude_ask_user_question_to_acp_records(&bad, "s", "s", "r", 1, None).is_err());
}

#[test]
fn claude_elicitation_form_and_url_translate_to_valid_acp_v1_and_body_free_records() {
    let form_payload = json!({
        "session_id": "claude-native-2",
        "mcp_server_name": "deploy-mcp",
        "mode": "form",
        "message": "Enter target environment (SECRET_ELICIT_MSG_1)",
        "requested_schema": {
            "type": "object",
            "properties": {
                "env": { "type": "string", "title": "Environment" }
            },
            "required": ["env"]
        }
    });
    let (hook_rec, perm_rec, form_params) = claude_elicitation_to_acp_records(
        &form_payload,
        "s_claude_2",
        "s_claude_2",
        "req_elicit_form",
        1_700_000_000,
        Some(25_000),
    )
    .expect("form elicitation translation");

    let form_env = json!({
        "jsonrpc": "2.0",
        "id": "req_elicit_form",
        "method": "elicitation/create",
        "params": form_params,
    });
    AcpMessage::parse(1, &serde_json::to_string(&form_env).unwrap())
        .expect("form elicitation must validate as standard ACP v1");
    assert!(!serde_json::to_string(&hook_rec)
        .unwrap()
        .contains("SECRET_ELICIT_MSG_1"));
    assert!(!serde_json::to_string(&perm_rec)
        .unwrap()
        .contains("SECRET_ELICIT_MSG_1"));

    let url_payload = json!({
        "session_id": "claude-native-2",
        "mcp_server_name": "oauth-mcp",
        "mode": "url",
        "message": "Complete OAuth login",
        "url": "https://auth.example.com/authorize?token=SECRET_URL_TOKEN_2",
        "elicitation_id": "elicit-oauth-42"
    });
    let (url_hook, _url_perm, url_params) = claude_elicitation_to_acp_records(
        &url_payload,
        "s_claude_2",
        "s_claude_2",
        "req_elicit_url",
        1_700_000_000,
        None,
    )
    .expect("url elicitation translation");

    let url_env = json!({
        "jsonrpc": "2.0",
        "id": "req_elicit_url",
        "method": "elicitation/create",
        "params": url_params,
    });
    AcpMessage::parse(1, &serde_json::to_string(&url_env).unwrap())
        .expect("url elicitation must validate as standard ACP v1");
    assert!(!serde_json::to_string(&url_hook)
        .unwrap()
        .contains("SECRET_URL_TOKEN_2"));

    assert_eq!(
        claude_elicitation_hook_output("accept", Some(&json!({"env": "staging"}))).unwrap(),
        json!({
            "hookSpecificOutput": {
                "hookEventName": "Elicitation",
                "action": "accept",
                "content": { "env": "staging" }
            }
        })
    );
    assert_eq!(
        claude_elicitation_hook_output("cancel", None).unwrap(),
        json!({
            "hookSpecificOutput": {
                "hookEventName": "Elicitation",
                "action": "cancel"
            }
        })
    );
}

#[test]
fn permission_request_hook_records_body_free_and_falls_back_empty_when_socket_absent() {
    let dir = temp_dir("fallback");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_fallback".into()));
    write_bridge_identity(&paths, "a_fallback", &SessionId("s_fallback".into())).unwrap();

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"claude-fb-1","tool_name":"Bash","tool_use_id":"toolu_fb","tool_input":{"command":"echo SECRET_RAW_ARG_SHOULD_NOT_PERSIST"}}"#;
    let out = run_hook_with_stdin(&cmd, &[], stdin.as_bytes());

    assert!(
        out.status.success(),
        "hook must exit 0 on absent socket; stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stdout.is_empty(),
        "hook must emit EMPTY stdout on absent socket so TUI stays authoritative; got={:?}",
        String::from_utf8_lossy(&out.stdout)
    );

    // Record-first invariant: dedicated bounded request_hooks.jsonl written, body-free, and
    // listener hooks.jsonl left untouched.
    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    let log = std::fs::read_to_string(&req_log_path).expect("request_hooks.jsonl written");
    assert!(!log.contains("SECRET_RAW_ARG_SHOULD_NOT_PERSIST"));
    let parsed: Value = serde_json::from_str(log.trim()).expect("valid JSON line");
    assert_eq!(parsed["event"], "PermissionRequest");
    assert_eq!(parsed["payload"]["tool_name"], "Bash");
    assert_eq!(parsed["payload"]["bounded"], true);
    assert!(
        !paths.hook_log_path.exists(),
        "listener hooks.jsonl must stay untouched by synchronous request hooks"
    );
}

#[cfg(unix)]
#[test]
fn r1_contended_lock_obeys_total_deadline_and_never_connects_or_approves() {
    let dir = temp_dir("r1-lock");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_lock".into()));
    write_bridge_identity(&paths, "a_lock", &SessionId("s_lock".into())).unwrap();

    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    let lock_path = format!("{}.lock", req_log_path.display());

    // Hold exclusive flock in a helper Python process so this test holds a real OS flock.
    let mut locker = Command::new("python3")
        .arg("-I")
        .arg("-c")
        .arg(
            "import fcntl, sys, time\nf = open(sys.argv[1], 'ab')\nfcntl.flock(f.fileno(), fcntl.LOCK_EX)\nsys.stdout.write('LOCKED\\n')\nsys.stdout.flush()\nsys.stdin.read()\n",
        )
        .arg(&lock_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn locker");
    {
        use std::io::{BufRead, BufReader};
        let mut line = String::new();
        let mut r = BufReader::new(locker.stdout.take().unwrap());
        r.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "LOCKED");
    }

    // Bind a mock Unix socket to prove the unrecorded hook NEVER connects on lock timeout.
    let sock_path = dir.path().join("mock.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "tok" }).to_string(),
    )
    .unwrap();

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"claude-lock","tool_name":"Bash","tool_use_id":"toolu_lock","tool_input":{"command":"echo hi"}}"#;
    let started = Instant::now();
    let out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "50"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    let elapsed = started.elapsed();

    drop(locker.stdin.take());
    let _ = locker.wait();

    assert!(out.status.success(), "must exit 0 on lock deadline");
    assert!(
        out.stdout.is_empty(),
        "must emit empty stdout on lock timeout"
    );
    assert!(
        elapsed < Duration::from_millis(800),
        "contended lock must honor total 50ms budget (got {elapsed:?})"
    );
    assert!(
        listener.accept().is_err(),
        "record-first invariant: unrecorded hook must NEVER connect to broker socket"
    );
}

#[cfg(unix)]
#[test]
fn r1_slow_partial_stdin_obeys_total_deadline_and_writes_nothing() {
    let dir = temp_dir("r1-stdin");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_stdin".into()));
    write_bridge_identity(&paths, "a_stdin", &SessionId("s_stdin".into())).unwrap();

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let mut child = Command::new("sh")
        .arg("-lc")
        .arg(&cmd)
        .env_remove("NEXUS_HOOK_DECISIONS_ENDPOINT")
        .env_remove("NEXUS_STATE_DIR")
        .env_remove("NEXUS_HOME")
        .env("NEXUS_HOOK_DECISION_TIMEOUT_MS", "80")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hook");

    let mut stdin = child.stdin.take().unwrap();
    let started = Instant::now();
    // Write only partial JSON and keep stdin open without EOF.
    let _ = stdin.write_all(br#"{"session_id":"partial""#);
    let _ = stdin.flush();

    let out = child.wait_with_output().expect("wait hook");
    let elapsed = started.elapsed();
    drop(stdin);

    assert!(out.status.success());
    assert!(out.stdout.is_empty());
    assert!(
        elapsed < Duration::from_millis(800),
        "slow/partial stdin must expire under 80ms budget (got {elapsed:?})"
    );
    assert!(
        !request_hook_log_path(&paths.bridge_dir).exists(),
        "partial stdin must never be persisted"
    );
}

#[cfg(unix)]
#[test]
fn r1_slow_trickle_socket_reply_does_not_reset_total_deadline() {
    let dir = temp_dir("r1-trickle");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_trickle".into()));
    write_bridge_identity(&paths, "a_trickle", &SessionId("s_trickle".into())).unwrap();

    let sock_path = dir.path().join("trickle.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "tok" }).to_string(),
    )
    .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_srv = stop.clone();
    let server_handle = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            // Trickle 1 byte every 20ms with no newline for up to 3s — would stall forever if recv reset timeout!
            for _ in 0..150 {
                if stop_srv.load(Ordering::Relaxed) {
                    break;
                }
                if stream.write_all(b" ").is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    });

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"claude-trickle","tool_name":"Bash","tool_use_id":"toolu_tr","tool_input":{"command":"ls"}}"#;
    let started = Instant::now();
    let out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "120"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    let elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let _ = server_handle.join();

    assert!(out.status.success());
    assert!(out.stdout.is_empty());
    assert!(
        elapsed < Duration::from_millis(900),
        "trickle socket reply must NOT reset 120ms total deadline (got {elapsed:?})"
    );
}

#[cfg(unix)]
#[test]
fn r2_oversized_stdin_fails_closed_with_zero_retained_bytes_and_zero_socket_send() {
    let dir = temp_dir("r2-stdin-cap");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_big".into()));
    write_bridge_identity(&paths, "a_big", &SessionId("s_big".into())).unwrap();

    let sock_path = dir.path().join("cap.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "tok" }).to_string(),
    )
    .unwrap();

    // Matches Paul's exact cac4fe4 256KiB synthetic oversized payload.
    let large = json!({
        "session_id": "native-probe",
        "tool_name": "Write",
        "tool_use_id": "tool-probe-large",
        "tool_input": { "file_path": "fixture.txt", "content": "X".repeat(256 * 1024) }
    })
    .to_string();
    assert!(large.len() > 260_000);

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "500"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        large.as_bytes(),
    );

    assert!(out.status.success());
    assert!(
        out.stdout.is_empty(),
        "oversized stdin must fail closed with empty stdout (never truncate/approve)"
    );
    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    assert!(
        !req_log_path.exists() || std::fs::metadata(&req_log_path).unwrap().len() == 0,
        "oversized stdin must persist 0 bytes to request hook log"
    );
    assert!(
        listener.accept().is_err(),
        "oversized stdin must NEVER connect or send a truncated preview to broker socket"
    );
}

#[cfg(unix)]
#[test]
fn r2_newline_free_oversized_socket_response_fails_closed_bounded() {
    let dir = temp_dir("r2-resp-cap");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_resp".into()));
    write_bridge_identity(&paths, "a_resp", &SessionId("s_resp".into())).unwrap();

    let sock_path = dir.path().join("flood.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "tok" }).to_string(),
    )
    .unwrap();

    let server_handle = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            // Stream 128 KiB with NO newline.
            let chunk = vec![b'A'; 8192];
            for _ in 0..16 {
                if stream.write_all(&chunk).is_err() {
                    break;
                }
            }
        }
    });

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"claude-flood","tool_name":"Bash","tool_use_id":"toolu_fl","tool_input":{"command":"echo ok"}}"#;
    let started = Instant::now();
    let out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "2000"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    let elapsed = started.elapsed();
    let _ = server_handle.join();

    assert!(out.status.success());
    assert!(
        out.stdout.is_empty(),
        "newline-free oversized socket response must fail closed with zero approval"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "oversized response must abort promptly without waiting for 2s deadline (got {elapsed:?})"
    );
}

#[test]
fn r2_request_hook_log_compacts_bounded_entries_without_touching_listener_stream() {
    let dir = temp_dir("r2-compact");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_compact".into()));
    write_bridge_identity(&paths, "a_compact", &SessionId("s_compact".into())).unwrap();

    // Pre-populate listener hooks.jsonl to prove valid framing is untouched.
    let listener_line = "{\"event\":\"SessionStart\",\"payload\":{\"session_id\":\"s1\"}}\n";
    std::fs::write(&paths.hook_log_path, listener_line).unwrap();

    // Pre-populate request_hooks.jsonl with 600 valid lines exceeding MAX_REQUEST_HOOK_LOG_ENTRIES.
    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    let mut seed = String::new();
    for i in 0..600 {
        seed.push_str(&format!(
            "{{\"event\":\"PermissionRequest\",\"payload\":{{\"session_id\":\"s_compact\",\"tool_name\":\"Bash\",\"tool_use_id\":\"t_{i:04}\",\"payload_bytes\":100,\"bounded\":true}}}}\n"
        ));
    }
    std::fs::write(&req_log_path, &seed).unwrap();

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"s_compact","tool_name":"Bash","tool_use_id":"t_latest","tool_input":{"command":"echo SECRET_COMPACT_BODY"}}"#;
    let out = run_hook_with_stdin(
        &cmd,
        &[("NEXUS_HOOK_DECISION_TIMEOUT_MS", "2000")],
        stdin.as_bytes(),
    );
    assert!(out.status.success());
    assert!(out.stdout.is_empty());

    let after = std::fs::read_to_string(&req_log_path).unwrap();
    assert!(!after.contains("SECRET_COMPACT_BODY"));
    assert!(
        after.len() <= MAX_REQUEST_HOOK_LOG_BYTES,
        "request_hooks.jsonl must remain <= {MAX_REQUEST_HOOK_LOG_BYTES} bytes"
    );
    let lines: Vec<&str> = after.lines().collect();
    assert!(
        lines.len() <= MAX_REQUEST_HOOK_LOG_ENTRIES,
        "request_hooks.jsonl must compact to <= {MAX_REQUEST_HOOK_LOG_ENTRIES} entries (got {})",
        lines.len()
    );
    assert!(
        lines.last().unwrap().contains("t_latest"),
        "newest record must be retained after compaction"
    );
    for line in lines {
        let _: Value = serde_json::from_str(line).expect("compacted line must stay valid JSON");
    }

    // Listener hooks.jsonl must be byte-for-byte untouched!
    assert_eq!(
        std::fs::read_to_string(&paths.hook_log_path).unwrap(),
        listener_line
    );
}

#[cfg(unix)]
#[test]
fn r2_oversized_serialized_frame_is_rejected_before_socket_connect() {
    let dir = temp_dir("r2-frame-cap");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_frame".into()));
    write_bridge_identity(&paths, "a_frame", &SessionId("s_frame".into())).unwrap();

    let sock_path = dir.path().join("frame.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "T".repeat(24 * 1024) })
            .to_string(),
    )
    .unwrap();

    // Stdin is under 48 KiB (45 KiB), but wrapping with the 24 KiB token exceeds 64 KiB frame cap.
    let body = json!({
        "session_id": "claude-frame",
        "tool_name": "Write",
        "tool_use_id": "toolu_frame",
        "tool_input": { "content": "Y".repeat(45 * 1024) }
    })
    .to_string();
    assert!(body.len() < 48 * 1024);

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "500"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        body.as_bytes(),
    );

    assert!(out.status.success());
    assert!(out.stdout.is_empty());
    assert!(
        listener.accept().is_err(),
        "oversized serialized NDJSON frame must be rejected before socket connect"
    );
}

#[cfg(unix)]
struct DirModeGuard {
    path: std::path::PathBuf,
}

#[cfg(unix)]
impl DirModeGuard {
    fn set_readonly(path: &std::path::Path) -> Self {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o500))
            .expect("chmod bridge dir 0500");
        Self {
            path: path.to_path_buf(),
        }
    }

    fn restore_writable(&self) {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o700));
    }
}

#[cfg(unix)]
impl Drop for DirModeGuard {
    fn drop(&mut self) {
        self.restore_writable();
    }
}

#[cfg(unix)]
fn spawn_allow_socket_server(
    sock_path: &std::path::Path,
) -> (
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
    std::thread::JoinHandle<()>,
) {
    let listener = std::os::unix::net::UnixListener::bind(sock_path).expect("bind allow socket");
    listener
        .set_nonblocking(true)
        .expect("set listener nonblocking");
    let connections = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let conn_srv = connections.clone();
    let stop_srv = stop.clone();
    let handle = std::thread::spawn(move || {
        while !stop_srv.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    conn_srv.fetch_add(1, Ordering::SeqCst);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
                    let mut req_buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    while !req_buf.contains(&b'\n') {
                        match std::io::Read::read(&mut stream, &mut tmp) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => req_buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let reply = json!({
                        "hookSpecificOutput": {
                            "hookEventName": "PermissionRequest",
                            "decision": { "behavior": "allow" }
                        }
                    })
                    .to_string()
                        + "\n";
                    let _ = stream.write_all(reply.as_bytes());
                    let _ = stream.flush();
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (connections, stop, handle)
}

#[cfg(unix)]
#[test]
fn r2_readonly_bridge_dir_at_entry_cap_never_grows_connects_or_approves_across_repeated_runs() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir("r2-ro-entry-cap");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_ro_entry".into()));
    write_bridge_identity(&paths, "a_ro_entry", &SessionId("s_ro_entry".into())).unwrap();

    let listener_line =
        "{\"event\":\"SessionStart\",\"payload\":{\"session_id\":\"s_ro_entry\"}}\n";
    std::fs::write(&paths.hook_log_path, listener_line).unwrap();

    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    let mut seed = String::new();
    for i in 0..MAX_REQUEST_HOOK_LOG_ENTRIES {
        seed.push_str(&format!(
            "{{\"event\":\"PermissionRequest\",\"payload\":{{\"bounded\":true,\"session_id\":\"s_ro_entry\",\"tool_use_id\":\"seed_{i:04}\",\"payload_bytes\":50}}}}\n"
        ));
    }
    std::fs::write(&req_log_path, &seed).unwrap();
    std::fs::set_permissions(&req_log_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let lock_path = format!("{}.lock", req_log_path.display());
    std::fs::write(&lock_path, b"").unwrap();
    std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let orig_bytes = std::fs::read(&req_log_path).unwrap();
    assert_eq!(orig_bytes.split(|&b| b == b'\n').count() - 1, 512);
    assert!(orig_bytes.len() <= MAX_REQUEST_HOOK_LOG_BYTES);

    let sock_path = dir.path().join("allow-ro-entry.sock");
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "synthetic-token" }).to_string(),
    )
    .unwrap();

    let (connections, stop, srv) = spawn_allow_socket_server(&sock_path);
    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"s_ro_entry","tool_name":"Bash","tool_use_id":"toolu_ro_entry","tool_input":{"command":"echo synthetic"}}"#;

    let guard = DirModeGuard::set_readonly(&paths.bridge_dir);
    for run_idx in 0..5 {
        let started = Instant::now();
        let out = run_hook_with_stdin(
            &cmd,
            &[
                ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "1000"),
                ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
            ],
            stdin.as_bytes(),
        );
        let elapsed = started.elapsed();

        assert!(
            out.status.success(),
            "run {run_idx}: read-only dir must exit 0 fail-closed"
        );
        assert!(
            out.stdout.is_empty(),
            "run {run_idx}: read-only dir must emit EMPTY stdout (0 approvals); got={:?}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "run {run_idx}: must exit timely (got {elapsed:?})"
        );
        assert_eq!(
            connections.load(Ordering::SeqCst),
            0,
            "run {run_idx}: failed bounded persistence must make 0 socket connections"
        );
        let after_bytes = std::fs::read(&req_log_path).unwrap();
        assert_eq!(
            after_bytes, orig_bytes,
            "run {run_idx}: request_hooks.jsonl must remain byte-for-byte identical at 512 entries"
        );
        assert_eq!(
            std::fs::read_to_string(&paths.hook_log_path).unwrap(),
            listener_line,
            "run {run_idx}: listener hooks.jsonl must stay untouched"
        );
    }

    // Paired positive control: restore writable 0700 on the same 512-record log and verify
    // atomic compaction + valid allow approval.
    guard.restore_writable();
    let ok_out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "1000"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();

    assert!(ok_out.status.success());
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "writable positive control must connect once"
    );
    let parsed_stdout: Value =
        serde_json::from_slice(&ok_out.stdout).expect("writable positive control emits allow JSON");
    assert_eq!(
        parsed_stdout["hookSpecificOutput"]["decision"]["behavior"],
        "allow"
    );
    let compacted = std::fs::read_to_string(&req_log_path).unwrap();
    let lines: Vec<&str> = compacted.lines().collect();
    assert_eq!(lines.len(), MAX_REQUEST_HOOK_LOG_ENTRIES);
    assert!(compacted.len() <= MAX_REQUEST_HOOK_LOG_BYTES);
    assert!(
        lines.last().unwrap().contains("toolu_ro_entry"),
        "compacted log must include the newest record"
    );
    assert_eq!(
        std::fs::read_to_string(&paths.hook_log_path).unwrap(),
        listener_line
    );
}

#[cfg(unix)]
#[test]
fn r2_readonly_bridge_dir_at_byte_cap_never_grows_connects_or_approves_across_repeated_runs() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir("r2-ro-byte-cap");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_ro_bytes".into()));
    write_bridge_identity(&paths, "a_ro_bytes", &SessionId("s_ro_bytes".into())).unwrap();

    let listener_line =
        "{\"event\":\"SessionStart\",\"payload\":{\"session_id\":\"s_ro_bytes\"}}\n";
    std::fs::write(&paths.hook_log_path, listener_line).unwrap();

    // Preseed 16 valid lines (< 512 entries) totaling just under 512 KiB so appending 1 more
    // record exceeds MAX_REQUEST_HOOK_LOG_BYTES without exceeding MAX_REQUEST_HOOK_LOG_ENTRIES.
    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    let pad = "P".repeat(32_650);
    let mut seed = String::new();
    for i in 0..16 {
        seed.push_str(&format!(
            "{{\"event\":\"PermissionRequest\",\"payload\":{{\"bounded\":true,\"session_id\":\"s_ro_bytes\",\"tool_use_id\":\"b_{i:02}\",\"pad\":\"{pad}\"}}}}\n"
        ));
    }
    assert!(
        seed.len() <= MAX_REQUEST_HOOK_LOG_BYTES && seed.len() + 140 > MAX_REQUEST_HOOK_LOG_BYTES,
        "seed size {} must sit immediately below {}",
        seed.len(),
        MAX_REQUEST_HOOK_LOG_BYTES
    );
    std::fs::write(&req_log_path, &seed).unwrap();
    std::fs::set_permissions(&req_log_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let lock_path = format!("{}.lock", req_log_path.display());
    std::fs::write(&lock_path, b"").unwrap();
    std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let orig_bytes = std::fs::read(&req_log_path).unwrap();

    let sock_path = dir.path().join("allow-ro-bytes.sock");
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "synthetic-token" }).to_string(),
    )
    .unwrap();

    let (connections, stop, srv) = spawn_allow_socket_server(&sock_path);
    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"s_ro_bytes","tool_name":"Bash","tool_use_id":"toolu_ro_bytes","tool_input":{"command":"echo synthetic"}}"#;

    let guard = DirModeGuard::set_readonly(&paths.bridge_dir);
    for run_idx in 0..5 {
        let out = run_hook_with_stdin(
            &cmd,
            &[
                ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "1000"),
                ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
            ],
            stdin.as_bytes(),
        );
        assert!(out.status.success(), "run {run_idx}: must exit 0");
        assert!(
            out.stdout.is_empty(),
            "run {run_idx}: near-512KiB read-only dir must emit empty stdout"
        );
        assert_eq!(
            connections.load(Ordering::SeqCst),
            0,
            "run {run_idx}: near-512KiB read-only dir must make 0 socket connections"
        );
        let after_bytes = std::fs::read(&req_log_path).unwrap();
        assert_eq!(
            after_bytes, orig_bytes,
            "run {run_idx}: near-512KiB log must stay byte-for-byte identical"
        );
        assert!(after_bytes.len() <= MAX_REQUEST_HOOK_LOG_BYTES);
    }

    // Paired positive control: restore writable 0700 and confirm bounded compaction + approval.
    guard.restore_writable();
    let ok_out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "1000"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();

    assert!(ok_out.status.success());
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    let parsed_stdout: Value =
        serde_json::from_slice(&ok_out.stdout).expect("writable byte-cap compaction approves");
    assert_eq!(
        parsed_stdout["hookSpecificOutput"]["decision"]["behavior"],
        "allow"
    );
    let compacted = std::fs::read_to_string(&req_log_path).unwrap();
    assert!(compacted.len() <= MAX_REQUEST_HOOK_LOG_BYTES);
    assert!(compacted.lines().count() <= MAX_REQUEST_HOOK_LOG_ENTRIES);
    assert!(compacted.lines().last().unwrap().contains("toolu_ro_bytes"));
    assert_eq!(
        std::fs::read_to_string(&paths.hook_log_path).unwrap(),
        listener_line
    );
}

#[cfg(unix)]
#[test]
fn r2_injected_fsync_and_replace_failures_preserve_bounded_log_without_connecting_across_repeated_runs(
) {
    let dir = temp_dir("r2-injected-io");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_inj".into()));
    write_bridge_identity(&paths, "a_inj", &SessionId("s_inj".into())).unwrap();

    let listener_line = "{\"event\":\"SessionStart\",\"payload\":{\"session_id\":\"s_inj\"}}\n";
    std::fs::write(&paths.hook_log_path, listener_line).unwrap();

    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    let script_path = dir.path().join("bridge_exact.py");
    std::fs::write(&script_path, REQUEST_HOOK_BRIDGE_PY).unwrap();

    let sock_path = dir.path().join("allow-inj.sock");
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "synthetic-token" }).to_string(),
    )
    .unwrap();

    let (connections, stop, srv) = spawn_allow_socket_server(&sock_path);
    let stdin = r#"{"session_id":"s_inj","tool_name":"Bash","tool_use_id":"toolu_inj","tool_input":{"command":"echo synthetic"}}"#;

    let wrapper = r#"import errno, os, sys
mode = sys.argv[1]
script_file = sys.argv[2]
if mode == "replace":
    def _fail_replace(src, dst):
        raise OSError(errno.EXDEV, "injected replace failure")
    os.replace = _fail_replace
elif mode == "fsync":
    def _fail_fsync(fd):
        raise OSError(errno.EIO, "injected fsync failure")
    os.fsync = _fail_fsync
with open(script_file, "r", encoding="utf-8") as sf:
    code = sf.read()
exec(compile(code, script_file, "exec"), {"__name__": "__main__"})
"#;

    let run_injected = |mode: &str| {
        let mut child = Command::new("python3")
            .arg("-I")
            .arg("-B")
            .arg("-c")
            .arg(wrapper)
            .arg(mode)
            .arg(&script_path)
            .env_remove("NEXUS_STATE_DIR")
            .env_remove("NEXUS_HOME")
            .env("NEXUS_CLAUDE_BRIDGE", &paths.bridge_dir)
            .env("NEXUS_CLAUDE_HOOK_EVENT", "PermissionRequest")
            .env("NEXUS_CLAUDE_HOOK_LOG", &req_log_path)
            .env("NEXUS_BRIDGE_SESSION_ID", "s_inj")
            .env("NEXUS_HOOK_DECISIONS_ENDPOINT", &ep_path)
            .env("NEXUS_HOOK_DECISION_TIMEOUT_MS", "1000")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn injected bridge");
        if let Some(mut s) = child.stdin.take() {
            let _ = s.write_all(stdin.as_bytes());
        }
        child.wait_with_output().expect("wait injected bridge")
    };

    // Case A & B: compaction-path injected os.replace and os.fsync failures on a full 512-entry log.
    let mut full_seed = String::new();
    for i in 0..MAX_REQUEST_HOOK_LOG_ENTRIES {
        full_seed.push_str(&format!(
            "{{\"event\":\"PermissionRequest\",\"payload\":{{\"bounded\":true,\"session_id\":\"s_inj\",\"tool_use_id\":\"full_{i:04}\",\"payload_bytes\":50}}}}\n"
        ));
    }
    std::fs::write(&req_log_path, &full_seed).unwrap();
    let full_orig = std::fs::read(&req_log_path).unwrap();

    for mode in ["replace", "fsync"] {
        for run_idx in 0..3 {
            let out = run_injected(mode);
            assert!(out.status.success(), "{mode} run {run_idx}: must exit 0");
            assert!(
                out.stdout.is_empty(),
                "{mode} run {run_idx}: must emit empty stdout"
            );
            assert_eq!(
                connections.load(Ordering::SeqCst),
                0,
                "{mode} run {run_idx}: must make 0 socket connections"
            );
            assert_eq!(
                std::fs::read(&req_log_path).unwrap(),
                full_orig,
                "{mode} run {run_idx}: full log must stay byte-for-byte identical"
            );
            let leftover_tmps: Vec<_> = std::fs::read_dir(&paths.bridge_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
                .collect();
            assert!(
                leftover_tmps.is_empty(),
                "{mode} run {run_idx}: failed compaction must clean up temp files"
            );
        }
    }

    // Case C: fast-path injected os.fsync failure on a 5-entry log must roll back via ftruncate
    // so repeated failures neither grow the log nor approve.
    let mut small_seed = String::new();
    for i in 0..5 {
        small_seed.push_str(&format!(
            "{{\"event\":\"PermissionRequest\",\"payload\":{{\"bounded\":true,\"session_id\":\"s_inj\",\"tool_use_id\":\"small_{i:02}\",\"payload_bytes\":50}}}}\n"
        ));
    }
    std::fs::write(&req_log_path, &small_seed).unwrap();
    let small_orig = std::fs::read(&req_log_path).unwrap();

    for run_idx in 0..3 {
        let out = run_injected("fsync");
        assert!(
            out.status.success(),
            "fast-path fsync run {run_idx}: must exit 0"
        );
        assert!(
            out.stdout.is_empty(),
            "fast-path fsync run {run_idx}: must emit empty stdout"
        );
        assert_eq!(
            connections.load(Ordering::SeqCst),
            0,
            "fast-path fsync run {run_idx}: must make 0 socket connections"
        );
        assert_eq!(
            std::fs::read(&req_log_path).unwrap(),
            small_orig,
            "fast-path fsync run {run_idx}: fast-path fsync failure must roll back log byte-for-byte"
        );
    }

    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();
    assert_eq!(
        std::fs::read_to_string(&paths.hook_log_path).unwrap(),
        listener_line
    );
}

#[cfg(unix)]
#[test]
fn untimed_bridge_omits_deadline_ms_accepts_delayed_reply_and_still_bounds_setup_io() {
    let dir = temp_dir("untimed-bridge");
    let paths = ClaudeNativeBridgePaths::new(dir.path(), &SessionId("s_untimed".into()));
    write_bridge_identity(&paths, "a_untimed", &SessionId("s_untimed".into())).unwrap();

    // 1. Untimed mode (no NEXUS_HOOK_DECISION_TIMEOUT_MS): omits `deadlineMs` from wire frame,
    //    disarms setup timer after send, and waits cleanly past `NEXUS_HOOK_IO_TIMEOUT_MS=60` for
    //    a delayed 150ms reply.
    let sock_path = dir.path().join("untimed.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
    let ep_path = dir.path().join("endpoint.json");
    std::fs::write(
        &ep_path,
        json!({ "version": 1, "socketPath": sock_path, "token": "tok-untimed" }).to_string(),
    )
    .unwrap();

    let captured_req = Arc::new(std::sync::Mutex::new(None::<Value>));
    let cap_srv = captured_req.clone();
    let srv_delayed = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut req_buf = Vec::new();
            let mut tmp = [0u8; 4096];
            while !req_buf.contains(&b'\n') {
                match std::io::Read::read(&mut stream, &mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => req_buf.extend_from_slice(&tmp[..n]),
                }
            }
            if let Ok(parsed) = serde_json::from_slice::<Value>(&req_buf) {
                *cap_srv.lock().unwrap() = Some(parsed);
            }
            std::thread::sleep(Duration::from_millis(150));
            let reply = json!({
                "hookSpecificOutput": {
                    "hookEventName": "PermissionRequest",
                    "decision": { "behavior": "allow" }
                }
            })
            .to_string()
                + "\n";
            let _ = stream.write_all(reply.as_bytes());
            let _ = stream.flush();
        }
    });

    let cmd = hook_command(&paths.bridge_dir, "PermissionRequest");
    let stdin = r#"{"session_id":"claude-untimed","tool_name":"Bash","tool_use_id":"toolu_ut","tool_input":{"command":"echo ok"}}"#;
    let out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_IO_TIMEOUT_MS", "60"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    let _ = srv_delayed.join();

    assert!(out.status.success());
    let parsed_out: Value =
        serde_json::from_slice(&out.stdout).expect("delayed reply in untimed mode must succeed");
    assert_eq!(
        parsed_out["hookSpecificOutput"]["decision"]["behavior"],
        "allow"
    );
    let sent_req = captured_req
        .lock()
        .unwrap()
        .clone()
        .expect("server received request frame");
    assert!(
        sent_req.get("deadlineMs").is_none(),
        "untimed mode must omit deadlineMs on wire: {sent_req}"
    );

    // 2. Contended `.lock` in untimed mode STILL aborts within bounded `NEXUS_HOOK_IO_TIMEOUT_MS=80`.
    let req_log_path = request_hook_log_path(&paths.bridge_dir);
    let lock_path = format!("{}.lock", req_log_path.display());
    let mut locker = Command::new("python3")
        .arg("-I")
        .arg("-c")
        .arg(
            "import fcntl, sys\nf = open(sys.argv[1], 'ab')\nfcntl.flock(f.fileno(), fcntl.LOCK_EX)\nsys.stdout.write('LOCKED\\n')\nsys.stdout.flush()\nsys.stdin.read()\n",
        )
        .arg(&lock_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn locker");
    {
        use std::io::{BufRead, BufReader};
        let mut line = String::new();
        BufReader::new(locker.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line.trim(), "LOCKED");
    }
    let started = Instant::now();
    let lock_out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_IO_TIMEOUT_MS", "80"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_path.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    let lock_elapsed = started.elapsed();
    drop(locker.stdin.take());
    let _ = locker.wait();
    assert!(lock_out.status.success());
    assert!(lock_out.stdout.is_empty());
    assert!(
        lock_elapsed < Duration::from_millis(800),
        "untimed mode must still bound setup lock contention (got {lock_elapsed:?})"
    );

    // 3. Socket EOF without reply in untimed mode exits 0 with empty stdout (never denies).
    let sock_eof = dir.path().join("untimed-eof.sock");
    let listener_eof = std::os::unix::net::UnixListener::bind(&sock_eof).unwrap();
    let ep_eof = dir.path().join("endpoint-eof.json");
    std::fs::write(
        &ep_eof,
        json!({ "version": 1, "socketPath": sock_eof, "token": "tok-eof" }).to_string(),
    )
    .unwrap();
    let srv_eof = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener_eof.accept() {
            let mut tmp = [0u8; 4096];
            let _ = std::io::Read::read(&mut stream, &mut tmp);
        }
    });
    let eof_out = run_hook_with_stdin(
        &cmd,
        &[
            ("NEXUS_HOOK_DECISION_TIMEOUT_MS", "0"),
            ("NEXUS_HOOK_DECISIONS_ENDPOINT", ep_eof.to_str().unwrap()),
        ],
        stdin.as_bytes(),
    );
    let _ = srv_eof.join();
    assert!(eof_out.status.success());
    assert!(
        eof_out.stdout.is_empty(),
        "EOF/fallback must emit empty stdout, NEVER deny"
    );
}
