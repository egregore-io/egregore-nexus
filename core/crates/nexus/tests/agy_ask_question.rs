//! End-to-end integration tests for `T-118` headed Antigravity (`agy 1.5.18`) `ask_question`
//! detection -> ACP v1 `elicitation/create` (`mode: "form"`) -> fail-closed multi-step PTY
//! answer-back via `ScreenApprovalTracker` + `HookDecisionBroker`.

#![cfg(unix)]

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, DecisionReplyPayload, DecisionReplyResult, HeadedScreenSurface,
    HookDecisionBroker, HookDecisionEndpoint, ScreenApprovalTracker,
};
use nexus_contracts::acp::AcpMessage;
use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
use nexus_harness_core::DecisionLifecycleState;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

const ASK_SINGLE_1_OF_1: &str = concat!(
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 1/1: Pick a target environment (SECRET_ENV_Q)\n",
    "> 1. staging\n",
    "  2. production\n",
    "  3. Write-in...\n",
    "  ↑/↓ Navigate · enter Select · esc Skip\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const ASK_SINGLE_1_OF_1_EDITING: &str = concat!(
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 1/1: Pick a target environment (SECRET_ENV_Q)\n",
    "  1. staging\n",
    "  2. production\n",
    "> 3. Write-in...\n",
    "  Your answer:\n",
    "  > \n",
    "  enter Submit · esc Back\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const ASK_MULTI_1_OF_2: &str = concat!(
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 1/2: Enable verification checks?\n",
    "> 1. [ ] Lint\n",
    "  2. [ ] Unit tests\n",
    "  3. [ ] Smoke\n",
    "  4. Write-in...\n",
    "  ↑/↓ Navigate · → Next · space Toggle · enter Submit · esc Skip\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const ASK_SINGLE_2_OF_2: &str = concat!(
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 2/2: Notify channel after completion?\n",
    "> 1. Yes\n",
    "  2. No\n",
    "  3. Write-in...\n",
    "  ↑/↓ Navigate · ← Back · enter Submit All · esc Skip\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const ASK_SINGLE_2_OF_2_EDITING: &str = concat!(
    "────────────────────────────────────────────────────────────────────────────────\n",
    "Question 2/2: Notify channel after completion?\n",
    "  1. Yes\n",
    "  2. No\n",
    "> 3. Write-in...\n",
    "  Your answer:\n",
    "  > \n",
    "  enter Submit All · esc Back\n",
    "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
);

const IDLE_COMPOSER_SCREEN: &str = concat!(
    "  Done.\n",
    "────────────────────────────────────────────────────────────────────────────────\n",
    "> \n",
    "────────────────────────────────────────────────────────────────────────────────\n",
);

fn build_many_options_screen(count: usize, multi_select: bool) -> String {
    let mut s = String::new();
    s.push_str(
        "────────────────────────────────────────────────────────────────────────────────\n",
    );
    s.push_str("Question 1/1: Select a target shard\n");
    for i in 1..=count {
        let focus = if i == 1 { "> " } else { "  " };
        let marker = if multi_select { "[ ] " } else { "" };
        s.push_str(&format!("{focus}{i}. {marker}Shard {i}\n"));
    }
    s.push_str(&format!("  {}. Write-in...\n", count + 1));
    if multi_select {
        s.push_str("  ↑/↓ Navigate · space Toggle · enter Submit · esc Skip\n");
    } else {
        s.push_str("  ↑/↓ Navigate · enter Select · esc Skip\n");
    }
    s.push_str(
        "esc to cancel                                  accept-edits · Gemini 4 Neon · high\n",
    );
    s
}

/// Realistic `agy 1.5.18` `AskQuestionModel` screen transition simulator for positive controls:
/// handles digit toggles/write-in open (`1..=9`), Down-arrow cursor movement (`\x1b[B`),
/// multi-select Space toggle, Enter on write-in row, and UTF-8 echo inside `Your answer:`.
fn simulate_agy_ask_key(screen: &str, bytes: &[u8]) -> String {
    let mut lines: Vec<String> = screen.lines().map(str::to_string).collect();
    let is_editing = lines.iter().any(|l| l.trim() == "Your answer:");

    if is_editing {
        if bytes == b"\r" {
            return IDLE_COMPOSER_SCREEN.to_string();
        }
        if let Ok(text) = std::str::from_utf8(bytes) {
            if let Some(pos) = lines.iter().position(|l| l.trim() == "Your answer:") {
                if pos + 1 < lines.len() {
                    lines[pos + 1] = format!("  > {text}");
                }
            }
        }
        let mut out = lines.join("\n");
        out.push('\n');
        return out;
    }

    // Locate numbered option rows `1..=K+1`.
    let mut row_indices: Vec<(usize, usize)> = Vec::new();
    let mut focused_pos: Option<usize> = None;
    for (line_idx, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        let (is_focused, rest) = if let Some(after) = trimmed.strip_prefix("> ") {
            (true, after.trim_start())
        } else {
            (false, trimmed)
        };
        if let Some(dot) = rest.find(". ") {
            let digits = &rest[..dot];
            if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
                if let Ok(num) = digits.parse::<usize>() {
                    row_indices.push((line_idx, num));
                    if is_focused {
                        focused_pos = Some(num);
                    }
                }
            }
        }
    }
    if row_indices.len() < 2 {
        return screen.to_string();
    }
    let write_in_num = row_indices.last().unwrap().1;
    let footer_line_idx = row_indices.last().unwrap().0 + 1;
    let is_multi =
        lines[row_indices[0].0].contains("[ ] ") || lines[row_indices[0].0].contains("[x] ");

    let set_focus = |lines: &mut [String], target_num: usize| {
        for &(li, num) in &row_indices {
            let stripped = lines[li]
                .strip_prefix("> ")
                .or_else(|| lines[li].strip_prefix("  "))
                .unwrap_or(lines[li].as_str())
                .to_string();
            lines[li] = if num == target_num {
                format!("> {stripped}")
            } else {
                format!("  {stripped}")
            };
        }
        if footer_line_idx < lines.len() {
            if target_num == write_in_num {
                lines[footer_line_idx] = lines[footer_line_idx]
                    .replace("enter Select", "enter Write-in")
                    .replace("enter Submit All", "enter Write-in")
                    .replace("enter Submit", "enter Write-in");
            } else {
                let default_enter = if is_multi {
                    "enter Submit"
                } else {
                    "enter Select"
                };
                lines[footer_line_idx] =
                    lines[footer_line_idx].replace("enter Write-in", default_enter);
            }
        }
    };

    let toggle_checkbox = |lines: &mut [String], target_num: usize| {
        if let Some(&(li, _)) = row_indices.iter().find(|&&(_, n)| n == target_num) {
            if lines[li].contains("[ ] ") {
                lines[li] = lines[li].replacen("[ ] ", "[x] ", 1);
            } else if lines[li].contains("[x] ") {
                lines[li] = lines[li].replacen("[x] ", "[ ] ", 1);
            }
        }
    };

    let enter_write_in = |lines: &mut Vec<String>| {
        let insert_at = row_indices.last().unwrap().0 + 1;
        let is_submit_all = insert_at < lines.len() && lines[insert_at].contains("Submit All");
        if insert_at < lines.len() {
            lines[insert_at] = if is_submit_all {
                "  enter Submit All · esc Back".to_string()
            } else {
                "  enter Submit · esc Back".to_string()
            };
        }
        lines.insert(insert_at, "  > ".to_string());
        lines.insert(insert_at, "  Your answer:".to_string());
    };

    if bytes.len() == 1 && bytes[0].is_ascii_digit() {
        let d = (bytes[0] - b'0') as usize;
        if d >= 1 && d <= write_in_num {
            set_focus(&mut lines, d);
            if d == write_in_num {
                enter_write_in(&mut lines);
            } else if is_multi {
                toggle_checkbox(&mut lines, d);
            }
        }
    } else if !bytes.is_empty()
        && bytes.len().is_multiple_of(3)
        && bytes.chunks_exact(3).all(|c| c == b"\x1b[B")
    {
        let steps = bytes.len() / 3;
        let cur = focused_pos.unwrap_or(1);
        let next = (cur + steps).min(write_in_num);
        set_focus(&mut lines, next);
    } else if bytes == b" " && is_multi {
        if let Some(cur) = focused_pos {
            if cur < write_in_num {
                toggle_checkbox(&mut lines, cur);
            }
        }
    } else if bytes == b"\r" && focused_pos == Some(write_in_num) {
        enter_write_in(&mut lines);
    }

    let mut out = lines.join("\n");
    out.push('\n');
    out
}

type WriteHook = Box<dyn Fn(&[u8], &Mutex<String>) + Send + Sync>;

struct MockAskSurface {
    screen: Mutex<String>,
    writes: Mutex<Vec<Vec<u8>>>,
    on_write: Mutex<Option<WriteHook>>,
    human_input_seq: AtomicU64,
}

impl MockAskSurface {
    fn new(initial: &str) -> Arc<Self> {
        Arc::new(Self {
            screen: Mutex::new(initial.to_string()),
            writes: Mutex::new(Vec::new()),
            on_write: Mutex::new(None),
            human_input_seq: AtomicU64::new(0),
        })
    }

    fn set_screen(&self, text: &str) {
        *self.screen.lock().unwrap() = text.to_string();
    }

    fn record_human_input(&self) {
        self.human_input_seq.fetch_add(1, Ordering::SeqCst);
    }

    fn set_on_write<F>(&self, f: F)
    where
        F: Fn(&[u8], &Mutex<String>) + Send + Sync + 'static,
    {
        *self.on_write.lock().unwrap() = Some(Box::new(f));
    }

    fn write_count(&self) -> usize {
        self.writes.lock().unwrap().len()
    }

    fn take_writes(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.writes.lock().unwrap())
    }
}

impl HeadedScreenSurface for MockAskSurface {
    fn screen_contents(&self) -> String {
        self.screen.lock().unwrap().clone()
    }

    fn write_terminal_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.writes.lock().unwrap().push(bytes.to_vec());
        if let Some(cb) = self.on_write.lock().unwrap().as_ref() {
            cb(bytes, &self.screen);
        }
        Ok(())
    }

    fn human_input_seq(&self) -> Option<u64> {
        Some(self.human_input_seq.load(Ordering::SeqCst))
    }
}

fn temp_state_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("t118-agy-ask-{label}-"))
        .tempdir()
        .expect("create temp state dir")
}

fn new_tracker(
    broker: Arc<HookDecisionBroker>,
    session_id: &str,
    surface: Arc<dyn HeadedScreenSurface>,
) -> ScreenApprovalTracker {
    ScreenApprovalTracker::new(
        broker,
        format!("a_{session_id}"),
        session_id.to_string(),
        session_id.to_string(),
        surface,
        agy_screen_approval_detector(),
    )
}

async fn subscribe_lens(
    endpoint: &HookDecisionEndpoint,
    session_id: &str,
) -> (
    BufReader<tokio::io::ReadHalf<UnixStream>>,
    tokio::io::WriteHalf<UnixStream>,
    Value,
) {
    let stream = UnixStream::connect(&endpoint.socket_path)
        .await
        .expect("connect hook decision socket");
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let req = json!({
        "token": endpoint.token,
        "op": "subscribe",
        "sessionId": session_id,
    });
    write_half
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    write_half.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
        .await
        .expect("snapshot timeout")
        .expect("read snapshot");
    let snapshot: Value = serde_json::from_str(&line).expect("parse snapshot JSON");
    assert_eq!(snapshot["t"], "acp.requests.snapshot");
    (reader, write_half, snapshot)
}

async fn read_event(reader: &mut BufReader<tokio::io::ReadHalf<UnixStream>>) -> Value {
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
        .await
        .expect("event timeout")
        .expect("read event");
    serde_json::from_str(&line).expect("parse event JSON")
}

#[tokio::test]
async fn single_select_1_of_1_accept_writes_digit_and_settles_by_lens() {
    let dir = temp_state_dir("single-accept");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    let mut tracker = new_tracker(broker.clone(), "s_ask_single", surface.clone());

    let (mut lens_in, _lens_out, snap) = subscribe_lens(server.endpoint(), "s_ask_single").await;
    assert_eq!(snap["items"].as_array().unwrap().len(), 0);

    // Repeated polls on unchanged screen emit ONCE and write ZERO PTY bytes.
    tracker.poll_once().await;
    tracker.poll_once().await;
    assert!(surface.take_writes().is_empty());

    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "elicitation/create");
    assert_eq!(open_ev["harness"], "agy");
    assert_eq!(open_ev["params"]["mode"], "form");
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    let acp_rpc = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "elicitation/create",
        "params": open_ev["params"],
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_rpc).unwrap())
        .expect("must emit valid standard ACP v1 elicitation/create");

    // Record-first body-free invariant.
    let records = broker.read_hook_records().unwrap();
    assert_eq!(records.len(), 1);
    assert!(!serde_json::to_string(&records)
        .unwrap()
        .contains("SECRET_ENV_Q"));

    // Invalid reply (unknown option) fails closed BEFORE WriteIntended with 0 PTY bytes and
    // leaves the request open for a valid retry.
    let invalid = broker
        .respond_from_lens(
            "s_ask_single",
            &request_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_single".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "bogus-env" })),
            },
        )
        .await;
    assert!(matches!(invalid, DecisionReplyResult::Invalid(_)));
    assert!(surface.take_writes().is_empty());
    assert_eq!(broker.open_pending_for_session("s_ask_single").len(), 1);

    // Valid accept for option 2 (`production`) -> writes digit `2` and settles by Lens.
    let reply = broker
        .respond_from_lens(
            "s_ask_single",
            &request_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_single".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "production" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.resolved_by, "lens");
            assert_eq!(ok.selected_option_id.as_deref(), Some("accept"));
        }
        other => panic!("expected Settled, got {other:?}"),
    }
    assert_eq!(surface.take_writes(), vec![b"2".to_vec()]);

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "settled");
    assert_eq!(settled_ev["resolvedBy"], "lens");

    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0].state,
        DecisionLifecycleState::ResponseWrittenLocally
    );

    server.shutdown().await;
}

#[tokio::test]
async fn multi_select_1_of_2_advances_to_2_of_2_and_completes_both_pages() {
    let dir = temp_state_dir("multi-2pages");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    surface.set_on_write(|bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
    });
    let mut tracker = new_tracker(broker.clone(), "s_ask_multi", surface.clone());

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), "s_ask_multi").await;

    tracker.poll_once().await;
    let first_event = read_event(&mut lens_in).await;
    assert_eq!(first_event["method"], "elicitation/create");
    assert_eq!(
        first_event["params"]["requestedSchema"]["title"],
        "Question 1/2"
    );
    let req1 = first_event["requestId"].as_str().unwrap().to_string();

    // Accept page 1/2 with options 1 and 3 -> writes '1', '3', '\r'.
    let reply1 = broker
        .respond_from_lens(
            "s_ask_multi",
            &req1,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_multi".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Smoke", "Lint"] })),
            },
        )
        .await;
    assert!(matches!(reply1, DecisionReplyResult::Settled(_)));
    assert_eq!(
        surface.take_writes(),
        vec![b"1".to_vec(), b"3".to_vec(), b"\r".to_vec()]
    );
    let settled1 = read_event(&mut lens_in).await;
    assert_eq!(settled1["requestId"], req1);
    assert_eq!(settled1["state"], "settled");

    // Screen advances to page 2/2 -> tracker opens a brand-new card for 2/2.
    surface.set_screen(ASK_SINGLE_2_OF_2);
    tracker.poll_once().await;
    let second_event = read_event(&mut lens_in).await;
    assert_eq!(second_event["method"], "elicitation/create");
    assert_eq!(
        second_event["params"]["requestedSchema"]["title"],
        "Question 2/2"
    );
    let req2 = second_event["requestId"].as_str().unwrap().to_string();
    assert_ne!(req1, req2);

    let reply2 = broker
        .respond_from_lens(
            "s_ask_multi",
            &req2,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_multi".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "Yes" })),
            },
        )
        .await;
    assert!(matches!(reply2, DecisionReplyResult::Settled(_)));
    assert_eq!(surface.take_writes(), vec![b"1".to_vec()]);

    server.shutdown().await;
}

#[tokio::test]
async fn write_in_accept_waits_for_editing_mode_and_writes_utf8_then_enter() {
    let dir = temp_state_dir("write-in-ok");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    // Simulate `agy 1.5.18` transitioning to empty `Your answer:`, echoing the exact written
    // UTF-8 text into `  > <text>`, and clearing to idle upon `\r`.
    surface.set_on_write(|bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
    });
    let mut tracker = new_tracker(broker.clone(), "s_ask_writein", surface.clone());

    tracker.poll_once().await;
    let pending = broker.open_pending_for_session("s_ask_writein");
    assert_eq!(pending.len(), 1);
    let req_id = pending[0].request_id.clone();

    let reply = broker
        .respond_from_lens(
            "s_ask_writein",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_writein".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "canary-eu-SECRET_TEXT" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.resolved_by, "lens");
        }
        other => panic!("expected Settled, got {other:?}"),
    }

    assert_eq!(
        surface.take_writes(),
        vec![
            b"3".to_vec(),
            b"canary-eu-SECRET_TEXT".to_vec(),
            b"\r".to_vec(),
        ]
    );

    // Body-free invariant: custom answer never appears in audit log.
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0].state,
        DecisionLifecycleState::ResponseWrittenLocally
    );
    assert!(!serde_json::to_string(&audits)
        .unwrap()
        .contains("SECRET_TEXT"));
}

#[tokio::test]
async fn write_in_fails_closed_when_editing_mode_is_never_reached_writing_zero_free_text() {
    let dir = temp_state_dir("write-in-timeout");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    // Mock surface NEVER transitions to `Your answer:` even after `'3'` is sent!
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    let mut tracker = new_tracker(broker.clone(), "s_ask_no_edit", surface.clone());

    tracker.poll_once().await;
    let pending = broker.open_pending_for_session("s_ask_no_edit");
    assert_eq!(pending.len(), 1);
    let req_id = pending[0].request_id.clone();

    let reply = broker
        .respond_from_lens(
            "s_ask_no_edit",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_no_edit".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "DO_NOT_TYPE_INTO_PTY" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "WaitForEditingMode timeout must settle honestly as delivery_unknown"
            );
        }
        other => panic!("expected delivery_unknown Settled, got {other:?}"),
    }

    // ONLY the write-in trigger `'3'` was sent; ZERO free-text bytes and ZERO `\r` were written!
    let writes = surface.take_writes();
    assert_eq!(writes, vec![b"3".to_vec()]);
    assert!(
        !writes
            .iter()
            .any(|w| String::from_utf8_lossy(w).contains("DO_NOT_TYPE_INTO_PTY")),
        "free-text MUST NEVER be written when editing mode is not confirmed"
    );

    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);
}

#[tokio::test]
async fn decline_and_cancel_write_escape_byte() {
    let dir = temp_state_dir("decline-cancel");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    let mut tracker = new_tracker(broker.clone(), "s_ask_esc", surface.clone());

    // 1. Decline -> 0x1b.
    tracker.poll_once().await;
    let req1 = broker.open_pending_for_session("s_ask_esc")[0]
        .request_id
        .clone();
    let r1 = broker
        .respond_from_lens(
            "s_ask_esc",
            &req1,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_esc".to_string(),
                action: "decline".to_string(),
                content: None,
            },
        )
        .await;
    assert!(matches!(r1, DecisionReplyResult::Settled(_)));
    assert_eq!(surface.take_writes(), vec![vec![0x1b]]);

    // 2. Cancel on a second question -> 0x1b.
    surface.set_screen(ASK_SINGLE_2_OF_2);
    tracker.poll_once().await;
    let req2 = broker.open_pending_for_session("s_ask_esc")[0]
        .request_id
        .clone();
    let r2 = broker
        .respond_from_lens(
            "s_ask_esc",
            &req2,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_esc".to_string(),
                action: "cancel".to_string(),
                content: None,
            },
        )
        .await;
    assert!(matches!(r2, DecisionReplyResult::Settled(_)));
    assert_eq!(surface.take_writes(), vec![vec![0x1b]]);
}

#[tokio::test]
async fn tui_first_cursor_move_editing_and_dismissal_settle_by_tui_with_zero_pty_bytes() {
    let dir = temp_state_dir("tui-first");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    let mut tracker = new_tracker(broker.clone(), "s_ask_tui", surface.clone());

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), "s_ask_tui").await;

    // Case A: User moves cursor to option 2 in TUI -> tracker dismisses (`resolvedBy: "tui"`).
    tracker.poll_once().await;
    let first_event = read_event(&mut lens_in).await;
    let req1 = first_event["requestId"].as_str().unwrap().to_string();

    let cursor_moved = ASK_SINGLE_1_OF_1
        .replace("> 1. staging", "  1. staging")
        .replace("  2. production", "> 2. production");
    surface.set_screen(&cursor_moved);
    tracker.poll_once().await;

    let dismissed1 = read_event(&mut lens_in).await;
    assert_eq!(dismissed1["requestId"], req1);
    assert_eq!(dismissed1["state"], "dismissed");
    assert_eq!(dismissed1["resolvedBy"], "tui");

    // Late Lens POST returns AlreadySettled (409) with 0 PTY bytes!
    let late = broker
        .respond_from_lens(
            "s_ask_tui",
            &req1,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_tui".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "staging" })),
            },
        )
        .await;
    match late {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.error, "already_settled");
            assert_eq!(conflict.state, "dismissed");
            assert_eq!(conflict.resolved_by, "tui");
        }
        other => panic!("expected AlreadySettled, got {other:?}"),
    }
    assert!(surface.take_writes().is_empty());

    // Case B: User enters `Your answer:` editing mode in TUI -> tracker dismisses (`resolvedBy: "tui"`).
    surface.set_screen(ASK_SINGLE_1_OF_1);
    tracker.poll_once().await;
    let second_event = read_event(&mut lens_in).await;
    let req2 = second_event["requestId"].as_str().unwrap().to_string();

    surface.set_screen(ASK_SINGLE_1_OF_1_EDITING);
    tracker.poll_once().await;
    let dismissed2 = read_event(&mut lens_in).await;
    assert_eq!(dismissed2["requestId"], req2);
    assert_eq!(dismissed2["state"], "dismissed");
    assert_eq!(dismissed2["resolvedBy"], "tui");
    assert!(surface.take_writes().is_empty());

    // Case C: Pre-write drift refusal (screen changes to idle BEFORE tracker polls) -> 0 PTY bytes!
    surface.set_screen(ASK_SINGLE_1_OF_1);
    tracker.poll_once().await;
    let third_event = read_event(&mut lens_in).await;
    let req3 = third_event["requestId"].as_str().unwrap().to_string();

    surface.set_screen(IDLE_COMPOSER_SCREEN);
    let drifted = broker
        .respond_from_lens(
            "s_ask_tui",
            &req3,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_tui".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "staging" })),
            },
        )
        .await;
    match drifted {
        DecisionReplyResult::AlreadySettled(conflict) => {
            assert_eq!(conflict.error, "already_settled");
            assert_eq!(conflict.state, "dismissed");
            assert_eq!(conflict.resolved_by, "tui");
        }
        other => panic!("expected pre-write drift refusal AlreadySettled, got {other:?}"),
    }
    assert!(surface.take_writes().is_empty());

    server.shutdown().await;
}

#[tokio::test]
async fn restart_reattaches_matching_ask_question_elicitation_and_delivers_answer() {
    let dir = temp_state_dir("reattach");
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);

    // Boot 1: detect and persist open `elicitation/create` pending request.
    let original_req_id = {
        let broker1 = HookDecisionBroker::open(dir.path()).unwrap();
        let mut tracker1 = new_tracker(broker1.clone(), "s_ask_reattach", surface.clone());
        tracker1.poll_once().await;
        let open = broker1.open_pending_for_session("s_ask_reattach");
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].method, "elicitation/create");
        open[0].request_id.clone()
    };

    // Boot 2: reload broker (Detached), then tracker polls same unchanged screen -> reattaches
    // EXACT same `request_id` without opening a duplicate, and Lens reply delivers digit `'1'`.
    let broker2 = HookDecisionBroker::open(dir.path()).unwrap();
    let mut tracker2 = new_tracker(broker2.clone(), "s_ask_reattach", surface.clone());
    tracker2.poll_once().await;

    let open2 = broker2.open_pending_for_session("s_ask_reattach");
    assert_eq!(open2.len(), 1);
    assert_eq!(open2[0].request_id, original_req_id);

    let reply = broker2
        .respond_from_lens(
            "s_ask_reattach",
            &original_req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_reattach".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "staging" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.request_id, original_req_id);
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.resolved_by, "lens");
        }
        other => panic!("expected Settled after reattach, got {other:?}"),
    }
    assert_eq!(surface.take_writes(), vec![b"1".to_vec()]);
}

#[tokio::test]
async fn single_select_ten_or_more_options_verifies_cursor_fence_and_submits() {
    let dir = temp_state_dir("single-ge10");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(&build_many_options_screen(12, false));
    surface.set_on_write(|bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
    });
    let mut tracker = new_tracker(broker.clone(), "s_ask_ge10", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_ask_ge10")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_ask_ge10",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_ge10".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "Shard 11" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.resolved_by, "lens");
        }
        other => panic!("expected Settled for >=10 single-select, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"\x1b[B".repeat(10), b"\r".to_vec()]
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0].state,
        DecisionLifecycleState::ResponseWrittenLocally
    );
}

#[tokio::test]
async fn multi_select_ten_or_more_options_verifies_intermediate_fences_and_submits() {
    let dir = temp_state_dir("multi-ge10");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(&build_many_options_screen(12, true));
    surface.set_on_write(|bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
    });
    let mut tracker = new_tracker(broker.clone(), "s_ask_mge10", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_ask_mge10")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_ask_mge10",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_mge10".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Shard 2", "Shard 11"] })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.resolved_by, "lens");
        }
        other => panic!("expected Settled for >=10 multi-select, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![
            b"2".to_vec(),
            b"\x1b[B".repeat(9),
            b" ".to_vec(),
            b"\r".to_vec(),
        ]
    );
}

#[tokio::test]
async fn multi_select_with_write_in_preserves_checked_fence_through_editing_and_submits() {
    let dir = temp_state_dir("multi-writein-ok");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    surface.set_on_write(|bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
    });
    let mut tracker = new_tracker(broker.clone(), "s_ask_mwi", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_ask_mwi")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_ask_mwi",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_ask_mwi".to_string(),
                action: "accept".to_string(),
                content: Some(json!({
                    "question_0": ["Unit tests"],
                    "question_0_other": "Soak test"
                })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.resolved_by, "lens");
        }
        other => panic!("expected Settled for multi-select + write-in, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![
            b"2".to_vec(),
            b"4".to_vec(),
            b"Soak test".to_vec(),
            b"\r".to_vec(),
        ]
    );
}

#[tokio::test]
async fn multi_select_replacement_after_first_digit_to_other_question_aborts_without_trailing_keys()
{
    let dir = temp_state_dir("r1-multi-replace-q");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    // Replace the screen with a different question immediately after digit '1'.
    surface.set_on_write(|bytes, screen| {
        if bytes == b"1" {
            *screen.lock().unwrap() = ASK_SINGLE_2_OF_2.to_string();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_multi_q", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_multi_q")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_multi_q",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_multi_q".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "mid-plan replacement must settle uncertain (delivery_unknown), never clean settled"
            );
        }
        other => panic!("expected delivery_unknown Settled, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"1".to_vec()],
        "replacement after digit '1' MUST receive ZERO '3' or CR bytes"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);

    // No auto-retry: second attempt returns AlreadySettled with 0 writes.
    let retry = broker
        .respond_from_lens(
            "s_r1_multi_q",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_multi_q".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
            },
        )
        .await;
    assert!(matches!(retry, DecisionReplyResult::AlreadySettled(_)));
    assert!(surface.take_writes().is_empty());
}

#[tokio::test]
async fn multi_select_replacement_after_first_digit_to_composer_aborts_without_trailing_keys() {
    let dir = temp_state_dir("r1-multi-replace-c");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    surface.set_on_write(|bytes, screen| {
        if bytes == b"1" {
            *screen.lock().unwrap() = IDLE_COMPOSER_SCREEN.to_string();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_multi_c", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_multi_c")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_multi_c",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_multi_c".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
        other => panic!("expected delivery_unknown Settled, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"1".to_vec()],
        "idle composer replacement after digit '1' MUST receive ZERO '3' or CR bytes"
    );
}

#[tokio::test]
async fn multi_select_human_edit_during_pause_aborts_before_next_toggle() {
    let dir = temp_state_dir("r1-multi-human");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    let surface_bg = surface.clone();
    // Digit '1' legitimately checks [x] 1; then a human toggles option 2 during the 25ms pause.
    surface.set_on_write(move |bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
        if bytes == b"1" {
            let surf = surface_bg.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let mut cur = surf.screen.lock().unwrap();
                *cur = simulate_agy_ask_key(&cur, b"2");
            });
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_human", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_human")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_human",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_human".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
        other => panic!("expected delivery_unknown Settled on human edit, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"1".to_vec()],
        "human toggle during 25ms pause MUST abort before writing '3' or CR"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);
}

#[tokio::test]
async fn write_in_replacement_after_text_aborts_without_enter() {
    let dir = temp_state_dir("r1-writein-replace");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    surface.set_on_write(|bytes, screen| {
        if bytes == b"3" {
            *screen.lock().unwrap() = ASK_SINGLE_1_OF_1_EDITING.to_string();
        } else if bytes == b"custom-answer" {
            *screen.lock().unwrap() = IDLE_COMPOSER_SCREEN.to_string();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_writein", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_writein")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_writein",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_writein".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "replacement after write-in text must settle delivery_unknown"
            );
        }
        other => panic!("expected delivery_unknown Settled, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec(), b"custom-answer".to_vec()],
        "replacement after write-in text MUST receive ZERO CR bytes"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);

    // No auto-retry after partial write.
    let retry = broker
        .respond_from_lens(
            "s_r1_writein",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_writein".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    assert!(matches!(retry, DecisionReplyResult::AlreadySettled(_)));
    assert!(surface.take_writes().is_empty());
}

#[tokio::test]
async fn write_in_editing_different_target_before_free_text_aborts_without_text_or_enter() {
    let dir = temp_state_dir("r1-edit-diff-text");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    // Trigger '3' transitions into editing mode of a DIFFERENT question (2/2).
    surface.set_on_write(|bytes, screen| {
        if bytes == b"3" {
            *screen.lock().unwrap() = ASK_SINGLE_2_OF_2_EDITING.to_string();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_edit_text", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_edit_text")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_edit_text",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_edit_text".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "DO_NOT_TYPE_INTO_OTHER_Q" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
        other => panic!("expected delivery_unknown Settled, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec()],
        "different question in editing mode before free text MUST receive ZERO text and ZERO CR"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);
}

#[tokio::test]
async fn write_in_editing_different_target_before_enter_aborts_without_enter() {
    let dir = temp_state_dir("r1-edit-diff-enter");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    surface.set_on_write(|bytes, screen| {
        if bytes == b"3" {
            *screen.lock().unwrap() = ASK_SINGLE_1_OF_1_EDITING.to_string();
        } else if bytes == b"custom-answer" {
            *screen.lock().unwrap() = ASK_SINGLE_2_OF_2_EDITING.to_string();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_edit_diff", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_edit_diff")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_edit_diff",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_edit_diff".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
        other => panic!("expected delivery_unknown Settled, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec(), b"custom-answer".to_vec()],
        "different question in editing mode before Enter MUST receive ZERO CR bytes"
    );
}

#[tokio::test]
async fn write_in_exiting_editing_mode_before_enter_aborts_without_enter() {
    let dir = temp_state_dir("r1-exit-edit");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    surface.set_on_write(|bytes, screen| {
        if bytes == b"3" {
            *screen.lock().unwrap() = ASK_SINGLE_1_OF_1_EDITING.to_string();
        } else if bytes == b"custom-answer" {
            // Human pressed Esc back out of editing mode onto the option menu.
            *screen.lock().unwrap() = ASK_SINGLE_1_OF_1.to_string();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_exit_edit", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_exit_edit")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_exit_edit",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_exit_edit".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
        other => panic!("expected delivery_unknown Settled, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec(), b"custom-answer".to_vec()],
        "exiting editing mode before Enter MUST receive ZERO CR bytes"
    );
}

#[tokio::test]
async fn single_select_ge10_cursor_drift_aborts_without_enter() {
    let dir = temp_state_dir("r1-ge10-drift");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(&build_many_options_screen(12, false));
    // Simulate a dropped arrow / human up-arrow so cursor lands on option 10 instead of 11.
    surface.set_on_write(|bytes, screen| {
        if bytes.starts_with(b"\x1b[B") {
            let mut s = screen.lock().unwrap();
            *s = simulate_agy_ask_key(&s, &b"\x1b[B".repeat(9));
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_ge10", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_ge10")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_ge10",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_ge10".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": "Shard 11" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
        other => panic!("expected delivery_unknown Settled on cursor drift, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"\x1b[B".repeat(10)],
        "wrong focused option after arrows MUST abort with ZERO CR bytes"
    );
}

#[tokio::test]
async fn deadline_expiry_during_paused_multi_select_plan_aborts_without_trailing_keys() {
    let dir = temp_state_dir("r1-expire-pause");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    // Generous 500ms budget so initial open + Phase 1..4 fsync never expire prematurely under I/O.
    let mut tracker =
        new_tracker(broker.clone(), "s_r1_expire", surface.clone()).with_deadline_ms(500);

    tracker.poll_once().await;
    let pending = broker.open_pending_for_session("s_r1_expire");
    assert_eq!(pending.len(), 1);
    let req_id = pending[0].request_id.clone();
    let deadline_at_ms = pending[0].deadline_at_ms.expect("explicit deadline");

    // Digit '1' legitimately updates [x] 1, then advances wall clock to 10ms before
    // `deadline_at_ms` so WaitForState passes and the subsequent 25ms PauseMs hits deadline expiry
    // deterministically before digit '3' or CR can be written!
    surface.set_on_write(move |bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
        if bytes == b"1" {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            let remaining = deadline_at_ms.saturating_sub(now_ms);
            if remaining > 10 {
                std::thread::sleep(Duration::from_millis(remaining - 10));
            }
        }
    });

    let reply = broker
        .respond_from_lens(
            "s_r1_expire",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_expire".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
            },
        )
        .await;
    let writes = surface.take_writes();
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "expiry during paused plan must settle delivery_unknown"
            );
            assert_eq!(
                writes,
                vec![b"1".to_vec()],
                "expiry during 25ms pause after digit '1' MUST abort with ZERO '3' or CR bytes"
            );
            let audits = broker.read_audit_records().unwrap();
            assert_eq!(audits.len(), 1);
            assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);
        }
        other => panic!("expected delivery_unknown Settled on mid-plan expiry, got {other:?}"),
    }
}

#[tokio::test]
async fn tui_cancellation_during_paused_multi_select_plan_aborts_without_trailing_keys() {
    let dir = temp_state_dir("r1-cancel-pause");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    let mut tracker = new_tracker(broker.clone(), "s_r1_cancel", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_cancel")[0]
        .request_id
        .clone();

    let broker_bg = broker.clone();
    let req_id_bg = req_id.clone();
    // Digit '1' legitimately updates [x] 1, then TUI dismiss/cancellation fires during the pause!
    surface.set_on_write(move |bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
        if bytes == b"1" {
            let b = broker_bg.clone();
            let id = req_id_bg.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let _ = b.dismiss_by_tui(&id);
            });
        }
    });

    let reply = broker
        .respond_from_lens(
            "s_r1_cancel",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_cancel".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "TUI cancellation during paused plan must settle delivery_unknown"
            );
        }
        other => panic!("expected delivery_unknown Settled on cancellation, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"1".to_vec()],
        "TUI cancellation during pause after digit '1' MUST abort with ZERO '3' or CR bytes"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);
}

#[tokio::test]
async fn write_in_dirty_before_text_aborts_with_zero_utf8_and_zero_enter() {
    let dir = temp_state_dir("r1-writein-dirty");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    // Digit '3' enters editing mode on the exact same question, but a human draft is already
    // visible in `Your answer:` before Nexus writes any UTF-8 text!
    let dirty_editing = ASK_SINGLE_1_OF_1_EDITING.replace("  > \n", "  > human-draft\n");
    surface.set_on_write(move |bytes, screen| {
        if bytes == b"3" {
            *screen.lock().unwrap() = dirty_editing.clone();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_dirty", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_dirty")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_dirty",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_dirty".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "dirty pre-existing write-in text must settle delivery_unknown"
            );
        }
        other => panic!("expected delivery_unknown Settled on dirty buffer, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec()],
        "dirty Your answer: buffer MUST receive ZERO UTF-8 text and ZERO CR bytes"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);

    // No auto-retry after partial write.
    let retry = broker
        .respond_from_lens(
            "s_r1_dirty",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_dirty".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    assert!(matches!(retry, DecisionReplyResult::AlreadySettled(_)));
    assert!(surface.take_writes().is_empty());
}

#[tokio::test]
async fn write_in_edited_by_human_during_pause_before_enter_aborts_without_enter() {
    let dir = temp_state_dir("r1-writein-edited");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    let surface_bg = surface.clone();
    // Digit '3' opens empty `Your answer:`, `"custom-answer"` echoes verbatim, then during the
    // 30ms pause before `\r`, the visible text in the exact same question/focus/editing chrome
    // is replaced with `"human-replacement"` (even WITHOUT bumping human_input_seq!).
    surface.set_on_write(move |bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
        if bytes == b"custom-answer" {
            let surf = surface_bg.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let mut cur = surf.screen.lock().unwrap();
                *cur = cur.replace("  > custom-answer", "  > human-replacement");
            });
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_edited", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_edited")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_edited",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_edited".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "human replacement in Your answer: before CR must settle delivery_unknown"
            );
        }
        other => panic!("expected delivery_unknown Settled on human replacement, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec(), b"custom-answer".to_vec()],
        "same-question human replacement before CR MUST receive ZERO CR bytes"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);

    // No auto-retry after partial write.
    let retry = broker
        .respond_from_lens(
            "s_r1_edited",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_edited".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    assert!(matches!(retry, DecisionReplyResult::AlreadySettled(_)));
    assert!(surface.take_writes().is_empty());
}

#[tokio::test]
async fn write_in_stays_empty_after_utf8_aborts_without_enter() {
    let dir = temp_state_dir("r1-writein-empty-after");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    // Digit '3' opens empty `Your answer:`, but UTF-8 text is dropped / never echoes visibly!
    surface.set_on_write(|bytes, screen| {
        if bytes == b"3" {
            *screen.lock().unwrap() = ASK_SINGLE_1_OF_1_EDITING.to_string();
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_empty_after", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_empty_after")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_empty_after",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_empty_after".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "delivery_unknown",
                "empty Your answer: after UTF-8 write must settle delivery_unknown"
            );
        }
        other => panic!("expected delivery_unknown Settled when echo never appears, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec(), b"custom-answer".to_vec()],
        "unconfirmed empty Your answer: MUST receive ZERO CR bytes"
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);
}

#[tokio::test]
async fn write_in_multiline_or_truncated_echo_fails_closed_without_enter() {
    for (label, echoed_block) in [
        ("multiline", "  > custom-\n  > answer\n"),
        ("truncated", "  > ustom-answer\n"),
    ] {
        let dir = temp_state_dir(&format!("r1-writein-{label}"));
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
        let echoed_screen = ASK_SINGLE_1_OF_1_EDITING.replace("  > \n", echoed_block);
        surface.set_on_write(move |bytes, screen| {
            if bytes == b"3" {
                *screen.lock().unwrap() = ASK_SINGLE_1_OF_1_EDITING.to_string();
            } else if bytes == b"custom-answer" {
                *screen.lock().unwrap() = echoed_screen.clone();
            }
        });
        let sid = format!("s_r1_{label}");
        let mut tracker = new_tracker(broker.clone(), &sid, surface.clone());

        tracker.poll_once().await;
        let req_id = broker.open_pending_for_session(&sid)[0].request_id.clone();

        let reply = broker
            .respond_from_lens(
                &sid,
                &req_id,
                DecisionReplyPayload::Elicitation {
                    runtime_id: sid.clone(),
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0_other": "custom-answer" })),
                },
            )
            .await;
        match reply {
            DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
            other => panic!("expected delivery_unknown Settled for {label}, got {other:?}"),
        }
        assert_eq!(
            surface.take_writes(),
            vec![b"3".to_vec(), b"custom-answer".to_vec()],
            "{label} unverified write-in echo MUST receive ZERO CR bytes"
        );
    }
}

#[tokio::test]
async fn write_in_human_input_seq_bump_during_pause_aborts_without_enter() {
    let dir = temp_state_dir("r1-writein-hseq");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    let surface_bg = surface.clone();
    surface.set_on_write(move |bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
        if bytes == b"custom-answer" {
            let surf = surface_bg.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                surf.record_human_input();
            });
        }
    });
    let mut tracker = new_tracker(broker.clone(), "s_r1_hseq", surface.clone());

    tracker.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r1_hseq")[0]
        .request_id
        .clone();

    let reply = broker
        .respond_from_lens(
            "s_r1_hseq",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r1_hseq".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-answer" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
        other => panic!("expected delivery_unknown Settled on human_input_seq bump, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec(), b"custom-answer".to_vec()],
        "attached human input generation change during pause MUST abort with ZERO CR bytes"
    );
}

#[tokio::test]
async fn concurrent_tracker_poll_during_owned_multi_select_plan_completes_cleanly() {
    let dir = temp_state_dir("r2-poll-multi-ok");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
    let notify_after_1 = Arc::new(tokio::sync::Notify::new());
    let notify_after_3 = Arc::new(tokio::sync::Notify::new());
    let n1 = notify_after_1.clone();
    let n3 = notify_after_3.clone();
    surface.set_on_write(move |bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
        if bytes == b"1" {
            n1.notify_one();
        } else if bytes == b"3" {
            n3.notify_one();
        }
    });

    let tracker = Arc::new(tokio::sync::Mutex::new(new_tracker(
        broker.clone(),
        "s_r2_multi",
        surface.clone(),
    )));
    tracker.lock().await.poll_once().await;
    let req_id = broker.open_pending_for_session("s_r2_multi")[0]
        .request_id
        .clone();

    let polls_completed = Arc::new(AtomicUsize::new(0));
    let polls_bg = polls_completed.clone();
    let tracker_bg = tracker.clone();
    let surface_bg = surface.clone();
    let poller = tokio::spawn(async move {
        // Poll squarely inside the 25ms pause after digit '1' legitimately checks [x] 1!
        notify_after_1.notified().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(
            surface_bg.write_count(),
            1,
            "tracker poll must run while plan is paused after digit '1'"
        );
        tracker_bg.lock().await.poll_once().await;
        polls_bg.fetch_add(1, Ordering::SeqCst);

        // Also poll inside the 25ms pause after digit '3' legitimately checks [x] 3!
        notify_after_3.notified().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(
            surface_bg.write_count(),
            2,
            "tracker poll must run while plan is paused after digit '3'"
        );
        tracker_bg.lock().await.poll_once().await;
        polls_bg.fetch_add(1, Ordering::SeqCst);
    });

    let reply = broker
        .respond_from_lens(
            "s_r2_multi",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_r2_multi".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
            },
        )
        .await;
    poller.await.expect("concurrent tracker poll task");

    assert_eq!(polls_completed.load(Ordering::SeqCst), 2);
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(
                ok.state, "settled",
                "concurrent tracker.poll_once() on owned multi-select progress MUST NOT cancel plan"
            );
            assert_eq!(ok.resolved_by, "lens");
        }
        other => panic!("expected clean Settled under concurrent tracker poll, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"1".to_vec(), b"3".to_vec(), b"\r".to_vec()]
    );
    let audits = broker.read_audit_records().unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(
        audits[0].state,
        DecisionLifecycleState::ResponseWrittenLocally
    );
}

#[tokio::test]
async fn concurrent_tracker_poll_during_owned_write_in_and_navigation_completes_cleanly() {
    // Subcase A: Write-in editing progression (empty `Your answer:` + echoed text pause).
    {
        let dir = temp_state_dir("r2-poll-writein-ok");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
        let notify_after_text = Arc::new(tokio::sync::Notify::new());
        let nt = notify_after_text.clone();
        surface.set_on_write(move |bytes, screen| {
            let mut s = screen.lock().unwrap();
            *s = simulate_agy_ask_key(&s, bytes);
            if bytes == b"custom-answer" {
                nt.notify_one();
            }
        });
        let tracker = Arc::new(tokio::sync::Mutex::new(new_tracker(
            broker.clone(),
            "s_r2_wi",
            surface.clone(),
        )));
        tracker.lock().await.poll_once().await;
        let req_id = broker.open_pending_for_session("s_r2_wi")[0]
            .request_id
            .clone();

        let tracker_bg = tracker.clone();
        let surface_bg = surface.clone();
        let poller = tokio::spawn(async move {
            notify_after_text.notified().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert_eq!(surface_bg.write_count(), 2);
            tracker_bg.lock().await.poll_once().await;
        });

        let reply = broker
            .respond_from_lens(
                "s_r2_wi",
                &req_id,
                DecisionReplyPayload::Elicitation {
                    runtime_id: "s_r2_wi".to_string(),
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0_other": "custom-answer" })),
                },
            )
            .await;
        poller.await.expect("write-in concurrent tracker poll");

        match reply {
            DecisionReplyResult::Settled(ok) => {
                assert_eq!(ok.state, "settled");
                assert_eq!(ok.resolved_by, "lens");
            }
            other => panic!("expected clean Settled during write-in poll, got {other:?}"),
        }
        assert_eq!(
            surface.take_writes(),
            vec![b"3".to_vec(), b"custom-answer".to_vec(), b"\r".to_vec()]
        );
    }

    // Subcase B: >= 10 option Down-arrow navigation pause before `\r`.
    {
        let dir = temp_state_dir("r2-poll-nav-ok");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAskSurface::new(&build_many_options_screen(12, false));
        let notify_after_arrows = Arc::new(tokio::sync::Notify::new());
        let na = notify_after_arrows.clone();
        surface.set_on_write(move |bytes, screen| {
            let mut s = screen.lock().unwrap();
            *s = simulate_agy_ask_key(&s, bytes);
            if bytes.starts_with(b"\x1b[B") {
                na.notify_one();
            }
        });
        let tracker = Arc::new(tokio::sync::Mutex::new(new_tracker(
            broker.clone(),
            "s_r2_nav",
            surface.clone(),
        )));
        tracker.lock().await.poll_once().await;
        let req_id = broker.open_pending_for_session("s_r2_nav")[0]
            .request_id
            .clone();

        let tracker_bg = tracker.clone();
        let surface_bg = surface.clone();
        let poller = tokio::spawn(async move {
            notify_after_arrows.notified().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert_eq!(surface_bg.write_count(), 1);
            tracker_bg.lock().await.poll_once().await;
        });

        let reply = broker
            .respond_from_lens(
                "s_r2_nav",
                &req_id,
                DecisionReplyPayload::Elicitation {
                    runtime_id: "s_r2_nav".to_string(),
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0": "Shard 11" })),
                },
            )
            .await;
        poller.await.expect("navigation concurrent tracker poll");

        match reply {
            DecisionReplyResult::Settled(ok) => {
                assert_eq!(ok.state, "settled");
                assert_eq!(ok.resolved_by, "lens");
            }
            other => panic!("expected clean Settled during navigation poll, got {other:?}"),
        }
        assert_eq!(
            surface.take_writes(),
            vec![b"\x1b[B".repeat(10), b"\r".to_vec()]
        );
    }
}

#[tokio::test]
async fn concurrent_tracker_poll_cancels_plan_on_true_human_drift_during_pause() {
    // Subcase A: Human checks unexpected option '2' during multi-select 1+3 pause -> tracker
    // poll MUST call dismiss_by_tui and cancel the plan with ZERO '3' or CR written!
    {
        let dir = temp_state_dir("r2-poll-drift-multi");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAskSurface::new(ASK_MULTI_1_OF_2);
        let notify_after_1 = Arc::new(tokio::sync::Notify::new());
        let n1 = notify_after_1.clone();
        surface.set_on_write(move |bytes, screen| {
            let mut s = screen.lock().unwrap();
            *s = simulate_agy_ask_key(&s, bytes);
            if bytes == b"1" {
                n1.notify_one();
            }
        });
        let tracker = Arc::new(tokio::sync::Mutex::new(new_tracker(
            broker.clone(),
            "s_r2_drift_m",
            surface.clone(),
        )));
        tracker.lock().await.poll_once().await;
        let req_id = broker.open_pending_for_session("s_r2_drift_m")[0]
            .request_id
            .clone();

        let tracker_bg = tracker.clone();
        let surface_bg = surface.clone();
        let poller = tokio::spawn(async move {
            notify_after_1.notified().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            {
                let mut cur = surface_bg.screen.lock().unwrap();
                *cur = simulate_agy_ask_key(&cur, b"2");
            }
            assert_eq!(surface_bg.write_count(), 1);
            tracker_bg.lock().await.poll_once().await;
        });

        let reply = broker
            .respond_from_lens(
                "s_r2_drift_m",
                &req_id,
                DecisionReplyPayload::Elicitation {
                    runtime_id: "s_r2_drift_m".to_string(),
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0": ["Lint", "Smoke"] })),
                },
            )
            .await;
        poller.await.expect("drift multi tracker poll");

        match reply {
            DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
            other => panic!("expected delivery_unknown Settled on tracker drift, got {other:?}"),
        }
        assert_eq!(
            surface.take_writes(),
            vec![b"1".to_vec()],
            "human toggle drift observed by tracker.poll_once MUST cancel plan before '3' or CR"
        );
    }

    // Subcase B: Human replaces write-in text with unexpected text during 30ms pause before CR ->
    // tracker poll MUST call dismiss_by_tui and cancel the plan with ZERO CR written!
    {
        let dir = temp_state_dir("r2-poll-drift-wi");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
        let notify_after_text = Arc::new(tokio::sync::Notify::new());
        let nt = notify_after_text.clone();
        surface.set_on_write(move |bytes, screen| {
            let mut s = screen.lock().unwrap();
            *s = simulate_agy_ask_key(&s, bytes);
            if bytes == b"custom-answer" {
                nt.notify_one();
            }
        });
        let tracker = Arc::new(tokio::sync::Mutex::new(new_tracker(
            broker.clone(),
            "s_r2_drift_wi",
            surface.clone(),
        )));
        tracker.lock().await.poll_once().await;
        let req_id = broker.open_pending_for_session("s_r2_drift_wi")[0]
            .request_id
            .clone();

        let tracker_bg = tracker.clone();
        let surface_bg = surface.clone();
        let poller = tokio::spawn(async move {
            notify_after_text.notified().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            {
                let mut cur = surface_bg.screen.lock().unwrap();
                *cur = cur.replace("  > custom-answer", "  > human-replacement");
            }
            assert_eq!(surface_bg.write_count(), 2);
            tracker_bg.lock().await.poll_once().await;
        });

        let reply = broker
            .respond_from_lens(
                "s_r2_drift_wi",
                &req_id,
                DecisionReplyPayload::Elicitation {
                    runtime_id: "s_r2_drift_wi".to_string(),
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0_other": "custom-answer" })),
                },
            )
            .await;
        poller.await.expect("drift write-in tracker poll");

        match reply {
            DecisionReplyResult::Settled(ok) => assert_eq!(ok.state, "delivery_unknown"),
            other => panic!("expected delivery_unknown Settled on write-in drift, got {other:?}"),
        }
        assert_eq!(
            surface.take_writes(),
            vec![b"3".to_vec(), b"custom-answer".to_vec()],
            "human write-in replacement observed by tracker.poll_once MUST cancel plan before CR"
        );
    }
}

#[tokio::test]
async fn captured_120x40_four_blank_edit_area_submits_cleanly_and_blocks_wrapped_or_ambiguous_input(
) {
    const CAPTURED_PREFIX: &str = concat!(
        "\n",
        "      ▄▀▀▄\n",
        "     ▀▀▀▀▀▀\n",
        "    ▀▀▀▀▀▀▀▀\n",
        "   ▄▀▀    ▀▀▄\n",
        "  ▄▀▀      ▀▀▄\n",
        "\n",
        "  Antigravity CLI 1.5.18\n",
        "  user@example.com (Google AI Ultra)\n",
        "  Gemini 4 Neon (High)\n",
        "  /tmp/t118-agy-ask-question-e2e/nexus-home/agents/a_s_00000000000000000000000000000002/sessions/s_000000000000000000000\n",
        "\n",
        "────────────────────────────────────────────────────────────\n",
        "> Call your ask_question tool right now with exactly 1 single-select question (is_multi_select: false), question\n",
        "  \"Choose a number or custom text\", and exact options [\"One\", \"Two\"] verbatim (do not add \"(Recommended)\" or\n",
        "  numbering). After the user answers, immediately reply with ONLY the exact line T118_ASK_OTHER_RESULT:<chosen_answer>\n",
        "  and nothing else.\n",
        "\n",
        "? Choose a number or custom text\n",
        "\n",
        "Question\n",
        "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n",
        "\n",
        "Question 1/1: Choose a number or custom text\n",
        "\n",
    );

    const CAPTURED_PRISTINE: &str = concat!(
        "> 1. One\n",
        "  2. Two\n",
        "  3. Write-in...\n",
        "\n",
        "  ↑/↓ Navigate · enter Select · esc Skip\n",
        "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
        "\n",
        "\n",
        "\n",
        "\n",
    );

    let make_editing = |edit_rows: &str| -> String {
        format!(
            "{CAPTURED_PREFIX}{}{edit_rows}{}",
            concat!(
                "  1. One\n",
                "  2. Two\n",
                "> 3. Write-in...\n",
                "\n",
                "  Your answer:\n",
            ),
            concat!(
                "  enter Submit · esc Back\n",
                "esc to cancel                                                                        accept-edits · Gemini 4 Neon · high\n",
                "\n",
                "\n",
                "\n",
                "\n",
            )
        )
    };

    let pristine_screen = format!("{CAPTURED_PREFIX}{CAPTURED_PRISTINE}");
    let empty_4_blank_screen = make_editing("\n\n\n\n");
    let typed_screen = make_editing("  CUSTOM_E2E_42\n\n\n\n");
    let wrapped_screen = make_editing("  CUSTOM_E2E_\n  42\n\n\n");
    let ambiguous_screen = make_editing("  CUSTOM_E2E_42\n\n  warning: unexpected status\n\n");

    // Subcase A (positive): Captured 4-blank-line `EditArea` -> typed `CUSTOM_E2E_42` submits cleanly.
    {
        let dir = temp_state_dir("r4-4blank-ok");
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let surface = MockAskSurface::new(&pristine_screen);
        let empty_clone = empty_4_blank_screen.clone();
        let typed_clone = typed_screen.clone();
        surface.set_on_write(move |bytes, screen| {
            let mut s = screen.lock().unwrap();
            if bytes == b"3" {
                *s = empty_clone.clone();
            } else if bytes == b"CUSTOM_E2E_42" {
                *s = typed_clone.clone();
            } else if bytes == b"\r" {
                *s = IDLE_COMPOSER_SCREEN.to_string();
            }
        });
        let mut tracker = new_tracker(broker.clone(), "s_r4_ok", surface.clone());
        tracker.poll_once().await;
        let req_id = broker.open_pending_for_session("s_r4_ok")[0]
            .request_id
            .clone();

        let reply = broker
            .respond_from_lens(
                "s_r4_ok",
                &req_id,
                DecisionReplyPayload::Elicitation {
                    runtime_id: "s_r4_ok".to_string(),
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0_other": "CUSTOM_E2E_42" })),
                },
            )
            .await;
        match reply {
            DecisionReplyResult::Settled(ok) => {
                assert_eq!(ok.state, "settled");
                assert_eq!(ok.resolved_by, "lens");
            }
            other => panic!("expected clean Settled on 4-blank-line EditArea, got {other:?}"),
        }
        assert_eq!(
            surface.take_writes(),
            vec![b"3".to_vec(), b"CUSTOM_E2E_42".to_vec(), b"\r".to_vec()]
        );
    }

    // Subcases B & C (negative controls): wrapped multi-line or unrelated/ambiguous row inside
    // the 4-blank edit area MUST send ZERO `\r` bytes and settle honestly as `delivery_unknown`!
    for (label, bad_after_type) in [("wrapped", wrapped_screen), ("ambiguous", ambiguous_screen)] {
        let dir = temp_state_dir(&format!("r4-4blank-{label}"));
        let broker = HookDecisionBroker::open(dir.path()).unwrap();
        let session_id = format!("s_r4_{label}");
        let surface = MockAskSurface::new(&pristine_screen);
        let empty_clone = empty_4_blank_screen.clone();
        surface.set_on_write(move |bytes, screen| {
            let mut s = screen.lock().unwrap();
            if bytes == b"3" {
                *s = empty_clone.clone();
            } else if bytes == b"CUSTOM_E2E_42" {
                *s = bad_after_type.clone();
            }
        });
        let mut tracker = new_tracker(broker.clone(), &session_id, surface.clone());
        tracker.poll_once().await;
        let req_id = broker.open_pending_for_session(&session_id)[0]
            .request_id
            .clone();

        let reply = broker
            .respond_from_lens(
                &session_id,
                &req_id,
                DecisionReplyPayload::Elicitation {
                    runtime_id: session_id.clone(),
                    action: "accept".to_string(),
                    content: Some(json!({ "question_0_other": "CUSTOM_E2E_42" })),
                },
            )
            .await;
        match reply {
            DecisionReplyResult::Settled(ok) => assert_eq!(
                ok.state, "delivery_unknown",
                "{label}: must fail closed as delivery_unknown"
            ),
            other => panic!("{label}: expected delivery_unknown Settled, got {other:?}"),
        }
        let writes = surface.take_writes();
        assert_eq!(
            writes,
            vec![b"3".to_vec(), b"CUSTOM_E2E_42".to_vec()],
            "{label}: ZERO CR submit bytes may be written when 4-blank EditArea is wrapped/ambiguous"
        );
        let audits = broker.read_audit_records().unwrap();
        assert_eq!(audits.len(), 1);
        assert_eq!(audits[0].state, DecisionLifecycleState::DeliveryUnknown);
    }
}

#[tokio::test]
async fn untimed_agy_ask_question_omits_deadline_survives_sweep_and_executes_write_in() {
    let dir = temp_state_dir("untimed-ask-q");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let surface = MockAskSurface::new(ASK_SINGLE_1_OF_1);
    let surface_c = surface.clone();
    surface.set_on_write(move |bytes, screen| {
        let mut s = screen.lock().unwrap();
        *s = simulate_agy_ask_key(&s, bytes);
        let _ = &surface_c;
    });
    // Default ScreenApprovalTracker::new -> untimed (`deadline_ms: None`).
    let mut tracker = new_tracker(broker.clone(), "s_untimed_q", surface.clone());

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), "s_untimed_q").await;
    tracker.poll_once().await;

    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "elicitation/create");
    assert!(open_ev["createdAtMs"].as_u64().is_some());
    assert!(open_ev.get("deadlineAtMs").is_none());
    assert!(open_ev.get("deadlineMs").is_none());
    assert_eq!(
        open_ev["params"]["requestedSchema"]["properties"]["question_0_other"]["description"],
        "Type your own answer..."
    );
    let req_id = open_ev["requestId"].as_str().unwrap().to_string();

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(broker.sweep_expired(), 0);
    assert_eq!(broker.open_pending_for_session("s_untimed_q").len(), 1);

    let reply = broker
        .respond_from_lens(
            "s_untimed_q",
            &req_id,
            DecisionReplyPayload::Elicitation {
                runtime_id: "s_untimed_q".to_string(),
                action: "accept".to_string(),
                content: Some(json!({ "question_0_other": "custom-untimed" })),
            },
        )
        .await;
    match reply {
        DecisionReplyResult::Settled(ok) => {
            assert_eq!(ok.state, "settled");
            assert_eq!(ok.resolved_by, "lens");
        }
        other => panic!("expected clean Settled on untimed ask_question, got {other:?}"),
    }
    assert_eq!(
        surface.take_writes(),
        vec![b"3".to_vec(), b"custom-untimed".to_vec(), b"\r".to_vec()]
    );
    server.shutdown().await;
}
