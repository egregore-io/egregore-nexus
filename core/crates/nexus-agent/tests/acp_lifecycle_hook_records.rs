//! Hermetic end-to-end tests for T-341 Slice C headless ACP lifecycle `session/update` +
//! session/turn boundary recording through [`AcpEngine::with_hook_record_port`].

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand};
use nexus_agent::LaunchCtx;
use nexus_contracts::HarnessId;
use nexus_harness_core::{
    AcpMapping, HarnessHookRecord, HarnessMode, HookKind, HookPortError, HookRecordPort,
    RecordReceipt, HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::json;

fn fake_acp_bin() -> String {
    env!("CARGO_BIN_EXE_fake_acp_agent").to_string()
}

struct RecordingPort {
    seq: AtomicU64,
    records: Mutex<Vec<HarnessHookRecord>>,
}

impl RecordingPort {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seq: AtomicU64::new(0),
            records: Mutex::new(Vec::new()),
        })
    }

    fn snapshot(&self) -> Vec<HarnessHookRecord> {
        self.records.lock().unwrap().clone()
    }
}

#[async_trait]
impl HookRecordPort for RecordingPort {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let occurrence_id = record.occurrence_id.clone();
        self.records.lock().unwrap().push(record);
        Ok(RecordReceipt {
            sequence: seq,
            occurrence_id,
        })
    }
}

struct DropWitness(Arc<AtomicBool>);

impl Drop for DropWitness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct HungOrFailingPort {
    hang: bool,
    calls: AtomicUsize,
    dropped: Arc<AtomicBool>,
}

impl HungOrFailingPort {
    fn new(hang: bool) -> Arc<Self> {
        Arc::new(Self {
            hang,
            calls: AtomicUsize::new(0),
            dropped: Arc::new(AtomicBool::new(false)),
        })
    }
}

#[async_trait]
impl HookRecordPort for HungOrFailingPort {
    async fn append_record(
        &self,
        _record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.hang {
            let _witness = DropWitness(self.dropped.clone());
            std::future::pending::<()>().await;
            unreachable!();
        }
        Err(HookPortError::RecordAppendFailed(
            "injected ACP lifecycle append failure".into(),
        ))
    }
}

#[tokio::test]
async fn acp_engine_records_body_free_coarse_lifecycle_and_skips_streaming_deltas() {
    let rec_port = RecordingPort::new();
    let engine = AcpEngine::for_harness(HarnessId::new("opencode").unwrap())
        .with_hook_record_port(rec_port.clone());

    let raw_updates = json!([
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "current_mode_update",
                "currentModeId": "architect"
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": []
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "plan",
                "entries": [
                    {
                        "content": "SECRET_ACP_PLAN_ENTRY_111",
                        "priority": "high",
                        "status": "in_progress"
                    }
                ]
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_secret_1",
                "title": "SECRET_ACP_TOOL_TITLE_222",
                "kind": "execute",
                "status": "in_progress",
                "rawInput": {"command": "SECRET_ACP_TOOL_ARGS_333"}
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_secret_1",
                "rawOutput": "SECRET_ACP_STREAMING_STDOUT_444"
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_secret_1",
                "status": "completed",
                "rawOutput": "SECRET_ACP_TOOL_RESULT_555"
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "usage_update",
                "used": 1234,
                "size": 200000
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "SECRET_ACP_TEXT_DELTA_666"}
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "agent_thought_chunk",
                "content": {"type": "text", "text": "SECRET_ACP_THOUGHT_DELTA_777"}
            }
        },
        {
            "sessionId": "fake-session-1",
            "update": {
                "sessionUpdate": "user_message_chunk",
                "content": {"type": "text", "text": "SECRET_ACP_USER_ECHO_888"}
            }
        }
    ]);

    let cmd = HarnessCommand {
        program: fake_acp_bin(),
        args: Vec::new(),
        cwd: None,
        env: vec![
            ("FAKE_ACP_REPLY".into(), "passthrough".into()),
            ("FAKE_ACP_RAW_MODEL_UPDATES".into(), raw_updates.to_string()),
        ],
    };

    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");
    let events = engine
        .inject_completion_observed("SECRET_ACP_PROMPT_BODY_999".to_string())
        .await
        .expect("inject turn completes");
    assert!(
        !events.is_empty(),
        "live stream events must remain unaffected by lifecycle hook recording"
    );
    engine.kill().await;

    let records = rec_port.snapshot();
    let event_names: Vec<&str> = records.iter().map(|r| r.event.as_str()).collect();

    for expected in [
        "session/opened",
        "turn/started",
        "session/update.mode_changed",
        "session/update.config_changed",
        "session/update.plan",
        "session/update.tool_call",
        "session/update.tool_call_status",
        "session/update.usage",
        "session/update.available_commands",
        "turn/completed",
    ] {
        assert!(
            event_names.contains(&expected),
            "missing expected lifecycle event `{expected}`; observed: {event_names:?}"
        );
    }

    // Status-less tool_call_update (`rawOutput` streaming only) must NOT emit a record: only the
    // 2 tool_call_update events with explicit `status` (ours + passthrough's `tc_fake_1`) emit.
    let status_updates: Vec<&HarnessHookRecord> = records
        .iter()
        .filter(|r| r.event == "session/update.tool_call_status")
        .collect();
    assert_eq!(
        status_updates.len(),
        2,
        "status-less streaming tool_call_update must be skipped; got {status_updates:?}"
    );

    // Zero per-token text/thinking/user_message_chunk records.
    for rec in &records {
        assert_eq!(rec.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(rec.harness, "opencode");
        assert_eq!(rec.mode, HarnessMode::HeadlessAcp);
        assert_eq!(rec.kind, HookKind::Listener);
        assert_eq!(rec.acp_mapping, AcpMapping::SessionUpdate);
        assert!(
            !rec.event.contains("message_chunk") && !rec.event.contains("thought_chunk"),
            "streaming token deltas must never emit hook records: {}",
            rec.event
        );
    }

    // Verify coarse metadata fields.
    let mode_rec = records
        .iter()
        .find(|r| r.event == "session/update.mode_changed")
        .unwrap();
    assert_eq!(mode_rec.payload["modeId"], "architect");

    let plan_rec = records
        .iter()
        .find(|r| r.event == "session/update.plan")
        .unwrap();
    assert_eq!(plan_rec.payload["entryCount"], 1);

    let tool_rec = records
        .iter()
        .find(|r| {
            r.event == "session/update.tool_call" && r.payload["toolCallId"] == "tc_secret_1"
        })
        .expect("tc_secret_1 tool_call record");
    assert_eq!(tool_rec.payload["toolKind"], "execute");
    assert_eq!(tool_rec.payload["status"], "in_progress");

    let completed = records
        .iter()
        .find(|r| r.event == "turn/completed")
        .unwrap();
    assert_eq!(completed.payload["reason"], "end_turn");

    // Strictly body-free: zero prompt/reply/thinking/tool-title/tool-args/tool-output/plan text.
    let all_json = serde_json::to_string(&records).unwrap();
    assert!(
        !all_json.contains("SECRET_ACP_") && !all_json.contains("Read README.md"),
        "ACP lifecycle hook records must stay strictly body-free: {all_json}"
    );
}

#[tokio::test]
async fn acp_engine_records_turn_error_without_leaking_error_message() {
    let rec_port = RecordingPort::new();
    let engine = AcpEngine::for_harness(HarnessId::new("hermes").unwrap())
        .with_hook_record_port(rec_port.clone());

    let cmd = HarnessCommand {
        program: fake_acp_bin(),
        args: Vec::new(),
        cwd: None,
        env: vec![(
            "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
            "SECRET_ACP_ERR_DETAIL_999".into(),
        )],
    };

    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn_and_initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");
    let err = engine
        .inject_completion_observed("trigger error".to_string())
        .await
        .expect_err("prompt should error");
    let _ = err;
    engine.kill().await;

    let records = rec_port.snapshot();
    let err_rec = records
        .iter()
        .find(|r| r.event == "turn/error")
        .expect("turn/error record expected on prompt failure");
    assert_eq!(err_rec.harness, "hermes");
    assert_eq!(err_rec.payload["errorKind"], "prompt_error");
    let all_json = serde_json::to_string(&records).unwrap();
    assert!(
        !all_json.contains("SECRET_ACP_ERR_DETAIL_999"),
        "turn/error record must not leak raw error text: {all_json}"
    );
}

#[tokio::test]
async fn acp_engine_lifecycle_recording_never_stalls_on_hung_or_failing_hook_record_port() {
    // Hung port: ACP turn completes promptly without stalling, and hung futures are dropped.
    let hung_port = HungOrFailingPort::new(true);
    let engine = AcpEngine::for_harness(HarnessId::new("opencode").unwrap())
        .with_hook_record_port(hung_port.clone())
        .with_lifecycle_record_timeout(Duration::from_millis(60));
    let cmd = HarnessCommand {
        program: fake_acp_bin(),
        args: Vec::new(),
        cwd: None,
        env: vec![("FAKE_ACP_REPLY".into(), "passthrough".into())],
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        engine
            .spawn_and_initialize(&cmd)
            .await
            .expect("spawn_and_initialize");
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .expect("new_session");
        let events = engine
            .inject_completion_observed("hello".to_string())
            .await
            .expect("ACP turn must complete even when HookRecordPort hangs");
        assert!(!events.is_empty());
        engine.kill().await;
    })
    .await
    .expect("hung HookRecordPort must never stall ACP turn or engine teardown");
    assert!(
        hung_port.calls.load(Ordering::SeqCst) >= 1,
        "lifecycle recorder must have invoked HookRecordPort"
    );
    assert!(
        hung_port.dropped.load(Ordering::SeqCst),
        "hung append_record future must be dropped on timeout/teardown"
    );

    // Failing port: ACP turn still succeeds cleanly.
    let fail_port = HungOrFailingPort::new(false);
    let engine2 = AcpEngine::for_harness(HarnessId::new("hermes").unwrap())
        .with_hook_record_port(fail_port.clone());
    engine2
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn_and_initialize");
    engine2
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("new_session");
    let events = engine2
        .inject_completion_observed("hello again".to_string())
        .await
        .expect("failing HookRecordPort must never fail ACP turn");
    assert!(!events.is_empty());
    engine2.kill().await;
    assert!(fail_port.calls.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn acp_engine_distinct_connections_mint_distinct_occurrence_ids() {
    let rec_port = RecordingPort::new();
    let cmd = HarnessCommand {
        program: fake_acp_bin(),
        args: Vec::new(),
        cwd: None,
        env: vec![("FAKE_ACP_REPLY".into(), "passthrough".into())],
    };

    for _ in 0..2 {
        let engine = AcpEngine::for_harness(HarnessId::new("opencode").unwrap())
            .with_hook_record_port(rec_port.clone());
        engine
            .spawn_and_initialize(&cmd)
            .await
            .expect("spawn_and_initialize");
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .expect("new_session");
        engine
            .inject_completion_observed("ping".to_string())
            .await
            .expect("inject");
        engine.kill().await;
    }

    let records = rec_port.snapshot();
    assert!(records.len() >= 4);
    let mut ids = HashSet::new();
    for rec in &records {
        assert!(
            ids.insert(rec.occurrence_id.clone()),
            "distinct ACP connections must never collide on occurrence_id: {}",
            rec.occurrence_id
        );
    }
}
