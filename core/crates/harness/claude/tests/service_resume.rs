use std::sync::Arc;

use async_trait::async_trait;
use nexus_agent::adapter::engine::HarnessCommand;
use nexus_agent::registry::AdapterRegistry;
use nexus_agent::service::Agent;
use nexus_agent::Adapter;
use nexus_contracts::{
    AgentTurnExecutionPort, AssignProjectResponse, BatchCounts, Caller, ContractError, EventSink,
    HarnessId, HeartbeatResponse, IdentityPort, Kind, MemberListRequest, MemberListResponse,
    NexusBatch, RegisterRequest, RegisterResponse, Scope, SessionId, StatusRequest, StatusResponse,
    Whoami, WsEvent,
};
use nexus_harness_claude::ClaudeAdapter;

const FAKE_HARNESS: &str = env!("CARGO_BIN_EXE_fake_claude_acp_agent");

fn fake_command_failing_load() -> HarnessCommand {
    HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![("FAKE_ACP_FAIL_LOAD".to_string(), "1".to_string())],
    }
}

struct StubIdentity;

#[async_trait]
impl IdentityPort for StubIdentity {
    async fn register(&self, _r: RegisterRequest) -> Result<RegisterResponse, ContractError> {
        unimplemented!()
    }
    async fn whoami(&self, _c: &Caller) -> Result<Whoami, ContractError> {
        unimplemented!()
    }
    async fn resolve(&self, _p: &str, name: &str) -> Result<Caller, ContractError> {
        Err(ContractError {
            code: nexus_contracts::codes::NOT_FOUND,
            message: name.into(),
        })
    }
    async fn members(
        &self,
        _c: &Caller,
        _r: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        unimplemented!()
    }
    async fn status(
        &self,
        _c: &Caller,
        _r: StatusRequest,
    ) -> Result<StatusResponse, ContractError> {
        unimplemented!()
    }
    async fn heartbeat(&self, _c: &Caller) -> Result<HeartbeatResponse, ContractError> {
        unimplemented!()
    }
    async fn assign_project(
        &self,
        _n: &str,
        _t: &str,
    ) -> Result<AssignProjectResponse, ContractError> {
        unimplemented!()
    }
}

#[derive(Clone, Default)]
struct NoopSink;

#[async_trait]
impl EventSink for NoopSink {
    async fn emit(&self, _e: WsEvent) {}
}

fn failing_load_registry() -> AdapterRegistry {
    let mut reg = AdapterRegistry::new();
    reg.register(
        &HarnessId::new("claude").unwrap(),
        Arc::new(|_ctx| {
            Arc::new(ClaudeAdapter::with_command(fake_command_failing_load())) as Arc<dyn Adapter>
        }),
    );
    reg
}

fn one_dm_batch() -> NexusBatch {
    let id = nexus_common::new_message_id();
    let m = nexus_contracts::BatchMessage {
        id: id.clone(),
        from: "boss".into(),
        kind: Kind::Agent,
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "ping after restart".into(),
        truncated: false,
    };
    NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![m],
        threads: vec![],
        dm_message_ids: vec![id.clone()],
        thread_message_ids: vec![],
        message_ids: vec![id],
    }
}

#[tokio::test]
async fn open_session_for_resume_fail_leaves_live_injectable_binding() {
    let agent = Agent::new(
        failing_load_registry(),
        Arc::new(StubIdentity),
        Arc::new(NoopSink),
    );
    let session = SessionId("s_respawn_test".into());

    agent
        .open_session_for(
            session.clone(),
            "worker1",
            "default",
            HarnessId::new("claude").unwrap(),
            None,
            vec![],
            Some("dead-resume-key"),
        )
        .await
        .expect("open_session_for must recover via session/new and return Ok");

    assert!(
        agent.is_live(&session),
        "after resume-fail->session/new fallback, the session must be live"
    );
    agent
        .inject_turn(&session, &one_dm_batch())
        .await
        .expect("inject_turn must land on the live fallback session");
}

#[cfg(unix)]
#[tokio::test]
async fn claude_adapter_is_alive_reflects_engine_exit_and_missing_session() {
    let missing_cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            (
                "FAKE_ACP_RAW_NEW".to_string(),
                serde_json::json!({"sessionId": "K-claude-missing"}).to_string(),
            ),
            (
                "FAKE_ACP_PROMPT_ERROR_CODE".to_string(),
                "-32002".to_string(),
            ),
            (
                "FAKE_ACP_PROMPT_ERROR_MESSAGE".to_string(),
                "Resource not found".to_string(),
            ),
            (
                "FAKE_ACP_PROMPT_ERROR_DATA".to_string(),
                serde_json::json!({"sessionId": "K-claude-missing"}).to_string(),
            ),
        ],
    };
    let missing_adapter = ClaudeAdapter::with_command(missing_cmd);
    assert!(
        !missing_adapter.is_alive(),
        "unopened ClaudeAdapter must not report alive"
    );
    missing_adapter.open_session().await.unwrap();
    assert!(
        missing_adapter.is_alive(),
        "opened ClaudeAdapter must report alive"
    );
    missing_adapter
        .inject("probe".into())
        .await
        .expect_err("missing session prompt must error");
    assert!(
        !missing_adapter.is_alive(),
        "ClaudeAdapter::is_alive must flip false after exact-session -32002 Resource not found"
    );
    missing_adapter.kill().await;

    let exit_cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![],
    };
    let exit_adapter = ClaudeAdapter::with_command(exit_cmd);
    exit_adapter.open_session().await.unwrap();
    assert!(exit_adapter.is_alive());
    let pid = exit_adapter
        .runtime_process_ids()
        .expect("live ClaudeAdapter process ids")
        .os_pid;
    unsafe {
        libc::kill(pid as i32, libc::SIGKILL);
    }
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while exit_adapter.is_alive() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ClaudeAdapter::is_alive must flip false after engine child exit");
    assert!(!exit_adapter.is_alive());
}

#[tokio::test]
async fn claude_adapter_preserves_liveness_on_non_session_resource_not_found() {
    let dir = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir_all(&dir).unwrap();

    for (label, code, data) in [
        (
            "uri",
            "-32002",
            Some(serde_json::json!({"uri": "file:///missing.txt"}).to_string()),
        ),
        ("generic", "-32603", None),
    ] {
        let marker = dir.join(format!("once_{label}"));
        let mut env = vec![
            (
                "FAKE_ACP_RAW_NEW".to_string(),
                serde_json::json!({"sessionId": format!("K-claude-{label}")}).to_string(),
            ),
            ("FAKE_ACP_PROMPT_ERROR_CODE".to_string(), code.to_string()),
            (
                "FAKE_ACP_PROMPT_ERROR_MESSAGE".to_string(),
                "Resource not found".to_string(),
            ),
            (
                "FAKE_ACP_PROMPT_ERROR_ONCE".to_string(),
                marker.display().to_string(),
            ),
        ];
        if let Some(data) = data {
            env.push(("FAKE_ACP_PROMPT_ERROR_DATA".to_string(), data));
        }
        let adapter = ClaudeAdapter::with_command(HarnessCommand {
            program: FAKE_HARNESS.to_string(),
            args: vec![],
            cwd: None,
            env,
        });
        adapter.open_session().await.unwrap();
        assert!(adapter.is_alive());
        adapter
            .inject("first".into())
            .await
            .expect_err("first prompt must surface injected error");
        assert!(
            adapter.is_alive(),
            "{label} Resource not found without session attribution must preserve ClaudeAdapter::is_alive()"
        );
        adapter
            .inject("second".into())
            .await
            .expect("subsequent turn on same live ClaudeAdapter must succeed");
        adapter.kill().await;
    }

    let _ = std::fs::remove_dir_all(dir);
}
