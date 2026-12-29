//! The local hook-decision service end to end on the platform's own transport: a Unix socket on
//! Unix and a named pipe on Windows. Clients use only the published address file, as the Gateway does.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::hook_decisions::{
    service_address, spawn_hook_decision_server, HookDecisionBroker, HookDecisionEndpoint,
};
use nexus_harness_core::{
    HarnessMode, HookDecisionPort, PermissionDecisionOutcome, PermissionOptionKindSpec,
    PermissionOptionSpec, PermissionRequestRecord,
};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const SESSION: &str = "s_ask";
const LIMIT: Duration = Duration::from_secs(10);

#[cfg(unix)]
async fn connect(address: &Path) -> std::io::Result<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(address).await
}

#[cfg(windows)]
async fn connect(
    address: &Path,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    const ERROR_PIPE_BUSY: i32 = 231;
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        match tokio::net::windows::named_pipe::ClientOptions::new().open(address) {
            Err(error)
                if error.raw_os_error() == Some(ERROR_PIPE_BUSY)
                    && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            other => return other,
        }
    }
}

fn published(home: &Path) -> HookDecisionEndpoint {
    let raw = std::fs::read_to_string(home.join("hook-decisions").join("endpoint.json"))
        .expect("address file is published");
    serde_json::from_str(&raw).expect("address file is valid")
}

struct Client {
    lines: Box<dyn tokio::io::AsyncBufRead + Send + Unpin>,
    _writer: Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
}

impl Client {
    async fn send(address: &Path, request: Value) -> Self {
        let (reader, mut writer) = tokio::io::split(connect(address).await.expect("connect"));
        writer
            .write_all(format!("{request}\n").as_bytes())
            .await
            .expect("write request");
        writer.flush().await.expect("flush request");
        Self {
            lines: Box::new(BufReader::new(reader)),
            _writer: Box::new(writer),
        }
    }

    async fn next(&mut self) -> Value {
        let mut line = String::new();
        tokio::time::timeout(LIMIT, self.lines.read_line(&mut line))
            .await
            .expect("answer in time")
            .expect("read answer");
        serde_json::from_str(&line).expect("one JSON line")
    }
}

fn permission(id: &str) -> PermissionRequestRecord {
    let option = |id: &str, kind| PermissionOptionSpec {
        option_id: id.to_string(),
        name: id.to_string(),
        kind,
    };
    PermissionRequestRecord {
        request_id: id.to_string(),
        session_id: SESSION.to_string(),
        runtime_id: SESSION.to_string(),
        harness: "opencode".to_string(),
        mode: HarnessMode::HeadlessAcp,
        tool_call_id: "tool_1".to_string(),
        tool_title: Some("Run a command".to_string()),
        options: vec![
            option("once", PermissionOptionKindSpec::AllowOnce),
            option("reject", PermissionOptionKindSpec::RejectOnce),
        ],
        deadline_ms: None,
        raw_input: None,
    }
}

#[tokio::test]
async fn a_request_is_announced_listed_answered_and_returned_to_the_agent() {
    let home = tempfile::tempdir().unwrap();
    let broker = HookDecisionBroker::open(home.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), home.path()).unwrap();
    let endpoint = published(home.path());

    let mut watch = Client::send(
        &endpoint.socket_path,
        json!({"token": endpoint.token, "op": "subscribe"}),
    )
    .await;
    assert_eq!(watch.next().await["items"], json!([]));

    let agent = {
        let port: Arc<dyn HookDecisionPort> = broker.clone();
        tokio::spawn(async move { port.request_permission(permission("ask_1")).await })
    };
    let announced = watch.next().await;
    assert_eq!(announced["t"], "acp.request");
    assert_eq!(announced["requestId"], "ask_1");

    let listed = Client::send(
        &endpoint.socket_path,
        json!({"token": endpoint.token, "op": "list", "sessionId": SESSION}),
    )
    .await
    .next()
    .await;
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);

    let answered = Client::send(
        &endpoint.socket_path,
        json!({
            "token": endpoint.token, "op": "respond", "sessionId": SESSION, "requestId": "ask_1",
            "body": {
                "runtimeId": SESSION, "method": "session/request_permission",
                "outcome": {"outcome": "selected", "optionId": "once"}
            }
        }),
    )
    .await
    .next()
    .await;
    assert_eq!(answered["status"], 200, "{answered}");

    match tokio::time::timeout(LIMIT, agent)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        PermissionDecisionOutcome::Selected { option_id, .. } => assert_eq!(option_id, "once"),
        other => panic!("the agent did not get the answer: {other:?}"),
    }
    assert_eq!(watch.next().await["t"], "acp.request.settled");
    server.shutdown().await;
}

#[tokio::test]
async fn a_client_without_the_published_token_is_refused() {
    let home = tempfile::tempdir().unwrap();
    let broker = HookDecisionBroker::open(home.path()).unwrap();
    let server = spawn_hook_decision_server(broker, home.path()).unwrap();
    let endpoint = published(home.path());
    let refused = Client::send(
        &endpoint.socket_path,
        json!({"token": "wrong", "op": "list"}),
    )
    .await
    .next()
    .await;
    assert_eq!(refused, json!({"error": "unauthorized"}));
    server.shutdown().await;
}

#[tokio::test]
async fn the_service_outlives_clients_that_leave_and_serves_many_at_once() {
    let home = tempfile::tempdir().unwrap();
    let broker = HookDecisionBroker::open(home.path()).unwrap();
    let server = spawn_hook_decision_server(broker, home.path()).unwrap();
    let endpoint = published(home.path());

    for _ in 0..20 {
        drop(connect(&endpoint.socket_path).await.expect("connect"));
    }
    let mut clients = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let endpoint = endpoint.clone();
        clients.spawn(async move {
            Client::send(
                &endpoint.socket_path,
                json!({"token": endpoint.token, "op": "list"}),
            )
            .await
            .next()
            .await
        });
    }
    let mut answers = 0;
    while let Some(answer) = clients.join_next().await {
        assert_eq!(answer.unwrap(), json!({"items": []}));
        answers += 1;
    }
    assert_eq!(answers, 20);
    server.shutdown().await;
}

#[tokio::test]
async fn shutdown_withdraws_the_address_and_a_new_service_can_start() {
    let home = tempfile::tempdir().unwrap();
    let broker = HookDecisionBroker::open(home.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), home.path()).unwrap();
    let old = published(home.path());
    server.shutdown().await;
    assert!(!home.path().join("hook-decisions/endpoint.json").exists());
    assert!(connect(&old.socket_path).await.is_err());

    let server = spawn_hook_decision_server(broker, home.path()).unwrap();
    let new = published(home.path());
    let answer = Client::send(&new.socket_path, json!({"token": new.token, "op": "list"}))
        .await
        .next()
        .await;
    assert_eq!(answer, json!({"items": []}));
    server.shutdown().await;
}

#[test]
fn windows_address_is_a_unique_local_pipe() {
    let dir = Path::new("/home/u/.nexus/hook-decisions");
    let first = service_address(dir, true);
    let second = service_address(dir, true);
    let name = first.to_string_lossy();
    assert!(name.starts_with(r"\\.\pipe\nexus-hook-decisions-"));
    assert!(
        name.len() < 256,
        "Windows limits pipe names to 256 characters"
    );
    assert!(
        !name.contains(".nexus"),
        "a machine-wide name must not show the user's paths"
    );
    assert_ne!(first, second);
}

#[test]
fn unix_address_stays_the_socket_next_to_the_manifest() {
    let dir = Path::new("/home/u/.nexus/hook-decisions");
    assert_eq!(
        service_address(dir, false),
        std::path::PathBuf::from("/home/u/.nexus/hook-decisions/hook-decisions.sock")
    );
}

#[test]
fn a_pipe_address_survives_the_manifest() {
    let endpoint = HookDecisionEndpoint {
        version: 1,
        socket_path: service_address(Path::new("unused"), true),
        token: "token".into(),
        stream_incarnation: "incarnation".into(),
    };
    let body = serde_json::to_string_pretty(&endpoint).unwrap();
    assert_eq!(
        serde_json::from_str::<HookDecisionEndpoint>(&body).unwrap(),
        endpoint
    );
}
