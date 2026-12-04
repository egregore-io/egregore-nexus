#![cfg(test)]

use clap::Parser;

use super::{launch_handle_output, normalize_share_with_nodes, share_launched_agent_with_peers};
use crate::cli::Cli;

#[test]
fn detached_launch_output_honors_machine_json() {
    let rendered = launch_handle_output("codex-probe", "s_probe", true);
    let value: serde_json::Value = serde_json::from_str(&rendered).unwrap();
    assert_eq!(value["name"], "codex-probe");
    assert_eq!(value["sessionId"], "s_probe");
    assert_eq!(
        launch_handle_output("codex-probe", "s_probe", false),
        "codex-probe:s_probe"
    );
}

#[test]
fn launch_share_with_is_repeatable_and_normalizes() {
    let cli = Cli::try_parse_from([
        "nexus",
        "launch",
        "--name",
        "milan-claude",
        "--share-with",
        "Earl",
        "--share-with",
        "bob",
        "--share-with",
        "earl",
        "claude",
    ])
    .unwrap();
    match cli.command {
        crate::cli::Command::Launch(a) => {
            assert_eq!(a.share_with, vec!["Earl", "bob", "earl"]);
            assert_eq!(
                normalize_share_with_nodes(&a.share_with).unwrap(),
                vec!["earl", "bob"]
            );
        }
        other => panic!("expected Launch, got {:?}", other),
    }
}

#[tokio::test]
async fn share_launched_agent_grants_only_target_agent_and_fails_on_missing_link() {
    use std::sync::{Arc, Mutex};
    use axum::{extract::Path as AxumPath, extract::State, routing::post, Json, Router};
    use tempfile::TempDir;

    #[derive(Default)]
    struct GrantMock {
        projected: bool,
        calls: Vec<(String, serde_json::Value)>,
    }

    let state = Arc::new(Mutex::new(GrantMock::default()));
    let app = Router::new()
        .route(
            "/api/v1/links/:node/grants",
            post(
                |State(st): State<Arc<Mutex<GrantMock>>>,
                 AxumPath(node): AxumPath<String>,
                 Json(body): Json<serde_json::Value>| async move {
                    let mut guard = st.lock().unwrap();
                    guard.calls.push((node.clone(), body.clone()));
                    if node != "earl" {
                        return (
                            hyper::StatusCode::NOT_FOUND,
                            Json(serde_json::json!({
                                "error": { "code": "not_found", "message": format!("peer link not found: {node}") }
                            })),
                        );
                    }
                    if !guard.projected {
                        guard.projected = true;
                        return (
                            hyper::StatusCode::NOT_FOUND,
                            Json(serde_json::json!({
                                "error": { "code": "not_found", "message": format!("local agent not found: {}", body["subjectId"].as_str().unwrap_or("")) }
                            })),
                        );
                    }
                    (
                        hyper::StatusCode::CREATED,
                        Json(serde_json::json!({ "grant": { "node": node, "subjectKind": "agent", "subjectId": body["subjectId"] } })),
                    )
                },
            ),
        )
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = TempDir::new().unwrap();
    std::fs::write(
        dir.path().join("gateway.json"),
        serde_json::to_string(&serde_json::json!({ "url": format!("http://{addr}") })).unwrap(),
    )
    .unwrap();

    share_launched_agent_with_peers(dir.path(), "a_milan_1", &["earl".into()])
        .await
        .unwrap();
    {
        let guard = state.lock().unwrap();
        assert_eq!(guard.calls.len(), 2);
        assert_eq!(
            guard.calls[1].1,
            serde_json::json!({ "subjectKind": "agent", "subjectId": "a_milan_1" })
        );
    }

    let err = share_launched_agent_with_peers(dir.path(), "a_milan_1", &["missing".into()])
        .await
        .unwrap_err();
    assert!(err.contains("peer link not found: missing"));
}
