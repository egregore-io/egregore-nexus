//! Explicit disposable-browser qualification. Never attaches to the operator's browser.
//! Run only through bq: cargo test -p nexus-mcp-hub --test chrome_pool_native -- --ignored

use std::sync::Arc;

use axum::{response::Html, routing::get, Router};
use nexus_mcp_hub::chrome_pool::{ChromePoolConfig, SharedChromeProvider};
use nexus_mcp_hub::grants::GrantStore;
use nexus_mcp_hub::types::{
    CallerOrigin, McpProvider, ToolCallOutcome, ToolCallRequest, VerifiedCaller,
};
use serde_json::{json, Value};

fn caller(name: &str) -> VerifiedCaller {
    VerifiedCaller {
        agent_id: format!("native-{name}"),
        session_id: format!("native-session-{name}"),
        incarnation_id: "native-fixture-1".into(),
        name: name.into(),
        project: "disposable-native-fixture".into(),
        role: "agent".into(),
        origin: CallerOrigin::Local,
        node: "fixture".into(),
        client_key: None,
    }
}

fn request(caller: &VerifiedCaller, tool: &str, arguments: Value) -> ToolCallRequest {
    ToolCallRequest {
        request_id: uuid::Uuid::new_v4().to_string(),
        tool_id: tool.into(),
        arguments,
        caller: caller.clone(),
        mcp_session_id: None,
        idempotency_key: None,
        timeout_ms: 60_000,
    }
}

fn first_page(outcome: &ToolCallOutcome) -> u64 {
    assert!(!outcome.is_error, "{outcome:?}");
    outcome.structured_content.as_ref().unwrap()["pages"]
        .as_array()
        .unwrap()[0]["id"]
        .as_u64()
        .expect("native page id must remain numeric")
}

fn message(outcome: &ToolCallOutcome) -> &str {
    assert!(!outcome.is_error, "{outcome:?}");
    outcome.structured_content.as_ref().unwrap()["message"]
        .as_str()
        .unwrap()
}

#[tokio::test]
#[ignore = "explicit native Chrome/MCP qualification; requires pinned npm package and a disposable Chrome installation"]
async fn pinned_native_contract_keeps_two_callers_pages_and_storage_separate() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/", get(|| async {
            Html("<!doctype html><title>T-913 disposable fixture</title><p>owned fixture</p>")
        }))).await.unwrap();
    });
    let mut config = ChromePoolConfig::default_npx();
    config.upstream.default_timeout_ms = 60_000;
    let provider =
        Arc::new(SharedChromeProvider::new(config, Arc::new(GrantStore::in_memory())).unwrap());
    let a = caller("A");
    let b = caller("B");
    let browser = Arc::clone(&provider);
    let result = async move {
        let provider = browser;
        let tools = provider.list_tools().await.unwrap();
        assert!(tools.iter().any(|tool| tool.id == "new_page"));
        // Native1.2 global UID lookup is not safely caller-fenced by selection alone.
        assert!(!tools.iter().any(|tool| tool.id == "click"));
        let pa = provider
            .call_tool(request(
                &a,
                "new_page",
                json!({"url":format!("http://{address}/?caller=A")}),
            ))
            .await
            .unwrap();
        let aid = first_page(&pa);
        let pb = provider
            .call_tool(request(
                &b,
                "new_page",
                json!({"url":format!("http://{address}/?caller=B")}),
            ))
            .await
            .unwrap();
        let bid = first_page(&pb);
        assert_ne!(aid, bid);
        assert!(!serde_json::to_string(&pa).unwrap().contains("caller=B"));
        assert!(!serde_json::to_string(&pb).unwrap().contains("caller=A"));
        let set_a = provider.call_tool(request(&a, "evaluate_script", json!({"function":"() => { document.cookie='caller=A'; localStorage.setItem('caller','A'); return localStorage.getItem('caller'); }"}))).await.unwrap();
        assert!(message(&set_a).contains('A'));
        let clean_b = provider.call_tool(request(&b, "evaluate_script", json!({"function":"() => ({ cookie: document.cookie, local: localStorage.getItem('caller') })"}))).await.unwrap();
        assert!(!message(&clean_b).contains("caller=A"));
        assert!(message(&clean_b).contains("null"));
        provider
            .call_tool(request(&a, "select_page", json!({"pageId":aid})))
            .await
            .unwrap();
        provider
            .call_tool(request(&b, "select_page", json!({"pageId":bid})))
            .await
            .unwrap();
        let (again_a, again_b) = tokio::join!(
            provider.call_tool(request(&a, "evaluate_script", json!({"function":"() => ({ url: location.href, local: localStorage.getItem('caller') })"}))),
            provider.call_tool(request(&b, "evaluate_script", json!({"function":"() => ({ url: location.href, local: localStorage.getItem('caller') })"}))),
        );
        let again_a = again_a.unwrap();
        let again_b = again_b.unwrap();
        assert!(message(&again_a).contains("caller=A"));
        assert!(!message(&again_a).contains("caller=B"));
        assert!(message(&again_b).contains("caller=B"));
        assert!(!message(&again_b).contains("caller=A"));
        assert!(provider
            .call_tool(request(
                &a,
                "evaluate_script",
                json!({"pageId":bid,"function":"() => location.href"})
            ))
            .await
            .is_err());
        let pages_a = provider
            .call_tool(request(&a, "list_pages", json!({})))
            .await
            .unwrap();
        assert!(!serde_json::to_string(&pages_a)
            .unwrap()
            .contains("caller=B"));
        provider
            .close_caller_session(&a.agent_id, &a.session_id)
            .await;
        assert!(provider
            .call_tool(request(&a, "list_pages", json!({})))
            .await
            .is_err());
        assert_eq!(
            first_page(
                &provider
                    .call_tool(request(&b, "list_pages", json!({})))
                    .await
                    .unwrap()
            ),
            bid
        );
        assert_eq!(
            provider.spawn_count(),
            1,
            "both callers must use one MCP upstream generation"
        );
    };
    // Retain cleanup even on assertion failure; the remote job scope is the final backstop.
    let outcome = tokio::spawn(result).await;
    provider.shutdown().await;
    server.abort();
    assert!(provider.current_pid().await.is_none());
    outcome.unwrap();
}
