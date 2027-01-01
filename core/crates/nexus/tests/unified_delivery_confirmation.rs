//! T-1786 integration & unit tests for the unified Nexus delivery-confirmation module:
//! - Single shared rule across ALL 6 harnesses (`claude`, `codex`, `antigravity`/`agy`,
//!   `opencode`, `hermes`, `pi`), both proxy-routed and direct (no-proxy) paths.
//! - Proxy-routed sessions confirm via proxy `input_seen` (`confirmedBy: "proxy"`).
//! - Direct / no-proxy sessions (e.g. Timber's legacy Codex) confirm via the harness's own
//!   transcript JSON (`confirmedBy: "transcript"`) with `nativePosition` (`index`, `tsMs`).
//! - Headed sessions can always confirm via their transcript JSON as well.
//! - End-to-end direct Codex prompt via `route_request("prompt")` emits canonical
//!   `DeliveryStatus` (`confirmed: true, confirmedBy: "transcript", nativePosition`) without
//!   any proxy traffic and without reading PACT.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::delivery_confirmation::{
    build_delivery_status_payload, decide_delivery_confirmation,
    find_user_message_in_transcript_json, DeliveryConfirmationInput, DeliveryConfirmationSource,
    NativeDeliveryPosition,
};
use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{
    AgentTurnExecutionPort, Caller, Locality, NexusBatch, PortResult, Presence, RemoveRequest,
    RemoveResponse, SessionId, SpawnRequest, SpawnResponse, Tier,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::json;

const ALL_HARNESSES: [&str; 6] = ["claude", "codex", "antigravity", "opencode", "hermes", "pi"];

fn write_sample_transcript_for_harness(
    dir: &std::path::Path,
    harness: &str,
    delivered_text: &str,
    iso_ts: &str,
) -> std::path::PathBuf {
    let path = dir.join(format!("{harness}_transcript.jsonl"));
    let line = match harness {
        "claude" => json!({
            "type": "user",
            "isSidechain": false,
            "isMeta": false,
            "timestamp": iso_ts,
            "message": { "role": "user", "content": delivered_text }
        }),
        "codex" => json!({
            "timestamp": iso_ts,
            "ordinal": 484,
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{ "type": "input_text", "text": delivered_text }]
            }
        }),
        "antigravity" | "agy" => json!({
            "type": "USER_INPUT",
            "stepIndex": 17,
            "timestamp": iso_ts,
            "userInput": { "items": [{ "text": delivered_text }] }
        }),
        "opencode" => json!({
            "role": "user",
            "index": 9,
            "timestamp": iso_ts,
            "parts": [{ "type": "text", "text": delivered_text }]
        }),
        "hermes" => json!({
            "role": "user",
            "ordinal": 12,
            "createdAt": iso_ts,
            "content": delivered_text
        }),
        "pi" => json!({
            "type": "user",
            "seq": 5,
            "timestamp": iso_ts,
            "text": delivered_text
        }),
        _ => unreachable!(),
    };
    std::fs::write(&path, format!("{line}\n")).unwrap();
    path
}

#[test]
fn all_six_harnesses_follow_one_proxy_then_transcript_priority_chain() {
    let dir = tempfile::tempdir().unwrap();
    let ts_ms = 1_797_505_403_009_i64;
    let iso_ts = "2026-12-17T11:03:23.009Z";

    for harness in ALL_HARNESSES {
        let prompt = format!("T-1786 delivery probe for {harness}");
        let transcript = write_sample_transcript_for_harness(dir.path(), harness, &prompt, iso_ts);
        let transcript_pos = find_user_message_in_transcript_json(
            harness,
            &transcript,
            &prompt,
            Some(ts_ms - 5_000),
        )
        .unwrap_or_else(|| panic!("{harness}: transcript JSON parser must find delivered message"));
        assert!(
            transcript_pos.index.is_some(),
            "{harness}: transcript native position must include index"
        );
        assert_eq!(
            transcript_pos.ts_ms,
            Some(ts_ms),
            "{harness}: transcript native position must include tsMs"
        );

        // 1. Proxy-routed (headless or headed): proxy confirms delivery first.
        let proxy_input = DeliveryConfirmationInput {
            harness,
            session_id: "s_proxy",
            agent_id: Some("a_1"),
            client_message_id: Some("cm_1"),
            provider: Some(harness),
            proxy_routed: true,
            headed: false,
            proxy_input_seen: Some(NativeDeliveryPosition {
                index: None,
                ts_ms: Some(ts_ms),
            }),
            transcript_seen: Some(transcript_pos.clone()),
        };
        let proxy_decision = decide_delivery_confirmation(&proxy_input)
            .unwrap_or_else(|| panic!("{harness}: proxy_routed must confirm via proxy"));
        assert_eq!(proxy_decision.confirmed_by, DeliveryConfirmationSource::Proxy);
        let payload = build_delivery_status_payload(&proxy_input, &proxy_decision);
        assert_eq!(payload["confirmed"], json!(true));
        assert_eq!(payload["confirmedBy"], json!("proxy"));
        assert_eq!(payload["nativePosition"]["tsMs"], json!(ts_ms));

        // 1b. Headless proxy-routed without proxy_input_seen stays unconfirmed (waits for proxy).
        let waiting_proxy = DeliveryConfirmationInput {
            proxy_input_seen: None,
            ..proxy_input.clone()
        };
        assert!(
            decide_delivery_confirmation(&waiting_proxy).is_none(),
            "{harness}: headless proxy-routed must wait for proxy confirmation"
        );

        // 1c. Headed session can ALWAYS confirm via its transcript JSON too.
        let headed_transcript = DeliveryConfirmationInput {
            headed: true,
            proxy_input_seen: None,
            ..proxy_input.clone()
        };
        let headed_decision = decide_delivery_confirmation(&headed_transcript)
            .unwrap_or_else(|| panic!("{harness}: headed session must confirm via transcript JSON"));
        assert_eq!(
            headed_decision.confirmed_by,
            DeliveryConfirmationSource::Transcript
        );

        // 2. No-proxy (direct, e.g. legacy Codex): harness transcript JSON confirms, headed OR headless.
        for headed in [false, true] {
            let direct_input = DeliveryConfirmationInput {
                harness,
                session_id: "s_direct",
                agent_id: Some("a_1"),
                client_message_id: Some("cm_direct"),
                provider: None,
                proxy_routed: false,
                headed,
                proxy_input_seen: None,
                transcript_seen: Some(transcript_pos.clone()),
            };
            let direct_decision = decide_delivery_confirmation(&direct_input).unwrap_or_else(|| {
                panic!("{harness} (headed={headed}): direct session must confirm via transcript JSON")
            });
            assert_eq!(
                direct_decision.confirmed_by,
                DeliveryConfirmationSource::Transcript
            );
            assert_eq!(direct_decision.native_position, transcript_pos);
            let direct_payload = build_delivery_status_payload(&direct_input, &direct_decision);
            assert_eq!(direct_payload["kind"], json!("transcript_seen"));
            assert_eq!(direct_payload["tier"], json!("transcript"));
            assert_eq!(direct_payload["state"], json!("sent"));
            assert_eq!(direct_payload["confirmed"], json!(true));
            assert_eq!(direct_payload["confirmedBy"], json!("transcript"));
            assert_eq!(
                direct_payload["nativePosition"]["index"],
                json!(transcript_pos.index.unwrap())
            );
            assert_eq!(direct_payload["nativePosition"]["tsMs"], json!(ts_ms));
        }
    }
}

#[tokio::test]
async fn proxy_input_seen_and_direct_codex_rollout_emit_one_canonical_delivery_status() {
    struct NoopExec;
    #[async_trait]
    impl AgentTurnExecutionPort for NoopExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not used")
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not used")
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), Arc::new(NoopExec));
    tokio::time::sleep(Duration::from_millis(25)).await;

    // Seed two agents: (1) proxied headed Claude, (2) direct legacy Codex (Timber scenario).
    for (aid, name, sid, harness, transport) in [
        ("a_claude", "triage", "s_claude_proxied", "claude", "pty"),
        ("a_codex", "Timber", "s_codex_direct", "codex", "acp"),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some(harness.into()),
                role: Some("dev".into()),
                tier: Some("standard".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                name: Some(name.into()),
                agent: Some(harness.into()),
                kind: "agent".into(),
                role: Some("dev".into()),
                tier: "standard".into(),
                harness_session_id: None,
                client_key: Some(format!("ck_{name}")),
                cwd: Some("/tmp".into()),
                project: "default".into(),
                transport: Some(transport.into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&SessionId(sid.into()), aid)
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&SessionId(sid.into()), Presence::Online)
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                harness: harness.into(),
                cwd: Some("/tmp".into()),
                transport: Some(transport.into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
    }

    let mut ws_rx = state.ws.subscribe();

    // Path 1: Proxy-routed Claude confirms via proxy input_seen.
    let operator = Caller {
        session: SessionId::from("local-operator"),
        agent_id: None,
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let proxy_event: ProxyDeliveryEvent = serde_json::from_value(json!({
        "kind": "input_seen",
        "tier": "proxy",
        "agentId": "a_claude",
        "sessionId": "s_claude_proxied",
        "clientMessageId": "cm_claude_1",
        "provider": "anthropic",
        "harness": "claude",
        "ts": 1_797_505_500_000_i64
    }))
    .unwrap();
    let ack = ingest_proxy_event(&state, &operator, proxy_event)
        .await
        .unwrap();
    assert!(ack.accepted);
    assert_eq!(ack.confirmed_by, "proxy");

    // Path 2: Direct Codex (Timber, no proxy) writes prompt via route_request -> transcript JSON confirms!
    let dir = tempfile::tempdir().unwrap();
    let rollout_path = dir.path().join("rollout-timber.jsonl");
    std::fs::write(&rollout_path, "").unwrap();
    state
        .delivery_confirmation
        .set_session_proxy_routed("s_codex_direct", false);
    state
        .delivery_confirmation
        .set_session_transcript_path("s_codex_direct", rollout_path.clone());

    let resp = route_request(
        &state,
        Some(operator),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "prompt",
            "params": {
                "name": "Timber",
                "agentId": "a_codex",
                "expectedSessionId": "s_codex_direct",
                "text": "Timber, don't we have more settings?",
                "clientMessageId": "cm_timber_direct_1"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);

    // Simulate Codex writing the delivered user message to its rollout JSONL 50ms later.
    let now_ms = nexus_common::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    std::fs::write(
        &rollout_path,
        format!(
            "{}\n",
            json!({
                "timestamp": now_ms,
                "ordinal": 484,
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": "Timber, don't we have more settings?" }]
                }
            })
        ),
    )
    .unwrap();

    // Collect both canonical DeliveryStatus events within 2s.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut saw_claude_proxy = false;
    let mut saw_codex_agent_transcript = false;
    while tokio::time::Instant::now() < deadline && (!saw_claude_proxy || !saw_codex_agent_transcript) {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(50), ws_rx.recv()).await {
            if notif.method != "agent.update" {
                continue;
            }
            let Some(params) = notif.params.as_ref() else {
                continue;
            };
            if params.get("kind").and_then(|v| v.as_str()) != Some("delivery_status") {
                continue;
            }
            let data = &params["data"];
            if data["clientMessageId"] == json!("cm_claude_1")
                && data["confirmed"] == json!(true)
                && data["confirmedBy"] == json!("proxy")
                && data["nativePosition"]["tsMs"] == json!(1_797_505_500_000_i64)
            {
                saw_claude_proxy = true;
            }
            if data["clientMessageId"] == json!("cm_timber_direct_1")
                && data["confirmed"] == json!(true)
                && data["confirmedBy"] == json!("transcript")
                && data["nativePosition"]["index"] == json!(484)
            {
                saw_codex_agent_transcript = true;
            }
        }
    }

    assert!(
        saw_claude_proxy,
        "proxied Claude must emit canonical DeliveryStatus confirmedBy=proxy"
    );
    assert!(
        saw_codex_agent_transcript,
        "direct Codex (no proxy) must emit canonical DeliveryStatus confirmedBy=transcript with nativePosition"
    );
}

#[tokio::test]
async fn baseline_prevents_false_positive_on_prior_or_short_substring_and_route_steer_confirms() {
    struct SteerExec;
    #[async_trait]
    impl AgentTurnExecutionPort for SteerExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not used")
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not used")
        }
        async fn interrupt_active_turn(&self, _: &SessionId) -> PortResult<()> {
            Ok(())
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
    }

    // 1. Short substring ("ok") must NEVER match unrelated prior text ("booked a flight") or
    //    a prior exact "ok" row written BEFORE the pre-submit baseline, nor a timeless row!
    let dir = tempfile::tempdir().unwrap();
    let rollout = dir.path().join("rollout-baseline.jsonl");
    let now_ms = nexus_common::now();
    std::fs::write(
        &rollout,
        format!(
            "{}\n{}\n{}\n",
            json!({
                "timestamp": now_ms,
                "ordinal": 1,
                "type": "response_item",
                "payload": { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "booked a flight" }] }
            }),
            json!({
                "timestamp": now_ms,
                "ordinal": 2,
                "type": "response_item",
                "payload": { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "ok" }] }
            }),
            json!({
                "ordinal": 3,
                "type": "response_item",
                "payload": { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "timeless prompt" }] }
            }),
        ),
    )
    .unwrap();

    // Unbaselined scan with min_ts_ms rejects timeless row & substring "ok" inside "booked".
    assert!(
        find_user_message_in_transcript_json("codex", &rollout, "timeless prompt", Some(now_ms - 1000))
            .is_none(),
        "timeless historical row must not satisfy an unbaselined timestamp floor"
    );
    assert!(
        find_user_message_in_transcript_json("codex", &rollout, "book", Some(now_ms - 1000))
            .is_none(),
        "arbitrary short substring must not false-match prior user text"
    );

    // 2. Wire direct Codex session and test `route_steer` with pre-submit baseline!
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), Arc::new(SteerExec));
    tokio::time::sleep(Duration::from_millis(25)).await;

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_timber_steer".into(),
            project: "default".into(),
            name: Some("Timber".into()),
            default_harness: Some("codex".into()),
            role: Some("dev".into()),
            tier: Some("standard".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_timber_steer".into()),
            name: Some("Timber".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: Some("dev".into()),
            tier: "standard".into(),
            harness_session_id: None,
            client_key: Some("ck_timber_steer".into()),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId("s_timber_steer".into()), "a_timber_steer")
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&SessionId("s_timber_steer".into()), Presence::Online)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_timber_steer".into(),
            agent_id: "a_timber_steer".into(),
            harness: "codex".into(),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    state
        .delivery_confirmation
        .set_session_proxy_routed("s_timber_steer", false);
    state
        .delivery_confirmation
        .set_session_transcript_path("s_timber_steer", rollout.clone());

    let mut ws_rx = state.ws.subscribe();
    let operator = Caller {
        session: SessionId::from("local-operator"),
        agent_id: None,
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    // Steer with repeated short message `"ok"` — MUST NOT false-confirm on the pre-baseline `"ok"` row!
    let steer_resp = route_request(
        &state,
        Some(operator),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "steer",
            "params": {
                "name": "Timber",
                "agentId": "a_timber_steer",
                "expectedSessionId": "s_timber_steer",
                "text": "ok",
                "clientMessageId": "cm_timber_steer_ok"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(steer_resp.error.is_none(), "steer failed: {:?}", steer_resp.error);

    // Wait 250ms BEFORE appending the new `"ok"` row: must see ZERO premature confirmation!
    let premature_deadline = tokio::time::Instant::now() + Duration::from_millis(250);
    while tokio::time::Instant::now() < premature_deadline {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(30), ws_rx.recv()).await {
            if notif.method == "agent.update"
                && notif.params.as_ref().and_then(|p| p.get("kind")).and_then(|v| v.as_str())
                    == Some("delivery_status")
            {
                let cid = notif.params.as_ref().and_then(|p| p["data"]["clientMessageId"].as_str());
                assert_ne!(
                    cid,
                    Some("cm_timber_steer_ok"),
                    "pre-baseline 'ok' row must NOT falsely confirm steered 'ok'"
                );
            }
        }
    }

    // Now append the newly delivered `"ok"` row at ordinal 99 -> MUST confirm with index=99!
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new().append(true).open(&rollout).unwrap();
    writeln!(
        f,
        "{}",
        json!({
            "timestamp": nexus_common::now(),
            "ordinal": 99,
            "type": "response_item",
            "payload": { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "ok" }] }
        })
    )
    .unwrap();
    drop(f);

    let confirm_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut saw_steer_confirmed = false;
    while tokio::time::Instant::now() < confirm_deadline && !saw_steer_confirmed {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(40), ws_rx.recv()).await {
            if notif.method == "agent.update"
                && notif.params.as_ref().and_then(|p| p.get("kind")).and_then(|v| v.as_str())
                    == Some("delivery_status")
            {
                let data = &notif.params.as_ref().unwrap()["data"];
                if data["clientMessageId"] == json!("cm_timber_steer_ok")
                    && data["confirmed"] == json!(true)
                    && data["confirmedBy"] == json!("transcript")
                    && data["nativePosition"]["index"] == json!(99)
                {
                    saw_steer_confirmed = true;
                }
            }
        }
    }
    assert!(
        saw_steer_confirmed,
        "route_steer on direct Codex must confirm via newly appended transcript row (ordinal 99)"
    );

    // 3. Supervisor-attached proxy route on a headless non-Codex harness (e.g. claude) must
    //    suppress transcript-watch fallback when explicit_proxy is None (waits for proxy only).
    let proxied_transcript = dir.path().join("claude_proxied.jsonl");
    std::fs::write(&proxied_transcript, "").unwrap();
    let baseline = state.delivery_confirmation.capture_transcript_baseline(
        "",
        "claude",
        "s_claude_headless_proxied",
        None,
    );
    state
        .delivery_confirmation
        .set_session_transcript_path("s_claude_headless_proxied", proxied_transcript.clone());
    state.delivery_confirmation.spawn_transcript_watch_if_needed(
        state.ws.clone(),
        String::new(),
        "claude".into(),
        "s_claude_headless_proxied".into(),
        Some("a_claude_h".into()),
        None,
        false, // headless
        true,  // supervisor_has_proxy_route = true (non-Codex attached proxy route!)
        baseline,
        Some("cm_claude_sup_proxied".into()),
        "hello proxied".into(),
    );
    std::fs::write(
        &proxied_transcript,
        format!(
            "{}\n",
            json!({
                "type": "user",
                "isSidechain": false,
                "isMeta": false,
                "timestamp": nexus_common::now(),
                "message": { "role": "user", "content": "hello proxied" }
            })
        ),
    )
    .unwrap();
    let sup_deadline = tokio::time::Instant::now() + Duration::from_millis(250);
    while tokio::time::Instant::now() < sup_deadline {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(30), ws_rx.recv()).await {
            if notif.method == "agent.update"
                && notif.params.as_ref().and_then(|p| p.get("kind")).and_then(|v| v.as_str())
                    == Some("delivery_status")
            {
                let cid = notif.params.as_ref().and_then(|p| p["data"]["clientMessageId"].as_str());
                assert_ne!(
                    cid,
                    Some("cm_claude_sup_proxied"),
                    "headless non-Codex session with supervisor proxy route must wait for proxy, not race transcript watch"
                );
            }
        }
    }
}

#[test]
fn harness_order_provider_hierarchy_and_compaction_safe_proxy_positions() {
    use nexus::daemon::delivery_confirmation::{
        build_delivery_status_payload, harness_order_provider, DeliveryConfirmationTracker,
    };

    // 1. Hierarchy: Claude/Codex/Antigravity override only transcript quirks; OpenCode/Hermes/Pi & unknown inherit base.
    assert_eq!(harness_order_provider("claude").harness_name(), "claude");
    assert_eq!(harness_order_provider("codex").harness_name(), "codex");
    assert_eq!(harness_order_provider("agy").harness_name(), "antigravity");
    assert_eq!(harness_order_provider("opencode").harness_name(), "opencode");
    assert_eq!(harness_order_provider("hermes").harness_name(), "hermes");
    assert_eq!(harness_order_provider("pi").harness_name(), "pi");
    assert_eq!(harness_order_provider("future_harness").harness_name(), "base");

    // 2. Compaction-safe proxy position assignment preserves earlier assigned positions and stays monotonic.
    let tracker = DeliveryConfirmationTracker::new();
    let p1 = tracker.assign_proxy_position(
        "s_proxied",
        Some("cm_1"),
        Some(NativeDeliveryPosition {
            index: Some(2),
            ts_ms: Some(1_000),
        }),
        1_000,
    );
    let p2 = tracker.assign_proxy_position(
        "s_proxied",
        Some("cm_2"),
        Some(NativeDeliveryPosition {
            index: Some(18),
            ts_ms: Some(2_000),
        }),
        2_000,
    );
    // Compaction shrinks the next model request to raw index 1 (< 18): must stay strictly > 18.
    let p3 = tracker.assign_proxy_position(
        "s_proxied",
        Some("cm_3"),
        Some(NativeDeliveryPosition {
            index: Some(1),
            ts_ms: Some(3_000),
        }),
        3_000,
    );
    // Re-observing cm_2 after compaction never recomputes or overwrites its original index 18.
    let p2_again = tracker.assign_proxy_position(
        "s_proxied",
        Some("cm_2"),
        Some(NativeDeliveryPosition {
            index: Some(1),
            ts_ms: Some(3_500),
        }),
        3_500,
    );
    assert_eq!(p1.index, Some(2));
    assert_eq!(p2.index, Some(18));
    assert_eq!(p3.index, Some(19));
    assert_eq!(p2_again.index, Some(18));

    // Distinct client_message_ids arriving at the same raw index (e.g. OpenAI Responses
    // previous_response_id single-turn input at 0) MUST advance monotonically without colliding,
    // while cid == None tool-loop continuations hold high-water.
    let r1 = tracker.assign_proxy_position(
        "s_resp",
        Some("cm_r1"),
        Some(NativeDeliveryPosition {
            index: Some(0),
            ts_ms: Some(1_000),
        }),
        1_000,
    );
    let r1_cont = tracker.assign_proxy_position(
        "s_resp",
        None,
        Some(NativeDeliveryPosition {
            index: Some(0),
            ts_ms: Some(1_100),
        }),
        1_100,
    );
    let r2 = tracker.assign_proxy_position(
        "s_resp",
        Some("cm_r2"),
        Some(NativeDeliveryPosition {
            index: Some(0),
            ts_ms: Some(2_000),
        }),
        2_000,
    );
    let r3 = tracker.assign_proxy_position(
        "s_resp",
        Some("cm_r3"),
        Some(NativeDeliveryPosition {
            index: Some(0),
            ts_ms: Some(3_000),
        }),
        3_000,
    );
    assert_eq!(r1.index, Some(0));
    assert_eq!(r1_cont.index, Some(0));
    assert_eq!(r2.index, Some(1));
    assert_eq!(r3.index, Some(2));

    // 3. Normalized orderKey emitted on DeliveryStatus carries source="proxy"|"transcript" + proxyRouted.
    let proxy_input = DeliveryConfirmationInput {
        harness: "claude",
        session_id: "s_proxied",
        agent_id: Some("a_claude"),
        client_message_id: Some("cm_3"),
        provider: Some("anthropic"),
        proxy_routed: true,
        headed: true,
        proxy_input_seen: Some(p3.clone()),
        transcript_seen: None,
    };
    let decision = harness_order_provider("claude")
        .resolve_order_key(&proxy_input)
        .expect("proxied turn resolves via proxy");
    let payload = build_delivery_status_payload(&proxy_input, &decision);
    assert_eq!(payload["proxyRouted"], json!(true));
    assert_eq!(payload["orderKey"]["source"], json!("proxy"));
    assert_eq!(payload["orderKey"]["index"], json!(19));
    assert_eq!(payload["orderKey"]["tsMs"], json!(3_000));

    let direct_codex_input = DeliveryConfirmationInput {
        harness: "codex",
        session_id: "s_timber_direct",
        agent_id: Some("a_timber"),
        client_message_id: Some("cm_timber_1"),
        provider: None,
        proxy_routed: false,
        headed: false,
        proxy_input_seen: None,
        transcript_seen: Some(NativeDeliveryPosition {
            index: Some(69_758),
            ts_ms: Some(4_000),
        }),
    };
    let codex_decision = harness_order_provider("codex")
        .resolve_order_key(&direct_codex_input)
        .expect("direct codex resolves via rollout transcript");
    let codex_payload = build_delivery_status_payload(&direct_codex_input, &codex_decision);
    assert_eq!(codex_payload["proxyRouted"], json!(false));
    assert_eq!(codex_payload["orderKey"]["source"], json!("transcript"));
    assert_eq!(codex_payload["orderKey"]["index"], json!(69_758));
}

#[test]
fn large_transcript_over_tail_budget_keeps_exact_monotonic_line_positions() {
    use std::io::Write;
    use nexus::daemon::delivery_confirmation::{
        find_user_message_in_transcript_json_after, DeliveryConfirmationTracker,
    };

    let dir = tempfile::tempdir().unwrap();
    let transcript = dir.path().join("claude_large.jsonl");

    // Write >8.5 MiB (exceeding both 256 KB and MAX_TRANSCRIPT_TAIL_BYTES = 8 MiB).
    let filler_lines: u64 = 1_100;
    let payload_pad = "x".repeat(8 * 1024);
    {
        let mut f = std::fs::File::create(&transcript).unwrap();
        for i in 0..filler_lines {
            writeln!(
                f,
                "{}",
                json!({
                    "type": "assistant",
                    "timestamp": "2026-12-18T03:00:00.000Z",
                    "message": { "role": "assistant", "content": format!("hist-{i}-{payload_pad}") }
                })
            )
            .unwrap();
        }
    }
    assert!(
        std::fs::metadata(&transcript).unwrap().len() > 8 * 1024 * 1024,
        "fixture must exceed MAX_TRANSCRIPT_TAIL_BYTES (8 MiB)"
    );

    let tracker = DeliveryConfirmationTracker::new();
    tracker.set_session_transcript_path("s_large", transcript.clone());

    // Submit 1 baseline on >8.5 MiB transcript must carry exact line_count (never 0!).
    let b1 = tracker
        .capture_transcript_baseline("", "claude", "s_large", None)
        .expect("baseline 1");
    assert_eq!(b1.line_count, filler_lines);

    // Repeating baseline with no writes hits cache in O(1) and returns the same exact count.
    let b1_repeat = tracker
        .capture_transcript_baseline("", "claude", "s_large", None)
        .expect("baseline 1 repeat");
    assert_eq!(b1_repeat.line_count, filler_lines);
    assert_eq!(b1_repeat.len, b1.len);

    // Mid-turn send #1 + assistant reply #1 (2 lines appended).
    let append_line = |line: serde_json::Value| {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(f, "{line}").unwrap();
    };
    append_line(json!({
        "type": "user",
        "timestamp": "2026-12-18T04:06:10.000Z",
        "message": { "role": "user", "content": "mid-turn prompt one" }
    }));
    append_line(json!({
        "type": "assistant",
        "timestamp": "2026-12-18T04:06:15.000Z",
        "message": { "role": "assistant", "content": "reply one" }
    }));
    let pos1 = find_user_message_in_transcript_json_after(
        "claude",
        &transcript,
        "mid-turn prompt one",
        None,
        b1.len,
        b1.line_count,
    )
    .expect("prompt 1 match");
    assert_eq!(pos1.index, Some(filler_lines));

    // Submit 2 baseline advances incrementally by 2 lines.
    let b2 = tracker
        .capture_transcript_baseline("", "claude", "s_large", None)
        .expect("baseline 2");
    assert_eq!(b2.line_count, filler_lines + 2);
    append_line(json!({
        "type": "assistant",
        "timestamp": "2026-12-18T04:06:20.000Z",
        "message": { "role": "assistant", "content": "interleaved assistant progress" }
    }));
    append_line(json!({
        "type": "user",
        "timestamp": "2026-12-18T04:06:30.000Z",
        "message": { "role": "user", "content": "mid-turn prompt two" }
    }));
    let pos2 = find_user_message_in_transcript_json_after(
        "claude",
        &transcript,
        "mid-turn prompt two",
        None,
        b2.len,
        b2.line_count,
    )
    .expect("prompt 2 match");
    assert_eq!(pos2.index, Some(filler_lines + 3));

    // Submit 3 baseline advances incrementally again.
    let b3 = tracker
        .capture_transcript_baseline("", "claude", "s_large", None)
        .expect("baseline 3");
    assert_eq!(b3.line_count, filler_lines + 4);
    append_line(json!({
        "type": "user",
        "timestamp": "2026-12-18T04:07:01.000Z",
        "message": { "role": "user", "content": "mid-turn prompt three" }
    }));
    let pos3 = find_user_message_in_transcript_json_after(
        "claude",
        &transcript,
        "mid-turn prompt three",
        None,
        b3.len,
        b3.line_count,
    )
    .expect("prompt 3 match");
    assert_eq!(pos3.index, Some(filler_lines + 4));
    assert!(pos1.index < pos2.index && pos2.index < pos3.index);

    // Unbaselined tail scan on the >8.5 MiB file ALSO computes the exact 0-based line number.
    let unbaselined = find_user_message_in_transcript_json(
        "claude",
        &transcript,
        "mid-turn prompt three",
        None,
    )
    .expect("unbaselined match on >8.5 MiB file");
    assert_eq!(unbaselined.index, Some(filler_lines + 4));

    // Truncation / file replacement invalidates the incremental cache and recomputes exact lines.
    std::fs::write(
        &transcript,
        format!(
            "{}\n{}\n",
            json!({ "type": "assistant", "timestamp": "2026-12-18T04:08:00.000Z", "message": { "role": "assistant", "content": "fresh" } }),
            json!({ "type": "user", "timestamp": "2026-12-18T04:08:01.000Z", "message": { "role": "user", "content": "after reset" } }),
        ),
    )
    .unwrap();
    let b_reset = tracker
        .capture_transcript_baseline("", "claude", "s_large", None)
        .expect("baseline after truncation");
    assert_eq!(b_reset.line_count, 2);
}

#[test]
fn claude_receipt_tolerates_tab_expansion_but_preserves_line_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let ts = "2026-12-17T11:03:23.009Z";
    for harness in ["claude", "codex"] {
        let path =
            write_sample_transcript_for_harness(dir.path(), harness, "run    task\nnext", ts);
        let matches =
            |needle| find_user_message_in_transcript_json(harness, &path, needle, None).is_some();
        assert_eq!(matches("run\ttask\nnext"), harness == "claude");
        assert!(!matches("run task next"));
    }
}

#[tokio::test]
async fn headless_inferred_proxy_falls_back_to_transcript_and_deduplicates_with_proxy() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    let mut ws_rx = state.ws.subscribe();
    let dir = tempfile::tempdir().unwrap();
    let now_ms = nexus_common::now();

    // Session A: headless, inferred_proxy=true (supervisor_has_proxy_route=true, explicit=None),
    // no proxy input_seen ever arrives -> must confirm via transcript fallback after grace window.
    let fallback_transcript = dir.path().join("headless_fallback.jsonl");
    std::fs::write(&fallback_transcript, "").unwrap();
    state
        .delivery_confirmation
        .set_session_transcript_path("s_headless_fallback", fallback_transcript.clone());
    let fallback_baseline = state.delivery_confirmation.capture_transcript_baseline(
        "",
        "claude",
        "s_headless_fallback",
        None,
    );
    state.delivery_confirmation.spawn_transcript_watch_if_needed(
        state.ws.clone(),
        String::new(),
        "claude".into(),
        "s_headless_fallback".into(),
        Some("a_fallback".into()),
        None,
        false, // headless
        true,  // inferred proxy route
        fallback_baseline,
        Some("cm_headless_fallback".into()),
        "fallback delivery check".into(),
    );
    std::fs::write(
        &fallback_transcript,
        format!(
            "{}\n",
            json!({
                "type": "user",
                "isSidechain": false,
                "isMeta": false,
                "timestamp": now_ms,
                "message": { "role": "user", "content": "fallback delivery check" }
            })
        ),
    )
    .unwrap();

    // Session B: headless, inferred_proxy=true, proxy input_seen fires before grace expires ->
    // proxy wins cleanly and transcript watcher must never emit a second event.
    let proxy_wins_transcript = dir.path().join("headless_proxy_wins.jsonl");
    std::fs::write(&proxy_wins_transcript, "").unwrap();
    state
        .delivery_confirmation
        .set_session_transcript_path("s_headless_proxy_wins", proxy_wins_transcript.clone());
    let proxy_wins_baseline = state.delivery_confirmation.capture_transcript_baseline(
        "",
        "claude",
        "s_headless_proxy_wins",
        None,
    );
    state.delivery_confirmation.spawn_transcript_watch_if_needed(
        state.ws.clone(),
        String::new(),
        "claude".into(),
        "s_headless_proxy_wins".into(),
        Some("a_proxy_wins".into()),
        None,
        false, // headless
        true,  // inferred proxy route
        proxy_wins_baseline,
        Some("cm_headless_proxy_wins".into()),
        "proxy wins delivery check".into(),
    );
    std::fs::write(
        &proxy_wins_transcript,
        format!(
            "{}\n",
            json!({
                "type": "user",
                "isSidechain": false,
                "isMeta": false,
                "timestamp": now_ms,
                "message": { "role": "user", "content": "proxy wins delivery check" }
            })
        ),
    )
    .unwrap();

    // Proxy confirms Session B first (well within the fallback grace window).
    let proxy_input = DeliveryConfirmationInput {
        harness: "claude",
        session_id: "s_headless_proxy_wins",
        agent_id: Some("a_proxy_wins"),
        client_message_id: Some("cm_headless_proxy_wins"),
        provider: Some("anthropic"),
        proxy_routed: true,
        headed: false,
        proxy_input_seen: Some(NativeDeliveryPosition {
            index: Some(0),
            ts_ms: Some(now_ms),
        }),
        transcript_seen: None,
    };
    state
        .delivery_confirmation
        .confirm_and_emit(&state.ws, &proxy_input)
        .await
        .expect("proxy input_seen must confirm session B");

    let mut fallback_events: Vec<serde_json::Value> = Vec::new();
    let mut proxy_wins_events: Vec<serde_json::Value> = Vec::new();
    let mut sent_late_proxy = false;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(7);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(50), ws_rx.recv()).await {
            if notif.method != "agent.update" {
                continue;
            }
            let Some(params) = notif.params.as_ref() else {
                continue;
            };
            if params.get("kind").and_then(|v| v.as_str()) != Some("delivery_status") {
                continue;
            }
            let data = params["data"].clone();
            match data["clientMessageId"].as_str() {
                Some("cm_headless_fallback") => {
                    fallback_events.push(data);
                    if !sent_late_proxy {
                        sent_late_proxy = true;
                        let late_proxy = DeliveryConfirmationInput {
                            harness: "claude",
                            session_id: "s_headless_fallback",
                            agent_id: Some("a_fallback"),
                            client_message_id: Some("cm_headless_fallback"),
                            provider: Some("anthropic"),
                            proxy_routed: true,
                            headed: false,
                            proxy_input_seen: Some(NativeDeliveryPosition {
                                index: Some(0),
                                ts_ms: Some(now_ms),
                            }),
                            transcript_seen: None,
                        };
                        let _ = state
                            .delivery_confirmation
                            .confirm_and_emit(&state.ws, &late_proxy)
                            .await;
                    }
                }
                Some("cm_headless_proxy_wins") => proxy_wins_events.push(data),
                _ => {}
            }
        }
    }

    assert_eq!(
        fallback_events.len(),
        1,
        "headless inferred-proxy session must emit exactly one DeliveryStatus (even after late proxy input_seen)"
    );
    assert_eq!(fallback_events[0]["confirmed"], json!(true));
    assert_eq!(fallback_events[0]["confirmedBy"], json!("transcript"));
    assert_eq!(fallback_events[0]["proxyRouted"], json!(true));
    assert_eq!(fallback_events[0]["nativePosition"]["index"], json!(0));

    assert_eq!(
        proxy_wins_events.len(),
        1,
        "proxy-confirmed headless session must not double-emit from transcript fallback"
    );
    assert_eq!(proxy_wins_events[0]["confirmed"], json!(true));
    assert_eq!(proxy_wins_events[0]["confirmedBy"], json!("proxy"));
}

#[tokio::test]
async fn headless_proxy_unkeyed_dispatch_stays_proxy_only_in_both_orders() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    let mut ws_rx = state.ws.subscribe();
    let dir = tempfile::tempdir().unwrap();
    let now_ms = nexus_common::now();

    let setup_session = |sid: &str, text: &str| {
        let transcript = dir.path().join(format!("{sid}.jsonl"));
        std::fs::write(&transcript, "").unwrap();
        state
            .delivery_confirmation
            .set_session_transcript_path(sid, transcript.clone());
        let baseline =
            state
                .delivery_confirmation
                .capture_transcript_baseline("", "claude", sid, None);
        std::fs::write(
            &transcript,
            format!(
                "{}\n",
                json!({
                    "type": "user",
                    "isSidechain": false,
                    "isMeta": false,
                    "timestamp": now_ms,
                    "message": { "role": "user", "content": text }
                })
            ),
        )
        .unwrap();
        baseline
    };

    // Order A: transcript watcher starts before proxy input_seen arrives.
    let baseline_a = setup_session("s_unkeyed_transcript_first", "unkeyed transcript first");
    state.delivery_confirmation.spawn_transcript_watch_if_needed(
        state.ws.clone(),
        String::new(),
        "claude".into(),
        "s_unkeyed_transcript_first".into(),
        Some("a_unkeyed_a".into()),
        None,
        false,
        true,
        baseline_a,
        None,
        "unkeyed transcript first".into(),
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    let proxy_a = DeliveryConfirmationInput {
        harness: "claude",
        session_id: "s_unkeyed_transcript_first",
        agent_id: Some("a_unkeyed_a"),
        client_message_id: None,
        provider: Some("anthropic"),
        proxy_routed: true,
        headed: false,
        proxy_input_seen: Some(NativeDeliveryPosition {
            index: Some(0),
            ts_ms: Some(now_ms),
        }),
        transcript_seen: None,
    };
    state
        .delivery_confirmation
        .confirm_and_emit(&state.ws, &proxy_a)
        .await
        .expect("proxy input_seen confirms unkeyed order A");

    // Order B: proxy input_seen arrives before transcript watcher runs.
    let baseline_b = setup_session("s_unkeyed_proxy_first", "unkeyed proxy first");
    let proxy_b = DeliveryConfirmationInput {
        harness: "claude",
        session_id: "s_unkeyed_proxy_first",
        agent_id: Some("a_unkeyed_b"),
        client_message_id: None,
        provider: Some("anthropic"),
        proxy_routed: true,
        headed: false,
        proxy_input_seen: Some(NativeDeliveryPosition {
            index: Some(0),
            ts_ms: Some(now_ms),
        }),
        transcript_seen: None,
    };
    state
        .delivery_confirmation
        .confirm_and_emit(&state.ws, &proxy_b)
        .await
        .expect("proxy input_seen confirms unkeyed order B");
    state.delivery_confirmation.spawn_transcript_watch_if_needed(
        state.ws.clone(),
        String::new(),
        "claude".into(),
        "s_unkeyed_proxy_first".into(),
        Some("a_unkeyed_b".into()),
        None,
        false,
        true,
        baseline_b,
        None,
        "unkeyed proxy first".into(),
    );

    let mut order_a_events = Vec::new();
    let mut order_b_events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(50), ws_rx.recv()).await {
            if notif.method != "agent.update" {
                continue;
            }
            let Some(params) = notif.params.as_ref() else {
                continue;
            };
            if params.get("kind").and_then(|v| v.as_str()) != Some("delivery_status") {
                continue;
            }
            match params.get("sessionId").and_then(|v| v.as_str()) {
                Some("s_unkeyed_transcript_first") => order_a_events.push(params["data"].clone()),
                Some("s_unkeyed_proxy_first") => order_b_events.push(params["data"].clone()),
                _ => {}
            }
        }
    }

    assert_eq!(order_a_events.len(), 1, "unkeyed order A must emit once via proxy only");
    assert_eq!(order_a_events[0]["confirmedBy"], json!("proxy"));
    assert_eq!(order_b_events.len(), 1, "unkeyed order B must emit once via proxy only");
    assert_eq!(order_b_events[0]["confirmedBy"], json!("proxy"));
}

#[test]
fn claude_queue_removal_needs_the_consumed_prompt_attachment() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queued.jsonl");
    let start = nexus_common::now();
    for delay in [3_100, 11_000] {
        let prompt = "review the open changes";
        let receipt = |sidechain, mode| {
            json!({
                "type": "attachment", "timestamp": start + delay, "isSidechain": sidechain,
                "attachment": {"type": "queued_command", "commandMode": mode, "prompt": prompt}
            })
        };
        let queue = format!(
            "{}\n{}\n{}\n{}\n",
            json!({"type":"queue-operation", "operation":"enqueue", "content":prompt, "timestamp":start}),
            json!({"type":"queue-operation", "operation":"remove", "content":prompt, "timestamp":start+delay}),
            receipt(true, "prompt"),
            receipt(false, "bash"),
        );
        let find = || find_user_message_in_transcript_json("claude", &path, prompt, Some(start));
        std::fs::write(&path, &queue).unwrap();
        assert!(find().is_none());
        std::fs::write(&path, format!("{queue}{}\n", receipt(false, "prompt"))).unwrap();
        let position = find().expect("the root prompt was consumed");
        assert_eq!(position.ts_ms, Some(start + delay));
        assert_eq!(position.index, Some(4));
    }
}
