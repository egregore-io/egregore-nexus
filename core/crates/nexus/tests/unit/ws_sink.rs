use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use super::*;

async fn spawn_held_runtime_binding(
    ws: nexus::WsSink,
    sid: SessionId,
    agent_id: AgentId,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
    let release_rx = Arc::new(Mutex::new(Some(release_rx)));
    let handle = tokio::spawn(async move {
        ws.project_runtime_binding_with_hook(&sid, &agent_id, move |attempt| {
            let tx = if attempt == 0 {
                entered_tx.lock().unwrap().take()
            } else {
                None
            };
            let rx = if attempt == 0 {
                release_rx.lock().unwrap().take()
            } else {
                None
            };
            async move {
                if let Some(tx) = tx {
                    let _ = tx.send(());
                }
                if let Some(rx) = rx {
                    let _ = rx.await;
                }
            }
        })
        .await;
    });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .expect("timed out waiting for held canonical read")
        .expect("held canonical read dropped before entering barrier");
    (release_tx, handle)
}

#[tokio::test]
async fn held_canonical_read_discards_stale_online_snapshot_after_concurrent_stop() {
    let (_dir, store, state, publisher, sid, aid) = fixture(Path::Identity).await;
    let agent_id = AgentId(aid.clone());

    // Prime the diff cache with the initial online identity + runtime state so we also verify
    // unchanged IdentityUpserted stays suppressed while the reread RuntimeUpserted updates.
    state.ws.project_runtime_binding(&sid, &agent_id).await;
    let mut rx = publisher.subscribe();

    let (release_tx, task_a) =
        spawn_held_runtime_binding(state.ws.clone(), sid.clone(), agent_id.clone()).await;

    // Task B commits offline/stopped in SQLite and publishes explicit PresenceChanged + RuntimeStopped.
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    state
        .ws
        .project(GatewayProjectionEffect {
            event_id: "b-presence-offline".into(),
            occurred_at: nexus_common::now(),
            kind: GatewayProjectionKind::PresenceChanged,
            payload: serde_json::json!({
                "runtimeId": sid.0,
                "presence": "offline",
                "paused": false,
            }),
        })
        .await;
    state
        .ws
        .project(GatewayProjectionEffect {
            event_id: "b-runtime-stopped".into(),
            occurred_at: nexus_common::now(),
            kind: GatewayProjectionKind::RuntimeStopped,
            payload: serde_json::json!({
                "runtimeId": sid.0,
                "stopped": true,
            }),
        })
        .await;

    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .expect("timed out waiting for Task A completion")
        .unwrap();

    let events = projections(&mut rx);
    assert!(
        events.windows(2).all(|pair| pair[0].seq < pair[1].seq),
        "projected frames must stay strictly ordered"
    );
    assert_eq!(
        events.iter().map(|e| e.kind).collect::<Vec<_>>(),
        vec![
            GatewayProjectionKind::PresenceChanged,
            GatewayProjectionKind::RuntimeStopped,
            GatewayProjectionKind::RuntimeUpserted,
        ]
    );
    let final_runtime = &events[2];
    assert_eq!(final_runtime.payload["runtimeId"], sid.0);
    assert_eq!(final_runtime.payload["presence"], "offline");
    assert_eq!(final_runtime.payload["active"], false);
    assert!(!final_runtime.payload["stoppedAt"].is_null());

    // Subsequent identical project_runtime_binding emits zero duplicate frames.
    state.ws.project_runtime_binding(&sid, &agent_id).await;
    assert!(projections(&mut rx).is_empty());
}

#[tokio::test]
async fn held_canonical_read_does_not_resurrect_after_concurrent_identity_removed() {
    let (_dir, store, state, publisher, sid, aid) = fixture(Path::Identity).await;
    let agent_id = AgentId(aid.clone());
    let mut rx = publisher.subscribe();

    let (release_tx, task_a) =
        spawn_held_runtime_binding(state.ws.clone(), sid.clone(), agent_id.clone()).await;

    // Task B purges the identity/runtime from SQLite and projects IdentityRemoved.
    let session_row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .expect("session must exist before concurrent removal");
    Sessions::new(&store)
        .purge_selected(&session_row)
        .await
        .unwrap();
    state
        .ws
        .project(GatewayProjectionEffect {
            event_id: "b-identity-removed".into(),
            occurred_at: nexus_common::now(),
            kind: GatewayProjectionKind::IdentityRemoved,
            payload: serde_json::json!({ "agentId": aid }),
        })
        .await;

    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .expect("timed out waiting for Task A completion")
        .unwrap();

    let events = projections(&mut rx);
    assert_eq!(
        events.iter().map(|e| e.kind).collect::<Vec<_>>(),
        vec![GatewayProjectionKind::IdentityRemoved]
    );

    // Repeating project_runtime_binding after removal emits zero resurrection frames.
    state.ws.project_runtime_binding(&sid, &agent_id).await;
    assert!(projections(&mut rx).is_empty());
}

#[tokio::test]
async fn bounded_reread_refusal_when_concurrent_project_keeps_bumping_generation() {
    let (_dir, _store, state, publisher, sid, aid) = fixture(Path::Identity).await;
    let agent_id = AgentId(aid.clone());
    let mut rx = publisher.subscribe();

    let ws = state.ws.clone();
    let sid_str = sid.0.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_hook = attempts.clone();

    state
        .ws
        .project_runtime_binding_with_hook(&sid, &agent_id, move |attempt| {
            let ws = ws.clone();
            let sid_str = sid_str.clone();
            let attempts = attempts_hook.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                ws.project(GatewayProjectionEffect {
                    event_id: format!("concurrent-bump-{attempt}"),
                    occurred_at: nexus_common::now(),
                    kind: GatewayProjectionKind::PresenceChanged,
                    payload: serde_json::json!({
                        "runtimeId": sid_str,
                        "presence": "online",
                        "paused": false,
                    }),
                })
                .await;
            }
        })
        .await;

    assert_eq!(attempts.load(Ordering::SeqCst), 8);
    let events = projections(&mut rx);
    assert_eq!(events.len(), 8);
    assert!(events
        .iter()
        .all(|e| e.kind == GatewayProjectionKind::PresenceChanged));

    // An uncontended binding call after the bounded refusal still succeeds cleanly.
    state.ws.project_runtime_binding(&sid, &agent_id).await;
    let uncontended = projections(&mut rx);
    assert_eq!(
        uncontended.iter().map(|e| e.kind).collect::<Vec<_>>(),
        vec![
            GatewayProjectionKind::IdentityUpserted,
            GatewayProjectionKind::RuntimeUpserted,
        ]
    );
}
