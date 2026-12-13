//! T-1004: after the Gateway accepts a projection loss boundary, the daemon republishes durable
//! identities and threads whose original projection events were evicted from the backlog.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::projection_state_resync::{
    republish_projection_state, spawn_projection_state_resync,
};
use nexus_common::{GatewayProjectionBacklogConfig, GatewayProjectionDeliveryMode};
use nexus_contracts::{
    EventSink, GatewayProjectionEffect, GatewayProjectionKind, ThreadId, WsEvent,
};
use nexus_store::repos::{Agents, NewAgent, Threads};
use nexus_store::Store;

#[derive(Default)]
struct CaptureEvents(Mutex<Vec<GatewayProjectionEffect>>);

impl CaptureEvents {
    fn effects(&self) -> Vec<GatewayProjectionEffect> {
        self.0.lock().unwrap().clone()
    }
}

#[async_trait]
impl EventSink for CaptureEvents {
    async fn emit(&self, _event: WsEvent) {}

    async fn project(&self, effect: GatewayProjectionEffect) {
        self.0.lock().unwrap().push(effect);
    }
}

async fn seeded_store() -> Arc<Store> {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    for (id, name) in [("a_milan_agent", "milan-agent"), ("a_mike", "mike")] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: id.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some("other".into()),
                role: None,
                tier: None,
                owner: None,
            })
            .await
            .unwrap();
    }
    let thread_id = ThreadId("t_beacon_milan".into());
    Threads::new(&store)
        .create(&thread_id, "beacon-milan", "default", "milan-agent")
        .await
        .unwrap();
    Threads::new(&store)
        .add_member(&thread_id, "milan-agent")
        .await
        .unwrap();
    store
}

#[tokio::test]
async fn republish_emits_every_identity_and_thread_with_membership() {
    let store = seeded_store().await;
    let events = CaptureEvents::default();

    let report = republish_projection_state(&store, &events).await;

    assert_eq!(report.identities, 2);
    assert_eq!(report.threads, 1);
    assert_eq!(report.failures, 0);
    let effects = events.effects();
    let identity_names = effects
        .iter()
        .filter(|effect| effect.kind == GatewayProjectionKind::IdentityUpserted)
        .map(|effect| effect.payload["name"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(identity_names.len(), 2);
    assert!(identity_names.contains(&"milan-agent".to_string()));
    assert!(identity_names.contains(&"mike".to_string()));
    for effect in &effects {
        if effect.kind == GatewayProjectionKind::IdentityUpserted {
            assert_eq!(effect.payload["kind"], "local.agent");
            assert!(effect.payload["accessGrants"].is_array());
        }
    }

    let thread_kinds = effects
        .iter()
        .filter(|effect| effect.payload.get("threadId").is_some())
        .map(|effect| effect.kind)
        .collect::<Vec<_>>();
    assert_eq!(
        thread_kinds,
        vec![
            GatewayProjectionKind::ThreadDeclared,
            GatewayProjectionKind::ThreadMembershipChanged,
        ],
        "a declaration always precedes its membership"
    );
    let declared = effects
        .iter()
        .find(|effect| effect.kind == GatewayProjectionKind::ThreadDeclared)
        .unwrap();
    assert_eq!(declared.payload["threadId"], "t_beacon_milan");
    assert_eq!(declared.payload["name"], "beacon-milan");

    // Every republished event is new to the backlog: it must never be dropped as a duplicate.
    let again = CaptureEvents::default();
    republish_projection_state(&store, &again).await;
    for effect in again.effects() {
        assert!(effects
            .iter()
            .all(|first| first.event_id != effect.event_id));
    }
}

#[tokio::test]
async fn a_resync_wake_republishes_durable_state() {
    let store = seeded_store().await;
    let publisher = GatewayStreamPublisher::new_with_projection_config(
        64,
        GatewayProjectionBacklogConfig {
            delivery_mode: GatewayProjectionDeliveryMode::Buffered,
            max_events: 2,
            max_bytes: 1_000_000,
            batch_events: 10,
        },
        "boot-a",
    );
    let events = Arc::new(CaptureEvents::default());
    let task = spawn_projection_state_resync(
        store,
        events.clone() as Arc<dyn EventSink>,
        publisher.state_resync_notifier(),
    );

    // No loss acknowledged yet: nothing is republished.
    assert!(!publisher.request_state_resync_if_required());

    // The ACK path wakes the republisher through this notifier (the backlog side is covered by
    // acking_past_an_overflow_gap_requests_a_state_resync).
    publisher.state_resync_notifier().notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while events.effects().len() < 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("republisher ran after the wake");
    assert_eq!(
        events.effects().len(),
        4,
        "2 identities + thread + membership"
    );
    task.abort();
}
