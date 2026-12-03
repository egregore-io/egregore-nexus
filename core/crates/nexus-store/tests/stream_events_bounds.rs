use std::collections::HashSet;
use std::sync::Arc;

use nexus_contracts::ids::SessionId;
use nexus_store::repos::{AgentSessionMessages, StreamEvents, StreamEventsBounds};
use nexus_store::Store;

async fn migrated() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

#[tokio::test]
async fn per_session_row_cap_retains_newest_and_leaves_other_sessions_untouched() {
    let store = migrated().await;
    let streams = StreamEvents::new(&store);
    let target = SessionId("s_target".to_string());
    let other = SessionId("s_other".to_string());
    let bounds = StreamEventsBounds {
        max_rows_per_session: 3,
        max_bytes_per_session: 1024 * 1024,
        max_global_rows: 100,
        max_global_bytes: 1024 * 1024,
    };

    let other_id = streams
        .append_with_bounds(&other, "text", "{\"text\":\"other\"}", bounds)
        .await
        .unwrap();

    let mut target_ids = Vec::new();
    for idx in 0..5 {
        let id = streams
            .append_with_bounds(
                &target,
                "text",
                &format!("{{\"idx\":{idx}}}"),
                bounds,
            )
            .await
            .unwrap();
        target_ids.push(id);
    }

    assert_eq!(streams.count_session(&target).await.unwrap(), 3);
    assert_eq!(streams.count_session(&other).await.unwrap(), 1);
    assert_eq!(streams.count_all().await.unwrap(), 4);
    assert_eq!(streams.evicted_through(&target).await, Some(target_ids[1]));
    assert_eq!(streams.evicted_through(&other).await, None);

    let retained = streams.since(&target, 0).await.unwrap();
    let retained_ids: Vec<i64> = retained.iter().map(|row| row.id).collect();
    assert_eq!(retained_ids, target_ids[2..]);

    let other_rows = streams.since(&other, 0).await.unwrap();
    assert_eq!(other_rows.len(), 1);
    assert_eq!(other_rows[0].id, other_id);
}

#[tokio::test]
async fn per_session_byte_cap_trims_oldest_and_preserves_oversized_newest_row() {
    let store = migrated().await;
    let streams = StreamEvents::new(&store);
    let session = SessionId("s_bytes".to_string());
    let bounds = StreamEventsBounds {
        max_rows_per_session: 100,
        max_bytes_per_session: 50,
        max_global_rows: 100,
        max_global_bytes: 1024 * 1024,
    };

    let p20 = "a".repeat(20);
    let id1 = streams
        .append_with_bounds(&session, "text", &p20, bounds)
        .await
        .unwrap();
    let id2 = streams
        .append_with_bounds(&session, "text", &p20, bounds)
        .await
        .unwrap();
    let id3 = streams
        .append_with_bounds(&session, "text", &p20, bounds)
        .await
        .unwrap();

    // 20 + 20 + 20 = 60 > 50, so only id1 is evicted, leaving id2 + id3 (40 bytes).
    assert_eq!(streams.count_session(&session).await.unwrap(), 2);
    assert_eq!(streams.evicted_through(&session).await, Some(id1));
    let retained_ids: Vec<i64> = streams
        .since(&session, 0)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(retained_ids, vec![id2, id3]);

    // Multi-byte UTF-8 payload: 10 chars = 40 bytes; 40 + 40 = 80 > 50 -> evicts id2, id3 (40),
    // keeping only id4 (40 bytes <= 50).
    let utf8_40 = "🔥".repeat(10);
    assert_eq!(utf8_40.len(), 40);
    let id4 = streams
        .append_with_bounds(&session, "text", &utf8_40, bounds)
        .await
        .unwrap();
    assert_eq!(streams.count_session(&session).await.unwrap(), 1);
    assert_eq!(streams.evicted_through(&session).await, Some(id3));
    assert_eq!(
        streams
            .since(&session, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        vec![id4]
    );

    // Single payload larger than max_bytes_per_session: older id4 is evicted, newest id5 is kept.
    let oversized = "z".repeat(120);
    let id5 = streams
        .append_with_bounds(&session, "text", &oversized, bounds)
        .await
        .unwrap();
    assert_eq!(streams.count_session(&session).await.unwrap(), 1);
    assert_eq!(streams.evicted_through(&session).await, Some(id4));
    let retained = streams.since(&session, 0).await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].id, id5);
    assert_eq!(retained[0].data, oversized);
}

#[tokio::test]
async fn global_row_and_byte_caps_evict_oldest_across_sessions() {
    let store = migrated().await;
    let streams = StreamEvents::new(&store);

    let row_bounds = StreamEventsBounds {
        max_rows_per_session: 10,
        max_bytes_per_session: 1024 * 1024,
        max_global_rows: 4,
        max_global_bytes: 1024 * 1024,
    };
    let sa = SessionId("s_a".to_string());
    let sb = SessionId("s_b".to_string());

    let a1 = streams
        .append_with_bounds(&sa, "text", "a1", row_bounds)
        .await
        .unwrap();
    let b1 = streams
        .append_with_bounds(&sb, "text", "b1", row_bounds)
        .await
        .unwrap();
    let a2 = streams
        .append_with_bounds(&sa, "text", "a2", row_bounds)
        .await
        .unwrap();
    let b2 = streams
        .append_with_bounds(&sb, "text", "b2", row_bounds)
        .await
        .unwrap();
    let a3 = streams
        .append_with_bounds(&sa, "text", "a3", row_bounds)
        .await
        .unwrap();
    let b3 = streams
        .append_with_bounds(&sb, "text", "b3", row_bounds)
        .await
        .unwrap();

    assert_eq!(streams.count_all().await.unwrap(), 4);
    assert_eq!(streams.count_session(&sa).await.unwrap(), 2);
    assert_eq!(streams.count_session(&sb).await.unwrap(), 2);
    assert_eq!(streams.evicted_through(&sa).await, Some(a1));
    assert_eq!(streams.evicted_through(&sb).await, Some(b1));
    assert_eq!(
        streams
            .since(&sa, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![a2, a3]
    );
    assert_eq!(
        streams
            .since(&sb, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![b2, b3]
    );

    // Now test global byte cap across multiple sessions on a fresh store.
    let byte_store = migrated().await;
    let byte_streams = StreamEvents::new(&byte_store);
    let byte_bounds = StreamEventsBounds {
        max_rows_per_session: 100,
        max_bytes_per_session: 1_000,
        max_global_rows: 100,
        max_global_bytes: 100,
    };
    let sx = SessionId("s_x".to_string());
    let sy = SessionId("s_y".to_string());
    let sz = SessionId("s_z".to_string());
    let payload40 = "x".repeat(40);

    let x1 = byte_streams
        .append_with_bounds(&sx, "text", &payload40, byte_bounds)
        .await
        .unwrap();
    let y1 = byte_streams
        .append_with_bounds(&sy, "text", &payload40, byte_bounds)
        .await
        .unwrap();
    let z1 = byte_streams
        .append_with_bounds(&sz, "text", &payload40, byte_bounds)
        .await
        .unwrap();

    assert_eq!(byte_streams.count_all().await.unwrap(), 2);
    assert_eq!(byte_streams.count_session(&sx).await.unwrap(), 0);
    assert_eq!(byte_streams.evicted_through(&sx).await, Some(x1));
    assert_eq!(byte_streams.evicted_through(&sy).await, None);
    assert_eq!(byte_streams.evicted_through(&sz).await, None);
    assert_eq!(byte_streams.since(&sy, 0).await.unwrap()[0].id, y1);
    assert_eq!(byte_streams.since(&sz, 0).await.unwrap()[0].id, z1);
}

#[tokio::test]
async fn monotonic_ids_and_periodic_shrink_preserved_after_eviction() {
    let store = migrated().await;
    let streams = StreamEvents::new(&store);
    let session = SessionId("s_mono".to_string());
    let bounds = StreamEventsBounds {
        max_rows_per_session: 5,
        max_bytes_per_session: 1024 * 1024,
        max_global_rows: 10,
        max_global_bytes: 1024 * 1024,
    };

    let mut ids = Vec::with_capacity(300);
    let mut prev = 0_i64;
    for idx in 0..300 {
        let id = streams
            .append_with_bounds(&session, "text", &format!("msg-{idx}"), bounds)
            .await
            .unwrap();
        assert!(id > prev, "id {id} must strictly exceed previous id {prev}");
        prev = id;
        ids.push(id);
    }

    assert_eq!(streams.count_all().await.unwrap(), 5);
    assert_eq!(streams.count_session(&session).await.unwrap(), 5);
    let (retained, evicted) = streams.since_with_eviction(&session, 0).await.unwrap();
    assert_eq!(evicted, Some(ids[294]));
    assert_eq!(
        retained.into_iter().map(|r| r.id).collect::<Vec<_>>(),
        ids[295..]
    );
}

#[tokio::test]
async fn concurrent_appends_return_distinct_monotonic_ids_within_bounds() {
    let store = Arc::new(migrated().await);
    let bounds = StreamEventsBounds {
        max_rows_per_session: 10,
        max_bytes_per_session: 1024 * 1024,
        max_global_rows: 15,
        max_global_bytes: 1024 * 1024,
    };

    let mut handles = Vec::new();
    for worker in 0..8 {
        let store = store.clone();
        handles.push(tokio::spawn(async move {
            let streams = StreamEvents::new(&store);
            let session = SessionId(format!("s_worker_{}", worker % 3));
            let mut local_ids = Vec::with_capacity(25);
            for seq in 0..25 {
                let id = streams
                    .append_with_bounds(
                        &session,
                        "text",
                        &format!("{{\"worker\":{worker},\"seq\":{seq}}}"),
                        bounds,
                    )
                    .await
                    .unwrap();
                local_ids.push(id);
            }
            local_ids
        }));
    }

    let mut seen = HashSet::new();
    for handle in handles {
        let ids = handle.await.unwrap();
        for window in ids.windows(2) {
            assert!(window[1] > window[0], "worker ids must increase monotonically");
        }
        for id in ids {
            assert!(id > 0);
            assert!(seen.insert(id), "duplicate stream_events id {id}");
        }
    }
    assert_eq!(seen.len(), 200);

    let streams = StreamEvents::new(&store);
    assert!(streams.count_all().await.unwrap() <= 15);
}

#[tokio::test]
async fn explicit_eviction_and_prune_keep_tracker_consistent() {
    let store = migrated().await;
    let streams = StreamEvents::new(&store);
    let messages = AgentSessionMessages::new(&store);
    let s1 = SessionId("s_1".to_string());
    let s2 = SessionId("s_2".to_string());
    let bounds = StreamEventsBounds {
        max_rows_per_session: 3,
        max_bytes_per_session: 1024 * 1024,
        max_global_rows: 100,
        max_global_bytes: 1024 * 1024,
    };

    let mut s1_ids = Vec::new();
    for idx in 0..6 {
        s1_ids.push(
            streams
                .append(&s1, "text", &format!("row-{idx}"))
                .await
                .unwrap(),
        );
    }
    for idx in 0..2 {
        streams
            .append(&s2, "text", &format!("other-{idx}"))
            .await
            .unwrap();
    }

    assert_eq!(streams.evict_session_through(&s1, s1_ids[1]).await.unwrap(), 2);
    assert_eq!(streams.evicted_through(&s1).await, Some(s1_ids[1]));
    assert_eq!(streams.count_session(&s1).await.unwrap(), 4);
    assert_eq!(streams.count_all().await.unwrap(), 6);

    assert_eq!(
        messages
            .prune_stream_events_before(&s1, s1_ids[4])
            .await
            .unwrap(),
        2
    );
    assert_eq!(streams.evicted_through(&s1).await, Some(s1_ids[3]));
    assert_eq!(streams.count_session(&s1).await.unwrap(), 2);
    assert_eq!(streams.count_all().await.unwrap(), 4);

    // Appending 2 more rows with max_rows_per_session = 3 should bring s1 from 2 -> 4 -> evict id5.
    let id7 = streams
        .append_with_bounds(&s1, "text", "row-6", bounds)
        .await
        .unwrap();
    let id8 = streams
        .append_with_bounds(&s1, "text", "row-7", bounds)
        .await
        .unwrap();

    assert_eq!(streams.count_session(&s1).await.unwrap(), 3);
    assert_eq!(streams.evicted_through(&s1).await, Some(s1_ids[4]));
    assert_eq!(
        streams
            .since(&s1, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![s1_ids[5], id7, id8]
    );
    assert_eq!(streams.count_session(&s2).await.unwrap(), 2);
}
