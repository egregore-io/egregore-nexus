use nexus_store::daemon_store::DaemonStore;
use nexus_store::repos::consumer_bus::{ConsumerBus, Principal};
use serde_json::{json, Value};

async fn call(db: &DaemonStore, name: &str, op: &str, p: Value, now: i64) -> Value {
    let store = db.compatibility_store();
    ConsumerBus::new(&store)
        .request(Principal::consumer(name, name), op, p, now)
        .await
        .unwrap()
}

#[tokio::test]
async fn lease_nack_cursor_and_deadline_survive_reopen() {
    let path = std::env::temp_dir().join(nexus_common::new_message_id().0);
    let open = || DaemonStore::open(path.to_str().unwrap());
    let db = open().await.unwrap();
    call(&db, "sink", "register", json!({"ttlMs":100}), 0).await;
    let send = json!({"to":"sink","payload":"AP+A","headers":{"x":"  "},"idempotencyKey":"k"});
    let first = call(&db, "source", "send", send.clone(), 1).await;
    assert_eq!(
        first["id"],
        call(&db, "source", "send", send, 2).await["id"]
    );
    call(
        &db,
        "source",
        "send",
        json!({"to":"sink","payload":"Yg==","ttlMs":200}),
        3,
    )
    .await;
    let batch = call(&db, "sink", "receive", json!({"leaseMs":10}), 4).await;
    let items = batch["deliveries"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["payload"], "AP+A");
    assert_eq!(items[0]["headers"]["x"], "  ");
    assert_eq!(items[1]["expiresAt"], 203);
    let ack = call(&db, "sink", "ack", json!({"ids":[items[1]["id"]]}), 5).await;
    assert!(ack["cursor"].as_i64().unwrap() < items[0]["sequence"].as_i64().unwrap());
    drop(db);
    let db = open().await.unwrap();
    assert_eq!(
        call(&db, "sink", "receive", json!({}), 13).await["deliveries"],
        json!([])
    );
    let retry = call(&db, "sink", "receive", json!({}), 14).await;
    assert_eq!(retry["deliveries"][0]["attempt"], 2);
    let id = &items[0]["id"];
    call(&db, "sink", "nack", json!({"ids":[id]}), 15).await;
    assert_eq!(
        call(&db, "sink", "receive", json!({}), 16).await["deliveries"][0]["attempt"],
        3
    );
    assert_eq!(
        call(&db, "sink", "ack", json!({"ids":[id]}), 101).await["count"],
        0
    );
    let list = call(&db, "sink", "dlq", json!({"action":"list"}), 102).await;
    assert_eq!(list["entries"][0]["id"], *id);
    assert!(list["entries"][0].get("payload").is_none());
    assert_eq!(
        call(&db, "sink", "dlq", json!({"action":"peek","ids":[id]}), 103).await["entries"][0]
            ["payload"],
        "AP+A"
    );
    call(
        &db,
        "sink",
        "dlq",
        json!({"action":"requeue","all":true}),
        104,
    )
    .await;
    let next = call(&db, "sink", "receive", json!({}), 105).await;
    assert_ne!(next["deliveries"][0]["id"], *id);
    assert_eq!(next["deliveries"][0]["messageId"], first["id"]);
    assert_eq!(next["deliveries"][0]["expiresAt"], 204);
    assert_eq!(
        call(
            &db,
            "sink",
            "dlq",
            json!({"action":"list"}),
            204 + 86_400_000
        )
        .await["entries"],
        json!([])
    );
    drop(db);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn channels_group_fanout_and_latest_drop() {
    let db = DaemonStore::open(":memory:").await.unwrap();
    for (channel, kind) in [("jobs", "normal"), ("live", "ephemeral")] {
        call(
            &db,
            "p",
            "create",
            json!({"channel":channel,"channelType":kind}),
            1,
        )
        .await;
    }
    for name in ["a", "b", "c"] {
        call(&db, name, "register", json!({}), 2).await;
        call(
            &db,
            name,
            "subscribe",
            json!({"channel":"jobs","group":if name=="c" {None} else {Some("g")}}),
            3,
        )
        .await;
    }
    let result = call(
        &db,
        "p",
        "send",
        json!({"channel":"jobs","payload":"AA=="}),
        4,
    )
    .await;
    assert_eq!(result["fanout"], 2);
    for payload in ["AA==", "AQ=="] {
        call(
            &db,
            "p",
            "send",
            json!({"channel":"live","payload":payload,"key":"k","ttlMs":5}),
            5,
        )
        .await;
    }
    let latest = call(&db, "c", "receive", json!({"channel":"live"}), 6).await;
    assert_eq!(latest["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(latest["deliveries"][0]["payload"], "AQ==");
    assert_eq!(
        call(&db, "c", "receive", json!({"channel":"live"}), 10).await["deliveries"],
        json!([])
    );
    assert_eq!(
        call(&db, "c", "dlq", json!({"action":"list"}), 10).await["entries"],
        json!([])
    );
    let list = call(&db, "c", "dlq", json!({"action":"list"}), 1_800_004).await;
    assert_eq!(list["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        call(
            &db,
            "c",
            "dlq",
            json!({"action":"expire","all":true}),
            1_800_005
        )
        .await["count"],
        1
    );
}
