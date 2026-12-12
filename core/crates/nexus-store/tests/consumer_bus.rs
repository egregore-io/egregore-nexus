use nexus_store::daemon_store::DaemonStore;
use nexus_store::repos::consumer_bus::{ConsumerBus, Principal};
use serde_json::{json, Value};

#[tokio::test]
async fn t1293_timeout_notice_is_private_and_never_contains_application_bytes() {
    let db = DaemonStore::open(":memory:").await.unwrap();
    for name in ["publisher", "worker", "other"] {
        call(&db, name, "register", json!({}), 1).await;
    }
    let sent = call(
        &db,
        "publisher",
        "send",
        json!({
            "to":"worker","payload":"AP+A","headers":{"custom":"private"},"ttlMs":5
        }),
        2,
    )
    .await;
    let selector = json!({"channel":"sys.delivery.expired"});
    let notice = call(&db, "publisher", "receive", selector.clone(), 7).await;
    let row = &notice["deliveries"][0];
    assert_eq!(row["messageId"], sent["id"]);
    assert_eq!(row["destination"], "worker");
    assert_eq!(row["reason"], "timeout");
    assert_eq!(row["payload"], "");
    assert!(row.get("headers").is_none());
    assert_eq!(
        call(&db, "other", "receive", selector.clone(), 7).await["deliveries"],
        json!([])
    );
    assert_eq!(
        call(&db, "publisher", "receive", selector, 7 + 86_400_000).await["deliveries"],
        json!([])
    );
}

#[tokio::test]
async fn t1293_mixed_native_and_pull_commit_once_or_not_at_all() {
    let db = DaemonStore::open(":memory:").await.unwrap();
    let store = db.compatibility_store();
    let bus = ConsumerBus::new(&store);
    let mut native = Principal::consumer("a_one", "one");
    native.agent = Some("a_one");
    native.runtime = Some("s_one");
    bus.request(native, "register", json!({"ttlMs":5000}), 0)
        .await
        .unwrap();
    call(
        &db,
        "p",
        "create",
        json!({"channel":"all","channelType":"normal"}),
        1,
    )
    .await;
    call(&db, "two", "register", json!({}), 1).await;
    for (id, name) in [("a_one", "one"), ("two", "two")] {
        bus.request(
            Principal::consumer(id, name),
            "subscribe",
            json!({"channel":"all"}),
            2,
        )
        .await
        .unwrap();
    }
    let send = json!({"channel":"all","payload":"AP+A","idempotencyKey":"k"});
    assert!(bus
        .request(Principal::consumer("p", "p"), "send", send.clone(), 3)
        .await
        .is_err());
    let mut p = Principal::consumer("p", "p");
    p.adapter = Some(&|local, v| Ok(json!({"message":{"id":local},"busEnvelope":v})));
    let receipt = bus.request(p, "send", send.clone(), 4).await.unwrap();
    assert_eq!(receipt["fanout"], 2);
    assert_eq!(receipt["rehydrate"][0][1], "a_one");
    let retry = call(&db, "p", "send", send, 5).await;
    assert_eq!(retry["id"], receipt["id"]);
    assert!(retry.get("rehydrate").is_none());
    let batch = call(&db, "two", "receive", json!({}), 6).await;
    assert_eq!(batch["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(batch["deliveries"][0]["messageId"], receipt["id"]);
    let mut rows=store.identity_conn().query("SELECT p.expires,d.state FROM delivery_obligations d JOIN bus_positions p USING(message_id) WHERE p.consumer='a_one'",()).await.unwrap();
    let native = rows.next().await.unwrap().unwrap();
    assert_eq!(native.get::<i64>(0).unwrap(), 5004);
    assert_eq!(native.get::<String>(1).unwrap(), "pending");
}

#[tokio::test]
async fn group_is_competing_and_no_lease_can_settle_another_owner() {
    let db = DaemonStore::open(":memory:").await.unwrap();
    call(
        &db,
        "p",
        "create",
        json!({"channel":"events","channelType":"normal"}),
        1,
    )
    .await;
    for name in ["a", "b"] {
        call(&db, name, "register", json!({}), 2).await;
        call(
            &db,
            name,
            "subscribe",
            json!({"channel":"events","group":"team"}),
            3,
        )
        .await;
    }
    for n in 4..8 {
        call(
            &db,
            "p",
            "send",
            json!({"channel":"events","payload":"YQ=="}),
            n,
        )
        .await;
    }
    for name in ["a", "b"] {
        let page = call(&db, name, "receive", json!({"limit":1}), 8).await;
        assert_eq!(page["deliveries"].as_array().unwrap().len(), 1);
        let store = db.compatibility_store();
        let bus = ConsumerBus::new(&store);
        let foreign = bus
            .request(
                Principal::consumer("stranger", "stranger"),
                "ack",
                json!({"name":name,"ids":[page["deliveries"][0]["id"]]}),
                9,
            )
            .await;
        assert!(foreign.is_err());
        assert!(bus
            .request(
                Principal::consumer(name, name),
                "ack",
                json!({"cursor":999}),
                10
            )
            .await
            .is_err());
        assert_eq!(
            call(&db, name, "receive", json!({}), 11).await["deliveries"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn stale_leases_cannot_ack_or_nack_and_discard_is_scoped() {
    let db = DaemonStore::open(":memory:").await.unwrap();
    call(&db, "sink", "register", json!({"ttlMs":10}), 0).await;
    for _ in 0..2 {
        call(&db, "p", "send", json!({"to":"sink","payload":"YQ=="}), 1).await;
    }
    let page = call(&db, "sink", "receive", json!({"leaseMs":2}), 2).await;
    let id = page["deliveries"][0]["id"].clone();
    assert_eq!(
        call(&db, "sink", "ack", json!({"ids":[id]}), 4).await["count"],
        0
    );
    assert_eq!(
        call(
            &db,
            "sink",
            "dlq",
            json!({"action":"discard","ids":[id]}),
            11
        )
        .await["count"],
        1
    );
    let page = call(&db, "sink", "dlq", json!({"action":"list"}), 12).await;
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
}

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
