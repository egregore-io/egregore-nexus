use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::operator_provenance::{
    compute_file_sha256, OsProcessProvenanceProbe, PeerProvenance, ProcessProvenanceProbe,
    ProcessSnapshot, ProcessTtyInfo,
};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::{
    DaemonStore, LensBatchRequest, LensChangeVisibility, LensExpectChanges, LensWriteOp,
    LensWriteOpKind, SqliteLensStore,
};
use serde_json::{json, Map, Value};

fn local_operator(name: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        kind: Kind::Human,
        locality: Locality::Local,
        tier: Tier::Admin,
        access: None,
        principal_id: Some(format!("local:{name}")),
        agent_id: None,
        client_key: None,
        device_authority: None,
    }
}

fn paired_device_with_access(device_id: &str, access: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(device_id.into()),
        project: "default".into(),
        session_id: Some(format!("dev-{device_id}")),
        runtime_id: Some(format!("dev-{device_id}")),
        kind: Kind::Human,
        locality: Locality::External,
        tier: Tier::Agent,
        access: Some(access.into()),
        principal_id: Some(format!("device:{device_id}")),
        agent_id: None,
        client_key: None,
        device_authority: None,
    }
}

fn paired_device(device_id: &str) -> DaemonIpcCaller {
    paired_device_with_access(device_id, "read,message,operate")
}

fn untrusted_agent(agent_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(agent_id.into()),
        project: "default".into(),
        session_id: Some(format!("s_{agent_id}")),
        runtime_id: Some(format!("s_{agent_id}")),
        kind: Kind::Agent,
        locality: Locality::Local,
        tier: Tier::Agent,
        access: None,
        principal_id: Some(format!("agent:{agent_id}")),
        agent_id: Some(agent_id.into()),
        client_key: None,
        device_authority: None,
    }
}

fn system_script_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("automation-script".into()),
        project: "default".into(),
        session_id: None,
        runtime_id: None,
        kind: Kind::App,
        locality: Locality::Local,
        tier: Tier::System,
        access: None,
        principal_id: Some("system:automation".into()),
        agent_id: None,
        client_key: None,
        device_authority: None,
    }
}

async fn ipc_query(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> nexus_contracts::DaemonIpcResponse {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: format!("req_{}", uuid::Uuid::new_v4()),
        token: "test-ipc-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };
    daemon_ipc::handle_request(state, "test-ipc-tok", req).await
}

#[tokio::test]
async fn nexus_neither_opens_the_store_nor_answers_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let db = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(Arc::new(db.compatibility_store()), &cfg);
    assert!(state.lens_store.is_none());
    for method in ["read", "batch", "receipt", "changes"] {
        let method = format!("lens.store.{method}");
        for caller in [None, Some(local_operator("owner"))] {
            let answer = ipc_query(&state, caller, &method, json!({})).await;
            let error = answer.error.unwrap();
            assert_eq!(error.message, "not available", "{method}");
            assert_eq!(error.code, codes::NOT_FOUND, "{method}");
        }
    }
    assert!(!dir.path().join("lens").exists());
}

async fn build_state(
    dir: &tempfile::TempDir,
    boot_epoch: &str,
    change_retention: i64,
) -> (DaemonStore, AppState) {
    let db_path = dir.path().join("nexus.db");
    let db = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(db.compatibility_store());
    let lens_path = dir.path().join("lens").join("lens.db");
    let lens_store =
        SqliteLensStore::open_with_retention(&lens_path, change_retention, 5000).unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &cfg).with_lens_store(lens_store);
    nexus_store::repos::DaemonState::new(&store)
        .set_boot_epoch(boot_epoch, nexus_common::now())
        .await
        .unwrap();
    (db, state)
}

#[tokio::test]
async fn lens_store_threads_tables_read_guarded_batch_and_live_changes() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "boot_epoch_1", 1000).await;
    let desktop = local_operator("owner");
    let phone = paired_device("phone-1");

    // 1. The embedded backend creates thread, entry and attachment tables on open.
    let subject = "file:README.md:line:12";
    let create_resp = ipc_query(
        &state,
        Some(desktop.clone()),
        "lens.store.batch",
        json!({
            "subject": subject,
            "mutationId": "mut_create_1",
            "expectedRevision": 0,
            "visibility": "shared",
            "operation": "comments.create",
            "operations": [
                {
                    "op": "insert",
                    "table": "comment_threads",
                    "row": {
                        "id": "th_1",
                        "ref_number": 1,
                        "subject_kind": "file",
                        "subject_version": 1,
                        "subject_key": subject,
                        "subject_json": "{\"path\":\"README.md\",\"line\":12}",
                        "project_id": "proj_1",
                        "title": "Review header",
                        "state": "open",
                        "created_at": 1000.0
                    },
                    "expectChanges": { "min": 1, "max": 1 }
                },
                {
                    "op": "insert",
                    "table": "comment_entries",
                    "row": {
                        "id": "ent_1",
                        "address": "TH-1:001",
                        "thread_id": "th_1",
                        "number": 1,
                        "kind": "note",
                        "author_type": "user",
                        "author_id": "local:owner",
                        "author_label": "Owner",
                        "source": "local_user",
                        "body": "Initial review comment",
                        "created_at": 1000.0
                    },
                    "expectChanges": { "min": 1, "max": 1 }
                },
                {
                    "op": "insert",
                    "table": "comment_entry_attachments",
                    "rows": [
                        {"entry_id":"ent_1", "number":11, "attachment_id":"att_notes",
                         "name":"notes.txt", "type":"text/plain", "size":0},
                        {"entry_id":"ent_1", "number":1, "attachment_id":"att_photo",
                         "name":"photo.png", "type":"image/png", "size":52428801}
                    ],
                    "expectChanges": { "min": 2, "max": 2 }
                }
            ]
        }),
    )
    .await;
    assert!(create_resp.error.is_none(), "create batch failed: {:?}", create_resp.error);
    let created = create_resp.result.unwrap();
    assert_eq!(created["revision"], 1);
    let seq1 = created["seq"].as_i64().unwrap();
    assert!(seq1 >= 1);

    let attachments = ipc_query(
        &state,
        Some(phone.clone()),
        "lens.store.read",
        json!({
            "table": "comment_entry_attachments",
            "filter": [{ "col": "entry_id", "op": "eq", "value": "ent_1" }],
            "orderBy": [{ "col": "number", "dir": "asc" }],
            "subject": subject
        }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(attachments["revision"], 1);
    assert_eq!(attachments["rows"][0]["attachment_id"], "att_photo");
    assert_eq!(attachments["rows"][0]["type"], "image/png");
    assert_eq!(attachments["rows"][0]["size"], 52428801);
    assert_eq!(attachments["rows"][1]["name"], "notes.txt");
    assert_eq!(attachments["rows"][1]["size"], 0);

    let attachment = json!({
        "entry_id":"ent_1", "number":2, "attachment_id":"att_data",
        "name":"data.csv", "type":"text/csv", "size":12
    });
    for (field, value) in [
        ("entry_id", json!("missing")),
        ("number", json!(1)),
        ("number", json!(0)),
        ("number", json!(1.5)),
        ("attachment_id", json!(null)),
        ("name", json!(null)),
        ("type", json!(null)),
        ("size", json!(null)),
        ("size", json!(-1)),
        ("size", json!(0.5)),
    ] {
        let mut row = attachment.clone();
        row[field] = value;
        let refused = ipc_query(
            &state,
            Some(desktop.clone()),
            "lens.store.batch",
            json!({
                "subject": subject, "mutationId": uuid::Uuid::new_v4().to_string(),
                "expectedRevision": 1,
                "operations": [{"op":"insert", "table":"comment_entry_attachments", "row":row}]
            }),
        )
        .await;
        let err = refused.error.expect("invalid attachment must be refused");
        assert_eq!(err.data.as_ref().unwrap()["kind"], "constraint_violation");
    }

    // 2. Append-only trigger (trg_comment_entries_append_only) is preserved by the backend and
    //    rejects an update on comment_entries as 409 constraint_violation.
    let tamper_resp = ipc_query(
        &state,
        Some(desktop.clone()),
        "lens.store.batch",
        json!({
            "subject": subject,
            "mutationId": "mut_tamper_entry",
            "expectedRevision": 1,
            "operations": [{
                "op": "update",
                "table": "comment_entries",
                "set": { "body": "mutated" },
                "filter": [{ "col": "id", "op": "eq", "value": "ent_1" }]
            }]
        }),
    )
    .await;
    assert!(tamper_resp.error.is_some());
    let tamper_err = tamper_resp.error.unwrap();
    assert_eq!(tamper_err.code, codes::CONFLICT);
    assert_eq!(tamper_err.data.as_ref().unwrap()["kind"], "constraint_violation");

    // 3. Paired phone reads the thread snapshot paired with exact (revision, seq).
    let read_resp = ipc_query(
        &state,
        Some(phone.clone()),
        "lens.store.read",
        json!({
            "table": "comment_entries",
            "filter": [{ "col": "thread_id", "op": "eq", "value": "th_1" }],
            "orderBy": [{ "col": "number", "dir": "asc" }],
            "subject": subject
        }),
    )
    .await;
    assert!(read_resp.error.is_none(), "read failed: {:?}", read_resp.error);
    let read_val = read_resp.result.unwrap();
    assert_eq!(read_val["revision"], 1);
    assert_eq!(read_val["seq"], seq1);
    assert_eq!(read_val["rows"].as_array().unwrap().len(), 1);
    assert_eq!(read_val["rows"][0]["body"], "Initial review comment");

    // 4. Desktop starts a live long-poll change subscription; paired phone appends a reply ->
    //    desktop wakes immediately without polling.
    let state_clone = state.clone();
    let desktop_clone = desktop.clone();
    let sub_task = tokio::spawn(async move {
        ipc_query(
            &state_clone,
            Some(desktop_clone),
            "lens.store.changes",
            json!({
                "subject": subject,
                "afterSeq": seq1,
                "waitMs": 5000,
                "expectedBootEpoch": "boot_epoch_1"
            }),
        )
        .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    let reply_resp = ipc_query(
        &state,
        Some(phone.clone()),
        "lens.store.batch",
        json!({
            "subject": subject,
            "mutationId": "mut_phone_reply_2",
            "expectedRevision": 1,
            "visibility": "shared",
            "operation": "comments.append",
            "operations": [{
                "op": "insert",
                "table": "comment_entries",
                "row": {
                    "id": "ent_2",
                    "address": "TH-1:002",
                    "thread_id": "th_1",
                    "number": 2,
                    "kind": "note",
                    "author_type": "user",
                    "author_id": "device:phone-1",
                    "author_label": "Phone",
                    "source": "local_user",
                    "body": "Reply from paired phone",
                    "created_at": 2000.0
                },
                "expectChanges": { "min": 1, "max": 1 }
            }]
        }),
    )
    .await;
    assert!(reply_resp.error.is_none(), "phone reply failed: {:?}", reply_resp.error);
    let sub_resp = sub_task.await.unwrap();
    assert!(sub_resp.error.is_none(), "change wait failed: {:?}", sub_resp.error);
    let sub_val = sub_resp.result.unwrap();
    assert_eq!(sub_val["gap"], false);
    assert_eq!(sub_val["events"].as_array().unwrap().len(), 1);
    assert_eq!(sub_val["events"][0]["mutationId"], "mut_phone_reply_2");
    assert_eq!(sub_val["events"][0]["revision"], 2);

    // 5. In-process daemon writer submits a closed-client reply directly via AppState::lens_store.
    let mut row = Map::new();
    row.insert("id".into(), json!("ent_3_closed_client"));
    row.insert("address".into(), json!("TH-1:002:001"));
    row.insert("thread_id".into(), json!("th_1"));
    row.insert("number".into(), json!(3));
    row.insert("kind".into(), json!("reply"));
    row.insert("author_type".into(), json!("agent"));
    row.insert("author_id".into(), json!("agent:a_responder"));
    row.insert("author_label".into(), json!("Responder"));
    row.insert("source".into(), json!("relay"));
    row.insert("relay_provider_id".into(), json!("nexus"));
    row.insert("relay_message_id".into(), json!("m_closed_1"));
    row.insert("body".into(), json!("Reply delivered while all clients closed"));
    row.insert("created_at".into(), json!(3000.0));
    let daemon_res = state
        .lens_store
        .as_ref()
        .unwrap()
        .batch(LensBatchRequest {
            caller_principal: "agent:a_responder".into(),
            subject: subject.into(),
            mutation_id: "reply:m_closed_1".into(),
            intent_digest: "digest_closed_1".into(),
            expected_revision: Some(2),
            visibility: LensChangeVisibility::Shared,
            operation_label: "comments.reply_ingress".into(),
            operations: vec![LensWriteOp {
                op: LensWriteOpKind::Insert,
                table: "comment_entries".into(),
                row: Some(row),
                rows: None,
                set: None,
                filter: Vec::new(),
                conflict_columns: Vec::new(),
                expect_changes: Some(LensExpectChanges {
                    min: Some(1),
                    max: Some(1),
                }),
            }],
        })
        .await
        .unwrap();
    assert_eq!(daemon_res.revision, 3);

    // 6. Verify comment_entries.address supports filter eq/like, desc order, and UNIQUE constraint,
    //    and review_* tables & triggers are installed atomically alongside Threads tables.
    let by_addr_eq = ipc_query(
        &state,
        Some(desktop.clone()),
        "lens.store.read",
        json!({
            "table": "comment_entries",
            "filter": [{ "col": "address", "op": "eq", "value": "TH-1:002:001" }],
            "subject": subject
        }),
    )
    .await;
    assert!(by_addr_eq.error.is_none(), "{:?}", by_addr_eq.error);
    assert_eq!(by_addr_eq.result.unwrap()["rows"][0]["id"], "ent_3_closed_client");

    let by_addr_like = ipc_query(
        &state,
        Some(desktop.clone()),
        "lens.store.read",
        json!({
            "table": "comment_entries",
            "filter": [{ "col": "address", "op": "like", "value": "TH-1:002%" }],
            "orderBy": [{ "col": "address", "dir": "desc" }],
            "subject": subject
        }),
    )
    .await;
    assert!(by_addr_like.error.is_none(), "{:?}", by_addr_like.error);
    let like_rows = by_addr_like.result.unwrap()["rows"].as_array().unwrap().clone();
    assert_eq!(like_rows.len(), 2);
    assert_eq!(like_rows[0]["address"], "TH-1:002:001");
    assert_eq!(like_rows[1]["address"], "TH-1:002");

    let dup_addr = ipc_query(
        &state,
        Some(desktop.clone()),
        "lens.store.batch",
        json!({
            "subject": subject,
            "mutationId": "mut_dup_addr",
            "operations": [{
                "op": "insert",
                "table": "comment_entries",
                "row": {
                    "id": "ent_dup_addr",
                    "address": "TH-1:001",
                    "thread_id": "th_1",
                    "number": 4,
                    "kind": "note",
                    "author_type": "user",
                    "author_id": "local:owner",
                    "author_label": "Owner",
                    "source": "local_user",
                    "body": "duplicate address must fail",
                    "created_at": 4000.0
                }
            }]
        }),
    )
    .await;
    assert_eq!(dup_addr.error.unwrap().code, codes::CONFLICT);

    let review_read = ipc_query(
        &state,
        Some(desktop.clone()),
        "lens.store.read",
        json!({ "table": "review_files", "limit": 5 }),
    )
    .await;
    assert!(review_read.error.is_none(), "review_files table missing: {:?}", review_read.error);
}

#[tokio::test]
async fn lens_store_refuses_stale_write_duplicate_id_forbidden_row_and_cross_identity() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "boot_sec_1", 1000).await;
    let owner = local_operator("owner");
    let peer_device = paired_device("peer-phone");

    // Reserved internal table identifier rejected.
    let bad_read = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.read",
        json!({ "table": "_lens_mutation_receipts" }),
    )
    .await;
    assert!(bad_read.error.is_some());
    assert_eq!(bad_read.error.unwrap().code, codes::INVALID_PARAMS);

    // Commit rev 1 as primary operator (caller-only visibility).
    let sub = "item:review-thread-1";
    let first_params = json!({
        "subject": sub,
        "mutationId": "mut_owner_1",
        "expectedRevision": 0,
        "visibility": "caller",
        "operation": "comments.create",
        "operations": [{
            "op": "insert",
            "table": "comment_threads",
            "row": {
                "id": "th_owner",
                "ref_number": 10,
                "subject_kind": "ticket",
                "subject_version": 1,
                "subject_key": sub,
                "subject_json": "{}",
                "project_id": "proj_1",
                "state": "open",
                "created_at": 1000.0
            },
            "expectChanges": { "min": 1, "max": 1 }
        }]
    });
    assert!(ipc_query(&state, Some(owner.clone()), "lens.store.batch", first_params.clone()).await.error.is_none());

    // 1. Stale revision refused with 409 stale_revision { expected: 0, actual: 1 }.
    let stale = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": sub,
            "mutationId": "mut_owner_stale",
            "expectedRevision": 0,
            "operations": [{
                "op": "update",
                "table": "comment_threads",
                "set": { "state": "closed", "closed_at": 2000.0 },
                "filter": [{ "col": "id", "op": "eq", "value": "th_owner" }]
            }]
        }),
    )
    .await;
    assert!(stale.error.is_some());
    let stale_err = stale.error.unwrap();
    assert_eq!(stale_err.code, codes::CONFLICT);
    assert_eq!(stale_err.data.as_ref().unwrap()["kind"], "stale_revision");
    assert_eq!(stale_err.data.as_ref().unwrap()["actual"], 1);

    // 2. Exact duplicate mutationId by owner returns 409 duplicate_mutation_id WITH original receipt.
    let dup = ipc_query(&state, Some(owner.clone()), "lens.store.batch", first_params).await;
    assert!(dup.error.is_some());
    let dup_err = dup.error.unwrap();
    assert_eq!(dup_err.code, codes::CONFLICT);
    assert_eq!(dup_err.data.as_ref().unwrap()["kind"], "duplicate_mutation_id");
    assert_eq!(dup_err.data.as_ref().unwrap()["receipt"]["revision"], 1);

    // 3. Reused mutationId with different intent returns 409 mutation_id_conflict (no receipt).
    let conflict = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": sub,
            "mutationId": "mut_owner_1",
            "expectedRevision": 1,
            "operations": [{
                "op": "update",
                "table": "comment_threads",
                "set": { "state": "closed", "closed_at": 2000.0 },
                "filter": [{ "col": "id", "op": "eq", "value": "th_owner" }]
            }]
        }),
    )
    .await;
    assert!(conflict.error.is_some());
    let conf_err = conflict.error.unwrap();
    assert_eq!(conf_err.code, codes::CONFLICT);
    assert_eq!(conf_err.data.as_ref().unwrap()["kind"], "mutation_id_conflict");

    // 4. Second identity probing owner's mutationId via batch OR receipt -> 403 FORBIDDEN (zero leak).
    let peer_probe_batch = ipc_query(
        &state,
        Some(peer_device.clone()),
        "lens.store.batch",
        json!({
            "subject": sub,
            "mutationId": "mut_owner_1",
            "expectedRevision": 1,
            "operations": [{
                "op": "delete",
                "table": "comment_threads",
                "filter": [{ "col": "id", "op": "eq", "value": "th_owner" }]
            }]
        }),
    )
    .await;
    assert!(peer_probe_batch.error.is_some());
    assert_eq!(peer_probe_batch.error.unwrap().code, codes::FORBIDDEN);

    let peer_probe_rcpt = ipc_query(
        &state,
        Some(peer_device.clone()),
        "lens.store.receipt",
        json!({ "mutationId": "mut_owner_1" }),
    )
    .await;
    assert!(peer_probe_rcpt.error.is_some());
    assert_eq!(peer_probe_rcpt.error.unwrap().code, codes::FORBIDDEN);

    // Owner can read their own receipt cleanly.
    let owner_rcpt = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.receipt",
        json!({ "mutationId": "mut_owner_1" }),
    )
    .await;
    assert!(owner_rcpt.error.is_none());
    assert_eq!(owner_rcpt.result.unwrap()["receipt"]["revision"], 1);

    // 5. Caller-scoped change event from owner is invisible to second identity.
    let peer_changes = ipc_query(
        &state,
        Some(peer_device.clone()),
        "lens.store.changes",
        json!({ "afterSeq": 0 }),
    )
    .await;
    assert!(peer_changes.error.is_none());
    assert_eq!(peer_changes.result.unwrap()["events"].as_array().unwrap().len(), 0);

    // 6. Forbidden/missing row update with expectChanges.min=1 rolls back entire multi-op batch.
    let forbidden_row = ipc_query(
        &state,
        Some(peer_device.clone()),
        "lens.store.batch",
        json!({
            "subject": sub,
            "mutationId": "mut_peer_forbidden_row",
            "expectedRevision": 1,
            "operations": [
                {
                    "op": "insert",
                    "table": "comment_entries",
                    "row": {
                        "id": "ent_must_rollback",
                        "address": "TH-2:001",
                        "thread_id": "th_owner",
                        "number": 1,
                        "kind": "note",
                        "author_type": "user",
                        "author_id": "device:peer-phone",
                        "author_label": "Peer",
                        "source": "local_user",
                        "body": "should be rolled back",
                        "created_at": 9999.0
                    }
                },
                {
                    "op": "update",
                    "table": "comment_threads",
                    "set": { "state": "closed", "closed_at": 9999.0 },
                    "filter": [
                        { "col": "id", "op": "eq", "value": "th_owner" },
                        { "col": "project_id", "op": "eq", "value": "proj_other_forbidden" }
                    ],
                    "expectChanges": { "min": 1 }
                }
            ]
        }),
    )
    .await;
    assert!(forbidden_row.error.is_some());
    assert_eq!(forbidden_row.error.unwrap().code, codes::FORBIDDEN);

    // Verify first insert in the failed batch was rolled back atomically!
    let msgs = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.read",
        json!({ "table": "comment_entries", "subject": sub }),
    )
    .await;
    assert!(msgs.error.is_none());
    let msgs_val = msgs.result.unwrap();
    assert_eq!(msgs_val["rows"].as_array().unwrap().len(), 0);
    assert_eq!(msgs_val["revision"], 1);

    // 6b. Concurrent ref_counters first-insert unique race and CAS compare miss both return
    //     409 CONFLICT with kind = "ref_counter_conflict" (never FORBIDDEN / generic constraint),
    //     while CHECK (value >= 0) stays "constraint_violation".
    let seed_counter = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": "counter:global",
            "mutationId": "mut_counter_seed",
            "operations": [{
                "op": "insert",
                "table": "ref_counters",
                "row": { "name": "thread_ref", "value": 1 },
                "expectChanges": { "min": 1, "max": 1 }
            }]
        }),
    )
    .await;
    assert!(seed_counter.error.is_none(), "{:?}", seed_counter.error);

    let first_insert_race = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": "counter:global",
            "mutationId": "mut_counter_dup_insert",
            "operations": [{
                "op": "insert",
                "table": "ref_counters",
                "row": { "name": "thread_ref", "value": 1 },
                "expectChanges": { "min": 1, "max": 1 }
            }]
        }),
    )
    .await;
    let ins_err = first_insert_race.error.expect("expected ref_counter_conflict on duplicate insert");
    assert_eq!(ins_err.code, codes::CONFLICT);
    assert_eq!(ins_err.data.as_ref().unwrap()["kind"], "ref_counter_conflict");
    assert_eq!(ins_err.data.as_ref().unwrap()["cause"], "unique_name");
    assert_eq!(ins_err.data.as_ref().unwrap()["operationIndex"], 0);

    let cas_race = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": "counter:global",
            "mutationId": "mut_counter_cas_miss",
            "operations": [{
                "op": "update",
                "table": "ref_counters",
                "set": { "value": 2 },
                "filter": [
                    { "col": "name", "op": "eq", "value": "thread_ref" },
                    { "col": "value", "op": "eq", "value": 999 }
                ],
                "expectChanges": { "min": 1, "max": 1 }
            }]
        }),
    )
    .await;
    let cas_err = cas_race.error.expect("expected ref_counter_conflict on CAS miss");
    assert_eq!(cas_err.code, codes::CONFLICT);
    assert_eq!(cas_err.data.as_ref().unwrap()["kind"], "ref_counter_conflict");
    assert_eq!(cas_err.data.as_ref().unwrap()["cause"], "compare_mismatch");
    assert_eq!(cas_err.data.as_ref().unwrap()["operationIndex"], 0);
    assert_eq!(cas_err.data.as_ref().unwrap()["actual"], 0);
    assert_eq!(cas_err.data.as_ref().unwrap()["min"], 1);

    let check_violation = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": "counter:global",
            "mutationId": "mut_counter_negative",
            "operations": [{
                "op": "insert",
                "table": "ref_counters",
                "row": { "name": "neg_ref", "value": -1 }
            }]
        }),
    )
    .await;
    let chk_err = check_violation.error.expect("expected constraint_violation on negative value");
    assert_eq!(chk_err.code, codes::CONFLICT);
    assert_eq!(chk_err.data.as_ref().unwrap()["kind"], "constraint_violation");

    // 6c. file_identities guarded compare miss and unique location collisions return
    //     409 CONFLICT with kind = "file_identity_conflict" while preserving FORBIDDEN for auth.
    let file_a = "file_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let file_b = "file_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let seed_file = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": "files:proj_1",
            "mutationId": "mut_file_seed_a",
            "operations": [{
                "op": "insert",
                "table": "file_identities",
                "row": {
                    "file_id": file_a,
                    "project_id": "proj_1",
                    "path": "/repo/a.md",
                    "location": "/repo/a.md",
                    "revision": 1
                },
                "expectChanges": { "min": 1, "max": 1 }
            }]
        }),
    )
    .await;
    assert!(seed_file.error.is_none(), "{:?}", seed_file.error);

    let stale_file_update = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": "files:proj_1",
            "mutationId": "mut_file_stale_loc",
            "operations": [{
                "op": "update",
                "table": "file_identities",
                "set": { "path": "/repo/b.md", "location": "/repo/b.md", "revision": 2 },
                "filter": [
                    { "col": "file_id", "op": "eq", "value": file_a },
                    { "col": "location", "op": "eq", "value": "/repo/stale.md" },
                    { "col": "revision", "op": "eq", "value": 1 }
                ],
                "expectChanges": { "min": 1, "max": 1 }
            }]
        }),
    )
    .await;
    let stale_err = stale_file_update
        .error
        .expect("expected file_identity_conflict on stale location update");
    assert_eq!(stale_err.code, codes::CONFLICT);
    assert_eq!(stale_err.data.as_ref().unwrap()["kind"], "file_identity_conflict");
    assert_eq!(stale_err.data.as_ref().unwrap()["cause"], "compare_mismatch");
    assert_eq!(stale_err.data.as_ref().unwrap()["operationIndex"], 0);

    let dup_loc_insert = ipc_query(
        &state,
        Some(owner.clone()),
        "lens.store.batch",
        json!({
            "subject": "files:proj_1",
            "mutationId": "mut_file_dup_loc",
            "operations": [{
                "op": "insert",
                "table": "file_identities",
                "row": {
                    "file_id": file_b,
                    "project_id": "proj_1",
                    "path": "/repo/a.md",
                    "location": "/repo/a.md",
                    "revision": 1
                },
                "expectChanges": { "min": 1, "max": 1 }
            }]
        }),
    )
    .await;
    let loc_err = dup_loc_insert
        .error
        .expect("expected file_identity_conflict on duplicate location insert");
    assert_eq!(loc_err.code, codes::CONFLICT);
    assert_eq!(loc_err.data.as_ref().unwrap()["kind"], "file_identity_conflict");
    assert_eq!(loc_err.data.as_ref().unwrap()["cause"], "location_conflict");
    assert_eq!(loc_err.data.as_ref().unwrap()["operationIndex"], 0);

    // 7. Wire callers: untrusted agents, plain system scripts, and read-only paired devices are
    //    refused on lens.store.* (403 FORBIDDEN).
    let agent = untrusted_agent("a_untrusted_wire");
    let agent_read = ipc_query(
        &state,
        Some(agent.clone()),
        "lens.store.read",
        json!({ "table": "comment_entries" }),
    )
    .await;
    assert!(agent_read.error.is_some());
    assert_eq!(agent_read.error.unwrap().code, codes::FORBIDDEN);

    let agent_batch = ipc_query(
        &state,
        Some(agent),
        "lens.store.batch",
        json!({
            "subject": sub,
            "mutationId": "mut_agent_denied",
            "operations": [{
                "op": "delete",
                "table": "comment_threads",
                "filter": [{ "col": "id", "op": "eq", "value": "th_owner" }]
            }]
        }),
    )
    .await;
    assert!(agent_batch.error.is_some());
    assert_eq!(agent_batch.error.unwrap().code, codes::FORBIDDEN);

    let sys_read = ipc_query(
        &state,
        Some(system_script_caller()),
        "lens.store.read",
        json!({ "table": "comment_entries" }),
    )
    .await;
    assert!(sys_read.error.is_some());
    assert_eq!(sys_read.error.unwrap().code, codes::FORBIDDEN);

    let readonly_phone = paired_device_with_access("ro-phone", "read");
    let ro_read = ipc_query(
        &state,
        Some(readonly_phone.clone()),
        "lens.store.read",
        json!({ "table": "comment_threads", "subject": sub }),
    )
    .await;
    assert!(ro_read.error.is_none(), "read-only paired device should read: {:?}", ro_read.error);

    let ro_batch = ipc_query(
        &state,
        Some(readonly_phone),
        "lens.store.batch",
        json!({
            "subject": sub,
            "mutationId": "mut_ro_denied",
            "operations": [{
                "op": "delete",
                "table": "comment_threads",
                "filter": [{ "col": "id", "op": "eq", "value": "th_owner" }]
            }]
        }),
    )
    .await;
    assert!(ro_batch.error.is_some());
    assert_eq!(ro_batch.error.unwrap().code, codes::FORBIDDEN);
}

#[tokio::test]
async fn lens_store_two_clients_converge_across_missed_reordered_events_and_daemon_restart() {
    let dir = tempfile::tempdir().unwrap();
    let sub = "file:src/main.rs:line:1";
    let desktop = local_operator("owner");
    let phone = paired_device("phone-conv");
    let seq_after_1: i64;

    // Phase 1: open with small change-log retention (4 rows) so we exercise real cursor_behind gap.
    {
        let (db, state) = build_state(&dir, "boot_restart_A", 4).await;
        let initial_batch = ipc_query(
            &state,
            Some(desktop.clone()),
            "lens.store.batch",
            json!({
                "subject": sub,
                "mutationId": "m_conv_1",
                "expectedRevision": 0,
                "visibility": "shared",
                "operations": [{
                    "op": "insert",
                    "table": "comment_entries",
                    "row": {
                        "id": "ent_c1",
                        "address": "TH-3:001",
                        "thread_id": "th_conv",
                        "number": 1,
                        "kind": "note",
                        "author_type": "user",
                        "author_id": "local:owner",
                        "author_label": "Owner",
                        "source": "local_user",
                        "body": "note 1",
                        "created_at": 1.0
                    }
                }]
            }),
        )
        .await
        .result
        .unwrap();
        seq_after_1 = initial_batch["seq"].as_i64().unwrap();

        // Push 6 more mutations so seq_after_1 is pruned out of the 4-row ring.
        for i in 2..=7 {
            let resp = ipc_query(
                &state,
                Some(desktop.clone()),
                "lens.store.batch",
                json!({
                    "subject": sub,
                    "mutationId": format!("m_conv_{i}"),
                    "expectedRevision": i - 1,
                    "visibility": "shared",
                    "operations": [{
                        "op": "insert",
                        "table": "comment_entries",
                        "row": {
                            "id": format!("ent_c{i}"),
                            "address": format!("TH-3:{i:03x}"),
                            "thread_id": "th_conv",
                            "number": i,
                            "kind": "note",
                            "author_type": "user",
                            "author_id": "local:owner",
                            "author_label": "Owner",
                            "source": "local_user",
                            "body": format!("note {i}"),
                            "created_at": i as f64
                        }
                    }]
                }),
            )
            .await;
            assert!(resp.error.is_none(), "write {i} failed: {:?}", resp.error);
        }

        // Phone was stuck at seq_after_1 -> receives gap=true, reason=cursor_behind -> refreshes snapshot.
        let gap_resp = ipc_query(
            &state,
            Some(phone.clone()),
            "lens.store.changes",
            json!({ "subject": sub, "afterSeq": seq_after_1 }),
        )
        .await
        .result
        .unwrap();
        assert_eq!(gap_resp["gap"], true);
        assert_eq!(gap_resp["reason"], "cursor_behind");

        // A client that snapshotted an empty store (afterSeq == 0) MUST ALSO see cursor_behind
        // once seq 1..k have been compacted out of the ring (never silently dropping 1..k).
        let zero_gap_resp = ipc_query(
            &state,
            Some(phone.clone()),
            "lens.store.changes",
            json!({ "subject": sub, "afterSeq": 0 }),
        )
        .await
        .result
        .unwrap();
        assert_eq!(zero_gap_resp["gap"], true);
        assert_eq!(zero_gap_resp["reason"], "cursor_behind");

        let phone_snap = ipc_query(
            &state,
            Some(phone.clone()),
            "lens.store.read",
            json!({
                "table": "comment_entries",
                "orderBy": [{ "col": "number", "dir": "asc" }],
                "subject": sub
            }),
        )
        .await
        .result
        .unwrap();
        assert_eq!(phone_snap["revision"], 7);
        assert_eq!(phone_snap["rows"].as_array().unwrap().len(), 7);

        drop(state);
        drop(db);
    }

    // Phase 2: TRUE daemon restart (reopen same lens.db with new bootEpoch).
    let (_db2, state2) = build_state(&dir, "boot_restart_B", 4).await;

    // With old expectedBootEpoch -> guaranteed boot_epoch_mismatch gap.
    let epoch_gap = ipc_query(
        &state2,
        Some(phone.clone()),
        "lens.store.changes",
        json!({
            "subject": sub,
            "afterSeq": 6,
            "expectedBootEpoch": "boot_restart_A"
        }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(epoch_gap["gap"], true);
    assert_eq!(epoch_gap["reason"], "boot_epoch_mismatch");
    assert_eq!(epoch_gap["bootEpoch"], "boot_restart_B");

    // Without expectedBootEpoch, durable seq=6 resumes cleanly across daemon restart.
    let resumed = ipc_query(
        &state2,
        Some(phone.clone()),
        "lens.store.changes",
        json!({ "subject": sub, "afterSeq": 6 }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(resumed["gap"], false);
    assert_eq!(resumed["events"].as_array().unwrap().len(), 1);
    assert_eq!(resumed["events"][0]["revision"], 7);

    // Desktop & phone read identical converged state after restart.
    let snap_a = ipc_query(
        &state2,
        Some(desktop),
        "lens.store.read",
        json!({
            "table": "comment_entries",
            "orderBy": [{ "col": "number", "dir": "asc" }],
            "subject": sub
        }),
    )
    .await
    .result
    .unwrap();
    let snap_b = ipc_query(
        &state2,
        Some(phone),
        "lens.store.read",
        json!({
            "table": "comment_entries",
            "orderBy": [{ "col": "number", "dir": "asc" }],
            "subject": sub
        }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(snap_a["rows"], snap_b["rows"]);
    assert_eq!(snap_a["revision"], snap_b["revision"]);
    assert_eq!(snap_a["seq"], snap_b["seq"]);
}

#[tokio::test]
async fn lens_store_latency_and_queue_delay_measurement() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "boot_perf_1", 4000).await;
    let desktop = local_operator("owner");

    let mut write_us = Vec::with_capacity(50);
    let mut max_queue_ms = 0u64;
    for i in 0..50i64 {
        let t0 = Instant::now();
        let resp = ipc_query(
            &state,
            Some(desktop.clone()),
            "lens.store.batch",
            json!({
                "subject": "perf:thread:1",
                "mutationId": format!("perf_m_{i}"),
                "expectedRevision": i,
                "operations": [{
                    "op": "insert",
                    "table": "comment_entries",
                    "row": {
                        "id": format!("perf_ent_{i}"),
                        "address": format!("TH-4:{:03x}", i + 1),
                        "thread_id": "perf_th",
                        "number": i + 1,
                        "kind": "note",
                        "author_type": "user",
                        "author_id": "local:owner",
                        "author_label": "Owner",
                        "source": "local_user",
                        "body": "x".repeat(512),
                        "created_at": i as f64
                    }
                }]
            }),
        )
        .await;
        assert!(resp.error.is_none(), "perf write {i} failed: {:?}", resp.error);
        write_us.push(t0.elapsed().as_micros() as u64);
        max_queue_ms =
            max_queue_ms.max(resp.result.unwrap()["queueWaitMs"].as_u64().unwrap_or(0));
    }

    let mut read_us = Vec::with_capacity(200);
    for _ in 0..200 {
        let t0 = Instant::now();
        let resp = ipc_query(
            &state,
            Some(desktop.clone()),
            "lens.store.read",
            json!({
                "table": "comment_entries",
                "filter": [{ "col": "thread_id", "op": "eq", "value": "perf_th" }],
                "limit": 20,
                "subject": "perf:thread:1"
            }),
        )
        .await;
        assert!(resp.error.is_none());
        read_us.push(t0.elapsed().as_micros() as u64);
    }

    write_us.sort_unstable();
    read_us.sort_unstable();
    let r_p50_ms = read_us[read_us.len() / 2] as f64 / 1000.0;
    let r_p95_ms = read_us[(read_us.len() * 95) / 100] as f64 / 1000.0;
    let w_p50_ms = write_us[write_us.len() / 2] as f64 / 1000.0;
    let w_p95_ms = write_us[(write_us.len() * 95) / 100] as f64 / 1000.0;
    eprintln!(
        "lens_store benchmark: read p50={r_p50_ms:.2}ms p95={r_p95_ms:.2}ms | write p50={w_p50_ms:.2}ms p95={w_p95_ms:.2}ms | max_queue_wait={max_queue_ms}ms"
    );
    assert!(
        r_p95_ms <= 50.0,
        "small read p95 unexpectedly slow: {r_p95_ms:.2}ms"
    );
}

#[tokio::test]
async fn lens_store_atomic_rows_guard_replay_and_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "bulk", 1000).await;
    let caller = Some(local_operator("owner"));
    let rows: Vec<_> = (0..300).map(|i| json!({
        "thread_id": format!("t{i}"), "subject_kind": "task", "subject_key": "item",
        "reason": "ticket done", "cause": "subject", "closed_at": 42
    })).collect();
    let mut request = json!({
        "subject": "task:item", "mutationId": "close", "expectedRevision": 0,
        "operations": [{
            "op": "upsert", "table": "comment_thread_closures", "conflictColumns": ["thread_id"],
            "rows": rows, "expectChanges": {"min": 300, "max": 300}
        }]
    });
    let mut invalid = request.clone();
    invalid["operations"][0]["rows"][299]["cause"] = json!("bad");
    assert!(ipc_query(&state, caller.clone(), "lens.store.batch", invalid).await.error.is_some());
    let read = json!({"subject": "task:item", "table": "comment_thread_closures", "limit": 500});
    let before = ipc_query(&state, caller.clone(), "lens.store.read", read.clone()).await.result.unwrap();
    assert_eq!(before["rows"], json!([]));
    assert_eq!(before["revision"], 0);
    let result = ipc_query(&state, caller.clone(), "lens.store.batch", request.clone()).await;
    assert!(result.error.is_none(), "{:?}", result.error);
    assert_eq!(result.result.unwrap()["operationChanges"], json!([300]));
    let after = ipc_query(&state, caller.clone(), "lens.store.read", read).await.result.unwrap();
    assert_eq!(after["rows"].as_array().unwrap().len(), 300);
    assert_eq!(after["revision"], 1);
    let newest = ipc_query(
        &state, caller.clone(), "lens.store.read",
        json!({
            "subject": "task:item", "table": "comment_thread_closures", "limit": 1,
            "orderBy": [{"col":"closed_at","dir":"desc"},{"col":"insertion_order","dir":"desc"}]
        }),
    ).await.result.unwrap();
    assert_eq!(newest["rows"][0]["thread_id"], request["operations"][0]["rows"][299]["thread_id"]);
    let retry = ipc_query(&state, caller.clone(), "lens.store.batch", request.clone()).await;
    assert_eq!(retry.error.unwrap().data.unwrap()["kind"], "duplicate_mutation_id");
    request["operations"][0]["rows"][1]["closed_at"] = json!(44);
    let conflict = ipc_query(&state, caller, "lens.store.batch", request).await;
    assert_eq!(conflict.error.unwrap().data.unwrap()["kind"], "mutation_id_conflict");
}

#[tokio::test]
async fn lens_store_bulk_validates_shape_and_aggregate_budget() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "budget", 1000).await;
    let caller = Some(local_operator("owner"));
    let row = json!({"name": "thread", "value": 1});
    let mut batch = json!({"subject": "test", "mutationId": "many", "expectedRevision": 0});
    for operations in [
        json!([{"op":"insert", "table":"ref_counters", "row":row, "rows":[row]}]),
        json!([{"op":"insert", "table":"ref_counters", "rows":[]}]),
        json!([{"op":"insert", "table":"ref_counters", "rows":[row, {}]}]),
        json!([{"op":"update", "table":"ref_counters", "set":row, "rows":[row]}]),
        json!([{"op":"upsert", "table":"ref_counters", "rows":vec![row.clone(); 2000]},
               {"op":"insert", "table":"ref_counters", "row":row}]),
    ] {
        batch["operations"] = operations;
        let result = ipc_query(&state, caller.clone(), "lens.store.batch", batch.clone()).await;
        assert_eq!(result.error.unwrap().code, codes::INVALID_PARAMS);
    }
    batch["operations"] = json!([{
        "op":"insert", "table":"ref_counters", "rows":[row, {"name":"other","value":1}],
        "expectChanges":{"max":1}
    }]);
    assert!(ipc_query(&state, caller.clone(), "lens.store.batch", batch.clone()).await.error.is_some());
    batch["operations"][0]["expectChanges"] = json!({"min":2,"max":2});
    let ok = ipc_query(&state, caller, "lens.store.batch", batch).await;
    assert_eq!(ok.result.unwrap()["operationChanges"], json!([2]));
}

struct SyntheticLensProbe {
    euid: u32,
    procs: HashMap<u32, ProcessSnapshot>,
    exes: HashMap<u32, PathBuf>,
    cwds: HashMap<u32, PathBuf>,
    ttys: HashMap<u32, ProcessTtyInfo>,
}

impl SyntheticLensProbe {
    fn new(euid: u32) -> Self {
        let mut s = Self {
            euid,
            procs: HashMap::new(),
            exes: HashMap::new(),
            cwds: HashMap::new(),
            ttys: HashMap::new(),
        };
        s.add_proc(
            1,
            Some(0),
            "systemd",
            vec!["/sbin/init".into()],
            Some("0::/init.scope\n".into()),
            Some("/sbin/init"),
            None,
            None,
        );
        s
    }

    #[allow(clippy::too_many_arguments)]
    fn add_proc(
        &mut self,
        pid: u32,
        ppid: Option<u32>,
        comm: &str,
        cmdline: Vec<String>,
        cgroup_text: Option<String>,
        exe: Option<&str>,
        cwd: Option<&Path>,
        tty: Option<ProcessTtyInfo>,
    ) {
        self.procs.insert(
            pid,
            ProcessSnapshot {
                pid,
                ppid,
                comm: Some(comm.to_string()),
                cmdline,
                cgroup_text,
            },
        );
        if let Some(exe) = exe {
            self.exes.insert(pid, PathBuf::from(exe));
        }
        if let Some(cwd) = cwd {
            self.cwds.insert(pid, cwd.to_path_buf());
        }
        if let Some(tty) = tty {
            self.ttys.insert(pid, tty);
        }
    }
}

impl ProcessProvenanceProbe for SyntheticLensProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(self.euid)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        self.procs
            .get(&pid)
            .cloned()
            .ok_or_else(|| format!("missing pid {pid}"))
    }

    fn process_exe(&self, pid: u32) -> Option<PathBuf> {
        self.exes.get(&pid).cloned()
    }

    fn process_cwd(&self, pid: u32) -> Option<PathBuf> {
        self.cwds.get(&pid).cloned()
    }

    fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
        self.ttys.get(&pid).copied()
    }
}

#[tokio::test]
async fn lens_store_allows_registered_full_operator_program_and_refuses_plain_or_spoofed_system() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "boot_delegated_lens", 500).await;

    let lens_entry = dir.path().join("lens-desktop.mjs");
    std::fs::write(&lens_entry, "console.log('lens');\n").unwrap();
    let lens_canon = std::fs::canonicalize(&lens_entry).unwrap();
    let lens_sha = compute_file_sha256(&lens_canon).unwrap();

    let plain_entry = dir.path().join("plain-worker.mjs");
    std::fs::write(&plain_entry, "console.log('plain');\n").unwrap();
    let plain_canon = std::fs::canonicalize(&plain_entry).unwrap();
    let plain_sha = compute_file_sha256(&plain_canon).unwrap();

    let uid = OsProcessProvenanceProbe.current_euid().unwrap_or(1000);
    let mut probe = SyntheticLensProbe::new(uid);
    probe.add_proc(
        100,
        Some(1),
        "nexus",
        vec!["/usr/local/bin/nexus".into()],
        Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(dir.path()),
        Some(ProcessTtyInfo {
            tty_nr: 1,
            pgrp: 100,
            tpgid: 100,
        }),
    );
    probe.add_proc(
        200,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), lens_canon.to_string_lossy().into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/lens-projects-run.service\n".into()),
        Some("/usr/bin/node"),
        Some(dir.path()),
        None,
    );
    probe.add_proc(
        300,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), plain_canon.to_string_lossy().into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/plain-worker.service\n".into()),
        Some("/usr/bin/node"),
        Some(dir.path()),
        None,
    );
    probe.add_proc(
        400,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), "/tmp/unregistered.mjs".into()],
        Some("0::/user.slice/user-1000.slice/session-2.scope\n".into()),
        Some("/usr/bin/node"),
        Some(dir.path()),
        None,
    );

    let operator_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(100),
    };
    let lens_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(200),
    };
    let plain_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(300),
    };
    let spoof_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(400),
    };

    let make_req = |caller: Option<DaemonIpcCaller>, method: &str, params: Value| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: format!("req_{}", uuid::Uuid::new_v4()),
        token: "test-ipc-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };

    // 1. Register Lens with full_operator delegation and mint its pass-through session.
    let reg_lens = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(local_operator("owner")),
            "local.system.register",
            json!({
                "name": "lens",
                "systemdUnit": "lens-projects-run.service",
                "fingerprint": {
                    "path": lens_canon.to_string_lossy(),
                    "sha256": lens_sha,
                },
            }),
        ),
        &operator_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert!(reg_lens.error.is_none(), "register lens failed: {reg_lens:?}");
    assert_eq!(reg_lens.result.as_ref().unwrap()["delegationScope"], json!("full_operator"));

    let mint_lens = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(None, "local.system.mint", json!({ "name": "lens" })),
        &lens_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert!(mint_lens.error.is_none(), "mint lens failed: {mint_lens:?}");
    let mint_body = mint_lens.result.unwrap();
    assert_eq!(mint_body["delegationScope"], json!("full_operator"));
    let lens_agent_id = mint_body["agentId"].as_str().unwrap().to_string();
    let lens_session_id = mint_body["sessionId"].as_str().unwrap().to_string();
    let lens_client_key = mint_body["clientKey"].as_str().unwrap().to_string();

    // Wire caller carries NO pre-stamped `access: "system:full_operator"`; daemon verifies the
    // minted system session and stamps `system:full_operator` server-side.
    let lens_caller = DaemonIpcCaller {
        name: Some("lens".into()),
        project: "default".into(),
        session_id: Some(lens_session_id),
        runtime_id: None,
        kind: Kind::System,
        locality: Locality::Local,
        tier: Tier::System,
        access: None,
        principal_id: None,
        agent_id: Some(lens_agent_id.clone()),
        client_key: Some(lens_client_key),
        device_authority: None,
    };

    // 2. Lens writes a Shared thread batch + a Caller-scoped draft batch, reads back, and fetches receipt.
    let lens_batch = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(lens_caller.clone()),
            "lens.store.batch",
            json!({
                "subject": "file:docs/security.md",
                "mutationId": "m_lens_shared_1",
                "visibility": "shared",
                "operations": [{
                    "op": "insert",
                    "table": "comment_threads",
                    "row": {
                        "id": "th_lens_1",
                        "ref_number": 1,
                        "subject_kind": "file",
                        "subject_version": 1,
                        "subject_key": "file:docs/security.md",
                        "subject_json": "{\"path\":\"docs/security.md\"}",
                        "project_id": "proj_1",
                        "title": "Lens delegated write",
                        "state": "open",
                        "created_at": 100.0
                    }
                }]
            }),
        ),
        &lens_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert!(
        lens_batch.error.is_none(),
        "delegated Lens full_operator program must be allowed on lens.store.batch: {:?}",
        lens_batch.error
    );

    let lens_private_batch = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(lens_caller.clone()),
            "lens.store.batch",
            json!({
                "subject": "file:docs/security.md",
                "mutationId": "m_lens_caller_1",
                "visibility": "caller",
                "operations": [{
                    "op": "update",
                    "table": "comment_threads",
                    "set": { "title": "Lens private update" },
                    "where": [{ "col": "id", "op": "eq", "value": "th_lens_1" }]
                }]
            }),
        ),
        &lens_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert!(lens_private_batch.error.is_none());

    let lens_read = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(lens_caller.clone()),
            "lens.store.read",
            json!({
                "table": "comment_threads",
                "filter": [{ "col": "id", "op": "eq", "value": "th_lens_1" }],
                "subject": "file:docs/security.md"
            }),
        ),
        &lens_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert!(lens_read.error.is_none());
    assert_eq!(lens_read.result.unwrap()["rows"].as_array().unwrap().len(), 1);

    let lens_rcpt = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(lens_caller.clone()),
            "lens.store.receipt",
            json!({ "mutationId": "m_lens_shared_1" }),
        ),
        &lens_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert_eq!(lens_rcpt.result.unwrap()["found"], json!(true));

    // Principal isolation: local operator does NOT own Lens's `system:<agent_id>` receipts or
    // `caller`-scoped changes, but DOES see Lens's `shared` change.
    let op_rcpt = ipc_query(
        &state,
        Some(local_operator("owner")),
        "lens.store.receipt",
        json!({ "mutationId": "m_lens_shared_1" }),
    )
    .await;
    assert_eq!(
        op_rcpt.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "Lens receipts must be isolated under system:<agent_id>, not local:owner"
    );

    let op_changes = ipc_query(
        &state,
        Some(local_operator("owner")),
        "lens.store.changes",
        json!({ "subject": "file:docs/security.md", "afterSeq": 0 }),
    )
    .await
    .result
    .unwrap();
    let op_events = op_changes["events"].as_array().unwrap();
    assert_eq!(
        op_events.len(),
        1,
        "local operator should see only the Shared change, not Lens's Caller-scoped change"
    );
    assert_eq!(op_events[0]["mutationId"], json!("m_lens_shared_1"));

    // 3. Spoofed unregistered Tier::System caller sending wire `access: "system:full_operator"`
    //    must have its wire access stripped and be refused with FORBIDDEN.
    let spoofed_system = DaemonIpcCaller {
        name: Some("spoof".into()),
        project: "default".into(),
        session_id: None,
        runtime_id: None,
        kind: Kind::System,
        locality: Locality::Local,
        tier: Tier::System,
        access: Some("system:full_operator".into()),
        principal_id: None,
        agent_id: Some("a_spoof_sys".into()),
        client_key: None,
        device_authority: None,
    };
    let spoof_read = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(spoofed_system),
            "lens.store.read",
            json!({ "table": "comment_threads" }),
        ),
        &spoof_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert_eq!(
        spoof_read.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "spoofed wire system:full_operator must be stripped and refused"
    );

    // 4. Registered plain Tier::System script with NO delegationScope (`delegationScope: "none"`)
    //    must be refused with FORBIDDEN on lens.store.*.
    let reg_plain = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(local_operator("owner")),
            "local.system.register",
            json!({
                "name": "plain-worker",
                "systemdUnit": "plain-worker.service",
                "delegationScope": "none",
                "fingerprint": {
                    "path": plain_canon.to_string_lossy(),
                    "sha256": plain_sha,
                },
            }),
        ),
        &PeerProvenance::InProcessTest,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert!(reg_plain.error.is_none(), "register plain failed: {reg_plain:?}");

    let mint_plain = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(None, "local.system.mint", json!({ "name": "plain-worker" })),
        &plain_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert!(mint_plain.error.is_none(), "mint plain failed: {mint_plain:?}");
    let plain_body = mint_plain.result.unwrap();
    assert_eq!(plain_body["delegationScope"], Value::Null);
    let plain_caller = DaemonIpcCaller {
        name: Some("plain-worker".into()),
        project: "default".into(),
        session_id: Some(plain_body["sessionId"].as_str().unwrap().to_string()),
        runtime_id: None,
        kind: Kind::System,
        locality: Locality::Local,
        tier: Tier::System,
        access: None,
        principal_id: None,
        agent_id: Some(plain_body["agentId"].as_str().unwrap().to_string()),
        client_key: Some(plain_body["clientKey"].as_str().unwrap().to_string()),
        device_authority: None,
    };
    let plain_read = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(plain_caller.clone()),
            "lens.store.read",
            json!({ "table": "comment_threads" }),
        ),
        &plain_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert_eq!(
        plain_read.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "non-delegated Tier::System program must be refused on lens.store.read"
    );
    let plain_batch = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(plain_caller),
            "lens.store.batch",
            json!({ "subject": "s", "mutationId": "m_plain", "operations": [] }),
        ),
        &plain_peer,
        &probe,
        "boot_delegated_lens",
        None,
    )
    .await;
    assert_eq!(
        plain_batch.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "non-delegated Tier::System program must be refused on lens.store.batch"
    );
}

async fn query_consumer_binding(state: &AppState, name: &str) -> (String, String, i64) {
    let mut rows = state
        .store
        .identity_conn()
        .query(
            "SELECT owner, consumer, cursor FROM bus_consumers WHERE name = ?1",
            libsql::params![name],
        )
        .await
        .expect("query bus_consumers");
    let row = rows
        .next()
        .await
        .expect("read bus_consumers row")
        .expect("expected bus_consumers row");
    (
        row.get::<String>(0).expect("owner"),
        row.get::<String>(1).expect("consumer"),
        row.get::<i64>(2).expect("cursor"),
    )
}

#[tokio::test]
async fn delegated_program_consumer_bus_fresh_and_negative_guards() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "boot_bus_fresh", 500).await;
    let state = state.with_nexus_home(dir.path().to_string_lossy().into_owned());

    let lens_entry = dir.path().join("lens-desktop.mjs");
    std::fs::write(&lens_entry, "console.log('lens-bus');\n").unwrap();
    let lens_canon = std::fs::canonicalize(&lens_entry).unwrap();
    let lens_sha = compute_file_sha256(&lens_canon).unwrap();

    let plain_entry = dir.path().join("plain-bus-worker.mjs");
    std::fs::write(&plain_entry, "console.log('plain-bus');\n").unwrap();
    let plain_canon = std::fs::canonicalize(&plain_entry).unwrap();
    let plain_sha = compute_file_sha256(&plain_canon).unwrap();

    let uid = OsProcessProvenanceProbe.current_euid().unwrap_or(1000);
    let mut probe = SyntheticLensProbe::new(uid);
    probe.add_proc(
        100,
        Some(1),
        "nexus",
        vec!["/usr/local/bin/nexus".into()],
        Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(dir.path()),
        Some(ProcessTtyInfo {
            tty_nr: 1,
            pgrp: 100,
            tpgid: 100,
        }),
    );
    probe.add_proc(
        200,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), lens_canon.to_string_lossy().into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/lens-projects-run.service\n".into()),
        Some("/usr/bin/node"),
        Some(dir.path()),
        None,
    );
    probe.add_proc(
        300,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), plain_canon.to_string_lossy().into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/plain-bus-worker.service\n".into()),
        Some("/usr/bin/node"),
        Some(dir.path()),
        None,
    );
    probe.add_proc(
        400,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), "/tmp/unregistered-bus.mjs".into()],
        Some("0::/user.slice/user-1000.slice/session-2.scope\n".into()),
        Some("/usr/bin/node"),
        Some(dir.path()),
        None,
    );

    let operator_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(100),
    };
    let lens_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(200),
    };
    let plain_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(300),
    };
    let spoof_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(400),
    };

    let make_req = |caller: Option<DaemonIpcCaller>, method: &str, params: Value| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: format!("req_{}", uuid::Uuid::new_v4()),
        token: "test-ipc-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };

    // Register & mint delegated Lens program and plain non-delegated system worker.
    let reg_lens = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(local_operator("owner")),
            "local.system.register",
            json!({
                "name": "lens",
                "systemdUnit": "lens-projects-run.service",
                "fingerprint": { "path": lens_canon.to_string_lossy(), "sha256": lens_sha },
            }),
        ),
        &operator_peer,
        &probe,
        "boot_bus_fresh",
        None,
    )
    .await;
    assert!(reg_lens.error.is_none(), "register lens failed: {reg_lens:?}");

    let mint_lens = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(None, "local.system.mint", json!({ "name": "lens" })),
        &lens_peer,
        &probe,
        "boot_bus_fresh",
        None,
    )
    .await;
    assert!(mint_lens.error.is_none(), "mint lens failed: {mint_lens:?}");
    let mint_body = mint_lens.result.unwrap();
    let lens_caller = DaemonIpcCaller {
        name: Some("lens".into()),
        project: "default".into(),
        session_id: Some(mint_body["sessionId"].as_str().unwrap().to_string()),
        runtime_id: None,
        kind: Kind::System,
        locality: Locality::Local,
        tier: Tier::System,
        access: None,
        principal_id: None,
        agent_id: Some(mint_body["agentId"].as_str().unwrap().to_string()),
        client_key: Some(mint_body["clientKey"].as_str().unwrap().to_string()),
        device_authority: None,
    };

    let reg_plain = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(local_operator("owner")),
            "local.system.register",
            json!({
                "name": "plain-bus-worker",
                "systemdUnit": "plain-bus-worker.service",
                "delegationScope": "none",
                "fingerprint": { "path": plain_canon.to_string_lossy(), "sha256": plain_sha },
            }),
        ),
        &operator_peer,
        &probe,
        "boot_bus_fresh",
        None,
    )
    .await;
    assert!(reg_plain.error.is_none(), "register plain failed: {reg_plain:?}");

    let mint_plain = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(None, "local.system.mint", json!({ "name": "plain-bus-worker" })),
        &plain_peer,
        &probe,
        "boot_bus_fresh",
        None,
    )
    .await;
    assert!(mint_plain.error.is_none(), "mint plain failed: {mint_plain:?}");
    let plain_body = mint_plain.result.unwrap();
    let plain_caller = DaemonIpcCaller {
        name: Some("plain-bus-worker".into()),
        project: "default".into(),
        session_id: Some(plain_body["sessionId"].as_str().unwrap().to_string()),
        runtime_id: None,
        kind: Kind::System,
        locality: Locality::Local,
        tier: Tier::System,
        access: None,
        principal_id: None,
        agent_id: Some(plain_body["agentId"].as_str().unwrap().to_string()),
        client_key: Some(plain_body["clientKey"].as_str().unwrap().to_string()),
        device_authority: None,
    };

    // 1. Fresh store: delegated Lens registers lens.live:* and lens.req:* aliases, sends, receives, and acks once.
    for alias in ["lens.live:dev-fresh", "lens.req:board"] {
        let reg = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(lens_caller.clone()), "bus.register", json!({ "name": alias })),
            &lens_peer,
            &probe,
            "boot_bus_fresh",
            None,
        )
        .await;
        assert!(reg.error.is_none(), "register {alias} failed: {:?}", reg.error);
        let (owner, _, _) = query_consumer_binding(&state, alias).await;
        assert_eq!(owner, "local-operator");

        let sent = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(
                Some(lens_caller.clone()),
                "bus.send",
                json!({ "to": alias, "payload": "eyJraW5kIjoicGluZyJ9", "ttlMs": 60000 }),
            ),
            &lens_peer,
            &probe,
            "boot_bus_fresh",
            None,
        )
        .await;
        assert!(sent.error.is_none(), "send to {alias} failed: {:?}", sent.error);
        assert_eq!(sent.result.unwrap()["fanout"], json!(1));

        let recv = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(
                Some(lens_caller.clone()),
                "bus.receive",
                json!({ "name": alias, "limit": 10 }),
            ),
            &lens_peer,
            &probe,
            "boot_bus_fresh",
            None,
        )
        .await;
        assert!(recv.error.is_none(), "receive {alias} failed: {:?}", recv.error);
        let deliveries = recv.result.unwrap()["deliveries"].as_array().unwrap().clone();
        assert_eq!(deliveries.len(), 1);
        let delivery_id = deliveries[0]["id"].as_str().unwrap().to_string();

        let ack = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(
                Some(lens_caller.clone()),
                "bus.ack",
                json!({ "name": alias, "ids": [delivery_id] }),
            ),
            &lens_peer,
            &probe,
            "boot_bus_fresh",
            None,
        )
        .await;
        assert!(ack.error.is_none(), "ack {alias} failed: {:?}", ack.error);
        assert_eq!(ack.result.unwrap()["count"], json!(1));
    }

    // 2. Fresh store: delegated Lens operates pact.tool_events + lens-board-attribution end-to-end.
    #[cfg(unix)]
    let wake_sock = {
        let wake_path = dir.path().join("pact-tool-events-wake.sock");
        let sock = std::os::unix::net::UnixDatagram::bind(&wake_path).expect("bind wake sock");
        sock.set_read_timeout(Some(std::time::Duration::from_millis(500)))
            .expect("set wake timeout");
        sock
    };

    for (method, params) in [
        ("bus.create", json!({ "channel": "pact.tool_events", "channelType": "normal" })),
        ("bus.register", json!({ "name": "lens-board-attribution" })),
        (
            "bus.subscribe",
            json!({ "channel": "pact.tool_events", "name": "lens-board-attribution" }),
        ),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(lens_caller.clone()), method, params),
            &lens_peer,
            &probe,
            "boot_bus_fresh",
            None,
        )
        .await;
        assert!(resp.error.is_none(), "{method} failed: {:?}", resp.error);
    }

    let tool_send = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(lens_caller.clone()),
            "bus.send",
            json!({
                "channel": "pact.tool_events",
                "payload": "eyJldmVudCI6InRvb2wifQ==",
                "ttlMs": 60000,
                "idempotencyKey": "fresh-tool-event-1",
            }),
        ),
        &lens_peer,
        &probe,
        "boot_bus_fresh",
        None,
    )
    .await;
    assert!(tool_send.error.is_none(), "pact.tool_events send failed: {:?}", tool_send.error);
    assert_eq!(tool_send.result.unwrap()["fanout"], json!(1));
    #[cfg(unix)]
    {
        let mut buf = [0u8; 8];
        let (n, _) = wake_sock.recv_from(&mut buf).expect("wake datagram");
        assert_eq!(n, 1);
        assert_eq!(buf[0], b'w');
    }

    let tool_recv = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(lens_caller.clone()),
            "bus.receive",
            json!({ "channel": "pact.tool_events", "name": "lens-board-attribution", "limit": 10 }),
        ),
        &lens_peer,
        &probe,
        "boot_bus_fresh",
        None,
    )
    .await;
    assert!(tool_recv.error.is_none(), "board receive failed: {:?}", tool_recv.error);
    let tool_deliveries = tool_recv.result.unwrap()["deliveries"].as_array().unwrap().clone();
    assert_eq!(tool_deliveries.len(), 1);
    let tool_ack = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(lens_caller.clone()),
            "bus.ack",
            json!({ "name": "lens-board-attribution", "ids": [tool_deliveries[0]["id"]] }),
        ),
        &lens_peer,
        &probe,
        "boot_bus_fresh",
        None,
    )
    .await;
    assert!(tool_ack.error.is_none(), "board ack failed: {:?}", tool_ack.error);
    assert_eq!(tool_ack.result.unwrap()["count"], json!(1));

    // 3. Negative guards:
    //    (a) Plain non-delegated Tier::System program is refused on restricted channel and aliases.
    //    (b) Spoofed unregistered Tier::System with wire `access: "system:full_operator"` is refused.
    //    (c) Stolen Lens `clientKey` presented by an unmatched OS process is refused.
    let mut spoofed_wire = plain_caller.clone();
    spoofed_wire.access = Some("system:full_operator".into());
    let mut stolen_lens_caller = lens_caller.clone();
    stolen_lens_caller.access = Some("system:full_operator".into());

    for (label, caller, peer) in [
        ("plain-system", &plain_caller, &plain_peer),
        ("spoofed-wire-access", &spoofed_wire, &plain_peer),
        ("stolen-key-wrong-process", &stolen_lens_caller, &spoof_peer),
    ] {
        for (method, params) in [
            ("bus.register", json!({ "name": "lens.live:dev-fresh" })),
            ("bus.register", json!({ "name": "lens.req:board" })),
            ("bus.register", json!({ "name": "lens-board-attribution" })),
            (
                "bus.subscribe",
                json!({ "channel": "pact.tool_events", "name": "lens-board-attribution" }),
            ),
            (
                "bus.receive",
                json!({ "channel": "pact.tool_events", "name": "lens-board-attribution", "limit": 10 }),
            ),
            (
                "bus.send",
                json!({ "channel": "pact.tool_events", "payload": "e30=", "ttlMs": 60000 }),
            ),
        ] {
            let denied = daemon_ipc::handle_request_with_key_proof(
                &state,
                "test-ipc-tok",
                make_req(Some(caller.clone()), method, params),
                peer,
                &probe,
                "boot_bus_fresh",
                None,
            )
            .await;
            assert!(
                denied.error.is_some(),
                "{label} must be refused for {method}"
            );
        }
    }
}

#[tokio::test]
async fn delegated_program_consumer_bus_preserves_upgraded_operator_consumers_leases_and_cursors() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, state) = build_state(&dir, "boot_bus_upgrade", 500).await;
    let state = state.with_nexus_home(dir.path().to_string_lossy().into_owned());

    let lens_entry = dir.path().join("lens-upgrade.mjs");
    std::fs::write(&lens_entry, "console.log('lens-upgrade');\n").unwrap();
    let lens_canon = std::fs::canonicalize(&lens_entry).unwrap();
    let lens_sha = compute_file_sha256(&lens_canon).unwrap();

    let uid = OsProcessProvenanceProbe.current_euid().unwrap_or(1000);
    let mut probe = SyntheticLensProbe::new(uid);
    probe.add_proc(
        100,
        Some(1),
        "nexus",
        vec!["/usr/local/bin/nexus".into()],
        Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(dir.path()),
        Some(ProcessTtyInfo {
            tty_nr: 1,
            pgrp: 100,
            tpgid: 100,
        }),
    );
    probe.add_proc(
        200,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), lens_canon.to_string_lossy().into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/lens-projects-run.service\n".into()),
        Some("/usr/bin/node"),
        Some(dir.path()),
        None,
    );

    let operator_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(100),
    };
    let lens_peer = PeerProvenance::UnixSocket {
        uid: Some(uid),
        pid: Some(200),
    };

    let make_req = |caller: Option<DaemonIpcCaller>, method: &str, params: Value| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: format!("req_{}", uuid::Uuid::new_v4()),
        token: "test-ipc-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };

    // 1. Legacy operator creates channel, registers consumers, acks message 1 (advancing cursor),
    //    and leaves message 2 actively leased in flight before cutover.
    let legacy = local_operator("owner");
    for (method, params) in [
        ("bus.create", json!({ "channel": "pact.tool_events", "channelType": "normal" })),
        ("bus.register", json!({ "name": "lens-board-attribution" })),
        (
            "bus.subscribe",
            json!({ "channel": "pact.tool_events", "name": "lens-board-attribution" }),
        ),
        ("bus.register", json!({ "name": "lens.live:dev-upgrade" })),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(legacy.clone()), method, params),
            &operator_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await;
        assert!(resp.error.is_none(), "legacy {method} failed: {:?}", resp.error);
    }

    // Seed two messages on pact.tool_events and two on lens.live:dev-upgrade:
    // ack msg 1 -> cursor > 0; receive msg 2 -> active lease retained across cutover.
    let mut pending_leases: HashMap<&str, (String, i64)> = HashMap::new();
    for (consumer_name, send_params, recv_params) in [
        (
            "lens-board-attribution",
            json!({ "channel": "pact.tool_events", "payload": "eyJtIjoxfQ==", "ttlMs": 60000 }),
            json!({ "channel": "pact.tool_events", "name": "lens-board-attribution", "limit": 1, "leaseMs": 120000 }),
        ),
        (
            "lens.live:dev-upgrade",
            json!({ "to": "lens.live:dev-upgrade", "payload": "eyJtIjoxfQ==", "ttlMs": 60000 }),
            json!({ "name": "lens.live:dev-upgrade", "limit": 1, "leaseMs": 120000 }),
        ),
    ] {
        for _ in 0..2 {
            let s = daemon_ipc::handle_request_with_key_proof(
                &state,
                "test-ipc-tok",
                make_req(Some(legacy.clone()), "bus.send", send_params.clone()),
                &operator_peer,
                &probe,
                "boot_bus_upgrade",
                None,
            )
            .await;
            assert!(s.error.is_none(), "legacy send failed: {:?}", s.error);
        }
        let first = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(legacy.clone()), "bus.receive", recv_params.clone()),
            &operator_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await
        .result
        .unwrap();
        let d1 = first["deliveries"][0]["id"].as_str().unwrap().to_string();
        let ack1 = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(legacy.clone()), "bus.ack", json!({ "name": consumer_name, "ids": [d1] })),
            &operator_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await;
        assert!(ack1.error.is_none(), "legacy ack1 failed: {:?}", ack1.error);

        let second = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(legacy.clone()), "bus.receive", recv_params),
            &operator_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await
        .result
        .unwrap();
        let d2 = second["deliveries"][0]["id"].as_str().unwrap().to_string();
        let seq2 = second["deliveries"][0]["sequence"].as_i64().unwrap();
        pending_leases.insert(consumer_name, (d2, seq2));
    }

    let (board_owner_before, board_id_before, board_cursor_before) =
        query_consumer_binding(&state, "lens-board-attribution").await;
    let (live_owner_before, live_id_before, live_cursor_before) =
        query_consumer_binding(&state, "lens.live:dev-upgrade").await;
    assert_eq!(board_owner_before, "local-operator");
    assert_eq!(live_owner_before, "local-operator");
    assert!(board_cursor_before > 0);
    assert!(live_cursor_before > 0);

    // Boot-time purged-agent orphan migration must never drop live queued pull-consumer
    // obligations or advance their cursors on an upgraded store.
    state.wait_for_runtime_identity_ready().await.unwrap();
    let clear_tx = state
        .store
        .begin_identity_write_txn("reset_orphan_migration_marker_for_upgrade_test")
        .await
        .unwrap();
    clear_tx
        .execute(
            "DELETE FROM daemon_state WHERE key = ?1",
            libsql::params![nexus_store::repos::PURGED_AGENT_ORPHAN_MIGRATION_KEY],
        )
        .await
        .unwrap();
    clear_tx.commit().await.unwrap();
    let migration_report = state.reconcile_purged_agent_orphans_once().await.unwrap();
    assert!(!migration_report.already_migrated);
    assert!(
        migration_report.settled_obligations.is_empty(),
        "orphan migration must preserve pending pull-consumer leases: {:?}",
        migration_report.settled_obligations
    );

    // 2. Cutover: register & mint delegated Lens program; take over without any human caller.
    let reg_lens = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(
            Some(legacy.clone()),
            "local.system.register",
            json!({
                "name": "lens",
                "systemdUnit": "lens-projects-run.service",
                "fingerprint": { "path": lens_canon.to_string_lossy(), "sha256": lens_sha },
            }),
        ),
        &operator_peer,
        &probe,
        "boot_bus_upgrade",
        None,
    )
    .await;
    assert!(reg_lens.error.is_none(), "register lens failed: {reg_lens:?}");

    let mint_lens = daemon_ipc::handle_request_with_key_proof(
        &state,
        "test-ipc-tok",
        make_req(None, "local.system.mint", json!({ "name": "lens" })),
        &lens_peer,
        &probe,
        "boot_bus_upgrade",
        None,
    )
    .await;
    assert!(mint_lens.error.is_none(), "mint lens failed: {mint_lens:?}");
    let mint_body = mint_lens.result.unwrap();
    let lens_caller = DaemonIpcCaller {
        name: Some("lens".into()),
        project: "default".into(),
        session_id: Some(mint_body["sessionId"].as_str().unwrap().to_string()),
        runtime_id: None,
        kind: Kind::System,
        locality: Locality::Local,
        tier: Tier::System,
        access: None,
        principal_id: None,
        agent_id: Some(mint_body["agentId"].as_str().unwrap().to_string()),
        client_key: Some(mint_body["clientKey"].as_str().unwrap().to_string()),
        device_authority: None,
    };

    // Re-register and re-subscribe as delegated Lens.
    for (method, params) in [
        ("bus.create", json!({ "channel": "pact.tool_events", "channelType": "normal" })),
        ("bus.register", json!({ "name": "lens-board-attribution" })),
        (
            "bus.subscribe",
            json!({ "channel": "pact.tool_events", "name": "lens-board-attribution" }),
        ),
        ("bus.register", json!({ "name": "lens.live:dev-upgrade" })),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(lens_caller.clone()), method, params),
            &lens_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await;
        assert!(resp.error.is_none(), "delegated {method} failed: {:?}", resp.error);
    }

    // Consumer IDs and cursors are preserved intact across cutover.
    let (_, board_id_after, board_cursor_after) =
        query_consumer_binding(&state, "lens-board-attribution").await;
    let (_, live_id_after, live_cursor_after) =
        query_consumer_binding(&state, "lens.live:dev-upgrade").await;
    assert_eq!(board_id_after, board_id_before);
    assert_eq!(board_cursor_after, board_cursor_before);
    assert_eq!(live_id_after, live_id_before);
    assert_eq!(live_cursor_after, live_cursor_before);

    // Active pre-cutover leases are NOT redelivered while still leased.
    for (name, recv_params, send_params) in [
        (
            "lens-board-attribution",
            json!({ "channel": "pact.tool_events", "name": "lens-board-attribution", "limit": 10 }),
            json!({ "channel": "pact.tool_events", "payload": "eyJtIjozfQ==", "ttlMs": 60000 }),
        ),
        (
            "lens.live:dev-upgrade",
            json!({ "name": "lens.live:dev-upgrade", "limit": 10 }),
            json!({ "to": "lens.live:dev-upgrade", "payload": "eyJtIjozfQ==", "ttlMs": 60000 }),
        ),
    ] {
        let while_leased = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(lens_caller.clone()), "bus.receive", recv_params.clone()),
            &lens_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await
        .result
        .unwrap();
        assert_eq!(
            while_leased["deliveries"].as_array().unwrap().len(),
            0,
            "{name} must preserve pending pre-cutover lease without double delivery"
        );

        // Sending msg 3 delivers ONLY msg 3 (exactly-once), then delegated Lens settles both
        // pre-cutover msg 2 and post-cutover msg 3, advancing the cursor contiguously.
        let s3 = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(lens_caller.clone()), "bus.send", send_params),
            &lens_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await;
        assert!(s3.error.is_none(), "post-cutover send failed: {:?}", s3.error);
        assert_eq!(s3.result.unwrap()["fanout"], json!(1));

        let page3 = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(lens_caller.clone()), "bus.receive", recv_params.clone()),
            &lens_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await
        .result
        .unwrap();
        let d3_list = page3["deliveries"].as_array().unwrap();
        assert_eq!(d3_list.len(), 1);
        let d3 = d3_list[0]["id"].as_str().unwrap().to_string();
        let seq3 = d3_list[0]["sequence"].as_i64().unwrap();
        let (d2, seq2) = pending_leases.get(name).unwrap();
        assert!(seq3 > *seq2);

        let ack_both = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(
                Some(lens_caller.clone()),
                "bus.ack",
                json!({ "name": name, "ids": [d2, d3] }),
            ),
            &lens_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await;
        assert!(ack_both.error.is_none(), "ack both failed: {:?}", ack_both.error);
        let ack_body = ack_both.result.unwrap();
        assert_eq!(ack_body["count"], json!(2));
        assert!(ack_body["cursor"].as_i64().unwrap() >= seq3);

        let drained = daemon_ipc::handle_request_with_key_proof(
            &state,
            "test-ipc-tok",
            make_req(Some(lens_caller.clone()), "bus.receive", recv_params),
            &lens_peer,
            &probe,
            "boot_bus_upgrade",
            None,
        )
        .await
        .result
        .unwrap();
        assert_eq!(drained["deliveries"].as_array().unwrap().len(), 0);
    }
}
