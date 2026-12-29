use nexus_store::command_kinds;
use nexus_store::repos::{
    CommandIntents, DeliveryObligations, NewCommandIntent, NewDeliveryObligation,
};
use nexus_store::{DaemonStore, Store};

async fn migrated() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

fn pending(id: &str, created_at: i64) -> NewCommandIntent {
    NewCommandIntent {
        command_id: id.to_string(),
        kind: command_kinds::message_post::SEND.to_string(),
        project: "default".to_string(),
        caller_name: "alex".to_string(),
        caller_session_id: Some("s_human".to_string()),
        caller_agent_id: Some("a_human".to_string()),
        caller_runtime_id: Some("s_human".to_string()),
        caller_client_key: Some("ck_human".to_string()),
        caller_principal_id: None,
        caller_kind: Some("human".to_string()),
        caller_tier: Some("admin".to_string()),
        idempotency_key: None,
        request_json:
            r#"{"to":{"verb":"dm","name":"blake"},"summary":null,"body":"hi","mention":[]}"#
                .to_string(),
        created_at,
    }
}

fn pending_kind(
    id: &str,
    kind: &str,
    caller_session_id: Option<&str>,
    created_at: i64,
) -> NewCommandIntent {
    let mut row = pending(id, created_at);
    row.kind = kind.to_string();
    row.caller_session_id = caller_session_id.map(str::to_string);
    row
}

fn prompt_pending(id: &str, target: &str, created_at: i64) -> NewCommandIntent {
    let mut row = pending_kind(
        id,
        command_kinds::harness::PROMPT,
        Some("s_human"),
        created_at,
    );
    row.request_json =
        format!(r#"{{"name":"{target}","text":"hello {target}","clientMessageId":null}}"#);
    row
}

async fn insert_session(store: &Store, session_id: &str, name: &str) {
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, kind, tier, project, presence, paused, \
             last_heartbeat, created_at) VALUES (?1, ?2, 'agent', 'agent', 'default', \
             'online', 0, 100, 1)",
            libsql::params![session_id, name],
        )
        .await
        .unwrap();
}

async fn insert_session_with_agent_id(store: &Store, session_id: &str, name: &str, agent_id: &str) {
    insert_session(store, session_id, name).await;
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?2 WHERE session_id = ?1",
            libsql::params![session_id, agent_id],
        )
        .await
        .unwrap();
}

async fn insert_durable_agent_with_active_runtime(
    store: &Store,
    agent_id: &str,
    name: &str,
    active_session_id: &str,
) {
    store
        .identity_conn()
        .execute(
            "INSERT INTO agents (agent_id, project, name, tier, created_at) \
             VALUES (?1, 'identity-metadata', ?2, 'agent', 1)",
            libsql::params![agent_id, name],
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "INSERT INTO agent_runtimes \
             (runtime_id, agent_id, harness, transport, presence, active, started_at) \
             VALUES (?1, ?2, 'codex', 'codex-appserver', 'online', 1, 1)",
            libsql::params![active_session_id, agent_id],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn insert_and_claim_oldest_pending_command() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending("cmd_new", 20)).await.unwrap();
    repo.insert_pending(pending("cmd_old", 10)).await.unwrap();

    let claimed = repo.claim_next(100, 5_000).await.unwrap().unwrap();

    assert_eq!(claimed.command_id, "cmd_old");
    assert_eq!(claimed.kind, command_kinds::message_post::SEND);
    assert_eq!(claimed.caller_agent_id.as_deref(), Some("a_human"));
    assert_eq!(claimed.caller_runtime_id.as_deref(), Some("s_human"));
    assert_eq!(claimed.status, "claimed");
    assert_eq!(claimed.attempts, 1);
    assert_eq!(claimed.claimed_at, Some(100));
    assert_eq!(claimed.lease_until, Some(5_100));
}

#[tokio::test]
async fn concurrent_claimers_have_single_winner_before_lease_expiry() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending("cmd_overlap", 10))
        .await
        .unwrap();

    let (first, second) = tokio::join!(repo.claim_next(100, 5_000), repo.claim_next(100, 5_000));
    let mut claimed = [first.unwrap(), second.unwrap()]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();

    assert_eq!(claimed.len(), 1);
    let row = claimed.pop().unwrap();
    assert_eq!(row.command_id, "cmd_overlap");
    assert_eq!(row.status, "claimed");
    assert_eq!(row.claimed_at, Some(100));
    assert_eq!(row.lease_until, Some(5_100));
}

fn claim_continuity(id: &str) -> NewDeliveryObligation {
    NewDeliveryObligation {
        message_id: id.into(),
        recipient_agent_id: "a_recipient".into(),
        recipient_runtime_id: Some("s_recipient".into()),
        payload_json: "{}".into(),
        dedupe_key: format!("delivery:{id}:a_recipient"),
        attempt: 0,
        state: "pending".into(),
        created_at: 1,
    }
}

#[tokio::test]
async fn split_general_claim_waits_for_identity_owner() {
    assert_split_claim_waits_for_identity_owner(false).await;
}

#[tokio::test]
async fn split_targeted_claim_waits_for_identity_owner() {
    assert_split_claim_waits_for_identity_owner(true).await;
}

#[tokio::test]
async fn unified_claims_work_directly_and_under_existing_worker_gate() {
    for targeted in [false, true] {
        for worker_owned in [false, true] {
            let store = migrated().await;
            let repo = CommandIntents::new(&store);
            repo.insert_pending(pending("cmd_unified_gate", 1))
                .await
                .unwrap();
            let _worker_gate = if worker_owned {
                Some(store.write_lock().lock_owned().await)
            } else {
                None
            };
            let claimed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                if targeted {
                    repo.claim_next_ready_harness_command(
                        100,
                        5_000,
                        command_kinds::message_post::SEND,
                    )
                    .await
                } else {
                    repo.claim_next(100, 5_000).await
                }
            })
            .await
            .expect("unified claim must not reacquire its worker's gate")
            .unwrap()
            .unwrap();
            assert_eq!(claimed.command_id, "cmd_unified_gate");
            assert_eq!(claimed.attempts, 1);
        }
    }
}

async fn assert_split_claim_waits_for_identity_owner(targeted: bool) {
    use std::{sync::Arc, time::Duration};
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    CommandIntents::new(&store)
        .insert_pending(pending("cmd_identity_gate", 1))
        .await
        .unwrap();
    let owner = store
        .begin_identity_write_txn("held_identity_owner")
        .await
        .unwrap();
    let worker_store = store.clone();
    let mut claim = tokio::spawn(async move {
        // Match the daemon's existing transport->identity ownership order.
        let _transport = worker_store.write_lock().lock_owned().await;
        let repo = CommandIntents::new(&worker_store);
        if targeted {
            repo.claim_next_ready_harness_command(100, 5_000, command_kinds::message_post::SEND)
                .await
        } else {
            repo.claim_next(100, 5_000).await
        }
    });
    let premature = tokio::time::timeout(Duration::from_millis(100), &mut claim).await;
    let completed_while_owned = premature.is_ok();
    owner
        .rollback(&nexus_common::NexusError::Store("owner rollback".into()))
        .await
        .unwrap();
    let claimed = match premature {
        Ok(result) => result,
        Err(_) => tokio::time::timeout(Duration::from_secs(2), claim)
            .await
            .unwrap(),
    }
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(claimed.command_id, "cmd_identity_gate");
    assert_eq!(claimed.attempts, 1);
    assert!(
        !completed_while_owned,
        "claim executed inside another identity owner's transaction; targeted={targeted}"
    );
    let persisted = CommandIntents::new(&store)
        .get(&claimed.command_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.status, "claimed");
    assert_eq!(persisted.attempts, 1);
    DeliveryObligations::new(&store)
        .insert(claim_continuity("m_after_claim"))
        .await
        .unwrap();
    assert_eq!(
        DeliveryObligations::new(&store)
            .pending()
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn held_raw_command_returning_blocks_identity_commit_control() {
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    CommandIntents::new(&store)
        .insert_pending(pending("cmd_held_returning", 1))
        .await
        .unwrap();
    let mut rows = store
        .identity_conn()
        .query(
            "UPDATE command_intents SET status='claimed', attempts=attempts+1,
         revision=revision+1, claimed_at=100, lease_until=5100
         WHERE command_id='cmd_held_returning' RETURNING command_id",
            (),
        )
        .await
        .unwrap();
    let held = rows.next().await.unwrap().unwrap();
    assert_eq!(held.get::<String>(0).unwrap(), "cmd_held_returning");
    let error = DeliveryObligations::new(&store)
        .insert(claim_continuity("m_held_control"))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot commit transaction - SQL statements in progress"),
        "{error}"
    );
    drop(held);
    drop(rows);
    // This deliberately raw-held cursor is outside the repository gate contract.
    // Releasing it, not a retry inside production, makes the next admission safe.
    DeliveryObligations::new(&store)
        .insert(claim_continuity("m_released_control"))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_concurrent_command_claims_and_delivery_admission_commit() {
    use std::sync::Arc;
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    for index in 0..400 {
        let mut command = pending(&format!("cmd_claim_{index:04}"), index);
        command.request_json = serde_json::json!({"body": "x".repeat(8_192)}).to_string();
        CommandIntents::new(&store)
            .insert_pending(command)
            .await
            .unwrap();
    }
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let mut workers = Vec::new();
    for lane in 0..4 {
        let store = store.clone();
        let barrier = barrier.clone();
        workers.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut claimed = Vec::new();
            let mut errors = Vec::new();
            for index in 0..200 {
                tokio::task::yield_now().await;
                if lane < 2 {
                    let _transport = store.write_lock().lock_owned().await;
                    match CommandIntents::new(&store).claim_next(1_000, 5_000).await {
                        Ok(Some(row)) => claimed.push(row.command_id),
                        other => errors.push(format!("claim lane={lane} index={index}: {other:?}")),
                    }
                } else if let Err(error) = DeliveryObligations::new(&store)
                    .insert(claim_continuity(&format!("m_admit_{lane}_{index}")))
                    .await
                {
                    errors.push(format!("admission lane={lane} index={index}: {error}"));
                }
            }
            (claimed, errors)
        }));
    }
    let mut all_claims = std::collections::HashSet::new();
    let mut all_errors = Vec::new();
    let mut claim_count = 0;
    for worker in workers {
        let (claims, errors) = worker.await.unwrap();
        claim_count += claims.len();
        all_claims.extend(claims);
        all_errors.extend(errors);
    }
    assert!(
        all_errors.is_empty(),
        "real split claim/admission overlap failed: {all_errors:?}"
    );
    assert_eq!(claim_count, 400);
    assert_eq!(
        all_claims.len(),
        400,
        "rollback must not make a claimed command eligible twice"
    );
    assert_eq!(
        DeliveryObligations::new(&store)
            .pending()
            .await
            .unwrap()
            .len(),
        400
    );
}

#[test]
fn command_kind_constants_are_the_published_ingress_contract() {
    assert_eq!(command_kinds::message_post::SEND, "message.post.send");
    assert_eq!(command_kinds::notification::NOTIFY, "notification.notify");
    assert_eq!(command_kinds::notification::SEND, "notification.send");
    assert_eq!(command_kinds::inbox::CONSUME, "inbox.consume");
    assert_eq!(command_kinds::inbox::SUBSCRIBE, "inbox.subscribe");
    assert_eq!(
        command_kinds::inbox::SUBSCRIPTION_NEXT,
        "inbox.subscription_next"
    );
    assert_eq!(
        command_kinds::inbox::SUBSCRIPTION_ACK,
        "inbox.subscription_ack"
    );
    assert_eq!(command_kinds::inbox::UNSUBSCRIBE, "inbox.unsubscribe");
    assert_eq!(command_kinds::inbox::ACK, "inbox.ack");
    assert_eq!(command_kinds::inbox::ACK_THREADS, "inbox.ack_threads");
    assert_eq!(command_kinds::identity::REGISTER, "identity.register");
    assert_eq!(command_kinds::identity::ATTACH, "identity.attach");
    assert_eq!(command_kinds::harness::PROMPT, "harness.prompt");
    assert_eq!(command_kinds::harness::STEER, "harness.steer");
    assert_eq!(command_kinds::harness::INTERRUPT, "harness.interrupt");
    assert_eq!(command_kinds::harness::COMPACT, "harness.compact");
    assert_eq!(command_kinds::harness::WARM, "harness.warm");
    assert_eq!(command_kinds::thread::CREATE, "thread.create");
    assert_eq!(command_kinds::thread::JOIN, "thread.join");
    assert_eq!(command_kinds::thread::LEAVE, "thread.leave");
    assert_eq!(command_kinds::thread::ARCHIVE, "thread.archive");
    assert_eq!(command_kinds::thread::DELETE, "thread.delete");
    assert_eq!(command_kinds::thread::RENAME, "thread.rename");
    assert_eq!(command_kinds::thread::ADD_MEMBER, "thread.add_member");
    assert_eq!(command_kinds::admin::GRANT_TIER, "admin.grant_tier");
    assert_eq!(command_kinds::admin::RENAME, "admin.rename");
    assert_eq!(command_kinds::admin::DLQ_LIST, "admin.dlq.list");
    assert_eq!(command_kinds::admin::DLQ_REQUEUE, "admin.dlq.requeue");
    assert_eq!(command_kinds::admin::DLQ_PURGE, "admin.dlq.purge");
    assert_eq!(
        command_kinds::agent::credential::CREATE,
        "agent.credential.create"
    );
}

#[tokio::test]
async fn complete_and_error_updates_terminal_state() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending("cmd_ok", 1)).await.unwrap();
    repo.insert_pending(pending("cmd_err", 2)).await.unwrap();

    repo.mark_done("cmd_ok", r#"{"messageId":"m_1"}"#, 200)
        .await
        .unwrap();
    repo.mark_error("cmd_err", r#"{"message":"bad"}"#, 300)
        .await
        .unwrap();

    let ok = repo.get("cmd_ok").await.unwrap().unwrap();
    assert_eq!(ok.status, "done");
    assert_eq!(ok.result_json.as_deref(), Some(r#"{"messageId":"m_1"}"#));
    assert_eq!(ok.completed_at, Some(200));
    assert_eq!(ok.lease_until, None);

    let err = repo.get("cmd_err").await.unwrap().unwrap();
    assert_eq!(err.status, "error");
    assert_eq!(err.error_json.as_deref(), Some(r#"{"message":"bad"}"#));
    assert_eq!(err.completed_at, Some(300));
}

#[tokio::test]
async fn terminal_reap_deletes_only_old_done_and_error_rows() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending("cmd_old_done", 1))
        .await
        .unwrap();
    repo.insert_pending(pending("cmd_old_error", 2))
        .await
        .unwrap();
    repo.insert_pending(pending("cmd_recent_done", 3))
        .await
        .unwrap();
    repo.insert_pending(pending("cmd_claimed_old", 4))
        .await
        .unwrap();
    repo.insert_pending(pending("cmd_pending_old", 5))
        .await
        .unwrap();
    repo.insert_pending(pending("cmd_legacy_done_null_completed", 6))
        .await
        .unwrap();

    repo.mark_done("cmd_old_done", r#"{"ok":true}"#, 100)
        .await
        .unwrap();
    repo.mark_error("cmd_old_error", r#"{"message":"bad"}"#, 101)
        .await
        .unwrap();
    repo.mark_done("cmd_recent_done", r#"{"ok":true}"#, 500)
        .await
        .unwrap();
    repo.mark_done("cmd_legacy_done_null_completed", r#"{"legacy":true}"#, 102)
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE command_intents SET completed_at = NULL \
             WHERE command_id = 'cmd_legacy_done_null_completed'",
            (),
        )
        .await
        .unwrap();
    let claimed = repo
        .claim_next_kind(120, 1_000, command_kinds::message_post::SEND)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.command_id, "cmd_claimed_old");

    assert_eq!(repo.reap_terminal_older_than(200).await.unwrap(), 2);

    assert!(repo.get("cmd_old_done").await.unwrap().is_none());
    assert!(repo.get("cmd_old_error").await.unwrap().is_none());
    assert_eq!(
        repo.get("cmd_recent_done").await.unwrap().unwrap().status,
        "done"
    );
    assert_eq!(
        repo.get("cmd_pending_old").await.unwrap().unwrap().status,
        "pending"
    );
    assert_eq!(
        repo.get("cmd_claimed_old").await.unwrap().unwrap().status,
        "claimed"
    );
    assert_eq!(
        repo.get("cmd_legacy_done_null_completed")
            .await
            .unwrap()
            .unwrap()
            .status,
        "done"
    );
    assert_eq!(repo.reap_terminal_older_than(200).await.unwrap(), 0);
}

#[tokio::test]
async fn migration_installs_command_intent_reap_and_json_claim_indexes() {
    let store = migrated().await;
    let mut rows = store
        .conn
        .query("PRAGMA index_list(command_intents)", ())
        .await
        .unwrap();
    let mut names = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        names.push(row.get::<String>(1).unwrap());
    }

    assert!(names
        .iter()
        .any(|name| name == "idx_command_intents_terminal_completed"));
    assert!(names
        .iter()
        .any(|name| name == "idx_command_intents_harness_claim_agent"));
    assert!(names
        .iter()
        .any(|name| name == "idx_command_intents_harness_claim_name"));
}

#[tokio::test]
async fn idempotent_insert_returns_existing_command_for_same_key() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    let mut first = pending("cmd_first", 1);
    first.idempotency_key = Some("retry-1".into());
    assert_eq!(
        repo.insert_pending_idempotent(first).await.unwrap(),
        "cmd_first"
    );

    let mut retry = pending("cmd_retry", 2);
    retry.idempotency_key = Some("retry-1".into());
    assert_eq!(
        repo.insert_pending_idempotent(retry).await.unwrap(),
        "cmd_first"
    );

    let mut rows = store
        .conn
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
}

#[tokio::test]
async fn idempotent_insert_dedupes_local_operator_without_client_key() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    let mut first = pending("cmd_first", 1);
    first.caller_name = "operator".to_string();
    first.caller_session_id = None;
    first.caller_agent_id = None;
    first.caller_runtime_id = None;
    first.caller_client_key = None;
    first.idempotency_key = Some("web:post:backend:retry-1".into());
    assert_eq!(
        repo.insert_pending_idempotent(first).await.unwrap(),
        "cmd_first"
    );

    let mut retry = pending("cmd_retry", 2);
    retry.caller_name = "operator".to_string();
    retry.caller_session_id = None;
    retry.caller_agent_id = None;
    retry.caller_runtime_id = None;
    retry.caller_client_key = None;
    retry.idempotency_key = Some("web:post:backend:retry-1".into());
    assert_eq!(
        repo.insert_pending_idempotent(retry).await.unwrap(),
        "cmd_first"
    );

    let mut rows = store
        .conn
        .query(
            "SELECT command_id, caller_client_key FROM command_intents",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "cmd_first");
    assert!(row.get::<Option<String>>(1).unwrap().is_none());
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
async fn expired_claim_can_be_reclaimed() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending("cmd_retry", 1)).await.unwrap();

    let first = repo.claim_next(100, 10).await.unwrap().unwrap();
    assert_eq!(first.lease_until, Some(110));

    assert!(repo.claim_next(109, 10).await.unwrap().is_none());

    let second = repo.claim_next(111, 10).await.unwrap().unwrap();
    assert_eq!(second.command_id, "cmd_retry");
    assert_eq!(second.attempts, 2);
    assert_eq!(second.claimed_at, Some(111));
    assert_eq!(second.lease_until, Some(121));
}

fn auto_prompt_pending(id: &str) -> NewCommandIntent {
    let mut row = prompt_pending(id, "recipient", 1);
    row.request_json = serde_json::json!({
        "agentId": "a_recipient", "name": "recipient", "text": "hello",
        "clientMessageId": id, "expectedSessionId": "s_recipient", "delivery": "auto"
    })
    .to_string();
    row
}

#[tokio::test]
async fn persisted_started_steer_survives_restart_without_replay() {
    let path = std::env::temp_dir().join(format!(
        "steer-restart-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        let repo = CommandIntents::new(&store);
        let mut input = prompt_pending("started-steer", "recipient", 1);
        input.kind = command_kinds::harness::STEER.into();
        repo.insert_pending(input).await.unwrap();
        let claim = repo.claim_next(100, 10).await.unwrap().unwrap();
        assert_eq!(claim.attempts, 1);
        // Reproduce an already-persisted started row from the existing steer worker.
        // The native effect may have happened before the daemon stopped.
        store
            .identity_conn()
            .execute(
                "UPDATE command_intents SET started_at = 101 WHERE command_id = 'started-steer'",
                (),
            )
            .await
            .unwrap();
    }
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = daemon.compatibility_store();
    let repo = CommandIntents::new(&store);
    let replay = repo
        .claim_next_kind(111, 10, command_kinds::harness::STEER)
        .await
        .unwrap();
    assert!(
        replay.is_none(),
        "a possibly admitted steer must not be claimed again after restart: {replay:?}"
    );
    assert_eq!(
        repo.get("started-steer").await.unwrap().unwrap().attempts,
        1
    );
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn ordinary_prompt_attempt_survives_split_restart_without_replay() {
    let path = std::env::temp_dir().join(format!(
        "ordinary-restart-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        let repo = CommandIntents::new(&store);
        let mut input = prompt_pending("ordinary", "recipient", 1);
        input.idempotency_key = Some("original-client-key".into());
        repo.insert_pending(input).await.unwrap();
        let claim = repo.claim_next(100, 10).await.unwrap().unwrap();
        assert!(
            repo.mark_prompt_started_for_claim(&claim, 101)
                .await
                .unwrap(),
            "ordinary sends need the durable attempt fence too"
        );
    }
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = daemon.compatibility_store();
    let repo = CommandIntents::new(&store);
    assert!(repo.claim_next(111, 10).await.unwrap().is_none());
    assert!(repo
        .claim_next_kind(111, 10, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .is_none());
    assert!(repo
        .claim_next_ready_harness_prompt(111, 10, &[])
        .await
        .unwrap()
        .is_none());
    assert!(repo
        .claim_next_ready_harness_command(111, 10, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .is_none());
    assert!(repo
        .claim_next_ready_harness_prompt_for_session(111, 10, "s_recipient")
        .await
        .unwrap()
        .is_none());
    assert_eq!(repo.expire_started_prompt_claims(111).await.unwrap(), 1);
    let before = repo.get("ordinary").await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(before.error_json.as_deref().unwrap()).unwrap()
            ["code"],
        -32011
    );
    repo.mark_done("ordinary", "{}", 112).await.unwrap();
    repo.mark_error("ordinary", "{}", 112).await.unwrap();
    assert_eq!(repo.reap_terminal_older_than(1000).await.unwrap(), 0);
    assert_eq!(repo.get("ordinary").await.unwrap().unwrap(), before);
    let mut retry = prompt_pending("replacement-id", "recipient", 1);
    retry.idempotency_key = Some("original-client-key".into());
    assert_eq!(
        repo.insert_pending_or_resume(retry).await.unwrap(),
        "ordinary"
    );
    assert!(repo.claim_next(1001, 10).await.unwrap().is_none());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn ordinary_prompt_shutdown_and_generic_setters_cannot_clear_attempt() {
    for kind in [
        command_kinds::harness::PROMPT,
        command_kinds::harness::STEER,
    ] {
        let store = migrated().await;
        let repo = CommandIntents::new(&store);
        let mut input = prompt_pending("ordinary", "recipient", 1);
        input.kind = kind.into();
        repo.insert_pending(input).await.unwrap();
        let claim = repo.claim_next(100, 10).await.unwrap().unwrap();
        assert!(repo
            .mark_prompt_started_for_claim(&claim, 101)
            .await
            .unwrap());
        let before = repo.get("ordinary").await.unwrap().unwrap();
        assert!(!repo
            .release_claim_for_shutdown_retry("ordinary", 100)
            .await
            .unwrap());
        assert!(!repo
            .mark_done_for_claim("ordinary", 100, "{}", 102)
            .await
            .unwrap());
        assert!(!repo
            .mark_error_for_claim("ordinary", 100, "{}", 102)
            .await
            .unwrap());
        repo.mark_done("ordinary", "{}", 102).await.unwrap();
        repo.mark_error("ordinary", "{}", 102).await.unwrap();
        assert_eq!(repo.get("ordinary").await.unwrap().unwrap(), before);
        repo.reap_claimed_for_shutdown(103).await.unwrap();
        let after = repo.get("ordinary").await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(after.error_json.as_deref().unwrap())
                .unwrap()["code"],
            -32011
        );
        assert!(!repo
            .settle_prompt_claim(
                &claim,
                nexus_store::repos::PromptCommandOutcome::Completed("{}"),
                104
            )
            .await
            .unwrap());
        assert_eq!(repo.reap_terminal_older_than(200).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn prompt_attempt_cas_rejects_changed_lease_even_with_same_timestamp_and_attempt() {
    use nexus_store::repos::PromptCommandOutcome;
    for mode in ["auto", "prompt", "steer"] {
        let store = migrated().await;
        let repo = CommandIntents::new(&store);
        let mut input = if mode == "auto" {
            auto_prompt_pending("cas")
        } else {
            prompt_pending("cas", "recipient", 1)
        };
        if mode == "steer" {
            input.kind = command_kinds::harness::STEER.into();
        }
        repo.insert_pending(input).await.unwrap();
        let claim = repo.claim_next(100, 20).await.unwrap().unwrap();
        assert!(
            !repo.mark_started_for_claim("cas", 100, 101).await.unwrap(),
            "arming requires the complete captured claim, not a timestamp-only helper"
        );
        let mut wrong = claim.clone();
        wrong.lease_until = Some(121);
        assert!(
            !repo
                .mark_prompt_started_for_claim(&wrong, 101)
                .await
                .unwrap(),
            "captured lease is part of exact claim identity"
        );
        assert!(repo
            .mark_prompt_started_for_claim(&claim, 101)
            .await
            .unwrap());
        assert!(!repo
            .settle_prompt_claim(&wrong, PromptCommandOutcome::Completed("{}"), 102)
            .await
            .unwrap());
        assert!(!repo
            .defer_prompt_claim_known_not_accepted(&wrong, 102)
            .await
            .unwrap());
        assert!(!repo
            .defer_prompt_claim_known_not_accepted(&claim, 120)
            .await
            .unwrap());
        assert!(
            !repo
                .settle_prompt_claim(&claim, PromptCommandOutcome::Completed("{}"), 120)
                .await
                .unwrap(),
            "expired owners cannot settle"
        );
        assert!(repo
            .settle_prompt_claim(&claim, PromptCommandOutcome::Completed("{}"), 103)
            .await
            .unwrap());
        assert!(!repo
            .settle_prompt_claim(&claim, PromptCommandOutcome::Uncertain, 104)
            .await
            .unwrap());
        assert_eq!(repo.reap_terminal_older_than(200).await.unwrap(), 1);
    }
}

#[tokio::test]
async fn ordinary_same_timestamp_reclaim_rejects_old_attempt_and_known_results_expire() {
    use nexus_store::repos::PromptCommandOutcome;
    for kind in [
        command_kinds::harness::PROMPT,
        command_kinds::harness::STEER,
    ] {
        for rejected in [false, true] {
            let store = migrated().await;
            let repo = CommandIntents::new(&store);
            let mut input = prompt_pending("ordinary", "recipient", 1);
            input.kind = kind.into();
            repo.insert_pending(input).await.unwrap();
            let first = repo.claim_next(100, 20).await.unwrap().unwrap();
            assert!(repo
                .mark_prompt_started_for_claim(&first, 101)
                .await
                .unwrap());
            assert!(repo
                .defer_prompt_claim_known_not_accepted(&first, 102)
                .await
                .unwrap());
            // Deliberately identical timestamp and lease: attempts must still distinguish owners.
            let second = repo.claim_next(100, 20).await.unwrap().unwrap();
            assert_eq!(first.claimed_at, second.claimed_at);
            assert_eq!(first.lease_until, second.lease_until);
            assert_ne!(first.attempts, second.attempts);
            assert!(!repo
                .mark_prompt_started_for_claim(&first, 103)
                .await
                .unwrap());
            assert!(repo
                .mark_prompt_started_for_claim(&second, 103)
                .await
                .unwrap());
            assert!(!repo
                .defer_prompt_claim_known_not_accepted(&first, 104)
                .await
                .unwrap());
            assert!(!repo
                .settle_prompt_claim(&first, PromptCommandOutcome::Completed("{}"), 104)
                .await
                .unwrap());
            let outcome = if rejected {
                PromptCommandOutcome::Rejected(
                    r#"{"code":-32602,"message":"invalid exact target"}"#,
                )
            } else {
                PromptCommandOutcome::Completed("{}")
            };
            assert!(repo
                .settle_prompt_claim(&second, outcome, 104)
                .await
                .unwrap());
            assert!(!repo
                .settle_prompt_claim(&second, PromptCommandOutcome::Uncertain, 105)
                .await
                .unwrap());
            assert_eq!(repo.reap_terminal_older_than(200).await.unwrap(), 1);
        }
    }
}

async fn arm_auto(repo: &CommandIntents<'_>, id: &str, now: i64) -> bool {
    let claim = repo.get(id).await.unwrap().unwrap();
    repo.mark_prompt_started_for_claim(&claim, now)
        .await
        .unwrap()
}

#[tokio::test]
async fn started_auto_prompt_is_not_reclaimed_after_lease_expiry_by_any_claim_path() {
    let store = migrated().await;
    insert_session_with_agent_id(&store, "s_recipient", "recipient", "a_recipient").await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_auto"))
        .await
        .unwrap();
    let claim = repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&claim, 101)
        .await
        .unwrap());

    assert!(
        repo.claim_next(111, 10).await.unwrap().is_none(),
        "lease expiry is not evidence that native delivery had no effect"
    );
    assert!(repo
        .claim_next_kind(111, 10, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .is_none());
    assert!(repo
        .claim_next_ready_harness_prompt(111, 10, &[])
        .await
        .unwrap()
        .is_none());
    assert!(repo
        .claim_next_ready_harness_prompt_for_session(111, 10, "s_recipient")
        .await
        .unwrap()
        .is_none());
    assert!(repo
        .claim_next_ready_harness_command(111, 10, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .is_none());
    let unchanged = repo.get("cmd_auto").await.unwrap().unwrap();
    assert_eq!(unchanged.attempts, 1);
    assert_eq!(unchanged.started_at, Some(101));
}

#[tokio::test]
async fn auto_prompt_uncertainty_survives_a_split_daemon_store_restart() {
    let path = std::env::temp_dir().join(format!(
        "nexus-auto-restart-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    {
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        let repo = CommandIntents::new(&store);
        repo.insert_pending(auto_prompt_pending("cmd_restart_auto"))
            .await
            .unwrap();
        repo.claim_next(100, 10).await.unwrap().unwrap();
        assert!(arm_auto(&repo, "cmd_restart_auto", 101).await);
        // Simulate process death after admission was armed but before its result was recorded.
    }
    {
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        let repo = CommandIntents::new(&store);
        assert!(
            repo.claim_next(1_000, 10).await.unwrap().is_none(),
            "restart must not redeliver a potentially accepted automatic send"
        );
        assert_eq!(
            repo.get("cmd_restart_auto")
                .await
                .unwrap()
                .unwrap()
                .attempts,
            1
        );
    }
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn auto_prompt_without_a_started_boundary_remains_reclaimable() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_unstarted_auto"))
        .await
        .unwrap();
    repo.claim_next(100, 10).await.unwrap().unwrap();
    let reclaimed = repo.claim_next(111, 10).await.unwrap().unwrap();
    assert_eq!(reclaimed.command_id, "cmd_unstarted_auto");
    assert_eq!(reclaimed.attempts, 2);
}

#[tokio::test]
async fn shutdown_retry_does_not_clear_an_armed_auto_prompt() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_auto_shutdown"))
        .await
        .unwrap();
    repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(arm_auto(&repo, "cmd_auto_shutdown", 101).await);
    assert!(
        !repo
            .release_claim_for_shutdown_retry("cmd_auto_shutdown", 100)
            .await
            .unwrap(),
        "generic shutdown retry has no native evidence permitting an armed auto send to replay"
    );
    assert!(repo.claim_next(200, 10).await.unwrap().is_none());
}

#[tokio::test]
async fn expired_auto_owner_cannot_arm_admission() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_expired_auto"))
        .await
        .unwrap();
    repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(
        !arm_auto(&repo, "cmd_expired_auto", 110).await,
        "an owner whose lease already expired cannot cross native admission"
    );
    assert_eq!(repo.claim_next(111, 10).await.unwrap().unwrap().attempts, 2);
}

#[tokio::test]
async fn armed_auto_prompt_blocks_a_later_prompt_in_its_lane_after_lease_expiry() {
    let store = migrated().await;
    insert_session_with_agent_id(&store, "s_recipient", "recipient", "a_recipient").await;
    insert_session(&store, "s_other", "other").await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_auto_first"))
        .await
        .unwrap();
    repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(arm_auto(&repo, "cmd_auto_first", 101).await);
    repo.insert_pending(prompt_pending("cmd_same_lane", "recipient", 2))
        .await
        .unwrap();
    repo.insert_pending(prompt_pending("cmd_other_lane", "other", 3))
        .await
        .unwrap();
    let other = repo
        .claim_next_ready_harness_prompt(111, 10, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        other.command_id, "cmd_other_lane",
        "an expired native attempt is still unresolved; unrelated lanes must keep progressing"
    );
}

#[tokio::test]
async fn shutdown_reports_armed_auto_delivery_as_uncertain_and_retains_its_replay_fence() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_uncertain_shutdown"))
        .await
        .unwrap();
    repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(arm_auto(&repo, "cmd_uncertain_shutdown", 101).await);
    assert_eq!(repo.reap_claimed_for_shutdown(111).await.unwrap(), 1);
    let row = repo.get("cmd_uncertain_shutdown").await.unwrap().unwrap();
    let error: serde_json::Value =
        serde_json::from_str(row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        error["code"], -32011,
        "uncertainty must not look like a known rejected send"
    );
    assert!(
        !repo
            .mark_done_for_claim("cmd_uncertain_shutdown", 100, "{}", 112)
            .await
            .unwrap(),
        "late native callbacks cannot replace an uncertainty terminal"
    );
    repo.reap_terminal_older_than(1_000).await.unwrap();
    assert!(
        repo.get("cmd_uncertain_shutdown").await.unwrap().is_some(),
        "unresolved uncertainty is an outstanding delivery obligation, not expirable history"
    );
    assert!(repo.claim_next(1_001, 10).await.unwrap().is_none());
}

#[tokio::test]
async fn auto_admission_requires_the_current_attempt_and_has_one_winner() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_auto_cas"))
        .await
        .unwrap();
    let old = repo.claim_next(100, 10).await.unwrap().unwrap();
    let current = repo.claim_next(111, 10).await.unwrap().unwrap();
    let mut forged = old.clone();
    forged.claimed_at = current.claimed_at;
    forged.lease_until = current.lease_until;
    assert!(
        !repo
            .mark_prompt_started_for_claim(&forged, 112)
            .await
            .unwrap(),
        "the claim timestamp alone must not authorize an older attempt"
    );
    let (left, right) = tokio::join!(
        repo.mark_prompt_started_for_claim(&current, 112),
        repo.mark_prompt_started_for_claim(&current, 112)
    );
    assert_ne!(
        left.unwrap(),
        right.unwrap(),
        "only one worker may arm native admission"
    );
}

#[tokio::test]
async fn auto_only_current_known_nonacceptance_may_defer_and_old_callbacks_cannot_settle() {
    use nexus_store::repos::PromptCommandOutcome;
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_auto_deferred"))
        .await
        .unwrap();
    let first = repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&first, 101)
        .await
        .unwrap());
    assert!(repo
        .defer_prompt_claim_known_not_accepted(&first, 101)
        .await
        .unwrap());
    let second = repo.claim_next(102, 10).await.unwrap().unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&second, 103)
        .await
        .unwrap());
    assert!(!repo
        .defer_prompt_claim_known_not_accepted(&first, 101)
        .await
        .unwrap());
    assert!(!repo
        .settle_prompt_claim(&first, PromptCommandOutcome::Completed("{}"), 104)
        .await
        .unwrap());
    assert_eq!(repo.expire_started_prompt_claims(112).await.unwrap(), 1);
    assert!(
        !repo
            .settle_prompt_claim(&second, PromptCommandOutcome::Completed("{}"), 113)
            .await
            .unwrap(),
        "an old detached task cannot overwrite the unknown terminal with a late response"
    );
    assert!(!repo
        .defer_prompt_claim_known_not_accepted(&second, 113)
        .await
        .unwrap());
    let row = repo.get("cmd_auto_deferred").await.unwrap().unwrap();
    assert_eq!(row.status, "error");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(row.error_json.as_deref().unwrap()).unwrap()
            ["code"],
        -32011
    );
    assert!(repo.claim_next(200, 10).await.unwrap().is_none());
    let resumed = repo
        .insert_pending_or_resume(auto_prompt_pending("cmd_auto_deferred"))
        .await
        .unwrap();
    assert_eq!(resumed, "cmd_auto_deferred");
    assert!(repo.claim_next(201, 10).await.unwrap().is_none());
}

#[tokio::test]
async fn auto_known_outcomes_settle_once_and_keep_normal_retention() {
    use nexus_store::repos::PromptCommandOutcome;
    for outcome in [
        PromptCommandOutcome::Completed(r#"{"delivered":true}"#),
        PromptCommandOutcome::Rejected(r#"{"code":-32602,"message":"wrong session"}"#),
    ] {
        let store = migrated().await;
        let repo = CommandIntents::new(&store);
        repo.insert_pending(auto_prompt_pending("cmd_auto_settle"))
            .await
            .unwrap();
        let claim = repo.claim_next(100, 10).await.unwrap().unwrap();
        assert!(repo
            .mark_prompt_started_for_claim(&claim, 101)
            .await
            .unwrap());
        assert!(repo
            .settle_prompt_claim(&claim, outcome, 102)
            .await
            .unwrap());
        assert!(!repo
            .settle_prompt_claim(&claim, PromptCommandOutcome::Uncertain, 103)
            .await
            .unwrap());
        assert_eq!(repo.reap_terminal_older_than(200).await.unwrap(), 1);
    }
}

#[tokio::test]
async fn auto_fence_cannot_be_bypassed_by_legacy_settlement_helpers() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(auto_prompt_pending("cmd_auto_legacy"))
        .await
        .unwrap();
    let claim = repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(
        !repo
            .mark_started_for_claim("cmd_auto_legacy", 100, 101)
            .await
            .unwrap(),
        "automatic admission requires attempt-scoped ownership, not the legacy timestamp helper"
    );
    assert!(repo
        .mark_prompt_started_for_claim(&claim, 101)
        .await
        .unwrap());
    assert!(!repo
        .mark_done_for_claim("cmd_auto_legacy", 100, "{}", 102)
        .await
        .unwrap());
    assert!(!repo
        .mark_error_for_claim("cmd_auto_legacy", 100, "{}", 102)
        .await
        .unwrap());
    assert_eq!(repo.expire_started_prompt_claims(111).await.unwrap(), 1);
    let before = repo.get("cmd_auto_legacy").await.unwrap().unwrap();
    repo.mark_done("cmd_auto_legacy", "{}", 112).await.unwrap();
    repo.mark_error("cmd_auto_legacy", "{}", 113).await.unwrap();
    assert_eq!(
        repo.get("cmd_auto_legacy").await.unwrap().unwrap(),
        before,
        "unscoped legacy writes must not overwrite the auto uncertainty terminal"
    );
}

#[tokio::test]
async fn auto_guards_do_not_poison_legacy_claims_with_malformed_payloads() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    // Non-session commands can carry malformed payloads until their own dispatch validation.
    // Session prompts already have JSON-expression indexes that reject malformed insertion.
    let mut invalid = pending("cmd_bad_payload", 1);
    invalid.request_json = "{invalid json".into();
    repo.insert_pending(invalid).await.unwrap();
    let row = repo.claim_next(100, 10).await.unwrap().unwrap();
    assert_eq!(row.command_id, "cmd_bad_payload");
    assert!(repo
        .mark_started_for_claim(&row.command_id, 100, 101)
        .await
        .unwrap());
    repo.mark_error(&row.command_id, "legacy unstructured error", 102)
        .await
        .unwrap();
    assert_eq!(repo.reap_terminal_older_than(200).await.unwrap(), 1);
}

#[tokio::test]
async fn lane_depths_and_shutdown_reap_claimed_rows_only() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending_kind(
        "cmd_send_claimed",
        command_kinds::message_post::SEND,
        Some("s_human"),
        1,
    ))
    .await
    .unwrap();
    repo.insert_pending(pending_kind(
        "cmd_notify_pending",
        command_kinds::notification::NOTIFY,
        Some("s_human"),
        2,
    ))
    .await
    .unwrap();

    let claimed = repo.claim_next(100, 1_000).await.unwrap().unwrap();
    assert_eq!(claimed.command_id, "cmd_send_claimed");

    let mut depths = repo.lane_depths().await.unwrap();
    depths.sort_by(|left, right| left.kind.cmp(&right.kind));
    let send_depth = depths
        .iter()
        .find(|depth| depth.kind == command_kinds::message_post::SEND)
        .unwrap();
    assert_eq!(send_depth.pending, 0);
    assert_eq!(send_depth.claimed, 1);
    let notify_depth = depths
        .iter()
        .find(|depth| depth.kind == command_kinds::notification::NOTIFY)
        .unwrap();
    assert_eq!(notify_depth.pending, 1);
    assert_eq!(notify_depth.claimed, 0);
    assert_eq!(repo.expired_claimed_count(1_099).await.unwrap(), 0);
    assert_eq!(repo.expired_claimed_count(1_100).await.unwrap(), 1);

    assert_eq!(repo.reap_claimed_for_shutdown(2_000).await.unwrap(), 1);
    let reaped = repo.get("cmd_send_claimed").await.unwrap().unwrap();
    assert_eq!(reaped.status, "error");
    assert_eq!(reaped.completed_at, Some(2_000));
    assert_eq!(reaped.lease_until, None);
    assert!(reaped
        .error_json
        .as_deref()
        .unwrap()
        .contains("daemon shutdown"));

    let pending = repo.get("cmd_notify_pending").await.unwrap().unwrap();
    assert_eq!(pending.status, "pending");
    assert_eq!(pending.completed_at, None);
}

#[tokio::test]
async fn stale_claim_cannot_complete_after_reclaim() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending("cmd_retry", 1)).await.unwrap();

    let first = repo.claim_next(100, 10).await.unwrap().unwrap();
    assert_eq!(first.claimed_at, Some(100));
    let second = repo.claim_next(111, 10).await.unwrap().unwrap();
    assert_eq!(second.claimed_at, Some(111));

    assert!(!repo
        .mark_done_for_claim(
            "cmd_retry",
            first.claimed_at.unwrap(),
            r#"{"stale":true}"#,
            112
        )
        .await
        .unwrap());
    let still_claimed = repo.get("cmd_retry").await.unwrap().unwrap();
    assert_eq!(still_claimed.status, "claimed");
    assert_eq!(still_claimed.claimed_at, Some(111));
    assert_eq!(still_claimed.result_json, None);

    assert!(repo
        .mark_done_for_claim(
            "cmd_retry",
            second.claimed_at.unwrap(),
            r#"{"current":true}"#,
            113,
        )
        .await
        .unwrap());
    let done = repo.get("cmd_retry").await.unwrap().unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(done.result_json.as_deref(), Some(r#"{"current":true}"#));
}

#[tokio::test]
async fn shutdown_retry_releases_only_the_current_unfinished_claim() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    let mut prompt = pending("cmd_shutdown_retry", 1);
    prompt.kind = command_kinds::harness::PROMPT.into();
    repo.insert_pending(prompt).await.unwrap();

    let claimed = repo.claim_next(100, 1_000).await.unwrap().unwrap();
    let claimed_at = claimed.claimed_at.expect("claim timestamp");
    assert!(repo
        .mark_prompt_started_for_claim(&claimed, 101)
        .await
        .unwrap());
    assert!(repo
        .defer_prompt_claim_known_not_accepted(&claimed, 102)
        .await
        .unwrap());

    let released = repo.get("cmd_shutdown_retry").await.unwrap().unwrap();
    assert_eq!(released.status, "pending");
    assert_eq!(released.claimed_at, None);
    assert_eq!(released.started_at, None);
    assert_eq!(released.lease_until, None);
    assert_eq!(released.attempts, 1);

    let reclaimed = repo.claim_next(200, 1_000).await.unwrap().unwrap();
    assert_eq!(reclaimed.claimed_at, Some(200));
    assert!(!repo
        .release_claim_for_shutdown_retry("cmd_shutdown_retry", claimed_at)
        .await
        .unwrap());
    let still_reclaimed = repo.get("cmd_shutdown_retry").await.unwrap().unwrap();
    assert_eq!(still_reclaimed.status, "claimed");
    assert_eq!(still_reclaimed.claimed_at, Some(200));
    assert_eq!(still_reclaimed.attempts, 2);
}

#[tokio::test]
async fn stale_heartbeat_inbox_consume_claims_are_expired() {
    let store = migrated().await;
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, kind, tier, project, presence, paused, \
             last_heartbeat, created_at) VALUES ('s_dead', 'dead-agent', 'agent', 'agent', \
             'default', 'online', 0, 100, 1)",
            (),
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending_kind(
        "cmd_dead_consume",
        command_kinds::inbox::CONSUME,
        Some("s_dead"),
        1,
    ))
    .await
    .unwrap();
    repo.claim_next_kind(120, 10, command_kinds::inbox::CONSUME)
        .await
        .unwrap()
        .unwrap();

    let expired = repo.expire_stale_inbox_consumes(250, 50).await.unwrap();
    assert_eq!(expired, 1);

    let row = repo.get("cmd_dead_consume").await.unwrap().unwrap();
    assert_eq!(row.status, "error");
    assert!(row
        .error_json
        .as_deref()
        .unwrap()
        .contains("stale inbox consumer"));
    assert_eq!(row.completed_at, Some(250));
    assert_eq!(row.lease_until, None);
}

#[tokio::test]
async fn missing_session_inbox_consume_claims_are_expired() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending_kind(
        "cmd_missing_consume",
        command_kinds::inbox::CONSUME,
        Some("s_missing"),
        1,
    ))
    .await
    .unwrap();
    repo.claim_next_kind(120, 10, command_kinds::inbox::CONSUME)
        .await
        .unwrap()
        .unwrap();

    let expired = repo.expire_stale_inbox_consumes(250, 50).await.unwrap();
    assert_eq!(expired, 1);

    let row = repo.get("cmd_missing_consume").await.unwrap().unwrap();
    assert_eq!(row.status, "error");
    assert!(row
        .error_json
        .as_deref()
        .unwrap()
        .contains("stale inbox consumer"));
    assert_eq!(row.completed_at, Some(250));
    assert_eq!(row.lease_until, None);
}

#[tokio::test]
async fn null_session_inbox_consume_claims_are_expired() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending_kind(
        "cmd_null_consume",
        command_kinds::inbox::CONSUME,
        None,
        1,
    ))
    .await
    .unwrap();
    repo.claim_next_kind(120, 10, command_kinds::inbox::CONSUME)
        .await
        .unwrap()
        .unwrap();

    let expired = repo.expire_stale_inbox_consumes(250, 50).await.unwrap();
    assert_eq!(expired, 1);

    let row = repo.get("cmd_null_consume").await.unwrap().unwrap();
    assert_eq!(row.status, "error");
    assert!(row
        .error_json
        .as_deref()
        .unwrap()
        .contains("stale inbox consumer"));
    assert_eq!(row.completed_at, Some(250));
    assert_eq!(row.lease_until, None);
}

#[tokio::test]
// Raw session fixtures below hold the hashed handle the store keeps at rest
// (sha256:33ca39e7... = hash("ck_human")); a plaintext fixture would never match a stored intent.
async fn stale_client_key_inbox_consume_without_session_id_is_expired() {
    let store = migrated().await;
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, kind, tier, project, presence, paused, \
             client_key, last_heartbeat, created_at) VALUES ('s_dead_keyed', 'dead-keyed', \
             'agent', 'agent', 'default', 'online', 0, 'sha256:33ca39e7ac15e056c25c6a090ffea398c4a8041dd52faec8f50a86b7d2329eea', 100, 1)",
            (),
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending_kind(
        "cmd_dead_keyed_consume",
        command_kinds::inbox::CONSUME,
        None,
        1,
    ))
    .await
    .unwrap();
    repo.claim_next_kind(120, 10, command_kinds::inbox::CONSUME)
        .await
        .unwrap()
        .unwrap();

    let expired = repo.expire_stale_inbox_consumes(250, 50).await.unwrap();
    assert_eq!(expired, 1);

    let row = repo.get("cmd_dead_keyed_consume").await.unwrap().unwrap();
    assert_eq!(row.status, "error");
    assert!(row
        .error_json
        .as_deref()
        .unwrap()
        .contains("stale inbox consumer"));
    assert_eq!(row.completed_at, Some(250));
    assert_eq!(row.lease_until, None);
}

#[tokio::test]
async fn fresh_client_key_inbox_consume_without_session_id_is_not_expired() {
    let store = migrated().await;
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, kind, tier, project, presence, paused, \
             client_key, last_heartbeat, created_at) VALUES ('s_live_keyed', 'live-keyed', \
             'agent', 'agent', 'default', 'online', 0, 'sha256:33ca39e7ac15e056c25c6a090ffea398c4a8041dd52faec8f50a86b7d2329eea', 240, 1)",
            (),
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending_kind(
        "cmd_live_keyed_consume",
        command_kinds::inbox::CONSUME,
        None,
        1,
    ))
    .await
    .unwrap();
    repo.claim_next_kind(245, 10, command_kinds::inbox::CONSUME)
        .await
        .unwrap()
        .unwrap();

    let expired = repo.expire_stale_inbox_consumes(250, 50).await.unwrap();
    assert_eq!(expired, 0);

    let row = repo.get("cmd_live_keyed_consume").await.unwrap().unwrap();
    assert_eq!(row.status, "claimed");
    assert_eq!(row.lease_until, Some(255));
}

#[tokio::test]
async fn fresh_client_key_in_another_project_is_not_expired() {
    let store = migrated().await;
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, kind, tier, project, presence, paused, \
             client_key, last_heartbeat, created_at) VALUES ('s_cross_project_keyed', \
             'cross-project-keyed', 'agent', 'agent', 'actual-project', 'online', 0, \
             'sha256:7466e5936de43189da907535b22d240483dc992e008f18360fdba7e2c5b15ead', 240, 1)",
            (),
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&store);
    let mut intent = pending_kind(
        "cmd_cross_project_keyed_consume",
        command_kinds::inbox::CONSUME,
        None,
        1,
    );
    intent.project = "stale-project-metadata".into();
    intent.caller_client_key = Some("ck_cross_project".into());
    repo.insert_pending(intent).await.unwrap();
    repo.claim_next_kind(245, 10, command_kinds::inbox::CONSUME)
        .await
        .unwrap()
        .unwrap();

    let expired = repo.expire_stale_inbox_consumes(250, 50).await.unwrap();
    assert_eq!(expired, 0);
    assert_eq!(
        repo.get("cmd_cross_project_keyed_consume")
            .await
            .unwrap()
            .unwrap()
            .status,
        "claimed"
    );
}

#[tokio::test]
async fn fresh_heartbeat_inbox_consume_claims_are_not_expired() {
    let store = migrated().await;
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, kind, tier, project, presence, paused, \
             last_heartbeat, created_at) VALUES ('s_live', 'live-agent', 'agent', 'agent', \
             'default', 'online', 0, 240, 1)",
            (),
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&store);
    repo.insert_pending(pending_kind(
        "cmd_live_consume",
        command_kinds::inbox::CONSUME,
        Some("s_live"),
        1,
    ))
    .await
    .unwrap();
    repo.claim_next_kind(245, 10, command_kinds::inbox::CONSUME)
        .await
        .unwrap()
        .unwrap();

    let expired = repo.expire_stale_inbox_consumes(250, 50).await.unwrap();
    assert_eq!(expired, 0);

    let row = repo.get("cmd_live_consume").await.unwrap().unwrap();
    assert_eq!(row.status, "claimed");
    assert_eq!(row.lease_until, Some(255));
}

#[tokio::test]
async fn harness_prompt_claim_skips_target_with_live_claim() {
    let store = migrated().await;
    insert_session(&store, "s_alpha", "alpha").await;
    insert_session(&store, "s_blake", "blake").await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt_pending("cmd_alpha_1", "alpha", 1))
        .await
        .unwrap();
    repo.insert_pending(prompt_pending("cmd_alpha_2", "alpha", 2))
        .await
        .unwrap();
    repo.insert_pending(prompt_pending("cmd_blake", "blake", 3))
        .await
        .unwrap();

    let first = repo
        .claim_next_ready_harness_prompt(100, 5_000, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.command_id, "cmd_alpha_1");

    let second = repo
        .claim_next_ready_harness_prompt(101, 5_000, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        second.command_id, "cmd_blake",
        "same-session cmd_alpha_2 must be skipped while cmd_alpha_1 is claimed"
    );

    let blocked = repo.get("cmd_alpha_2").await.unwrap().unwrap();
    assert_eq!(blocked.status, "pending");
}

#[tokio::test]
async fn harness_prompt_claim_skips_turn_tracker_active_sessions() {
    let store = migrated().await;
    insert_session(&store, "s_alpha", "alpha").await;
    insert_session(&store, "s_blake", "blake").await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt_pending("cmd_alpha", "alpha", 1))
        .await
        .unwrap();
    repo.insert_pending(prompt_pending("cmd_blake", "blake", 2))
        .await
        .unwrap();

    let claimed = repo
        .claim_next_ready_harness_prompt(100, 5_000, &["s_alpha".to_string()])
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        claimed.command_id, "cmd_blake",
        "active turn tracker sessions must be excluded before claiming"
    );
    let skipped = repo.get("cmd_alpha").await.unwrap().unwrap();
    assert_eq!(skipped.status, "pending");
}

#[tokio::test]
async fn harness_prompt_claim_waits_for_older_durable_delivery_obligation() {
    let identity_path = std::env::temp_dir().join(format!(
        "nexus-command-intents-obligation-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    ));
    let daemon = DaemonStore::open(identity_path.to_string_lossy().as_ref())
        .await
        .unwrap();
    let store = daemon.compatibility_store();
    insert_session_with_agent_id(&store, "s_alpha", "alpha", "a_alpha").await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt_pending("cmd_alpha", "alpha", 20))
        .await
        .unwrap();
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_before_prompt".into(),
            recipient_agent_id: "a_alpha".into(),
            recipient_runtime_id: Some("s_alpha".into()),
            payload_json: r#"{"message":{"id":"m_before_prompt"}}"#.into(),
            dedupe_key: "m_before_prompt:a_alpha".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: 10,
        })
        .await
        .unwrap();

    assert!(repo
        .claim_next_ready_harness_prompt(100, 5_000, &[])
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        repo.get("cmd_alpha").await.unwrap().unwrap().status,
        "pending",
        "a prompt must not overtake older durable bus delivery during restart recovery"
    );

    DeliveryObligations::new(&store)
        .remove("m_before_prompt", "a_alpha")
        .await
        .unwrap();
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_after_prompt".into(),
            recipient_agent_id: "a_alpha".into(),
            recipient_runtime_id: Some("s_alpha".into()),
            payload_json: r#"{"message":{"id":"m_after_prompt"}}"#.into(),
            dedupe_key: "m_after_prompt:a_alpha".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: 30,
        })
        .await
        .unwrap();
    let claimed = repo
        .claim_next_ready_harness_prompt(101, 5_000, &[])
        .await
        .unwrap()
        .expect("a newer delivery must not hold an older prompt");
    assert_eq!(claimed.command_id, "cmd_alpha");

    drop(store);
    drop(daemon);
    let _ = std::fs::remove_file(identity_path);
}

#[tokio::test]
async fn native_operator_queue_can_submit_during_older_bus_obligation_without_settling_it() {
    for actor in [false, true] {
        let path = std::env::temp_dir().join(format!(
            "nexus-native-queue-{}-{}-{actor}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        insert_session_with_agent_id(&store, "s_alpha", "alpha", "a_alpha").await;
        let repo = CommandIntents::new(&store);
        repo.insert_pending(prompt_pending("cmd_alpha", "alpha", 20))
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: "m_old".into(),
                recipient_agent_id: "a_alpha".into(),
                recipient_runtime_id: Some("s_alpha".into()),
                payload_json: "{}".into(),
                dedupe_key: "m_old:a_alpha".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: 10,
            })
            .await
            .unwrap();
        assert!(repo
            .claim_next_ready_harness_prompt_with_native_queues(100, 5000, &[], &["foreign".into()])
            .await
            .unwrap()
            .is_none());
        assert!(repo
            .claim_next_ready_harness_prompt_with_native_queues(
                100,
                5000,
                &["s_alpha".into()],
                &["s_alpha".into()]
            )
            .await
            .unwrap()
            .is_none());
        let claimed = if actor {
            repo.claim_next_ready_harness_prompt_for_session_with_native_queue(
                100, 5000, "s_alpha", true,
            )
            .await
            .unwrap()
        } else {
            repo.claim_next_ready_harness_prompt_with_native_queue_predicate(
                100,
                5000,
                &[],
                |session| session.0 == "s_alpha",
            )
            .await
            .unwrap()
        };
        assert_eq!(claimed.unwrap().command_id, "cmd_alpha");
        let mut rows = store
            .identity_conn()
            .query(
                "SELECT state FROM delivery_obligations WHERE message_id = 'm_old'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            "pending"
        );
        drop(rows);
        drop(repo);
        drop(store);
        drop(daemon);
        let _ = std::fs::remove_file(path);
    }
}

#[tokio::test]
async fn harness_prompt_session_actor_claims_only_its_target_session() {
    let store = migrated().await;
    insert_session(&store, "s_alpha", "alpha").await;
    insert_session(&store, "s_blake", "blake").await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt_pending("cmd_blake", "blake", 1))
        .await
        .unwrap();
    repo.insert_pending(prompt_pending("cmd_alpha", "alpha", 2))
        .await
        .unwrap();

    let claimed = repo
        .claim_next_ready_harness_prompt_for_session(100, 5_000, "s_alpha")
        .await
        .unwrap()
        .unwrap();

    assert_eq!(claimed.command_id, "cmd_alpha");
    let blake = repo.get("cmd_blake").await.unwrap().unwrap();
    assert_eq!(
        blake.status, "pending",
        "session actor must not steal another session's older prompt"
    );
}

#[tokio::test]
async fn harness_prompt_session_actor_matches_agent_id_targets() {
    let store = migrated().await;
    insert_session_with_agent_id(&store, "s_alpha", "alpha", "a_alpha").await;
    insert_session_with_agent_id(&store, "s_blake", "blake", "a_blake").await;
    let repo = CommandIntents::new(&store);
    let mut blake = prompt_pending("cmd_blake", "ignored-name", 1);
    blake.request_json =
        r#"{"agentId":"a_blake","name":"stale-blake","text":"hello blake","clientMessageId":null}"#
            .to_string();
    let mut target_prompt = prompt_pending("cmd_alpha", "ignored-name", 2);
    target_prompt.request_json =
        r#"{"agentId":"a_alpha","name":"stale-alpha","text":"hello alpha","clientMessageId":null}"#
            .to_string();
    repo.insert_pending(blake).await.unwrap();
    repo.insert_pending(target_prompt).await.unwrap();

    let claimed = repo
        .claim_next_ready_harness_prompt_for_session(100, 5_000, "s_alpha")
        .await
        .unwrap()
        .unwrap();

    assert_eq!(claimed.command_id, "cmd_alpha");
    let blake = repo.get("cmd_blake").await.unwrap().unwrap();
    assert_eq!(blake.status, "pending");
}

#[tokio::test]
async fn harness_prompt_agent_id_targets_the_active_runtime_not_a_newer_stale_session() {
    let store = migrated().await;
    insert_session_with_agent_id(&store, "s_alpha_active", "alpha", "a_alpha").await;
    store
        .conn
        .execute(
            "UPDATE sessions SET project = 'runtime-metadata', created_at = 1 \
             WHERE session_id = 's_alpha_active'",
            (),
        )
        .await
        .unwrap();
    insert_session_with_agent_id(&store, "s_alpha_stale", "stale-alpha", "a_alpha").await;
    store
        .conn
        .execute(
            "UPDATE sessions SET project = 'other-metadata', created_at = 2 \
             WHERE session_id = 's_alpha_stale'",
            (),
        )
        .await
        .unwrap();
    insert_durable_agent_with_active_runtime(&store, "a_alpha", "current-alpha", "s_alpha_active").await;
    let repo = CommandIntents::new(&store);
    let mut prompt = prompt_pending("cmd_active_alpha", "stale-name", 1);
    prompt.project = "caller-metadata".into();
    prompt.request_json =
        r#"{"agentId":"a_alpha","name":"stale-name","text":"hello","clientMessageId":null}"#.into();
    repo.insert_pending(prompt).await.unwrap();

    assert!(repo
        .claim_next_ready_harness_prompt_for_session(100, 5_000, "s_alpha_stale")
        .await
        .unwrap()
        .is_none());
    let claimed = repo
        .claim_next_ready_harness_prompt_for_session(100, 5_000, "s_alpha_active")
        .await
        .unwrap()
        .expect("the active runtime owns the stable-id lane");
    assert_eq!(claimed.command_id, "cmd_active_alpha");
}

#[tokio::test]
async fn harness_prompt_name_target_is_global_and_project_is_only_caller_metadata() {
    let store = migrated().await;
    insert_session(&store, "s_global_alpha", "global-alpha").await;
    store
        .conn
        .execute(
            "UPDATE sessions SET project = 'runtime-metadata' WHERE session_id = 's_global_alpha'",
            (),
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&store);
    let mut prompt = prompt_pending("cmd_global_alpha", "global-alpha", 1);
    prompt.project = "caller-metadata".into();
    repo.insert_pending(prompt).await.unwrap();

    let claimed = repo
        .claim_next_ready_harness_prompt_for_session(100, 5_000, "s_global_alpha")
        .await
        .unwrap()
        .expect("globally unique names route across project metadata");
    assert_eq!(claimed.command_id, "cmd_global_alpha");
}

#[tokio::test]
async fn harness_prompt_name_target_rejects_global_ambiguity() {
    let store = migrated().await;
    store
        .conn
        .execute("DROP INDEX idx_sessions_name", ())
        .await
        .unwrap();
    insert_session(&store, "s_alpha_one", "ambiguous-alpha").await;
    insert_session(&store, "s_alpha_two", "ambiguous-alpha").await;
    store
        .conn
        .execute(
            "UPDATE sessions SET project = CASE session_id \
             WHEN 's_alpha_one' THEN 'one' ELSE 'two' END",
            (),
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt_pending("cmd_ambiguous_alpha", "ambiguous-alpha", 1))
        .await
        .unwrap();

    let error = repo
        .claim_next_ready_harness_prompt(100, 5_000, &[])
        .await
        .expect_err("ambiguous global names must fail closed");
    assert!(error.to_string().contains("ambiguous"));
}

fn delegated_peer_send_intent(
    command_id: &str,
    link_namespace: &str,
    link_label: &str,
    sender: &str,
    body: &str,
    idempotency_key: &str,
) -> NewCommandIntent {
    let qualified = format!("{sender}@{link_label}");
    let principal = format!("peer:{link_namespace}:{sender}");
    let request = serde_json::json!({
        "to": { "verb": "dm", "agentId": "a_owner_alpha", "name": "alpha" },
        "body": body,
        "metadata": {
            "peer": {
                "originNode": link_label,
                "originLinkId": link_namespace,
                "via": [link_label],
                "deliveryId": "d_retry_rename_1",
                "fromName": sender,
                "fromQualified": qualified,
            }
        },
        "idempotencyKey": idempotency_key,
    });
    NewCommandIntent {
        command_id: command_id.to_string(),
        kind: command_kinds::message_post::SEND.to_string(),
        project: "default".to_string(),
        caller_name: qualified,
        caller_session_id: Some(principal.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(principal.clone()),
        caller_client_key: None,
        caller_principal_id: Some(principal),
        caller_kind: Some("trusted.human".to_string()),
        caller_tier: Some("agent".to_string()),
        idempotency_key: Some(idempotency_key.to_string()),
        request_json: request.to_string(),
        created_at: 1,
    }
}

#[tokio::test]
async fn delegated_peer_pending_ingress_retry_survives_link_rename_and_rejects_conflicts() {
    for (label, namespace) in [
        ("fresh-uuid", "lnk_550e8400-e29b-41d4-a716-446655440000"),
        ("legacy-backfill", "milan"),
    ] {
        let store = migrated().await;
        let repo = CommandIntents::new(&store);
        let idempotency_key = format!("peer:dm:{namespace}:agent:a_owner_alpha:d_retry_rename_1");
        let first = delegated_peer_send_intent(
            "cmd_peer_1",
            namespace,
            "milan",
            "operator",
            "hello across rename",
            &idempotency_key,
        );
        assert_eq!(
            repo.insert_pending_or_resume(first).await.unwrap(),
            "cmd_peer_1",
            "{label}"
        );

        // 1. Same command_id pending-ingress retry after link rename ("milan" -> "milan-laptop").
        let same_cmd_retry = delegated_peer_send_intent(
            "cmd_peer_1",
            namespace,
            "milan-laptop",
            "operator",
            "hello across rename",
            &idempotency_key,
        );
        assert_eq!(
            repo.insert_pending_or_resume(same_cmd_retry).await.unwrap(),
            "cmd_peer_1",
            "{label}: same command_id retry across rename must resume"
        );

        // 2. Fresh command_id with same immutable idempotency_key after link rename.
        let idempotent_retry = delegated_peer_send_intent(
            "cmd_peer_2",
            namespace,
            "milan-laptop",
            "operator",
            "hello across rename",
            &idempotency_key,
        );
        assert_eq!(
            repo.insert_pending_or_resume(idempotent_retry)
                .await
                .unwrap(),
            "cmd_peer_1",
            "{label}: idempotency key retry across rename must resume"
        );

        // 3. Conflicting retries after rename MUST fail closed!
        let mut wrong_body = delegated_peer_send_intent(
            "cmd_peer_1",
            namespace,
            "milan-laptop",
            "operator",
            "mutated body!",
            &idempotency_key,
        );
        assert!(
            repo.insert_pending_or_resume(wrong_body.clone())
                .await
                .is_err(),
            "{label}: altered body must fail closed"
        );
        wrong_body.command_id = "cmd_peer_3".into();
        assert!(
            repo.insert_pending_or_resume(wrong_body).await.is_err(),
            "{label}: altered body on idempotency retry must fail closed"
        );

        let wrong_sender = delegated_peer_send_intent(
            "cmd_peer_1",
            namespace,
            "milan-laptop",
            "mallory",
            "hello across rename",
            &idempotency_key,
        );
        assert!(
            repo.insert_pending_or_resume(wrong_sender).await.is_err(),
            "{label}: altered sender must fail closed"
        );

        let mut wrong_origin_link = delegated_peer_send_intent(
            "cmd_peer_1",
            namespace,
            "milan-laptop",
            "operator",
            "hello across rename",
            &idempotency_key,
        );
        wrong_origin_link.request_json = wrong_origin_link
            .request_json
            .replace(namespace, "lnk_rogue");
        assert!(
            repo.insert_pending_or_resume(wrong_origin_link)
                .await
                .is_err(),
            "{label}: altered originLinkId must fail closed"
        );

        let mut rows = store
            .conn
            .query("SELECT COUNT(*) FROM command_intents", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            1
        );
    }
}

fn delegated_peer_thread_send_intent(
    command_id: &str,
    link_namespace: &str,
    link_label: &str,
    sender: &str,
    thread_id: &str,
    body: &str,
    idempotency_key: &str,
) -> NewCommandIntent {
    let qualified = format!("{sender}@{link_label}");
    let principal = format!("peer:{link_namespace}:{sender}");
    let request = serde_json::json!({
        "to": { "verb": "post", "thread": "ops" },
        "expectedThreadId": thread_id,
        "body": body,
        "metadata": {
            "peer": {
                "originNode": link_label,
                "originLinkId": link_namespace,
                "via": [link_label],
                "deliveryId": "d_th_rename_1",
                "fromName": sender,
                "fromQualified": qualified,
            }
        },
        "idempotencyKey": idempotency_key,
    });
    NewCommandIntent {
        command_id: command_id.to_string(),
        kind: command_kinds::message_post::SEND.to_string(),
        project: "default".to_string(),
        caller_name: qualified,
        caller_session_id: Some(principal.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(principal.clone()),
        caller_client_key: None,
        caller_principal_id: Some(principal),
        caller_kind: Some("trusted.human".to_string()),
        caller_tier: Some("agent".to_string()),
        idempotency_key: Some(idempotency_key.to_string()),
        request_json: request.to_string(),
        created_at: 1,
    }
}

fn delegated_peer_prompt_intent(
    command_id: &str,
    link_namespace: &str,
    link_label: &str,
    sender: &str,
    session_id: &str,
    text: &str,
    client_message_id: &str,
) -> NewCommandIntent {
    let qualified = format!("{sender}@{link_label}");
    let principal = format!("peer:{link_namespace}:{sender}");
    let peer_session = format!("peer:{link_namespace}:{session_id}");
    let request = serde_json::json!({
        "name": "alpha",
        "agentId": "a_owner_alpha",
        "expectedSessionId": "s_alpha_1",
        "expectedRuntimeId": "s_alpha_1",
        "text": text,
        "clientMessageId": client_message_id,
    });
    NewCommandIntent {
        command_id: command_id.to_string(),
        kind: command_kinds::harness::PROMPT.to_string(),
        project: "default".to_string(),
        caller_name: qualified,
        caller_session_id: Some(peer_session.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(peer_session),
        caller_client_key: None,
        caller_principal_id: Some(principal),
        caller_kind: Some("trusted.human".to_string()),
        caller_tier: Some("agent".to_string()),
        idempotency_key: Some(client_message_id.to_string()),
        request_json: request.to_string(),
        created_at: 1,
    }
}

#[tokio::test]
async fn delegated_peer_thread_and_prompt_crash_recovery_survive_link_rename_without_replay() {
    use nexus_store::repos::daemon_state::PendingPromptReceipt;

    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    let namespace = "lnk_550e8400-e29b-41d4-a716-446655440000";

    // 1. Thread post retry across rename resumes without replay and rejects thread witness drift.
    let th_idem = format!("peer:thread:{namespace}:t_ops_1:d_th_rename_1");
    let th_first = delegated_peer_thread_send_intent(
        "cmd_peer_th_1",
        namespace,
        "milan",
        "operator",
        "t_ops_1",
        "thread across rename",
        &th_idem,
    );
    assert_eq!(
        repo.insert_pending_or_resume(th_first).await.unwrap(),
        "cmd_peer_th_1"
    );
    assert_eq!(
        repo.insert_pending_or_resume(delegated_peer_thread_send_intent(
            "cmd_peer_th_1",
            namespace,
            "milan-laptop",
            "operator",
            "t_ops_1",
            "thread across rename",
            &th_idem,
        ))
        .await
        .unwrap(),
        "cmd_peer_th_1"
    );
    assert_eq!(
        repo.insert_pending_or_resume(delegated_peer_thread_send_intent(
            "cmd_peer_th_2",
            namespace,
            "milan-laptop",
            "operator",
            "t_ops_1",
            "thread across rename",
            &th_idem,
        ))
        .await
        .unwrap(),
        "cmd_peer_th_1"
    );
    assert!(repo
        .insert_pending_or_resume(delegated_peer_thread_send_intent(
            "cmd_peer_th_1",
            namespace,
            "milan-laptop",
            "operator",
            "t_ops_wrong",
            "thread across rename",
            &th_idem,
        ))
        .await
        .is_err());

    // 2. Armed prompt without native receipt reaps to DELIVERY_UNCERTAIN across shutdown;
    //    post-rename retry resumes that fail-closed uncertainty without re-queuing or replaying.
    let uncertain_first = delegated_peer_prompt_intent(
        "cmd_peer_prompt_uncertain",
        namespace,
        "milan",
        "operator",
        "origin_sess_1",
        "run checks",
        "cm_uncertain_1",
    );
    assert_eq!(
        repo.insert_pending_or_resume_bounded_session_prompt(uncertain_first, 8)
            .await
            .unwrap(),
        "cmd_peer_prompt_uncertain"
    );
    let claim_uncertain = repo
        .claim_next_kind(100, 30, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim_uncertain.command_id, "cmd_peer_prompt_uncertain");
    assert!(repo
        .mark_prompt_started_for_claim(&claim_uncertain, 101)
        .await
        .unwrap());
    repo.reap_claimed_for_shutdown(102).await.unwrap();

    for retry_cmd_id in ["cmd_peer_prompt_uncertain", "cmd_peer_prompt_uncertain_2"] {
        let resumed = repo
            .insert_pending_or_resume_bounded_session_prompt(
                delegated_peer_prompt_intent(
                    retry_cmd_id,
                    namespace,
                    "milan-laptop",
                    "operator",
                    "origin_sess_1",
                    "run checks",
                    "cm_uncertain_1",
                ),
                8,
            )
            .await
            .unwrap();
        assert_eq!(resumed, "cmd_peer_prompt_uncertain");
    }
    let uncertain_row = repo
        .get("cmd_peer_prompt_uncertain")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(uncertain_row.status, "error");
    assert_eq!(uncertain_row.attempts, 1);
    let err_json: serde_json::Value =
        serde_json::from_str(uncertain_row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_json["code"], nexus_contracts::codes::DELIVERY_UNCERTAIN);

    // 3. Armed prompt with PendingPromptReceipt recovers to transport_written receipt on shutdown;
    //    post-rename retry resumes that recovered receipt without replaying.
    let receipt_first = delegated_peer_prompt_intent(
        "cmd_peer_prompt_receipt",
        namespace,
        "milan",
        "operator",
        "origin_sess_1",
        "run deploy",
        "cm_receipt_1",
    );
    assert_eq!(
        repo.insert_pending_or_resume_bounded_session_prompt(receipt_first, 8)
            .await
            .unwrap(),
        "cmd_peer_prompt_receipt"
    );
    let claim_receipt = repo
        .claim_next_kind(200, 30, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim_receipt.command_id, "cmd_peer_prompt_receipt");
    assert!(repo
        .mark_prompt_started_for_claim(&claim_receipt, 201)
        .await
        .unwrap());
    PendingPromptReceipt {
        command_id: claim_receipt.command_id.clone(),
        attempt: claim_receipt.attempts,
        message_id: "cm_receipt_1".into(),
        session: "s_alpha_1".into(),
        harness: "claude".into(),
    }
    .arm(&store)
    .await
    .unwrap();
    repo.reap_claimed_for_shutdown(202).await.unwrap();

    for retry_cmd_id in ["cmd_peer_prompt_receipt", "cmd_peer_prompt_receipt_2"] {
        let resumed = repo
            .insert_pending_or_resume_bounded_session_prompt(
                delegated_peer_prompt_intent(
                    retry_cmd_id,
                    namespace,
                    "milan-laptop",
                    "operator",
                    "origin_sess_1",
                    "run deploy",
                    "cm_receipt_1",
                ),
                8,
            )
            .await
            .unwrap();
        assert_eq!(resumed, "cmd_peer_prompt_receipt");
    }
    let receipt_row = repo.get("cmd_peer_prompt_receipt").await.unwrap().unwrap();
    assert_eq!(receipt_row.status, "done");
    assert_eq!(receipt_row.attempts, 1);
    let res_json: serde_json::Value =
        serde_json::from_str(receipt_row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res_json["receipt"], "transport_written");
    assert!(repo
        .claim_next_kind(300, 30, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn reap_terminal_subscription_next_is_bounded_indexed_and_preserves_active_and_other_kinds() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);

    let insert_row = |id: &str, kind: &str, status: &str, completed_at: Option<i64>| {
        let store = &store;
        let id = id.to_string();
        let kind = kind.to_string();
        let status = status.to_string();
        async move {
            store
                .identity_conn()
                .execute(
                    "INSERT INTO command_intents (command_id, kind, status, project, caller_name, request_json, created_at, completed_at)
                     VALUES (?1, ?2, ?3, 'default', 'alpha', '{}', 1, ?4)",
                    libsql::params![id, kind, status, completed_at],
                )
                .await
                .unwrap();
        }
    };

    for i in 0..5 {
        let status = match i % 3 {
            0 => "done",
            1 => "error",
            _ => "cancelled",
        };
        insert_row(
            &format!("sub_old_{i}"),
            nexus_store::command_kinds::inbox::SUBSCRIPTION_NEXT,
            status,
            Some(100 + i),
        )
        .await;
    }
    insert_row(
        "sub_fresh_done",
        nexus_store::command_kinds::inbox::SUBSCRIPTION_NEXT,
        "done",
        Some(500),
    )
    .await;
    insert_row(
        "sub_pending",
        nexus_store::command_kinds::inbox::SUBSCRIPTION_NEXT,
        "pending",
        None,
    )
    .await;
    insert_row(
        "sub_claimed",
        nexus_store::command_kinds::inbox::SUBSCRIPTION_NEXT,
        "claimed",
        None,
    )
    .await;
    insert_row(
        "prompt_old_done",
        nexus_store::command_kinds::harness::PROMPT,
        "done",
        Some(100),
    )
    .await;
    insert_row(
        "post_old_done",
        nexus_store::command_kinds::message_post::SEND,
        "done",
        Some(100),
    )
    .await;

    {
        let mut plan_rows = store
            .identity_conn()
            .query(
                "EXPLAIN QUERY PLAN DELETE FROM command_intents \
                 WHERE command_id IN ( \
                   SELECT command_id FROM command_intents \
                   WHERE kind = ?1 \
                     AND status IN ('done', 'error', 'cancelled') \
                     AND completed_at IS NOT NULL \
                     AND completed_at <= ?2 \
                   ORDER BY completed_at ASC \
                   LIMIT ?3 \
                 )",
                libsql::params![
                    nexus_store::command_kinds::inbox::SUBSCRIPTION_NEXT,
                    200i64,
                    3i64
                ],
            )
            .await
            .unwrap();
        let mut plan = Vec::new();
        while let Some(row) = plan_rows.next().await.unwrap() {
            plan.push(row.get::<String>(3).unwrap());
        }
        assert!(
            plan.iter().any(|d| d.contains("idx_command_intents_kind_completed_terminal")),
            "expected idx_command_intents_kind_completed_terminal in plan {plan:?}"
        );
        assert!(
            !plan.iter().any(|d| d.contains("SCAN command_intents")),
            "unexpected SCAN command_intents in plan {plan:?}"
        );
    }

    let first_batch = repo
        .reap_terminal_subscription_next_older_than(200, 3)
        .await
        .unwrap();
    assert_eq!(first_batch, 3);

    let second_batch = repo
        .reap_terminal_subscription_next_older_than(200, 3)
        .await
        .unwrap();
    assert_eq!(second_batch, 2);

    let third_batch = repo
        .reap_terminal_subscription_next_older_than(200, 3)
        .await
        .unwrap();
    assert_eq!(third_batch, 0);

    assert!(repo.get("sub_fresh_done").await.unwrap().is_some());
    assert!(repo.get("sub_pending").await.unwrap().is_some());
    assert!(repo.get("sub_claimed").await.unwrap().is_some());
    assert!(repo.get("prompt_old_done").await.unwrap().is_some());
    assert!(repo.get("post_old_done").await.unwrap().is_some());
}

fn peer_delivery_failure_intent(
    command_id: &str,
    link_namespace: &str,
    report_id: &str,
    sender_agent_id: &str,
    remote_message_id: &str,
    attempt: u64,
    uncertain_receipt: Option<serde_json::Value>,
) -> NewCommandIntent {
    let mut body = serde_json::json!({
        "reportId": report_id,
        "localMessageId": "m-original",
        "remoteMessageId": remote_message_id,
        "failedRecipientAgentId": "a-failed-recipient",
        "attempt": attempt,
        "errorCode": "receiver_delivery_failed",
        "senderAgentId": sender_agent_id,
    });
    if let Some(marker) = uncertain_receipt {
        body.as_object_mut()
            .unwrap()
            .insert("uncertainReceipt".into(), marker);
    }
    let idempotency_key = format!("peer-delivery:{report_id}");
    let caller_identity = format!("peer-delivery:{link_namespace}:{report_id}");
    let request = serde_json::json!({
        "target": { "kind": "agent", "agentId": sender_agent_id },
        "source": "peer.delivery.failure",
        "idempotencyKey": idempotency_key,
        "body": body.to_string(),
    });
    NewCommandIntent {
        command_id: command_id.to_string(),
        kind: command_kinds::notification::SEND.to_string(),
        project: "default".to_string(),
        caller_name: "peer.delivery.failure".to_string(),
        caller_session_id: Some(caller_identity.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(caller_identity.clone()),
        caller_client_key: None,
        caller_principal_id: Some(caller_identity),
        caller_kind: Some("trusted.notification".to_string()),
        caller_tier: Some("agent".to_string()),
        idempotency_key: Some(idempotency_key),
        request_json: request.to_string(),
        created_at: 1,
    }
}

#[tokio::test]
async fn legacy_peer_delivery_failure_recovers_existing_command_across_upgrade_and_fails_closed() {
    let report = "a".repeat(64);
    for (label, namespace) in [
        ("fresh-uuid", "lnk_550e8400-e29b-41d4-a716-446655440000"),
        ("legacy-backfill", "milan"),
    ] {
        for initial_state in ["pending", "claimed", "done"] {
            let store = migrated().await;
            let repo = CommandIntents::new(&store);
            let legacy = peer_delivery_failure_intent(
                "cmd_legacy_1",
                namespace,
                &report,
                "a-original-sender",
                "m-remote",
                1,
                Some(serde_json::json!(true)),
            );
            let original_request_json = legacy.request_json.clone();
            assert_eq!(
                repo.insert_pending_or_resume(legacy).await.unwrap(),
                "cmd_legacy_1",
                "{label}/{initial_state}"
            );
            if initial_state == "claimed" {
                let claimed = repo.claim_next(10, 5_000).await.unwrap().unwrap();
                assert_eq!(claimed.command_id, "cmd_legacy_1");
            } else if initial_state == "done" {
                let claimed = repo.claim_next(10, 5_000).await.unwrap().unwrap();
                assert!(repo
                    .mark_done_for_claim(
                        &claimed.command_id,
                        claimed.claimed_at.unwrap(),
                        r#"{"messageId":"notif_legacy_1"}"#,
                        20,
                    )
                    .await
                    .unwrap());
            }

            let new_format_retry = peer_delivery_failure_intent(
                "cmd_upgrade_retry",
                namespace,
                &report,
                "a-original-sender",
                "m-remote",
                1,
                None,
            );
            assert_eq!(
                repo.insert_pending_or_resume(new_format_retry)
                    .await
                    .unwrap(),
                "cmd_legacy_1",
                "{label}/{initial_state}: upgraded 7-field replay must recover legacy receipt"
            );

            let same_id_retry = peer_delivery_failure_intent(
                "cmd_legacy_1",
                namespace,
                &report,
                "a-original-sender",
                "m-remote",
                1,
                None,
            );
            assert_eq!(
                repo.insert_pending_or_resume(same_id_retry).await.unwrap(),
                "cmd_legacy_1",
                "{label}/{initial_state}: same command_id retry must recover legacy receipt"
            );

            let persisted = repo.get("cmd_legacy_1").await.unwrap().unwrap();
            assert_eq!(persisted.request_json, original_request_json);
            let mut rows = store
                .conn
                .query("SELECT COUNT(*) FROM command_intents", ())
                .await
                .unwrap();
            assert_eq!(
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
                1
            );
        }
    }

    // Negative controls: every mutation, extra field, malformed marker, foreign namespace/key,
    // non-peer.delivery.failure notification, and reverse direction MUST fail closed.
    let store = migrated().await;
    let repo = CommandIntents::new(&store);
    let namespace = "lnk_550e8400-e29b-41d4-a716-446655440000";
    let legacy = peer_delivery_failure_intent(
        "cmd_legacy_strict",
        namespace,
        &report,
        "a-original-sender",
        "m-remote",
        1,
        Some(serde_json::json!(true)),
    );
    repo.insert_pending_or_resume(legacy.clone()).await.unwrap();

    let base_retry = peer_delivery_failure_intent(
        "cmd_retry_conflict",
        namespace,
        &report,
        "a-original-sender",
        "m-remote",
        1,
        None,
    );

    // 1. Changed caller identity fields.
    let mut wrong_caller_name = base_retry.clone();
    wrong_caller_name.caller_name = "other.source".into();
    assert!(repo
        .insert_pending_or_resume(wrong_caller_name)
        .await
        .is_err());

    let mut wrong_namespace = base_retry.clone();
    wrong_namespace.command_id = "cmd_legacy_strict".into();
    let other_ns_id = format!("peer-delivery:lnk_other:{report}");
    wrong_namespace.caller_session_id = Some(other_ns_id.clone());
    wrong_namespace.caller_runtime_id = Some(other_ns_id.clone());
    wrong_namespace.caller_principal_id = Some(other_ns_id);
    assert!(repo
        .insert_pending_or_resume(wrong_namespace)
        .await
        .is_err());

    let mut wrong_caller_kind = base_retry.clone();
    wrong_caller_kind.caller_kind = Some("trusted.agent".into());
    assert!(repo
        .insert_pending_or_resume(wrong_caller_kind)
        .await
        .is_err());

    let mut wrong_caller_tier = base_retry.clone();
    wrong_caller_tier.caller_tier = Some("admin".into());
    assert!(repo
        .insert_pending_or_resume(wrong_caller_tier)
        .await
        .is_err());

    let mut with_client_key = base_retry.clone();
    with_client_key.command_id = "cmd_legacy_strict".into();
    with_client_key.caller_client_key = Some("ck_spoof".into());
    assert!(repo
        .insert_pending_or_resume(with_client_key)
        .await
        .is_err());

    let mut with_agent_id = base_retry.clone();
    with_agent_id.caller_agent_id = Some("a_spoof".into());
    assert!(repo.insert_pending_or_resume(with_agent_id).await.is_err());

    // 2. Changed target / recipient.
    let mut changed_target = base_retry.clone();
    let mut req: serde_json::Value = serde_json::from_str(&changed_target.request_json).unwrap();
    req["target"] = serde_json::json!({ "kind": "agent", "agentId": "a-different-target" });
    changed_target.request_json = req.to_string();
    assert!(repo.insert_pending_or_resume(changed_target).await.is_err());

    let mut changed_sender_and_target = peer_delivery_failure_intent(
        "cmd_retry_conflict",
        namespace,
        &report,
        "a-different-sender",
        "m-remote",
        1,
        None,
    );
    assert!(repo
        .insert_pending_or_resume(changed_sender_and_target.clone())
        .await
        .is_err());

    // 3. Changed payload fields (remoteMessageId, localMessageId, failedRecipientAgentId, attempt, errorCode, reportId).
    let changed_remote = peer_delivery_failure_intent(
        "cmd_retry_conflict",
        namespace,
        &report,
        "a-original-sender",
        "m-remote-mutated",
        1,
        None,
    );
    assert!(repo.insert_pending_or_resume(changed_remote).await.is_err());

    let changed_attempt = peer_delivery_failure_intent(
        "cmd_retry_conflict",
        namespace,
        &report,
        "a-original-sender",
        "m-remote",
        2,
        None,
    );
    assert!(repo
        .insert_pending_or_resume(changed_attempt)
        .await
        .is_err());

    for (field, value) in [
        ("reportId", serde_json::json!("b".repeat(64))),
        ("localMessageId", serde_json::json!("m-other")),
        ("failedRecipientAgentId", serde_json::json!("a-other")),
        ("errorCode", serde_json::json!("other_error")),
    ] {
        let mut mutated = base_retry.clone();
        let mut req: serde_json::Value = serde_json::from_str(&mutated.request_json).unwrap();
        let mut body: serde_json::Value =
            serde_json::from_str(req["body"].as_str().unwrap()).unwrap();
        body[field] = value;
        req["body"] = serde_json::Value::String(body.to_string());
        mutated.request_json = req.to_string();
        assert!(
            repo.insert_pending_or_resume(mutated).await.is_err(),
            "mutated {field} must fail closed"
        );
    }

    // 4. Extra unexpected fields in requested.body or top-level request_json.
    let mut extra_body_field = base_retry.clone();
    let mut req: serde_json::Value = serde_json::from_str(&extra_body_field.request_json).unwrap();
    let mut body: serde_json::Value = serde_json::from_str(req["body"].as_str().unwrap()).unwrap();
    body["providerError"] = serde_json::json!("secret");
    req["body"] = serde_json::Value::String(body.to_string());
    extra_body_field.request_json = req.to_string();
    assert!(repo
        .insert_pending_or_resume(extra_body_field)
        .await
        .is_err());

    let mut extra_top_level = base_retry.clone();
    let mut req: serde_json::Value = serde_json::from_str(&extra_top_level.request_json).unwrap();
    req["extra"] = serde_json::json!(true);
    extra_top_level.request_json = req.to_string();
    assert!(repo
        .insert_pending_or_resume(extra_top_level)
        .await
        .is_err());

    // 5. Same command_id conflict with wrong kind or non-peer-delivery key.
    changed_sender_and_target.command_id = "cmd_legacy_strict".into();
    assert!(repo
        .insert_pending_or_resume(changed_sender_and_target)
        .await
        .is_err());

    let mut wrong_kind = base_retry.clone();
    wrong_kind.command_id = "cmd_legacy_strict".into();
    wrong_kind.kind = command_kinds::message_post::SEND.into();
    assert!(repo.insert_pending_or_resume(wrong_kind).await.is_err());

    // 6. Malformed legacy markers in existing.body MUST NOT match new 7-field replay.
    for (idx, bad_marker) in [
        serde_json::json!(false),
        serde_json::json!("true"),
        serde_json::json!(1),
        serde_json::json!(null),
    ]
    .into_iter()
    .enumerate()
    {
        let report_bad = format!("{:064x}", idx + 10);
        let bad_existing = peer_delivery_failure_intent(
            &format!("cmd_bad_marker_{idx}"),
            namespace,
            &report_bad,
            "a-original-sender",
            "m-remote",
            1,
            Some(bad_marker.clone()),
        );
        repo.insert_pending_or_resume(bad_existing).await.unwrap();
        let retry_bad = peer_delivery_failure_intent(
            &format!("cmd_bad_marker_retry_{idx}"),
            namespace,
            &report_bad,
            "a-original-sender",
            "m-remote",
            1,
            None,
        );
        assert!(
            repo.insert_pending_or_resume(retry_bad).await.is_err(),
            "malformed marker {bad_marker} must fail closed"
        );
    }

    // 7. Extra unexpected field in existing.body alongside uncertainReceipt: true MUST fail closed.
    let report_extra = "c".repeat(64);
    let mut existing_with_extra = peer_delivery_failure_intent(
        "cmd_existing_extra",
        namespace,
        &report_extra,
        "a-original-sender",
        "m-remote",
        1,
        Some(serde_json::json!(true)),
    );
    let mut req: serde_json::Value =
        serde_json::from_str(&existing_with_extra.request_json).unwrap();
    let mut body: serde_json::Value = serde_json::from_str(req["body"].as_str().unwrap()).unwrap();
    body["reason"] = serde_json::json!("extra");
    req["body"] = serde_json::Value::String(body.to_string());
    existing_with_extra.request_json = req.to_string();
    repo.insert_pending_or_resume(existing_with_extra)
        .await
        .unwrap();
    let retry_extra = peer_delivery_failure_intent(
        "cmd_existing_extra_retry",
        namespace,
        &report_extra,
        "a-original-sender",
        "m-remote",
        1,
        None,
    );
    assert!(repo.insert_pending_or_resume(retry_extra).await.is_err());

    // 8. Reverse direction (existing without uncertainReceipt, requested with uncertainReceipt: true) MUST fail closed.
    let report_rev = "d".repeat(64);
    let clean_existing = peer_delivery_failure_intent(
        "cmd_clean_existing",
        namespace,
        &report_rev,
        "a-original-sender",
        "m-remote",
        1,
        None,
    );
    repo.insert_pending_or_resume(clean_existing).await.unwrap();
    let reverse_retry = peer_delivery_failure_intent(
        "cmd_reverse_retry",
        namespace,
        &report_rev,
        "a-original-sender",
        "m-remote",
        1,
        Some(serde_json::json!(true)),
    );
    assert!(repo.insert_pending_or_resume(reverse_retry).await.is_err());

    // 9. Non-peer-delivery notification.send or non-peer.delivery.failure source with uncertainReceipt: true MUST fail closed.
    let mut generic_notify_existing = peer_delivery_failure_intent(
        "cmd_generic_notify",
        namespace,
        &"e".repeat(64),
        "a-original-sender",
        "m-remote",
        1,
        Some(serde_json::json!(true)),
    );
    generic_notify_existing.idempotency_key = Some("notify:arbitrary:1".into());
    let mut req: serde_json::Value =
        serde_json::from_str(&generic_notify_existing.request_json).unwrap();
    req["source"] = serde_json::json!("arbitrary-source");
    req["idempotencyKey"] = serde_json::json!("notify:arbitrary:1");
    generic_notify_existing.request_json = req.to_string();
    generic_notify_existing.caller_name = "arbitrary-source".into();
    repo.insert_pending_or_resume(generic_notify_existing)
        .await
        .unwrap();

    let mut generic_notify_retry = peer_delivery_failure_intent(
        "cmd_generic_notify_retry",
        namespace,
        &"e".repeat(64),
        "a-original-sender",
        "m-remote",
        1,
        None,
    );
    generic_notify_retry.idempotency_key = Some("notify:arbitrary:1".into());
    let mut req: serde_json::Value =
        serde_json::from_str(&generic_notify_retry.request_json).unwrap();
    req["source"] = serde_json::json!("arbitrary-source");
    req["idempotencyKey"] = serde_json::json!("notify:arbitrary:1");
    generic_notify_retry.request_json = req.to_string();
    generic_notify_retry.caller_name = "arbitrary-source".into();
    assert!(repo
        .insert_pending_or_resume(generic_notify_retry)
        .await
        .is_err());
}

#[tokio::test]
async fn failed_notification_retries_on_same_idempotency_key_and_success_is_replayed() {
    let store = migrated().await;
    let repo = CommandIntents::new(&store);

    let make_notify = |command_id: &str, created_at: i64| NewCommandIntent {
        command_id: command_id.to_string(),
        kind: command_kinds::notification::SEND.to_string(),
        project: "default".to_string(),
        caller_name: "notice-job".to_string(),
        caller_session_id: Some("s_notice".to_string()),
        caller_agent_id: None,
        caller_runtime_id: Some("s_notice".to_string()),
        caller_client_key: Some("ck_notice".to_string()),
        caller_principal_id: None,
        caller_kind: Some("notification".to_string()),
        caller_tier: Some("agent".to_string()),
        idempotency_key: Some("notice:job:1".to_string()),
        request_json: serde_json::json!({
            "target": { "kind": "agent", "agentId": "a_target" },
            "source": "notice-job",
            "body": "scheduled check",
            "idempotencyKey": "notice:job:1"
        })
        .to_string(),
        created_at,
    };

    // 1. First attempt fails definitively (e.g. "not found: agent id" while agents were absent).
    assert_eq!(
        repo.insert_pending_idempotent(make_notify("cmd_n1", 100))
            .await
            .unwrap(),
        "cmd_n1"
    );
    let claim1 = repo.claim_next(101, 5_000).await.unwrap().unwrap();
    assert_eq!(claim1.command_id, "cmd_n1");
    assert_eq!(claim1.attempts, 1);
    assert!(repo
        .mark_error_for_claim(
            "cmd_n1",
            claim1.claimed_at.unwrap(),
            r#"{"code":-32004,"message":"not found: agent id"}"#,
            102,
        )
        .await
        .unwrap());

    // 2. Retrying with the same idempotency key requeues the row and preserves attempts.
    assert_eq!(
        repo.insert_pending_idempotent(make_notify("cmd_n2", 200))
            .await
            .unwrap(),
        "cmd_n1"
    );
    let requeued = repo.get("cmd_n1").await.unwrap().unwrap();
    assert_eq!(requeued.status, "pending");
    assert!(requeued.error_json.is_none());
    assert!(requeued.completed_at.is_none());
    assert_eq!(requeued.attempts, 1);

    // 3. Second attempt succeeds and increments attempts to 2.
    let claim2 = repo.claim_next(201, 5_000).await.unwrap().unwrap();
    assert_eq!(claim2.command_id, "cmd_n1");
    assert_eq!(claim2.attempts, 2);
    assert!(repo
        .mark_done_for_claim(
            "cmd_n1",
            claim2.claimed_at.unwrap(),
            r#"{"delivered":true,"messageId":"m_ok"}"#,
            202,
        )
        .await
        .unwrap());

    // 4. Retrying after success returns the stored success without requeuing.
    assert_eq!(
        repo.insert_pending_idempotent(make_notify("cmd_n3", 300))
            .await
            .unwrap(),
        "cmd_n1"
    );
    let done = repo.get("cmd_n1").await.unwrap().unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(
        done.result_json.as_deref(),
        Some(r#"{"delivered":true,"messageId":"m_ok"}"#)
    );
    assert_eq!(done.attempts, 2);

    // 5. Same-key retry with mismatched body is still rejected without touching the row.
    let mut bad_retry = make_notify("cmd_n4", 400);
    bad_retry.request_json = serde_json::json!({
        "target": { "kind": "agent", "agentId": "a_target" },
        "source": "notice-job",
        "body": "different body",
        "idempotencyKey": "notice:job:1"
    })
    .to_string();
    assert!(repo.insert_pending_idempotent(bad_retry).await.is_err());

    // 6. Uncertain delivery errors must NOT auto-requeue on same-key retry.
    let mut uncertain = make_notify("cmd_nu", 500);
    uncertain.idempotency_key = Some("notice:job:uncertain".to_string());
    uncertain.request_json = serde_json::json!({
        "target": { "kind": "agent", "agentId": "a_target" },
        "source": "notice-job",
        "body": "uncertain notice",
        "idempotencyKey": "notice:job:uncertain"
    })
    .to_string();
    assert_eq!(
        repo.insert_pending_idempotent(uncertain.clone())
            .await
            .unwrap(),
        "cmd_nu"
    );
    let claim_u = repo.claim_next(501, 5_000).await.unwrap().unwrap();
    let uncertain_err = format!(
        r#"{{"code":{},"message":"delivery outcome uncertain"}}"#,
        nexus_contracts::codes::DELIVERY_UNCERTAIN
    );
    assert!(repo
        .mark_error_for_claim("cmd_nu", claim_u.claimed_at.unwrap(), &uncertain_err, 502)
        .await
        .unwrap());
    uncertain.command_id = "cmd_nu_retry".to_string();
    uncertain.created_at = 600;
    assert_eq!(
        repo.insert_pending_idempotent(uncertain).await.unwrap(),
        "cmd_nu"
    );
    assert_eq!(repo.get("cmd_nu").await.unwrap().unwrap().status, "error");
}
