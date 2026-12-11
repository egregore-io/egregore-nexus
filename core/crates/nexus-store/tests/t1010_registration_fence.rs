//! Existing command-intent replay/retention policy at the plugin.register effect boundary.
//! Disposable repository fixtures are not operator authorization or registration success.
use nexus_contracts::codes;
use nexus_store::repos::{CommandIntentRow, CommandIntents, NewCommandIntent};
use nexus_store::Store;

async fn store() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}
fn pending(id: &str, kind: &str) -> NewCommandIntent {
    NewCommandIntent {
        command_id: id.into(),
        kind: kind.into(),
        project: "default".into(),
        caller_name: "fixture".into(),
        caller_session_id: Some("s_fixture".into()),
        caller_agent_id: None,
        caller_runtime_id: Some("s_fixture".into()),
        caller_client_key: None,
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: Some(format!("key-{id}")),
        request_json: "{}".into(),
        created_at: 1,
    }
}
async fn claimed(repo: &CommandIntents<'_>, id: &str, kind: &str) -> CommandIntentRow {
    repo.insert_pending(pending(id, kind)).await.unwrap();
    repo.claim_next(100, 10).await.unwrap().unwrap()
}
async fn simulate_published_effect(
    store: &Store,
    repo: &CommandIntents<'_>,
    claim: &CommandIntentRow,
) {
    // NEEDS REWORK: replace the RED baseline's weak timestamp arm with the same effect fence's
    // new full-claim registration entry. Replay/retention assertions are unchanged.
    let tx = store
        .begin_identity_write_txn("registration_fixture_arm")
        .await
        .unwrap();
    assert!(repo
        .arm_registration_in_txn(&tx, claim, 101)
        .await
        .unwrap()
        .is_some());
    tx.commit().await.unwrap();
}
#[tokio::test]
async fn an_expired_armed_registration_cannot_be_reclaimed_or_released_for_replay() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    let claim = claimed(&repo, "published", "plugin.register").await;
    simulate_published_effect(&store, &repo, &claim).await;
    assert!(
        !repo
            .release_claim_for_shutdown_retry("published", 100)
            .await
            .unwrap(),
        "a possible key publication is not retryable"
    );
    assert!(repo.claim_next(111, 10).await.unwrap().is_none());
    assert!(repo
        .claim_next_kind(111, 10, "plugin.register")
        .await
        .unwrap()
        .is_none());
}
#[tokio::test]
async fn shutdown_keeps_an_armed_registration_unknown_and_retains_its_idempotency_receipt() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    let claim = claimed(&repo, "uncertain", "plugin.register").await;
    simulate_published_effect(&store, &repo, &claim).await;
    assert_eq!(repo.reap_claimed_for_shutdown(111).await.unwrap(), 1);
    let before = repo.get("uncertain").await.unwrap().unwrap();
    let error: serde_json::Value =
        serde_json::from_str(before.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        error["code"],
        codes::DELIVERY_UNCERTAIN,
        "shutdown cannot prove absence of a published key"
    );
    assert_eq!(repo.reap_terminal_older_than(1000).await.unwrap(), 0);
    let mut retry = pending("new-id", "plugin.register");
    retry.idempotency_key = Some("key-uncertain".into());
    assert_eq!(
        repo.insert_pending_or_resume(retry).await.unwrap(),
        "uncertain"
    );
    assert_eq!(repo.get("uncertain").await.unwrap().unwrap(), before);
}
#[tokio::test]
async fn registration_effects_cannot_be_armed_with_only_a_timestamp() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    let _claim = claimed(&repo, "weak-arm", "plugin.register").await;
    assert!(
        !repo
            .mark_started_for_claim("weak-arm", 100, 101)
            .await
            .unwrap(),
        "registration needs the complete current lease/attempt, not just claimed_at"
    );
}
#[tokio::test]
async fn an_unstarted_registration_is_reclaimable_and_an_old_claim_cannot_arm_its_replacement() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    let first = claimed(&repo, "unstarted", "plugin.register").await;
    assert!(!repo
        .mark_started_for_claim("unstarted", 99, 101)
        .await
        .unwrap());
    let next = repo.claim_next(111, 10).await.unwrap().unwrap();
    assert_eq!(next.command_id, first.command_id);
    assert_eq!(next.attempts, first.attempts + 1);
    assert!(!repo
        .mark_started_for_claim("unstarted", first.claimed_at.unwrap(), 112)
        .await
        .unwrap());
    assert_eq!(
        repo.get("unstarted").await.unwrap().unwrap().started_at,
        None
    );
}
#[tokio::test]
async fn prompt_and_steer_keep_their_existing_full_claim_native_fences() {
    for kind in ["harness.prompt", "harness.steer"] {
        let store = store().await;
        let repo = CommandIntents::new(&store);
        let claim = claimed(&repo, "native", kind).await;
        assert!(!repo
            .mark_started_for_claim("native", 100, 101)
            .await
            .unwrap());
        let mut wrong = claim.clone();
        wrong.lease_until = Some(111);
        assert!(!repo
            .mark_prompt_started_for_claim(&wrong, 101)
            .await
            .unwrap());
        assert!(repo
            .mark_prompt_started_for_claim(&claim, 101)
            .await
            .unwrap());
        assert!(!repo
            .release_claim_for_shutdown_retry("native", 100)
            .await
            .unwrap());
        assert!(repo.claim_next(111, 10).await.unwrap().is_none());
        assert_eq!(repo.expire_started_prompt_claims(111).await.unwrap(), 1);
        assert_eq!(repo.reap_terminal_older_than(1000).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn registration_arm_rejects_wrong_full_claim_and_expired_replaced_attempts() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    let claim = claimed(&repo, "full-claim", "plugin.register").await;
    for field in ["lease", "attempt", "request", "caller"] {
        let mut wrong = claim.clone();
        match field {
            "lease" => wrong.lease_until = Some(111),
            "attempt" => wrong.attempts += 1,
            "request" => wrong.request_json = "{\"changed\":true}".into(),
            _ => wrong.caller_name = "namesake".into(),
        }
        let tx = store
            .begin_identity_write_txn("wrong_registration_arm")
            .await
            .unwrap();
        assert!(
            repo.arm_registration_in_txn(&tx, &wrong, 101)
                .await
                .unwrap()
                .is_none(),
            "{field}"
        );
        tx.commit().await.unwrap();
    }
    let next = repo.claim_next(111, 10).await.unwrap().unwrap();
    let tx = store
        .begin_identity_write_txn("replaced_registration_arm")
        .await
        .unwrap();
    assert!(repo
        .arm_registration_in_txn(&tx, &claim, 112)
        .await
        .unwrap()
        .is_none());
    let armed = repo
        .arm_registration_in_txn(&tx, &next, 112)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    let tx = store
        .begin_identity_write_txn("exact_registration_recheck")
        .await
        .unwrap();
    assert!(!repo
        .registration_claim_is_current_in_txn(&tx, &next, 113)
        .await
        .unwrap());
    assert!(repo
        .registration_claim_is_current_in_txn(&tx, &armed, 113)
        .await
        .unwrap());
    assert!(!repo
        .registration_claim_is_current_in_txn(&tx, &armed, 121)
        .await
        .unwrap());
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn historical_closed_registry_defaults_to_zero_and_concurrent_first_writers_use_one_cas() {
    use nexus_store::repos::proxy_state::{ProxyGrantRecord, ProxyState};
    let store = std::sync::Arc::new(store().await);
    store.identity_conn().execute("INSERT INTO daemon_state(key,value,updated_at) VALUES('proxy_grants_state','{\"grants\":[]}',1)",()).await.unwrap();
    let mut tasks = Vec::new();
    for id in [
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    ] {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            // Repository fixture authority only: these paths/files do not claim installed ready.
            let grant:ProxyGrantRecord=serde_json::from_value(serde_json::json!({
                "grantId":id,"pluginId":"egregore.proxy","manifestDigest":"a".repeat(64),"interfaceVersion":"v1",
                "controlEndpoint":"http://127.0.0.1:10001","modelListener":"http://127.0.0.1:10002",
                "capabilities":["model.proxy","health"],"protocols":["anthropic.messages"],"controlSecretPath":"/fixture/control.key",
                "installation":{"packageRoot":"/fixture/package","manifestPath":"/fixture/manifest.json","packageVersion":"0.0.0-test",
                    "files":[{"path":"package.json","sha256":"a".repeat(64)}]},
                "status":{"state":"active"},"createdAtMs":1,"updatedAtMs":1
            })).unwrap();
            let tx=store.begin_identity_write_txn("concurrent_proxy_cas").await.unwrap();
            let result=ProxyState::new(&store).register_in_txn(&tx,0,grant).await;
            match &result { Ok(_) => tx.commit().await.unwrap(), Err(error) => tx.rollback(error).await.unwrap() }
            result
        }));
    }
    let results = vec![
        tasks.remove(0).await.unwrap(),
        tasks.remove(0).await.unwrap(),
    ];
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(
                result,
                Err(nexus_common::NexusError::PreconditionFailed { .. })
            ))
            .count(),
        1
    );
    assert_eq!(
        ProxyState::new(&store).list_grants().await.unwrap().len(),
        1
    );
    store.identity_conn().execute("UPDATE daemon_state SET value='{\"grants\":[],\"bogus\":true}' WHERE key='proxy_grants_state'",()).await.unwrap();
    assert!(
        ProxyState::new(&store).list_grants().await.is_err(),
        "legacy revision default never opens the registry schema"
    );
}
