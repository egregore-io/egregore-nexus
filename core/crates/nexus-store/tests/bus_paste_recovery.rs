use nexus_store::repos::bus_paste_recovery::{
    BusPasteRecoveries, PasteRetryClaim, PasteRetryOutcome, MAX_RECOVERY_MESSAGES,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime};
use nexus_store::{DaemonStore, Store};
use std::path::PathBuf;
struct Root(PathBuf);
impl Root {
    fn new() -> Self {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("nx-paste-{}-{n}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn db(&self) -> String {
        self.0.join("identity.db").to_str().unwrap().into()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn seed(store: &Store) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: "a_fixture".into(),
            project: "fixture".into(),
            name: Some("fixture-agent".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: "s_fixture".into(),
            agent_id: "a_fixture".into(),
            harness: "other".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}
fn claim(owner: &str, ids: &[&str], at: i64) -> PasteRetryClaim {
    PasteRetryClaim {
        runtime_id: "s_fixture".into(),
        message_ids: ids.iter().map(|id| id.to_string()).collect(),
        owner: owner.into(),
        human_sequence: 7,
        cols: 120,
        rows: 38,
        at_ms: at,
    }
}
#[tokio::test]
async fn duplicate_member_refuses_entire_batch_and_claim_survives_reopen() {
    let root = Root::new();
    let original = claim("pty_owner_a", &["m_one", "m_two"], 100);
    {
        let daemon = DaemonStore::open(&root.db()).await.unwrap();
        let store = daemon.compatibility_store();
        seed(&store).await;
        let repo = BusPasteRecoveries::new(&store);
        let record = repo.claim(original.clone()).await.unwrap();
        assert_eq!(record.agent_id, "a_fixture");
        assert_eq!(record.agent_name.as_deref(), Some("fixture-agent"));
        assert!(repo
            .claim(claim("pty_owner_b", &["m_two", "m_three"], 101))
            .await
            .is_err());
        // A rejected mixed batch must not consume any previously-unclaimed message.
        repo.claim(claim("pty_owner_c", &["m_three"], 102))
            .await
            .unwrap();
        repo.outcome(&original, PasteRetryOutcome::Aborted, 103)
            .await
            .unwrap();
    }
    let daemon = DaemonStore::open(&root.db()).await.unwrap();
    let store = daemon.compatibility_store();
    let repo = BusPasteRecoveries::new(&store);
    assert_eq!(
        repo.get(&original.id()).await.unwrap().unwrap().outcome,
        PasteRetryOutcome::Aborted
    );
    assert!(
        repo.claim(claim("new_pty_owner", &["m_one"], 200))
            .await
            .is_err(),
        "new runtime incarnation must not inherit another automatic Enter for this message"
    );
}
#[tokio::test]
async fn sent_attempt_cannot_be_relabelled_unsent_and_notice_is_bound_to_exact_claim() {
    let root = Root::new();
    let daemon = DaemonStore::open(&root.db()).await.unwrap();
    let store = daemon.compatibility_store();
    seed(&store).await;
    let repo = BusPasteRecoveries::new(&store);
    let original = claim("pty_owner", &["m_one"], 100);
    repo.claim(original.clone()).await.unwrap();
    repo.outcome(&original, PasteRetryOutcome::EnterSent, 101)
        .await
        .unwrap();
    assert!(repo
        .outcome(&original, PasteRetryOutcome::Aborted, 102)
        .await
        .is_err());
    repo.outcome(&original, PasteRetryOutcome::Uncertain, 103)
        .await
        .unwrap();
    let mut forged = original.clone();
    forged.message_ids = vec!["m_other".into()];
    assert!(repo
        .outcome(&forged, PasteRetryOutcome::Accepted, 104)
        .await
        .is_err());
    assert!(repo.notice_accepted(&forged, 104).await.is_err());
    assert_eq!(repo.notices(104).await.unwrap().len(), 1);
    repo.notice_accepted(&original, 105).await.unwrap();
    assert!(repo.notices(106).await.unwrap().is_empty());
}
#[tokio::test]
async fn abandoned_claim_is_reportable_but_never_recoverable_again() {
    let root = Root::new();
    let daemon = DaemonStore::open(&root.db()).await.unwrap();
    let store = daemon.compatibility_store();
    seed(&store).await;
    let repo = BusPasteRecoveries::new(&store);
    let original = claim("pty_owner", &["m_one"], 100);
    repo.claim(original.clone()).await.unwrap();
    assert!(repo.notices(101).await.unwrap().is_empty());
    assert_eq!(repo.notices(16_000).await.unwrap().len(), 1);
    assert!(repo
        .claim(claim("replacement_owner", &["m_one"], 20_000))
        .await
        .is_err());
    assert_eq!(
        repo.get(&original.id()).await.unwrap().unwrap().outcome,
        PasteRetryOutcome::Claimed
    );
}
#[tokio::test]
async fn concurrent_attempts_have_one_winner_and_journal_full_refuses_new_keys() {
    let root = Root::new();
    let daemon = DaemonStore::open(&root.db()).await.unwrap();
    let store = daemon.compatibility_store();
    seed(&store).await;
    let repo = BusPasteRecoveries::new(&store);
    let (a, b) = tokio::join!(
        repo.claim(claim("owner_a", &["m_one"], 100)),
        repo.claim(claim("owner_b", &["m_one"], 100))
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let sql=format!("WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<{}) INSERT INTO daemon_state(key,value,updated_at) SELECT 'bus_paste_message:m_seed_'||n,'fixture',100 FROM seq",MAX_RECOVERY_MESSAGES);
    store.identity_conn().execute_batch(&sql).await.unwrap();
    assert!(repo.claim(claim("owner_c", &["m_new"], 200)).await.is_err());
    assert!(repo.get("owner_c:200").await.unwrap().is_none());
}
