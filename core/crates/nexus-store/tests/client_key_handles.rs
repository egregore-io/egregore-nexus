//! T-1234 session handles: client keys are stored as `sha256:<hex>`, never as plaintext, and a
//! row written before the hashing migration still resolves and is hashed in place.

use libsql::params;
use nexus_contracts::ids::SessionId;
use nexus_store::daemon_store::DaemonStore;
use nexus_store::repos::{
    CommandIntents, IdentitySessions, NewCommandIntent, NewIdentitySession, NewSession, Sessions,
};
use nexus_store::Store;

const PLAIN: &str = "nexus_ck_plaintext_handle_0001";

async fn migrated() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

fn new_session(session_id: &str, name: &str, key: &str) -> NewSession {
    NewSession {
        session_id: SessionId(session_id.to_string()),
        name: Some(name.to_string()),
        agent: Some("claude".to_string()),
        kind: "agent".to_string(),
        role: None,
        tier: "agent".to_string(),
        harness_session_id: None,
        client_key: Some(key.to_string()),
        cwd: None,
        project: "default".to_string(),
        transport: Some("pty".to_string()),
    }
}

async fn column_values(store: &Store, sql: &str) -> Vec<String> {
    let mut rows = store.conn.query(sql, ()).await.unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push(row.get::<String>(0).unwrap());
    }
    out
}

#[tokio::test]
async fn registering_a_session_never_stores_the_plaintext_key() {
    let store = migrated().await;
    Sessions::new(&store)
        .create(new_session("s_one", "one", PLAIN))
        .await
        .unwrap();
    let stored = column_values(&store, "SELECT client_key FROM sessions").await;
    assert_eq!(stored.len(), 1);
    assert_ne!(stored[0], PLAIN, "plaintext handle reached the database");
    assert!(
        stored[0].starts_with("sha256:"),
        "stored form: {}",
        stored[0]
    );
}

fn unique_path(label: &str) -> std::path::PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nexus-client-key-{label}-{}-{nonce}.db",
        std::process::id()
    ))
}

async fn identity_values(store: &Store, sql: &str) -> Vec<String> {
    let mut rows = store.identity_conn().query(sql, ()).await.unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push(row.get::<String>(0).unwrap());
    }
    out
}

fn command(key: &str) -> NewCommandIntent {
    NewCommandIntent {
        command_id: "c1".into(),
        kind: nexus_store::command_kinds::message_post::SEND.into(),
        project: "default".into(),
        caller_name: "one".into(),
        caller_session_id: Some("s_one".into()),
        caller_agent_id: Some("a_one".into()),
        caller_runtime_id: Some("s_one".into()),
        caller_client_key: Some(key.into()),
        caller_principal_id: None,
        caller_kind: Some("agent".into()),
        caller_tier: Some("agent".into()),
        idempotency_key: None,
        request_json: "{}".into(),
        created_at: 1,
    }
}

fn identity_session(key: &str) -> NewIdentitySession {
    NewIdentitySession {
        runtime_id: "s_one".into(),
        agent_id: "a_one".into(),
        project: "default".into(),
        harness: "claude".into(),
        mode: "headed".into(),
        backend: Some("pty".into()),
        cwd: None,
        native_resume_key: None,
        client_key: Some(key.into()),
    }
}

#[tokio::test]
async fn identity_sessions_and_command_intents_store_only_the_hash() {
    let path = unique_path("identity-hash");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .unwrap();
    let store = daemon.compatibility_store();
    IdentitySessions::new(&store)
        .upsert(identity_session(PLAIN))
        .await
        .unwrap();
    let stored = identity_values(&store, "SELECT client_key FROM identity_sessions").await;
    assert_ne!(
        stored[0], PLAIN,
        "plaintext handle reached identity_sessions"
    );
    assert!(stored[0].starts_with("sha256:"), "{}", stored[0]);

    CommandIntents::new(&store)
        .insert_pending(command(PLAIN))
        .await
        .unwrap();
    let stored = identity_values(&store, "SELECT caller_client_key FROM command_intents").await;
    assert_ne!(stored[0], PLAIN, "plaintext handle reached command_intents");
    assert!(stored[0].starts_with("sha256:"), "{}", stored[0]);
}

#[tokio::test]
async fn identity_authority_rows_from_before_the_migration_are_hashed_in_place() {
    let path = unique_path("identity-migrate");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .unwrap();
    let identity = daemon.identity();
    identity
        .conn
        .execute(
            "INSERT INTO identity_sessions (runtime_id, agent_id, project, harness, mode, \
             client_key, updated_at) VALUES ('s_old', 'a_old', 'default', 'claude', 'headed', ?1, 1)",
            params![PLAIN],
        )
        .await
        .unwrap();
    identity.migrate().await.unwrap();
    let stored = column_values(identity, "SELECT client_key FROM identity_sessions").await;
    assert!(stored[0].starts_with("sha256:"), "left as {}", stored[0]);
}

#[tokio::test]
async fn lookup_by_the_presented_key_works_and_a_leaked_hash_does_not() {
    let store = migrated().await;
    Sessions::new(&store)
        .create(new_session("s_one", "one", PLAIN))
        .await
        .unwrap();
    let sessions = Sessions::new(&store);
    let found = sessions
        .find_by_client_key_any_project(PLAIN)
        .await
        .unwrap()
        .expect("presented plaintext resolves");
    assert_eq!(found.session_id.0, "s_one");
    assert!(sessions
        .find_by_client_key("default", PLAIN)
        .await
        .unwrap()
        .is_some());
    assert!(sessions
        .find_by_client_key_any_project("nexus_ck_wrong")
        .await
        .unwrap()
        .is_none());
    // Reading the database must not yield a usable credential.
    let stored = found.client_key.expect("row carries its stored handle");
    assert_ne!(stored, PLAIN);
    assert!(sessions
        .find_by_client_key_any_project(&stored)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_plaintext_row_from_before_the_migration_resolves_and_is_hashed_by_it() {
    let store = migrated().await;
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, kind, tier, project, presence, paused, \
             client_key, created_at) VALUES ('s_old', 'old', 'agent', 'agent', 'default', \
             'online', 0, ?1, 1)",
            params![PLAIN],
        )
        .await
        .unwrap();
    assert!(Sessions::new(&store)
        .find_by_client_key_any_project(PLAIN)
        .await
        .unwrap()
        .is_some());

    store.migrate().await.unwrap();

    let stored = column_values(&store, "SELECT client_key FROM sessions").await;
    assert_ne!(stored[0], PLAIN, "migration left the plaintext in place");
    assert!(stored[0].starts_with("sha256:"));
    assert!(Sessions::new(&store)
        .find_by_client_key_any_project(PLAIN)
        .await
        .unwrap()
        .is_some());

    // Idempotent: a second pass leaves hashed values alone.
    store.migrate().await.unwrap();
    assert_eq!(
        column_values(&store, "SELECT client_key FROM sessions").await,
        stored
    );
}
