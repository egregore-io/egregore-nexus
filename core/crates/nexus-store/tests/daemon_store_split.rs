use std::collections::HashSet;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use nexus_contracts::enums::{Kind, Scope};
use nexus_contracts::ids::{MessageId, ProjectId, SessionId, ThreadId};
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::AgentId;
use nexus_store::daemon_store::{
    DaemonStore, GATEWAY_ONLY_PRODUCT_TABLES, PERSISTENT_CONTINUITY_TABLES,
    VOLATILE_TRANSPORT_TABLES,
};
use nexus_store::repos::{
    AgentGroups, AgentRuntimes, Agents, CommandIntents, DeliveryObligations, IdentitySessions,
    Inbox, LiveSessions, Messages, Metadata, MetadataEntity, NewAgent, NewAgentRuntime,
    NewCommandIntent, NewDeliveryObligation, NewIdentitySession, NewLiveSession, NewSession,
    Sessions, Threads, Topics,
};

fn unique_store_path(label: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nexus-daemon-store-{label}-{}-{nonce}.db",
        std::process::id()
    ))
}

async fn table_exists(store: &nexus_store::Store, table: &str) -> bool {
    let mut rows = store
        .conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?1",
            libsql::params![table],
        )
        .await
        .expect("schema query");
    rows.next().await.expect("schema row").is_some()
}

#[tokio::test]
async fn fresh_identity_baseline_carries_the_runtime_client_key() {
    let path = unique_store_path("runtime-client-key");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let mut columns = daemon
        .identity()
        .conn
        .query("PRAGMA table_info(identity_sessions)", ())
        .await
        .expect("identity schema query");
    let mut names = Vec::new();
    while let Some(row) = columns.next().await.expect("identity schema row") {
        names.push(row.get::<String>(1).expect("column name"));
    }
    assert!(
        names.iter().any(|name| name == "client_key"),
        "runtime authentication must survive the same restart as its resurrection descriptor"
    );

    drop(daemon);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn legacy_identity_marker_ladder_reopens_and_is_canonicalized() {
    let path = unique_store_path("legacy-identity-marker");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("create split daemon store");
        daemon
            .identity()
            .conn
            .execute_batch(
                "ALTER TABLE command_intents DROP COLUMN caller_principal_id;
                 DROP TABLE native_thread_bindings;
                 CREATE TABLE native_thread_bindings (
                   harness TEXT NOT NULL,
                   native_thread_id TEXT NOT NULL,
                   agent_id TEXT NOT NULL,
                   project TEXT NOT NULL,
                   first_runtime_id TEXT,
                   last_runtime_id TEXT,
                   created_at INTEGER NOT NULL,
                   updated_at INTEGER NOT NULL,
                   released_at INTEGER,
                   PRIMARY KEY (harness, native_thread_id)
                 );
                 CREATE INDEX idx_native_thread_bindings_agent
                   ON native_thread_bindings(agent_id, updated_at DESC);
                 CREATE INDEX idx_native_thread_bindings_runtime
                   ON native_thread_bindings(last_runtime_id)
                   WHERE last_runtime_id IS NOT NULL;
                 DELETE FROM schema_migrations;
                 INSERT INTO schema_migrations(version, name, applied_at)
                   VALUES (1, 'v0.1.0_identity', 1),
                          (3, 'v0.1.0_identity', 3);",
            )
            .await
            .expect("seed identity marker ladder from the pre-release upgrader");
    }

    let reopened = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen legacy identity marker ladder");
    let mut rows = reopened
        .identity()
        .conn
        .query(
            "SELECT version, name FROM schema_migrations ORDER BY version",
            (),
        )
        .await
        .expect("query canonical identity marker");
    let mut markers = Vec::new();
    while let Some(row) = rows.next().await.expect("identity marker row") {
        markers.push((
            row.get::<i64>(0).expect("identity marker version"),
            row.get::<String>(1).expect("identity marker name"),
        ));
    }
    assert_eq!(markers, vec![(1, "v0.1.6_identity_model_report".into())]);

    drop(rows);
    drop(reopened);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[test]
fn every_daemon_table_has_exactly_one_authoritative_class() {
    let persistent = PERSISTENT_CONTINUITY_TABLES
        .iter()
        .copied()
        .collect::<HashSet<_>>();
    let volatile = VOLATILE_TRANSPORT_TABLES
        .iter()
        .copied()
        .collect::<HashSet<_>>();
    let gateway = GATEWAY_ONLY_PRODUCT_TABLES
        .iter()
        .copied()
        .collect::<HashSet<_>>();

    assert!(persistent.is_disjoint(&volatile));
    assert!(persistent.is_disjoint(&gateway));
    assert!(volatile.is_disjoint(&gateway));

    for required in [
        "agents",
        "agent_runtimes",
        "identity_sessions",
        "delivery_obligations",
        "sessions",
        "messages",
        "in_flight",
        "developer_events",
        "notifications",
        "agent_session_messages",
        "messages_fts",
    ] {
        let count = persistent.contains(required) as u8
            + volatile.contains(required) as u8
            + gateway.contains(required) as u8;
        assert_eq!(count, 1, "{required} must have one authoritative owner");
    }
}

#[tokio::test]
async fn restart_preserves_identity_and_unsettled_delivery_but_drops_live_transport() {
    let path = unique_store_path("restart");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split daemon store");
        IdentitySessions::new(daemon.identity())
            .upsert(NewIdentitySession {
                runtime_id: "s_headed".into(),
                agent_id: "a_alpha".into(),
                project: "default".into(),
                harness: "codex".into(),
                mode: "headed".into(),
                backend: Some("tmux".into()),
                cwd: Some("/work/repo".into()),
                native_resume_key: Some("thread_native_1".into()),
                client_key: Some("stable-runtime-key".into()),
            })
            .await
            .expect("persist identity session");
        DeliveryObligations::new(daemon.identity())
            .insert(NewDeliveryObligation {
                message_id: "m_pending".into(),
                recipient_agent_id: "a_alpha".into(),
                recipient_runtime_id: Some("s_headed".into()),
                payload_json: r#"{"body":"resume me"}"#.into(),
                dedupe_key: "delivery:m_pending:a_alpha".into(),
                attempt: 1,
                state: "pending".into(),
                created_at: 10,
            })
            .await
            .expect("persist delivery obligation");
        LiveSessions::new(daemon.transport())
            .upsert(NewLiveSession {
                runtime_id: "s_headed".into(),
                presence: "online".into(),
                connection_id: Some("conn_1".into()),
                boot_epoch: "boot_one".into(),
                updated_at: 11,
            })
            .await
            .expect("record live session");
    }

    let reopened = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split daemon store");
    let identity = IdentitySessions::new(reopened.identity())
        .find("s_headed")
        .await
        .expect("identity lookup")
        .expect("identity survives");
    assert_eq!(identity.agent_id, "a_alpha");
    assert_eq!(identity.mode, "headed");
    assert_eq!(identity.backend.as_deref(), Some("tmux"));
    assert_eq!(
        identity.native_resume_key.as_deref(),
        Some("thread_native_1")
    );
    assert_eq!(
        identity.client_key,
        Some(nexus_store::client_key::hash("stable-runtime-key"))
    );
    assert_eq!(
        DeliveryObligations::new(reopened.identity())
            .pending()
            .await
            .expect("pending obligations")
            .len(),
        1
    );
    assert!(LiveSessions::new(reopened.transport())
        .find("s_headed")
        .await
        .expect("live lookup")
        .is_none());

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn runtime_client_key_revocation_clears_volatile_and_persistent_identity() {
    let path = unique_store_path("runtime-key-revocation");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = daemon.compatibility_store();
    let session = SessionId("s_revoked".into());
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_revoked".into(),
            project: "default".into(),
            harness: "opencode".into(),
            mode: "headed".into(),
            backend: Some("pty".into()),
            cwd: Some("/work/revoked".into()),
            native_resume_key: None,
            client_key: Some("revoke-me".into()),
        })
        .await
        .expect("identity capsule");
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("revoked".into()),
            agent: Some("opencode".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("revoke-me".into()),
            cwd: Some("/work/revoked".into()),
            project: "default".into(),
            transport: Some("opencode-plugin".into()),
        })
        .await
        .expect("volatile runtime");

    Sessions::new(&store)
        .clear_client_key(&session)
        .await
        .expect("revoke runtime key");
    assert!(Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .expect("runtime lookup")
        .expect("runtime row")
        .client_key
        .is_none());
    assert!(
        IdentitySessions::new(&store)
            .find(&session.0)
            .await
            .expect("identity lookup")
            .expect("identity capsule")
            .client_key
            .is_none(),
        "revoked credentials must not return on the next daemon boot"
    );

    drop(store);
    drop(daemon);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn product_history_tables_exist_in_neither_daemon_store() {
    let path = unique_store_path("authority");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");

    for table in GATEWAY_ONLY_PRODUCT_TABLES {
        assert!(
            !table_exists(daemon.identity(), table).await,
            "{table} leaked into persistent daemon identity"
        );
        assert!(
            !table_exists(daemon.transport(), table).await,
            "{table} leaked into volatile daemon transport"
        );
    }
    assert!(table_exists(daemon.identity(), "identity_sessions").await);
    assert!(table_exists(daemon.identity(), "delivery_obligations").await);
    assert!(table_exists(daemon.transport(), "live_sessions").await);
    assert!(table_exists(daemon.transport(), "agent_session_turns").await);
    assert!(table_exists(daemon.transport(), "agent_session_messages").await);
    assert!(table_exists(daemon.transport(), "agent_session_stream_cursors").await);
    assert!(!table_exists(daemon.identity(), "agent_session_turns").await);
    assert!(!table_exists(daemon.identity(), "agent_session_messages").await);
    assert!(!table_exists(daemon.identity(), "agent_session_stream_cursors").await);

    drop(daemon);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn split_open_rejects_pre_release_store_without_pruning_rows() {
    let path = unique_store_path("pre-release-rejected");
    let pre_release = nexus_store::Store::open(path.to_string_lossy().as_ref())
        .await
        .expect("pre-release store");
    pre_release
        .conn
        .execute_batch(
            "CREATE TABLE schema_migrations (
               version INTEGER PRIMARY KEY,
               applied_at INTEGER
             );
             INSERT INTO schema_migrations VALUES (1, 1);
             INSERT INTO schema_migrations VALUES (17, 17);
             CREATE TABLE notifications (
               notif_id TEXT PRIMARY KEY,
               payload TEXT NOT NULL
             );
             INSERT INTO notifications VALUES ('n_pre_release', 'preserve-me');",
        )
        .await
        .expect("pre-release fixture");
    drop(pre_release);

    let error = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .err()
        .expect("pre-release store must fail closed")
        .to_string();
    assert!(error.contains("pre-release"), "unexpected error: {error}");

    let untouched = nexus_store::Store::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen untouched store");
    let mut rows = untouched
        .conn
        .query(
            "SELECT payload FROM notifications WHERE notif_id = 'n_pre_release'",
            (),
        )
        .await
        .expect("preserved row query");
    assert_eq!(
        rows.next()
            .await
            .expect("pre-release row")
            .expect("preserved notification")
            .get::<String>(0)
            .expect("payload"),
        "preserve-me"
    );
    drop(rows);
    drop(untouched);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn compatibility_handle_routes_identity_and_transport_repositories_to_separate_authorities() {
    let path = unique_store_path("compatibility");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split daemon store");
        let store = daemon.compatibility_store();
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_split".into(),
                project: "default".into(),
                name: Some("split-agent".into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .expect("identity repository uses persistent authority");
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId("s_split".into()),
                name: Some("split-agent".into()),
                agent: Some("codex".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("split-client".into()),
                cwd: None,
                project: "default".into(),
                transport: Some("acp".into()),
            })
            .await
            .expect("session repository uses volatile transport authority");
        assert!(Agents::new(&store)
            .find_by_id("a_split")
            .await
            .expect("agent lookup")
            .is_some());
        assert!(Sessions::new(&store)
            .find_by_name("default", "split-agent")
            .await
            .expect("session lookup")
            .is_some());
    }

    let reopened = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split daemon store");
    let store = reopened.compatibility_store();
    assert!(Agents::new(&store)
        .find_by_id("a_split")
        .await
        .expect("agent survives")
        .is_some());
    assert!(Sessions::new(&store)
        .find_by_name("default", "split-agent")
        .await
        .expect("session resets")
        .is_none());

    drop(store);
    drop(reopened);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn command_claim_resolves_volatile_runtime_without_cross_database_sql() {
    let path = unique_store_path("command-claim");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = daemon.compatibility_store();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_target".into(),
            project: "default".into(),
            name: Some("target".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .expect("identity");
    let session_id = SessionId("s_target".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("target".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("target-client".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .expect("volatile runtime");
    Sessions::new(&store)
        .set_agent_id(&session_id, "a_target")
        .await
        .expect("runtime identity binding");

    let commands = CommandIntents::new(&store);
    commands
        .insert_pending(NewCommandIntent {
            command_id: "cmd_prompt".into(),
            kind: nexus_store::command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("split-claim".into()),
            request_json: r#"{"agentId":"a_target","name":"target","text":"hello"}"#.into(),
            created_at: 10,
        })
        .await
        .expect("persistent command");
    let claimed = commands
        .claim_next_ready_harness_prompt(20, 1_000, &[])
        .await
        .expect("claim across explicit authorities")
        .expect("ready prompt");
    assert_eq!(claimed.command_id, "cmd_prompt");
    assert_eq!(claimed.status, "claimed");

    drop(store);
    drop(daemon);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn routing_repositories_resolve_identity_without_cross_database_sql() {
    let path = unique_store_path("routing-repositories");
    let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = daemon.compatibility_store();

    for (agent_id, name, runtime_id) in [
        ("a_sender", "sender", "s_sender"),
        ("a_target", "target", "s_target"),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: agent_id.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .expect("create identity");
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: runtime_id.into(),
                agent_id: agent_id.into(),
                harness: "codex".into(),
                cwd: Some("/work".into()),
                transport: Some("acp".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .expect("create runtime");
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(runtime_id.into()),
                name: Some(name.into()),
                agent: Some("codex".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some(format!("{name}-client")),
                cwd: Some("/work".into()),
                project: "default".into(),
                transport: Some("acp".into()),
            })
            .await
            .expect("create live session");
        Sessions::new(&store)
            .set_agent_id(&SessionId(runtime_id.into()), agent_id)
            .await
            .expect("bind live session to its stable agent identity");
    }

    let message = Message {
        id: MessageId("m_split_route".into()),
        project: ProjectId("default".into()),
        from: "sender".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "split route".into(),
        summary: None,
        provenance: Provenance {
            from: "sender".into(),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: 100,
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store)
        .insert(&message)
        .await
        .expect("message resolves durable sender identity without local FTS");
    Inbox::new(&store)
        .enqueue(&message.id, &SessionId("s_target".into()))
        .await
        .expect("inbox resolves runtime identity");
    assert_eq!(
        Inbox::new(&store)
            .pending_for(&SessionId("s_target".into()), "default", 10)
            .await
            .expect("pending inbox")
            .len(),
        1
    );

    let thread_id = ThreadId("t_split".into());
    let threads = Threads::new(&store);
    threads
        .create(&thread_id, "split-thread", "default", "sender")
        .await
        .expect("thread");
    threads
        .add_member(&thread_id, "target")
        .await
        .expect("thread membership resolves identity");
    assert_eq!(
        threads.members(&thread_id).await.expect("thread roster"),
        vec!["target".to_string()]
    );

    let topics = Topics::new(&store);
    topics
        .ensure("split-topic", "default")
        .await
        .expect("topic");
    topics
        .subscribe("split-topic", "s_target", None)
        .await
        .expect("topic subscription resolves identity");
    assert_eq!(
        topics
            .subscribers("split-topic")
            .await
            .expect("subscribers"),
        vec!["s_target".to_string()]
    );

    let groups = AgentGroups::new(&store);
    groups
        .assign(
            "default",
            "split-group",
            &AgentId("a_target".into()),
            "target",
        )
        .await
        .expect("group assignment");
    assert_eq!(
        groups
            .members_any_project("split-group")
            .await
            .expect("group members"),
        vec![(AgentId("a_target".into()), Some("target".into()))]
    );

    Metadata::new(&store)
        .set(
            "default",
            MetadataEntity::Agent,
            "a_target",
            &serde_json::json!({"split": true}),
        )
        .await
        .expect("agent metadata uses identity authority");
    assert!(Sessions::new(&store)
        .active_runtime_session_for_agent("a_target")
        .await
        .expect("active runtime session")
        .is_some());
    assert_eq!(
        Inbox::new(&store)
            .mark_delivery_error(
                &message.id,
                &SessionId("s_target".into()),
                "test_terminal",
                "terminal split test",
                None,
            )
            .await
            .expect("terminal settlement"),
        1
    );
    assert!(Inbox::new(&store)
        .gateway_delivery_effect(&message.id, &SessionId("s_target".into()))
        .await
        .expect("projection effect")
        .is_some());
    assert!(Inbox::new(&store)
        .discard_settled_message_if_complete(&message.id)
        .await
        .expect("discard settled residue"));
    assert!(Messages::new(&store)
        .get("default", &message.id)
        .await
        .expect("message lookup after discard")
        .is_none());

    drop(store);
    drop(daemon);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn restore_deferred_and_not_submitted_preserve_recipient_runtime_id() {
    let daemon = DaemonStore::open(":memory:")
        .await
        .expect("open in-memory split daemon store");
    let store = daemon.compatibility_store();
    let recipient = SessionId("s_t1898_runtime".into());
    let agent_id = "a_t1898_agent";
    let message = Message {
        id: MessageId("m_t1898_defer".into()),
        project: ProjectId("default".into()),
        from: "triage".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "preserve runtime id on deferral".into(),
        summary: None,
        provenance: Provenance {
            from: "triage".into(),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: 1,
        auto_reply: false,
        relay: None,
    };

    Messages::new(&store)
        .insert(&message)
        .await
        .expect("insert message");
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: message.id.0.clone(),
            recipient_agent_id: agent_id.into(),
            recipient_runtime_id: Some(recipient.0.clone()),
            payload_json: "{}".into(),
            dedupe_key: format!("delivery:{}:{agent_id}", message.id.0),
            attempt: 0,
            state: "pending".into(),
            created_at: 1,
        })
        .await
        .expect("insert obligation");

    let inbox = Inbox::new(&store);
    inbox
        .enqueue(&message.id, &recipient)
        .await
        .expect("enqueue");
    inbox.mark_notified(&recipient).await.expect("mark notified");

    // 1. Pre-entry deferral preserves recipient_runtime_id and undoes attempt.
    assert_eq!(
        inbox
            .mark_injecting(&message.id, &recipient)
            .await
            .expect("mark injecting"),
        1
    );
    assert_eq!(
        inbox
            .restore_deferred_pre_entry(&message.id, &recipient)
            .await
            .expect("restore deferred"),
        1
    );
    let pending = DeliveryObligations::new(&store)
        .pending()
        .await
        .expect("pending after deferral");
    let ob = pending
        .iter()
        .find(|row| row.message_id == message.id.0)
        .expect("deferred obligation remains pending");
    assert_eq!(ob.state, "pending");
    assert_eq!(ob.attempt, 0);
    assert_eq!(
        ob.recipient_runtime_id.as_deref(),
        Some(recipient.0.as_str()),
        "restore_deferred_pre_entry must keep recipient_runtime_id"
    );

    // 2. Rejected steer (restore_not_submitted) also preserves recipient_runtime_id.
    assert_eq!(
        inbox
            .mark_injecting(&message.id, &recipient)
            .await
            .expect("mark injecting 2"),
        1
    );
    assert_eq!(
        inbox
            .restore_rejected_steer(&message.id, &recipient)
            .await
            .expect("restore rejected steer"),
        1
    );
    let pending = DeliveryObligations::new(&store)
        .pending()
        .await
        .expect("pending after rejected steer");
    let ob = pending
        .iter()
        .find(|row| row.message_id == message.id.0)
        .expect("rejected steer obligation remains pending");
    assert_eq!(ob.state, "pending");
    assert_eq!(ob.attempt, 1);
    assert_eq!(
        ob.recipient_runtime_id.as_deref(),
        Some(recipient.0.as_str()),
        "restore_not_submitted must keep recipient_runtime_id"
    );
}

#[tokio::test]
async fn history_survives_transport_retirement_and_replays_once_after_crash() {
    let path = unique_store_path("history");
    let file = path.to_str().unwrap();
    {
        let daemon = DaemonStore::open(file).await.unwrap();
        let store = daemon.compatibility_store();
        assert!(!table_exists(daemon.transport(), "core_thread_messages").await);
        assert!(!table_exists(daemon.identity(), "history_outbox").await);
        store.conn.execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,body,created_at)
               VALUES('m','thread','t','hello',1), ('d','dm',NULL,'private',2);
             INSERT INTO in_flight(in_flight_id,message_id,recipient_session,recipient_agent_id,state)
               VALUES('i','d','r','a','pending');"
        ).await.unwrap();
        let changed = Inbox::new(&store)
            .mark_human_read_delivered("r", &[MessageId("d".into())], 42)
            .await
            .unwrap();
        assert_eq!(changed, 1);
        let mut rows = daemon
            .identity()
            .conn
            .query(
                "SELECT delivered_at FROM core_shared_delivery_receipts_v1
             WHERE message_id='d' AND recipient_agent_id='a' AND stage='delivered'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            42
        );
        drop(rows);
        // Simulate a replay after the persistent commit but before outbox retirement
        // and a fresh message whose outbox was never drained.
        store
            .conn
            .execute_batch(
                "DELETE FROM in_flight;
             DELETE FROM messages;
             INSERT INTO messages(message_id,kind,thread_id,body,created_at)
               VALUES('m','thread','t','hello',1), ('n','thread','t','second',2);
             DELETE FROM messages;",
            )
            .await
            .unwrap();
    }
    let daemon = DaemonStore::open(file).await.unwrap();
    let mut rows = daemon
        .identity()
        .conn
        .query(
            "SELECT body FROM core_shared_thread_messages_v1 ORDER BY created_at,message_id",
            (),
        )
        .await
        .unwrap();
    for expected in ["hello", "second"] {
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            expected
        );
    }
    assert!(rows.next().await.unwrap().is_none());
    let mut remaining = daemon
        .transport()
        .conn
        .query("SELECT 1 FROM history_outbox", ())
        .await
        .unwrap();
    assert!(remaining.next().await.unwrap().is_none());
}

#[tokio::test]
async fn outbox_survives_failed_receipt_and_pins_unfinished_channels() {
    use nexus_store::repos::thread_history::{flush, prune};
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let persistent = &daemon.identity().conn;
    persistent.execute_batch(
        "INSERT INTO delivery_obligations(message_id,recipient_agent_id,recipient_runtime_id,payload_json,dedupe_key,state,created_at,updated_at)
         VALUES ('m','a','r','{}','one','injecting',1,1), ('m','b','s','{}','two','pending',1,1);
         CREATE TRIGGER fail_receipt BEFORE INSERT ON core_delivery_receipts
         BEGIN SELECT RAISE(ABORT,'fault'); END;"
    ).await.unwrap();
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,body,created_at)
           VALUES('m','thread','t','hello',1);
         INSERT INTO in_flight(in_flight_id,message_id,recipient_session,state)
           VALUES('i','m','r','injecting');
         UPDATE in_flight SET state='delivered', delivered_at=10;
         DELETE FROM in_flight;
         DELETE FROM messages;",
        )
        .await
        .unwrap();
    flush(&store).await;
    let mut rows = store
        .conn
        .query("SELECT COUNT(*) FROM history_outbox", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        2
    );
    drop(rows);
    persistent
        .execute_batch("DROP TRIGGER fail_receipt")
        .await
        .unwrap();
    flush(&store).await;
    let mut rows = persistent
        .query(
            "SELECT recipient_agent_id FROM core_delivery_receipts WHERE message_id='m'",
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
        "a"
    );
    drop(rows);
    assert_eq!(
        prune(&store, Some(100), Some(100), 10).await.unwrap(),
        (0, 0)
    );
    persistent
        .execute(
            "DELETE FROM delivery_obligations WHERE recipient_agent_id='b'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(prune(&store, None, Some(100), 10).await.unwrap(), (0,0));
    let pending = nexus_store::repos::thread_history::inbox_pending(&store).await.unwrap();
    assert!(!pending.is_empty());
    nexus_store::repos::thread_history::inbox_confirm(&store, &pending).await.unwrap();
    assert_eq!(prune(&store, None, None, 10).await.unwrap(), (0, 0));
    assert_eq!(
        prune(&store, Some(100), Some(100), 1).await.unwrap(),
        (1, 1)
    );
}

#[tokio::test]
async fn membership_checked_thread_reads_and_outbox_poison_guard_and_portable_pull_settle() {
    use nexus_contracts::ids::ThreadId;
    use nexus_store::repos::routing_threads::RoutingThreads;
    use nexus_store::repos::thread_history::{flush, read_thread_page};

    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let tid = ThreadId("th_perm".into());
    let empty_tid = ThreadId("th_empty".into());
    RoutingThreads::new(&store)
        .upsert_thread(&tid, "ops", "default", Some("ag_member"), Some(1))
        .await
        .unwrap();
    RoutingThreads::new(&store)
        .add_member(&tid, "member", Some("ag_member"))
        .await
        .unwrap();
    RoutingThreads::new(&store)
        .upsert_thread(&empty_tid, "empty", "default", Some("ag_member"), Some(1))
        .await
        .unwrap();
    RoutingThreads::new(&store)
        .add_member(&empty_tid, "member", Some("ag_member"))
        .await
        .unwrap();

    // 1. Runtime-only delivery crash-replay test:
    //    obligation resolves runtime 'rt_crash' -> 'ag_canonical' and deletes obligation in commit 1;
    //    simulated crash before outbox retire replays the exact runtime-only outbox row ->
    //    must reuse core_delivery_receipt_resolutions and NEVER write a second receipt under 'rt_crash'.
    daemon
        .identity()
        .conn
        .execute_batch(
            "INSERT INTO delivery_obligations(message_id,recipient_agent_id,recipient_runtime_id,payload_json,dedupe_key,state,created_at,updated_at) VALUES
               ('m_rt','ag_canonical','rt_crash','{}','k_rt','injecting',10,10),
               ('m_ambig','ag_one','rt_shared','{}','k_a1','injecting',10,10),
               ('m_ambig','ag_two','rt_shared','{}','k_a2','injecting',10,10);",
        )
        .await
        .unwrap();
    store
        .conn
        .execute_batch(
            "INSERT INTO history_outbox(message_id,recipient,runtime_id,payload,settled_at)
               VALUES('m_rt',NULL,'rt_crash',NULL,100);",
        )
        .await
        .unwrap();
    flush(&store).await;
    // Replay the exact same runtime-only outbox row as if crash happened before DELETE history_outbox.
    store
        .conn
        .execute_batch(
            "INSERT INTO history_outbox(message_id,recipient,runtime_id,payload,settled_at)
               VALUES('m_rt',NULL,'rt_crash',NULL,100);",
        )
        .await
        .unwrap();
    flush(&store).await;
    let mut rt_receipts = daemon
        .identity()
        .conn
        .query(
            "SELECT recipient_agent_id FROM core_delivery_receipts WHERE message_id='m_rt' ORDER BY recipient_agent_id",
            (),
        )
        .await
        .unwrap();
    let mut found_recipients = Vec::new();
    while let Some(r) = rt_receipts.next().await.unwrap() {
        found_recipients.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(
        found_recipients,
        vec!["ag_canonical".to_string()],
        "crash-replayed runtime-only outbox row must never create a second receipt under runtime_id"
    );

    // 2. Poison (unresolved AND ambiguous) outbox rows followed by valid thread & DM delivery rows:
    //    poison rows must be quarantined (keeping cleanup held ONLY for their message_ids), while
    //    subsequent valid rows commit normally and release cleanup!
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,from_agent_id,body,created_at) VALUES
               ('m_orphan','dm',NULL,'ag_member','orphan-body',50),
               ('m_ambig','dm',NULL,'ag_member','ambig-body',60),
               ('m_ok_dm','dm',NULL,'ag_member','valid-dm',70);
             INSERT INTO in_flight(in_flight_id,message_id,recipient_session,recipient_agent_id,state,delivered_at) VALUES
               ('if_orphan','m_orphan','rt_x',NULL,'delivered',55),
               ('if_ambig','m_ambig','rt_shared',NULL,'delivered',65),
               ('if_ok','m_ok_dm','rt_ok','ag_member','delivered',75);
             INSERT INTO history_outbox(message_id,recipient,runtime_id,payload,settled_at) VALUES
               ('m_orphan',NULL,NULL,NULL,55),
               ('m_ambig',NULL,'rt_shared',NULL,65),
               ('m_ok_dm','ag_member','rt_ok',NULL,75);
             INSERT INTO messages(message_id,kind,thread_id,from_agent_id,body,created_at) VALUES
               ('m1','thread','th_perm','ag_member','first',100),
               ('m2','thread','th_perm','ag_member','second-a',200),
               ('m3','thread','th_perm','ag_member','second-b',200);",
        )
        .await
        .unwrap();

    flush(&store).await;
    let remaining_outbox: i64 = store
        .conn
        .query("SELECT COUNT(*) FROM history_outbox", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining_outbox, 0);

    // Quarantined poison rows preserve evidence (including original settled_at 55/65) and hold
    // inbox cleanup strictly for their messages.
    let mut q_rows = store
        .conn
        .query(
            "SELECT message_id, reason, settled_at FROM history_outbox_quarantine ORDER BY message_id",
            (),
        )
        .await
        .unwrap();
    let mut quarantined = Vec::new();
    while let Some(r) = q_rows.next().await.unwrap() {
        quarantined.push((
            r.get::<String>(0).unwrap(),
            r.get::<String>(1).unwrap(),
            r.get::<Option<i64>>(2).unwrap(),
        ));
    }
    assert_eq!(
        quarantined,
        vec![
            ("m_ambig".to_string(), "ambiguous_recipient".to_string(), Some(65)),
            ("m_orphan".to_string(), "unresolved_recipient".to_string(), Some(55)),
        ]
    );
    assert!(
        !Inbox::new(&store)
            .discard_settled_message_if_complete(&MessageId("m_orphan".into()))
            .await
            .unwrap(),
        "quarantined unresolved message must keep transport cleanup held"
    );
    assert!(
        !Inbox::new(&store)
            .discard_settled_message_if_complete(&MessageId("m_ambig".into()))
            .await
            .unwrap(),
        "quarantined ambiguous message must keep transport cleanup held"
    );
    assert!(
        Inbox::new(&store)
            .discard_settled_message_if_complete(&MessageId("m_ok_dm".into()))
            .await
            .unwrap(),
        "subsequent valid DM must commit receipt and release transport cleanup"
    );

    // Delete transport messages table rows to verify core_thread_messages permanence.
    store
        .conn
        .execute_batch("DELETE FROM messages WHERE kind='thread';")
        .await
        .unwrap();

    // 3. Single-snapshot membership-checked read_thread_page:
    //    - Active member of empty thread => Ok(vec![]).
    //    - Non-member / anonymous => Err(Unauthorized).
    assert_eq!(
        read_thread_page(&store, "th_empty", Some("ag_member"), false, None, 10)
            .await
            .unwrap(),
        Vec::new()
    );
    assert!(matches!(
        read_thread_page(&store, "th_perm", Some("ag_intruder"), false, None, 10).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));
    assert!(matches!(
        read_thread_page(&store, "th_perm", None, false, None, 10).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));

    // Member reads latest 2 in chronological order, then pages backwards across equal timestamps.
    let page1 = read_thread_page(&store, "th_perm", Some("ag_member"), false, None, 2)
        .await
        .unwrap();
    let ids1: Vec<&str> = page1.iter().map(|m| m.message_id.as_str()).collect();
    assert_eq!(ids1, vec!["m2", "m3"]);

    let page2 = read_thread_page(
        &store,
        "th_perm",
        Some("ag_member"),
        false,
        Some((page1[0].created_at, Some(page1[0].message_id.as_str()))),
        2,
    )
    .await
    .unwrap();
    let ids2: Vec<&str> = page2.iter().map(|m| m.message_id.as_str()).collect();
    assert_eq!(ids2, vec!["m1"]);

    // Revoking membership immediately denies reads in the single-snapshot query.
    RoutingThreads::new(&store)
        .remove_member(&tid, "member", Some("ag_member"))
        .await
        .unwrap();
    assert!(matches!(
        read_thread_page(&store, "th_perm", Some("ag_member"), false, None, 10).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));

    // Operator can still read all 3 without membership row.
    let op_page = read_thread_page(&store, "th_perm", None, true, None, 10)
        .await
        .unwrap();
    assert_eq!(op_page.len(), 3);

    // 4. Portable parameterized settle_pull_batch_for_runtime writes receipts without json_each.
    daemon
        .identity()
        .conn
        .execute_batch(
            "INSERT INTO delivery_obligations(message_id,recipient_agent_id,recipient_runtime_id,payload_json,dedupe_key,state,created_at,updated_at) VALUES
               ('pull1','ag_member','rt_1','{}','k1','pending',10,10),
               ('pull2','ag_member','rt_1','{}','k2','pending',11,11);",
        )
        .await
        .unwrap();
    let settled = DeliveryObligations::new(&store)
        .settle_pull_batch_for_runtime(
            &[MessageId("pull1".into()), MessageId("pull2".into())],
            "rt_1",
        )
        .await
        .unwrap();
    assert_eq!(settled, 2);
    let receipt_count: i64 = daemon
        .identity()
        .conn
        .query(
            "SELECT COUNT(*) FROM core_delivery_receipts WHERE message_id IN ('pull1','pull2') AND delivered_at IS NOT NULL",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(receipt_count, 2);
}

#[tokio::test]
async fn core_shared_views_soft_leave_and_single_message_read() {
    use nexus_contracts::ids::ThreadId;
    use nexus_store::repos::routing_threads::RoutingThreads;
    use nexus_store::repos::thread_history::{flush, read_thread_message_by_id, read_thread_page};
    use nexus_store::repos::Topics;

    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let id_conn = &daemon.identity().conn;

    // 1. All 9 CORE_SHARED_READ_VIEWS exist and query cleanly in nexus.db.
    for view in nexus_store::daemon_store::CORE_SHARED_READ_VIEWS {
        let mut rows = id_conn
            .query(&format!("SELECT * FROM \"{view}\" LIMIT 0"), ())
            .await
            .unwrap_or_else(|e| panic!("shared view {view} failed: {e}"));
        assert!(rows.next().await.unwrap().is_none());
    }

    // 2. Soft-leave membership preserves left_at in core_shared_thread_members_v1, blocks departed
    //    reads, and rename-safe rejoin reactivates cleanly without UNIQUE collision.
    let tid = ThreadId("th_views".into());
    RoutingThreads::new(&store)
        .upsert_thread(&tid, "views-room", "default", Some("ag_1"), Some(10))
        .await
        .unwrap();
    RoutingThreads::new(&store)
        .add_member(&tid, "alpha", Some("ag_1"))
        .await
        .unwrap();
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,from_name,from_agent_id,body,created_at)
             VALUES('m_v1','thread','th_views','alpha','ag_1','hello views',100);
             DELETE FROM messages;",
        )
        .await
        .unwrap();
    flush(&store).await;

    // Active member reads via read_thread_message_by_id; non-member is refused fail-closed.
    assert_eq!(
        read_thread_message_by_id(&store, "m_v1", Some("ag_1"), false)
            .await
            .unwrap()
            .expect("member read")
            .body,
        "hello views"
    );
    assert!(matches!(
        read_thread_message_by_id(&store, "m_v1", Some("ag_other"), false).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));
    assert_eq!(
        read_thread_message_by_id(&store, "m_missing", Some("ag_1"), false)
            .await
            .unwrap(),
        None
    );

    // Depart -> left_at populated in core_shared_thread_members_v1, active members empty, reads denied.
    RoutingThreads::new(&store)
        .remove_member(&tid, "alpha", Some("ag_1"))
        .await
        .unwrap();
    assert!(RoutingThreads::new(&store).members(&tid).await.unwrap().is_empty());
    assert!(matches!(
        read_thread_page(&store, "th_views", Some("ag_1"), false, None, 10).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));
    assert!(matches!(
        read_thread_message_by_id(&store, "m_v1", Some("ag_1"), false).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));
    let left_at: Option<i64> = id_conn
        .query(
            "SELECT left_at FROM core_shared_thread_members_v1 WHERE thread_id='th_views' AND agent_id='ag_1'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert!(left_at.is_some(), "soft-leave must preserve left_at timestamp");

    // T-1868 1b r2 HOLD: unresolved name-only add_member(tid, "alpha", None) MUST NEVER
    // reactivate the departed stable agent 'ag_1' or grant it page/read access again!
    RoutingThreads::new(&store)
        .add_member(&tid, "alpha", None)
        .await
        .unwrap();
    let still_left: Option<i64> = id_conn
        .query(
            "SELECT left_at FROM core_shared_thread_members_v1 WHERE thread_id='th_views' AND agent_id='ag_1'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert!(
        still_left.is_some(),
        "unresolved name-only add must never clear left_at of a departed stable agent"
    );
    assert!(matches!(
        read_thread_page(&store, "th_views", Some("ag_1"), false, None, 10).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));
    assert!(matches!(
        read_thread_message_by_id(&store, "m_v1", Some("ag_1"), false).await,
        Err(nexus_common::NexusError::Unauthorized)
    ));

    // Rename-safe rejoin with explicit stable agent_id clears left_at and restores read access.
    RoutingThreads::new(&store)
        .add_member(&tid, "alpha-renamed", Some("ag_1"))
        .await
        .unwrap();
    assert_eq!(
        read_thread_page(&store, "th_views", Some("ag_1"), false, None, 10)
            .await
            .unwrap()
            .len(),
        1
    );

    // 3. Topics & subscriptions shared views.
    Topics::new(&store).ensure("alerts", "default").await.unwrap();
    Topics::new(&store)
        .subscribe("alerts", "ag_1", Some("ops"))
        .await
        .unwrap();
    let topic_row: (String, i64) = {
        let mut rows = id_conn
            .query(
                "SELECT topic, updated_at FROM core_shared_topics_v1 WHERE topic='alerts'",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        (row.get(0).unwrap(), row.get(1).unwrap())
    };
    assert_eq!(topic_row.0, "alerts");
    assert!(topic_row.1 > 0);
    let sub_row: (String, String, Option<String>) = {
        let mut rows = id_conn
            .query(
                "SELECT topic, agent_id, group_name FROM core_shared_topic_subscriptions_v1 WHERE topic='alerts'",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        (row.get(0).unwrap(), row.get(1).unwrap(), row.get(2).unwrap())
    };
    assert_eq!(sub_row, ("alerts".into(), "ag_1".into(), Some("ops".into())));

    // 4. core_shared_runtime_status_v1 keeps runtime_id distinct from session_id and preserves
    //    launch_account_ref independently of mutable account_bindings.
    id_conn
        .execute_batch(
            "INSERT INTO agent_runtimes(runtime_id,agent_id,harness,transport,presence,active,started_at,model_report_revision,supervision_revision,launch_account_ref,model_report_json,supervision_report_json)
             VALUES('rt_live','ag_1','claude','pty','online',1,1000,3,5,'acct_launch','{\"model\":\"claude-opus\"}','{\"state\":\"supervised\"}');
             INSERT INTO account_bindings(agent_id,harness,account_id,updated_at)
             VALUES('ag_1','claude','acct_changed',2000);",
        )
        .await
        .unwrap();
    let mut rt_rows = id_conn
        .query(
            "SELECT runtime_id, session_id, account_ref, model_report_revision, supervision_revision, model_report_json, supervision_report_json
             FROM core_shared_runtime_status_v1 WHERE runtime_id='rt_live'",
            (),
        )
        .await
        .unwrap();
    let rt = rt_rows.next().await.unwrap().unwrap();
    assert_eq!(rt.get::<String>(0).unwrap(), "rt_live");
    assert_eq!(
        rt.get::<Option<String>>(1).unwrap(),
        None,
        "session_id must stay NULL when no session_bindings row points to runtime_id"
    );
    assert_eq!(
        rt.get::<Option<String>>(2).unwrap().as_deref(),
        Some("acct_launch"),
        "changed account_bindings must not relabel a running runtime's launch_account_ref"
    );
    assert_eq!(rt.get::<i64>(3).unwrap(), 3);
    assert_eq!(rt.get::<i64>(4).unwrap(), 5);
    assert_eq!(
        rt.get::<Option<String>>(5).unwrap().as_deref(),
        Some("{\"model\":\"claude-opus\"}")
    );
    assert_eq!(
        rt.get::<Option<String>>(6).unwrap().as_deref(),
        Some("{\"state\":\"supervised\"}")
    );

    // 5. settle_pull_batch_for_runtime preserves distinct session_id != runtime_id via authoritative
    //    SessionBindings without cross-boundary SQL in delivery_obligations.rs.
    id_conn
        .execute_batch(
            "INSERT INTO session_bindings(agent_id,active_session_id,status,updated_at)
             VALUES('ag_1','s_distinct_pull','active',2500);
             INSERT INTO delivery_obligations
               (message_id,recipient_agent_id,recipient_runtime_id,payload_json,dedupe_key,attempt,state,created_at,updated_at)
             VALUES
               ('m_distinct_sess','ag_1','rt_live','{}','dk_distinct_sess',1,'notified',2500,2500);",
        )
        .await
        .unwrap();
    let settled = nexus_store::repos::DeliveryObligations::new(&store)
        .settle_pull_batch_for_runtime(
            &[nexus_contracts::MessageId("m_distinct_sess".into())],
            "s_distinct_pull",
        )
        .await
        .unwrap();
    assert_eq!(
        settled, 1,
        "pull settlement must resolve distinct active_session_id != runtime_id via SessionBindings"
    );
    let receipt_count: i64 = id_conn
        .query(
            "SELECT COUNT(*) FROM core_delivery_receipts WHERE message_id='m_distinct_sess' AND recipient_agent_id='ag_1'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(receipt_count, 1);
}

#[tokio::test]
async fn hook_metadata_merge_propagates_to_durable_thread_readback() {
    use nexus_store::repos::thread_history::{flush, read_thread_message_by_id};
    use nexus_store::repos::Metadata;

    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let repo = Metadata::new(&store);

    // 1. Post-drain thread message: already flushed into core_thread_messages, then merged.
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,body,created_at,metadata_json)
             VALUES('m_thread_post','thread','t_hooks','post-drain',100,'{\"orig\":true}');",
        )
        .await
        .unwrap();
    flush(&store).await;

    let patch_post = serde_json::json!({
        "hookTag": "post-drain-merged",
        "_nexus": {"hooks": {"executedBy": [{"invocationId": "hi_post", "hookId": "tagger"}]}}
    });
    let merged_post = repo
        .merge_message_hook_metadata("m_thread_post", "hr_post", &patch_post)
        .await
        .unwrap();
    assert_eq!(merged_post["orig"], true);
    assert_eq!(merged_post["hookTag"], "post-drain-merged");

    // Durable thread view (`core_shared_thread_messages_v1`) and `read_thread_message_by_id`
    // must immediately reflect the merged hook metadata.
    let view_raw: String = daemon
        .identity()
        .conn
        .query(
            "SELECT metadata_json FROM core_shared_thread_messages_v1 WHERE message_id = 'm_thread_post'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    let view_json: serde_json::Value = serde_json::from_str(&view_raw).unwrap();
    assert_eq!(view_json["orig"], true);
    assert_eq!(view_json["hookTag"], "post-drain-merged");
    assert_eq!(
        view_json["_nexus"]["hooks"]["executedBy"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let readback = read_thread_message_by_id(&store, "m_thread_post", None, true)
        .await
        .unwrap()
        .expect("thread message must be readable via thread_history");
    let readback_json: serde_json::Value = serde_json::from_str(&readback.metadata_json).unwrap();
    assert_eq!(readback_json, view_json);

    // Replay same invocation idempotently.
    let replay = repo
        .merge_message_hook_metadata("m_thread_post", "hr_post", &patch_post)
        .await
        .unwrap();
    assert_eq!(replay, merged_post);

    // 2. Pre-drain thread message: hook.metadata.merge runs BEFORE history_outbox drains.
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,body,created_at,metadata_json)
             VALUES('m_thread_pre','thread','t_hooks','pre-drain',200,'{\"orig\":\"pre\"}');",
        )
        .await
        .unwrap();
    let patch_pre = serde_json::json!({
        "hookTag": "pre-drain-merged",
        "_nexus": {"hooks": {"executedBy": [{"invocationId": "hi_pre", "hookId": "tagger"}]}}
    });
    repo.merge_message_hook_metadata("m_thread_pre", "hr_pre", &patch_pre)
        .await
        .unwrap();
    flush(&store).await;

    let pre_view_raw: String = daemon
        .identity()
        .conn
        .query(
            "SELECT metadata_json FROM core_shared_thread_messages_v1 WHERE message_id = 'm_thread_pre'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    let pre_view_json: serde_json::Value = serde_json::from_str(&pre_view_raw).unwrap();
    assert_eq!(pre_view_json["orig"], "pre");
    assert_eq!(pre_view_json["hookTag"], "pre-drain-merged");

    // 3. Post-eviction thread message: deleted from transport.db (`messages` + settled),
    //    present ONLY in durable `core_thread_messages`.
    store
        .conn
        .execute_batch(
            "DELETE FROM messages WHERE message_id = 'm_thread_post';
             DELETE FROM settled_message_hook_metadata WHERE message_id = 'm_thread_post';",
        )
        .await
        .unwrap();
    let patch_evicted = serde_json::json!({
        "lateHook": "merged-after-eviction",
        "_nexus": {"hooks": {"executedBy": [{"invocationId": "hi_late", "hookId": "late"}]}}
    });
    let merged_evicted = repo
        .merge_message_hook_metadata("m_thread_post", "hr_late", &patch_evicted)
        .await
        .unwrap();
    assert_eq!(merged_evicted["hookTag"], "post-drain-merged");
    assert_eq!(merged_evicted["lateHook"], "merged-after-eviction");
    assert_eq!(
        merged_evicted["_nexus"]["hooks"]["executedBy"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let evicted_readback = read_thread_message_by_id(&store, "m_thread_post", None, true)
        .await
        .unwrap()
        .expect("evicted thread message must remain in core_thread_messages");
    let evicted_json: serde_json::Value =
        serde_json::from_str(&evicted_readback.metadata_json).unwrap();
    assert_eq!(evicted_json, merged_evicted);

    // 4. DM (non-thread) message: updates transport `messages` cleanly; core_shared_thread_messages_v1 stays thread-only.
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,body,created_at,metadata_json)
             VALUES('m_dm_1','dm',NULL,'private dm',300,'{\"dmOrig\":1}');",
        )
        .await
        .unwrap();
    let dm_merged = repo
        .merge_message_hook_metadata("m_dm_1", "hr_dm", &serde_json::json!({"dmHook": true}))
        .await
        .unwrap();
    assert_eq!(dm_merged["dmOrig"], 1);
    assert_eq!(dm_merged["dmHook"], true);
    let dm_in_thread_view: i64 = daemon
        .identity()
        .conn
        .query(
            "SELECT COUNT(*) FROM core_shared_thread_messages_v1 WHERE message_id = 'm_dm_1'",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(dm_in_thread_view, 0);
}

#[tokio::test]
async fn hook_metadata_merge_and_history_outbox_crash_replay_reconcile_without_conflict() {
    use nexus_store::repos::thread_history::{flush, read_thread_message_by_id};
    use nexus_store::repos::Metadata;

    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();

    // 1. Crash Scenario A: stale durable row already committed (`{"status":"draft"}`),
    //    then post-merge outbox payload replays after crash -> must reconcile without Conflict!
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,body,created_at,metadata_json)
             VALUES('m_crash_1','thread','t_crash','original-body',100,'{\"status\":\"draft\"}');",
        )
        .await
        .unwrap();
    flush(&store).await;

    let merged_meta = serde_json::json!({
        "status": "enriched",
        "hookTag": "crash-replayed",
        "_nexus": {"hooks": {"executedBy": [{"invocationId": "hi_c1", "hookId": "enricher"}]}}
    });
    let merged_meta_str = serde_json::to_string(&merged_meta).unwrap();
    let updated_payload = serde_json::to_string(&serde_json::json!([
        "m_crash_1", "thread", null, null, null, null, "t_crash", null, null,
        "original-body", "{}", 100, merged_meta_str, "[]", null, null, null
    ]))
    .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO history_outbox(message_id, payload) VALUES('m_crash_1', ?1)",
            libsql::params![updated_payload],
        )
        .await
        .unwrap();
    flush(&store).await;

    let remaining_a: i64 = daemon
        .transport()
        .conn
        .query("SELECT COUNT(*) FROM history_outbox", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining_a, 0, "updated outbox replay must reconcile and drain cleanly");
    let row_a = read_thread_message_by_id(&store, "m_crash_1", None, true)
        .await
        .unwrap()
        .unwrap();
    let meta_a: serde_json::Value = serde_json::from_str(&row_a.metadata_json).unwrap();
    assert_eq!(meta_a["status"], "enriched");
    assert_eq!(meta_a["hookTag"], "crash-replayed");

    // 2. Crash Scenario B: merged durable row already exists, stale pre-merge outbox replays ->
    //    must NOT conflict and must NOT regress enriched metadata back to "draft".
    let stale_payload = serde_json::to_string(&serde_json::json!([
        "m_crash_1", "thread", null, null, null, null, "t_crash", null, null,
        "original-body", "{}", 100, "{\"status\":\"draft\"}", "[]", null, null, null
    ]))
    .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO history_outbox(message_id, payload) VALUES('m_crash_1', ?1)",
            libsql::params![stale_payload],
        )
        .await
        .unwrap();
    flush(&store).await;

    let remaining_b: i64 = daemon
        .transport()
        .conn
        .query("SELECT COUNT(*) FROM history_outbox", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining_b, 0, "stale outbox replay must reconcile without conflict");
    let row_b = read_thread_message_by_id(&store, "m_crash_1", None, true)
        .await
        .unwrap()
        .unwrap();
    let meta_b: serde_json::Value = serde_json::from_str(&row_b.metadata_json).unwrap();
    assert_eq!(meta_b["status"], "enriched");
    assert_eq!(meta_b["hookTag"], "crash-replayed");

    // 3. Concurrent flush vs merge_message_hook_metadata serialization across 20 thread messages:
    //    zero lost hook metadata in core_shared_thread_messages_v1 and empty outbox.
    for i in 0..20 {
        let mid = format!("m_race_{i}");
        store
            .conn
            .execute(
                "INSERT INTO messages(message_id,kind,thread_id,body,created_at,metadata_json)
                 VALUES(?1,'thread','t_race','race-body',?2,'{\"orig\":true}')",
                libsql::params![mid.as_str(), 1000 + i],
            )
            .await
            .unwrap();
        let patch = serde_json::json!({
            "hookTag": format!("merged-{i}"),
            "_nexus": {"hooks": {"executedBy": [{"invocationId": format!("hi_r_{i}"), "hookId": "race"}]}}
        });
        let merge_fut = async {
            Metadata::new(&store)
                .merge_message_hook_metadata(&mid, &format!("hr_r_{i}"), &patch)
                .await
                .unwrap()
        };
        let flush_fut = flush(&store);
        let (_merged, ()) = tokio::join!(merge_fut, flush_fut);
        // Ensure any remaining outbox entry after merge drains cleanly.
        flush(&store).await;

        let readback = read_thread_message_by_id(&store, &mid, None, true)
            .await
            .unwrap()
            .expect("durable thread row must exist");
        let parsed: serde_json::Value = serde_json::from_str(&readback.metadata_json).unwrap();
        assert_eq!(parsed["orig"], true);
        assert_eq!(
            parsed["hookTag"],
            format!("merged-{i}"),
            "concurrent drain+merge must never lose merged hook metadata for {mid}"
        );
    }
    let remaining_race: i64 = daemon
        .transport()
        .conn
        .query("SELECT COUNT(*) FROM history_outbox", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining_race, 0);

    // 4. Immutable field tamper still fails closed (body cannot be overwritten on replay).
    let tampered_payload = serde_json::to_string(&serde_json::json!([
        "m_crash_1", "thread", null, null, null, null, "t_crash", null, null,
        "TAMPERED-BODY", "{}", 100, merged_meta_str, "[]", null, null, null
    ]))
    .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO history_outbox(message_id, payload) VALUES('m_crash_1', ?1)",
            libsql::params![tampered_payload],
        )
        .await
        .unwrap();
    flush(&store).await;
    let row_tamper = read_thread_message_by_id(&store, "m_crash_1", None, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_tamper.body, "original-body");
    let remaining_tamper: i64 = daemon
        .transport()
        .conn
        .query("SELECT COUNT(*) FROM history_outbox", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(
        remaining_tamper, 1,
        "tampered immutable body must reject replay and NOT retire outbox"
    );
}

#[tokio::test]
async fn non_thread_history_persists_on_commit_supports_merge_retention_and_search_paging() {
    use nexus_store::delivery_retention::run_retention_sweep_once;
    use nexus_store::repos::messages::LocalMessagePageQuery;
    use nexus_store::repos::metadata::Metadata;
    use nexus_store::repos::thread_history::prune_non_thread;

    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    assert!(table_exists(daemon.identity(), "core_non_thread_messages").await);
    assert!(!table_exists(daemon.transport(), "core_non_thread_messages").await);

    // Commit-time persistence for DM, topic, and notification (zero polling).
    let dm_1 = Message {
        id: MessageId("m_nt_dm_1".into()),
        project: ProjectId("default".into()),
        from: "kernel".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "HOLD on rc71 gateway boot".into(),
        summary: Some("rc71 check".into()),
        provenance: Provenance {
            from: "kernel".into(),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: 1000,
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store)
        .insert_with_agents(&dm_1, Some("a_kernel"), Some("a_triage"))
        .await
        .unwrap();

    let dm_2 = Message {
        id: MessageId("m_nt_dm_2".into()),
        project: ProjectId("default".into()),
        from: "triage".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "approved T-1868 plan".into(),
        summary: None,
        provenance: Provenance {
            from: "triage".into(),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: 2000,
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store)
        .insert_with_agents(&dm_2, Some("a_triage"), Some("a_kernel"))
        .await
        .unwrap();

    let dm_private = Message {
        id: MessageId("m_nt_dm_private".into()),
        project: ProjectId("default".into()),
        from: "rover".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "HOLD secret between rover and vector".into(),
        summary: None,
        provenance: Provenance {
            from: "rover".into(),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: 2500,
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store)
        .insert_with_agents(&dm_private, Some("a_rover"), Some("a_vector"))
        .await
        .unwrap();

    let topic_msg = Message {
        id: MessageId("m_nt_topic_1".into()),
        project: ProjectId("default".into()),
        from: "vector".into(),
        scope: Scope::Topic,
        thread: None,
        topic: Some(nexus_contracts::ids::TopicId("releases".into())),
        body: "rc71 HOLD cleared for gateway".into(),
        summary: Some("release update".into()),
        provenance: Provenance {
            from: "vector".into(),
            kind: Kind::Agent,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: Some("releases".into()),
            stamp: None,
        },
        created_at: 3000,
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store)
        .insert_with_agents(&topic_msg, Some("a_vector"), None)
        .await
        .unwrap();

    // Also test notification kind persisted via trigger & drained.
    store
        .conn
        .execute(
            "INSERT INTO messages(message_id,kind,from_name,to_name,to_agent_id,summary,body,provenance,created_at,metadata_json,mention_json,project)
             VALUES('m_nt_notif_1','notification','github','kernel','a_kernel','ci','T-1868 build green','{}',3500,'{}','[]','default')",
            (),
        )
        .await
        .unwrap();
    nexus_store::repos::thread_history::flush(&store).await;

    // Wipe transport.db messages completely — durable history in nexus.db must survive intact!
    store.conn.execute("DELETE FROM messages", ()).await.unwrap();

    // Post-settlement hook metadata merge must update core_non_thread_messages even after transport wipe.
    Metadata::new(&store)
        .merge_message_hook_metadata("m_nt_dm_1", "hr_nt_1", &serde_json::json!({"tag": "verified"}))
        .await
        .unwrap();

    let msgs = Messages::new(&store);

    // 1. Bidirectional DM query with agent_id/name alias expansion.
    let dm_rows = msgs
        .page_durable_non_thread_messages(&LocalMessagePageQuery {
            kind: Some("dm".into()),
            participant: Some("a_kernel".into()),
            participant_aliases: vec!["a_kernel".into(), "kernel".into()],
            peer: Some("a_triage".into()),
            peer_aliases: vec!["a_triage".into(), "triage".into()],
            ascending: true,
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    let dm_ids: Vec<&str> = dm_rows.iter().map(|r| r.message_id.as_str()).collect();
    assert_eq!(dm_ids, vec!["m_nt_dm_1", "m_nt_dm_2"]);
    let merged_meta: serde_json::Value = serde_json::from_str(&dm_rows[0].metadata_json).unwrap();
    assert_eq!(merged_meta["tag"], "verified");

    // 2. SQL search + visibility_participant: sees kernel's DM + public topic, hides rover<->vector DM.
    let vis_search = msgs
        .page_durable_non_thread_messages(&LocalMessagePageQuery {
            visibility_participant: Some("a_kernel".into()),
            visibility_participant_aliases: vec!["a_kernel".into(), "kernel".into()],
            search: Some("hold".into()),
            ascending: false,
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    let vis_ids: Vec<&str> = vis_search.iter().map(|r| r.message_id.as_str()).collect();
    assert_eq!(vis_ids, vec!["m_nt_topic_1", "m_nt_dm_1"]);

    // 3. exclude_dms = true returns only public topics & notifications.
    let pub_search = msgs
        .page_durable_non_thread_messages(&LocalMessagePageQuery {
            exclude_dms: true,
            search: Some("t-1868".into()),
            ascending: false,
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    let pub_ids: Vec<&str> = pub_search.iter().map(|r| r.message_id.as_str()).collect();
    assert_eq!(pub_ids, vec!["m_nt_notif_1"]);

    // 4. Default retention (Keep::Always) keeps ALL non-thread history even 10 years later.
    let far_future = 10_000_000_000i64;
    run_retention_sweep_once(&store, far_future, 500)
        .await
        .unwrap();
    let count_default: i64 = daemon
        .identity()
        .conn
        .query("SELECT COUNT(*) FROM core_non_thread_messages", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(count_default, 5);

    // 5. Opt-in retention prunes only configured kinds older than cutoff.
    let dm_cutoff = far_future - 3_600_000;
    let pruned_dms = prune_non_thread(&store, Some(dm_cutoff), None, None, 500)
        .await
        .unwrap();
    assert_eq!(pruned_dms, 3, "opt-in dm_retention must prune 3 expired DMs");
    let remaining_kinds: i64 = daemon
        .identity()
        .conn
        .query("SELECT COUNT(*) FROM core_non_thread_messages WHERE kind = 'dm'", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining_kinds, 0, "opt-in dm_retention must prune expired DMs");
    let remaining_non_dm: i64 = daemon
        .identity()
        .conn
        .query("SELECT COUNT(*) FROM core_non_thread_messages WHERE kind != 'dm'", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining_non_dm, 2, "topic and notification remain Keep::Always");
}

#[tokio::test]
async fn rename_rolls_back_on_missing_stale_or_conflicting_route_and_recovers() {
    use nexus_store::repos::RoutingThreads;
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let threads = Threads::new(&store);
    let routes = RoutingThreads::new(&store);
    let id = ThreadId("original".into());
    let other = ThreadId("other".into());
    threads.create(&id, "before", "default", "operator").await.unwrap();
    routes.delete(&id).await.unwrap();
    for fault in ["missing", "stale", "collision"] {
        if fault == "stale" {
            routes.upsert_thread(&id, "different", "default", None, None).await.unwrap();
        } else if fault == "collision" {
            routes.rename(&id, "before").await.unwrap();
            routes.upsert_thread(&other, "after", "default", None, None).await.unwrap();
        }
        assert!(threads.rename_checked(&id, "before", "after").await.is_err(), "{fault}");
        assert_eq!(threads.find_any_by_name("before").await.unwrap().unwrap().thread_id, id);
        assert!(threads.find_any_by_name("after").await.unwrap().is_none());
    }
    assert_eq!(routes.find_by_name("after").await.unwrap().unwrap().thread_id, other);
    routes.delete(&other).await.unwrap();
    threads.rename_checked(&id, "before", "after").await.unwrap();
    assert_eq!(routes.find_by_name("after").await.unwrap().unwrap().thread_id, id);
    assert_eq!(threads.find_any_by_name("after").await.unwrap().unwrap().thread_id, id);
}

#[tokio::test]
async fn blocked_rename_never_exposes_a_tentative_name_or_rolls_back_another_create() {
    use nexus_store::repos::RoutingThreads;
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let threads = Threads::new(&store);
    let id = ThreadId("first".into());
    let other = ThreadId("second".into());
    threads.create(&id, "before", "default", "operator").await.unwrap();
    RoutingThreads::new(&store).rename(&id, "stale").await.unwrap();
    let guard = store.lock_identity_write().await;
    let rename = threads.rename_checked(&id, "before", "after");
    tokio::pin!(rename);
    tokio::select! {
        biased;
        result = &mut rename => panic!("expected rename to wait for identity, got {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    assert!(threads.find_any_by_name("after").await.unwrap().is_none());
    let create = threads.create(&other, "unrelated", "default", "operator");
    tokio::pin!(create);
    tokio::select! {
        biased;
        result = &mut create => panic!("create bypassed the fence: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    drop(guard);
    assert!(rename.await.is_err());
    create.await.unwrap();
    assert_eq!(threads.find_any_by_name("unrelated").await.unwrap().unwrap().thread_id, other);
    assert_eq!(threads.find_any_by_name("before").await.unwrap().unwrap().thread_id, id);
}

#[tokio::test]
async fn rename_and_create_cannot_both_claim_the_same_name() {
    use nexus_store::repos::RoutingThreads;
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let threads = Threads::new(&store);
    let id = ThreadId("original".into());
    let other = ThreadId("claimant".into());
    threads.create(&id, "before", "default", "operator").await.unwrap();
    let guard = store.lock_identity_write().await;
    let (rename, create, _) = tokio::join!(
        biased;
        threads.rename_checked(&id, "before", "after"),
        threads.create(&other, "after", "default", "operator"),
        async { tokio::task::yield_now().await; drop(guard); }
    );
    rename.unwrap();
    assert!(create.is_err());
    assert_eq!(threads.find_any_by_name("after").await.unwrap().unwrap().thread_id, id);
    assert_eq!(RoutingThreads::new(&store).find_by_name("after").await.unwrap().unwrap().thread_id, id);
}

#[tokio::test]
async fn split_store_preserves_bounded_per_recipient_delivery_error_without_requeueing() {
    let path = unique_store_path("delivery-error-projection");
    let message_id = MessageId("m_split_multi_recipient".into());
    let unknown_message_id = MessageId("m_split_unknown_reason".into());
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .expect("open split daemon store");
        let store = daemon.compatibility_store();

        for (agent_id, name, runtime_id) in [
            ("a_alpha_err", "alpha", "s_alpha_err"),
            ("a_beta_err", "beta", "s_beta_err"),
            ("a_gamma_err", "gamma", "s_gamma_err"),
        ] {
            Agents::new(&store)
                .create(NewAgent {
                    agent_id: agent_id.into(),
                    project: "default".into(),
                    name: Some(name.into()),
                    default_harness: Some("codex".into()),
                    role: None,
                    tier: Some("agent".into()),
                    owner: None,
                })
                .await
                .expect("create agent");
            AgentRuntimes::new(&store)
                .create(NewAgentRuntime {
                    runtime_id: runtime_id.into(),
                    agent_id: agent_id.into(),
                    harness: "codex".into(),
                    cwd: Some("/tmp".into()),
                    transport: Some("acp".into()),
                    presence: Some("online".into()),
                    active: true,
                })
                .await
                .expect("create runtime");
            Sessions::new(&store)
                .create(NewSession {
                    session_id: SessionId(runtime_id.into()),
                    name: Some(name.into()),
                    agent: Some("codex".into()),
                    kind: "agent".into(),
                    role: None,
                    tier: "agent".into(),
                    harness_session_id: None,
                    client_key: Some(format!("{name}-client")),
                    cwd: Some("/tmp".into()),
                    project: "default".into(),
                    transport: Some("acp".into()),
                })
                .await
                .expect("create live session");
            Sessions::new(&store)
                .set_agent_id(&SessionId(runtime_id.into()), agent_id)
                .await
                .expect("bind live session to agent");
        }

        for mid in [&message_id, &unknown_message_id] {
            Messages::new(&store)
                .insert(&Message {
                    id: mid.clone(),
                    project: ProjectId("default".into()),
                    from: "operator".into(),
                    scope: Scope::Dm,
                    thread: None,
                    topic: None,
                    body: "Original split-store message body".into(),
                    summary: None,
                    provenance: Provenance {
                        from: "operator".into(),
                        kind: Kind::Human,
                        locality: Default::default(),
                        access: None,
                        via: None,
                        node: None,
                        thread: None,
                        topic: None,
                        stamp: None,
                    },
                    created_at: 1000,
                    auto_reply: false,
                    relay: None,
                })
                .await
                .expect("insert transport message");
        }

        DeliveryObligations::new(daemon.identity())
            .insert_batch(&[
                NewDeliveryObligation {
                    message_id: message_id.0.clone(),
                    recipient_agent_id: "a_alpha_err".into(),
                    recipient_runtime_id: Some("s_alpha_err".into()),
                    payload_json: r#"{"body":"Original split-store message body"}"#.into(),
                    dedupe_key: "delivery:m_split_multi_recipient:a_alpha_err".into(),
                    attempt: 1,
                    state: "pending".into(),
                    created_at: 1000,
                },
                NewDeliveryObligation {
                    message_id: message_id.0.clone(),
                    recipient_agent_id: "a_beta_err".into(),
                    recipient_runtime_id: Some("s_beta_err".into()),
                    payload_json: r#"{"body":"Original split-store message body"}"#.into(),
                    dedupe_key: "delivery:m_split_multi_recipient:a_beta_err".into(),
                    attempt: 1,
                    state: "pending".into(),
                    created_at: 1000,
                },
                NewDeliveryObligation {
                    message_id: unknown_message_id.0.clone(),
                    recipient_agent_id: "a_gamma_err".into(),
                    recipient_runtime_id: Some("s_gamma_err".into()),
                    payload_json: r#"{"body":"Original split-store message body"}"#.into(),
                    dedupe_key: "delivery:m_split_unknown_reason:a_gamma_err".into(),
                    attempt: 1,
                    state: "pending".into(),
                    created_at: 1000,
                },
            ])
            .await
            .expect("insert delivery obligations");

        for (mid, runtime_id) in [
            (&message_id, "s_alpha_err"),
            (&message_id, "s_beta_err"),
            (&unknown_message_id, "s_gamma_err"),
        ] {
            Inbox::new(&store)
                .enqueue(mid, &SessionId(runtime_id.into()))
                .await
                .expect("enqueue in_flight row");
        }

        let long_reason = format!("socket\n\tclosed\x00unexpectedly {}", "z".repeat(400));
        let inbox = Inbox::new(&store);
        assert_eq!(
            inbox
                .mark_delivery_error(
                    &message_id,
                    &SessionId("s_alpha_err".into()),
                    "target_unreachable",
                    &long_reason,
                    None,
                )
                .await
                .expect("mark alpha error"),
            1
        );
        assert_eq!(
            inbox
                .mark_delivery_error(
                    &message_id,
                    &SessionId("s_beta_err".into()),
                    "provider_limit",
                    "quota exhausted for beta",
                    None,
                )
                .await
                .expect("mark beta error"),
            1
        );
        assert_eq!(
            inbox
                .mark_delivery_error(
                    &unknown_message_id,
                    &SessionId("s_gamma_err".into()),
                    "delivery_outcome_unknown",
                    "   ",
                    None,
                )
                .await
                .expect("mark gamma unknown"),
            1
        );
    }

    let reopened = DaemonStore::open(path.to_string_lossy().as_ref())
        .await
        .expect("reopen split daemon store");
    assert!(
        DeliveryObligations::new(reopened.identity())
            .pending()
            .await
            .expect("pending after errors")
            .is_empty(),
        "terminal delivery errors must not be treated as unsettled obligations on restart"
    );

    let mut rows = reopened
        .identity()
        .conn
        .query(
            "SELECT message_id, recipient_agent_id, state, error_json
             FROM core_shared_delivery_v1
             ORDER BY message_id, recipient_agent_id",
            (),
        )
        .await
        .expect("query core_shared_delivery_v1");
    let mut observed = Vec::new();
    while let Some(row) = rows.next().await.expect("delivery row") {
        observed.push((
            row.get::<String>(0).expect("message_id"),
            row.get::<String>(1).expect("recipient_agent_id"),
            row.get::<String>(2).expect("state"),
            row.get::<Option<String>>(3).expect("error_json"),
        ));
    }
    assert_eq!(observed.len(), 3);
    assert_eq!(observed[0].0, message_id.0);
    assert_eq!(observed[0].1, "a_alpha_err");
    assert_eq!(observed[0].2, "error");
    let alpha_json: serde_json::Value =
        serde_json::from_str(observed[0].3.as_deref().expect("alpha error_json"))
            .expect("valid alpha error json");
    let alpha_reason = alpha_json["reason"].as_str().expect("alpha reason");
    assert!(alpha_reason.starts_with("socket closed unexpectedly "));
    assert!(alpha_reason.chars().count() <= 300);
    assert!(!alpha_reason.chars().any(|c| c.is_control()));

    assert_eq!(observed[1].0, message_id.0);
    assert_eq!(observed[1].1, "a_beta_err");
    assert_eq!(observed[1].2, "error");
    let beta_json: serde_json::Value =
        serde_json::from_str(observed[1].3.as_deref().expect("beta error_json"))
            .expect("valid beta error json");
    assert_eq!(beta_json["code"], "provider_limit");
    assert_eq!(beta_json["reason"], "quota exhausted for beta");

    assert_eq!(observed[2].0, unknown_message_id.0);
    assert_eq!(observed[2].1, "a_gamma_err");
    assert_eq!(observed[2].2, "unknown");
    assert_eq!(observed[2].3, None);

    drop(rows);
    drop(reopened);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}
