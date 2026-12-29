use std::{fs, sync::Arc};

use libsql::params;
use nexus::cli::read_client::ReadClient;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{
    codes, Kind, MemberListRequest, Presence, RegisterRequest, SearchMode, SearchRequest,
    SendRequest, SendTarget, Tier,
};
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::repos::{
    AgentRuntimes, Agents, NativeThreadBindings, NewAgent, NewAgentRuntime, NewNativeThreadBinding,
    NewSession, Sessions,
};
use nexus_store::Store;
use std::path::PathBuf;

async fn state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn human(name: &str, client_key: &str) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: hid("other"),
        harness_session_id: format!("hs_{client_key}"),
        project: "default".into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier: Tier::Admin,
        kind: Some(Kind::Human),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

fn agent(
    name: &str,
    client_key: &str,
    harness: nexus_contracts::HarnessId,
    cwd: &str,
) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness,
        harness_session_id: format!("hs_{client_key}"),
        project: "default".into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier: Tier::Agent,
        kind: Some(Kind::Agent),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: Some(cwd.into()),
    }
}

fn write_claude_hooks(bridge_dir: &std::path::Path, body: &str) {
    fs::create_dir_all(bridge_dir).unwrap();
    fs::write(bridge_dir.join("hooks.jsonl"), body).unwrap();
}

#[tokio::test]
async fn read_client_renders_identity_roster_threads_topics_and_recall_from_store() {
    let state = state().await;
    let ben = state
        .identity
        .register(human("ben", "ck_ben"))
        .await
        .unwrap();
    state
        .identity
        .register(human("alpha", "ck_alpha"))
        .await
        .unwrap();
    let caller = state.identity.resolve("default", "ben").await.unwrap();

    state
        .bus
        .create_thread(
            &caller,
            nexus_contracts::CreateThreadRequest {
                name: "backend".into(),
                members: vec!["alpha".into()],
            },
        )
        .await
        .unwrap();
    state
        .bus
        .subscribe(
            &caller,
            nexus_contracts::SubscribeRequest {
                topic: "ci".into(),
                group: None,
            },
        )
        .await
        .unwrap();
    state
        .bus
        .send(
            &caller,
            SendRequest {
                to: SendTarget::dm_name("alpha"),
                summary: None,
                body: "store backed recall works".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "ben",
        "default",
        Some(ben.session_id.0.clone()),
        Some("ck_ben".into()),
        Tier::Admin,
    );

    assert_eq!(read.whoami().await.unwrap().name.as_deref(), Some("ben"));
    assert!(read
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: None,
        })
        .await
        .unwrap()
        .members
        .iter()
        .any(|member| member.name.as_deref() == Some("alpha")));
    assert!(read
        .threads()
        .await
        .unwrap()
        .threads
        .iter()
        .any(|thread| thread.name == "backend"));
    assert!(read
        .topics()
        .await
        .unwrap()
        .topics
        .iter()
        .any(|topic| topic.topic == "ci"));
    assert!(read
        .history(nexus_contracts::HistoryRequest {
            thread: None,
            with: Some("alpha".into()),
            topic: None,
            limit: Some(10),
            before: None,
        })
        .await
        .unwrap()
        .entries
        .iter()
        .any(|entry| entry.body == "store backed recall works"));
    assert!(read
        .search(SearchRequest {
            query: "recall".into(),
            mode: SearchMode::Fts,
            limit: Some(10),
            thread: None,
            with: Some("alpha".into()),
            since: None,
        })
        .await
        .unwrap()
        .hits
        .iter()
        .any(|hit| hit.snippet.contains("recall")));
}

#[tokio::test]
async fn read_client_members_uses_an_explicit_project_metadata_filter() {
    let state = state().await;
    let registered = state
        .identity
        .register(RegisterRequest {
            project: "v015-lab".into(),
            ..agent("v015-codex", "ck_v015", hid("codex"), "/work/v015")
        })
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let request: MemberListRequest = serde_json::from_value(serde_json::json!({
        "project": "v015-lab",
        "includeOffline": true,
    }))
    .unwrap();

    let members = read.members(request).await.unwrap();

    assert_eq!(members.members.len(), 1);
    assert_eq!(members.members[0].agent_id, registered.agent_id);
    assert_eq!(members.members[0].name.as_deref(), Some("v015-codex"));
}

#[tokio::test]
async fn read_client_members_without_a_filter_returns_the_global_directory() {
    let state = state().await;
    let registered = state
        .identity
        .register(RegisterRequest {
            project: "v015-lab".into(),
            ..agent("v015-codex", "ck_v015", hid("codex"), "/work/v015")
        })
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let members = read
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: None,
        })
        .await
        .unwrap();

    assert_eq!(members.members.len(), 1);
    assert_eq!(members.members[0].agent_id, registered.agent_id);
}

#[tokio::test]
async fn read_client_members_prefers_the_session_agent_id_over_a_reused_stale_name() {
    let state = state().await;
    let registered = state
        .identity
        .register(agent(
            "stale-name",
            "ck_stable",
            hid("codex"),
            "/work/stable",
        ))
        .await
        .unwrap();
    let stable_agent_id = registered.agent_id.clone().unwrap();
    Agents::new(&state.store)
        .rename(&stable_agent_id.0, "current-name")
        .await
        .unwrap();
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_reused_name_owner".into(),
            project: "other".into(),
            name: Some("stale-name".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let members = read
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: None,
        })
        .await
        .unwrap();
    let member = members
        .members
        .iter()
        .find(|member| member.session_id == registered.session_id)
        .expect("stable session remains in the directory");

    assert_eq!(member.agent_id, Some(stable_agent_id));
}

#[tokio::test]
async fn read_client_fetches_full_message_body_by_id() {
    let state = state().await;
    let ben = state
        .identity
        .register(human("ben", "ck_ben"))
        .await
        .unwrap();
    state
        .identity
        .register(human("alpha", "ck_alpha"))
        .await
        .unwrap();
    let caller = state.identity.resolve("default", "ben").await.unwrap();
    let ack = state
        .bus
        .send(
            &caller,
            SendRequest {
                to: SendTarget::dm_name("alpha"),
                summary: Some("long".into()),
                body: "this is the full message body that the drain view may truncate".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "ben",
        "default",
        Some(ben.session_id.0.clone()),
        Some("ck_ben".into()),
        Tier::Admin,
    );

    let message = read.message(&ack.message_id.0).await.unwrap();
    assert_eq!(
        message.body,
        "this is the full message body that the drain view may truncate"
    );
}

#[tokio::test]
async fn read_client_preserves_local_operator_whoami_without_session_row() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        store,
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let who = read.whoami().await.unwrap();
    assert_eq!(who.name.as_deref(), Some("operator"));
    assert_eq!(who.session_id.0, "local-operator");
    assert_eq!(who.tier, Tier::Admin);
}

#[tokio::test]
async fn read_client_whoami_and_caller_prefer_the_session_agent_id_over_a_reused_name() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let agents = Agents::new(&store);
    for (agent_id, name) in [("a_correct", "current-name"), ("a_wrong", "reused-name")] {
        agents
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
            .unwrap();
    }
    let sessions = Sessions::new(&store);
    let authenticated_session = nexus_contracts::SessionId("s_authenticated".into());
    sessions
        .create(NewSession {
            session_id: authenticated_session.clone(),
            name: Some("reused-name".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_authenticated".into()),
            cwd: None,
            project: "drifted-metadata".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    sessions
        .set_agent_id(&authenticated_session, "a_correct")
        .await
        .unwrap();
    for (runtime_id, agent_id) in [("rt_correct", "a_correct"), ("rt_wrong", "a_wrong")] {
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: runtime_id.into(),
                agent_id: agent_id.into(),
                harness: "codex".into(),
                cwd: None,
                transport: Some("codex-appserver".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
    }
    store
        .conn
        .execute(
            "INSERT INTO subscriptions (topic, subscriber_session, cursor, subscribed_at) \
             VALUES ('stable-caller', 'rt_correct', 0, 1)",
            (),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO messages (message_id, from_name, kind, topic, body, project, created_at) \
             VALUES ('m_stable_caller', 'sender', 'topic', 'stable-caller', \
                     'stable caller reached its subscription', 'drifted-metadata', 1)",
            (),
        )
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        store,
        "reused-name",
        "stale-caller-project",
        Some(authenticated_session.0.clone()),
        Some("ck_authenticated".into()),
        Tier::Agent,
    );

    let who = read.whoami().await.unwrap();
    assert_eq!(
        who.agent_id,
        Some(nexus_contracts::AgentId("a_correct".into()))
    );
    let history = read
        .history(nexus_contracts::HistoryRequest {
            thread: None,
            with: None,
            topic: Some("stable-caller".into()),
            limit: Some(10),
            before: None,
        })
        .await
        .unwrap();
    assert_eq!(
        history.entries.len(),
        1,
        "caller reconstruction must use rt_correct"
    );
    assert_eq!(
        history.entries[0].body,
        "stable caller reached its subscription"
    );
}

#[tokio::test]
async fn read_client_rejects_an_ambiguous_fossil_name_for_whoami_and_caller() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    store
        .identity_conn()
        .execute("DROP INDEX idx_agents_name_unique", ())
        .await
        .unwrap();
    for (agent_id, project) in [("a_fossil_one", "one"), ("a_fossil_two", "two")] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: agent_id.into(),
                project: project.into(),
                name: Some("fossil".into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
    }
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_fossil".into()),
            name: Some("fossil".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_fossil".into()),
            cwd: None,
            project: "transport-metadata".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        store,
        "fossil",
        "different-caller-metadata",
        Some("s_fossil".into()),
        Some("ck_fossil".into()),
        Tier::Agent,
    );

    let who_error = read.whoami().await.unwrap_err();
    assert_eq!(who_error.code, codes::INVALID_PARAMS);
    let caller_error = read
        .history(nexus_contracts::HistoryRequest {
            thread: None,
            with: None,
            topic: None,
            limit: Some(10),
            before: None,
        })
        .await
        .unwrap_err();
    assert_eq!(caller_error.code, codes::INVALID_PARAMS);
}

#[tokio::test]
async fn read_client_no_key_caller_resolves_a_unique_session_across_project_metadata() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_global_fossil".into()),
            name: Some("global-fossil".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "stored-metadata".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        store,
        "global-fossil",
        "stale-caller-metadata",
        None,
        None,
        Tier::Agent,
    );

    let who = read.whoami().await.unwrap();
    assert_eq!(who.session_id.0, "s_global_fossil");
    assert_eq!(who.project, "stored-metadata");
}

#[tokio::test]
async fn read_client_no_key_caller_rejects_ambiguous_fossil_sessions() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    store
        .conn
        .execute("DROP INDEX idx_sessions_name", ())
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, agent, kind, tier, project, created_at) VALUES \
             ('s_ambiguous_one', 'ambiguous-fossil', 'codex', 'agent', 'agent', 'one', 1), \
             ('s_ambiguous_two', 'ambiguous-fossil', 'codex', 'agent', 'agent', 'two', 2)",
            (),
        )
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        store,
        "ambiguous-fossil",
        "one",
        None,
        None,
        Tier::Agent,
    );

    let error = read.whoami().await.unwrap_err();
    assert_eq!(error.code, codes::INVALID_PARAMS);
}

#[tokio::test]
async fn read_client_members_rejects_an_ambiguous_agent_fallback_for_an_idless_session() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    store
        .identity_conn()
        .execute("DROP INDEX idx_agents_name_unique", ())
        .await
        .unwrap();
    for (agent_id, project) in [("a_member_one", "one"), ("a_member_two", "two")] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: agent_id.into(),
                project: project.into(),
                name: Some("ambiguous-member".into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
    }
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_ambiguous_member".into()),
            name: Some("ambiguous-member".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "transport".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        store,
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let error = read
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: Some(true),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, codes::INVALID_PARAMS);
}

#[tokio::test]
async fn read_client_rejects_bad_key_instead_of_falling_back_to_name() {
    let state = state().await;
    state
        .identity
        .register(agent("remy", "ck_real_remy", hid("claude"), "/repo"))
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "remy",
        "default",
        None,
        Some("ck_wrong_remy".into()),
        Tier::Agent,
    );

    let error = read.whoami().await.unwrap_err();
    assert_eq!(error.code, codes::NOT_FOUND);
    assert!(error.message.contains("caller not registered"));
}

#[tokio::test]
async fn read_client_resolves_raw_pty_descriptor_when_endpoint_manifest_exists() {
    // De-tmux (#22) conformance: a transport=pty row whose session has a live terminal endpoint
    // manifest attaches through the socket terminal client, not tmux.
    let dir = std::env::temp_dir().join(format!("nexus-manifest-rc-{}", std::process::id()));
    let dir_s = dir.display().to_string();
    let _env = nexus::cli::ambient::TestEnvGuard::new(&[(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        Some(dir_s.as_str()),
    )]);

    let state = state().await;
    let sender_agent_behavior = state
        .identity
        .register(human("sender_agent", "ck_alpha_raw"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_agent_behavior.session_id, "pty")
        .await
        .unwrap();
    let manifest_path = nexus::daemon::terminal_socket::terminal_endpoint_manifest_path(
        &sender_agent_behavior.session_id,
    );
    std::fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
    std::fs::write(
        &manifest_path,
        format!(
            r#"{{"session_id":"{}","path":"/tmp/nexus-terminal-test.sock","token":"tok"}}"#,
            sender_agent_behavior.session_id.0
        ),
    )
    .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let descriptor = read
        .pty_attach_descriptor_for_session(&sender_agent_behavior.session_id)
        .await
        .unwrap();
    assert_eq!(descriptor.backend, "mux");
    assert_eq!(descriptor.argv[0], "nexus");
    assert_eq!(descriptor.argv[1], "terminal-client");
    assert_eq!(descriptor.argv[2], sender_agent_behavior.session_id.0);
    assert!(descriptor.liveness_argv.is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn read_client_resolves_backend_neutral_pty_attach_descriptor_from_store() {
    let state = state().await;
    let ben = state
        .identity
        .register(human("ben", "ck_ben"))
        .await
        .unwrap();
    let codex = state
        .identity
        .register(human("codex", "ck_codex"))
        .await
        .unwrap();
    let opencode = state
        .identity
        .register(human("opencode", "ck_opencode"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&ben.session_id, "pty")
        .await
        .unwrap();
    sessions
        .set_transport(&codex.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .set_transport(&opencode.session_id, "opencode-plugin")
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    for (name, session) in [
        ("ben", &ben.session_id),
        ("codex", &codex.session_id),
        ("opencode", &opencode.session_id),
    ] {
        let descriptor = read.pty_attach_descriptor(name).await.unwrap();
        let by_target_session = read.pty_attach_descriptor(&session.0).await.unwrap();
        let by_session = read
            .pty_attach_descriptor_for_session(session)
            .await
            .unwrap();

        assert_eq!(descriptor, by_session);
        assert_eq!(by_target_session, by_session);
        assert_eq!(descriptor.backend, "mux");
        assert_eq!(descriptor.argv[0], "nexus");
        assert_eq!(descriptor.argv[1], "terminal-client");
        assert_eq!(descriptor.argv[2], session.0);
        assert!(descriptor.liveness_argv.is_none());
    }
}

#[tokio::test]
async fn read_client_prefers_explicit_session_id_over_matching_name_for_attach() {
    let state = state().await;
    let target = state
        .identity
        .register(human("target", "ck_target"))
        .await
        .unwrap();
    let shadow_name = target.session_id.0.clone();
    let shadow = state
        .identity
        .register(human(&shadow_name, "ck_shadow"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&target.session_id, "pty")
        .await
        .unwrap();
    sessions
        .set_transport(&shadow.session_id, "pty")
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let descriptor = read
        .pty_attach_descriptor(&target.session_id.0)
        .await
        .unwrap();

    assert_eq!(descriptor.backend, "mux");
    assert_eq!(descriptor.argv[2], target.session_id.0);
    assert_ne!(descriptor.argv[2], shadow.session_id.0);
}

#[tokio::test]
async fn read_client_resolves_attach_name_to_the_stable_agents_active_runtime() {
    let state = state().await;
    let registered = state
        .identity
        .register(agent("codex", "ck_codex", hid("codex"), "/work/old"))
        .await
        .unwrap();
    let agent_id = registered.agent_id.unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "acp")
        .await
        .unwrap();

    let active_session = nexus_contracts::SessionId("s_active_codex_runtime".into());
    sessions
        .create(NewSession {
            session_id: active_session.clone(),
            name: None,
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("codex-active-thread".into()),
            client_key: Some("ck_codex_active_runtime".into()),
            cwd: Some("/work/active".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    sessions
        .set_agent_id(&active_session, &agent_id.0)
        .await
        .unwrap();
    AgentRuntimes::new(&state.store)
        .create(NewAgentRuntime {
            runtime_id: active_session.0.clone(),
            agent_id: agent_id.0,
            harness: "codex".into(),
            cwd: Some("/work/active".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let descriptor = read.pty_attach_descriptor("codex").await.unwrap();

    assert_eq!(descriptor.session_id, active_session);
    assert_eq!(descriptor.backend, "mux");
    assert_eq!(descriptor.argv[1], "terminal-client");
    assert_eq!(descriptor.argv[2], descriptor.session_id.0);
}

#[tokio::test]
async fn read_client_attach_routes_a_globally_unique_agent_across_project_metadata() {
    let state = state().await;
    let registered = state
        .identity
        .register(RegisterRequest {
            project: "other".into(),
            ..agent("cross-project", "ck_cross", hid("claude"), "/work/cross")
        })
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "pty")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&registered.session_id, "claude-cross-thread")
        .await
        .unwrap();
    sessions
        .set_presence(&registered.session_id, Presence::Offline)
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "caller",
        "default",
        Some("s_caller".into()),
        Some("ck_caller".into()),
        Tier::Agent,
    );

    let plan = read.attach_revive_plan("cross-project").await.unwrap();

    assert_eq!(plan.session_id, registered.session_id);
    assert_eq!(plan.spawn.project.as_deref(), Some("other"));
}

#[tokio::test]
async fn read_client_agent_reads_prefer_an_exact_id_over_an_id_shaped_alias() {
    let state = state().await;
    let target = state
        .identity
        .register(agent(
            "stable-read-target",
            "ck_stable_read_target",
            hid("codex"),
            "/work/target",
        ))
        .await
        .unwrap();
    let target_agent_id = target.agent_id.expect("target agent id");
    let alias = state
        .identity
        .register(agent(
            &target_agent_id.0,
            "ck_id_shaped_alias",
            hid("claude"),
            "/work/alias",
        ))
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "different-project-metadata",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let shown = read.agent_show(&target_agent_id.0).await.unwrap();
    let runtimes = read.agent_runtimes(&target_agent_id.0, true).await.unwrap();

    assert_eq!(shown.agent.agent_id, target_agent_id);
    assert_eq!(runtimes.agent_id, shown.agent.agent_id);
    assert_ne!(
        shown.agent.agent_id,
        alias.agent_id.expect("alias agent id")
    );
}

#[tokio::test]
async fn read_client_agent_reads_preserve_an_unowned_id_shaped_alias() {
    let state = state().await;
    let alias = state
        .identity
        .register(agent(
            "a_read_alias_only",
            "ck_read_alias_only",
            hid("codex"),
            "/work/alias-only",
        ))
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "different-project-metadata",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let shown = read.agent_show("a_read_alias_only").await.unwrap();
    let runtimes = read
        .agent_runtimes("a_read_alias_only", true)
        .await
        .unwrap();

    assert_eq!(
        shown.agent.agent_id,
        alias.agent_id.expect("alias agent id")
    );
    assert_eq!(runtimes.agent_id, shown.agent.agent_id);
}

#[tokio::test]
async fn read_client_attach_and_revive_preserve_an_unowned_id_shaped_alias() {
    let state = state().await;
    let alias = state
        .identity
        .register(agent(
            "a_attach_alias_only",
            "ck_attach_alias_only",
            hid("claude"),
            "/work/attach-alias",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&alias.session_id, "pty")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&alias.session_id, "claude-attach-alias-thread")
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "different-project-metadata",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let descriptor = read
        .pty_attach_descriptor("a_attach_alias_only")
        .await
        .unwrap();
    assert_eq!(descriptor.session_id, alias.session_id);

    AgentRuntimes::new(&state.store)
        .stop(&alias.session_id.0)
        .await
        .unwrap();
    sessions
        .set_presence(&alias.session_id, Presence::Offline)
        .await
        .unwrap();
    let plan = read
        .attach_revive_plan("a_attach_alias_only")
        .await
        .unwrap();
    assert_eq!(plan.session_id, alias.session_id);
    assert_eq!(plan.spawn.project.as_deref(), Some("default"));
}

#[tokio::test]
async fn read_client_attach_and_revive_prefer_an_exact_id_over_an_id_shaped_alias() {
    let state = state().await;
    let target = state
        .identity
        .register(agent(
            "stable-attach-target",
            "ck_stable_attach_target",
            hid("claude"),
            "/work/stable-attach",
        ))
        .await
        .unwrap();
    let target_agent_id = target.agent_id.clone().expect("target agent id");
    let alias = state
        .identity
        .register(agent(
            &target_agent_id.0,
            "ck_attach_collision_alias",
            hid("claude"),
            "/work/collision-alias",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    for (session, native_id) in [
        (&target.session_id, "claude-stable-thread"),
        (&alias.session_id, "claude-alias-thread"),
    ] {
        sessions.set_transport(session, "pty").await.unwrap();
        sessions
            .set_harness_session_id(session, native_id)
            .await
            .unwrap();
    }
    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "different-project-metadata",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let descriptor = read
        .pty_attach_descriptor(&target_agent_id.0)
        .await
        .unwrap();
    assert_eq!(descriptor.session_id, target.session_id);
    assert_ne!(descriptor.session_id, alias.session_id);

    AgentRuntimes::new(&state.store)
        .stop(&target.session_id.0)
        .await
        .unwrap();
    sessions
        .set_presence(&target.session_id, Presence::Offline)
        .await
        .unwrap();
    let plan = read.attach_revive_plan(&target_agent_id.0).await.unwrap();
    assert_eq!(plan.session_id, target.session_id);
    assert_ne!(plan.session_id, alias.session_id);
}

#[tokio::test]
async fn read_client_native_resume_rejects_an_ambiguous_idless_agent_alias() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    store
        .identity_conn()
        .execute("DROP INDEX idx_agents_name_unique", ())
        .await
        .unwrap();
    for (agent_id, project) in [("a_resume_one", "one"), ("a_resume_two", "two")] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: agent_id.into(),
                project: project.into(),
                name: Some("ambiguous-resume".into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
    }
    let session_id = nexus_contracts::SessionId("s_ambiguous_resume".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("ambiguous-resume".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: Some("/work/ambiguous".into()),
            project: "one".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    NativeThreadBindings::new(&store)
        .claim(NewNativeThreadBinding {
            provider: "codex".into(),
            kind: "harness".into(),
            native_thread_id: "native-resume-one".into(),
            agent_id: "a_resume_one".into(),
            project: "one".into(),
            runtime_id: Some(session_id.0.clone()),
        })
        .await
        .unwrap();
    let read = ReadClient::from_store_with_caller_for_tests(
        store,
        "operator",
        "one",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    let error = read.attach_revive_plan(&session_id.0).await.unwrap_err();

    assert_eq!(error.code, codes::INVALID_PARAMS);
    assert!(error.message.contains("ambiguous"));
}

#[tokio::test]
async fn read_client_prefers_codex_sidecar_tmux_attach_target() {
    let state = state().await;
    let codex = state
        .identity
        .register(agent("codex", "ck_codex", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_transport(&codex.session_id, "codex-appserver")
        .await
        .unwrap();

    let sidecar = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&state.store);
    sidecar
        .upsert_launch(nexus_harness_codex::storage::CodexRuntimeLaunch {
            runtime_id: codex.session_id.clone(),
            codex_thread_id: None,
            codex_home: PathBuf::from("/tmp/codex-home"),
            app_server_sock: PathBuf::from("/tmp/codex.sock"),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .unwrap();
    sidecar
        .set_tmux(
            &codex.session_id,
            Some("/tmp/nexus-explicit-tmux.sock"),
            "nexus-explicit-session",
        )
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let descriptor = read.pty_attach_descriptor("codex").await.unwrap();

    assert_eq!(descriptor.backend, "mux");
    assert_eq!(descriptor.argv[1], "terminal-client");
    assert_eq!(descriptor.argv[2], codex.session_id.0);
    assert!(descriptor.liveness_argv.is_none());
}

#[tokio::test]
async fn read_client_prefers_codex_raw_terminal_manifest_over_sidecar_tmux() {
    let state = state().await;
    let codex = state
        .identity
        .register(agent("codex", "ck_codex", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_transport(&codex.session_id, "codex-appserver")
        .await
        .unwrap();

    let sidecar = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&state.store);
    sidecar
        .upsert_launch(nexus_harness_codex::storage::CodexRuntimeLaunch {
            runtime_id: codex.session_id.clone(),
            codex_thread_id: None,
            codex_home: PathBuf::from("/tmp/codex-home"),
            app_server_sock: PathBuf::from("/tmp/codex.sock"),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .unwrap();
    sidecar
        .set_tmux(
            &codex.session_id,
            Some("/tmp/nexus-explicit-tmux.sock"),
            "nexus-explicit-session",
        )
        .await
        .unwrap();

    let dir = std::env::temp_dir().join(format!(
        "nexus-store-read-client-attach-{}",
        codex.session_id.0
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let dir_s = dir.display().to_string();
    let _env = nexus::cli::ambient::TestEnvGuard::new(&[(
        "NEXUS_TERMINAL_MANIFEST_DIR",
        Some(dir_s.as_str()),
    )]);
    let manifest_path =
        nexus::daemon::terminal_socket::terminal_endpoint_manifest_path(&codex.session_id);
    std::fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
    std::fs::write(
        &manifest_path,
        format!(
            r#"{{"session_id":"{}","path":"/tmp/nexus-terminal-test.sock","token":"tok"}}"#,
            codex.session_id.0
        ),
    )
    .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let descriptor = read.pty_attach_descriptor("codex").await.unwrap();

    assert_eq!(descriptor.backend, "mux");
    assert_eq!(descriptor.argv[1], "terminal-client");
    assert_eq!(descriptor.argv[2], codex.session_id.0);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn read_client_rejects_non_headed_runtime_for_attach_descriptor() {
    let state = state().await;
    let ben = state
        .identity
        .register(human("ben", "ck_ben"))
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_transport(&ben.session_id, "acp")
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let err = read.pty_attach_descriptor("ben").await.unwrap_err();

    assert_eq!(err.code, codes::INVALID_PARAMS);
}

#[tokio::test]
async fn read_client_builds_claude_revive_plan_from_dead_headed_row() {
    let state = state().await;
    let sender_a = state
        .identity
        .register(agent(
            "harbor",
            "ck_harbor",
            hid("claude"),
            "/work/egregore",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_a.session_id, "pty")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&sender_a.session_id, "claude-session-1")
        .await
        .unwrap();
    sessions
        .set_presence(&sender_a.session_id, Presence::Offline)
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("harbor").await.unwrap();
    let plan_by_session = read
        .attach_revive_plan(&sender_a.session_id.0)
        .await
        .unwrap();

    assert_eq!(plan.name, "harbor");
    assert_eq!(plan_by_session, plan);
    assert_eq!(plan.spawn.kind, hid("claude"));
    assert_eq!(plan.spawn.name.as_deref(), Some("harbor"));
    assert_eq!(plan.spawn.project.as_deref(), Some("default"));
    assert_eq!(plan.spawn.cwd.as_deref(), Some("/work/egregore"));
    assert_eq!(plan.spawn.resume, None);
    assert_eq!(plan.spawn.harness_args, ["--resume", "claude-session-1"]);
    assert_eq!(
        plan.spawn.backend.as_deref(),
        Some("pty"),
        "attach revive must preserve the raw-PTY launch default instead of falling through to tmux"
    );
    assert!(!plan.spawn.headless);
}

#[tokio::test]
async fn read_client_harvests_missing_claude_resume_id_before_revive_failure() {
    let state = state().await;
    let tmp = tempfile::tempdir().unwrap();
    let bridge_dir = tmp.path().join("claude-sessions/s_harbor/bridge");
    let sender_a = state
        .identity
        .register(agent(
            "harbor",
            "ck_harbor",
            hid("claude"),
            "/work/egregore",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_a.session_id, "pty")
        .await
        .unwrap();
    sessions
        .clear_harness_session_id(&sender_a.session_id)
        .await
        .unwrap();
    sessions
        .set_presence(&sender_a.session_id, Presence::Offline)
        .await
        .unwrap();
    ClaudeRuntimeStateRepo::new(&state.store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: sender_a.session_id.clone(),
            bridge_dir: bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: PathBuf::from("/work/egregore"),
            transcript_path: None,
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    write_claude_hooks(
        &bridge_dir,
        r#"{"event":"SessionStart","payload":{"session_id":"claude-native-inline","transcript_path":"/tmp/claude-inline.jsonl"}}"#,
    );

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("harbor").await.unwrap();
    let state = ClaudeRuntimeStateRepo::new(&state.store)
        .find_by_runtime_id(&sender_a.session_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(plan.spawn.kind, hid("claude"));
    assert_eq!(
        plan.spawn.harness_args,
        ["--resume", "claude-native-inline"]
    );
    assert_eq!(
        state.claude_session_id.as_deref(),
        Some("claude-native-inline")
    );
    assert_eq!(
        state.transcript_path,
        Some(PathBuf::from("/tmp/claude-inline.jsonl"))
    );
}

#[tokio::test]
async fn read_client_refuses_ambiguous_claude_resume_harvest_before_revive() {
    let state = state().await;
    let tmp = tempfile::tempdir().unwrap();
    let bridge_dir = tmp.path().join("claude-sessions/s_harbor/bridge");
    let sender_a = state
        .identity
        .register(agent(
            "harbor",
            "ck_harbor",
            hid("claude"),
            "/work/egregore",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_a.session_id, "pty")
        .await
        .unwrap();
    sessions
        .clear_harness_session_id(&sender_a.session_id)
        .await
        .unwrap();
    sessions
        .set_presence(&sender_a.session_id, Presence::Offline)
        .await
        .unwrap();
    ClaudeRuntimeStateRepo::new(&state.store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: sender_a.session_id.clone(),
            bridge_dir: bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: PathBuf::from("/work/egregore"),
            transcript_path: None,
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    // Two Claude ids and no SessionStart to order them: nothing says which one harbor is.
    write_claude_hooks(
        &bridge_dir,
        "\
{\"event\":\"Stop\",\"payload\":{\"session_id\":\"claude-native-a\"}}\n\
{\"event\":\"Stop\",\"payload\":{\"session_id\":\"claude-native-b\"}}\n",
    );

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let err = read.attach_revive_plan("harbor").await.unwrap_err();
    let state = ClaudeRuntimeStateRepo::new(&state.store)
        .find_by_runtime_id(&sender_a.session_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(
        err.message.contains("multiple Claude session ids"),
        "ambiguous bridge log must fail closed with a one-line revive truth: {}",
        err.message
    );
    assert!(state.claude_session_id.is_none());
}

#[tokio::test]
async fn read_client_does_not_treat_duplicate_claude_resume_hint_as_identity_conflict() {
    let state = state().await;
    let clara = state
        .identity
        .register(agent("clara", "ck_clara", hid("claude"), "/work/lens"))
        .await
        .unwrap();
    let reviewer_agent = state
        .identity
        .register(agent("anvil", "ck_anvil", hid("claude"), "/work/lens"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    for session_id in [&clara.session_id, &reviewer_agent.session_id] {
        sessions.set_transport(session_id, "pty").await.unwrap();
        sessions.clear_harness_session_id(session_id).await.unwrap();
        sessions
            .set_presence(session_id, Presence::Offline)
            .await
            .unwrap();
        ClaudeRuntimeStateRepo::new(&state.store)
            .upsert_launch(ClaudeRuntimeLaunch {
                runtime_id: session_id.clone(),
                bridge_dir: PathBuf::from(format!("/tmp/{}/bridge", session_id.0)),
                claude_session_id: None,
                launch_cwd: PathBuf::from("/work/lens"),
                transcript_path: None,
                bridge_pid: None,
                hook_pids_json: None,
            })
            .await
            .unwrap();
    }
    state
        .store
        .conn
        .execute(
            "UPDATE claude_runtime_state
             SET claude_session_id = ?1
             WHERE runtime_id IN (?2, ?3)",
            params![
                "claude-native-duplicate",
                clara.session_id.0,
                reviewer_agent.session_id.0,
            ],
        )
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("clara").await.unwrap();

    assert_eq!(plan.spawn.kind, hid("claude"));
    assert_eq!(
        plan.spawn.harness_args,
        ["--resume", "claude-native-duplicate"],
        "Claude's native id remains an opaque best-effort resume hint"
    );
}

#[tokio::test]
async fn read_client_uses_codex_resume_key_for_revive_plan() {
    let state = state().await;
    let rex = state
        .identity
        .register(agent("rex", "ck_rex", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&rex.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&rex.session_id, "codex-thread-7")
        .await
        .unwrap();
    sessions
        .set_presence(&rex.session_id, Presence::Offline)
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("rex").await.unwrap();

    assert_eq!(plan.spawn.kind, hid("codex"));
    assert_eq!(plan.spawn.resume.as_deref(), Some("codex-thread-7"));
    assert!(plan.spawn.harness_args.is_empty());
}

#[tokio::test]
async fn read_client_rejects_codex_revive_when_harness_session_id_is_nexus_session_id() {
    let state = state().await;
    let sender_b = state
        .identity
        .register(agent("osprey", "ck_osprey", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_b.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&sender_b.session_id, &sender_b.session_id.0)
        .await
        .unwrap();
    sessions
        .set_presence(&sender_b.session_id, Presence::Offline)
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let err = read.attach_revive_plan("osprey").await.unwrap_err();

    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(
        err.message.contains("stored thread id"),
        "Codex attach must fail closed instead of using a Nexus session id as a native thread id: {}",
        err.message
    );
}

#[tokio::test]
async fn read_client_uses_codex_sidecar_thread_for_revive_plan() {
    let state = state().await;
    let rex = state
        .identity
        .register(agent("rex", "ck_rex", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&rex.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .clear_harness_session_id(&rex.session_id)
        .await
        .unwrap();
    sessions
        .set_presence(&rex.session_id, Presence::Offline)
        .await
        .unwrap();
    let codex_state = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&state.store);
    codex_state
        .upsert_launch(nexus_harness_codex::storage::CodexRuntimeLaunch {
            runtime_id: rex.session_id.clone(),
            codex_thread_id: None,
            codex_home: PathBuf::from("/tmp/codex-home"),
            app_server_sock: PathBuf::from("/tmp/codex.sock"),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .unwrap();
    codex_state
        .set_thread(&rex.session_id, "codex-thread-sidecar", None)
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("rex").await.unwrap();

    assert_eq!(plan.spawn.kind, hid("codex"));
    assert_eq!(plan.spawn.resume.as_deref(), Some("codex-thread-sidecar"));
    assert!(plan.spawn.harness_args.is_empty());
}

#[tokio::test]
async fn read_client_prefers_codex_sidecar_thread_over_contaminated_harness_session_id() {
    let state = state().await;
    let sender_b = state
        .identity
        .register(agent("osprey", "ck_osprey", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_b.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&sender_b.session_id, &sender_b.session_id.0)
        .await
        .unwrap();
    sessions
        .set_presence(&sender_b.session_id, Presence::Offline)
        .await
        .unwrap();
    let codex_state = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&state.store);
    codex_state
        .upsert_launch(nexus_harness_codex::storage::CodexRuntimeLaunch {
            runtime_id: sender_b.session_id.clone(),
            codex_thread_id: None,
            codex_home: PathBuf::from("/tmp/codex-home"),
            app_server_sock: PathBuf::from("/tmp/codex.sock"),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .unwrap();
    codex_state
        .set_thread(&sender_b.session_id, "codex-thread-real", None)
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("osprey").await.unwrap();

    assert_eq!(plan.spawn.kind, hid("codex"));
    assert_eq!(plan.spawn.resume.as_deref(), Some("codex-thread-real"));
    assert!(plan.spawn.harness_args.is_empty());
}

#[tokio::test]
async fn read_client_prefers_identity_owned_codex_thread_over_sidecar_thread() {
    let state = state().await;
    let rex = state
        .identity
        .register(agent("rex", "ck_rex", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    let agent_id = rex.agent_id.as_ref().expect("agent id").0.clone();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&rex.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .clear_harness_session_id(&rex.session_id)
        .await
        .unwrap();
    sessions
        .set_presence(&rex.session_id, Presence::Offline)
        .await
        .unwrap();
    let codex_state = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&state.store);
    codex_state
        .upsert_launch(nexus_harness_codex::storage::CodexRuntimeLaunch {
            runtime_id: rex.session_id.clone(),
            codex_thread_id: None,
            codex_home: PathBuf::from("/tmp/codex-home"),
            app_server_sock: PathBuf::from("/tmp/codex.sock"),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .unwrap();
    codex_state
        .set_thread(&rex.session_id, "codex-thread-sidecar", None)
        .await
        .unwrap();
    NativeThreadBindings::new(&state.store)
        .mark_released_for_runtime("codex", &rex.session_id.0)
        .await
        .unwrap();
    NativeThreadBindings::new(&state.store)
        .claim(NewNativeThreadBinding {
            provider: "codex".into(),
            kind: "harness".into(),
            native_thread_id: "codex-thread-identity".into(),
            agent_id,
            project: "default".into(),
            runtime_id: Some(rex.session_id.0.clone()),
        })
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("rex").await.unwrap();

    assert_eq!(plan.spawn.kind, hid("codex"));
    assert_eq!(plan.spawn.resume.as_deref(), Some("codex-thread-identity"));
    assert!(plan.spawn.harness_args.is_empty());
}

#[tokio::test]
async fn read_client_uses_native_opencode_session_for_revive_plan() {
    let state = state().await;
    let sender_agent = state
        .identity
        .register(agent(
            "alpha",
            "ck_alpha",
            hid("opencode"),
            "/work/opencode",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_agent.session_id, "opencode-plugin")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&sender_agent.session_id, "ses_opencode_1")
        .await
        .unwrap();
    sessions
        .set_presence(&sender_agent.session_id, Presence::Offline)
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("alpha").await.unwrap();

    assert_eq!(plan.spawn.kind, hid("opencode"));
    assert_eq!(plan.spawn.harness_args, ["-s", "ses_opencode_1"]);
}

#[tokio::test]
async fn read_client_uses_native_hermes_session_for_revive_plan() {
    let state = state().await;
    let sender_agent = state
        .identity
        .register(agent("alpha", "ck_alpha", hid("hermes"), "/work/hermes"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_agent.session_id, "pty")
        .await
        .unwrap();
    sessions
        .clear_harness_session_id(&sender_agent.session_id)
        .await
        .unwrap();
    sessions
        .set_presence(&sender_agent.session_id, Presence::Offline)
        .await
        .unwrap();
    nexus::daemon::hermes_native_forwarder::HermesRuntimeStateRepo::new(&state.store)
        .upsert_launch(
            nexus::daemon::hermes_native_forwarder::HermesRuntimeLaunch {
                runtime_id: sender_agent.session_id.clone(),
                hermes_db_path: PathBuf::from("/tmp/hermes/state.db"),
                hermes_session_id: Some("hermes-session-9".into()),
                launch_cwd: PathBuf::from("/work/hermes"),
                acp_child_pid: None,
                viewer_backend: "pty".into(),
            },
        )
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("alpha").await.unwrap();

    assert_eq!(plan.spawn.kind, hid("hermes"));
    assert_eq!(plan.spawn.harness_args, ["--session", "hermes-session-9"]);
}

#[tokio::test]
async fn read_client_builds_claude_revive_plan_from_acp_row() {
    let state = state().await;
    let sender_agent = state
        .identity
        .register(agent("alpha", "ck_alpha", hid("claude"), "/work/acp"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&sender_agent.session_id, "acp")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&sender_agent.session_id, "claude-acp-session-1")
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let plan = read.attach_revive_plan("alpha").await.unwrap();

    assert_eq!(plan.name, "alpha");
    assert_eq!(plan.spawn.kind, hid("claude"));
    assert_eq!(plan.spawn.name.as_deref(), Some("alpha"));
    assert_eq!(plan.spawn.cwd.as_deref(), Some("/work/acp"));
    assert_eq!(plan.spawn.resume, None);
    assert_eq!(
        plan.spawn.harness_args,
        ["--resume", "claude-acp-session-1"]
    );
    assert!(!plan.spawn.headless);
}

#[tokio::test]
async fn read_client_does_not_build_headed_revive_plan_for_non_claude_acp_row() {
    let state = state().await;
    let rex = state
        .identity
        .register(agent("rex", "ck_rex", hid("codex"), "/work/acp"))
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_transport(&rex.session_id, "acp")
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );
    let err = read.attach_revive_plan("rex").await.unwrap_err();

    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(err.message.contains("headed"));
}

#[tokio::test]
async fn members_hides_dead_agents_unless_include_dead() {
    let state = state().await;
    let zed = state
        .identity
        .register(agent("zed", "ck_zed", hid("claude"), "/tmp"))
        .await
        .unwrap();
    let agent_id = zed.agent_id.expect("registered agent id");
    nexus_store::repos::Agents::new(&state.store)
        .mark_dead(&agent_id.0, "revive_exhausted")
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "zed",
        "default",
        Some(zed.session_id.0.clone()),
        Some("ck_zed".into()),
        Tier::Admin,
    );

    // Default roster (even with offline rows) excludes the dead agent...
    let default_view = read
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: None,
        })
        .await
        .unwrap();
    assert!(
        !default_view
            .members
            .iter()
            .any(|m| m.name.as_deref() == Some("zed")),
        "dead agent must leave the default roster"
    );

    // ...and the audit view names it, with lifecycle + reason.
    let audit_view = read
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: Some(true),
        })
        .await
        .unwrap();
    let row = audit_view
        .members
        .iter()
        .find(|m| m.name.as_deref() == Some("zed"))
        .expect("audit view includes the dead agent");
    assert_eq!(row.lifecycle_state.as_deref(), Some("dead"));
    assert_eq!(row.dead_reason.as_deref(), Some("revive_exhausted"));
}

#[tokio::test]
async fn read_client_attach_and_revive_resolve_agent_names_case_insensitively() {
    let state = state().await;
    let codex_agent = state
        .identity
        .register(agent("Timber", "ck_timber", hid("codex"), "/work/timber"))
        .await
        .unwrap();
    let aria = state
        .identity
        .register(agent("Aria", "ck_aria", hid("codex"), "/work/aria"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&codex_agent.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&codex_agent.session_id, "codex-thread-timber")
        .await
        .unwrap();
    sessions
        .set_transport(&aria.session_id, "acp")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&aria.session_id, "codex-acp-aria")
        .await
        .unwrap();

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    for query in ["timber", "TIMBER", "Timber"] {
        let descriptor = read.pty_attach_descriptor(query).await.unwrap();
        assert_eq!(descriptor.session_id, codex_agent.session_id);
        assert_eq!(descriptor.backend, "mux");
        assert_eq!(descriptor.argv[2], codex_agent.session_id.0);
    }

    AgentRuntimes::new(&state.store)
        .stop(&codex_agent.session_id.0)
        .await
        .unwrap();
    sessions
        .set_presence(&codex_agent.session_id, Presence::Offline)
        .await
        .unwrap();

    let attach_plan = read.attach_revive_plan("timber").await.unwrap();
    assert_eq!(attach_plan.session_id, codex_agent.session_id);
    assert_eq!(attach_plan.name, "Timber");
    assert_eq!(attach_plan.spawn.name.as_deref(), Some("Timber"));
    assert_eq!(
        attach_plan.spawn.resume.as_deref(),
        Some("codex-thread-timber")
    );

    let resume_headed = read.resume_revive_plan("TIMBER").await.unwrap();
    assert_eq!(resume_headed.session_id, codex_agent.session_id);
    assert_eq!(resume_headed.name, "Timber");
    assert_eq!(resume_headed.spawn.name.as_deref(), Some("Timber"));

    AgentRuntimes::new(&state.store)
        .stop(&aria.session_id.0)
        .await
        .unwrap();
    sessions
        .set_presence(&aria.session_id, Presence::Offline)
        .await
        .unwrap();

    let resume_acp = read.resume_revive_plan("aria").await.unwrap();
    assert_eq!(resume_acp.session_id, aria.session_id);
    assert_eq!(resume_acp.name, "Aria");
    assert_eq!(resume_acp.spawn.name.as_deref(), Some("Aria"));
    assert!(resume_acp.spawn.headless);
    assert_eq!(resume_acp.spawn.backend.as_deref(), Some("acp"));
}

#[tokio::test]
async fn read_client_attach_exact_case_wins_and_ambiguous_case_fails_closed() {
    let state = state().await;
    let upper = state
        .identity
        .register(agent(
            "Timber",
            "ck_timber_upper",
            hid("codex"),
            "/work/upper",
        ))
        .await
        .unwrap();
    let lower = state
        .identity
        .register(agent(
            "timber",
            "ck_timber_lower",
            hid("codex"),
            "/work/lower",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    for (session_id, thread_id) in [
        (&upper.session_id, "codex-thread-upper"),
        (&lower.session_id, "codex-thread-lower"),
    ] {
        sessions
            .set_transport(session_id, "codex-appserver")
            .await
            .unwrap();
        sessions
            .set_harness_session_id(session_id, thread_id)
            .await
            .unwrap();
    }

    let read = ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    );

    assert_eq!(
        read.pty_attach_descriptor("Timber")
            .await
            .unwrap()
            .session_id,
        upper.session_id
    );
    assert_eq!(
        read.pty_attach_descriptor("timber")
            .await
            .unwrap()
            .session_id,
        lower.session_id
    );

    let err_desc = read.pty_attach_descriptor("TIMBER").await.unwrap_err();
    assert_eq!(err_desc.code, codes::INVALID_PARAMS);

    let err_attach = read.attach_revive_plan("TIMBER").await.unwrap_err();
    assert_eq!(err_attach.code, codes::INVALID_PARAMS);

    let err_resume = read.resume_revive_plan("TIMBER").await.unwrap_err();
    assert_eq!(err_resume.code, codes::INVALID_PARAMS);
}

/// A validated [`nexus_contracts::HarnessId`] from a literal (panics on invalid — test-only).
fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}
