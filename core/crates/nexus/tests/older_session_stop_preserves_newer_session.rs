//! T-254 regression test:
//! Stopping an OLDER session of an agent while a NEWER session of the same agent is active
//! must scope the `startup_revive_operator_stopped` tombstone strictly to the older `runtime_id`
//! and must NOT mark the newer active session offline or operator-stopped.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus::daemon::app::AppState;
use nexus_common::Config;
use nexus_contracts::{Caller, Locality, Presence, SessionId, Tier};
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, NewAgent, NewAgentRuntime, NewSession, Sessions,
};
use nexus_store::DaemonStore;

fn unique_db_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("nx-t254-{label}-{}-{nanos}.db", std::process::id()))
}

fn cleanup_db(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", path.display(), suffix));
        let _ = std::fs::remove_file(p);
    }
}

fn human_admin_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("s_human_admin".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

#[tokio::test]
async fn stopping_older_session_does_not_poison_newer_live_session() {
    let path = unique_db_path("older-stop");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());

    let agent_id = "a_t254_agent";
    let old_sid = SessionId("s_t254_old".into());
    let new_sid = SessionId("s_t254_new".into());

    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some("alpha".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();

    let mut cfg = Config::default();
    cfg.revive_on_startup = false;
    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &cfg, None);
    state.wait_for_runtime_identity_ready().await.unwrap();

    for (sid, name) in [(&old_sid, None), (&new_sid, Some("alpha".to_string()))] {
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: agent_id.into(),
                harness: "claude".into(),
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        let created_sid = Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                project: "default".into(),
                name,
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                client_key: None,
                agent: Some("claude".into()),
                harness_session_id: None,
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&created_sid, agent_id)
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&created_sid, Presence::Online)
            .await
            .unwrap();
    }

    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&new_sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online"),
        "precondition: newer session starts online"
    );

    // Stop the OLDER session while the NEWER session is still active.
    state
        .stop_agent_session(&human_admin_caller(), &old_sid)
        .await
        .expect("stopping older session succeeds");

    // Older session is offline and recorded as operator-stopped by its own runtime_id.
    let old_row = Sessions::new(&store)
        .find_by_session_id(&old_sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_row.presence.as_deref(), Some("offline"));

    // Newer session remains online and is NOT matched by operator-stopped!
    let new_row = Sessions::new(&store)
        .find_by_session_id(&new_sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(new_row.presence.as_deref(), Some("online"));

    let stopped = DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .unwrap();
    assert!(
        stopped.contains(&old_sid.0, agent_id),
        "older stopped runtime_id must still be marked operator-stopped"
    );
    assert!(
        !stopped.contains(&new_sid.0, agent_id),
        "newer live session of the same agent must NOT be marked operator-stopped"
    );

    // Now stopping the ONLY remaining active session (new_sid) records agent-scoped stop as usual.
    state
        .stop_agent_session(&human_admin_caller(), &new_sid)
        .await
        .expect("stopping active session succeeds");
    let stopped_after = DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .unwrap();
    assert!(stopped_after.contains(&new_sid.0, agent_id));

    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}
