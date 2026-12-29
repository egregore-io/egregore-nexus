//! T-1234: the daemon decides through the same permission table as the Gateway
//! (gateway/src/server/permissions/actions.json).

use nexus_contracts::enums::Tier;
use nexus_contracts::ports::Caller;
use nexus_contracts::SessionId;
use nexus_identity::permissions::{actions, authorize};

fn caller(tier: Tier) -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("s_test".into()),
        name: "test".into(),
        project: "default".into(),
        tier,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

#[test]
fn the_daemon_reads_the_shared_table() {
    let names: Vec<&str> = actions().map(|(name, _)| name).collect();
    for expected in [
        "admin",
        "agent.admin",
        "source.manage",
        "thread.write",
        "message.reach",
        "message.send",
    ] {
        assert!(
            names.contains(&expected),
            "{expected} missing from {names:?}"
        );
    }
}

#[test]
fn admin_passes_every_action() {
    for (name, _) in actions() {
        assert!(authorize(&caller(Tier::Admin), name).is_ok(), "{name}");
    }
}

#[test]
fn agent_passes_agent_tier_actions_only() {
    let agent = caller(Tier::Agent);
    assert!(authorize(&agent, "message.send").is_ok());
    for name in [
        "admin",
        "agent.admin",
        "source.manage",
        "thread.write",
        "message.reach",
    ] {
        assert!(authorize(&agent, name).is_err(), "{name}");
    }
}

#[test]
fn system_has_the_users_reach_and_no_admin_action() {
    let system = caller(Tier::System);
    for name in ["message.send", "thread.write", "message.reach"] {
        assert!(authorize(&system, name).is_ok(), "{name}");
    }
    for name in [
        "admin",
        "agent.admin",
        "source.manage",
        "agent.lifecycle",
        "agent.launch",
    ] {
        assert!(authorize(&system, name).is_err(), "{name}");
    }
}

#[test]
fn an_unknown_action_is_refused() {
    assert!(authorize(&caller(Tier::Admin), "no.such.action").is_err());
}
