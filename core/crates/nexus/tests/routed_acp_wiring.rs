//! Bounded production composition guard, paired with routed_acp_sessions runtime tests.
//! No production test-only accessor or test-layout allowlist increase is required.

#[test]
fn production_headed_live_port_is_routed_instead_of_bypassing_to_raw_agent() {
    let source = include_str!("../src/daemon/app.rs");
    let (head, rest) = source
        .split_once("pub fn wire_pty_with_gateway_stream(")
        .expect("actual production headed constructor");
    let _ = head;
    let (assembly, shared) = rest
        .split_once("/// The shared assembly of")
        .expect("end of headed constructor");
    let construction = assembly
        .find("let acp_sessions = Arc::new(")
        .expect("live protocol uses the independently routed existing owners");
    // The routed port is mounted by the shared assembly before any clone captures state.
    let handoff = assembly
        .find("Some(acp_sessions),")
        .expect("headed constructor hands the routed port to the shared assembly");
    assert!(construction < handoff);
    assert!(assembly[construction..handoff].contains("supervisor.transport()"));
    assert!(assembly[construction..handoff].contains("agent_svc.clone()"));
    assert!(assembly.contains(
        "move |session| priority.is_bound(session) || priority.is_app_server_live(session)"
    ));
    let compact: String = assembly.split_whitespace().collect();
    assert!(
        compact.contains(".acp_session_port_from_setting(headed_acp_setting.as_deref())"),
        "production injects the honest default-denied Codex owner"
    );
    assert!(assembly.contains("std::env::var(\"NEXUS_ACP_HEADED_CODEX\")"));
    assert!(assembly.contains("Err(_) => panic!(\"NEXUS_ACP_HEADED_CODEX must be valid UTF-8\")"));
    assert!(assembly[construction..handoff].contains(".with_priority_port("));
    assert!(
        !assembly.contains("CodexAcpSessionPort::with_unattended_policy"),
        "no implicit unattended authority from native approval mode or caller metadata"
    );
    // The harness-neutral headed bridge is a fixed trusted startup grant (default deny), fed only
    // by the existing agent.update projection; never a client or launch override.
    assert!(assembly.contains("std::env::var(super::headed_acp::SETTING)"));
    assert!(assembly.contains("HeadedAcpPolicy::from_setting(value.as_deref())"));
    assert!(assembly[construction..handoff]
        .contains(".with_headed_terminal(headed_terminal_acp, gateway_stream_publisher)"));
    assert!(assembly[construction..handoff]
        .contains(".with_headed_requests_slot(headed_acp_requests.clone())"));
    assert!(source
        .contains("slot.set(broker.clone() as Arc<dyn super::headed_acp::HeadedRequestPort>)"));
    // Shared assembly: a supplied routed port replaces the headless-only default, and the
    // raw agent is only the fallback when no routed port was supplied.
    let routed = shared
        .find("if let Some(routed_acp) = acp_sessions {")
        .expect("shared assembly installs a supplied routed port");
    let fallback = shared
        .find("} else if let Some(agent) = &agent_concrete {")
        .expect("raw agent is only the no-routed-port fallback");
    let installed = shared
        .find("state.acp_sessions = routed_acp;")
        .expect("routed port replaces the headless-only default");
    assert!(routed < installed && installed < fallback);
}
