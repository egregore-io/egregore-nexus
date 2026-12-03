#![cfg(test)]

use super::*;

fn pending() -> (Arc<Bridge>, Arc<()>, AcpMessage) {
    let native = Arc::new(Mutex::new(
        super::super::session_config::NativeSessionState::default(),
    ));
    native.lock().unwrap().begin("owner");
    let bridge = Bridge::new(
        AcpBridgeLimits::default(),
        native,
        Arc::new(Mutex::new(
            crate::adapter::model_metadata::ModelMetadataCollector::new(None),
        )),
        "owner".into(),
        AcpNativeAuthPolicy::AgentMethods,
        Arc::new(Semaphore::new(1)),
    );
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"a13a6a35-cace-4304-a44f-5e7fe9d81041","method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#).unwrap();
    let error = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"a13a6a35-cace-4304-a44f-5e7fe9d81041","error":{"code":-32000,"message":"auth"}}"#).unwrap();
    let instance = Arc::new(());
    let bytes = bridge.reserve_write(request.raw_json(), false).unwrap();
    let slot = bridge.bootstrap_slot.clone().try_acquire_owned().unwrap();
    let mut state = bridge.state.lock().unwrap();
    let bootstrap = state.bootstrap.as_mut().unwrap();
    assert!(bootstrap.attempt());
    bootstrap.register(
        request,
        "owner".into(),
        Some("/tmp".into()),
        instance.clone(),
        slot,
        bytes,
    );
    drop(state);
    (bridge, instance, error)
}

fn candidate(bridge: &Bridge, error: &AcpMessage) {
    let bytes = bridge.reserve_write(error.raw_json(), false).unwrap();
    bridge
        .state
        .lock()
        .unwrap()
        .bootstrap
        .as_mut()
        .unwrap()
        .observe(error.clone(), bytes);
}

fn delivered_candidate(bridge: &Bridge, error: &AcpMessage) {
    candidate(bridge, error);
    let mut state = bridge.state.lock().unwrap();
    let bootstrap = state.bootstrap.as_mut().unwrap();
    assert!(bootstrap.needs_native_error_delivery(error.id().unwrap(), "session/new", "owner"));
    bootstrap.native_error_delivered();
}

#[test]
fn raw_candidate_requires_exact_request_instance_owner_and_original_id_then_engine_confirmation() {
    let (bridge, instance, error) = pending();
    {
        let state = bridge.state.lock().unwrap();
        let bootstrap = state.bootstrap.as_ref().unwrap();
        assert!(bootstrap.matches(&error, &instance, "owner"));
        assert!(!bootstrap.matches(&error, &Arc::new(()), "owner"));
        assert!(!bootstrap.matches(&error, &instance, "replacement"));
        let foreign = AcpMessage::parse(
            1,
            &error
                .raw_json()
                .replace("a13a6a35-cace-4304-a44f-5e7fe9d81041", "another-id"),
        )
        .unwrap();
        assert!(!bootstrap.matches(&foreign, &instance, "owner"));
    }
    delivered_candidate(&bridge, &error);
    assert!(
        matches!(
            bridge.native_bootstrap_state(),
            NativeBootstrapState::NotAwaitingAuthentication
        ),
        "raw error alone is not a completed engine waiter"
    );
    bridge.native_state.lock().unwrap().begin("replacement");
    bridge.confirm_bootstrap(&instance);
    assert!(matches!(
        bridge.native_bootstrap_state(),
        NativeBootstrapState::NotAwaitingAuthentication
    ));
    assert_eq!(
        bridge.bootstrap_slot.available_permits(),
        1,
        "stale ownership releases optional pending capture"
    );
}

#[test]
fn cancellation_and_all_retained_handle_clones_keep_precise_evidence_admission_ownership() {
    let (bridge, instance, error) = pending();
    candidate(&bridge, &error);
    let charged = bridge.bytes.available_permits();
    assert!(charged < bridge.limits.native_buffer_bytes);
    drop(Capture::new(&bridge, instance));
    assert_eq!(
        bridge.bytes.available_permits(),
        bridge.limits.native_buffer_bytes
    );
    assert_eq!(bridge.bootstrap_slot.available_permits(), 1);

    let (bridge, instance, error) = pending();
    delivered_candidate(&bridge, &error);
    let charged = bridge.bytes.available_permits();
    let guard = Capture::new(&bridge, instance);
    guard.confirm_native_error();
    let NativeBootstrapState::AwaitingAuthentication(held) = bridge.native_bootstrap_state() else {
        panic!("confirmed");
    };
    let clone = held.clone();
    drop(guard);
    bridge.disconnect();
    assert_eq!(bridge.bytes.available_permits(), charged);
    assert_eq!(bridge.bootstrap_slot.available_permits(), 0);
    drop(held);
    assert_eq!(bridge.bytes.available_permits(), charged);
    drop(clone);
    assert_eq!(
        bridge.bytes.available_permits(),
        bridge.limits.native_buffer_bytes
    );
    assert_eq!(bridge.bootstrap_slot.available_permits(), 1);
}

#[test]
fn raw_candidate_and_a_local_waiter_error_cannot_substitute_for_native_error_delivery() {
    let (bridge, instance, error) = pending();
    candidate(&bridge, &error);
    // The engine may enter its generic Err branch because the SDK oneshot
    // closed; without the exact native ResponseRouter receipt it must not
    // promote a raw candidate merely because some error was observed.
    bridge.confirm_bootstrap(&instance);
    assert!(matches!(
        bridge.native_bootstrap_state(),
        NativeBootstrapState::NotAwaitingAuthentication
    ));
}

#[test]
fn fatal_native_failure_retires_evidence_before_asynchronous_disconnect() {
    let (bridge, instance, error) = pending();
    delivered_candidate(&bridge, &error);
    bridge.confirm_bootstrap(&instance);
    assert!(matches!(
        bridge.native_bootstrap_state(),
        NativeBootstrapState::AwaitingAuthentication(_)
    ));
    bridge.native_failure("fixture EOF");
    assert!(matches!(
        bridge.native_bootstrap_state(),
        NativeBootstrapState::NotAwaitingAuthentication
    ));
}

#[test]
fn disconnect_retires_the_reported_live_connection_before_catalog_teardown() {
    let native = Arc::new(Mutex::new(
        super::super::session_config::NativeSessionState::default(),
    ));
    native.lock().unwrap().begin("owner");
    let bridge = Bridge::new(
        AcpBridgeLimits::default(),
        native.clone(),
        Arc::new(Mutex::new(
            crate::adapter::model_metadata::ModelMetadataCollector::new(None),
        )),
        "owner".into(),
        AcpNativeAuthPolicy::AgentMethods,
        Arc::new(Semaphore::new(1)),
    );
    assert_eq!(bridge.live_connection().as_deref(), Some("owner"));
    assert_eq!(native.lock().unwrap().live_connection(), Some("owner"));
    // run_connection resets the catalog only after process-group teardown completes.
    bridge.disconnect();
    assert_eq!(bridge.live_connection(), None);
    assert_eq!(
        native.lock().unwrap().live_connection(),
        None,
        "agent.acp.state must not report a dead connection while teardown is pending"
    );
    assert_eq!(native.lock().unwrap().owner, "owner", "catalog unchanged");
    native.lock().unwrap().begin("successor");
    assert_eq!(native.lock().unwrap().live_connection(), Some("successor"));
}
