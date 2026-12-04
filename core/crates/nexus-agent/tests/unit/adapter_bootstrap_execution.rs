#![cfg(test)]

use super::*;

fn evidence() -> (Arc<Bridge>, AcpAwaitingAuthentication) {
    let native = Arc::new(Mutex::new(
        crate::adapter::session_config::NativeSessionState::default(),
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
    let request = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":"old","method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#).unwrap();
    let error = AcpMessage::parse(
        1,
        r#"{"jsonrpc":"2.0","id":"old","error":{"code":-32000,"message":"auth"}}"#,
    )
    .unwrap();
    let instance = Arc::new(());
    let request_bytes = bridge.reserve_write(request.raw_json(), false).unwrap();
    let error_bytes = bridge.reserve_write(error.raw_json(), false).unwrap();
    let slot = bridge.bootstrap_slot.clone().try_acquire_owned().unwrap();
    {
        let mut state = bridge.state.lock().unwrap();
        let bootstrap = state.bootstrap.as_mut().unwrap();
        assert!(bootstrap.attempt());
        bootstrap.register(
            request,
            "owner".into(),
            Some("/tmp".into()),
            instance.clone(),
            slot,
            request_bytes,
        );
        bootstrap.observe(error, error_bytes);
        bootstrap.native_error_delivered();
        bootstrap.confirm(&instance, "owner");
    }
    let NativeBootstrapState::AwaitingAuthentication(proof) = bridge.native_bootstrap_state()
    else {
        panic!("proof")
    };
    (bridge, proof)
}

fn operation(bridge: &Bridge, kind: Kind) -> (Arc<()>, AcpMessage) {
    let method = if kind == Kind::Create {
        RESUME
    } else {
        "authenticate"
    };
    let params = if kind == Kind::Create {
        "{}"
    } else {
        r#"{"methodId":"native"}"#
    };
    let request = AcpMessage::parse(
        1,
        &format!(r#"{{"jsonrpc":"2.0","id":1e0,"method":"{method}","params":{params}}}"#),
    )
    .unwrap();
    let instance = Arc::new(());
    let bytes = bridge.reserve_write(request.raw_json(), false).unwrap();
    let public_bytes = Arc::new(Semaphore::new(request.raw_json().len()))
        .try_acquire_many_owned(request.raw_json().len() as u32)
        .unwrap();
    bridge
        .state
        .lock()
        .unwrap()
        .bootstrap
        .as_mut()
        .unwrap()
        .execution
        .operation = Some(Operation {
        key: r#""fresh""#.into(),
        instance: instance.clone(),
        kind,
        original: request,
        scope: Weak::new(),
        _bytes: bytes,
        _public_bytes: public_bytes,
    });
    let response = AcpMessage::parse(1, if kind == Kind::Create {
        r#"{"jsonrpc":"2.0","id":"fresh","result":{"sessionId":"private-root","_meta":{"exact":9007199254740993,"exp":1e0}}}"#
    } else { r#"{"jsonrpc":"2.0","id":"fresh","result":{}}"# }).unwrap();
    (instance, response)
}

#[test]
fn completion_keeps_each_retained_copy_and_global_slot_charged_through_take_and_retirement() {
    let (bridge, proof) = evidence();
    let proof_charge = bridge.limits.native_buffer_bytes - bridge.bytes.available_permits();
    assert_eq!(
        proof_charge,
        3 * (proof.0.request.raw_json().len() + proof.native_error().raw_json().len())
    );
    let (instance, response) = operation(&bridge, Kind::Create);
    {
        let mut state = bridge.state.lock().unwrap();
        bridge.bootstrap_response(&mut state, &response, &instance);
    }
    let completion_charge = 3 * (response.raw_json().len() + "private-root".len());
    assert_eq!(
        bridge.limits.native_buffer_bytes - bridge.bytes.available_permits(),
        proof_charge + completion_charge
    );
    let receipt = bridge
        .take_initial_launch_completion(&proof)
        .unwrap()
        .unwrap();
    assert!(receipt._response.raw_json().contains("9007199254740993"));
    assert!(receipt._response.raw_json().contains("1e0"));
    bridge.validate_initial_launch_completion(&receipt).unwrap();
    bridge.disconnect();
    assert!(bridge.validate_initial_launch_completion(&receipt).is_err());
    drop(proof);
    assert_eq!(bridge.bootstrap_slot.available_permits(), 0);
    assert_eq!(
        bridge.limits.native_buffer_bytes - bridge.bytes.available_permits(),
        proof_charge + completion_charge
    );
    drop(receipt);
    assert_eq!(bridge.bootstrap_slot.available_permits(), 1);
    assert_eq!(
        bridge.bytes.available_permits(),
        bridge.limits.native_buffer_bytes
    );
}

#[test]
fn correlation_instance_and_current_owner_are_both_required_before_auth_success() {
    let (bridge, proof) = evidence();
    let (instance, response) = operation(&bridge, Kind::Authenticate);
    let charged = bridge.bytes.available_permits();
    {
        let mut state = bridge.state.lock().unwrap();
        bridge.bootstrap_response(&mut state, &response, &Arc::new(()));
        assert!(state
            .bootstrap
            .as_ref()
            .unwrap()
            .execution
            .operation
            .is_some());
        assert_eq!(bridge.bytes.available_permits(), charged);
    }
    bridge.native_state.lock().unwrap().begin("replacement");
    {
        let mut state = bridge.state.lock().unwrap();
        bridge.bootstrap_response(&mut state, &response, &instance);
        assert_eq!(
            state.bootstrap.as_ref().unwrap().execution.phase,
            AcpBootstrapPhase::OutcomeUnknown
        );
    }
    assert!(bridge.bootstrap_phase(&proof).is_err());
}

#[test]
fn completion_retention_refusal_does_not_create_uncharged_receipt_or_success() {
    let (bridge, proof) = evidence();
    let (instance, response) = operation(&bridge, Kind::Create);
    let available = bridge.bytes.available_permits();
    let blocked = bridge
        .bytes
        .clone()
        .try_acquire_many_owned(available as u32)
        .unwrap();
    {
        let mut state = bridge.state.lock().unwrap();
        bridge.bootstrap_response(&mut state, &response, &instance);
    }
    assert_eq!(
        bridge.bootstrap_phase(&proof).unwrap(),
        AcpBootstrapPhase::OutcomeUnknown
    );
    assert!(bridge
        .take_initial_launch_completion(&proof)
        .unwrap()
        .is_none());
    drop(blocked);
    bridge.disconnect();
    drop(proof);
    assert_eq!(
        bridge.bytes.available_permits(),
        bridge.limits.native_buffer_bytes
    );
}
