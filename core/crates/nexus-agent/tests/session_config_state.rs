#[path = "../src/adapter/session_config.rs"]
mod session_config;
use serde_json::json;
use session_config::{NativeOpenKind, NativeSessionState, PendingNativeOpen};

#[test]
fn boolean_admission_is_exact_initialize_owned_acp_and_never_inferred_from_catalog() {
    let catalog = json!({"sessionId":"primary","configOptions":[{"id":"toggle","type":"boolean","currentValue":false}]});
    let params = json!({"sessionId":"primary","configId":"toggle","type":"boolean","value":false});
    for (owner, opted, version) in [
        ("owner", false, Some(1)),
        ("foreign", true, Some(1)),
        ("owner", true, None),
        ("owner", true, Some(2)),
    ] {
        let mut state = NativeSessionState::default();
        state.begin("owner");
        state.admit_initialize(owner, opted);
        state.session = Some(catalog.clone());
        state.initialize = version.map(|version| json!({"protocolVersion":version}));
        assert!(state
            .validate("session/set_config_option", &params)
            .is_err());
    }
    let mut state = NativeSessionState::default();
    state.begin("owner");
    assert!(!state.has_boolean_options());
    state.admit_initialize("owner", true);
    state.initialize = Some(json!({"protocolVersion":1}));
    state.session = Some(catalog.clone());
    assert!(state.has_boolean_options());
    for value in [false, true] {
        let mut request = params.clone();
        request["value"] = json!(value);
        state
            .validate("session/set_config_option", &request)
            .unwrap();
    }
    state.session.as_mut().unwrap()["configOptions"][0]["currentValue"] = json!("false");
    assert!(state
        .validate("session/set_config_option", &params)
        .is_err());
    state.begin("replacement");
    state.initialize = Some(json!({"protocolVersion":1}));
    state.session = Some(catalog);
    state.admit_initialize("replacement", true); // Read/late call cannot upgrade a completed bootstrap.
    assert!(state
        .validate("session/set_config_option", &params)
        .is_err());
}

#[test]
fn replacement_discards_foreign_connections_sessions_and_old_responses() {
    let mut state = NativeSessionState::default();
    state.begin("connection-a");
    state.initialize = Some(json!({"_meta":{"old":true}}));
    state.session =
        Some(json!({"sessionId":"session-a","configOptions":[],"models":{"currentModelId":"old"}}));
    state.begin("connection-b");
    assert!(state.initialize.is_none());
    assert!(state.session.is_none());
    state.session = Some(
        json!({"sessionId":"session-b","configOptions":[],"modes":{"currentModeId":"ask","availableModes":[]}}),
    );
    state.pending = Some((json!(5), None));
    state.response(
        "connection-a",
        &json!(5),
        &json!({"configOptions":["foreign"]}),
    );
    let before = state.snapshot();
    for (owner, session) in [("connection-a", "session-b"), ("connection-b", "session-a")] {
        state.update(owner,&json!({"sessionId":session,"update":{"sessionUpdate":"config_option_update","configOptions":["foreign"]}}));
        state.update(owner,&json!({"sessionId":session,"update":{"sessionUpdate":"current_mode_update","currentModeId":"foreign"}}));
    }
    assert_eq!(state.snapshot(), before);
    assert_eq!(state.take_response(json!({})), json!({}));
    state.close("connection-a");
    assert_eq!(state.snapshot(), before);
    state.close("connection-b");
    assert!(state.session.is_none());
}

#[test]
fn matching_full_update_preserves_order_groups_metadata_and_optional_category() {
    let mut state = NativeSessionState::default();
    state.begin("connection");
    state.session = Some(
        json!({"sessionId":"session","configOptions":[],"modes":{"currentModeId":"ask","availableModes":[]}}),
    );
    let options = json!([
        {"id":"custom","name":"Custom","type":"select","currentValue":"c","options":[{"group":"g","name":"Group","options":[{"value":"c","name":"C","_meta":{"x":1}}]}],"_meta":{"arbitrary":[1,2]}},
        {"id":"model","name":"Model","category":"model","type":"select","currentValue":"m","options":[]}
    ]);
    state.update("connection",&json!({"sessionId":"session","update":{"sessionUpdate":"config_option_update","configOptions":options}}));
    assert_eq!(state.session.as_ref().unwrap()["configOptions"], options);
    state.update("connection",&json!({"sessionId":"session","update":{"sessionUpdate":"current_mode_update","currentModeId":"code"}}));
    assert_eq!(
        state.session.as_ref().unwrap()["modes"]["currentModeId"],
        "code"
    );
}

#[test]
fn absent_and_empty_catalogs_remain_distinct_without_hardcoded_models() {
    let mut state = NativeSessionState::default();
    state.begin("connection");
    state.session = Some(json!({"sessionId":"session"}));
    assert_eq!(state.methods(), vec!["session/cancel"]);
    assert!(state.snapshot()["session"].get("configOptions").is_none());
    state.session = Some(json!({"sessionId":"session","configOptions":[]}));
    assert_eq!(
        state.methods(),
        vec!["session/cancel", "session/set_config_option"]
    );
    assert_eq!(state.snapshot()["session"]["configOptions"], json!([]));
}

#[test]
fn config_setter_response_cannot_overwrite_a_later_wire_update() {
    let mut state = NativeSessionState::default();
    state.begin("connection");
    state.session = Some(json!({"sessionId":"session","configOptions":[]}));
    state.pending = Some((json!(2), None));
    state.register_config("connection", &json!(2), &json!("session"));
    state.response(
        "connection",
        &json!(2),
        &json!({"configOptions":[{"id":"earlier"}]}),
    );
    state.update("connection",&json!({"sessionId":"session","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"later"}]}}));
    assert_eq!(
        state.take_response(json!({})),
        json!({"configOptions":[{"id":"earlier"}]})
    );
    assert_eq!(
        state.session.unwrap()["configOptions"],
        json!([{"id":"later"}])
    );
}

#[test]
fn new_response_installs_native_binding_before_immediately_following_updates() {
    let mut state = NativeSessionState::default();
    state.begin("connection");
    state.register_open("connection", json!(7), NativeOpenKind::New);
    let raw = json!({"sessionId":"new-root","configOptions":[{"id":"initial"}],"modes":{"currentModeId":"ask","availableModes":[]}});
    state.response("connection", &json!(7), &raw);
    assert_eq!(state.session,Some(raw.clone()),"the receive hook must install the correlated open response before notifying the waiting caller");
    state.update("connection",&json!({"sessionId":"new-root","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"latest"}]}}));
    state.update("connection",&json!({"sessionId":"new-root","update":{"sessionUpdate":"current_mode_update","currentModeId":"code"}}));
    assert_eq!(
        state.take_response(json!({})),
        raw,
        "native response itself remains unchanged"
    );
    assert_eq!(
        state.session.as_ref().unwrap()["configOptions"],
        json!([{"id":"latest"}])
    );
    assert_eq!(
        state.session.as_ref().unwrap()["modes"]["currentModeId"],
        "code"
    );
}

#[test]
fn load_response_installs_exact_requested_root_without_overwriting_later_updates() {
    for previous_root in [None, Some("root"), Some("previous")] {
        let mut state = NativeSessionState::default();
        state.begin("connection");
        state.session = previous_root.map(|root| json!({"sessionId":root,"configOptions":[]}));
        state.register_open("connection", json!(8), NativeOpenKind::Load("root".into()));
        let raw = json!({"configOptions":[{"id":"initial"}],"modes":{"currentModeId":"ask","availableModes":[]},"_meta":{"load":true}});
        state.response("connection", &json!(8), &raw);
        assert_eq!(state.session.as_ref().unwrap()["sessionId"], "root");
        assert_eq!(
            state.session.as_ref().unwrap()["configOptions"],
            raw["configOptions"]
        );
        state.update("connection",&json!({"sessionId":"root","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"latest"}]}}));
        state.update("connection",&json!({"sessionId":"root","update":{"sessionUpdate":"current_mode_update","currentModeId":"code"}}));
        assert_eq!(
            state.take_response(json!({})),
            raw,
            "load response itself must not gain a fabricated sessionId"
        );
        assert_eq!(
            state.session.as_ref().unwrap()["configOptions"],
            json!([{"id":"latest"}])
        );
        assert_eq!(
            state.session.as_ref().unwrap()["modes"]["currentModeId"],
            "code"
        );
    }
}

#[test]
fn abandoned_and_foreign_connection_open_responses_cannot_install_a_catalog() {
    use std::sync::{Arc, Mutex};
    let state = Arc::new(Mutex::new(NativeSessionState::default()));
    state.lock().unwrap().begin("connection");
    state.lock().unwrap().session = Some(json!({"sessionId":"old","configOptions":[]}));
    let guard = PendingNativeOpen::new(
        state.clone(),
        "connection".into(),
        json!(9),
        NativeOpenKind::Load("root".into()),
    );
    drop(guard);
    let before = state.lock().unwrap().snapshot();
    state.lock().unwrap().response(
        "connection",
        &json!(9),
        &json!({"configOptions":[{"id":"abandoned"}]}),
    );
    assert_eq!(state.lock().unwrap().snapshot(), before);
    let old_guard = PendingNativeOpen::new(
        state.clone(),
        "connection".into(),
        json!(10),
        NativeOpenKind::New,
    );
    state.lock().unwrap().begin("replacement");
    state.lock().unwrap().register_open(
        "replacement",
        json!(11),
        NativeOpenKind::Load("current".into()),
    );
    state.lock().unwrap().response(
        "connection",
        &json!(10),
        &json!({"sessionId":"stale","configOptions":[]}),
    );
    drop(old_guard);
    assert!(state.lock().unwrap().session.is_none());
    state
        .lock()
        .unwrap()
        .response("replacement", &json!(11), &json!({"configOptions":[]}));
    assert_eq!(
        state.lock().unwrap().session.as_ref().unwrap()["sessionId"],
        "current"
    );
}

#[test]
fn correlated_foreign_load_root_is_not_rebound_to_the_requested_root() {
    let mut state = NativeSessionState::default();
    state.begin("connection");
    state.register_open("connection", json!(12), NativeOpenKind::Load("root".into()));
    let raw = json!({"sessionId":"foreign","configOptions":[{"id":"foreign"}]});
    state.response("connection", &json!(12), &raw);
    assert!(state.session.is_none());
    assert_eq!(state.take_response(json!({})), raw);
    assert!(state.methods().is_empty());
}

#[test]
fn native_setter_validation_uses_only_actual_select_and_mode_ids() {
    let mut state = NativeSessionState::default();
    state.begin("owner");
    state.session = Some(
        json!({"sessionId":"primary","configOptions":[{"id":"custom","type":"select","options":[{"group":"group","name":"Group","options":[{"value":"\u{03bb}","name":"Unicode"},{"value":"","name":"Empty"}]}]}],"modes":{"currentModeId":"ask","availableModes":[{"id":"ask","name":"Ask"}]}}),
    );
    for value in [json!("λ"), json!("")] {
        state
            .validate(
                "session/set_config_option",
                &json!({"sessionId":"primary","configId":"custom","value":value}),
            )
            .unwrap();
    }
    for value in [json!(false), json!("false"), json!(null), json!(2)] {
        assert!(state
            .validate(
                "session/set_config_option",
                &json!({"sessionId":"primary","configId":"custom","value":value})
            )
            .is_err());
    }
    state
        .validate(
            "session/set_mode",
            &json!({"sessionId":"primary","modeId":"ask"}),
        )
        .unwrap();
    assert!(state
        .validate(
            "session/set_mode",
            &json!({"sessionId":"primary","modeId":"missing"})
        )
        .is_err());
}

#[test]
fn concurrent_setter_results_are_exact_root_scoped_and_removed_on_error() {
    let mut state = NativeSessionState::default();
    state.begin("owner");
    state.session = Some(json!({"sessionId":"primary","configOptions":[]}));
    for id in [1, 2, 3] {
        state.register_config("owner", &json!(id), &json!("primary"));
    }
    let _ = state.config_response(
        "foreign-owner",
        &json!(1),
        Some(&json!({"configOptions":["foreign"]})),
    );
    let _ = state.config_response(
        "owner",
        &json!(2),
        Some(&json!({"configOptions":["second"]})),
    );
    let _ = state.config_response(
        "owner",
        &json!(1),
        Some(&json!({"configOptions":["first-later"]})),
    );
    assert_eq!(
        state.session.as_ref().unwrap()["configOptions"],
        json!(["first-later"])
    );
    let _ = state.config_response("owner", &json!(3), None);
    let before = state.snapshot();
    let _ = state.config_response(
        "owner",
        &json!(3),
        Some(&json!({"configOptions":["duplicate-after-error"]})),
    );
    assert_eq!(state.snapshot(), before);
    state.register_config("owner", &json!(4), &json!("primary"));
    state.session = Some(json!({"sessionId":"replacement","configOptions":[]}));
    let replacement = state.snapshot();
    let _ = state.config_response(
        "owner",
        &json!(4),
        Some(&json!({"configOptions":["stale-root"]})),
    );
    assert_eq!(state.snapshot(), replacement);
    state.register_config("owner", &json!(5), &json!("replacement"));
    state.retire_configs("owner");
    let _ = state.config_response(
        "owner",
        &json!(5),
        Some(&json!({"configOptions":["after-retire"]})),
    );
    assert_eq!(state.snapshot(), replacement);
}
