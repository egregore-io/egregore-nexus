use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use nexus_contracts::headed_models::QueuedModelSwitchParams;
use nexus_harness_opencode::model_selection::{ModelSelection, NativeCatalog};
use serde_json::json;

fn controller() -> ModelSelection {
    let mut selection = ModelSelection::default();
    let catalog: NativeCatalog = serde_json::from_value(json!({
        "sessionId": "ses_owned",
        "options": [{
            "provider":"provider", "model":"model/version", "name":"Offered", "efforts":["high"]
        }]
    }))
    .unwrap();
    assert!(selection.set_catalog(catalog.options));
    selection
}

fn request(effort: &str) -> QueuedModelSwitchParams {
    QueuedModelSwitchParams {
        session_id: "s_nexus".into(),
        model_id: "provider/model/version".into(),
        effort: Some(effort.into()),
    }
}

#[test]
fn one_override_requires_the_exact_native_receipt_and_variant() {
    let mut control = controller();
    assert!(control
        .queue("binding", request("low"), Arc::new(|| Ok(())))
        .is_err());
    let queued = control
        .queue("binding", request("high"), Arc::new(|| Ok(())))
        .unwrap();
    assert_eq!(queued["modelSwitch"]["reason"], "waiting_for_next_turn");
    assert!(queued["modelSwitch"]["confirmed"].is_null());
    let selection = control.take("binding").unwrap();
    assert!(control.take("binding").is_none());
    assert_eq!(
        selection.native_override(),
        json!({
            "model":{"providerID":"provider", "modelID":"model/version"},
            "variant":"high"
        })
    );
    let event = json!({"sessionID":"ses_owned","parentID":"msg_prompt","id":"msg_response",
        "role":"assistant","providerID":"provider","modelID":"model/version","variant":"high",
        "finish":"stop"});
    assert!(selection.matches(&event, "ses_owned", "msg_prompt"));
    assert!(!selection.matches(&event, "ses_other", "msg_prompt"));
    assert!(!selection.matches(&event, "ses_owned", "msg_previous"));
    let mut mismatched = event.clone();
    mismatched["variant"] = json!("medium");
    assert!(!selection.matches(&mismatched, "ses_owned", "msg_prompt"));
    mismatched = event.clone();
    mismatched["error"] = json!({"message":"provider failed"});
    assert!(!selection.matches(&mismatched, "ses_owned", "msg_prompt"));
    control.confirm("binding", &selection, "ses_owned");
    let confirmed = control.facts("binding")["confirmed"].clone();
    assert_eq!(
        confirmed["requestId"],
        queued["modelSwitch"]["requested"]["requestId"]
    );
    assert_eq!(confirmed["source"], "opencode.native.message");
}

#[test]
fn revoked_request_is_never_applied_to_a_later_turn() {
    let mut control = controller();
    let revoked = Arc::new(AtomicBool::new(false));
    let state = revoked.clone();
    control
        .queue(
            "binding",
            request("high"),
            Arc::new(move || {
                if state.load(Ordering::Acquire) {
                    Err("authority_revoked")
                } else {
                    Ok(())
                }
            }),
        )
        .unwrap();
    revoked.store(true, Ordering::Release);
    assert!(control.take("binding").is_none());
    let facts = control.facts("binding");
    assert!(facts["sent"].is_null());
    assert!(facts["confirmed"].is_null());
    assert_eq!(facts["rejected"]["reason"], "authority_revoked");
}
