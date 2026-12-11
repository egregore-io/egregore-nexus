use nexus_contracts::{ProxyErrorCode, ProxyPluginStatus, ProxyStatusRequest};

#[test]
fn proxy_discovery_golden_distinguishes_absent_unavailable_and_ready() {
    let rows: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../fixtures/proxy.discovery.json")).unwrap();
    for (index, row) in rows.iter().enumerate() {
        let typed: ProxyPluginStatus = serde_json::from_value(row.clone()).unwrap();
        assert_eq!(typed.is_ready(), index == 2);
        assert_eq!(serde_json::to_value(typed).unwrap(), *row);
        let mut unknown_version = row.clone();
        unknown_version["schemaVersion"] = 2.into();
        assert!(serde_json::from_value::<ProxyPluginStatus>(unknown_version).is_err());
        let mut extra = row.clone();
        extra["controlSecret"] = "not a public field".into();
        assert!(serde_json::from_value::<ProxyPluginStatus>(extra).is_err());
    }
    assert_eq!(
        ProxyErrorCode::ProxyNotInstalled.to_string(),
        "proxy_not_installed"
    );
    assert!(serde_json::from_value::<ProxyStatusRequest>(
        serde_json::json!({"pluginId":"egregore.proxy","start":true})
    )
    .is_err());
}

#[test]
fn registration_golden_is_closed_versioned_and_never_carries_key_bytes() {
    let wire: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/proxy.registration.json")).unwrap();
    let request: nexus_contracts::RegisterPlugin =
        serde_json::from_value(wire["request"].clone()).unwrap();
    request.validate().unwrap();
    assert_eq!(serde_json::to_value(&request).unwrap(), wire["request"]);
    let receipt: nexus_contracts::PluginRegistration =
        serde_json::from_value(wire["receipt"].clone()).unwrap();
    assert_eq!(serde_json::to_value(receipt).unwrap(), wire["receipt"]);
    let mut extra = wire["request"].clone();
    extra["controlKey"] = "not accepted".into();
    assert!(serde_json::from_value::<nexus_contracts::RegisterPlugin>(extra).is_err());
    for version in [0, 2] {
        let mut bad = request.clone();
        bad.schema_version = version;
        assert!(bad.validate().is_err());
    }
    let mut bad = request;
    bad.expected_registry_revision = 9_007_199_254_740_991;
    assert!(bad.validate().is_err());
}
