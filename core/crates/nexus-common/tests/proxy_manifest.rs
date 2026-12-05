use std::collections::BTreeSet;

use nexus_common::{
    compose_proxy_route_url, is_valid_proxy_model_listener, new_proxy_route_token,
    proxy_control_secret_path, read_proxy_control_secret, validate_proxy_model_listener,
    validate_proxy_route_token, validate_proxy_v1_capabilities, validate_proxy_v1_descriptor,
    validate_proxy_v1_protocols, write_proxy_control_secret, ProxyCapability, RedactedProxyUrl,
    RedactedSecret,
};
use nexus_contracts::{
    NativeBirthWitness, PluginInterfaceVersion, ProxyErrorCode, ProxyProtocol, ProxyRouteSuffix,
    ProxyTurnBoundaryEvent, ProxyTurnPhase,
};

#[test]
fn redacted_wrappers_never_leak_in_debug_or_display() {
    let secret = RedactedSecret::new("super_secret_hmac_key_0123456789").unwrap();
    assert_eq!(format!("{secret:?}"), "[REDACTED]");
    assert_eq!(format!("{secret}"), "[REDACTED]");
    assert_eq!(secret.expose_secret(), "super_secret_hmac_key_0123456789");

    let token = new_proxy_route_token();
    let url =
        compose_proxy_route_url("http://127.0.0.1:4100", &token, ProxyRouteSuffix::Claude).unwrap();
    assert_eq!(format!("{url:?}"), "[REDACTED]");
    assert_eq!(format!("{url}"), "[REDACTED]");
    assert!(!format!("{url:?}").contains(&token));
    assert!(!format!("{url}").contains("127.0.0.1"));
    assert_eq!(
        url.expose_url(),
        format!("http://127.0.0.1:4100/a/{token}/claude")
    );

    assert!(RedactedSecret::new("").is_err());
    assert!(RedactedSecret::new("has space").is_err());
    assert!(RedactedSecret::new("has\nnewline").is_err());
}

#[test]
fn model_listener_accepts_strict_loopback_and_rejects_remote_or_ambiguous_hosts() {
    assert!(is_valid_proxy_model_listener("http://127.0.0.1:4100"));
    assert!(is_valid_proxy_model_listener("http://[::1]:4100"));
    assert!(is_valid_proxy_model_listener("http://127.0.0.1:1"));
    assert!(is_valid_proxy_model_listener("http://[::1]:65535"));

    for bad in [
        "",
        "https://127.0.0.1:4100",
        "http://localhost:4100",
        "http://0.0.0.0:4100",
        "http://192.168.1.10:4100",
        "http://127.0.0.1",
        "http://[::1]",
        "http://127.0.0.1:0",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:04100",
        "http://user@127.0.0.1:4100",
        "http://127.0.0.1:4100/",
        "http://127.0.0.1:4100/a",
        "http://127.0.0.1:4100?x=1",
        "http://127.0.0.1:4100#frag",
        " http://127.0.0.1:4100",
        "http://127.0.0.1:4100\n",
    ] {
        assert!(
            validate_proxy_model_listener(bad).is_err(),
            "expected listener {bad:?} to be rejected"
        );
    }
}

#[test]
fn address_free_route_composer_validates_token_entropy_and_blocks_traversal() {
    let hex_256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let claude =
        compose_proxy_route_url("http://127.0.0.1:4100", hex_256, ProxyRouteSuffix::Claude)
            .unwrap();
    assert_eq!(
        claude.expose_url(),
        format!("http://127.0.0.1:4100/a/{hex_256}/claude")
    );

    let generated = new_proxy_route_token();
    assert_eq!(generated.len(), 64);
    assert!(generated
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    let codex = compose_proxy_route_url("http://[::1]:4200", &generated, ProxyRouteSuffix::CodexV1)
        .unwrap();
    assert_eq!(
        codex.expose_url(),
        format!("http://[::1]:4200/a/{generated}/codex/v1")
    );

    assert_eq!(RedactedProxyUrl::parse(codex.expose_url()).unwrap(), codex);
    assert!(RedactedProxyUrl::parse(&format!("http://localhost:4200/a/{hex_256}/claude")).is_err());

    for bad_token in [
        "",
        "short",
        "0123456789abcdef0123456789abcdef", // 32 hex chars (not 64)
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde", // 63 hex chars
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0", // 65 hex chars
        "0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef", // uppercase hex
        "pxt_0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab", // legacy prefix
        "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789AbCdEfGhIjKlMnOpQrStUvWxYz01", // non-hex
        "../0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab",
        "0123456789abcdef/0123456789abcdef0123456789abcdef0123456789abcde",
        "0123456789abcdef.0123456789abcdef0123456789abcdef0123456789abcde",
        "0123456789abcdef%2e0123456789abcdef0123456789abcdef0123456789abc",
        "0123456789abcdef?x=1234567890123456780123456789abcdef0123456789a",
    ] {
        assert!(
            validate_proxy_route_token(bad_token).is_err(),
            "expected token {bad_token:?} to be rejected"
        );
        assert!(compose_proxy_route_url(
            "http://127.0.0.1:4100",
            bad_token,
            ProxyRouteSuffix::Claude
        )
        .is_err());
    }
}

#[test]
fn closed_v1_capability_protocol_and_descriptor_validation() {
    let caps = validate_proxy_v1_capabilities(["model.proxy", "health"]).unwrap();
    assert_eq!(
        caps,
        BTreeSet::from([ProxyCapability::ModelProxy, ProxyCapability::Health])
    );

    assert!(validate_proxy_v1_capabilities(std::iter::empty::<&str>()).is_err());
    for forbidden in [
        "secrets.read",
        "provider.auth",
        "pact.write",
        "tool.exec",
        "",
    ] {
        assert!(validate_proxy_v1_capabilities([forbidden]).is_err());
    }

    let protos = validate_proxy_v1_protocols(["anthropic.messages", "openai.responses"]).unwrap();
    assert_eq!(
        protos,
        BTreeSet::from([
            ProxyProtocol::AnthropicMessages,
            ProxyProtocol::OpenaiResponses
        ])
    );
    assert!(validate_proxy_v1_protocols(std::iter::empty::<&str>()).is_err());
    assert!(validate_proxy_v1_protocols(["openai.chat_completions"]).is_err());

    assert!(validate_proxy_v1_descriptor(
        PluginInterfaceVersion::V1,
        ProxyProtocol::AnthropicMessages,
        ProxyRouteSuffix::Claude
    )
    .is_ok());
    assert!(validate_proxy_v1_descriptor(
        PluginInterfaceVersion::V1,
        ProxyProtocol::OpenaiResponses,
        ProxyRouteSuffix::CodexV1
    )
    .is_ok());
    assert!(validate_proxy_v1_descriptor(
        PluginInterfaceVersion::V1,
        ProxyProtocol::AnthropicMessages,
        ProxyRouteSuffix::CodexV1
    )
    .is_err());
    assert!(validate_proxy_v1_descriptor(
        PluginInterfaceVersion::V1,
        ProxyProtocol::OpenaiResponses,
        ProxyRouteSuffix::Claude
    )
    .is_err());
}

#[test]
fn contracts_error_codes_turn_events_and_birth_witness_roundtrip() {
    assert_eq!(
        ProxyErrorCode::ProxyUnavailable.as_str(),
        "proxy_unavailable"
    );
    assert_eq!(
        ProxyErrorCode::ProxyRouteUnenforceable.as_str(),
        "proxy_route_unenforceable"
    );
    assert_eq!(
        ProxyErrorCode::ProxyRouteExpired.as_str(),
        "proxy_route_expired"
    );

    let evt = ProxyTurnBoundaryEvent {
        agent_id: "a_1".into(),
        session_id: "s_1".into(),
        runtime_id: "s_1".into(),
        incarnation: "b_1".to_string(),
        launch_generation: 2,
        turn_id: "turn_9".to_string(),
        native_thread_id: Some("thr_abc".to_string()),
        phase: ProxyTurnPhase::Started,
    };
    evt.validate().unwrap();
    let json = serde_json::to_value(&evt).unwrap();
    assert_eq!(json["phase"], "started");
    assert_eq!(json["launchGeneration"], 2);
    assert!(json.get("routeToken").is_none());

    let witness = NativeBirthWitness {
        host_boot_id: "boot-uuid-1".to_string(),
        pid: 4242,
        pgid: Some(4242),
        start_time_ticks: 991234,
        socket_path: Some("/tmp/codex.sock".to_string()),
        socket_dev: Some(17),
        socket_ino: Some(8899),
        mux_verified: true,
        exact_native_thread_id: Some("thr_abc".to_string()),
        runtime_binding_epoch: 3,
    };
    assert!(witness.validate().is_ok());
    assert!(witness.matches_exact(&witness.clone()));

    let mut altered = witness.clone();
    altered.start_time_ticks += 1;
    assert!(!witness.matches_exact(&altered));

    let mut missing_sock = witness.clone();
    missing_sock.socket_ino = None;
    assert!(missing_sock.validate().is_err());
}

#[test]
fn owner_private_control_secret_file_uses_0600_under_plugins_dir() {
    let dir = std::env::temp_dir().join(format!(
        "nexus-proxy-manifest-test-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    assert!(proxy_control_secret_path(&dir, "../escape").is_err());
    let path = proxy_control_secret_path(&dir, "grant_proxy_1").unwrap();
    assert!(path.ends_with("plugins/grant_proxy_1/control.secret"));

    let secret = RedactedSecret::new("ctrl_secret_material_0123456789").unwrap();
    write_proxy_control_secret(&path, &secret).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    let loaded = read_proxy_control_secret(&path).unwrap();
    assert_eq!(loaded, secret);
    let _ = std::fs::remove_dir_all(&dir);
}
