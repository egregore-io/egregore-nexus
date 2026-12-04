use nexus_contracts::acp::{AcpContentKind, AcpMessage, AcpPromptContent};

#[test]
fn typed_prompt_view_retains_order_identity_presence_metadata_and_raw_tokens() {
    let wire = r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"first","_meta":null},{"type":"image","data":"AA==","mimeType":"image/png","_meta":{"exact":1e400}},{"type":"audio","data":"AA==","mimeType":"audio/wav"},{"type":"resource_link","name":"not fetched","uri":"https://invalid.example/resource","size":9007199254740993},{"type":"resource","resource":{"uri":"fixture:///embedded","text":"last","mimeType":null}}],"_meta":{"decimal":0.123456789012345678901234567890}},"_meta":{"opaque":18446744073709551616000001}}"#;
    let content = AcpPromptContent::try_from(AcpMessage::parse(1, wire).unwrap()).unwrap();
    assert_eq!(content.message().raw_json(), wire);
    assert_eq!(
        content.message().id().unwrap().to_string(),
        "9007199254740993"
    );
    assert_eq!(content.session_id(), "primary");
    let blocks: Vec<_> = content.blocks().collect();
    assert_eq!(
        blocks.iter().map(|block| block.kind()).collect::<Vec<_>>(),
        [
            AcpContentKind::Text,
            AcpContentKind::Image,
            AcpContentKind::Audio,
            AcpContentKind::ResourceLink,
            AcpContentKind::Resource
        ]
    );
    assert_eq!(
        blocks[0].value().get("_meta"),
        Some(&serde_json::Value::Null)
    );
    assert!(blocks[2].value().get("_meta").is_none());
    assert_eq!(blocks[1].value()["_meta"]["exact"].to_string(), "1e+400");
    assert_eq!(blocks[3].value()["size"].to_string(), "9007199254740993");
    assert_eq!(
        blocks[4].value()["resource"]["mimeType"],
        serde_json::Value::Null
    );
    let cloned = content.clone();
    drop(content);
    assert_eq!(cloned.message().raw_json(), wire);
    assert!(!format!("{cloned:?}").contains("not fetched"));
}

#[test]
fn typed_prompt_accepts_empty_content_but_not_other_messages() {
    let empty = AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":-0,"method":"session/prompt","params":{"sessionId":"s","prompt":[]}}"#).unwrap();
    assert_eq!(AcpPromptContent::try_from(empty).unwrap().blocks().len(), 0);
    for wire in [
        r#"{"jsonrpc":"2.0","id":null,"method":"initialize","params":{"protocolVersion":1}}"#,
        r#"{"jsonrpc":"2.0","id":null,"result":{"stopReason":"end_turn"}}"#,
        r#"{"jsonrpc":"2.0","method":"_extension","params":{"prompt":[]}}"#,
    ] {
        assert!(AcpPromptContent::try_from(AcpMessage::parse(1, wire).unwrap()).is_err());
    }
}
