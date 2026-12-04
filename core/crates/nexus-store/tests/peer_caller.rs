use nexus_store::peer_caller::{
    is_valid_peer_label, is_valid_peer_namespace, parse_peer_identity, parse_qualified_peer_name,
};

#[test]
fn validates_peer_namespace_and_label() {
    assert!(is_valid_peer_namespace(
        "lnk_550e8400-e29b-41d4-a716-446655440000"
    ));
    assert!(is_valid_peer_namespace("milan-laptop.1"));
    assert!(is_valid_peer_namespace(&"a".repeat(128)));
    assert!(!is_valid_peer_namespace(&"a".repeat(129)));
    assert!(!is_valid_peer_namespace(""));
    assert!(!is_valid_peer_namespace(".hidden"));
    assert!(!is_valid_peer_namespace("-leading-dash"));
    assert!(!is_valid_peer_namespace("bad ns"));

    assert!(is_valid_peer_label("milan-laptop.1"));
    assert!(is_valid_peer_label(&"a".repeat(64)));
    assert!(!is_valid_peer_label(&"a".repeat(65)));
    assert!(!is_valid_peer_label(""));
    assert!(!is_valid_peer_label(".bad"));
    assert!(!is_valid_peer_label("bad label"));
}

#[test]
fn parses_qualified_peer_name_and_identity() {
    assert_eq!(
        parse_qualified_peer_name("operator@milan-laptop"),
        Some(("operator", "milan-laptop"))
    );
    assert_eq!(
        parse_qualified_peer_name("Alice Smith@milan"),
        Some(("Alice Smith", "milan"))
    );
    assert_eq!(parse_qualified_peer_name("operator"), None);
    assert_eq!(parse_qualified_peer_name("@milan"), None);
    assert_eq!(parse_qualified_peer_name("   @milan"), None);
    assert_eq!(parse_qualified_peer_name("operator@"), None);
    assert_eq!(parse_qualified_peer_name("op\n@milan"), None);
    assert_eq!(parse_qualified_peer_name("operator@bad label"), None);

    assert_eq!(
        parse_peer_identity("peer:lnk_550e8400-e29b-41d4-a716-446655440000:operator"),
        Some(("lnk_550e8400-e29b-41d4-a716-446655440000", "operator"))
    );
    assert_eq!(
        parse_peer_identity("peer:milan:s_remote:123"),
        Some(("milan", "s_remote:123"))
    );
    assert_eq!(parse_peer_identity("local:milan:operator"), None);
    assert_eq!(parse_peer_identity("peer::operator"), None);
    assert_eq!(parse_peer_identity("peer:only_ns"), None);
    assert_eq!(parse_peer_identity("peer:milan:"), None);
    assert_eq!(parse_peer_identity("peer:.bad:operator"), None);
    assert_eq!(parse_peer_identity("peer:milan:bad id"), None);
    assert_eq!(parse_peer_identity("peer:milan:bad\nid"), None);
}
