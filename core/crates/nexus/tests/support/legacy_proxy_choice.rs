pub async fn select_legacy(store: &nexus_store::Store) {
    use nexus_store::repos::{Agents, Metadata, NewAgent};
    Agents::new(store)
        .create(NewAgent {
            agent_id: "legacy_proxy_fixture".into(),
            project: "default".into(),
            name: Some("legacy-fixture".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Metadata::new(store)
        .set_agent_proxy_choice("legacy_proxy_fixture", "legacy")
        .await
        .unwrap();
}
