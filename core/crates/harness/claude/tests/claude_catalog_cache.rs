//! Tests for the version- and account-keyed Claude model catalog cache.

use nexus_harness_claude::native::catalog_cache::{
    parse_claude_version_output, ClaudeCatalogCache, HOST_ACCOUNT_KEY,
};
use nexus_harness_claude::native::model_catalog::{EffortAvailability, ModelCatalog, ModelOption};

fn sample_catalog(model_id: &str, name: &str) -> ModelCatalog {
    ModelCatalog {
        options: vec![ModelOption {
            model_id: model_id.into(),
            name: name.into(),
            description: None,
            resolved_model_id: Some(model_id.into()),
            alias: false,
            efforts: vec!["medium".into(), "high".into()],
            effort_availability: EffortAvailability::Available,
        }],
        effort_availability: EffortAvailability::Available,
        effort_reason: None,
    }
}

#[test]
fn parses_claude_version_output() {
    assert_eq!(
        parse_claude_version_output("2.1.354 (Claude Code)\n"),
        Some("2.1.354".into())
    );
    assert_eq!(
        parse_claude_version_output("Claude Code v2.1.355-beta.1\n"),
        Some("2.1.355-beta.1".into())
    );
    assert_eq!(parse_claude_version_output("not a version"), None);
}

#[test]
fn cache_persists_atomically_isolates_accounts_and_pins_launch_version() {
    let dir = std::env::temp_dir().join(format!(
        "claude-catalog-cache-test-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cache_path = ClaudeCatalogCache::default_path(&dir);
    let cache = ClaudeCatalogCache::load_or_new(cache_path.clone());

    let cat_354_host = sample_catalog("claude-opus-5-5", "Opus 5.5");
    let cat_355_host = sample_catalog("claude-opus-5-6", "Opus 5.6");
    let cat_355_pro = sample_catalog("claude-sonnet-5-6", "Sonnet 5.6");

    cache
        .put(
            "2.1.354",
            HOST_ACCOUNT_KEY,
            Some("/usr/bin/claude"),
            cat_354_host.clone(),
        )
        .unwrap();
    cache
        .put(
            "2.1.355",
            HOST_ACCOUNT_KEY,
            Some("/usr/bin/claude"),
            cat_355_host.clone(),
        )
        .unwrap();
    cache
        .put(
            "2.1.355",
            "acc_pro",
            Some("/usr/bin/claude"),
            cat_355_pro.clone(),
        )
        .unwrap();

    // Reload from disk into a fresh cache instance (simulates daemon restart).
    let reloaded = ClaudeCatalogCache::load_or_new(cache_path);

    // 1. Exact version + account lookup.
    assert_eq!(
        reloaded.get("2.1.354", HOST_ACCOUNT_KEY),
        Some(cat_354_host.clone())
    );
    assert_eq!(
        reloaded.get("2.1.355", HOST_ACCOUNT_KEY),
        Some(cat_355_host.clone())
    );
    assert_eq!(
        reloaded.get("2.1.355", "acc_pro"),
        Some(cat_355_pro.clone())
    );
    assert_eq!(reloaded.get("2.1.354", "acc_pro"), None);

    // 2. Older running session launched on 2.1.354 stays pinned to its 2.1.354 catalog even
    //    when the installed binary has upgraded to 2.1.355.
    assert_eq!(
        reloaded.get_for_launch_version(Some("2.1.354"), Some("2.1.355"), HOST_ACCOUNT_KEY),
        Some(cat_354_host)
    );

    // 3. New session launched on 2.1.355 gets the 2.1.355 catalog.
    assert_eq!(
        reloaded.get_for_launch_version(Some("2.1.355"), Some("2.1.355"), HOST_ACCOUNT_KEY),
        Some(cat_355_host.clone())
    );

    // 4. Account-scoped invalidation removes only that account's entries and persists.
    let removed = reloaded.invalidate(Some("acc_pro")).unwrap();
    assert_eq!(removed, 1);
    assert_eq!(reloaded.get("2.1.355", "acc_pro"), None);
    assert_eq!(
        reloaded.get("2.1.355", HOST_ACCOUNT_KEY),
        Some(cat_355_host)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
