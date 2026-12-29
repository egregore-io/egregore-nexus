use super::*;
use crate::daemon::app::launch_orchestration::{
    resolve_agy_launch_model_slug, validate_launch_model_and_effort,
};
use std::sync::Arc;

async fn test_state() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(
        nexus_store::Store::open(db_path.to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let mut cfg = nexus_common::Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store, &cfg);
    (dir, state)
}

#[test]
fn opencode_output_parses_free_and_paid_models_with_suggested_free_model() {
    let raw = "\
opencode/big-pickle\n\
opencode/deepseek-v4.1-flash-free\n\
opencode/nemotron-3.5-super-vl-free\n\
opencode-go/kimi-k2.5\n\
zai/glm-4.7\n\
";
    let (models, suggested) = parse_opencode_models_output(raw);
    assert_eq!(models.len(), 5);
    assert_eq!(suggested.as_deref(), Some("opencode/big-pickle"));
    assert!(models.iter().any(|m| m.id == "opencode/big-pickle"));

    let big = models
        .iter()
        .find(|m| m.id == "opencode/big-pickle")
        .unwrap();
    assert_eq!(big.name, "Big Pickle");
    assert_eq!(big.provider.as_deref(), Some("opencode"));
    assert_eq!(big.free, Some(true));
    assert_eq!(big.requires_sign_in, Some(false));
    assert!(big.efforts.is_empty());
    assert_eq!(big.default_effort, None);

    let ds = models
        .iter()
        .find(|m| m.id == "opencode/deepseek-v4.1-flash-free")
        .unwrap();
    assert_eq!(ds.name, "DeepSeek v4.1 Flash (Free)");
    assert_eq!(ds.free, Some(true));
    assert_eq!(ds.requires_sign_in, Some(false));

    // Authenticated third-party providers are usable now -> requires_sign_in == false.
    let zai = models.iter().find(|m| m.id == "zai/glm-4.7").unwrap();
    assert_eq!(zai.provider.as_deref(), Some("zai"));
    assert_eq!(zai.free, Some(false));
    assert_eq!(zai.requires_sign_in, Some(false));

    // Fallback when big-pickle is absent picks another free model in `models`.
    let (_, fallback_suggested) =
        parse_opencode_models_output("opencode/iceman-free\nzai/glm-4.7\n");
    assert_eq!(fallback_suggested.as_deref(), Some("opencode/iceman-free"));

    // No free model -> suggestedModel is None.
    let (_, none_suggested) = parse_opencode_models_output("zai/glm-4.7\n");
    assert_eq!(none_suggested, None);
}

#[test]
fn agy_catalog_folds_variants_orders_efforts_low_to_high_and_maps_launch_slug() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = nexus_harness_antigravity::native::model_selection::ModelCatalog::parse(
        "gemini-4-neon-high\tGemini 4 Neon (High)\n\
         gemini-4-neon-low\tGemini 4 Neon (Low)\n\
         gemini-4-neon-medium\tGemini 4 Neon (Medium)\n\
         gemini-4-neon-xhigh\tGemini 4 Neon (XHigh)\n",
    )
    .expect("agy catalog parses");
    let options = agy_catalog_to_options(&catalog);
    assert_eq!(options.len(), 1);
    assert_eq!(options[0].id, "gemini-4-neon");
    assert_eq!(options[0].name, "Gemini 4 Neon");
    assert_eq!(options[0].provider.as_deref(), Some("google"));
    assert_eq!(options[0].requires_sign_in, Some(false));
    assert_eq!(options[0].efforts, vec!["low", "medium", "high", "xhigh"]);
    assert_eq!(options[0].default_effort, None);

    // Seed disk cache and verify launch mapping back to native slug + refusal on unsupported effort.
    let key = cache_key("agy", Some("1.6.3"), HOST_ACCOUNT_KEY);
    write_cached_entry(
        &cache_file_path(dir.path()),
        key,
        CachedHarnessModelsEntry {
            kind: "agy".into(),
            version: "1.6.3".into(),
            account_key: HOST_ACCOUNT_KEY.into(),
            cached_at_ms: nexus_common::now(),
            default_model: None,
            default_effort: None,
            suggested_model: None,
            suggested_by_provider: BTreeMap::new(),
            models: options,
        },
    );
    assert_eq!(
        resolve_agy_launch_model_slug(dir.path(), "gemini-4-neon", Some("high")).unwrap(),
        "gemini-4-neon-high"
    );
    let bad = resolve_agy_launch_model_slug(dir.path(), "gemini-4-neon", Some("minimal"))
        .expect_err("unsupported effort must be refused");
    assert!(bad.message.starts_with("effort_unsupported: "));
}

#[test]
fn codex_model_list_orders_efforts_and_preserves_per_model_default_effort() {
    let data = vec![
        serde_json::json!({
            "model": "gpt-5.4",
            "displayName": "GPT-5.4",
            "defaultReasoningEffort": "medium",
            "supportedReasoningEfforts": [
                { "reasoningEffort": "xhigh" },
                { "reasoningEffort": "low" },
                { "reasoningEffort": "high" },
                { "reasoningEffort": "medium" }
            ],
            "hidden": false
        }),
        serde_json::json!({
            "model": "hidden-internal",
            "displayName": "Hidden",
            "hidden": true
        }),
    ];
    let parsed = parse_codex_model_list_data(&data);
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].id, "gpt-5.4");
    assert_eq!(parsed[0].name, "GPT-5.4");
    assert_eq!(parsed[0].efforts, vec!["low", "medium", "high", "xhigh"]);
    assert_eq!(parsed[0].default_effort.as_deref(), Some("medium"));
}

#[test]
fn launch_model_and_effort_validation_uses_structured_error_prefixes() {
    assert_eq!(
        validate_launch_model_and_effort("opencode", true, None, None).unwrap(),
        (None, None)
    );
    let blank_model = validate_launch_model_and_effort("opencode", true, Some("   "), None)
        .expect_err("blank model must fail");
    assert!(blank_model.message.starts_with("model_refused: "));

    let headed_oc_effort = validate_launch_model_and_effort(
        "opencode",
        false,
        Some("opencode/big-pickle"),
        Some("high"),
    )
    .expect_err("headed opencode effort must fail");
    assert!(headed_oc_effort.message.starts_with("effort_unsupported: "));

    let agy_effort_only = validate_launch_model_and_effort("agy", false, None, Some("high"))
        .expect_err("agy effort without model must fail");
    assert!(agy_effort_only.message.starts_with("effort_unsupported: "));
}

#[test]
fn configured_defaults_and_disk_cache_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let opencode_cfg = dir.path().join(".config").join("opencode");
    std::fs::create_dir_all(&opencode_cfg).unwrap();
    std::fs::write(
        opencode_cfg.join("opencode.json"),
        r#"{ "model": "opencode-go/kimi-k2.5" }"#,
    )
    .unwrap();
    let codex_cfg = dir.path().join(".codex");
    std::fs::create_dir_all(&codex_cfg).unwrap();
    std::fs::write(
        codex_cfg.join("config.toml"),
        "model = \"gpt-5.4\"\nmodel_reasoning_effort = \"High\"\n",
    )
    .unwrap();

    let roots = HostUserRoots {
        home: Some(dir.path().to_path_buf()),
        ..HostUserRoots::empty()
    };
    assert_eq!(
        read_opencode_configured_default(&roots).as_deref(),
        Some("opencode-go/kimi-k2.5")
    );
    assert_eq!(
        read_codex_configured_defaults(&roots),
        (Some("gpt-5.4".to_string()), Some("high".to_string()))
    );

    assert_eq!(
        sort_efforts_low_to_high(vec![
            "MAX".into(),
            "high".into(),
            "low".into(),
            "minimal".into(),
            "high".into(),
            "xhigh".into(),
            "medium".into(),
            "custom".into(),
        ]),
        vec!["minimal", "low", "medium", "high", "xhigh", "max", "custom"]
    );

    // Disk persistence survives an in-memory cache invalidation.
    let nexus_home = dir.path().join("nexus-home");
    let path = cache_file_path(&nexus_home);
    let key = cache_key("opencode", Some("2.6.7"), HOST_ACCOUNT_KEY);
    let entry = CachedHarnessModelsEntry {
        kind: "opencode".into(),
        version: "2.6.7".into(),
        account_key: HOST_ACCOUNT_KEY.into(),
        cached_at_ms: nexus_common::now(),
        default_model: None,
        default_effort: None,
        suggested_model: Some("opencode/big-pickle".into()),
        suggested_by_provider: BTreeMap::new(),
        models: vec![HarnessModelOption {
            id: "opencode/big-pickle".into(),
            name: "Big Pickle".into(),
            provider: Some("opencode".into()),
            free: Some(true),
            requires_sign_in: Some(false),
            efforts: Vec::new(),
            default_effort: None,
        }],
    };
    write_cached_entry(&path, key.clone(), entry.clone());
    invalidate_harness_models_cache(&nexus_home);
    let reloaded =
        read_cached_entry(&path, &key).expect("disk cache must reload after invalidation");
    assert_eq!(reloaded, entry);
}

#[tokio::test]
async fn harness_models_reports_unsupported_for_hermes_and_pi_and_serves_cache_without_blocking() {
    let (dir, state) = test_state().await;
    invalidate_harness_models_cache(dir.path());

    for unsupported in ["hermes", "pi", "unknown-cli"] {
        let resp = state
            .harness_models(HarnessModelsRequest {
                kind: unsupported.into(),
                refresh: false,
            })
            .await
            .unwrap();
        assert_eq!(resp.status, HarnessModelsStatus::Unsupported);
        assert!(!resp.refreshing);
        assert!(resp.models.is_empty());
    }
}

#[test]
fn concurrent_disk_cache_writes_preserve_all_entries_without_temp_collisions() {
    let dir = tempfile::tempdir().unwrap();
    let path = cache_file_path(dir.path());
    let handles: Vec<_> = (0..12)
        .map(|i| {
            let path = path.clone();
            std::thread::spawn(move || {
                let kind = format!("harness{i}");
                let key = cache_key(&kind, Some("1.0.0"), HOST_ACCOUNT_KEY);
                let entry = CachedHarnessModelsEntry {
                    kind: kind.clone(),
                    version: "1.0.0".into(),
                    account_key: HOST_ACCOUNT_KEY.into(),
                    cached_at_ms: 1_700_000_000_000 + i as i64,
                    default_model: None,
                    default_effort: None,
                    suggested_model: None,
                    suggested_by_provider: BTreeMap::new(),
                    models: vec![HarnessModelOption {
                        id: format!("model-{i}"),
                        name: format!("Model {i}"),
                        provider: None,
                        free: None,
                        requires_sign_in: None,
                        efforts: Vec::new(),
                        default_effort: None,
                    }],
                };
                write_cached_entry(&path, key, entry);
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }

    invalidate_harness_models_cache(dir.path());
    for i in 0..12 {
        let key = cache_key(&format!("harness{i}"), Some("1.0.0"), HOST_ACCOUNT_KEY);
        let reloaded = read_cached_entry(&path, &key)
            .unwrap_or_else(|| panic!("missing entry after concurrent writes: {key}"));
        assert_eq!(reloaded.models[0].id, format!("model-{i}"));
    }
    let leftover_tmps: Vec<_> = std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "unexpected leftover temp files: {leftover_tmps:?}"
    );
}

#[test]
fn claude_disk_cache_short_circuit_respects_ttl_and_force_refresh() {
    use nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache;
    use nexus_harness_claude::native::model_catalog::{
        EffortAvailability, ModelCatalog, ModelOption,
    };

    let dir = tempfile::tempdir().unwrap();
    let cache_path = ClaudeCatalogCache::default_path(dir.path());
    let cache = ClaudeCatalogCache::load_or_new(cache_path);
    let catalog = ModelCatalog {
        options: vec![ModelOption {
            model_id: "claude-sonnet-4-6".into(),
            name: "Claude Sonnet 4.6".into(),
            description: None,
            resolved_model_id: None,
            alias: false,
            efforts: vec!["low".into(), "high".into()],
            effort_availability: EffortAvailability::Available,
        }],
        effort_availability: EffortAvailability::Available,
        effort_reason: None,
    };
    cache
        .put("2.1.250", HOST_ACCOUNT_KEY, None, catalog)
        .unwrap();

    let fetched_at = cache.entries_snapshot()[0].fetched_at_ms;
    // Fresh entry is served when force_refresh=false.
    let fresh = fresh_claude_disk_cache_entry(
        &cache,
        "2.1.250",
        HOST_ACCOUNT_KEY,
        fetched_at + 1_000,
        false,
    );
    assert!(fresh.is_some());

    // Forced refresh bypasses the short-circuit even while fresh.
    let forced = fresh_claude_disk_cache_entry(
        &cache,
        "2.1.250",
        HOST_ACCOUNT_KEY,
        fetched_at + 1_000,
        true,
    );
    assert!(forced.is_none());

    // Stale entry (past CACHE_FRESH_TTL_MS) bypasses the short-circuit so background refresh re-probes.
    let stale = fresh_claude_disk_cache_entry(
        &cache,
        "2.1.250",
        HOST_ACCOUNT_KEY,
        fetched_at + CACHE_FRESH_TTL_MS,
        false,
    );
    assert!(stale.is_none());
}

#[test]
fn cold_cache_agy_invalid_effort_reports_effort_unsupported_not_model_refused() {
    let advertised = vec![
        "gemini-4-neon-low".to_string(),
        "gemini-4-neon-high".to_string(),
    ];

    // Valid effort resolves to the combined advertised slug and marks effort consumed.
    let (resolved, consumed) =
        crate::daemon::app::launch_orchestration::resolve_agy_advertised_model_value(
            "gemini-4-neon",
            Some("high"),
            "gemini-4-neon-high",
            &advertised,
        )
        .expect("valid agy effort should resolve");
    assert_eq!(resolved, "gemini-4-neon-high");
    assert!(consumed);

    // Invalid effort on a known model prefix returns effort_unsupported (listing advertised efforts).
    let err = crate::daemon::app::launch_orchestration::resolve_agy_advertised_model_value(
        "gemini-4-neon",
        Some("bogus"),
        "gemini-4-neon-bogus",
        &advertised,
    )
    .expect_err("bogus effort on valid agy model must fail with effort_unsupported");
    assert!(
        err.message.starts_with("effort_unsupported: "),
        "expected effort_unsupported prefix, got: {}",
        err.message
    );
    assert!(err.message.contains("low") && err.message.contains("high"));

    // Completely unknown model falls through so caller returns model_refused.
    let (unknown_val, unknown_consumed) =
        crate::daemon::app::launch_orchestration::resolve_agy_advertised_model_value(
            "nonexistent-model",
            Some("high"),
            "nonexistent-model-high",
            &advertised,
        )
        .expect("unknown model falls through to model availability check");
    assert_eq!(unknown_val, "nonexistent-model");
    assert!(!unknown_consumed);
}

#[test]
fn opencode_suggested_by_provider_filters_chat_tools_paid_and_is_deterministic() {
    let catalog_json = r#"{
        "opencode": {
            "models": {
                "big-pickle": {
                    "id": "big-pickle",
                    "name": "Big Pickle",
                    "tool_call": true,
                    "release_date": "2026-10-01",
                    "cost": { "input": 0, "output": 0 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                },
                "minimax-m2.5-free": {
                    "id": "minimax-m2.5-free",
                    "name": "Minimax M2.5 Free",
                    "tool_call": true,
                    "release_date": "2026-10-15",
                    "cost": { "input": 0, "output": 0 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                },
                "claude-sonnet-5-5": {
                    "id": "claude-sonnet-5-5",
                    "name": "Claude Sonnet 5.5",
                    "tool_call": true,
                    "release_date": "2026-09-28",
                    "cost": { "input": 2, "output": 10 },
                    "modalities": { "input": ["text", "image"], "output": ["text"] }
                },
                "future-alpha": {
                    "id": "future-alpha",
                    "name": "Future Alpha",
                    "tool_call": true,
                    "status": "alpha",
                    "release_date": "2026-12-01",
                    "cost": { "input": 3, "output": 12 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                }
            }
        },
        "opencode-go": {
            "models": {
                "iceman-contributor-free": {
                    "id": "iceman-contributor-free",
                    "name": "Iceman Contributor Free",
                    "tool_call": true,
                    "release_date": "2026-11-20",
                    "cost": { "input": 0, "output": 0 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                },
                "glm-5.4": {
                    "id": "glm-5.4",
                    "name": "GLM 5.4",
                    "tool_call": true,
                    "release_date": "2026-11-10",
                    "cost": { "input": 1, "output": 4 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                }
            }
        },
        "openai": {
            "models": {
                "gpt-5.4-preview": {
                    "id": "gpt-5.4-preview",
                    "name": "GPT-5.4 Preview",
                    "tool_call": true,
                    "release_date": "2026-12-01",
                    "cost": { "input": 5, "output": 15 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                },
                "text-embedding-3-large": {
                    "id": "text-embedding-3-large",
                    "name": "Text Embedding 3 Large",
                    "tool_call": false,
                    "release_date": "2026-11-25",
                    "cost": { "input": 0.1, "output": 0 },
                    "modalities": { "input": ["text"], "output": ["embedding"] }
                },
                "gpt-image-2": {
                    "id": "gpt-image-2",
                    "name": "GPT Image 2",
                    "tool_call": false,
                    "release_date": "2026-11-25",
                    "cost": { "input": 5, "output": 10 },
                    "modalities": { "input": ["text"], "output": ["image"] }
                },
                "gpt-5.3-mini": {
                    "id": "gpt-5.3-mini",
                    "name": "GPT-5.3 Mini",
                    "tool_call": true,
                    "release_date": "2026-11-15",
                    "cost": { "input": 0.5, "output": 2 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                },
                "gpt-5.3": {
                    "id": "gpt-5.3",
                    "name": "GPT-5.3",
                    "tool_call": true,
                    "release_date": "2026-11-01",
                    "cost": { "input": 2, "output": 8 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                },
                "gpt-4o": {
                    "id": "gpt-4o",
                    "name": "GPT-4o",
                    "tool_call": true,
                    "status": "deprecated",
                    "release_date": "2026-11-30",
                    "cost": { "input": 2.5, "output": 10 },
                    "modalities": { "input": ["text"], "output": ["text"] }
                }
            }
        },
        "embeddingonly": {
            "models": {
                "embed-v1": {
                    "id": "embed-v1",
                    "name": "Embed V1",
                    "tool_call": false,
                    "release_date": "2026-11-01",
                    "cost": { "input": 0.1, "output": 0 },
                    "modalities": { "input": ["text"], "output": ["embedding"] }
                }
            }
        }
    }"#;
    let catalog = parse_opencode_models_catalog_json(catalog_json);

    // 1. Free-only OpenCode (no paid models): suggestedModel is Big Pickle, suggestedByProvider omits opencode.
    let free_stdout = "opencode/big-pickle\nopencode/minimax-m2.5-free\n";
    let (_, free_suggested, free_by_provider) =
        parse_opencode_models_output_with_metadata(free_stdout, Some(&catalog));
    assert_eq!(free_suggested.as_deref(), Some("opencode/big-pickle"));
    assert!(
        !free_by_provider.contains_key("opencode"),
        "free-only opencode must be omitted from suggestedByProvider: {free_by_provider:?}"
    );

    // 2. Signed-in providers: excludes preview/alpha/deprecated/image/embedding/free, prefers flagship chat+tool.
    let order_a = [
        "opencode/big-pickle",
        "opencode/minimax-m2.5-free",
        "opencode/claude-sonnet-5-5",
        "opencode/future-alpha",
        "opencode-go/iceman-contributor-free",
        "opencode-go/glm-5.4",
        "openai/gpt-5.4-preview",
        "openai/text-embedding-3-large",
        "openai/gpt-image-2",
        "openai/gpt-5.3-mini",
        "openai/gpt-5.3",
        "openai/gpt-4o",
        "embeddingonly/embed-v1",
    ];
    let order_b: Vec<&str> = order_a.iter().copied().rev().collect();

    let (models_a, suggested_a, by_provider_a) =
        parse_opencode_models_output_with_metadata(&order_a.join("\n"), Some(&catalog));
    let (_, suggested_b, by_provider_b) =
        parse_opencode_models_output_with_metadata(&order_b.join("\n"), Some(&catalog));

    assert_eq!(suggested_a.as_deref(), Some("opencode/big-pickle"));
    assert_eq!(suggested_a, suggested_b);
    assert_eq!(
        by_provider_a, by_provider_b,
        "suggestedByProvider must be deterministic regardless of input order"
    );
    assert_eq!(
        by_provider_a.get("opencode").map(String::as_str),
        Some("opencode/claude-sonnet-5-5")
    );
    assert_eq!(
        by_provider_a.get("opencode-go").map(String::as_str),
        Some("opencode-go/glm-5.4")
    );
    assert_eq!(
        by_provider_a.get("openai").map(String::as_str),
        Some("openai/gpt-5.3")
    );
    assert!(
        !by_provider_a.contains_key("embeddingonly"),
        "provider with no eligible chat+tool model must be omitted"
    );
    for id in by_provider_a.values() {
        assert!(
            models_a.iter().any(|m| &m.id == id),
            "suggestedByProvider value {id} must exist in models"
        );
    }
}
