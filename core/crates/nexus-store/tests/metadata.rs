use nexus_common::NexusError;
use nexus_store::repos::{AgentMetadataWriter, Metadata, MetadataEntity};
use nexus_store::Store;

async fn migrated() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

#[tokio::test]
async fn metadata_roundtrips_for_core_entities() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);

    for (entity, id) in [
        (MetadataEntity::Message, "m_1"),
        (MetadataEntity::Session, "s_1"),
        (MetadataEntity::Thread, "design"),
        (MetadataEntity::Agent, "bianca"),
    ] {
        assert_eq!(
            repo.get("nexus", entity, id).await.unwrap().metadata,
            serde_json::json!({})
        );
        let updated = repo
            .set(
                "nexus",
                entity,
                id,
                &serde_json::json!({ "owner": "qa", "rank": 1 }),
            )
            .await
            .unwrap();
        assert_eq!(updated.entity, entity);
        assert_eq!(updated.id, id);
        assert_eq!(
            repo.get("nexus", entity, id).await.unwrap().metadata,
            serde_json::json!({ "owner": "qa", "rank": 1 })
        );
    }
}

#[tokio::test]
async fn project_labels_do_not_gate_stable_entity_metadata() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);

    repo.set(
        "other",
        MetadataEntity::Message,
        "m_1",
        &serde_json::json!({ "wrong": true }),
    )
    .await
    .unwrap();

    assert_eq!(
        repo.get("nexus", MetadataEntity::Message, "m_1")
            .await
            .unwrap()
            .metadata,
        serde_json::json!({ "wrong": true })
    );
}

#[tokio::test]
async fn agent_metadata_get_prefers_an_exact_id_over_a_colliding_alias() {
    let store = migrated().await;
    seed_agent_collision(&store).await;

    let row = Metadata::new(&store)
        .get("ignored-project", MetadataEntity::Agent, "a_collision")
        .await
        .unwrap();

    assert_eq!(row.metadata, serde_json::json!({"identity": "exact-id"}));
}

#[tokio::test]
async fn agent_metadata_set_updates_only_the_exact_id_over_a_colliding_alias() {
    let store = migrated().await;
    seed_agent_collision(&store).await;

    Metadata::new(&store)
        .set(
            "ignored-project",
            MetadataEntity::Agent,
            "a_collision",
            &serde_json::json!({"updated": "exact-id"}),
        )
        .await
        .unwrap();

    assert_eq!(
        agent_metadata_by_id(&store, "a_collision").await,
        serde_json::json!({"updated": "exact-id"})
    );
    assert_eq!(
        agent_metadata_by_id(&store, "a_alias_owner").await,
        serde_json::json!({"identity": "alias"}),
        "the mutable alias owner must not be updated"
    );
}

#[tokio::test]
async fn agent_metadata_get_rejects_duplicate_global_names() {
    let store = migrated().await;
    seed_duplicate_agent_names(&store).await;

    let error = Metadata::new(&store)
        .get("ignored-project", MetadataEntity::Agent, "duplicate")
        .await
        .unwrap_err();

    assert!(matches!(error, NexusError::Ambiguous(_)));
}

#[tokio::test]
async fn agent_metadata_set_rejects_duplicate_global_names_without_mutation() {
    let store = migrated().await;
    seed_duplicate_agent_names(&store).await;

    let error = Metadata::new(&store)
        .set(
            "ignored-project",
            MetadataEntity::Agent,
            "duplicate",
            &serde_json::json!({"updated": true}),
        )
        .await
        .unwrap_err();

    assert!(matches!(error, NexusError::Ambiguous(_)));
    assert_eq!(
        agent_metadata_by_id(&store, "a_duplicate_one").await,
        serde_json::json!({"identity": "one"})
    );
    assert_eq!(
        agent_metadata_by_id(&store, "a_duplicate_two").await,
        serde_json::json!({"identity": "two"})
    );
}

#[tokio::test]
async fn hook_metadata_merge_is_recursive_global_and_provenance_idempotent() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    repo.set(
        "nexus",
        MetadataEntity::Message,
        "m_1",
        &serde_json::json!({
            "nested": {"before": true},
            "_nexus": {"hooks": {"executedBy": [
                {"invocationId": "hi_before", "hookId": "before"}
            ]}}
        }),
    )
    .await
    .unwrap();

    let patch = serde_json::json!({
        "nested": {"after": true},
        "indexed": true,
        "_nexus": {"hooks": {"executedBy": [
            {"invocationId": "hi_after", "hookId": "after"}
        ]}}
    });
    let first = repo
        .merge_message_hook_metadata("m_1", "hr_m_1", &patch)
        .await
        .unwrap();
    let replay = repo
        .merge_message_hook_metadata("m_1", "hr_m_1", &patch)
        .await
        .unwrap();

    assert_eq!(first, replay);
    assert_eq!(
        replay["nested"],
        serde_json::json!({"before": true, "after": true})
    );
    assert_eq!(replay["indexed"], true);
    assert_eq!(
        replay["_nexus"]["hooks"]["executedBy"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn json_merge_patch_follows_rfc_7396_semantics() {
    let mut target = serde_json::json!({
        "title": "Goodbye!",
        "author": {
            "givenName": "John",
            "familyName": "Doe"
        },
        "tags": ["example", "sample"],
        "content": "This will be unchanged"
    });
    let patch = serde_json::json!({
        "title": "Hello!",
        "phoneNumber": "+01-123-456-7890",
        "author": {
            "familyName": null
        },
        "tags": ["example"],
        "nested": {
            "keep": 1,
            "drop": null
        }
    });
    nexus_store::repos::json_merge_patch(&mut target, &patch);
    assert_eq!(
        target,
        serde_json::json!({
            "title": "Hello!",
            "phoneNumber": "+01-123-456-7890",
            "author": {
                "givenName": "John"
            },
            "tags": ["example"],
            "content": "This will be unchanged",
            "nested": {
                "keep": 1
            }
        })
    );
}

#[tokio::test]
async fn agent_metadata_replacement_requires_an_object_without_advancing_revision() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    for value in [
        serde_json::json!(null),
        serde_json::json!(["not", "an", "object"]),
        serde_json::json!("scalar"),
        serde_json::json!(false),
        serde_json::json!(12),
    ] {
        let error = repo
            .set_agent_with_expected_revision("a_1", &value, Some(0))
            .await
            .unwrap_err();
        assert!(matches!(error, NexusError::Invalid(_)));
        let unchanged = repo
            .get("nexus", MetadataEntity::Agent, "a_1")
            .await
            .unwrap();
        assert_eq!(unchanged.revision, 0);
        assert_eq!(unchanged.metadata, serde_json::json!({}));
    }
    let replaced = repo
        .set_agent_with_expected_revision("a_1", &serde_json::json!({"role": "worker"}), Some(0))
        .await
        .unwrap();
    assert_eq!(replaced.revision, 1);
    let cleared = repo
        .set_agent_with_expected_revision("a_1", &serde_json::json!({}), Some(1))
        .await
        .unwrap();
    assert_eq!(cleared.revision, 2);
    assert_eq!(cleared.metadata, serde_json::json!({}));
}

#[tokio::test]
async fn agent_metadata_merge_patch_preserves_siblings_deletes_nulls_and_enforces_revision() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);

    let initial = repo
        .get("nexus", MetadataEntity::Agent, "bianca")
        .await
        .unwrap();
    assert_eq!(initial.revision, 0);
    assert_eq!(initial.agent_id.as_deref(), Some("a_1"));
    assert_eq!(initial.metadata, serde_json::json!({}));

    let bad = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "bianca",
            &serde_json::json!(["not-an-object"]),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(bad, NexusError::Invalid(_)));

    let first = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "bianca",
            &serde_json::json!({ "lens": { "project": "core" }, "other": "v1" }),
            Some(0),
        )
        .await
        .unwrap();
    assert_eq!(first.revision, 1);

    let second = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "bianca",
            &serde_json::json!({ "lens": { "jobRole": "reviewer" } }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(second.revision, 2);
    assert_eq!(
        second.metadata,
        serde_json::json!({
            "lens": { "project": "core", "jobRole": "reviewer" },
            "other": "v1"
        })
    );

    let stale = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "bianca",
            &serde_json::json!({ "lens": { "jobRole": "stale" } }),
            Some(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        stale,
        NexusError::PreconditionFailed {
            current_revision: Some(2),
            ..
        }
    ));

    let after_stale = repo
        .get("nexus", MetadataEntity::Agent, "a_1")
        .await
        .unwrap();
    assert_eq!(after_stale.revision, 2);
    assert_eq!(after_stale.metadata["lens"]["jobRole"], "reviewer");

    let cleared = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({ "lens": { "jobRole": null } }),
            Some(2),
        )
        .await
        .unwrap();
    assert_eq!(cleared.revision, 3);
    assert_eq!(
        cleared.metadata,
        serde_json::json!({
            "lens": { "project": "core" },
            "other": "v1"
        })
    );
}

#[tokio::test]
async fn agent_metadata_concurrent_sibling_writes_survive() {
    let store = std::sync::Arc::new(migrated().await);
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    repo.merge_patch(
        "nexus",
        MetadataEntity::Agent,
        "a_1",
        &serde_json::json!({ "lens": { "seed": true } }),
        Some(0),
    )
    .await
    .unwrap();

    let role_patch = serde_json::json!({ "lens": { "jobRole": "architect" } });
    let project_patch = serde_json::json!({ "lens": { "project": "platform" }, "extra": 42 });
    let (r1, r2) = tokio::join!(
        repo.merge_patch("nexus", MetadataEntity::Agent, "a_1", &role_patch, None),
        repo.merge_patch("nexus", MetadataEntity::Agent, "a_1", &project_patch, None),
    );
    r1.unwrap();
    r2.unwrap();

    let final_row = repo
        .get("nexus", MetadataEntity::Agent, "a_1")
        .await
        .unwrap();
    assert_eq!(final_row.revision, 3);
    assert_eq!(
        final_row.metadata,
        serde_json::json!({
            "lens": { "seed": true, "jobRole": "architect", "project": "platform" },
            "extra": 42
        })
    );
}

fn agent_writer() -> AgentMetadataWriter {
    AgentMetadataWriter {
        operator: false,
        human_operator: false,
        actor: "bianca".into(),
        actor_id: "agent:a_1".into(),
        actor_project: "nexus".into(),
        at: 1_000,
    }
}

fn operator_writer() -> AgentMetadataWriter {
    AgentMetadataWriter {
        operator: true,
        human_operator: true,
        actor: "operator".into(),
        actor_id: "session:local-operator".into(),
        actor_project: "nexus".into(),
        at: 2_000,
    }
}

/// Seed `a_1` with a role and an audit trail through the internal (unguarded) writer.
async fn seed_role_and_audit(repo: &Metadata<'_>) -> serde_json::Value {
    let row = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({
                "role": "reviewer",
                "nexusAclAudit": { "last": { "op": "grant" }, "events": [{ "op": "grant" }] },
                "lens": { "jobRole": "worker" }
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(row.revision, 1);
    row.metadata
}

fn assert_forbidden(error: NexusError) {
    assert!(matches!(error, NexusError::Forbidden(_)), "{error:?}");
}

#[tokio::test]
async fn guarded_agent_write_refuses_non_operator_role_changes_without_writing() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    let seeded = seed_role_and_audit(&repo).await;
    let writer = agent_writer();

    // Change, null deletion, and a replacement that drops or alters the role.
    for (value, replace) in [
        (serde_json::json!({ "role": "lead" }), false),
        (serde_json::json!({ "role": null }), false),
        (
            serde_json::json!({ "nexusAclAudit": seeded["nexusAclAudit"].clone() }),
            true,
        ),
        (
            serde_json::json!({
                "role": "lead",
                "nexusAclAudit": seeded["nexusAclAudit"].clone()
            }),
            true,
        ),
    ] {
        let error = repo
            .write_agent_metadata_as("a_1", &value, None, replace, &writer)
            .await
            .unwrap_err();
        assert_forbidden(error);
    }
    let unchanged = repo
        .get("nexus", MetadataEntity::Agent, "a_1")
        .await
        .unwrap();
    assert_eq!(unchanged.revision, 1);
    assert_eq!(unchanged.metadata, seeded);
}

#[tokio::test]
async fn guarded_agent_write_refuses_non_operator_setting_a_first_role() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    let error = repo
        .write_agent_metadata_as(
            "bianca",
            &serde_json::json!({ "role": "lead" }),
            Some(0),
            false,
            &agent_writer(),
        )
        .await
        .unwrap_err();
    assert_forbidden(error);
    let unchanged = repo
        .get("nexus", MetadataEntity::Agent, "a_1")
        .await
        .unwrap();
    assert_eq!(unchanged.revision, 0);
    assert_eq!(unchanged.metadata, serde_json::json!({}));
}

#[tokio::test]
async fn guarded_agent_write_allows_ordinary_keys_and_role_preserving_replace() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    let seeded = seed_role_and_audit(&repo).await;
    let writer = agent_writer();

    let merged = repo
        .write_agent_metadata_as(
            "a_1",
            &serde_json::json!({ "lens": { "jobRole": "lead" }, "role": "reviewer" }),
            Some(1),
            false,
            &writer,
        )
        .await
        .unwrap();
    assert_eq!(merged.revision, 2);
    assert_eq!(merged.metadata["lens"]["jobRole"], "lead");
    assert_eq!(merged.metadata["role"], "reviewer");
    assert_eq!(merged.metadata["nexusAclAudit"], seeded["nexusAclAudit"]);

    let replaced = repo
        .write_agent_metadata_as(
            "a_1",
            &serde_json::json!({
                "role": "reviewer",
                "nexusAclAudit": seeded["nexusAclAudit"].clone(),
                "custom": true
            }),
            Some(2),
            true,
            &writer,
        )
        .await
        .unwrap();
    assert_eq!(replaced.revision, 3);
    assert_eq!(
        replaced.metadata,
        serde_json::json!({
            "role": "reviewer",
            "nexusAclAudit": seeded["nexusAclAudit"].clone(),
            "custom": true
        })
    );
}

#[tokio::test]
async fn guarded_agent_write_refuses_any_caller_touching_the_acl_audit() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    let seeded = seed_role_and_audit(&repo).await;
    for writer in [agent_writer(), operator_writer()] {
        for (value, replace) in [
            (serde_json::json!({ "nexusAclAudit": null }), false),
            (
                serde_json::json!({ "nexusAclAudit": { "events": [] } }),
                false,
            ),
            (
                serde_json::json!({ "nexusAclAudit": { "forged": true } }),
                false,
            ),
            (serde_json::json!({ "role": "reviewer" }), true),
        ] {
            let error = repo
                .write_agent_metadata_as("a_1", &value, None, replace, &writer)
                .await
                .unwrap_err();
            assert_forbidden(error);
        }
    }
    let unchanged = repo
        .get("nexus", MetadataEntity::Agent, "a_1")
        .await
        .unwrap();
    assert_eq!(unchanged.revision, 1);
    assert_eq!(unchanged.metadata, seeded);
}

#[tokio::test]
async fn guarded_agent_write_lets_an_operator_change_the_role_and_audits_it() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    let writer = operator_writer();

    let set = repo
        .write_agent_metadata_as(
            "a_1",
            &serde_json::json!({ "role": "reviewer" }),
            Some(0),
            false,
            &writer,
        )
        .await
        .unwrap();
    assert_eq!(set.revision, 1);
    assert_eq!(set.metadata["role"], "reviewer");
    let last = &set.metadata["nexusAclAudit"]["last"];
    assert_eq!(last["kind"], "role");
    assert_eq!(last["from"], serde_json::Value::Null);
    assert_eq!(last["to"], "reviewer");
    assert_eq!(last["actor"], "operator");
    assert_eq!(last["actorId"], "session:local-operator");
    assert_eq!(last["at"], 2_000);
    assert_eq!(last["revision"], 1);

    let changed = repo
        .write_agent_metadata_as(
            "a_1",
            &serde_json::json!({ "role": "lead" }),
            Some(1),
            false,
            &writer,
        )
        .await
        .unwrap();
    assert_eq!(
        changed.metadata["nexusAclAudit"]["last"]["from"],
        "reviewer"
    );
    assert_eq!(changed.metadata["nexusAclAudit"]["last"]["to"], "lead");

    let cleared = repo
        .write_agent_metadata_as(
            "a_1",
            &serde_json::json!({ "role": null }),
            Some(2),
            false,
            &writer,
        )
        .await
        .unwrap();
    assert_eq!(cleared.revision, 3);
    assert!(cleared.metadata.get("role").is_none());
    let events = cleared.metadata["nexusAclAudit"]["events"]
        .as_array()
        .unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[2]["from"], "lead");
    assert_eq!(events[2]["to"], serde_json::Value::Null);
    assert_eq!(events[2]["revision"], 3);

    // An operator replace that keeps role and audit, and a no-op role merge, add no event.
    let same = repo
        .write_agent_metadata_as(
            "a_1",
            &serde_json::json!({
                "nexusAclAudit": cleared.metadata["nexusAclAudit"].clone(),
                "note": "kept"
            }),
            Some(3),
            true,
            &writer,
        )
        .await
        .unwrap();
    assert_eq!(
        same.metadata["nexusAclAudit"]["events"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn internal_acl_audit_writer_still_updates_the_protected_key() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    let seeded = seed_role_and_audit(&repo).await;
    let patch = serde_json::json!({
        "nexusAclAudit": nexus_store::repos::agent_acl_audit_with_event(
            &seeded,
            serde_json::json!({ "op": "revoke" }),
        )
    });
    let updated = repo
        .merge_patch("nexus", MetadataEntity::Agent, "a_1", &patch, Some(1))
        .await
        .unwrap();
    assert_eq!(updated.revision, 2);
    assert_eq!(updated.metadata["nexusAclAudit"]["last"]["op"], "revoke");
    assert_eq!(
        updated.metadata["nexusAclAudit"]["events"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

async fn seed_entities(store: &Store, project: &str) {
    store
        .conn
        .execute(
            "INSERT INTO messages (message_id, from_name, kind, project, created_at) \
             VALUES ('m_1', 'bianca', 'dm', ?1, 1)",
            libsql::params![project],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, project, created_at) \
             VALUES ('s_1', 'bianca', ?1, 1)",
            libsql::params![project],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO threads (thread_id, name, project, created_at) \
             VALUES ('t_1', 'design', ?1, 1)",
            libsql::params![project],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO agents (agent_id, name, project, tier, created_at) \
             VALUES ('a_1', 'bianca', ?1, 'agent', 1)",
            libsql::params![project],
        )
        .await
        .unwrap();
}

async fn seed_agent_collision(store: &Store) {
    store
        .identity_conn()
        .execute(
            "INSERT INTO agents (agent_id, name, project, tier, metadata_json, created_at) VALUES \
             ('a_alias_owner', 'a_collision', 'two', 'agent', '{\"identity\":\"alias\"}', 1), \
             ('a_collision', 'id-owner', 'one', 'agent', '{\"identity\":\"exact-id\"}', 2)",
            (),
        )
        .await
        .unwrap();
}

async fn seed_duplicate_agent_names(store: &Store) {
    store
        .identity_conn()
        .execute("DROP INDEX idx_agents_name_unique", ())
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "INSERT INTO agents (agent_id, name, project, tier, metadata_json, created_at) VALUES \
             ('a_duplicate_one', 'duplicate', 'one', 'agent', '{\"identity\":\"one\"}', 1), \
             ('a_duplicate_two', 'duplicate', 'two', 'agent', '{\"identity\":\"two\"}', 2)",
            (),
        )
        .await
        .unwrap();
}

async fn agent_metadata_by_id(store: &Store, agent_id: &str) -> serde_json::Value {
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT metadata_json FROM agents WHERE agent_id = ?1",
            libsql::params![agent_id],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap()
}

/// T-1296: a privileged agent writer (operator authority, not the human operator) may change an
/// agent's role, audited as itself, but never its default approval mode.
#[tokio::test]
async fn privileged_writer_sets_role_but_not_default_mode() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);
    let privileged = AgentMetadataWriter {
        operator: true,
        human_operator: false,
        actor: "triage".into(),
        actor_id: "agent:a_triage".into(),
        actor_project: "nexus".into(),
        at: 3_000,
    };
    let set = repo
        .write_agent_metadata_as("a_1", &serde_json::json!({ "role": "lead" }), Some(0), false, &privileged)
        .await
        .unwrap();
    assert_eq!(set.metadata["role"], "lead");
    assert_eq!(set.metadata["nexusAclAudit"]["last"]["actorId"], "agent:a_triage");
    let refused = repo
        .write_agent_metadata_as(
            "a_1",
            &serde_json::json!({ "default_mode": "skip-all" }),
            Some(1),
            false,
            &privileged,
        )
        .await
        .expect_err("a privileged agent never changes the approval mode");
    assert_forbidden(refused);
}

/// T-1615 (D-118a): optional custom avatar metadata on static Nexus agent identity
/// supports identicon variants and bounded raster images (PNG/JPEG/WebP <= 64 KiB),
/// rejecting SVG, mismatched magic bytes, unknown keys, and oversized payloads.
#[tokio::test]
async fn agent_avatar_metadata_validates_identicon_and_bounded_raster_images() {
    let store = migrated().await;
    seed_entities(&store, "nexus").await;
    let repo = Metadata::new(&store);

    // 1. Identicon variant round-trip and normalization
    let set_id = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({
                "avatar": { "kind": "identicon", "seed": "  vector-alt-7  ", "palette": "Cobalt" }
            }),
            Some(0),
        )
        .await
        .unwrap();
    assert_eq!(
        set_id.metadata["avatar"],
        serde_json::json!({ "kind": "identicon", "seed": "vector-alt-7", "palette": "cobalt" })
    );

    // 2. Bounded PNG image round-trip over an existing identicon (atomic replacement, no leftover seed/palette)
    let png_bytes: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00];
    let png_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, png_bytes);
    let set_img = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({
                "avatar": { "kind": "image", "mime": "image/png", "data": png_b64 }
            }),
            Some(1),
        )
        .await
        .unwrap();
    assert_eq!(set_img.metadata["avatar"]["kind"], "image");
    assert_eq!(set_img.metadata["avatar"]["mime"], "image/png");
    assert!(set_img.metadata["avatar"].get("seed").is_none());

    // 3. Rejects SVG (XSS guard)
    let svg_b64 = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        b"<svg onload=alert(1)/>",
    );
    assert!(matches!(
        repo.merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({
                "avatar": { "kind": "image", "mime": "image/svg+xml", "data": svg_b64 }
            }),
            Some(2),
        )
        .await
        .unwrap_err(),
        NexusError::Invalid(_)
    ));

    // 4. Rejects PNG MIME with non-PNG magic bytes
    assert!(matches!(
        repo.merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({
                "avatar": { "kind": "image", "mime": "image/png", "data": svg_b64 }
            }),
            Some(2),
        )
        .await
        .unwrap_err(),
        NexusError::Invalid(_)
    ));

    // 5. Rejects oversized PNG (> 64 KiB)
    let mut big_png = vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];
    big_png.resize(65_537, 0xAB);
    let big_b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &big_png);
    assert!(matches!(
        repo.merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({
                "avatar": { "kind": "image", "mime": "image/png", "data": big_b64 }
            }),
            Some(2),
        )
        .await
        .unwrap_err(),
        NexusError::Invalid(_)
    ));

    // 6. Rejects extra unknown keys (keeps Nexus identity strictly minimal)
    assert!(matches!(
        repo.merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({
                "avatar": { "kind": "identicon", "seed": "ok", "lensExtra": true }
            }),
            Some(2),
        )
        .await
        .unwrap_err(),
        NexusError::Invalid(_)
    ));

    // 7. Null resets avatar back to default
    let cleared = repo
        .merge_patch(
            "nexus",
            MetadataEntity::Agent,
            "a_1",
            &serde_json::json!({ "avatar": null }),
            Some(2),
        )
        .await
        .unwrap();
    assert!(cleared.metadata.get("avatar").is_none());
}

#[tokio::test]
async fn thread_metadata_refuses_ambiguous_id_vs_name_collision() {
    let store = migrated().await;
    store
        .conn
        .execute(
            "INSERT INTO threads (thread_id, project, name, created_at) VALUES (?1, 'nexus', ?2, 1000)",
            libsql::params!["th_collide", "alpha"],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO threads (thread_id, project, name, created_at) VALUES (?1, 'nexus', ?2, 1001)",
            libsql::params!["th_other", "th_collide"],
        )
        .await
        .unwrap();

    let repo = Metadata::new(&store);
    let err = repo
        .set(
            "nexus",
            MetadataEntity::Thread,
            "th_collide",
            &serde_json::json!({ "owner": "ambiguous" }),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, NexusError::Ambiguous(_)),
        "expected Ambiguous when untyped identifier matches one thread's id and another's name, got: {err:?}"
    );
}

#[test]
fn normalize_proxy_choice_token_maps_default_and_current_to_generic_only() {
    use nexus_store::repos::{normalize_proxy_choice_token, resolve_agent_proxy_choice};

    assert_eq!(normalize_proxy_choice_token("legacy"), Some("legacy"));
    assert_eq!(normalize_proxy_choice_token(" LEGACY "), Some("legacy"));
    assert_eq!(normalize_proxy_choice_token("default"), Some("generic"));
    assert_eq!(normalize_proxy_choice_token("current"), Some("generic"));
    assert_eq!(normalize_proxy_choice_token("generic"), Some("generic"));
    assert_eq!(normalize_proxy_choice_token("native"), Some("generic"));
    assert_eq!(normalize_proxy_choice_token("new"), Some("generic"));
    assert_eq!(normalize_proxy_choice_token("passthrough"), Some("generic"));
    assert_eq!(normalize_proxy_choice_token("unknown"), None);

    assert_eq!(resolve_agent_proxy_choice(None), "generic");
    assert_eq!(resolve_agent_proxy_choice(Some("{}")), "generic");
    assert_eq!(
        resolve_agent_proxy_choice(Some(r#"{"proxyChoice":"default"}"#)),
        "generic"
    );
    assert_eq!(
        resolve_agent_proxy_choice(Some(r#"{"proxyChoice":"current"}"#)),
        "generic"
    );
    assert_eq!(
        resolve_agent_proxy_choice(Some(r#"{"proxyChoice":"legacy"}"#)),
        "legacy"
    );
}
