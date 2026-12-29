//! Durable session-command queue transitions and atomic redirect promotion.

use nexus_common::NexusError;
use nexus_contracts::{AgentId, CommandQueueState, SessionId};
use nexus_store::command_kinds;
use nexus_store::repos::{
    CommandIntents, CommandQueue, NewCommandIntent, NewSession, PromptCommandOutcome, Sessions,
};
use nexus_store::{DaemonStore, Store};

async fn store() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, project, created_at) \
             VALUES ('s_osprey', 'a_osprey', 'osprey', 'codex', 'agent', 'default', 1)",
            (),
        )
        .await
        .unwrap();
    store
}

fn prompt(command_id: &str, created_at: i64) -> NewCommandIntent {
    NewCommandIntent {
        command_id: command_id.into(),
        kind: command_kinds::harness::PROMPT.into(),
        project: "default".into(),
        caller_name: "Alex".into(),
        caller_session_id: Some("local-operator".into()),
        caller_agent_id: None,
        caller_runtime_id: Some("local-operator".into()),
        caller_client_key: None,
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: Some(format!("cm_{command_id}")),
        request_json: format!(
            r#"{{"name":"osprey","text":"continue","clientMessageId":"cm_{command_id}"}}"#
        ),
        created_at,
    }
}

#[tokio::test]
async fn original_submission_lookup_is_owned_exact_and_not_viewport_limited() {
    let store = store().await;
    store.identity_conn().execute_batch(
        "INSERT INTO agents (agent_id, project, name, tier, created_at) VALUES ('a_osprey', 'default', 'osprey', 'agent', 1);
         INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES ('s_osprey', 'a_osprey', 'codex', 1, 1);"
    ).await.unwrap();
    let requester: nexus_contracts::DaemonIpcCaller = serde_json::from_value(serde_json::json!({
        "project": "default", "sessionId": "local-operator", "runtimeId": "local-operator",
        "kind": "human", "tier": "admin"
    }))
    .unwrap();
    let intents = CommandIntents::new(&store);
    for index in 0..105 {
        let id = format!("cmd_{index}");
        let mut entry = prompt(&id, index);
        entry.request_json = serde_json::json!({
            "agentId": "a_osprey", "expectedSessionId": "s_osprey", "text": "original",
            "clientMessageId": format!("cm_{id}")
        })
        .to_string();
        intents.insert_pending(entry).await.unwrap();
    }
    let queue = CommandQueue::new(&store);
    let found = queue
        .snapshot_for_submission(
            &AgentId("a_osprey".into()),
            "s_osprey",
            "cm_cmd_104",
            &requester,
        )
        .await
        .unwrap();
    assert_eq!(
        found.commands.len(),
        1,
        "lookup is not the bounded queue viewport"
    );
    assert_eq!(found.commands[0].command_id, "cmd_104");
    assert_eq!(found.commands[0].correlation_owned, Some(true));
    assert_eq!(found.commands[0].state, CommandQueueState::Queued);
    let mut other = requester.clone();
    other.session_id = Some("other-human".into());
    assert!(queue
        .snapshot_for_submission(
            &AgentId("a_osprey".into()),
            "s_osprey",
            "cm_cmd_104",
            &other
        )
        .await
        .unwrap()
        .commands
        .is_empty());
    assert!(queue
        .snapshot_for_submission(
            &AgentId("a_osprey".into()),
            "s_osprey",
            "absent",
            &requester
        )
        .await
        .unwrap()
        .commands
        .is_empty());
    assert!(queue
        .snapshot_for_submission(
            &AgentId("a_other".into()),
            "s_osprey",
            "cm_cmd_104",
            &requester
        )
        .await
        .is_err());
    for invalid in [
        "".to_string(),
        " ".to_string(),
        "a\nb".to_string(),
        "x".repeat(257),
    ] {
        assert!(queue
            .snapshot_for_submission(
                &AgentId("a_osprey".into()),
                "s_osprey",
                &invalid,
                &requester
            )
            .await
            .is_err());
    }
    assert_eq!(
        intents.get("cmd_104").await.unwrap().unwrap().status,
        "pending"
    );
}

#[tokio::test]
async fn exact_receipt_retains_original_owned_session_after_rebind() {
    let store = store().await;
    store.identity_conn().execute_batch(
        "INSERT INTO agents (agent_id, project, name, tier, created_at) VALUES ('a_osprey', 'default', 'osprey', 'agent', 1);
         INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES ('s_osprey', 'a_osprey', 'codex', 1, 1);"
    ).await.unwrap();
    let intents = CommandIntents::new(&store);
    let mut original = prompt("cmd_original", 1);
    original.request_json = serde_json::json!({
        "agentId": "a_osprey", "expectedSessionId": "s_osprey", "sessionId": "s_caller",
        "text": "original exact command", "clientMessageId": "cm_original"
    })
    .to_string();
    intents.insert_pending(original).await.unwrap();
    store.identity_conn().execute_batch(
        "UPDATE agent_runtimes SET active = 0, stopped_at = 2;
         INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES ('s_new', 'a_osprey', 'codex', 1, 2);"
    ).await.unwrap();
    store.conn.execute_batch("INSERT INTO sessions (session_id, agent_id, name, agent, kind, project, created_at) VALUES ('s_new', 'a_osprey', 'osprey-new', 'codex', 'agent', 'default', 2);").await.unwrap();
    let claimed = intents
        .claim_next_kind(3, 100, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&claimed, 3)
        .await
        .unwrap());
    assert!(intents
        .settle_prompt_claim(
            &claimed,
            PromptCommandOutcome::Rejected(
                r#"{"code":-32602,"message":"exact session is no longer active"}"#
            ),
            4
        )
        .await
        .unwrap());
    let receipt = intents.receipt("cmd_original").await.unwrap().unwrap();
    assert_eq!(receipt.session_id.as_deref(), Some("s_osprey"));
    let events = CommandQueue::new(&store).events_after(0).await.unwrap();
    assert!(events
        .events
        .iter()
        .all(|event| event.session_id.as_deref() == Some("s_osprey")));
    let current = CommandQueue::new(&store)
        .snapshot_with_active_sessions(None, Some(&AgentId("a_osprey".into())), &[])
        .await
        .unwrap();
    assert_eq!(current.session_id.as_deref(), Some("s_new"));
    assert!(
        current.commands.is_empty(),
        "S1 commands must never be relabelled as S2"
    );
    for index in 0..105 {
        let mut newer = prompt(&format!("cmd_new_{index}"), 5 + index);
        newer.request_json =
            serde_json::json!({"agentId":"a_osprey", "expectedSessionId":"s_new", "text":"new lane"})
                .to_string();
        intents.insert_pending(newer).await.unwrap();
    }
    let retained = CommandQueue::new(&store)
        .snapshot_for_requester(
            None,
            Some(&AgentId("a_osprey".into())),
            Some("s_osprey"),
            &[SessionId("s_new".into())],
            None,
        )
        .await
        .unwrap();
    assert_eq!(retained.session_id.as_deref(), Some("s_osprey"));
    assert!(!retained.turn_active);
    assert_eq!(retained.commands.len(), 1);
    assert_eq!(retained.commands[0].error_code, Some(-32602));
    assert_eq!(retained.commands[0].state, CommandQueueState::Failed);
    for (agent, session) in [
        (Some("a_other"), "s_osprey"),
        (None, "s_osprey"),
        (Some("a_osprey"), ""),
        (Some("a_osprey"), "unknown"),
    ] {
        assert!(CommandQueue::new(&store)
            .snapshot_for_requester(
                None,
                agent.map(|id| AgentId(id.into())).as_ref(),
                Some(session),
                &[],
                None
            )
            .await
            .is_err());
    }
}

#[tokio::test]
async fn forged_exact_pair_never_projects_sender_or_event_session_as_target() {
    let store = store().await;
    store.identity_conn().execute_batch(
        "INSERT INTO agents (agent_id, project, name, tier, created_at) VALUES ('a_other', 'default', 'other', 'agent', 1);
         INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES ('s_other', 'a_other', 'codex', 1, 1);"
    ).await.unwrap();
    let mut forged = prompt("cmd_forged", 1);
    forged.request_json = serde_json::json!({"name":"osprey", "agentId":"a_osprey", "expectedSessionId":"s_other", "sessionId":"s_other", "text":"private A text"}).to_string();
    CommandIntents::new(&store)
        .insert_pending(forged)
        .await
        .unwrap();
    let page = CommandQueue::new(&store).events_after(0).await.unwrap();
    assert!(
        page.events.is_empty(),
        "a forged pair must not become a terminal target"
    );
    assert_eq!(
        page.next_seq, 1,
        "filtered facts must advance the global cursor"
    );
    assert!(CommandIntents::new(&store)
        .receipt("cmd_forged")
        .await
        .unwrap()
        .unwrap()
        .session_id
        .is_none());
}

#[tokio::test]
async fn ownerless_legacy_and_filtered_pages_never_supply_lane_authority() {
    let store = store().await;
    let intents = CommandIntents::new(&store);
    intents
        .insert_pending(prompt("cmd_ownerless", 1))
        .await
        .unwrap();
    store
        .conn
        .execute("UPDATE sessions SET agent_id = NULL", ())
        .await
        .unwrap();
    assert!(CommandQueue::new(&store)
        .events_after(0)
        .await
        .unwrap()
        .events
        .is_empty());
    assert!(intents
        .receipt("cmd_ownerless")
        .await
        .unwrap()
        .unwrap()
        .session_id
        .is_none());
    for i in 0..505 {
        let mut invalid = prompt(&format!("cmd_bad_{i}"), i + 2);
        invalid.request_json = serde_json::json!({"agentId":"a_osprey", "expectedSessionId":null, "sessionId":"s_osprey", "text":"must not leak"}).to_string();
        intents.insert_pending(invalid).await.unwrap();
    }
    let first = CommandQueue::new(&store).events_after(0).await.unwrap();
    assert!(first.events.is_empty());
    assert_eq!(first.next_seq, 500);
    assert!(!first.gap);
    let second = CommandQueue::new(&store)
        .events_after(first.next_seq)
        .await
        .unwrap();
    assert!(second.events.is_empty());
    assert_eq!(second.next_seq, 506);
    assert!(!second.gap);
}

#[tokio::test]
async fn pending_prompt_promotes_in_place_with_stable_ids() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt("cmd_promote", 1)).await.unwrap();

    assert!(repo
        .promote_pending_prompt_to_steer("cmd_promote")
        .await
        .unwrap());

    let row = repo.get("cmd_promote").await.unwrap().unwrap();
    assert_eq!(row.command_id, "cmd_promote");
    assert_eq!(row.idempotency_key.as_deref(), Some("cm_cmd_promote"));
    assert_eq!(row.kind, command_kinds::harness::STEER);
    assert_eq!(row.status, "pending");
    assert_eq!(row.revision, 2);
    let mut retry = prompt("cmd_promote", 2);
    retry.command_id = "cmd_retry".into();
    assert_eq!(
        repo.insert_pending_idempotent(retry).await.unwrap(),
        "cmd_promote"
    );
    let mut count = store
        .conn
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap();
    assert_eq!(
        count.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        1
    );
}

#[tokio::test]
async fn claim_wins_promotion_without_duplicate_or_loss() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt("cmd_claimed", 1)).await.unwrap();
    let claimed = repo
        .claim_next_kind(10, 1_000, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .unwrap();

    assert!(!repo
        .promote_pending_prompt_to_steer("cmd_claimed")
        .await
        .unwrap());
    assert!(repo
        .mark_prompt_started_for_claim(&claimed, 11)
        .await
        .unwrap());

    let row = repo.get("cmd_claimed").await.unwrap().unwrap();
    assert_eq!(row.kind, command_kinds::harness::PROMPT);
    assert_eq!(row.status, "claimed");
    assert_eq!(row.started_at, Some(11));
    assert_eq!(row.revision, 3);
}

#[tokio::test]
async fn cancel_is_compare_and_set_against_pending_state() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt("cmd_cancel", 1)).await.unwrap();

    assert!(repo.cancel_pending_prompt("cmd_cancel", 20).await.unwrap());
    assert!(!repo.cancel_pending_prompt("cmd_cancel", 21).await.unwrap());
    let row = repo.get("cmd_cancel").await.unwrap().unwrap();
    assert_eq!(row.status, "cancelled");
    assert_eq!(row.completed_at, Some(20));
    assert_eq!(row.revision, 2);
}

#[tokio::test]
async fn command_event_projection_records_every_revision_in_order() {
    let store = store().await;
    let repo = CommandIntents::new(&store);
    repo.insert_pending(prompt("cmd_lifecycle", 1))
        .await
        .unwrap();
    // Later transitions retain the session resolved at enqueue even if its display name changes
    // before the daemon claims the command.
    store
        .conn
        .execute(
            "UPDATE sessions SET name = 'osprey-renamed' WHERE session_id = 's_osprey'",
            (),
        )
        .await
        .unwrap();
    let claimed = repo
        .claim_next_kind(10, 1_000, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&claimed, 11)
        .await
        .unwrap());
    assert!(repo
        .settle_prompt_claim(
            &claimed,
            PromptCommandOutcome::Completed(r#"{"accepted":true}"#),
            12
        )
        .await
        .unwrap());

    let mut rows = store
        .conn
        .query(
            "SELECT session_id, state, mode, revision FROM command_intent_events \
             WHERE command_id = 'cmd_lifecycle' ORDER BY seq",
            (),
        )
        .await
        .unwrap();
    let mut events = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        events.push((
            row.get::<String>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<String>(2).unwrap(),
            row.get::<i64>(3).unwrap(),
        ));
    }
    assert_eq!(
        events,
        vec![
            ("s_osprey".into(), "queued".into(), "queue".into(), 1),
            ("s_osprey".into(), "claimed".into(), "queue".into(), 2),
            ("s_osprey".into(), "started".into(), "queue".into(), 3),
            ("s_osprey".into(), "completed".into(), "queue".into(), 4),
        ]
    );
}

#[tokio::test]
async fn queue_event_cursor_is_visible_to_insert_returning() {
    let store = store().await;
    let mut rows = store
        .conn
        .query(
            "INSERT INTO command_intents (command_id, kind, status, project, caller_name, \
             request_json, attempts, revision, created_at) VALUES \
             ('cmd_returning', 'harness.prompt', 'pending', 'default', 'Alex', \
              '{\"name\":\"osprey\",\"text\":\"continue\",\"clientMessageId\":\"cm_returning\"}', \
              0, 1, 1) RETURNING revision, \
             (SELECT session_id FROM command_intent_events WHERE command_id = 'cmd_returning' \
              ORDER BY seq DESC LIMIT 1), \
             (SELECT seq FROM command_intent_events WHERE command_id = 'cmd_returning' \
              ORDER BY seq DESC LIMIT 1)",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 1);
    assert_eq!(row.get::<String>(1).unwrap(), "s_osprey");
    assert_eq!(row.get::<i64>(2).unwrap(), 1);
}

#[tokio::test]
async fn typed_snapshot_projects_daemon_queue_truth_for_name_or_agent_id() {
    let store = store().await;
    let intents = CommandIntents::new(&store);
    intents
        .insert_pending(prompt("cmd_snapshot", 10))
        .await
        .unwrap();
    let queue = CommandQueue::new(&store);
    let active = vec![SessionId("s_osprey".into())];

    let by_name = queue
        .snapshot_with_active_sessions(Some("osprey"), None, &active)
        .await
        .unwrap();
    assert_eq!(by_name.target, "osprey");
    assert_eq!(by_name.session_id.as_deref(), Some("s_osprey"));
    assert!(by_name.turn_active);
    assert_eq!(
        by_name.steer_capability,
        nexus_contracts::SteerCapability::None
    );
    assert_eq!(by_name.seq, 1);
    assert_eq!(by_name.revision, 1);
    assert_eq!(by_name.commands.len(), 1);
    assert_eq!(by_name.commands[0].command_id, "cmd_snapshot");
    assert_eq!(
        by_name.commands[0].client_message_id.as_deref(),
        Some("cm_cmd_snapshot")
    );
    assert_eq!(by_name.commands[0].state, CommandQueueState::Queued);
    assert_eq!(by_name.commands[0].text, "continue");

    let by_id = queue
        .snapshot_with_active_sessions(
            Some("stale-display-name"),
            Some(&AgentId("a_osprey".into())),
            &active,
        )
        .await
        .unwrap();
    assert_eq!(by_id.target, "osprey");
    assert_eq!(by_id.commands[0].command_id, "cmd_snapshot");

    let id_only = queue
        .snapshot_with_active_sessions(None, Some(&AgentId("a_osprey".into())), &active)
        .await
        .unwrap();
    assert_eq!(id_only.target, "osprey");
    assert_eq!(id_only.session_id.as_deref(), Some("s_osprey"));
    assert_eq!(id_only.commands[0].command_id, "cmd_snapshot");
}

#[tokio::test]
async fn name_only_queue_target_rejects_ambiguous_legacy_sessions() {
    let store = store().await;
    store
        .conn
        .execute("DROP INDEX idx_sessions_name", ())
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, name, agent, kind, tier, project, created_at) \
             VALUES ('s_osprey_duplicate', 'osprey', 'claude', 'agent', 'agent', 'other', 2)",
            (),
        )
        .await
        .unwrap();

    let error = CommandQueue::new(&store)
        .snapshot_with_active_sessions(Some("osprey"), None, &[])
        .await
        .unwrap_err();

    assert!(matches!(error, NexusError::Ambiguous(_)));
}

#[tokio::test]
async fn split_store_snapshot_reads_runtime_from_transport_and_queue_from_identity() {
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.compatibility_store();
    let session_id = SessionId("s_split".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("split-agent".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("split-client".into()),
            cwd: None,
            project: "other-metadata".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&session_id, "a_split")
        .await
        .unwrap();
    CommandIntents::new(&store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_split".into(),
            kind: command_kinds::harness::PROMPT.into(),
            project: "default".into(),
            caller_name: "Alex".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("cm_split".into()),
            request_json: serde_json::json!({
                "name": "split-agent",
                "agentId": "a_split",
                "text": "split truth",
                "clientMessageId": "cm_split"
            })
            .to_string(),
            created_at: 1,
        })
        .await
        .unwrap();

    let snapshot = CommandQueue::new(&store)
        .snapshot_with_active_sessions(None, Some(&AgentId("a_split".into())), &[session_id])
        .await
        .unwrap();
    assert!(snapshot.turn_active);
    assert_eq!(snapshot.session_id.as_deref(), Some("s_split"));
    // A raw split-store insert with no original target event is not historical target proof.
    assert!(snapshot.commands.is_empty());
}

#[tokio::test]
async fn typed_transition_read_is_bounded_and_reports_cursor_gaps() {
    let store = store().await;
    let intents = CommandIntents::new(&store);
    intents
        .insert_pending(prompt("cmd_events", 1))
        .await
        .unwrap();
    let mut interleaved = prompt("cmd_other_metadata", 2);
    interleaved.project = "other-metadata".into();
    intents.insert_pending(interleaved).await.unwrap();
    let claimed = intents
        .claim_next_kind(10, 1_000, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&claimed, 11)
        .await
        .unwrap());
    assert!(intents
        .settle_prompt_claim(
            &claimed,
            PromptCommandOutcome::Completed(r#"{"accepted":true}"#),
            12
        )
        .await
        .unwrap());
    let queue = CommandQueue::new(&store);

    let page = queue.events_after(1).await.unwrap();
    assert_eq!(page.next_seq, 5);
    assert_eq!(page.latest_seq, 5);
    assert!(!page.gap);
    assert_eq!(
        page.events
            .iter()
            .map(|event| event.state)
            .collect::<Vec<_>>(),
        vec![
            CommandQueueState::Queued,
            CommandQueueState::Claimed,
            CommandQueueState::Started,
            CommandQueueState::Completed,
        ]
    );

    store
        .conn
        .execute("DELETE FROM command_intent_events WHERE seq = 2", ())
        .await
        .unwrap();
    let gap = queue.events_after(1).await.unwrap();
    assert!(gap.gap);
    assert!(gap.events.is_empty());
    assert_eq!(gap.next_seq, 3);
    assert_eq!(gap.latest_seq, 5);
}

#[tokio::test]
async fn terminal_command_events_preserve_kind_and_authenticated_caller_for_every_session_action() {
    let store = store().await;
    let intents = CommandIntents::new(&store);

    for (offset, kind) in [
        command_kinds::harness::PROMPT,
        command_kinds::harness::STEER,
        command_kinds::harness::INTERRUPT,
        command_kinds::harness::COMPACT,
    ]
    .into_iter()
    .enumerate()
    {
        let command_id = format!("cmd_receipt_{offset}");
        let client_message_id = format!("cm_receipt_{offset}");
        intents
            .insert_pending(NewCommandIntent {
                command_id: command_id.clone(),
                kind: kind.into(),
                project: "presentation-only".into(),
                caller_name: "Operator".into(),
                caller_session_id: Some("s_human".into()),
                caller_agent_id: None,
                caller_runtime_id: Some("s_human".into()),
                caller_client_key: Some("nexus_ck_human".into()),
                caller_principal_id: None,
                caller_kind: Some("human".into()),
                caller_tier: Some("admin".into()),
                idempotency_key: Some(client_message_id.clone()),
                request_json: serde_json::json!({
                    "name": "osprey",
                    "agentId": "a_osprey",
                    "clientMessageId": client_message_id,
                    "text": "only prompt and steer require text"
                })
                .to_string(),
                created_at: 100 + offset as i64,
            })
            .await
            .unwrap();
        let claimed = intents
            .claim_next_kind(200 + offset as i64, 1_000, kind)
            .await
            .unwrap()
            .unwrap();
        intents
            .mark_done_for_claim(
                &command_id,
                claimed.claimed_at.unwrap(),
                r#"{"ok":true}"#,
                300 + offset as i64,
            )
            .await
            .unwrap();
    }

    let events = CommandQueue::new(&store)
        .events_after(0)
        .await
        .unwrap()
        .events
        .into_iter()
        .filter(|event| event.state == CommandQueueState::Completed)
        .collect::<Vec<_>>();

    assert_eq!(events.len(), 4);
    assert_eq!(
        events
            .iter()
            .map(|event| event.command_kind.as_str())
            .collect::<Vec<_>>(),
        vec![
            command_kinds::harness::PROMPT,
            command_kinds::harness::STEER,
            command_kinds::harness::INTERRUPT,
            command_kinds::harness::COMPACT,
        ]
    );
    for event in events {
        assert_eq!(event.session_id.as_deref(), Some("s_osprey"));
        assert_eq!(event.caller_name, "Operator");
        assert_eq!(event.caller_session_id.as_deref(), Some("s_human"));
        assert_eq!(event.caller_agent_id, None);
        assert_eq!(event.caller_kind.as_deref(), Some("local.human"));
        assert!(event
            .client_message_id
            .as_deref()
            .unwrap()
            .starts_with("cm_receipt_"));
    }
}

#[tokio::test]
async fn retention_reaps_only_completed_mutation_receipts() {
    let store = store().await;
    store
        .conn
        .execute(
            "INSERT INTO command_queue_mutations \
             (project, client_mutation_id, request_json, response_status, response_json, created_at) \
             VALUES ('default', 'mut_done', '{}', 200, '{}', 1), \
                    ('default', 'mut_open', '{}', NULL, NULL, 1)",
            (),
        )
        .await
        .unwrap();

    assert_eq!(
        CommandIntents::new(&store)
            .reap_terminal_older_than(10)
            .await
            .unwrap(),
        0
    );
    let mut rows = store
        .conn
        .query(
            "SELECT client_mutation_id FROM command_queue_mutations ORDER BY client_mutation_id",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        "mut_open"
    );
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
async fn confirm_prompt_delivered_closes_native_queued_in_snapshot_and_transitions() {
    for split in [false, true] {
        let daemon = if split {
            Some(DaemonStore::open(":memory:").await.unwrap())
        } else {
            None
        };
        let store = match &daemon {
            Some(daemon) => {
                let s = daemon.compatibility_store();
                Sessions::new(&s)
                    .create(NewSession {
                        session_id: SessionId("s_osprey".into()),
                        name: Some("osprey".into()),
                        agent: Some("codex".into()),
                        kind: "agent".into(),
                        role: None,
                        tier: "agent".into(),
                        harness_session_id: None,
                        client_key: None,
                        cwd: None,
                        project: "default".into(),
                        transport: Some("codex-appserver".into()),
                    })
                    .await
                    .unwrap();
                Sessions::new(&s)
                    .set_agent_id(&SessionId("s_osprey".into()), "a_osprey")
                    .await
                    .unwrap();
                s
            }
            None => store().await,
        };

        let intents = CommandIntents::new(&store);
        let queue = CommandQueue::new(&store);
        nexus_store::repos::DaemonState::new(&store)
            .set_boot_epoch("boot_confirm", 10)
            .await
            .unwrap();
        store
            .identity_conn()
            .execute(
                "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, presence, active, started_at) \
                 VALUES ('s_osprey', 'a_osprey', 'codex', 'codex-appserver', 'online', 1, 50)",
                (),
            )
            .await
            .unwrap();
        let mut row = prompt("cmd_nq", 10);
        if split {
            row.request_json = r#"{"name":"osprey","agentId":"a_osprey","sessionId":"s_osprey","text":"continue","clientMessageId":"cm_cmd_nq"}"#.into();
        }
        intents.insert_pending(row).await.unwrap();
        let claimed = intents.claim_next(100, 5_000).await.unwrap().unwrap();
        assert!(intents
            .mark_prompt_started_for_claim(&claimed, 110)
            .await
            .unwrap());
        let native_queued_json = r#"{"delivered":false,"accepted":true,"receipt":"native_queued","bootEpoch":"boot_confirm","bindingEpoch":"0","sessionId":"s_osprey","clientMessageId":"cm_cmd_nq"}"#;
        assert!(intents
            .settle_prompt_claim(
                &claimed,
                PromptCommandOutcome::Completed(native_queued_json),
                120,
            )
            .await
            .unwrap());

        let before = queue
            .snapshot_with_active_sessions(Some("osprey"), None, &[])
            .await
            .unwrap();
        assert_eq!(before.commands.len(), 1);
        assert_eq!(before.commands[0].state, CommandQueueState::Completed);
        assert_eq!(before.commands[0].native_queued, Some(true));
        let rev_before = before.commands[0].revision;
        let seq_before = before.seq;

        let delivered_json =
            r#"{"delivered":true,"sessionId":"s_osprey","clientMessageId":"cm_cmd_nq"}"#;
        // Wrong attempt count is rejected.
        assert!(!intents
            .confirm_prompt_delivered("cmd_nq", claimed.attempts + 1, delivered_json)
            .await
            .unwrap());
        // Exact claim closes native_queued, bumps revision, and emits a closing transition.
        assert!(intents
            .confirm_prompt_delivered("cmd_nq", claimed.attempts, delivered_json)
            .await
            .unwrap());
        // Repeat confirmation is idempotent and does not emit a duplicate transition.
        assert!(!intents
            .confirm_prompt_delivered("cmd_nq", claimed.attempts, delivered_json)
            .await
            .unwrap());

        let after = queue
            .snapshot_with_active_sessions(Some("osprey"), None, &[])
            .await
            .unwrap();
        assert_eq!(after.commands.len(), 1);
        assert_eq!(after.commands[0].state, CommandQueueState::Completed);
        assert_eq!(after.commands[0].native_queued, None);
        assert_eq!(after.commands[0].revision, rev_before + 1);
        assert!(after.seq > seq_before);

        let page = queue.events_after(seq_before).await.unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].command_id, "cmd_nq");
        assert_eq!(page.events[0].state, CommandQueueState::Completed);
        assert_eq!(page.events[0].native_queued, None);
        assert_eq!(page.events[0].revision, rev_before + 1);

        let persisted = intents.get("cmd_nq").await.unwrap().unwrap();
        assert_eq!(persisted.result_json.as_deref(), Some(delivered_json));
    }
}

#[tokio::test]
async fn confirm_prompt_delivered_guards_status_and_closes_transport_written() {
    let store = store().await;
    let intents = CommandIntents::new(&store);

    // Pending row cannot be confirmed.
    intents
        .insert_pending(prompt("cmd_pending", 1))
        .await
        .unwrap();
    assert!(!intents
        .confirm_prompt_delivered("cmd_pending", 0, r#"{"delivered":true}"#)
        .await
        .unwrap());

    // Claimed row cannot be confirmed before settlement.
    let claimed = intents.claim_next(10, 5_000).await.unwrap().unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&claimed, 15)
        .await
        .unwrap());
    assert!(!intents
        .confirm_prompt_delivered("cmd_pending", claimed.attempts, r#"{"delivered":true}"#)
        .await
        .unwrap());

    // transport_written settles to delivered:true cleanly.
    let written_json = r#"{"delivered":false,"accepted":true,"receipt":"transport_written","sessionId":"s_osprey","clientMessageId":"cm_cmd_pending"}"#;
    assert!(intents
        .settle_prompt_claim(
            &claimed,
            PromptCommandOutcome::AcceptedByTransport(written_json),
            20,
        )
        .await
        .unwrap());
    assert!(intents
        .confirm_prompt_delivered(
            "cmd_pending",
            claimed.attempts,
            r#"{"delivered":true,"sessionId":"s_osprey","clientMessageId":"cm_cmd_pending"}"#,
        )
        .await
        .unwrap());

    // Error row cannot be confirmed.
    intents.insert_pending(prompt("cmd_err", 2)).await.unwrap();
    let err_claim = intents.claim_next(30, 5_000).await.unwrap().unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&err_claim, 35)
        .await
        .unwrap());
    assert!(intents
        .settle_prompt_claim(&err_claim, PromptCommandOutcome::Uncertain, 40)
        .await
        .unwrap());
    assert!(!intents
        .confirm_prompt_delivered("cmd_err", err_claim.attempts, r#"{"delivered":true}"#)
        .await
        .unwrap());
}

#[tokio::test]
async fn same_id_restart_adoption_and_respawn_fence_native_queued_with_started_at_retained() {
    let store = store().await;
    let daemon_state = nexus_store::repos::DaemonState::new(&store);
    let runtimes = nexus_store::repos::AgentRuntimes::new(&store);
    let intents = CommandIntents::new(&store);
    let queue = CommandQueue::new(&store);

    daemon_state.set_boot_epoch("boot_1", 100).await.unwrap();
    store
        .identity_conn()
        .execute(
            "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, presence, active, started_at) \
             VALUES ('s_osprey', 'a_osprey', 'claude', 'pty', 'online', 1, 100)",
            (),
        )
        .await
        .unwrap();

    // Legacy unowned receipt without bootEpoch/bindingEpoch never surfaces nativeQueued.
    intents
        .insert_pending(prompt("cmd_legacy_nq", 110))
        .await
        .unwrap();
    let legacy_claim = intents.claim_next(115, 5_000).await.unwrap().unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&legacy_claim, 116)
        .await
        .unwrap());
    let legacy_json = r#"{"delivered":false,"accepted":true,"receipt":"native_queued","sessionId":"s_osprey","clientMessageId":"cm_cmd_legacy_nq"}"#;
    assert!(intents
        .settle_prompt_claim(
            &legacy_claim,
            PromptCommandOutcome::Completed(legacy_json),
            120
        )
        .await
        .unwrap());

    // Current-owner acknowledgement in boot_1 at completed_at = 200 (runtime started_at = 100).
    let binding_1 = daemon_state
        .runtime_binding_epoch("s_osprey")
        .await
        .unwrap();
    intents
        .insert_pending(prompt("cmd_boot1_nq", 150))
        .await
        .unwrap();
    let boot1_claim = intents.claim_next(160, 5_000).await.unwrap().unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&boot1_claim, 170)
        .await
        .unwrap());
    let boot1_json = format!(
        r#"{{"delivered":false,"accepted":true,"receipt":"native_queued","bootEpoch":"boot_1","bindingEpoch":"{binding_1}","sessionId":"s_osprey","clientMessageId":"cm_cmd_boot1_nq"}}"#
    );
    assert!(intents
        .settle_prompt_claim(
            &boot1_claim,
            PromptCommandOutcome::Completed(&boot1_json),
            200
        )
        .await
        .unwrap());

    // Routine liveness refresh on an already-active runtime preserves current ownership.
    runtimes.mark_live("s_osprey").await.unwrap();
    runtimes.set_active("s_osprey", true).await.unwrap();
    let snap_before = queue
        .snapshot_with_active_sessions(Some("osprey"), None, &[])
        .await
        .unwrap();
    assert_eq!(
        snap_before
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_legacy_nq")
            .unwrap()
            .native_queued,
        None
    );
    assert_eq!(
        snap_before
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_boot1_nq")
            .unwrap()
            .native_queued,
        Some(true)
    );
    let events_before = queue.events_after(0).await.unwrap().events;
    assert_eq!(
        events_before
            .iter()
            .find(|e| e.command_id == "cmd_boot1_nq" && e.state == CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        Some(true)
    );

    // 1. Daemon restarts at t=500 (boot_2) and adopts the same runtime ID via mark_live.
    // agent_runtimes.started_at remains 100 (creation time preserved).
    daemon_state.set_boot_epoch("boot_2", 500).await.unwrap();
    runtimes.mark_live("s_osprey").await.unwrap();
    assert_eq!(
        runtimes
            .find_by_runtime_id("s_osprey")
            .await
            .unwrap()
            .unwrap()
            .started_at,
        100
    );

    let binding_2 = daemon_state
        .runtime_binding_epoch("s_osprey")
        .await
        .unwrap();
    intents
        .insert_pending(prompt("cmd_boot2_nq", 550))
        .await
        .unwrap();
    let boot2_claim = intents.claim_next(560, 5_000).await.unwrap().unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&boot2_claim, 570)
        .await
        .unwrap());
    let boot2_json = format!(
        r#"{{"delivered":false,"accepted":true,"receipt":"native_queued","bootEpoch":"boot_2","bindingEpoch":"{binding_2}","sessionId":"s_osprey","clientMessageId":"cm_cmd_boot2_nq"}}"#
    );
    assert!(intents
        .settle_prompt_claim(
            &boot2_claim,
            PromptCommandOutcome::Completed(&boot2_json),
            600
        )
        .await
        .unwrap());

    let snap_after_boot = queue
        .snapshot_with_active_sessions(Some("osprey"), None, &[])
        .await
        .unwrap();
    assert_eq!(
        snap_after_boot
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_boot1_nq")
            .unwrap()
            .native_queued,
        None
    );
    assert_eq!(
        snap_after_boot
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_boot2_nq")
            .unwrap()
            .native_queued,
        Some(true)
    );
    let events_after_boot = queue.events_after(0).await.unwrap().events;
    assert_eq!(
        events_after_boot
            .iter()
            .find(|e| e.command_id == "cmd_boot1_nq" && e.state == CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        None
    );
    assert_eq!(
        events_after_boot
            .iter()
            .find(|e| e.command_id == "cmd_boot2_nq" && e.state == CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        Some(true)
    );
    // Old row retains its exact unconfirmed outcome (no fabricated delivery).
    let old_persisted: serde_json::Value = serde_json::from_str(
        intents
            .get("cmd_boot1_nq")
            .await
            .unwrap()
            .unwrap()
            .result_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(old_persisted["delivered"], false);
    assert_eq!(old_persisted["receipt"], "native_queued");

    // 2. Same-boot runtime stop + same-ID respawn via activate_selected (started_at STILL 100).
    runtimes.stop("s_osprey").await.unwrap();
    let snap_while_stopped = queue
        .snapshot_with_active_sessions(Some("osprey"), None, &[])
        .await
        .unwrap();
    assert_eq!(
        snap_while_stopped
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_boot2_nq")
            .unwrap()
            .native_queued,
        None
    );
    let activation = runtimes
        .activate_selected("s_osprey", "a_osprey", &[])
        .await
        .unwrap();
    assert!(matches!(
        activation,
        nexus_store::repos::agent_runtimes::SelectedRuntimeActivation::Applied(_)
    ));
    assert_eq!(
        runtimes
            .find_by_runtime_id("s_osprey")
            .await
            .unwrap()
            .unwrap()
            .started_at,
        100
    );

    let binding_3 = daemon_state
        .runtime_binding_epoch("s_osprey")
        .await
        .unwrap();
    assert_ne!(binding_3, binding_2);
    intents
        .insert_pending(prompt("cmd_respawn_nq", 700))
        .await
        .unwrap();
    let respawn_claim = intents.claim_next(710, 5_000).await.unwrap().unwrap();
    assert!(intents
        .mark_prompt_started_for_claim(&respawn_claim, 720)
        .await
        .unwrap());
    let respawn_json = format!(
        r#"{{"delivered":false,"accepted":true,"receipt":"native_queued","bootEpoch":"boot_2","bindingEpoch":"{binding_3}","sessionId":"s_osprey","clientMessageId":"cm_cmd_respawn_nq"}}"#
    );
    assert!(intents
        .settle_prompt_claim(
            &respawn_claim,
            PromptCommandOutcome::Completed(&respawn_json),
            730
        )
        .await
        .unwrap());

    let snap_after_respawn = queue
        .snapshot_with_active_sessions(Some("osprey"), None, &[])
        .await
        .unwrap();
    assert_eq!(
        snap_after_respawn
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_boot2_nq")
            .unwrap()
            .native_queued,
        None
    );
    assert_eq!(
        snap_after_respawn
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_respawn_nq")
            .unwrap()
            .native_queued,
        Some(true)
    );
    let events_after_respawn = queue.events_after(0).await.unwrap().events;
    assert_eq!(
        events_after_respawn
            .iter()
            .find(|e| e.command_id == "cmd_boot2_nq" && e.state == CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        None
    );
    assert_eq!(
        events_after_respawn
            .iter()
            .find(|e| e.command_id == "cmd_respawn_nq" && e.state == CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        Some(true)
    );
    let boot2_persisted: serde_json::Value = serde_json::from_str(
        intents
            .get("cmd_boot2_nq")
            .await
            .unwrap()
            .unwrap()
            .result_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(boot2_persisted["delivered"], false);
    assert_eq!(boot2_persisted["receipt"], "native_queued");
}

#[tokio::test]
async fn queue_entries_uses_index_without_scanning_history_and_preserves_order() {
    let store = store().await;
    store
        .identity_conn()
        .execute_batch(
            "INSERT INTO agents (agent_id, project, name, tier, created_at) VALUES ('a_osprey', 'default', 'osprey', 'agent', 1);
             INSERT INTO agent_runtimes (runtime_id, agent_id, harness, active, started_at) VALUES ('s_osprey', 'a_osprey', 'codex', 1, 1);",
        )
        .await
        .unwrap();

    let intents = CommandIntents::new(&store);
    for i in 0..500 {
        store
            .identity_conn()
            .execute(
                "INSERT INTO command_intents (command_id, kind, status, project, caller_name, request_json, created_at, completed_at)
                 VALUES (?1, 'inbox.subscription_next', 'done', 'default', 'osprey', '{}', ?2, ?2)",
                libsql::params![format!("sub_{i}"), i],
            )
            .await
            .unwrap();
    }

    let mut done_prompt = prompt("cmd_done", 10);
    done_prompt.request_json = serde_json::json!({
        "agentId": "a_osprey", "expectedSessionId": "s_osprey", "text": "finished",
        "clientMessageId": "cm_done"
    })
    .to_string();
    intents.insert_pending(done_prompt).await.unwrap();
    intents
        .mark_done("cmd_done", r#"{"ok":true}"#, 20)
        .await
        .unwrap();

    let mut claimed_prompt = prompt("cmd_claimed", 30);
    claimed_prompt.request_json = serde_json::json!({
        "agentId": "a_osprey", "expectedSessionId": "s_osprey", "text": "running",
        "clientMessageId": "cm_claimed"
    })
    .to_string();
    intents.insert_pending(claimed_prompt).await.unwrap();
    let _ = intents
        .claim_next_kind(35, 5_000, command_kinds::harness::PROMPT)
        .await
        .unwrap()
        .unwrap();

    let mut pending_steer = prompt("cmd_pending", 40);
    pending_steer.kind = command_kinds::harness::STEER.into();
    pending_steer.request_json = serde_json::json!({
        "agentId": "a_osprey", "expectedSessionId": "s_osprey", "text": "steer",
        "clientMessageId": "cm_pending"
    })
    .to_string();
    intents.insert_pending(pending_steer).await.unwrap();

    let sql = "EXPLAIN QUERY PLAN SELECT command_id, kind, status, request_json, error_json, revision, created_at, \
        claimed_at, started_at, completed_at, COALESCE((SELECT MAX(seq) \
        FROM command_intent_events e WHERE e.command_id = command_intents.command_id), 0), \
        (SELECT session_id FROM command_intent_events e WHERE e.command_id = command_intents.command_id ORDER BY seq LIMIT 1), result_json \
        FROM command_intents WHERE kind IN (?1, ?2) \
        AND (?8 IS NULL OR json_extract(request_json, '$.clientMessageId') = ?8) AND ( \
          (?3 = 1 AND json_extract(request_json, '$.agentId') = ?4) OR \
          (?3 = 0 AND json_extract(request_json, '$.agentId') IS NULL \
             AND json_extract(request_json, '$.name') = ?5) OR \
          (?6 = 1 AND command_id IN (SELECT command_id FROM command_intent_events \
             WHERE session_id = ?7)) \
        ) ORDER BY CASE WHEN status IN ('pending', 'claimed') THEN 0 ELSE 1 END, \
        created_at ASC";

    for (has_agent_id, agent_id, name, has_session_id, session_id, client_msg_id) in [
        (1i64, "a_osprey", "", 1i64, "s_osprey", None),
        (1i64, "a_osprey", "", 0i64, "", None),
        (0i64, "", "osprey", 1i64, "s_osprey", None),
        (0i64, "", "osprey", 0i64, "", None),
        (1i64, "a_osprey", "", 1i64, "s_osprey", Some("cm_pending")),
    ] {
        let mut rows = store
            .identity_conn()
            .query(
                sql,
                libsql::params![
                    command_kinds::harness::PROMPT,
                    command_kinds::harness::STEER,
                    has_agent_id,
                    agent_id,
                    name,
                    has_session_id,
                    session_id,
                    client_msg_id
                ],
            )
            .await
            .unwrap();
        let mut plan = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            plan.push(row.get::<String>(3).unwrap());
        }
        assert!(
            plan.iter().any(|d| d
                .contains("SEARCH command_intents USING INDEX idx_command_intents_kind_created")),
            "expected idx_command_intents_kind_created in plan {plan:?}"
        );
        assert!(
            !plan.iter().any(|d| d.contains("SCAN command_intents")),
            "unexpected SCAN command_intents in plan {plan:?}"
        );
        assert!(
            !plan.iter().any(|d| d.contains("SCAN e")),
            "unexpected SCAN e in plan {plan:?}"
        );
    }

    let queue = CommandQueue::new(&store);
    let snap = queue
        .snapshot_for_requester(
            None,
            Some(&AgentId("a_osprey".into())),
            Some("s_osprey"),
            &[],
            None,
        )
        .await
        .unwrap();
    let ids: Vec<(&str, CommandQueueState, &str)> = snap
        .commands
        .iter()
        .map(|c| (c.command_id.as_str(), c.state, c.mode.as_str()))
        .collect();
    assert_eq!(
        ids,
        vec![
            ("cmd_claimed", CommandQueueState::Claimed, "queue"),
            ("cmd_pending", CommandQueueState::Queued, "redirect"),
            ("cmd_done", CommandQueueState::Completed, "queue"),
        ]
    );
}

#[tokio::test]
async fn active_index_and_bounded_subscribe_reaping() {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    let intents = CommandIntents::new(&store);

    // Seed old terminal subscribe/unsubscribe/subscription_next rows plus one active prompt.
    for i in 0..6 {
        let kind = match i % 3 {
            0 => command_kinds::inbox::SUBSCRIBE,
            1 => command_kinds::inbox::UNSUBSCRIBE,
            _ => command_kinds::inbox::SUBSCRIPTION_NEXT,
        };
        store
            .identity_conn()
            .execute(
                "INSERT INTO command_intents (command_id, kind, status, project, caller_name, request_json, created_at, completed_at)
                 VALUES (?1, ?2, 'done', 'p', 'c', '{}', 100, 100)",
                libsql::params![format!("cmd_sub_{i}"), kind],
            )
            .await
            .unwrap();
    }
    store
        .identity_conn()
        .execute(
            "INSERT INTO command_intents (command_id, kind, status, project, caller_name, request_json, created_at)
             VALUES ('cmd_active_prompt', ?1, 'pending', 'p', 'c', '{}', 200)",
            libsql::params![command_kinds::harness::PROMPT],
        )
        .await
        .unwrap();

    // Verify claim_candidates predicate uses the active partial index, not full kind history.
    let mut rows = store
        .identity_conn()
        .query(
            "EXPLAIN QUERY PLAN
             SELECT command_id FROM command_intents
             WHERE kind = ?1
               AND status IN ('pending', 'claimed')
               AND (status = 'pending' OR lease_until <= ?2)
             ORDER BY created_at ASC",
            libsql::params![command_kinds::harness::PROMPT, 300i64],
        )
        .await
        .unwrap();
    let mut plan = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        plan.push(row.get::<String>(3).unwrap());
    }
    assert!(
        plan.iter()
            .any(|d| d.contains("idx_command_intents_kind_active")),
        "expected idx_command_intents_kind_active in plan {plan:?}"
    );

    // Bounded reap cleans up terminal subscribe/unsubscribe/subscription_next rows while honoring limit.
    let first = intents
        .reap_terminal_subscription_next_older_than(150, 4)
        .await
        .unwrap();
    assert_eq!(first, 4);
    let second = intents
        .reap_terminal_subscription_next_older_than(150, 10)
        .await
        .unwrap();
    assert_eq!(second, 2);

    // Pending prompt row remains untouched.
    let remaining: i64 = store
        .identity_conn()
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining, 1);
}
