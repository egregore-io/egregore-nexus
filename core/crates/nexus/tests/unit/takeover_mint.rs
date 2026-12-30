use super::*;

#[test]
fn root_process_guard_restores_on_drop_and_keeps_on_commit() {
    let reg = crate::daemon::session_key_proof::SessionKeyProofRegistry::new();
    let sid = "s_root_guard_test";
    reg.record_root_process(sid, 1001, Some(55));
    assert_eq!(reg.root_process(sid), Some((1001, Some(55))));

    // Uncommitted guard clearing or overwriting root restores the previous entry on drop.
    {
        let _g = RootProcessGuard::enter(&reg, sid);
        reg.restore_root_process(sid, None);
        assert_eq!(reg.root_process(sid), None);
    }
    assert_eq!(reg.root_process(sid), Some((1001, Some(55))));

    // Committed guard preserves the new entry.
    {
        let mut g = RootProcessGuard::enter(&reg, sid);
        reg.record_root_process(sid, 2002, Some(77));
        g.commit();
    }
    assert_eq!(reg.root_process(sid), Some((2002, Some(77))));
}

#[tokio::test]
async fn takeover_authority_uses_takeover_mint_reason_and_enforced_failure_errors() {
    assert!(EnsureAuthority::ExplicitOperatorTakeover.is_explicit_operator());
    assert!(EnsureAuthority::ExplicitOperatorResume.is_explicit_operator());
    assert!(!EnsureAuthority::AutomaticWake.is_explicit_operator());
    assert_eq!(
        EnsureAuthority::ExplicitOperatorTakeover.initial_mint_reason(),
        nexus_store::repos::MintReason::Takeover
    );
    assert_eq!(
        EnsureAuthority::ExplicitOperatorResume.initial_mint_reason(),
        nexus_store::repos::MintReason::Resume
    );

    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &nexus_common::Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let sid = "s_takeover_mint_reason";
    let aid = "a_takeover_mint_reason";
    nexus_store::repos::Agents::new(&store)
        .create(nexus_store::repos::NewAgent {
            agent_id: aid.into(),
            project: "default".into(),
            name: Some("takeover-worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(nexus_store::repos::NewSession {
            session_id: SessionId(sid.into()),
            name: Some("takeover-worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_takeover_mint".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();

    state
        .ensure_signed_session_mint(
            sid,
            aid,
            "claude",
            "ck_takeover_mint",
            Some(EnsureAuthority::ExplicitOperatorTakeover.initial_mint_reason()),
        )
        .await
        .expect("takeover mint must succeed with switches off");
    let minted = nexus_store::repos::SessionMints::new(&store)
        .find_by_session_id(sid)
        .await
        .unwrap()
        .expect("takeover mint row persisted");
    assert_eq!(minted.reason, nexus_store::repos::MintReason::Takeover);

    // With `session_mints` unavailable, log-only default still succeeds while enforced mode
    // returns Err before publication proceeds.
    store
        .identity_conn()
        .execute("DROP TABLE session_mints", ())
        .await
        .unwrap();
    assert!(state
        .ensure_signed_session_mint(
            "s_takeover_fail_open",
            aid,
            "claude",
            "ck_takeover_fail_open",
            Some(EnsureAuthority::ExplicitOperatorTakeover.initial_mint_reason()),
        )
        .await
        .is_ok());
    {
        let mut pol = state.process_identity_policy.write().unwrap();
        pol.enforce_session_mint = true;
    }
    assert!(
        state
            .ensure_signed_session_mint(
                "s_takeover_fail_closed",
                aid,
                "claude",
                "ck_takeover_fail_closed",
                Some(EnsureAuthority::ExplicitOperatorTakeover.initial_mint_reason()),
            )
            .await
            .is_err(),
        "enforced mint failure must return Err before publishing mux/ledger"
    );
}

#[tokio::test]
async fn takeover_and_revive_session_mints_takeover_reason() {
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &nexus_common::Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let sid = SessionId("s_actual_takeover".into());
    let aid = "a_actual_takeover";
    nexus_store::repos::Agents::new(&store)
        .create(nexus_store::repos::NewAgent {
            agent_id: aid.into(),
            project: "default".into(),
            name: Some("actual-takeover".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let sessions = Sessions::new(&store);
    sessions
        .create(nexus_store::repos::NewSession {
            session_id: sid.clone(),
            name: Some("actual-takeover".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_actual_takeover".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    sessions.set_agent_id(&sid, aid).await.unwrap();

    let resp = state
        .takeover_and_revive_session(&sid)
        .await
        .expect("actual takeover_and_revive_session succeeds");
    assert_eq!(resp.session_id, sid);
    let minted = nexus_store::repos::SessionMints::new(&store)
        .find_by_session_id(&sid.0)
        .await
        .unwrap()
        .expect("actual takeover mint row persisted");
    assert_eq!(minted.reason, nexus_store::repos::MintReason::Takeover);
    assert_eq!(minted.agent_id, aid);

    // With `session_mints` dropped, unhandled fallback delegates directly to
    // `ensure_signed_session_mint`: log-only default succeeds, enforced mode returns Err.
    store
        .identity_conn()
        .execute("DROP TABLE session_mints", ())
        .await
        .unwrap();
    assert!(
        state.takeover_and_revive_session(&sid).await.is_ok(),
        "takeover fallback must follow log-only policy when session_mints is missing"
    );
    {
        let mut pol = state.process_identity_policy.write().unwrap();
        pol.enforce_session_mint = true;
    }
    assert!(
        state.takeover_and_revive_session(&sid).await.is_err(),
        "takeover fallback must fail closed when enforce_session_mint is enabled"
    );
}

#[tokio::test]
async fn prepare_revive_mcp_hub_emits_unreachable_warning_once() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::wire(store.clone(), &nexus_common::Config::default());
    state.nexus_home = tmp.path().to_string_lossy().into_owned();
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let sid = SessionId("s_hub_warn_once".into());
    let aid = "a_hub_warn_once";
    nexus_store::repos::Agents::new(&store)
        .create(nexus_store::repos::NewAgent {
            agent_id: aid.into(),
            project: "default".into(),
            name: Some("hub-warn-once".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let sessions = Sessions::new(&store);
    sessions
        .create(nexus_store::repos::NewSession {
            session_id: sid.clone(),
            name: Some("hub-warn-once".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_hub_warn_once".into()),
            cwd: Some(tmp.path().to_string_lossy().into_owned()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    sessions.set_agent_id(&sid, aid).await.unwrap();
    let row = sessions.find_by_session_id(&sid).await.unwrap().expect("session row");

    let mut rx = state.ws.subscribe();
    let mut plan = RevivePlan::HeadedPty(
        PlanMeta::new(
            row,
            HarnessId::new("claude").expect("claude is a valid HarnessId"),
            tmp.path().to_string_lossy().into_owned(),
            None,
        ),
        Vec::new(),
        None,
    );

    assert!(state.prepare_revive_mcp_hub(&mut plan).await.unwrap().is_none());
    assert!(state.prepare_revive_mcp_hub(&mut plan).await.unwrap().is_none());

    let mut warnings = 0usize;
    while let Ok(notif) = rx.try_recv() {
        if format!("{notif:?}").contains("mcp_tools_unavailable") {
            warnings += 1;
        }
    }
    assert_eq!(warnings, 1, "expected exactly one mcp_tools_unavailable warning per revive");
}
