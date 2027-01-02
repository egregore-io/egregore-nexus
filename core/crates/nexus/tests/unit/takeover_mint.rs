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

    // With `session_mints` unavailable, explicit log-only policy still succeeds while enforced
    // mode returns Err before publication proceeds.
    store
        .identity_conn()
        .execute("DROP TABLE session_mints", ())
        .await
        .unwrap();
    {
        let mut pol = state.process_identity_policy.write().unwrap();
        pol.enforce_session_mint = false;
    }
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
    // `ensure_signed_session_mint`: explicit log-only policy succeeds, enforced mode returns Err.
    store
        .identity_conn()
        .execute("DROP TABLE session_mints", ())
        .await
        .unwrap();
    {
        let mut pol = state.process_identity_policy.write().unwrap();
        pol.enforce_session_mint = false;
    }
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

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
#[tokio::test]
async fn locked_session_requires_its_live_root_and_cannot_inherit_admin() {
    use crate::daemon::boot_authority::{bind_root, cap, may_issue_hub_token};
    use crate::daemon::session_mint::SessionMintService;
    use nexus_common::secret_store::{KeyringLockState, SecretBackend, SecretStoreError};
    use nexus_contracts::Tier;
    use nexus_store::repos::{
        AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, SessionBindings,
    };

    struct Locked;
    impl SecretBackend for Locked {
        fn probe_lock_state(&self) -> KeyringLockState {
            KeyringLockState::Locked {
                reason: "locked".into(),
            }
        }
        fn get(&self, _: &str, _: &str) -> Result<Option<String>, SecretStoreError> {
            panic!("locked backend read")
        }
        fn set(&self, _: &str, _: &str, _: &str) -> Result<(), SecretStoreError> {
            panic!("locked backend write")
        }
        fn delete(&self, _: &str, _: &str) -> Result<(), SecretStoreError> {
            panic!("locked backend delete")
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(nexus_store::Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::wire(store.clone(), &nexus_common::Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.session_mints = Arc::new(SessionMintService::with_key_dir_and_backend(
        dir.path().join("identity-keys"),
        dir.path(),
        Box::new(Locked),
    ));
    state
        .session_mints
        .refresh_owner_key_state(&store, true)
        .await
        .unwrap();
    assert!(!may_issue_hub_token(&state));
    let session = "s_resumed";
    let agent = "a_resumed";
    let check = |id: &str, method: &str, tier| cap(&state, id, Some(session), method, tier);
    let privileged = Some(Tier::Admin);
    let proofs = &state.session_key_proofs;
    let pid = std::process::id();
    let process = nexus_common::process_ids::process_identity_for_pid(pid).unwrap();
    let ticks = process.start_time_ticks.unwrap();
    let sid = SessionId(session.into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent.into(),
            project: "default".into(),
            name: Some("resumed-worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let sessions = Sessions::new(&store);
    sessions
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("resumed-worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("test-client".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    sessions.set_agent_id(&sid, agent).await.unwrap();
    let runtimes = AgentRuntimes::new(&store);
    runtimes
        .create(NewAgentRuntime {
            runtime_id: session.into(),
            agent_id: agent.into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: None,
            active: true,
        })
        .await
        .unwrap();
    runtimes
        .set_process_ids(session, process.ids)
        .await
        .unwrap();
    proofs
        .mint_session_key(dir.path(), session, "test-client")
        .unwrap();
    assert!(check(agent, "whoami", privileged).is_err());
    assert!(proofs.prepare_locked_binding(session, agent, "test-client"));
    proofs.record_root_process(session, pid, Some(ticks));
    let (_, generation) = proofs.pending_generation(session).unwrap();
    let expected = (generation, "test-client");
    proofs.pin_locked_binding(session, "a_other", pid, ticks, expected);
    assert!(check("a_other", "whoami", privileged).is_err());
    assert!(check(agent, "whoami", privileged).is_err());
    proofs.pin_locked_binding(session, agent, pid, ticks, (generation, "wrong"));
    assert!(check(agent, "whoami", privileged).is_err());
    let bindings = SessionBindings::new(&store);
    bindings
        .set(agent, "s_other", nexus_common::now())
        .await
        .unwrap();
    assert!(bind_root(&state, &sid).await.is_err());
    assert!(check(agent, "whoami", privileged).is_err());
    bindings
        .set(agent, session, nexus_common::now())
        .await
        .unwrap();
    for missing in [None, Some(0)] {
        proofs.record_root_process(session, pid, missing);
        assert!(bind_root(&state, &sid).await.is_err());
        assert!(check(agent, "whoami", privileged).is_err());
    }
    proofs.record_root_process(session, pid, Some(ticks));
    bind_root(&state, &sid).await.unwrap();
    assert_eq!(
        check(agent, "whoami", privileged).unwrap(),
        Some(Tier::Agent)
    );
    assert!(check(agent, "admin.spawn", privileged).is_err());
    assert!(check(agent, "whoami", None).is_err());
    assert!(check("a_other", "whoami", privileged).is_err());
    proofs.record_root_process(session, pid, Some(ticks + 1));
    assert!(check(agent, "whoami", privileged).is_err());
    proofs.record_root_process(session, pid, Some(ticks));
    // Same process and client handle, new key. The old approval cannot be reused.
    proofs
        .mint_session_key(dir.path(), session, "test-client")
        .unwrap();
    assert!(check(agent, "whoami", privileged).is_err());
    assert!(bind_root(&state, &sid).await.is_err());
    assert!(proofs.prepare_locked_binding(session, agent, "test-client"));
    assert_ne!(proofs.pending_generation(session).unwrap().1, generation);
    proofs.pin_locked_binding(session, agent, pid, ticks, expected);
    assert!(check(agent, "whoami", privileged).is_err());
    bind_root(&state, &sid).await.unwrap();
    assert_eq!(
        check(agent, "whoami", privileged).unwrap(),
        Some(Tier::Agent)
    );
    proofs.revoke_session(session);
    assert!(check(agent, "whoami", privileged).is_err());

    #[cfg(target_os = "linux")]
    {
        // An exited child retains its PID and start time until the parent reaps it.
        let mut child = std::process::Command::new("/bin/cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let child_pid = child.id();
        let live = nexus_common::process_ids::process_identity_for_pid(child_pid).unwrap();
        proofs
            .mint_session_key(dir.path(), session, "test-client")
            .unwrap();
        assert!(proofs.prepare_locked_binding(session, agent, "test-client"));
        proofs.record_root_process(session, child_pid, live.start_time_ticks);
        runtimes.set_process_ids(session, live.ids).await.unwrap();
        bind_root(&state, &sid).await.unwrap();
        assert_eq!(
            check(agent, "whoami", privileged).unwrap(),
            Some(Tier::Agent)
        );
        drop(child.stdin.take());
        let exited = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(identity) = nexus_common::process_ids::process_identity_for_pid(child_pid) {
                    if !identity.is_live {
                        break identity;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        let Ok(exited) = exited else {
            child.wait().unwrap();
            panic!("child did not reach exited state");
        };
        let after_exit = check(agent, "whoami", privileged);
        proofs
            .mint_session_key(dir.path(), session, "test-client")
            .unwrap();
        assert!(proofs.prepare_locked_binding(session, agent, "test-client"));
        proofs.record_root_process(session, child_pid, exited.start_time_ticks);
        let result = bind_root(&state, &sid).await;
        child.wait().unwrap();
        assert!(after_exit.is_err());
        assert!(result.is_err());
        assert!(check(agent, "whoami", privileged).is_err());
    }

    // Same live launch, with the signing service becoming available first
    // or last. A signed but obsolete ticket must not lift the boot cap.
    state.session_mints = Arc::new(SessionMintService::in_memory());
    let authorize = || crate::daemon::routing::live_authority(
        &state, agent, Some(session), None, "whoami",
    );
    runtimes.set_process_ids(session, process.ids).await.unwrap();
    proofs.mint_session_key(dir.path(), session, "test-client").unwrap();
    assert!(proofs.prepare_locked_binding(session, agent, "test-client"));
    proofs.record_root_process(session, pid, Some(ticks));
    let (_, generation) = proofs.pending_generation(session).unwrap();
    proofs.pin_locked_binding(session, agent, pid, ticks, (generation, "test-client"));
    assert!(authorize().await.is_err());
    state.ensure_signed_session_mint(session, agent, "claude", "previous-client", None)
        .await.unwrap();
    assert!(authorize().await.is_err());
    state.ensure_signed_session_mint(session, agent, "claude", "test-client", None)
        .await.unwrap();
    proofs.record_root_process(session, pid, Some(ticks + 1));
    assert!(authorize().await.is_err());
    proofs.record_root_process(session, pid, Some(ticks));
    bindings.set(agent, "s_other", nexus_common::now()).await.unwrap();
    assert!(authorize().await.is_err());
    assert!(proofs.requires_revalidation(agent, Some(session)));
    bindings.set(agent, session, nexus_common::now()).await.unwrap();
    crate::daemon::routing::live_authority(&state, agent, None, None, "dm")
        .await.unwrap();
    assert!(!proofs.requires_revalidation(agent, None));
    authorize().await.unwrap();

    // Local desktop launches have no external identity module. As on a
    // real reboot, start with a fresh key and no cached binding or root.
    store.identity_conn().execute("DELETE FROM session_bindings", ()).await.unwrap();
    proofs.revoke_session(session);
    proofs.mint_session_key(dir.path(), session, "test-client").unwrap();
    assert!(proofs.prepare_locked_binding(session, agent, "test-client"));
    proofs.record_root_process(session, pid, None);
    assert!(authorize().await.is_err());
    proofs.record_root_process(session, pid, Some(ticks));
    let (first, second) = tokio::join!(authorize(), authorize());
    first.unwrap();
    second.unwrap();
    assert!(!proofs.requires_revalidation(agent, Some(session)));
}
