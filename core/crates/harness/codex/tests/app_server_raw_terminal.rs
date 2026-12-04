use nexus_harness_codex::app_server::raw_terminal;
use raw_terminal::{
    CapturedOwner, NativeOutcome, TerminalLimits, TerminalObserver, TerminalStatus, Unavailable,
};

fn request(id: u64, thread: &str) -> String {
    format!(
        r#"{{"id":{id},"method":"turn/start","params":{{"threadId":"{thread}","input":[{{"type":"text","text":"test"}}],"_meta":{{"exact":9007199254740993,"nullable":null}}}}}}"#
    )
}

fn reply(id: u64, turn: &str) -> String {
    format!(
        r#"{{"id":{id},"result":{{"turn":{{"id":"{turn}","status":"inProgress","items":[],"error":null}}}}}}"#
    )
}

fn terminal(thread: &str, turn: &str, status: &str) -> String {
    format!(
        r#"{{"method":"turn/completed","params":{{"threadId":"{thread}","turn":{{"id":"{turn}","status":"{status}","items":[],"error":null,"_meta":{{"exact":9007199254740993,"spelling":1e0,"nullable":null,"$serde_json::private::Number":"ordinary"}}}}}}}}"#
    )
}

async fn outcome(arm: raw_terminal::ArmedStart) -> Result<NativeOutcome, Unavailable> {
    tokio::time::timeout(std::time::Duration::from_secs(1), arm.wait())
        .await
        .unwrap()
}

#[tokio::test]
async fn provisional_terminals_need_the_exact_correlated_start_reply_before_settlement() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let raw_request = request(9007199254740993, "thread");
    let arm = observer.arm_start(&owner, "thread", &raw_request).unwrap();
    let foreign = terminal("thread", "legacy", "interrupted");
    let exact = terminal("thread", "owned", "completed");
    observer.observe_raw(&owner, &foreign);
    observer.observe_raw(&owner, &exact);
    observer.observe_raw(&owner, &reply(9007199254740992, "legacy"));
    let mut waiting = Box::pin(arm.wait());
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let raw_reply = reply(9007199254740993, "owned");
    observer.observe_raw(&owner, &raw_reply);
    let NativeOutcome::Terminal {
        status,
        terminal,
        start,
        request,
    } = waiting.await.unwrap()
    else {
        panic!("terminal evidence")
    };
    assert_eq!(status, TerminalStatus::Completed);
    assert_eq!(terminal.raw(), exact);
    assert_eq!(start.raw(), raw_reply);
    assert_eq!(request.raw(), raw_request);
}

#[tokio::test]
async fn no_arm_has_no_passive_history_and_capacity_is_reusable_not_a_lifetime_limit() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    for _ in 0..256 {
        observer.observe_raw(&owner, &terminal("thread", "same", "completed"));
    }
    for id in 1..=128 {
        let arm = observer
            .arm_start(&owner, "thread", &request(id, "thread"))
            .unwrap();
        observer.observe_raw(&owner, &reply(id, "same"));
        let mut waiting = Box::pin(arm.wait());
        assert!(
            futures::poll!(waiting.as_mut()).is_pending(),
            "pre-arm or consumed records must not be replayed"
        );
        observer.observe_raw(&owner, &terminal("thread", "same", "interrupted"));
        assert!(matches!(
            waiting.await.unwrap(),
            NativeOutcome::Terminal {
                status: TerminalStatus::Interrupted,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn raw_native_start_errors_are_retained_not_turned_into_terminal_success() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    let error = r#"{"id":1,"error":{"code":-32042,"message":"native denied","data":{"nullable":null,"exact":9007199254740993,"spelling":1e0}}}"#;
    observer.observe_raw(&owner, error);
    let NativeOutcome::StartRejected { response, .. } = outcome(arm).await.unwrap() else {
        panic!("exact native error")
    };
    assert_eq!(response.raw(), error);
}

#[tokio::test]
async fn foreign_owner_thread_and_turn_never_adopt_or_settle_an_armed_request() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let foreign_owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    observer.observe_raw(&foreign_owner, &reply(1, "owned"));
    observer.observe_raw(&owner, &terminal("foreign-thread", "owned", "completed"));
    observer.observe_raw(&owner, &reply(1, "owned"));
    observer.observe_raw(&owner, &terminal("thread", "foreign-turn", "completed"));
    let mut waiting = Box::pin(arm.wait());
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    observer.observe_raw(&owner, &terminal("thread", "owned", "failed"));
    assert!(matches!(
        waiting.await.unwrap(),
        NativeOutcome::Terminal {
            status: TerminalStatus::Failed,
            ..
        }
    ));
}

#[tokio::test]
async fn outcome_payload_keeps_its_frame_and_byte_reservations_after_wait_returns() {
    let observer = TerminalObserver::new(TerminalLimits {
        max_arms: 1,
        max_frames: 3,
        max_bytes: 4096,
        max_frame_bytes: 1024,
    })
    .unwrap();
    let owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    observer.observe_raw(&owner, &reply(1, "owned"));
    observer.observe_raw(&owner, &terminal("thread", "owned", "completed"));
    let retained = outcome(arm).await.unwrap();
    assert!(matches!(
        observer.arm_start(&owner, "thread", &request(2, "thread")),
        Err(Unavailable::Capacity)
    ));
    drop(retained);
    let next = observer
        .arm_start(&owner, "thread", &request(3, "thread"))
        .unwrap();
    drop(next);
}

#[tokio::test]
async fn provisional_overflow_releases_its_records_without_poisoning_the_next_arm() {
    let observer = TerminalObserver::new(TerminalLimits {
        max_arms: 2,
        max_frames: 3,
        max_bytes: 4096,
        max_frame_bytes: 1024,
    })
    .unwrap();
    let owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    for turn in ["a", "b", "c"] {
        observer.observe_raw(&owner, &terminal("thread", turn, "completed"));
    }
    assert!(matches!(outcome(arm).await, Err(Unavailable::Capacity)));
    let next = observer
        .arm_start(&owner, "thread", &request(2, "thread"))
        .unwrap();
    observer.observe_raw(&owner, &reply(2, "owned"));
    observer.observe_raw(&owner, &terminal("thread", "owned", "completed"));
    assert!(matches!(
        outcome(next).await.unwrap(),
        NativeOutcome::Terminal { .. }
    ));
}

#[tokio::test]
async fn released_or_retired_arms_cannot_bind_late_replies_to_a_successor() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    drop(
        observer
            .arm_start(&owner, "thread", &request(1, "thread"))
            .unwrap(),
    );
    let successor = observer
        .arm_start(&owner, "thread", &request(2, "thread"))
        .unwrap();
    observer.observe_raw(&owner, &reply(1, "old"));
    observer.observe_raw(&owner, &terminal("thread", "old", "completed"));
    observer.retire_owner(&owner);
    assert!(matches!(
        outcome(successor).await,
        Err(Unavailable::Retired)
    ));
    assert!(matches!(
        observer.arm_start(&owner, "thread", &request(3, "thread")),
        Err(Unavailable::Retired)
    ));
    let replacement = CapturedOwner::new();
    let next = observer
        .arm_start(&replacement, "thread", &request(1, "thread"))
        .unwrap();
    observer.disconnect(&replacement);
    assert!(matches!(outcome(next).await, Err(Unavailable::Closed)));
}

#[tokio::test]
async fn dropped_observer_sender_is_unavailable_never_successful_completion() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    drop(observer);
    assert!(matches!(outcome(arm).await, Err(Unavailable::Closed)));
}

#[test]
fn native_allocator_ids_are_monotonic_without_a_retired_id_set() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    drop(
        observer
            .arm_start(&owner, "thread", &request(2, "thread"))
            .unwrap(),
    );
    for id in [1, 2] {
        assert!(matches!(
            observer.arm_start(&owner, "thread", &request(id, "thread")),
            Err(Unavailable::InvalidStart)
        ));
    }
    for raw in [
        r#"{"id":"3","method":"turn/start","params":{"threadId":"thread","input":[]}}"#,
        r#"{"id":3,"method":"turn/start","params":{"threadId":"other","input":[]}}"#,
        r#"{"id":3,"method":"thread/start","params":{"threadId":"thread","input":[]}}"#,
    ] {
        assert!(matches!(
            observer.arm_start(&owner, "thread", raw),
            Err(Unavailable::InvalidStart)
        ));
    }
    drop(
        observer
            .arm_start(&owner, "thread", &request(3, "thread"))
            .unwrap(),
    );
}

#[tokio::test]
async fn malformed_or_duplicate_native_response_cannot_become_exact_terminal_evidence() {
    for response in [
        r#"{"id":1,"id":2,"result":{"turn":{"id":"owned"}}}"#,
        r#"{"id":1,"result":{"turn":{"id":""}}}"#,
    ] {
        let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
        let owner = CapturedOwner::new();
        let arm = observer
            .arm_start(&owner, "thread", &request(1, "thread"))
            .unwrap();
        observer.observe_raw(&owner, response);
        assert!(matches!(outcome(arm).await, Err(Unavailable::Malformed)));
    }
}

#[tokio::test]
async fn contradictory_native_terminals_cannot_settle_before_or_after_start_binding() {
    for bound in [false, true] {
        for contradiction in [
            r#""result":{}"#,
            r#""error":{"code":-32000,"message":"failure"}"#,
            r#""result":null"#,
            r#""error":null"#,
            r#""jsonrpc":"1.0""#,
        ] {
            let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
            let owner = CapturedOwner::new();
            let arm = observer
                .arm_start(&owner, "thread", &request(1, "thread"))
                .unwrap();
            if bound {
                observer.observe_raw(&owner, &reply(1, "owned"));
            }
            observer.observe_raw(&owner, &format!(r#"{{"method":"turn/completed",{contradiction},"params":{{"threadId":"thread","turn":{{"id":"owned","status":"completed"}}}}}}"#));
            if !bound {
                observer.observe_raw(&owner, &reply(1, "owned"));
            }
            assert!(
                matches!(outcome(arm).await, Err(Unavailable::Malformed)),
                "bound={bound}, contradiction={contradiction}"
            );
        }
    }
}

#[tokio::test]
async fn ambiguous_correlated_native_replies_cannot_be_corrected_into_terminal_success() {
    for response in [
        r#"{"id":1,"method":"callback","result":{"turn":{"id":"owned"}}}"#,
        r#"{"id":1,"method":null,"result":{"turn":{"id":"owned"}}}"#,
        r#"{"id":1,"result":{"turn":{"id":"owned"}},"error":null}"#,
        r#"{"id":1,"result":{"turn":{"id":"owned"}},"params":{}}"#,
        r#"{"jsonrpc":"1.0","id":1,"result":{"turn":{"id":"owned"}}}"#,
    ] {
        let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
        let owner = CapturedOwner::new();
        let arm = observer
            .arm_start(&owner, "thread", &request(1, "thread"))
            .unwrap();
        observer.observe_raw(&owner, response);
        observer.observe_raw(&owner, &reply(1, "owned"));
        observer.observe_raw(&owner, &terminal("thread", "owned", "completed"));
        assert!(
            matches!(outcome(arm).await, Err(Unavailable::Malformed)),
            "response={response}"
        );
    }
}

#[tokio::test]
async fn native_extension_fields_remain_lossless_without_claiming_callback_ids() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let request = r#"{"jsonrpc":"2.0","id":1,"method":"turn/start","params":{"threadId":"thread","input":[]},"vendor":{"exact":9007199254740993,"number":1e0,"nullable":null}}"#;
    let arm = observer.arm_start(&owner, "thread", request).unwrap();
    // Bidirectional native IDs may collide; a valid callback is not our reply.
    observer.observe_raw(
        &owner,
        r#"{"id":1,"method":"callback","params":{"nullable":null},"vendor":{}}"#,
    );
    let start = r#"{"jsonrpc":"2.0","id":1,"result":{"turn":{"id":"owned"},"vendor":false},"vendor":{"number":1e0}}"#;
    let terminal = r#"{"jsonrpc":"2.0","method":"turn/completed","params":{"threadId":"thread","turn":{"id":"owned","status":"completed"}},"vendor":{"nullable":null,"$serde_json::private::Number":"ordinary"}}"#;
    observer.observe_raw(&owner, start);
    observer.observe_raw(&owner, terminal);
    let NativeOutcome::Terminal {
        request: actual_request,
        start: actual_start,
        terminal: actual_terminal,
        ..
    } = outcome(arm).await.unwrap()
    else {
        panic!("native terminal evidence")
    };
    assert_eq!(actual_request.raw(), request);
    assert_eq!(actual_start.raw(), start);
    assert_eq!(actual_terminal.raw(), terminal);
}

#[tokio::test]
async fn failed_but_unconsumed_waiters_still_reserve_finite_arm_slots() {
    let observer = TerminalObserver::new(TerminalLimits {
        max_arms: 1,
        ..TerminalLimits::default()
    })
    .unwrap();
    let owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    observer.observe_raw(&owner, "not-json");
    assert!(matches!(
        observer.arm_start(&owner, "thread", &request(2, "thread")),
        Err(Unavailable::Capacity)
    ));
    assert!(matches!(outcome(arm).await, Err(Unavailable::Malformed)));
    drop(
        observer
            .arm_start(&owner, "thread", &request(3, "thread"))
            .unwrap(),
    );
}

#[tokio::test]
async fn multiple_bound_and_unbound_starts_only_consume_their_own_evidence() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let first = observer
        .arm_start(&owner, "one", &request(1, "one"))
        .unwrap();
    let second = observer
        .arm_start(&owner, "two", &request(2, "two"))
        .unwrap();
    observer.observe_raw(&owner, &reply(1, "first"));
    observer.observe_raw(&owner, &terminal("two", "second", "interrupted"));
    observer.observe_raw(&owner, &reply(2, "second"));
    observer.observe_raw(&owner, &terminal("one", "first", "failed"));
    assert!(matches!(
        outcome(first).await.unwrap(),
        NativeOutcome::Terminal {
            status: TerminalStatus::Failed,
            ..
        }
    ));
    assert!(matches!(
        outcome(second).await.unwrap(),
        NativeOutcome::Terminal {
            status: TerminalStatus::Interrupted,
            ..
        }
    ));
}

#[tokio::test]
async fn oversize_evidence_and_retirement_before_consumption_cannot_disclose_success() {
    let observer = TerminalObserver::new(TerminalLimits {
        max_frame_bytes: 512,
        ..TerminalLimits::default()
    })
    .unwrap();
    let owner = CapturedOwner::new();
    assert!(matches!(
        observer.arm_start(&owner, "thread", &"x".repeat(513)),
        Err(Unavailable::Capacity)
    ));
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    observer.observe_raw(&owner, &"x".repeat(513));
    assert!(matches!(outcome(arm).await, Err(Unavailable::Capacity)));
    let arm = observer
        .arm_start(&owner, "thread", &request(2, "thread"))
        .unwrap();
    observer.observe_raw(&owner, &reply(2, "owned"));
    observer.observe_raw(&owner, &terminal("thread", "owned", "completed"));
    observer.retire_owner(&owner);
    assert!(matches!(outcome(arm).await, Err(Unavailable::Retired)));
}

#[test]
fn one_captured_owner_cannot_be_armed_in_two_uncoordinated_observers() {
    let first = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let second = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let pending = first
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    assert!(matches!(
        second.arm_start(&owner, "thread", &request(2, "thread")),
        Err(Unavailable::InvalidStart)
    ));
    drop(pending);
    drop(first);
    assert!(matches!(
        second.arm_start(&owner, "thread", &request(3, "thread")),
        Err(Unavailable::InvalidStart)
    ));
}

#[tokio::test]
async fn a_different_observer_cannot_disconnect_the_captured_owner() {
    let observer = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let other = TerminalObserver::new(TerminalLimits::default()).unwrap();
    let owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    other.disconnect(&owner);
    observer.observe_raw(&owner, &reply(1, "owned"));
    observer.observe_raw(&owner, &terminal("thread", "owned", "completed"));
    assert!(matches!(
        outcome(arm).await.unwrap(),
        NativeOutcome::Terminal { .. }
    ));
}

#[tokio::test]
async fn all_retained_identity_text_counts_toward_the_aggregate_byte_budget() {
    let raw = request(1, "thread");
    let observer = TerminalObserver::new(TerminalLimits {
        max_bytes: raw.len() + 5,
        max_frame_bytes: raw.len(),
        ..TerminalLimits::default()
    })
    .unwrap();
    let owner = CapturedOwner::new();
    assert!(
        matches!(
            observer.arm_start(&owner, "thread", &raw),
            Err(Unavailable::Capacity)
        ),
        "raw plus retained thread exceeds budget"
    );
    let observer = TerminalObserver::new(TerminalLimits {
        max_bytes: 512,
        max_frame_bytes: 512,
        ..TerminalLimits::default()
    })
    .unwrap();
    let owner = CapturedOwner::new();
    let arm = observer
        .arm_start(&owner, "thread", &request(1, "thread"))
        .unwrap();
    let large_turn = "t".repeat(200);
    observer.observe_raw(&owner, &reply(1, &large_turn));
    assert!(
        matches!(outcome(arm).await, Err(Unavailable::Capacity)),
        "raw reply plus retained turn ID exceeds budget"
    );
}
