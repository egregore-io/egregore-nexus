// Dedicated gate: the guard must qualify ACP_TEST_FAKE_PEER_PATH as the task's
// freshly built fake_acp_agent. Default unit CI explicitly ignores these tests;
// invoking the gate without that fixture fails, and never falls back to a vendor.
#[cfg(unix)]
fn configured_lock_phase(root: &std::path::Path, phase: &str) {
    std::fs::write(root.join("phase"), phase).unwrap();
    let mut milestones = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join("milestones"))
        .unwrap();
    std::io::Write::write_all(&mut milestones, format!("{phase}\n").as_bytes()).unwrap();
}

#[cfg(unix)]
fn configured_lock_classify(evidence: &serde_json::Value) -> &'static str {
    let diagnostics = &evidence["diagnostics"];
    let ordered = evidence["milestones"].as_array().is_some_and(|milestones| {
        let mut milestones = milestones.iter();
        [
            "catalog-accepted/metadata-held",
            "ack-withheld/metadata-held",
            "proceed-signalled/metadata-held",
            "crossing-entered/metadata-held",
        ]
        .into_iter()
        .all(|required| milestones.any(|milestone| milestone == required))
    });
    let configured = diagnostics["ownReplyFlushed"] == true
        && diagnostics["ownerMatches"] == true
        && diagnostics["nativeRootMatches"] == true
        && diagnostics["lastModel"] == "opaque-C";
    if evidence["childExited"] == true {
        return if evidence["childSucceeded"] == true
            && evidence["phase"] == "done"
            && evidence["protocolReturned"] == true
            && evidence["returnedProtocolError"] == false
            && evidence["channelDisconnected"] == false
            && configured
            && ordered
        {
            "completed"
        } else {
            "child_exit"
        };
    }
    if evidence["returnedProtocolError"] == true {
        return "protocol_error";
    }
    if evidence["channelDisconnected"] == true {
        return "channel_disconnected";
    }
    if evidence["watchdogExpired"] == true
        && evidence["childExited"] == false
        && evidence["protocolReturned"] == false
        && evidence["returnedProtocolError"] == false
        && evidence["channelDisconnected"] == false
        && evidence["phase"] == "crossing-entered/metadata-held"
        && configured
        && ordered
    {
        "watchdog_stall"
    } else {
        "inconclusive_timeout"
    }
}

#[cfg(unix)]
fn configured_lock_collect(mode: &str, forced_exit: bool) -> serde_json::Value {
    use std::process::{Command, Stdio};
    let fake = (!forced_exit).then(|| {
        let fake = std::path::PathBuf::from(
            std::env::var("ACP_TEST_FAKE_PEER_PATH").expect("qualified fake ACP path required"),
        );
        assert!(fake.is_absolute() && fake.is_file());
        assert_eq!(fake.file_name().unwrap(), "fake_acp_agent");
        fake
    });
    let root = std::env::temp_dir().join(nexus_common::new_binding_id());
    std::fs::create_dir(&root).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "adapter::engine::tests::configured_response_lock_child",
            "--ignored",
            "--nocapture",
        ])
        .env("ACP_CONFIGURED_LOCK_CHILD", mode)
        .env("ACP_CONFIGURED_LOCK_ROOT", &root)
        .env(
            "ACP_CONFIGURED_FORCE_CHILD_EXIT",
            if forced_exit { "1" } else { "0" },
        )
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if std::time::Instant::now() >= deadline {
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    };
    // A deliberate RED deadlock is contained in this child. Its fake peer was
    // positively recorded by the child engine; clean that owned process group too.
    let mut foreign_group = false;
    if !status.is_some_and(|status| status.success()) {
        if let Ok(pid) = std::fs::read_to_string(root.join("fake-pgid")) {
            let pgid: i32 = pid.parse().unwrap();
            assert!(pgid > 1);
            // On the Linux reservation host, verify the group leader still is
            // this qualified fake before signalling a recorded PID after timeout.
            if let Ok(executable) = std::fs::read_link(format!("/proc/{pgid}/exe")) {
                if fake
                    .as_ref()
                    .is_some_and(|fake| executable == fake.canonicalize().unwrap())
                {
                    unsafe {
                        libc::kill(-pgid, libc::SIGKILL);
                    }
                } else {
                    foreign_group = true;
                }
            }
        }
    }
    if status.is_none() {
        child.kill().unwrap();
    }
    let _ = child.wait();
    let phase = std::fs::read_to_string(root.join("phase")).unwrap_or_default();
    let milestones = std::fs::read_to_string(root.join("milestones")).unwrap_or_default();
    let read_json = |name| {
        std::fs::read(root.join(name))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .unwrap_or(serde_json::Value::Null)
    };
    let diagnostics = read_json("catalog-diagnostics");
    let protocol = read_json("protocol-outcome");
    let disconnected = read_json("channel-disconnected") == true;
    std::fs::remove_dir_all(root).unwrap();
    assert!(
        !foreign_group,
        "refused cleanup of a group that no longer belongs to the qualified fake"
    );
    // These status facts describe observation BEFORE watchdog cleanup/signals.
    let mut evidence = serde_json::json!({"mode":mode,"phase":phase,
        "watchdogExpired":status.is_none(),"childExited":status.is_some(),
        "childExitCode":status.and_then(|status| status.code()),
        "childSucceeded":status.is_some_and(|status| status.success()),
        "returnedProtocolError":protocol["error"] == true,
        "protocolReturned":protocol["returned"] == true,"channelDisconnected":disconnected,
        "milestones":milestones.lines().collect::<Vec<_>>(),"diagnostics":diagnostics});
    evidence["outcome"] = serde_json::json!(configured_lock_classify(&evidence));
    evidence
}

#[cfg(unix)]
fn configured_lock_subprocess(mode: &str) {
    let evidence = configured_lock_collect(mode, false);
    println!("ACP_LOCK_EVIDENCE {evidence}");
    assert_eq!(
        evidence["outcome"], "completed",
        "lock-control outcome: {evidence}"
    );
}

#[cfg(unix)]
#[test]
#[ignore = "dedicated bounded gate requires qualified ACP_TEST_FAKE_PEER_PATH"]
fn configured_response_lock_order_cancel() {
    configured_lock_subprocess("cancel");
}

#[cfg(unix)]
#[test]
#[ignore = "dedicated bounded gate requires qualified ACP_TEST_FAKE_PEER_PATH"]
fn configured_response_lock_order_prompt() {
    configured_lock_subprocess("prompt");
}

#[cfg(unix)]
#[test]
#[ignore = "dedicated subprocess classifier negative control; no fake peer required"]
fn configured_response_lock_classifier_rejects_child_exit() {
    let exited = configured_lock_collect("cancel", true);
    assert_eq!(exited["phase"], "crossing-entered/metadata-held");
    assert_eq!(exited["outcome"], "child_exit");
    assert_eq!(exited["childExited"], true);
    assert_eq!(exited["watchdogExpired"], false);
    assert_eq!(exited["childExitCode"], 23);
    // A well-formed crossing deadline is still NOT a stall if the protocol
    // returned refusal or the worker channel disconnected.
    let mut stalled = serde_json::json!({"watchdogExpired":true,"childExited":false,
        "protocolReturned":false,"returnedProtocolError":false,"channelDisconnected":false,
        "phase":"crossing-entered/metadata-held","milestones":["catalog-accepted/metadata-held",
            "ack-withheld/metadata-held","proceed-signalled/metadata-held","crossing-entered/metadata-held"],
        "diagnostics":{"ownReplyFlushed":true,"ownerMatches":true,"nativeRootMatches":true,"lastModel":"opaque-C"}});
    assert_eq!(configured_lock_classify(&stalled), "watchdog_stall");
    stalled["protocolReturned"] = serde_json::json!(true);
    stalled["returnedProtocolError"] = serde_json::json!(true);
    assert_eq!(configured_lock_classify(&stalled), "protocol_error");
    stalled["protocolReturned"] = serde_json::json!(false);
    stalled["returnedProtocolError"] = serde_json::json!(false);
    stalled["channelDisconnected"] = serde_json::json!(true);
    assert_eq!(configured_lock_classify(&stalled), "channel_disconnected");
}

#[cfg(unix)]
#[test]
#[ignore = "subprocess helper for the dedicated configured-response lock-order gate"]
fn configured_response_lock_child() {
    let mode = std::env::var("ACP_CONFIGURED_LOCK_CHILD").expect("gate child only");
    let root = std::path::PathBuf::from(std::env::var("ACP_CONFIGURED_LOCK_ROOT").unwrap());
    let phase = |value| configured_lock_phase(&root, value);
    if std::env::var("ACP_CONFIGURED_FORCE_CHILD_EXIT").as_deref() == Ok("1") {
        // Deliberately reproduce the old false-positive marker without any
        // native process: an actual nonzero child exit must never mean a stall.
        phase("crossing-entered/metadata-held");
        std::process::exit(23);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let engine = AcpEngine::new();
        let option = |value| serde_json::json!({"id":"native-model-selector","name":"Model","category":"model","type":"select","currentValue":value,
            "options":[{"value":"opaque-A","name":"A"},{"value":"opaque-B","name":"B"},{"value":"opaque-C","name":"C"}]});
        let startup_trigger = root.join("startup-update-trigger");
        let startup_marker = format!("fixture-startup-{}", nexus_common::new_binding_id());
        let setter_witness = root.join("native-setter-witness");
        let reply_trigger = root.join("setter-reply-trigger");
        let reply_witness = root.join("flushed-setter-reply");
        let command = HarnessCommand {
            program:std::env::var("ACP_TEST_FAKE_PEER_PATH").expect("qualified fake peer required"),
            args:vec![], cwd:Some("/tmp".into()),
            env:vec![("FAKE_ACP_SESSION_PROTOCOL".into(),"1".into()),
                ("FAKE_ACP_PROTOCOL_PRIMARY_RESULT".into(),serde_json::json!({"sessionId":"fake-session-1","configOptions":[option("opaque-A")]}).to_string()),
                ("FAKE_ACP_PROTOCOL_CONFIG_REPLY".into(),serde_json::json!({"configOptions":[option("opaque-C")]}).to_string()),
                ("FAKE_ACP_PROTOCOL_SETTER_WITNESS".into(),setter_witness.to_str().unwrap().into()),
                ("FAKE_ACP_PROTOCOL_SETTER_REPLY_TRIGGER".into(),reply_trigger.to_str().unwrap().into()),
                ("FAKE_ACP_PROTOCOL_SETTER_REPLY_WITNESS".into(),reply_witness.to_str().unwrap().into()),
                ("FAKE_ACP_PROTOCOL_UNSOLICITED_TRIGGER".into(),startup_trigger.to_str().unwrap().into()),
                ("FAKE_ACP_PROTOCOL_UNSOLICITED".into(),serde_json::json!([{"sessionId":"fake-session-1","update":{
                    "sessionUpdate":"agent_message_chunk","content":{"type":"text","text":startup_marker}
                }}]).to_string())],
        };
        engine.spawn_and_initialize(&command).await.unwrap();
        engine.new_session(None, &LaunchCtx::default()).await.unwrap();
        let ids = engine.runtime_process_ids().unwrap();
        std::fs::write(root.join("fake-pgid"), ids.os_pgid.to_string()).unwrap();
        // new_session's typed waiter may return before the reader's following
        // private dispatch barrier. Do not hold metadata until a positively
        // identified LATER notification has passed that barrier and metadata
        // dispatch, reaching the real TurnActivity callback. Trigger only after
        // new_session has also bound the native root used by projection.
        phase("awaiting-startup-notification");
        std::fs::write(&startup_trigger, b"release").unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let notified = engine.updates.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let observed = engine.updates.buffer.lock().unwrap().iter().any(|event| {
                    event.kind == AgentUpdateKind::Text && event.data["text"] == startup_marker
                });
                if observed { break; }
                notified.await;
            }
        }).await.unwrap();
        let startup = engine.take_updates();
        assert_eq!(startup.len(), 1);
        assert_eq!(startup[0].kind, AgentUpdateKind::Text);
        assert_eq!(startup[0].data["text"], startup_marker);
        phase("startup-notification-observed");
        // Isolate reader publication from attachment and outgoing admission. The
        // peer records this exact native setter, but withholds its response while
        // metadata is still free. Only the subsequent reply crosses the locks.
        let target = nexus_contracts::AcpSessionTarget {agent_id:"lock-agent".into(),runtime_id:"lock-runtime".into(),session_id:"lock-runtime".into(),conversation_id:Some("primary".into())};
        phase("attaching/metadata-free");
        let mut attached = engine.attach_acp(&target).await.unwrap();
        phase("attached/metadata-free");
        phase("admitting-setter/metadata-free");
        attached.sender().send(nexus_contracts::acp::AcpMessage::parse(1,
            r#"{"jsonrpc":"2.0","id":1,"method":"session/set_config_option","params":{"sessionId":"primary","configId":"native-model-selector","value":"opaque-B"}}"#).unwrap()).await.unwrap();
        phase("setter-admitted/metadata-free");
        let witnessed = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if let Ok(bytes) = std::fs::read(&setter_witness) {
                    if let Ok(frames) = serde_json::from_slice::<Vec<String>>(&bytes) { break frames; }
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }).await.unwrap();
        assert_eq!(witnessed.len(), 1);
        let witnessed = nexus_contracts::acp::AcpMessage::parse(1, &witnessed[0]).unwrap();
        assert_eq!(witnessed.method(), Some("session/set_config_option"));
        assert_eq!(witnessed.value()["params"]["sessionId"], "fake-session-1");
        assert_eq!(witnessed.value()["params"]["configId"], "native-model-selector");
        assert_eq!(witnessed.value()["params"]["value"], "opaque-B");
        let witnessed_request_id = witnessed.id().unwrap().clone();
        assert!(!reply_trigger.exists());
        assert_eq!(engine.acp_state().await.unwrap()["session"]["configOptions"][0]["currentValue"], "opaque-A");
        phase("setter-witnessed/reply-held");
        let (connection, protocol, owner) = {
            let live = engine.conn.lock().await;
            let live = live.as_ref().unwrap();
            (live.connection.clone(), live.protocol.clone(), live.model_connection_owner.clone())
        };
        let metadata = engine.model_metadata.clone();
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let runtime_handle = tokio::runtime::Handle::current();
        let observer_owner = owner.clone();
        let crossing_root = root.clone();
        let worker = std::thread::spawn(move || {
            let _runtime = runtime_handle.enter();
            let mut metadata = metadata.lock().unwrap();
            held_tx.send(()).unwrap();
            proceed_rx.recv().unwrap();
            configured_lock_phase(&crossing_root, "crossing-entered/metadata-held");
            // These are the exact short metadata -> Bridge critical sections used
            // by engine cancel and prompt admission, with an externally held reply.
            let returned = if mode == "cancel" {
                protocol.send_legacy_notification(&connection, CancelNotification::new("fake-session-1"))
                    .map(|()| metadata.cancel_prompt(&owner, "fake-session-1")).is_ok()
            } else {
                protocol.send_legacy_request(&connection, PromptRequest::new("fake-session-1", vec![]))
                    .map(|sent| metadata.register_prompt(&owner, serde_json::to_value(sent.id()).unwrap(), "fake-session-1")).is_ok()
            };
            // Record actual protocol return BEFORE releasing metadata. A
            // subsequent panic/channel loss cannot masquerade as a blocked send.
            std::fs::write(crossing_root.join("protocol-outcome"),
                serde_json::json!({"returned":true,"error":!returned}).to_string()).unwrap();
            drop(metadata);
            let _ = done_tx.send(returned);
        });
        held_rx.recv_timeout(std::time::Duration::from_secs(1)).unwrap(); phase("metadata-held");
        std::fs::write(&reply_trigger, b"release").unwrap();
        phase("reply-released/metadata-held");
        // Observe independently of both the SDK/Tokio task and the native-state
        // mutex. A synchronous blocked lock must not suppress the deadline or
        // mislabel an unavailable reply as an exercised admission crossing.
        let native_state = engine.native_state.clone();
        let diagnostic_root = root.clone();
        let (catalog_observed, diagnostics) = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            let mut flushed = false;
            let mut reads = 0u64;
            let mut blocked = 0u64;
            let mut poisoned = false;
            let mut last_model = "unobserved";
            let mut owner_matches = false;
            let mut root_matches = false;
            let mut observed = false;
            loop {
                if let Ok(bytes) = std::fs::read(&reply_witness) {
                    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                        flushed = value["requestId"] == witnessed_request_id
                            && value["method"] == "session/set_config_option"
                            && value["resultFlushed"] == true;
                    }
                }
                match native_state.try_lock() {
                    Ok(state) => {
                        reads += 1;
                        owner_matches = state.owner == observer_owner;
                        let session = state.session.as_ref();
                        root_matches = session.is_some_and(|session| session["sessionId"] == "fake-session-1");
                        last_model = match session.and_then(|session| session.pointer("/configOptions/0/currentValue")).and_then(serde_json::Value::as_str) {
                            Some("opaque-A") => "opaque-A", Some("opaque-C") => "opaque-C",
                            Some(_) => "other", None => "absent",
                        };
                    }
                    Err(std::sync::TryLockError::WouldBlock) => blocked += 1,
                    Err(std::sync::TryLockError::Poisoned(_)) => poisoned = true,
                }
                if flushed && owner_matches && root_matches && last_model == "opaque-C" {
                    observed = true; break;
                }
                if std::time::Instant::now() >= deadline { break; }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let diagnostics = serde_json::json!({"ownReplyFlushed":flushed,
                "nativeStateReads":reads,"nativeStateBlocked":blocked,"nativeStatePoisoned":poisoned,
                "lastModel":last_model,"ownerMatches":owner_matches,"nativeRootMatches":root_matches});
            std::fs::write(diagnostic_root.join("catalog-diagnostics"),diagnostics.to_string()).unwrap();
            (observed,diagnostics)
        }).join().unwrap();
        assert!(catalog_observed,"native reply/catalog milestone unproven: {diagnostics}");
        phase("catalog-accepted/metadata-held");
        // The reader can synchronously block the runtime's timer driver in
        // this fixture. Use a wall-clock signal to bound the ACK observation
        // while the metadata lock is deliberately held.
        let (ack_window_tx, ack_window_rx) = tokio::sync::oneshot::channel();
        let ack_window = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(25));
            let _ = ack_window_tx.send(());
        });
        tokio::select! {
            biased;
            _ = attached.recv() => panic!("public ACK must wait until configured publication has acquired metadata"),
            elapsed = ack_window_rx => elapsed.unwrap(),
        }
        ack_window.join().unwrap();
        phase("ack-withheld/metadata-held");
        phase("proceed-signalled/metadata-held");
        proceed_tx.send(()).unwrap();
        match done_rx.recv_timeout(std::time::Duration::from_secs(1)) {
            Ok(true) => phase("crossing-completed"),
            Ok(false) => { phase("protocol-error"); panic!("crossing protocol call returned error"); }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                std::fs::write(root.join("channel-disconnected"),"true").unwrap();
                phase("channel-disconnected"); panic!("crossing worker disconnected");
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("crossing completion deadline"),
        }
        worker.join().unwrap();
        let reply = tokio::time::timeout(std::time::Duration::from_secs(1),attached.recv()).await.unwrap().unwrap().unwrap();
        assert_eq!(reply.message().value()["result"]["configOptions"][0]["currentValue"], "opaque-C");
        attached.close().await.unwrap(); engine.kill().await;
        phase("done");
    });
}
