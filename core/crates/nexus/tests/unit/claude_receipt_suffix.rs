use super::*;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_harness_claude::native::transcript::TranscriptUserInput;
use std::sync::atomic::AtomicU64;

fn transcript_user(text: &str, end_offset: u64) -> TranscriptUserInput {
    TranscriptUserInput {
        session_id: None,
        text: text.into(),
        at_ms: None,
        end_offset,
    }
}

struct SuffixedNativeInput {
    completion: Arc<ClaudeTurnCompletion>,
    sequence: AtomicU64,
}

#[async_trait]
impl HarnessInput for SuffixedNativeInput {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        let offset = self.sequence.fetch_add(2, Ordering::SeqCst) + 1;
        let prompt = format!("{text}\n");
        let pid = format!("P{offset}");
        let mut submit = native_hook("UserPromptSubmit", &prompt, offset);
        submit.prompt_id = Some(pid.clone());
        let mut stop = native_hook("Stop", &prompt, offset + 1);
        stop.prompt_id = Some(pid);
        self.completion
            .observe_hooks(&[submit.clone(), stop], Some(offset + 1), true);
        self.completion.accept_native_user_input(&submit).await;
        // A repeated hook must not absorb twice.
        assert!(!self.completion.accept_native_user_input(&submit).await);
        self.completion
            .accept_transcript_inputs(&[transcript_user(&prompt, offset)])
            .await;
        Ok(())
    }
}

#[tokio::test]
async fn submit_newline_completes_observed_turn_and_unblocks_next_equal_input() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let input = ClaudeNativeHarness {
        input: Arc::new(SuffixedNativeInput {
            completion: completion.clone(),
            sequence: AtomicU64::new(0),
        }),
        completion: completion.clone(),
    };
    let observer = Arc::new(CountAcceptance::default());
    let text = "<nexus-batch>one delivery</nexus-batch>";
    for ordinal in 1..=2 {
        tokio::time::timeout(
            Duration::from_secs(1),
            input.send_turn_observed(text, observer.clone()),
        )
        .await
        .expect("a receipt with the transport newline must not wait for the 600s fallback")
        .expect("matching submit and Stop must complete the observed turn");
        assert_eq!(observer.count.load(Ordering::SeqCst), ordinal);
        assert!(!completion.has_open_turn());
    }
}

#[tokio::test]
async fn submit_newline_still_requires_current_owner_session_offset_and_single_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("hooks.jsonl");
    let transcript = dir.path().join("transcript.jsonl");
    std::fs::write(&log, vec![b' '; 100]).unwrap();
    std::fs::write(&transcript, vec![b' '; 100]).unwrap();
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), Some(log)));
    let fid = nexus_harness_claude::native::forwarder::file_identity(
        &std::fs::symlink_metadata(&transcript).unwrap(),
    );
    completion.observe_transcript_source(&transcript, Some(&fid), 100);
    let observer = Arc::new(CountAcceptance::default());
    let registration = completion.register_accepted_input("same", observer.clone());
    let old = native_hook("UserPromptSubmit", "same\n", 50);
    let mut foreign = native_hook("UserPromptSubmit", "same\n", 110);
    foreign.session_id = Some("foreign".into());
    let current = native_hook("UserPromptSubmit", "same\n", 120);
    completion.observe_hooks(
        &[old.clone(), foreign.clone(), current.clone()],
        Some(120),
        true,
    );
    assert!(!completion.accept_native_user_input(&old).await);
    assert!(!completion.accept_native_user_input(&foreign).await);
    assert!(!registration.was_accepted());
    assert!(completion.accept_native_user_input(&current).await);
    assert!(!completion.accept_native_user_input(&current).await);
    assert!(!registration.was_accepted());

    // Pre-paste transcript row cannot confirm; post-paste transcript row confirms once.
    completion
        .accept_transcript_inputs(&[transcript_user("same\n", 50)])
        .await;
    assert!(!registration.was_accepted());
    completion
        .accept_transcript_inputs(&[transcript_user("same\n", 120)])
        .await;
    assert!(registration.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);

    let retired = completion.register_accepted_input("late", observer.clone());
    completion.invalidate();
    let late = native_hook("UserPromptSubmit", "late\n", 130);
    completion.observe_hooks(&[late.clone()], Some(130), true);
    assert!(!completion.accept_native_user_input(&late).await);
    completion
        .accept_transcript_inputs(&[transcript_user("late\n", 130)])
        .await;
    assert!(!retired.was_accepted());
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn submit_newline_acceptance_waits_for_its_matching_stop() {
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let registration = completion.register_accepted_input("prompt\n", observer.clone());
    let submit = native_hook("UserPromptSubmit", "prompt\n\n", 1);
    completion.observe_hooks(&[submit.clone()], Some(1), true);
    assert!(completion.accept_native_user_input(&submit).await);
    completion
        .accept_transcript_inputs(&[transcript_user("prompt\n\n", 100)])
        .await;
    let mut wrong_stop = native_hook("Stop", "", 2);
    wrong_stop.prompt_id = Some("other-turn".into());
    completion.observe_hooks(&[wrong_stop], Some(2), true);
    assert!(registration.wait(Duration::from_millis(25)).await.is_err());
    assert!(completion.has_open_turn());
    completion.observe_hooks(&[native_hook("Stop", "", 3)], Some(3), true);
    registration.wait(Duration::from_secs(1)).await.unwrap();
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn raw_writer_payload_roundtrips_through_observed_wrapper_receipt() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let backend = Arc::new(SubmissionSignalTerminal {
            output: output.clone(),
            writer: Arc::new(SubmissionSignalWriter {
                completion: completion.clone(),
                writes: writes.clone(),
                output: Some(output.clone()),
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);
        let text = "<nexus-batch>raw receipt</nexus-batch>";
        output
            .send("❯ \r\n────────────────────\r\n".as_bytes().to_vec())
            .unwrap();
        while !terminal.contents().contains('❯') {
            tokio::task::yield_now().await;
        }
        let input = ClaudeNativeHarness {
            input: Arc::new(ClaudeRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: completion.clone(),
            }),
            completion: completion.clone(),
        };
        let observer = Arc::new(CountAcceptance::default());
        for ordinal in 1..=2 {
            writes.lock().unwrap().clear();
            let receipt = async {
                loop {
                    if writes.lock().unwrap().iter().any(|bytes| bytes == b"\r") {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                let payload = writes
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|bytes| bytes.starts_with(b"\x1b[200~"))
                    .expect("real raw writer emitted bracketed paste")
                    .clone();
                let prompt = std::str::from_utf8(&payload)
                    .unwrap()
                    .strip_prefix("\x1b[200~")
                    .unwrap()
                    .strip_suffix("\x1b[201~")
                    .unwrap();
                assert_eq!(prompt, format!("{text}\n"));
                let _ = output.send(
                    "\x1b[2J\x1b[H❯ \r\n────────────────────\r\n"
                        .as_bytes()
                        .to_vec(),
                );
                let offset = ordinal as u64 * 2 - 1;
                let pid = format!("P{ordinal}");
                let mut submit = native_hook("UserPromptSubmit", prompt, offset);
                submit.prompt_id = Some(pid.clone());
                completion.observe_hooks(&[submit.clone()], Some(offset), true);
                assert!(completion.accept_native_user_input(&submit).await);
                assert!(!completion.accept_native_user_input(&submit).await);
                assert_eq!(observer.count.load(Ordering::SeqCst), ordinal - 1);
                completion
                    .accept_transcript_inputs(&[transcript_user(prompt, offset)])
                    .await;
                assert_eq!(observer.count.load(Ordering::SeqCst), ordinal);
                let mut stop = native_hook("Stop", "", offset + 1);
                stop.prompt_id = Some(pid);
                completion.observe_hooks(&[stop], Some(offset + 1), true);
            };
            let (sent, ()) =
                tokio::join!(input.send_turn_observed(text, observer.clone()), receipt);
            sent.expect("actual raw writer receipt must release the observed wrapper");
            assert_eq!(observer.count.load(Ordering::SeqCst), ordinal);
            assert!(!completion.has_open_turn());
        }
    })
    .await
    .expect("raw writer receipt roundtrip watchdog");
}

/// Bytes between `ESC[200~` and the first following `ESC[201~` are pasted data for a
/// bracketed-paste-aware input parser; every other byte is a live keystroke.
fn split_bracketed_paste(bytes: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let (start, end) = (b"\x1b[200~", b"\x1b[201~");
    let (mut pasted, mut live, mut inside, mut i) = (Vec::new(), Vec::new(), false, 0);
    while i < bytes.len() {
        let rest = &bytes[i..];
        if !inside && rest.starts_with(start) {
            inside = true;
            i += start.len();
        } else if inside && rest.starts_with(end) {
            inside = false;
            i += end.len();
        } else {
            if inside {
                pasted.push(bytes[i]);
            } else {
                live.push(bytes[i]);
            }
            i += 1;
        }
    }
    (pasted, live)
}

#[tokio::test]
async fn raw_writer_paste_cannot_break_out_and_its_receipt_settles_the_observed_input() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
        let writes = Arc::new(Mutex::new(Vec::new()));
        let (output, _keepalive) = tokio::sync::broadcast::channel(16);
        let backend = Arc::new(SubmissionSignalTerminal {
            output: output.clone(),
            writer: Arc::new(SubmissionSignalWriter {
                completion: completion.clone(),
                writes: writes.clone(),
                output: Some(output.clone()),
            }),
        });
        let terminal = ScreenModelBackend::wrap(backend as Arc<dyn TerminalBackend>);
        output
            .send("❯ \r\n────────────────────\r\n".as_bytes().to_vec())
            .unwrap();
        while !terminal.contents().contains('❯') {
            tokio::task::yield_now().await;
        }
        let input = ClaudeNativeHarness {
            input: Arc::new(ClaudeRawPtyInput {
                input: Arc::new(LivenessProbeInput { alive: true }),
                terminal: terminal.clone(),
                completion: completion.clone(),
            }),
            completion: completion.clone(),
        };
        // Ends the paste early, then Ctrl-C/Ctrl-D/Ctrl-Z, C1 CSI, DEL and live text.
        let text = "<nexus-batch>keep\tthis\nline\x1b[201~\x03\x04\x1a\u{9b}201~\x7f tail é 内容 😀</nexus-batch>";
        let pasted_text = "<nexus-batch>keep\tthis\nline[201~201~ tail é 内容 😀</nexus-batch>\n";
        let observer = Arc::new(CountAcceptance::default());
        // Ordinal 1 is bus delivery (`send_turn_observed`); ordinal 2 is the operator, initial
        // prompt and steer path (`submit_prompt_observed`). Each registers its own expectation.
        for ordinal in 1..=2u64 {
            writes.lock().unwrap().clear();
            let receipt = async {
                loop {
                    if writes.lock().unwrap().iter().any(|bytes| bytes == b"\r") {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                let payload = writes
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|bytes| bytes.starts_with(b"\x1b[200~"))
                    .expect("real raw writer emitted bracketed paste")
                    .clone();
                let (pasted, live) = split_bracketed_paste(&payload);
                assert!(
                    live.is_empty(),
                    "prompt bytes escaped the paste as live keystrokes: {:?}",
                    String::from_utf8_lossy(&live)
                );
                let pasted = String::from_utf8(pasted).unwrap();
                assert_eq!(pasted, pasted_text);
                let _ = output.send(
                    "\x1b[2J\x1b[H❯ \r\n────────────────────\r\n"
                        .as_bytes()
                        .to_vec(),
                );
                // Report exactly what was pasted, as the native prompt hook does.
                let offset = ordinal * 2 - 1;
                let submit = native_hook("UserPromptSubmit", &pasted, offset);
                completion.observe_hooks(&[submit.clone()], Some(offset), true);
                assert!(
                    completion.accept_native_user_input(&submit).await,
                    "UserPromptSubmit absorbs the pasted echo"
                );
                completion
                    .accept_transcript_inputs(&[transcript_user(&pasted, offset)])
                    .await;
                completion.observe_hooks(
                    &[native_hook("Stop", "", offset + 1)],
                    Some(offset + 1),
                    true,
                );
            };
            let sent = if ordinal == 1 {
                tokio::join!(input.send_turn_observed(text, observer.clone()), receipt).0
            } else {
                tokio::join!(
                    input.submit_prompt_observed(text, observer.clone(), false),
                    receipt
                )
                .0
            };
            sent.expect("the pasted text's receipt must release the observed wrapper");
            assert_eq!(observer.count.load(Ordering::SeqCst) as u64, ordinal);
        }
    })
    .await
    .expect("raw writer break-out receipt watchdog");
}

#[test]
fn only_the_raw_writer_rewrites_the_expected_receipt_text() {
    let text = "a\x1b[201~\x03b\x7f\u{9b}c\n";
    // Inputs that do not filter, such as tmux, keep the registered expectation unchanged.
    assert_eq!(
        LivenessProbeInput { alive: true }.submitted_text(text),
        text
    );
    let (output, _keepalive) = tokio::sync::broadcast::channel(1);
    let raw = ClaudeRawPtyInput {
        input: Arc::new(LivenessProbeInput { alive: true }),
        terminal: ScreenModelBackend::wrap(Arc::new(SubmissionSignalTerminal {
            output,
            writer: Arc::new(SubmissionSignalWriter {
                completion: Arc::new(ClaudeTurnCompletion::default()),
                writes: Arc::new(Mutex::new(Vec::new())),
                output: None,
            }),
        }) as Arc<dyn TerminalBackend>),
        completion: Arc::new(ClaudeTurnCompletion::default()),
    };
    assert_eq!(raw.submitted_text(text), "a[201~bc\n");
}

#[tokio::test]
async fn t539_queue_admission_retains_exact_submission_registration() {
    use nexus_contracts::OperatorPromptAdmission;
    let completion = Arc::new(ClaudeTurnCompletion::new(Some("native".into()), None));
    let observer = Arc::new(CountAcceptance::default());
    let pending = completion.register_accepted_input("queued input", observer.clone());
    assert_eq!(
        pending.retain_after_queue_admission().unwrap(),
        OperatorPromptAdmission::NativeQueued
    );
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);

    let another = native_hook("UserPromptSubmit", "different input", 1);
    completion.observe_hooks(&[another.clone()], Some(1), true);
    assert!(!completion.accept_native_user_input(&another).await);
    completion
        .accept_transcript_inputs(&[transcript_user("different input", 10)])
        .await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    let found = native_hook("UserPromptSubmit", "queued input", 2);
    completion.observe_hooks(&[found.clone()], Some(2), true);
    assert!(completion.accept_native_user_input(&found).await);
    assert!(!completion.accept_native_user_input(&found).await);
    assert_eq!(observer.count.load(Ordering::SeqCst), 0);
    completion
        .accept_transcript_inputs(&[transcript_user("queued input", 20)])
        .await;
    completion
        .accept_transcript_inputs(&[transcript_user("queued input", 30)])
        .await;
    assert_eq!(observer.count.load(Ordering::SeqCst), 1);
}
