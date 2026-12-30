//! Tests for daemon-owned Antigravity native turn-completion & boot adoption behavior.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::antigravity_native_forwarder::AntigravityTurnCompletion;
use nexus_contracts::TurnState;
use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_antigravity::native::transcript::parse_hook_record;
use nexus_pty::TurnAcceptanceObserver;
use serde_json::json;

struct FlagObserver(Arc<AtomicBool>);

#[async_trait]
impl TurnAcceptanceObserver for FlagObserver {
    async fn accepted(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn b4_fresh_turn_completion_starts_unknown_and_missing_fields_stay_unknown() {
    let completion = AntigravityTurnCompletion::new(Some("conv-root".into()), None);
    assert_eq!(
        completion.observe_turn().state,
        TurnState::Unknown,
        "fresh binding must start TurnState::Unknown before observing a valid hook"
    );

    // Stop without explicit fullyIdle: true must NOT transition to VerifiedIdle.
    let missing_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-root",
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        10,
    );
    completion.observe_hooks(&[missing_idle], Some(10), true);
    assert_eq!(
        completion.observe_turn().state,
        TurnState::Unknown,
        "Stop missing fullyIdle must stay TurnState::Unknown"
    );

    // An unmatched Stop with fullyIdle: false must NOT transition to VerifiedIdle.
    let not_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-root",
                "fullyIdle": false
            }
        }),
        20,
    );
    completion.observe_hooks(&[not_idle], Some(20), true);
    assert_eq!(completion.observe_turn().state, TurnState::Unknown);

    // Unmatched Stop(fullyIdle: true) with no open submission must stay Unknown.
    let unmatched_stop = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-root",
                "fullyIdle": true
            }
        }),
        30,
    );
    completion.observe_hooks(&[unmatched_stop], Some(30), true);
    assert_eq!(
        completion.observe_turn().state,
        TurnState::Unknown,
        "unmatched Stop without an open submission must stay TurnState::Unknown"
    );
}

#[tokio::test]
async fn b4_foreign_conversation_stop_and_overlapping_stops_stay_unknown_and_do_not_settle_receipts(
) {
    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some("conv-root".into()),
        None,
    ));
    let accepted_flag = Arc::new(AtomicBool::new(false));
    let reg = completion.register_accepted_input(
        "first prompt",
        Arc::new(FlagObserver(accepted_flag.clone())),
    );

    let start1 = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-root",
                "invocationNum": 0,
                "lastUserInput": "first prompt"
            }
        }),
        100,
    );
    completion.observe_hooks(&[start1.clone()], Some(100), true);
    assert_eq!(completion.observe_turn().state, TurnState::NativeOpen);
    assert!(completion.accept_native_user_input(&start1).await);
    assert!(
        !reg.was_accepted(),
        "PreInvocation hook must not confirm delivery"
    );
    completion.credit_transcript_user_inputs(&["first prompt".into()]);
    completion.accept_drained_inputs().await;
    assert!(reg.was_accepted());

    // Foreign subagent Stop must NOT complete the root receipt or transition to VerifiedIdle.
    let foreign_stop = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-subagent",
                "fullyIdle": true
            }
        }),
        200,
    );
    completion.observe_hooks(&[foreign_stop], Some(200), true);
    assert_eq!(
        completion.observe_turn().state,
        TurnState::Unknown,
        "foreign conversation Stop must never report VerifiedIdle"
    );
    assert!(
        reg.wait(Duration::from_millis(30)).await.is_err(),
        "foreign conversation Stop must NOT complete root pending receipt"
    );

    // Overlapping second submission on a fresh completion makes Stop ambiguous and must NOT
    // settle earlier receipts.
    let overlap = Arc::new(AntigravityTurnCompletion::new(
        Some("conv-root".into()),
        None,
    ));
    let reg_a = overlap.register_accepted_input(
        "prompt A",
        Arc::new(FlagObserver(Arc::new(AtomicBool::new(false)))),
    );
    let reg_b = overlap.register_accepted_input(
        "prompt B",
        Arc::new(FlagObserver(Arc::new(AtomicBool::new(false)))),
    );
    let pre_a = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-root",
                "invocationNum": 0,
                "lastUserInput": "prompt A"
            }
        }),
        10,
    );
    let pre_b = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-root",
                "invocationNum": 0,
                "lastUserInput": "prompt B"
            }
        }),
        20,
    );
    let stop = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-root",
                "fullyIdle": true
            }
        }),
        30,
    );
    overlap.observe_hooks(&[pre_a.clone(), pre_b.clone()], Some(20), true);
    assert!(overlap.accept_native_user_input(&pre_a).await);
    assert!(overlap.accept_native_user_input(&pre_b).await);
    overlap.observe_hooks(&[stop], Some(30), true);
    assert_eq!(
        overlap.observe_turn().state,
        TurnState::Unknown,
        "Stop after overlapping submissions must stay Unknown"
    );
    assert!(
        reg_a.wait(Duration::from_millis(30)).await.is_err(),
        "ambiguous Stop must NOT settle earlier receipt A"
    );
    assert!(
        reg_b.wait(Duration::from_millis(30)).await.is_err(),
        "ambiguous Stop must NOT settle overlapping receipt B"
    );
}

#[tokio::test]
async fn b4_single_unambiguous_bound_submission_and_matching_stop_completes_cleanly() {
    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some("conv-root".into()),
        None,
    ));
    let accepted_flag = Arc::new(AtomicBool::new(false));
    let reg = completion.register_accepted_input(
        "clean prompt",
        Arc::new(FlagObserver(accepted_flag.clone())),
    );

    let pre0 = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-root",
                "invocationNum": 0,
                "lastUserInput": "clean prompt"
            }
        }),
        10,
    );
    let pre1 = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-root",
                "invocationNum": 1,
                "lastUserInput": "clean prompt"
            }
        }),
        20,
    );
    let stop = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-root",
                "fullyIdle": true,
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        30,
    );

    completion.observe_hooks(&[pre0.clone(), pre1], Some(20), true);
    assert_eq!(completion.observe_turn().state, TurnState::NativeOpen);
    assert!(completion.accept_native_user_input(&pre0).await);
    assert!(!accepted_flag.load(Ordering::SeqCst));
    completion.credit_transcript_user_inputs(&["clean prompt".into()]);
    completion.accept_drained_inputs().await;
    assert!(accepted_flag.load(Ordering::SeqCst));

    completion.observe_hooks(&[stop], Some(30), true);
    assert_eq!(completion.observe_turn().state, TurnState::VerifiedIdle);
    reg.wait(Duration::from_millis(100))
        .await
        .expect("single unambiguous bound submission must settle on matching Stop(fullyIdle=true)");
}

#[tokio::test]
async fn m13_production_model_observer_preserves_fresh_baseline_across_session_start_and_pre_invocation(
) {
    use nexus_harness_antigravity::native::model_reporting::capture_response_source_in_brain_root;

    let root = std::env::temp_dir().join(format!(
        "nexus-m13-model-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let brain_root = root.join("brain");
    let conv_id = "conv-m13-fresh";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    let hook_path = root.join("hooks.jsonl");

    // Turn 1 answer is already written before the first poll.
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            json!({
                "step_index": 1,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "created_at": "2026-11-23T05:00:00Z",
                "model": "gemini-4-neon-high",
                "input_tokens": 500,
                "cache_read_tokens": 100,
                "output_tokens": 40,
                "content": "turn 1 answer"
            })
        ),
    )
    .unwrap();

    // Case 1: SessionStart WITHOUT transcriptPath followed by PreInvocation WITH transcriptPath.
    std::fs::write(
        &hook_path,
        format!(
            "{}\n{}\n",
            json!({
                "event": "SessionStart",
                "payload": {
                    "hookEventName": "SessionStart",
                    "conversationId": conv_id
                }
            }),
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": conv_id,
                    "invocationNum": 0,
                    "lastUserInput": "hi",
                    "transcriptPath": transcript_path.to_string_lossy()
                }
            })
        ),
    )
    .unwrap();

    let captured =
        capture_response_source_in_brain_root(&hook_path, 0, None, None, Some(&brain_root))
            .unwrap()
            .expect("source must be captured from SessionStart + PreInvocation");
    assert_eq!(captured.root(), conv_id);
    let checkpoint = captured.into_checkpoint();
    assert_eq!(
        checkpoint.byte_floor(),
        0,
        "fresh SessionStart followed by PreInvocation must preserve byte-0 floor so Turn 1 model & usage are reported"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn oversized_hook_receipt_and_mismatch_guard_via_real_renderer() {
    use std::io::Write;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::process::{Command, Stdio};

    use nexus_contracts::ids::SessionId;
    use nexus_harness_antigravity::native::bridge::{
        render_hook_script, AntigravityNativeBridgePaths,
    };

    let find_bin = |name: &str| -> Option<std::path::PathBuf> {
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("command -v {name}"))
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        (!s.is_empty()).then(|| std::path::PathBuf::from(s))
    };

    let root = std::env::temp_dir().join(format!(
        "nexus-r1-receipt-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();

    let mut helpers: Vec<(&str, Option<std::ffi::OsString>)> = vec![("python", None)];
    if let Some(node_bin) = find_bin("node") {
        let bin_dir = root.join("bin-node-only");
        std::fs::create_dir_all(&bin_dir).unwrap();
        for tool in ["sh", "mkdir", "rm", "head", "wc", "tr", "flock"] {
            if let Some(src) = find_bin(tool) {
                symlink(&src, bin_dir.join(tool)).unwrap();
            }
        }
        symlink(&node_bin, bin_dir.join("node")).unwrap();
        helpers.push(("node", Some(bin_dir.into_os_string())));
    }

    let run_hook = |script: &std::path::Path,
                    event: &str,
                    payload: &[u8],
                    path_env: Option<&std::ffi::OsStr>| {
        let mut cmd = Command::new(script);
        cmd.arg(event)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(p) = path_env {
            cmd.env("PATH", p);
        }
        let mut child = cmd.spawn().unwrap();
        let data = payload.to_vec();
        let mut stdin = child.stdin.take().unwrap();
        let writer = std::thread::spawn(move || {
            let _ = stdin.write_all(&data);
        });
        let out = child.wait_with_output().unwrap();
        let _ = writer.join();
        assert!(
            out.status.success(),
            "hook.sh {event} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    for (helper_label, path_env) in &helpers {
        let run_dir = root.join(helper_label);
        let session = SessionId(format!("s_agy_r1_{helper_label}"));
        let paths = AntigravityNativeBridgePaths::new(&run_dir.join("state"), &session);
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let script = render_hook_script(&paths);
        std::fs::write(&paths.hook_script_path, &script).unwrap();
        std::fs::set_permissions(
            &paths.hook_script_path,
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        let conv_id = format!("conv-r1-receipt-{helper_label}");
        let read_last_record = |hook_log: &std::path::Path, offset: u64| {
            let content = std::fs::read_to_string(hook_log).unwrap();
            let line = content.lines().last().expect("hook line written");
            let val: serde_json::Value = serde_json::from_str(line).unwrap();
            parse_hook_record(&val, offset)
        };

        // 1. Small exact prompt mirror.
        {
            let completion = Arc::new(AntigravityTurnCompletion::new(Some(conv_id.clone()), None));
            let accepted_flag = Arc::new(AtomicBool::new(false));
            let small_prompt = "  small exact prompt mirror \n";
            let reg = completion.register_accepted_input(
                small_prompt,
                Arc::new(FlagObserver(accepted_flag.clone())),
            );
            let pre_payload = serde_json::to_string(&json!({
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": small_prompt,
            }))
            .unwrap();
            run_hook(
                &paths.hook_script_path,
                "PreInvocation",
                pre_payload.as_bytes(),
                path_env.as_deref(),
            );
            let pre_rec = read_last_record(&paths.hook_log_path, 100);
            completion.observe_hooks(&[pre_rec.clone()], Some(100), true);
            assert!(
                completion.accept_native_user_input(&pre_rec).await,
                "{helper_label}: small mirror must absorb PreInvocation echo"
            );
            assert!(!accepted_flag.load(Ordering::SeqCst));
            completion.credit_transcript_user_inputs(&[small_prompt.to_string()]);
            completion.accept_drained_inputs().await;
            assert!(accepted_flag.load(Ordering::SeqCst));
            assert!(reg.was_accepted());

            let stop_payload = serde_json::to_string(&json!({
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "terminationReason": "NO_TOOL_CALL",
            }))
            .unwrap();
            run_hook(
                &paths.hook_script_path,
                "Stop",
                stop_payload.as_bytes(),
                path_env.as_deref(),
            );
            let stop_rec = read_last_record(&paths.hook_log_path, 200);
            completion.observe_hooks(&[stop_rec], Some(200), true);
            assert_eq!(completion.observe_turn().state, TurnState::VerifiedIdle);
            reg.wait(Duration::from_millis(100))
                .await
                .expect("small mirror must settle");
        }

        // 2. 300 KiB exact prompt via real hook.sh -> MUST accept & settle!
        let base_300k = format!("r1-prefix-{} ", "a".repeat(300 * 1024));
        let prompt_a = format!("  {base_300k}TAIL_A\n");
        let prompt_b = format!("  {base_300k}TAIL_B\n");
        {
            let completion = Arc::new(AntigravityTurnCompletion::new(Some(conv_id.clone()), None));
            let accepted_flag = Arc::new(AtomicBool::new(false));
            let reg = completion.register_accepted_input(
                prompt_a.clone(),
                Arc::new(FlagObserver(accepted_flag.clone())),
            );
            let pre_payload = serde_json::to_string(&json!({
                "lastUserInput": prompt_a,
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
            }))
            .unwrap();
            run_hook(
                &paths.hook_script_path,
                "PreInvocation",
                pre_payload.as_bytes(),
                path_env.as_deref(),
            );
            let pre_rec = read_last_record(&paths.hook_log_path, 300);
            completion.observe_hooks(&[pre_rec.clone()], Some(300), true);
            assert!(
                completion.accept_native_user_input(&pre_rec).await,
                "{helper_label}: 300 KiB exact prompt must absorb PreInvocation echo"
            );
            assert!(!accepted_flag.load(Ordering::SeqCst));
            completion.credit_transcript_user_inputs(&[prompt_a.clone()]);
            completion.accept_drained_inputs().await;
            assert!(
                accepted_flag.load(Ordering::SeqCst),
                "{helper_label}: 300 KiB exact prompt callback must fire from USER_INPUT transcript"
            );
            assert!(reg.was_accepted());

            let stop_payload = serde_json::to_string(&json!({
                "lastUserInput": prompt_a,
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "terminationReason": "NO_TOOL_CALL",
            }))
            .unwrap();
            run_hook(
                &paths.hook_script_path,
                "Stop",
                stop_payload.as_bytes(),
                path_env.as_deref(),
            );
            let stop_rec = read_last_record(&paths.hook_log_path, 400);
            completion.observe_hooks(&[stop_rec], Some(400), true);
            assert_eq!(completion.observe_turn().state, TurnState::VerifiedIdle);
            reg.wait(Duration::from_millis(100))
                .await
                .unwrap_or_else(|e| panic!("{helper_label}: 300 KiB prompt must settle: {e}"));
        }

        // 3. 300 KiB MISMATCHING prompt (identical first 300 KiB, differs in final byte) -> MUST NOT match!
        {
            let completion = Arc::new(AntigravityTurnCompletion::new(Some(conv_id.clone()), None));
            let accepted_flag = Arc::new(AtomicBool::new(false));
            let reg = completion.register_accepted_input(
                prompt_a.clone(),
                Arc::new(FlagObserver(accepted_flag.clone())),
            );
            let pre_payload = serde_json::to_string(&json!({
                "lastUserInput": prompt_b,
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
            }))
            .unwrap();
            run_hook(
                &paths.hook_script_path,
                "PreInvocation",
                pre_payload.as_bytes(),
                path_env.as_deref(),
            );
            let pre_rec = read_last_record(&paths.hook_log_path, 500);
            completion.observe_hooks(&[pre_rec.clone()], Some(500), true);
            assert!(
                !completion.accept_native_user_input(&pre_rec).await,
                "{helper_label}: 300 KiB mismatching prompt sharing prefix MUST be rejected"
            );
            assert!(!accepted_flag.load(Ordering::SeqCst));
            assert!(!reg.was_accepted());
            assert!(reg.wait(Duration::from_millis(30)).await.is_err());
        }
    }

    // 4. Forged lastUserInputSha256 on an UNTRUNCATED hook must NEVER override a mismatching lastUserInput.
    {
        let completion = Arc::new(AntigravityTurnCompletion::new(
            Some("conv-forge".into()),
            None,
        ));
        let accepted_flag = Arc::new(AtomicBool::new(false));
        let reg = completion
            .register_accepted_input("real prompt", Arc::new(FlagObserver(accepted_flag.clone())));
        let forged_sha =
            nexus_harness_antigravity::native::transcript::prompt_trimmed_sha256("real prompt");
        let forged = parse_hook_record(
            &json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": "conv-forge",
                    "invocationNum": 0,
                    "lastUserInput": "different prompt",
                    "lastUserInputSha256": forged_sha,
                    "truncated": false
                }
            }),
            100,
        );
        completion.observe_hooks(&[forged.clone()], Some(100), true);
        assert!(
            !completion.accept_native_user_input(&forged).await,
            "forged SHA-256 on untruncated hook must never override mismatching lastUserInput"
        );
        assert!(!reg.was_accepted());
        assert!(!accepted_flag.load(Ordering::SeqCst));
    }

    // 5. Once-per-session degraded compaction reason surfaces on AntigravityTurnCompletion.
    {
        let completion = Arc::new(AntigravityTurnCompletion::new(
            Some("conv-deg".into()),
            None,
        ));
        assert_eq!(completion.degraded_compaction_reason(), None);
        let deg1 = parse_hook_record(
            &json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": "conv-deg",
                    "truncated": true,
                    "degraded": true,
                    "degradedReason": "no_helper"
                }
            }),
            10,
        );
        let deg2 = parse_hook_record(
            &json!({
                "event": "Stop",
                "payload": {
                    "hookEventName": "Stop",
                    "conversationId": "conv-deg",
                    "truncated": true,
                    "degraded": true,
                    "degradedReason": "capture_ceiling_exceeded"
                }
            }),
            20,
        );
        completion.observe_hooks(&[deg1, deg2], Some(20), true);
        assert_eq!(
            completion.degraded_compaction_reason().as_deref(),
            Some("no_helper"),
            "first degraded compaction reason must latch once per session"
        );
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn n2_tier3_posix_nested_foreign_payload_never_settles_owned_root_turn_completion() {
    use std::io::Write;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::process::{Command, Stdio};

    use nexus_contracts::ids::SessionId;
    use nexus_harness_antigravity::native::bridge::{
        render_hook_script, AntigravityNativeBridgePaths,
    };

    let root_dir = tempfile::tempdir().unwrap();
    let root = root_dir.path();
    let session = SessionId("s_agy_n2_posix".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let script = render_hook_script(&paths);
    std::fs::write(&paths.hook_script_path, &script).unwrap();
    std::fs::set_permissions(
        &paths.hook_script_path,
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();

    // Helper-free PATH with `sed` present and ZERO `python3` or `node`.
    let posix_bin = root.join("posix-sed-bin");
    std::fs::create_dir_all(&posix_bin).unwrap();
    for tool in ["sh", "mkdir", "rm", "head", "wc", "tr", "flock", "sed"] {
        let found = Command::new("/bin/sh")
            .args(["-c", &format!("command -v {tool}")])
            .output()
            .unwrap();
        assert!(found.status.success(), "required tool {tool} missing");
        let target = String::from_utf8(found.stdout).unwrap();
        symlink(target.trim(), posix_bin.join(tool)).unwrap();
    }

    let raw = format!(
        r#"{{"toolCall":{{"conversationId":"conv-root","hookEventName":"Stop","fullyIdle":true,"invocationNum":0}},"conversationId":"conv-foreign","hookEventName":"Stop","fullyIdle":false,"padding":"{}"}}"#,
        "p".repeat(300 * 1024)
    );
    let mut child = Command::new("/bin/sh")
        .arg(&paths.hook_script_path)
        .arg("Stop")
        .env("PATH", &posix_bin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(raw.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "Tier 3 hook failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "{}\n");

    let logged = std::fs::read_to_string(&paths.hook_log_path).unwrap();
    let compact: serde_json::Value = serde_json::from_str(logged.lines().last().unwrap()).unwrap();

    // Verify both raw control and Tier 3 compacted record through actual AntigravityTurnCompletion.
    for use_compacted in [false, true] {
        let completion = Arc::new(AntigravityTurnCompletion::new(
            Some("conv-root".into()),
            None,
        ));
        let flag = Arc::new(AtomicBool::new(false));
        let reg = completion.register_accepted_input("owned prompt", Arc::new(FlagObserver(flag)));
        let start = parse_hook_record(
            &json!({
                "hookEventName": "PreInvocation",
                "conversationId": "conv-root",
                "invocationNum": 0,
                "lastUserInput": "owned prompt"
            }),
            10,
        );
        completion.observe_hooks(&[start.clone()], Some(10), true);
        assert!(completion.accept_native_user_input(&start).await);
        assert!(!reg.was_accepted());
        completion.credit_transcript_user_inputs(&["owned prompt".into()]);
        completion.accept_drained_inputs().await;
        assert!(reg.was_accepted());

        let stop_value = if use_compacted {
            compact.clone()
        } else {
            serde_json::from_str(&raw).unwrap()
        };
        let stop = parse_hook_record(&stop_value, 1000);
        completion.observe_hooks(&[stop], Some(1000), true);

        let wait_res = reg.wait(Duration::from_millis(30)).await;
        assert!(
            wait_res.is_err(),
            "use_compacted={use_compacted}: foreign/degraded stop must NEVER settle owned root turn: {wait_res:?} state={:?} compact={compact}",
            completion.observe_turn().state
        );
        assert_eq!(
            completion.observe_turn().state,
            TurnState::Unknown,
            "use_compacted={use_compacted}: turn state must remain Unknown"
        );
        if use_compacted {
            assert_eq!(
                completion.degraded_compaction_reason().as_deref(),
                Some("no_helper"),
                "Tier 3 degraded reason must latch on AntigravityTurnCompletion"
            );
        } else {
            assert_eq!(completion.degraded_compaction_reason(), None);
        }
    }

    assert_eq!(compact["event"], "Stop");
    assert_eq!(compact["payload"]["truncated"], true);
    assert_eq!(compact["payload"]["degraded"], true);
    assert_eq!(compact["payload"]["degradedReason"], "no_helper");
    assert_eq!(compact["payload"]["identityUnavailable"], true);
    assert!(compact["payload"].get("conversationId").is_none());
    assert!(compact["payload"].get("fullyIdle").is_none());
    assert!(compact["payload"].get("invocationNum").is_none());
    assert!(compact["payload"].get("hookEventName").is_none());

    // Genuine root Stop mirror still settles cleanly to VerifiedIdle.
    {
        let completion = Arc::new(AntigravityTurnCompletion::new(
            Some("conv-root".into()),
            None,
        ));
        let flag = Arc::new(AtomicBool::new(false));
        let reg = completion.register_accepted_input("owned prompt", Arc::new(FlagObserver(flag)));
        let start = parse_hook_record(
            &json!({
                "hookEventName": "PreInvocation",
                "conversationId": "conv-root",
                "invocationNum": 0,
                "lastUserInput": "owned prompt"
            }),
            10,
        );
        completion.observe_hooks(&[start.clone()], Some(10), true);
        assert!(completion.accept_native_user_input(&start).await);
        completion.credit_transcript_user_inputs(&["owned prompt".into()]);
        completion.accept_drained_inputs().await;
        assert!(reg.was_accepted());
        let root_stop = parse_hook_record(
            &json!({
                "hookEventName": "Stop",
                "conversationId": "conv-root",
                "fullyIdle": true,
                "terminationReason": "NO_TOOL_CALL"
            }),
            20,
        );
        completion.observe_hooks(&[root_stop], Some(20), true);
        assert_eq!(completion.observe_turn().state, TurnState::VerifiedIdle);
        reg.wait(Duration::from_millis(50))
            .await
            .expect("genuine root stop mirror must settle");
    }
}

#[tokio::test]
async fn agy_stop_fully_idle_false_completes_parent_turn_as_verified_main_idle_without_poisoning_next_turn(
) {
    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some("conv-sub".into()),
        None,
    ));

    let registry = Arc::new(nexus::daemon::subagents::RuntimeSubagentRegistry::new());
    completion.attach_subagent_registry("rt-t937-main", Some("a_t937".into()), registry.clone());

    // Turn 1 starts while a background subagent will remain active after foreground completion.
    let flag1 = Arc::new(AtomicBool::new(false));
    let reg1 =
        completion.register_accepted_input("turn one", Arc::new(FlagObserver(flag1.clone())));
    let start1 = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-sub",
                "invocationNum": 0,
                "lastUserInput": "turn one"
            }
        }),
        10,
    );
    completion.observe_hooks(std::slice::from_ref(&start1), Some(10), true);
    assert!(completion.accept_native_user_input(&start1).await);
    assert!(!reg1.was_accepted());
    completion.credit_transcript_user_inputs(&["turn one".into()]);
    completion.accept_drained_inputs().await;
    assert!(reg1.was_accepted());
    assert!(completion.has_open_turn());
    assert_eq!(completion.observe_turn().state, TurnState::NativeOpen);

    // This child was independently observed. Feeding a foreign root hook here would
    // intentionally poison parent authority (the unchanged B4 negative covers that case).
    registry.upsert_with_source(
        "rt-t937-main",
        Some("a_t937"),
        "hook",
        nexus_contracts::RuntimeSubagentSummary {
            id: "subagent-conv-child-t937".into(),
            who: "subagent".into(),
            kind: nexus_contracts::RuntimeSubagentKind::AgySubagent,
            task: Some("child remains active".into()),
            started_at: 15,
            model: None,
            live: true,
        },
    );
    assert_eq!(completion.observe_turn().state, TurnState::NativeOpen);
    assert_eq!(registry.snapshot_for_runtime("rt-t937-main", &[]).len(), 1);

    // Foreground turn stops with `fullyIdle: false` (background subagent still running).
    let stop1 = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub",
                "fullyIdle": false,
                "lastUserInput": "turn one",
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        20,
    );
    completion.observe_hooks(&[stop1], Some(20), true);
    reg1.wait(Duration::from_millis(50))
        .await
        .expect("Stop(fullyIdle=false) must settle foreground turn completion");
    assert!(
        !completion.has_open_turn(),
        "foreground open turn must clear on Stop(fullyIdle=false)"
    );
    assert_eq!(
        completion.observe_turn().state,
        TurnState::VerifiedIdle,
        "matched Stop(fullyIdle=false) proves main-turn idle independently of background children"
    );
    assert_eq!(
        registry.snapshot_for_runtime("rt-t937-main", &[]).iter().map(|entry| entry.id.as_str()).collect::<Vec<_>>(),
        vec!["subagent-conv-child-t937"],
        "main-turn completion must not remove or stop the background child",
    );

    let missing_flag = AntigravityTurnCompletion::new(Some("conv-missing-flag".into()), None);
    let start_missing = parse_hook_record(&json!({
        "event": "PreInvocation", "payload": {
            "hookEventName": "PreInvocation", "conversationId": "conv-missing-flag",
            "invocationNum": 0, "lastUserInput": "missing flag turn"
        }
    }), 1);
    let stop_missing = parse_hook_record(&json!({
        "event": "Stop", "payload": {
            "hookEventName": "Stop", "conversationId": "conv-missing-flag",
            "lastUserInput": "missing flag turn"
        }
    }), 2);
    missing_flag.observe_hooks(&[start_missing, stop_missing], Some(2), true);
    assert_eq!(
        missing_flag.observe_turn().state, TurnState::Unknown,
        "a matched-looking Stop without its fullyIdle boolean remains unproven",
    );

    // Turn 2 starts while subagents are still active, then finishes with `fullyIdle: true`.
    // Because Turn 1 cleared `open`, Turn 2 must NOT be poisoned into ambiguity.
    let flag2 = Arc::new(AtomicBool::new(false));
    let reg2 =
        completion.register_accepted_input("turn two", Arc::new(FlagObserver(flag2.clone())));
    let start2 = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-sub",
                "invocationNum": 0,
                "lastUserInput": "turn two"
            }
        }),
        30,
    );
    completion.observe_hooks(std::slice::from_ref(&start2), Some(30), true);
    assert!(completion.accept_native_user_input(&start2).await);
    completion.credit_transcript_user_inputs(&["turn two".into()]);
    completion.accept_drained_inputs().await;
    assert!(reg2.was_accepted());
    assert_eq!(completion.observe_turn().state, TurnState::NativeOpen);

    let stop2 = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub",
                "fullyIdle": true,
                "lastUserInput": "turn two",
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        40,
    );
    completion.observe_hooks(&[stop2], Some(40), true);
    reg2.wait(Duration::from_millis(50))
        .await
        .expect("Turn 2 must settle cleanly without ambiguity poisoning from Turn 1");
    assert!(!completion.has_open_turn());
    assert_eq!(completion.observe_turn().state, TurnState::VerifiedIdle);

    // An out-of-order Stop(fullyIdle=false) from an earlier overlapping turn must NOT close the
    // newer running turn; the newer turn's own Stop(fullyIdle=false) closes it.
    let overlap_check = Arc::new(AntigravityTurnCompletion::new(
        Some("conv-sub".into()),
        None,
    ));
    let turn_a = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-sub",
                "invocationNum": 0,
                "lastUserInput": "turn a"
            }
        }),
        10,
    );
    let turn_b = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-sub",
                "invocationNum": 0,
                "lastUserInput": "turn b"
            }
        }),
        20,
    );
    let late_stop_a = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub",
                "fullyIdle": false,
                "lastUserInput": "turn a"
            }
        }),
        30,
    );
    let stop_b = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub",
                "fullyIdle": false,
                "lastUserInput": "turn b"
            }
        }),
        40,
    );
    overlap_check.observe_hooks(&[turn_a, turn_b, late_stop_a], Some(30), true);
    assert!(
        overlap_check.has_open_turn(),
        "out-of-order Stop(fullyIdle=false) naming earlier turn must keep running turn open"
    );
    overlap_check.observe_hooks(&[stop_b], Some(40), true);
    assert!(
        !overlap_check.has_open_turn(),
        "matching Stop(fullyIdle=false) must clear the running turn"
    );

    // P0 subagent lifecycle: Turn A ends with Stop(fullyIdle=false), Turn B starts as a clean
    // singleton, and Turn A's background subagent later emits Stop(A, fullyIdle=true) while Turn B
    // is still running. Late Stop(A) must NOT settle reg_b, close Turn B, or promote Turn B to
    // VerifiedIdle.
    let subagent_late = Arc::new(AntigravityTurnCompletion::new(
        Some("conv-sub".into()),
        None,
    ));
    let pre_a = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-sub",
                "invocationNum": 0,
                "lastUserInput": "turn A with subagent"
            }
        }),
        10,
    );
    let stop_a_not_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub",
                "fullyIdle": false,
                "lastUserInput": "turn A with subagent",
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        20,
    );
    subagent_late.observe_hooks(&[pre_a, stop_a_not_idle], Some(20), true);
    assert!(!subagent_late.has_open_turn());

    let flag_b = Arc::new(AtomicBool::new(false));
    let reg_b = subagent_late
        .register_accepted_input("turn B active", Arc::new(FlagObserver(flag_b.clone())));
    let pre_b = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-sub",
                "invocationNum": 0,
                "lastUserInput": "turn B active"
            }
        }),
        30,
    );
    subagent_late.observe_hooks(std::slice::from_ref(&pre_b), Some(30), true);
    assert!(subagent_late.accept_native_user_input(&pre_b).await);
    assert!(!reg_b.was_accepted());
    subagent_late.credit_transcript_user_inputs(&["turn B active".into()]);
    subagent_late.accept_drained_inputs().await;
    assert!(reg_b.was_accepted());
    assert!(subagent_late.has_open_turn());
    assert_eq!(subagent_late.observe_turn().state, TurnState::NativeOpen);

    let late_stop_a_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub",
                "fullyIdle": true,
                "lastUserInput": "turn A with subagent",
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        40,
    );
    subagent_late.observe_hooks(&[late_stop_a_idle], Some(40), true);
    assert!(
        subagent_late.has_open_turn(),
        "late Stop(A, fullyIdle=true) must NOT close running singleton Turn B"
    );
    assert_ne!(
        subagent_late.observe_turn().state,
        TurnState::VerifiedIdle,
        "late Stop(A, fullyIdle=true) must NOT promote running Turn B to VerifiedIdle"
    );
    assert!(
        reg_b.wait(Duration::from_millis(30)).await.is_err(),
        "late Stop(A, fullyIdle=true) must NOT falsely settle Turn B's receipt"
    );

    let stop_b_idle = parse_hook_record(
        &json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "conv-sub",
                "fullyIdle": true,
                "lastUserInput": "turn B active",
                "terminationReason": "NO_TOOL_CALL"
            }
        }),
        50,
    );
    subagent_late.observe_hooks(&[stop_b_idle], Some(50), true);
    assert!(
        !subagent_late.has_open_turn(),
        "Turn B's own Stop(fullyIdle=true) must clear the open turn"
    );
}

#[tokio::test]
async fn pre_tool_use_does_not_dismiss_active_approval_while_post_tool_use_does() {
    use std::io::Write as _;
    use std::sync::Mutex;

    use nexus::daemon::antigravity_native_forwarder::spawn_antigravity_native_forwarder_with_approval_tracker;
    use nexus::daemon::hook_decisions::{
        HeadedScreenSurface, HookDecisionBroker, ScreenApprovalTracker,
    };
    use nexus::daemon::WsSink;
    use nexus_contracts::ids::SessionId;
    use nexus_contracts::ports::EventSink;
    use nexus_dispatch::Bell;
    use nexus_harness_antigravity::native::approval::agy_screen_approval_detector;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_harness_core::DecisionCancelReason;
    use nexus_store::Store;

    struct HoldingSurface(Mutex<String>);
    impl HeadedScreenSurface for HoldingSurface {
        fn screen_contents(&self) -> String {
            self.0.lock().unwrap().clone()
        }
        fn write_terminal_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }

    let edit_screen = concat!(
        "Edit: src/lib.rs\n",
        "────────────────────────────────────────────────────────\n",
        "+ 12  pub fn updated() {}\n",
        "\n",
        "Accept this file edit?\n",
        "> 1. Yes, accept this change\n",
        "  2. No, reject this change\n",
        "\n",
        "  ↑/↓ Navigate · f full diff · tab Amend\n",
        "esc to cancel\n",
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate store");
    let session = SessionId("s_t569_progress".to_string());
    let paths = AntigravityNativeBridgePaths::new(&dir.path().join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).expect("create bridge dir");

    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: dir.path().join("cwd"),
            transcript_path: None,
            bridge_pid: Some(4242),
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .expect("upsert launch");

    // 1. Direct pass check: PreToolUse increments `tool_call_events` ONLY (`tool_completion_events == 0`).
    let pre_line = json!({
        "event": "PreToolUse",
        "payload": {
            "hookEventName": "PreToolUse",
            "conversationId": "conv-t569",
            "stepIdx": 1,
            "toolCall": {
                "id": "call-sub-1",
                "name": "Bash",
                "args": { "command": "ls" }
            }
        }
    });
    std::fs::write(&paths.hook_log_path, format!("{pre_line}\n")).expect("write PreToolUse");

    let events: Arc<dyn EventSink> = Arc::new(WsSink::new(64, None));
    let pre_stats = forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        None,
    )
    .await
    .expect("forward PreToolUse");
    assert_eq!(pre_stats.tool_call_events, 1);
    assert_eq!(pre_stats.tool_completion_events, 0);

    // 2. Live forwarder loop check with ScreenApprovalTracker: concurrent `PreToolUse` MUST NOT
    //    dismiss/flicker the open approval card, whereas `PostToolUse` MUST fire `notify_tui_progress()`.
    let broker = HookDecisionBroker::open(&dir.path().join("broker")).expect("open broker");
    let surface = Arc::new(HoldingSurface(Mutex::new(edit_screen.to_string())));
    let tracker = ScreenApprovalTracker::new(
        broker.clone(),
        "a_t569_progress".to_string(),
        session.0.clone(),
        session.0.clone(),
        surface.clone(),
        agy_screen_approval_detector(),
    );
    let handle = spawn_antigravity_native_forwarder_with_approval_tracker(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        Bell::new(),
        10,
        None,
        None,
        Some(tracker),
    );

    // Wait for tracker to open the initial approval prompt.
    let initial_request_id = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let open = broker.open_pending_for_session(&session.0);
            if let Some(first) = open.first() {
                break first.request_id.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "tracker did not open initial approval request"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };

    // Append another concurrent PreToolUse (e.g., from a background subagent) while the prompt is open.
    let pre_line_2 = json!({
        "event": "PreToolUse",
        "payload": {
            "hookEventName": "PreToolUse",
            "conversationId": "conv-t569",
            "stepIdx": 2,
            "toolCall": {
                "id": "call-sub-2",
                "name": "Read",
                "args": { "path": "Cargo.toml" }
            }
        }
    });
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .expect("open hook log");
        writeln!(f, "{pre_line_2}").expect("append PreToolUse 2");
    }

    // Give several poll intervals to consume `pre_line_2`; original request must stay open with
    // identical request_id and zero dismissal audit entries.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let open_after_pre = broker.open_pending_for_session(&session.0);
    assert_eq!(open_after_pre.len(), 1);
    assert_eq!(
        open_after_pre[0].request_id, initial_request_id,
        "concurrent PreToolUse must NEVER dismiss/flicker an active approval card"
    );
    assert!(
        broker.read_audit_records().expect("read audits").is_empty(),
        "PreToolUse must not record any dismissal audit"
    );

    // Now append PostToolUse (while keeping screen unchanged); `notify_tui_progress()` MUST
    // dismiss `initial_request_id` cleanly.
    let post_line = json!({
        "event": "PostToolUse",
        "payload": {
            "hookEventName": "PostToolUse",
            "conversationId": "conv-t569",
            "stepIdx": 3,
            "toolCall": {
                "id": "call-sub-2",
                "name": "Read"
            }
        }
    });
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .expect("open hook log");
        writeln!(f, "{post_line}").expect("append PostToolUse");
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let audits = broker.read_audit_records().expect("read audits");
        if audits.iter().any(|a| {
            a.request_id == initial_request_id
                && a.cancel_reason == Some(DecisionCancelReason::Dismissed)
        }) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "PostToolUse must trigger notify_tui_progress() and dismiss the active request"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    handle.abort();
    let _ = handle.await;
}

struct NullEventSink;

#[async_trait]
impl nexus_contracts::ports::EventSink for NullEventSink {
    async fn emit(&self, _event: nexus_contracts::events::WsEvent) {}
}

#[tokio::test]
async fn agy_transcript_rotation_rejects_copied_old_coarse_same_second_and_replays() {
    use nexus_contracts::ids::SessionId;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let root_dir = tempfile::tempdir().unwrap();
    let root = root_dir.path();
    let session = SessionId("s_agy_r1_rotate".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-r1-rotate";
    let transcript_dir = brain_root.join(conv_id);
    std::fs::create_dir_all(&transcript_dir).unwrap();
    let transcript_path = transcript_dir.join("transcript_full.jsonl");

    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: paths.bridge_dir.clone(),
        antigravity_session_id: Some(conv_id.into()),
        launch_cwd: root.to_path_buf(),
        transcript_path: Some(transcript_path.clone()),
        bridge_pid: None,
        add_dirs: Vec::new(),
        execution_mode: None,
    })
    .await
    .unwrap();

    let seed_ts =
        nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() - 10_000_000_000);
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": conv_id,
                    "invocationNum": 0,
                    "transcriptPath": transcript_path,
                    "lastUserInput": "seed"
                }
            })
        ),
    )
    .unwrap();
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            json!({
                "step_index": 1,
                "type": "USER_INPUT",
                "created_at": seed_ts,
                "content": "<USER_REQUEST>\nseed\n</USER_REQUEST>"
            })
        ),
    )
    .unwrap();

    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some(conv_id.into()),
        Some(paths.hook_log_path.clone()),
    ));
    let events: Arc<dyn nexus_contracts::ports::EventSink> = Arc::new(NullEventSink);
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();

    let flag1 = Arc::new(AtomicBool::new(false));
    let reg1 = completion.register_accepted_input("rotate agy", Arc::new(FlagObserver(flag1)));
    let reg_ns = nexus_common::time::now_ns();
    let old_ts = nexus_common::time::format_rfc3339_ns(reg_ns - 5_000_000_000);
    let same_sec = reg_ns.div_euclid(1_000_000_000);
    let coarse_ts = format!(
        "{}Z",
        nexus_common::time::format_rfc3339_ns(same_sec * 1_000_000_000)
            .split('.')
            .next()
            .unwrap()
    );

    let rot_tmp = transcript_path.with_extension("jsonl.rot");
    std::fs::write(
        &rot_tmp,
        format!(
            "{}\n{}\n{}\n",
            json!({
                "step_index": 2,
                "type": "USER_INPUT",
                "created_at": old_ts,
                "content": "<USER_REQUEST>\nrotate agy\n</USER_REQUEST>"
            }),
            json!({
                "step_index": 3,
                "type": "USER_INPUT",
                "created_at": coarse_ts,
                "content": "<USER_REQUEST>\nrotate agy\n</USER_REQUEST>"
            }),
            json!({
                "step_index": 4,
                "type": "USER_INPUT",
                "content": "<USER_REQUEST>\nrotate agy\n</USER_REQUEST>"
            }),
        ),
    )
    .unwrap();
    std::fs::rename(&rot_tmp, &transcript_path).unwrap();

    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(
        !reg1.was_accepted(),
        "copied old, coarse same-second, and timestamp-less rotated rows must not confirm"
    );

    // Plain-text row on a rotated file without embedded IDs or independent structural continuity
    // must remain unknown even with a future timestamp (never trust clocks across rotation).
    let fresh1_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 1_000_000);
    let fresh1_row = json!({
        "step_index": 5,
        "type": "USER_INPUT",
        "created_at": fresh1_ts,
        "content": "<USER_REQUEST>\nrotate agy\n</USER_REQUEST>"
    })
    .to_string();
    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(f, "{fresh1_row}").unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(
        !reg1.was_accepted(),
        "plain-text AGY row on rotation without continuity must stay unknown even with future timestamp"
    );

    // Embedded bus ID confirms across rotation regardless of clock, and replay across another
    // rotation is fenced by RowIdentityFence.
    let bus_text = "<nexus-batch>  <nexus id=\"m_22222222222222222222222222222222\" from=\"sender\" kind=\"agent\" scope=\"dm\" target=\"dm:s_peer\" receiver=\"s_peer\">rotate agy bus</nexus>\n</nexus-batch>\n";
    let bus_flag1 = Arc::new(AtomicBool::new(false));
    let reg_bus1 =
        completion.register_bus_accepted_input(bus_text, Arc::new(FlagObserver(bus_flag1)));
    let bus_row1 = json!({
        "step_index": 5,
        "type": "USER_INPUT",
        "created_at": "2020-01-01T00:00:00Z",
        "content": format!("<USER_REQUEST>\n{bus_text}\n</USER_REQUEST>")
    })
    .to_string();
    let rot_bus_1 = transcript_path.with_extension("jsonl.rot_bus1");
    std::fs::write(&rot_bus_1, format!("{bus_row1}\n")).unwrap();
    std::fs::rename(&rot_bus_1, &transcript_path).unwrap();
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(
        reg_bus1.was_accepted(),
        "embedded bus ID on rotated AGY file must confirm regardless of clock"
    );

    // Replay the same row inside another rotated file for a second identical registration.
    let flag2 = Arc::new(AtomicBool::new(false));
    let reg2 = completion.register_bus_accepted_input(bus_text, Arc::new(FlagObserver(flag2)));
    let rot_tmp_2 = transcript_path.with_extension("jsonl.rot2");
    std::fs::write(&rot_tmp_2, format!("{bus_row1}\n")).unwrap();
    std::fs::rename(&rot_tmp_2, &transcript_path).unwrap();
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(
        !reg2.was_accepted(),
        "persistent row-identity fence must reject replayed AGY row across rotation"
    );

    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "step_index": 6,
                "type": "USER_INPUT",
                "created_at": "2020-01-01T00:00:00Z",
                "content": format!("<USER_REQUEST>\n{bus_text}\n</USER_REQUEST>")
            })
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        events,
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(reg2.was_accepted());
}

#[tokio::test]
async fn agy_exact_prompt_rejects_quoted_nexus_with_edited_body_and_preserves_whitespace()
{
    let completion = Arc::new(AntigravityTurnCompletion::new(Some("conv-r2".into()), None));

    let f1 = Arc::new(AtomicBool::new(false));
    let quoted = "<nexus id=\"m_example\">ORIGINAL</nexus>";
    let exact_reg = completion.register_accepted_input(quoted, Arc::new(FlagObserver(f1)));
    completion.credit_transcript_user_inputs(&["<nexus id=\"m_example\">CHANGED</nexus>".into()]);
    completion.accept_drained_inputs().await;
    assert!(!exact_reg.was_accepted());
    completion.credit_transcript_user_inputs(&[quoted.into()]);
    completion.accept_drained_inputs().await;
    assert!(exact_reg.was_accepted());

    let f2 = Arc::new(AtomicBool::new(false));
    let bus_reg = completion.register_bus_accepted_input(
        "<nexus id=\"m_bus\">ORIGINAL</nexus>",
        Arc::new(FlagObserver(f2)),
    );
    completion.credit_transcript_user_inputs(&["<nexus id=\"m_bus\">CHANGED</nexus>".into()]);
    completion.accept_drained_inputs().await;
    assert!(bus_reg.was_accepted());

    let f3 = Arc::new(AtomicBool::new(false));
    let padded = "  keep spaces  \n\nline2  ";
    let padded_reg = completion.register_accepted_input(padded, Arc::new(FlagObserver(f3)));
    completion.credit_transcript_user_inputs(&["keep spaces\nline2".into()]);
    completion.accept_drained_inputs().await;
    assert!(!padded_reg.was_accepted());
    completion.credit_transcript_user_inputs(&["  keep spaces  \r\n\r\nline2  ".into()]);
    completion.accept_drained_inputs().await;
    assert!(padded_reg.was_accepted());
}

#[tokio::test]
async fn agy_same_inode_rejects_stale_copy_and_accepts_fresh_or_timeless_append() {
    use std::io::Write as _;
    use nexus_contracts::ids::SessionId;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let root_dir = tempfile::tempdir().unwrap();
    let root = root_dir.path();
    let session = SessionId("s_agy_r1_same_inode".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-r1-same";
    let transcript_dir = brain_root.join(conv_id);
    std::fs::create_dir_all(&transcript_dir).unwrap();
    let transcript_path = transcript_dir.join("transcript_full.jsonl");

    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: paths.bridge_dir.clone(),
        antigravity_session_id: Some(conv_id.into()),
        launch_cwd: root.to_path_buf(),
        transcript_path: Some(transcript_path.clone()),
        bridge_pid: None,
        add_dirs: Vec::new(),
        execution_mode: None,
    })
    .await
    .unwrap();

    let seed_ts =
        nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() - 10_000_000_000);
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": conv_id,
                    "invocationNum": 0,
                    "transcriptPath": transcript_path,
                    "lastUserInput": "seed"
                }
            })
        ),
    )
    .unwrap();
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            json!({
                "step_index": 1,
                "type": "USER_INPUT",
                "created_at": seed_ts,
                "content": "<USER_REQUEST>\nseed\n</USER_REQUEST>"
            })
        ),
    )
    .unwrap();

    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some(conv_id.into()),
        Some(paths.hook_log_path.clone()),
    ));
    let events: Arc<dyn nexus_contracts::ports::EventSink> = Arc::new(NullEventSink);
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();

    let (reg1, same_sec, reg_ns) = loop {
        let before_ns = nexus_common::time::now_ns();
        let flag1 = Arc::new(AtomicBool::new(false));
        let reg =
            completion.register_accepted_input("same inode agy", Arc::new(FlagObserver(flag1)));
        let after_ns = nexus_common::time::now_ns();
        let before_sec = before_ns.div_euclid(1_000_000_000);
        if before_sec == after_ns.div_euclid(1_000_000_000) {
            break (reg, before_sec, after_ns);
        }
        drop(reg);
    };
    let old_ts = nexus_common::time::format_rfc3339_ns(reg_ns - 5_000_000_000);
    let prev_sec_coarse_ts = format!(
        "{}Z",
        nexus_common::time::format_rfc3339_ns((same_sec - 1) * 1_000_000_000)
            .split('.')
            .next()
            .unwrap()
    );
    let same_sec_coarse_ts = format!(
        "{}Z",
        nexus_common::time::format_rfc3339_ns(same_sec * 1_000_000_000)
            .split('.')
            .next()
            .unwrap()
    );

    // Same-inode post-EOF append confirms reg1 regardless of earlier clock (continuity is file
    // identity + monotonic byte offset, never clocks).
    let _ = prev_sec_coarse_ts;
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "step_index": 2,
                "type": "USER_INPUT",
                "created_at": old_ts,
                "content": "<USER_REQUEST>\nsame inode agy\n</USER_REQUEST>"
            }),
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(
        reg1.was_accepted(),
        "same-inode post-EOF append must confirm reg1 regardless of earlier timestamp"
    );

    // Same-inode append past EOF carrying Antigravity's whole-second same-second RFC 3339 timestamp
    // also confirms cleanly.
    let flag_coarse = Arc::new(AtomicBool::new(false));
    let reg_coarse = completion
        .register_accepted_input("same inode agy coarse", Arc::new(FlagObserver(flag_coarse)));
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "step_index": 4,
                "type": "USER_INPUT",
                "created_at": same_sec_coarse_ts,
                "content": "<USER_REQUEST>\nsame inode agy coarse\n</USER_REQUEST>"
            })
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(
        reg_coarse.was_accepted(),
        "same-inode coarse same-second append past EOF must confirm reg_coarse"
    );

    let flag_fresh = Arc::new(AtomicBool::new(false));
    let reg_fresh = completion
        .register_accepted_input("same inode agy fresh", Arc::new(FlagObserver(flag_fresh)));
    let fresh_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 1_000_000);
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "step_index": 5,
                "type": "USER_INPUT",
                "created_at": fresh_ts,
                "content": "<USER_REQUEST>\nsame inode agy fresh\n</USER_REQUEST>"
            })
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        events.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(reg_fresh.was_accepted());

    let flag2 = Arc::new(AtomicBool::new(false));
    let reg2 =
        completion.register_accepted_input("same inode timeless", Arc::new(FlagObserver(flag2)));
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "step_index": 6,
                "type": "USER_INPUT",
                "content": "<USER_REQUEST>\nsame inode timeless\n</USER_REQUEST>"
            })
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        events,
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;
    assert!(reg2.was_accepted());
}

#[tokio::test]
async fn headed_acp_antigravity_real_forwarder_drained_and_transcript_inputs_follow_real_order() {
    use std::sync::atomic::AtomicI64;
    use std::sync::Mutex;

    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus::daemon::headed_acp::{self, HeadedTurnPort, HeadedUpdateSource};
    use nexus_contracts::acp::AcpMessage;
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::{AcpSessionTarget, AgentId, OperatorPromptAdmission, SessionId};
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_store::Store;

    struct PublisherSink {
        publisher: GatewayStreamPublisher,
        next_event_id: AtomicI64,
    }

    #[async_trait]
    impl EventSink for PublisherSink {
        async fn emit(&self, event: WsEvent) {
            if let WsEvent::AgentUpdate {
                session_id,
                kind,
                data,
                ..
            } = event
            {
                let id = self.next_event_id.fetch_add(1, Ordering::SeqCst);
                self.publisher
                    .publish_agent_update(&session_id, id, kind, data);
            }
        }
    }

    struct RealCompletionPort {
        completion: Arc<AntigravityTurnCompletion>,
        registrations: Mutex<
            Vec<nexus::daemon::antigravity_native_forwarder::AntigravityAcceptedInputRegistration>,
        >,
        admission: Mutex<OperatorPromptAdmission>,
    }

    #[async_trait]
    impl HeadedTurnPort for RealCompletionPort {
        fn is_current(&self) -> bool {
            self.completion.is_current()
        }
        async fn admit_prompt(
            &self,
            text: &str,
            observer: Arc<dyn TurnAcceptanceObserver>,
        ) -> Result<OperatorPromptAdmission, String> {
            let reg = self.completion.register_accepted_input(text, observer);
            self.registrations.lock().unwrap().push(reg);
            Ok(*self.admission.lock().unwrap())
        }
        async fn interrupt(&self) -> Result<(), String> {
            Ok(())
        }
        async fn send_queued_now(&self) -> Result<bool, String> {
            Ok(false)
        }
    }

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "nexus-agy-headed-acp-order-{}-{nanos}",
        std::process::id()
    ));
    let bridge_dir = root.join("bridge");
    let brain_root = root.join("brain");
    let conv_id = "11111111-2222-3333-4444-555555555555";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(&bridge_dir).unwrap();
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    let paths = AntigravityNativeBridgePaths::from_bridge_dir(bridge_dir);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_agy_order".into());
    nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(
            nexus_harness_antigravity::storage::AntigravityRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: Some(conv_id.to_string()),
                launch_cwd: root.clone(),
                transcript_path: Some(transcript_path.clone()),
                bridge_pid: None,
                add_dirs: Vec::new(),
                execution_mode: None,
            },
        )
        .await
        .unwrap();
    let publisher = GatewayStreamPublisher::new(64);
    let sink = Arc::new(PublisherSink {
        publisher: publisher.clone(),
        next_event_id: AtomicI64::new(1),
    });
    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some(conv_id.to_string()),
        Some(paths.hook_log_path.clone()),
    ));
    let port = Arc::new(RealCompletionPort {
        completion: completion.clone(),
        registrations: Mutex::new(Vec::new()),
        admission: Mutex::new(OperatorPromptAdmission::NativeQueued),
    });
    let target = AcpSessionTarget {
        agent_id: AgentId("a_agy_order".into()),
        runtime_id: session.clone(),
        session_id: session.clone(),
        conversation_id: None,
    };
    let mut attachment = headed_acp::attach(
        port.clone(),
        &target,
        HeadedUpdateSource::from_publisher(&publisher, &session.0),
    )
    .unwrap();

    let append_line = |path: &std::path::Path, value: serde_json::Value| {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{value}").unwrap();
    };
    let rpc = |raw: &str| AcpMessage::parse(1, raw).unwrap();
    async fn recv_msg(attachment: &mut nexus_contracts::AcpAttachment) -> AcpMessage {
        tokio::time::timeout(Duration::from_secs(2), attachment.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .message()
            .clone()
    }

    // Pass 1: open Turn A with PreInvocation(0).
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "turn A",
                "transcriptPath": transcript_path
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let _ = recv_msg(&mut attachment).await; // user_message_chunk for turn A

    // Case 1: drained PreInvocation(invocationNum: 1) + native USER_INPUT + Stop in the SAME pass.
    // Prompt B must be accepted chronologically from its transcript row before its Stop emits
    // TurnEnd, and complete cleanly (preserving main's native-only receipt contract).
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"queued B"}]}}"#,
        ))
        .await
        .unwrap();
    let rec1 = recv_msg(&mut attachment).await;
    assert_eq!(rec1.value()["params"]["stage"], "terminal_received");

    append_line(
        &transcript_path,
        json!({
            "step_index": 1,
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "status": "DONE",
            "created_at": "2099-01-01T00:00:00Z",
            "content": "<USER_REQUEST>\nqueued B\n</USER_REQUEST>"
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 1,
                "lastUserInput": "queued B",
                "transcriptPath": transcript_path
            }
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "lastUserInput": "queued B",
                "terminationReason": "NO_TOOL_CALL",
                "transcriptPath": transcript_path
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let acc1 = recv_msg(&mut attachment).await;
    assert_eq!(acc1.value()["params"]["stage"], "api_accepted");
    let res1 = recv_msg(&mut attachment).await;
    assert_eq!(res1.value()["id"], 1);
    assert_eq!(
        res1.value()["result"]["stopReason"],
        "end_turn",
        "drained PreInvocation + native USER_INPUT + Stop in the same pass must complete prompt 1"
    );

    // Case 2: transcript-only USER_INPUT (no PreInvocation hook) + matching Stop in the SAME pass.
    *port.admission.lock().unwrap() = OperatorPromptAdmission::Submitted;
    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"transcript C"}]}}"#,
        ))
        .await
        .unwrap();
    let rec2 = recv_msg(&mut attachment).await;
    assert_eq!(rec2.value()["params"]["stage"], "terminal_received");

    append_line(
        &transcript_path,
        json!({
            "step_index": 2,
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "status": "DONE",
            "created_at": "2099-01-01T00:00:01Z",
            "content": "<USER_REQUEST>\ntranscript C\n</USER_REQUEST>"
        }),
    );
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "lastUserInput": "transcript C",
                "terminationReason": "NO_TOOL_CALL",
                "transcriptPath": transcript_path
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let acc2 = recv_msg(&mut attachment).await;
    assert_eq!(acc2.value()["params"]["stage"], "api_accepted");
    let res2 = recv_msg(&mut attachment).await;
    assert_eq!(res2.value()["id"], 2);
    assert_eq!(
        res2.value()["result"]["stopReason"],
        "end_turn",
        "transcript-only USER_INPUT + its own Stop in the same pass must complete prompt 2"
    );

    // Case 3: prior Turn D's Stop + post-Stop transcript-only USER_INPUT E (no Stop for E yet)
    // in the SAME pass. Stop(D) must NOT falsely complete E; E completes on later Stop(E).
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "turn D",
                "transcriptPath": transcript_path
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let _ = recv_msg(&mut attachment).await; // user_message_chunk for turn D

    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"transcript E"}]}}"#,
        ))
        .await
        .unwrap();
    let rec3 = recv_msg(&mut attachment).await;
    assert_eq!(rec3.value()["params"]["stage"], "terminal_received");

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "lastUserInput": "turn D",
                "terminationReason": "NO_TOOL_CALL",
                "transcriptPath": transcript_path
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "step_index": 3,
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "status": "DONE",
            "created_at": "2099-01-01T00:00:02Z",
            "content": "<USER_REQUEST>\ntranscript E\n</USER_REQUEST>"
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let acc3 = recv_msg(&mut attachment).await;
    assert_eq!(acc3.value()["params"]["stage"], "api_accepted");
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "prior Turn D Stop must NOT falsely complete post-Stop transcript-only prompt 3"
    );

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "lastUserInput": "transcript E",
                "terminationReason": "NO_TOOL_CALL",
                "transcriptPath": transcript_path
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let res3 = recv_msg(&mut attachment).await;
    assert_eq!(res3.value()["id"], 3);
    assert_eq!(res3.value()["result"]["stopReason"], "end_turn");

    // Case 4: identical prompt text ("continue") for already-open Turn D and a later
    // transcript-only prompt E (no Stop for E yet) in the SAME pass. Bare text equality with
    // Stop(D) must NOT pre-accept E before Stop(D) or let Stop(D) complete E early.
    append_line(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": conv_id,
                "invocationNum": 0,
                "lastUserInput": "continue",
                "transcriptPath": transcript_path
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let _ = recv_msg(&mut attachment).await; // user_message_chunk for Turn D ("continue")

    attachment
        .sender()
        .send(rpc(
            r#"{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"continue"}]}}"#,
        ))
        .await
        .unwrap();
    let rec4 = recv_msg(&mut attachment).await;
    assert_eq!(rec4.value()["params"]["stage"], "terminal_received");

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "lastUserInput": "continue",
                "terminationReason": "NO_TOOL_CALL",
                "transcriptPath": transcript_path
            }
        }),
    );
    append_line(
        &transcript_path,
        json!({
            "step_index": 4,
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "status": "DONE",
            "created_at": "2099-01-01T00:00:03Z",
            "content": "<USER_REQUEST>\ncontinue\n</USER_REQUEST>"
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone() as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let acc4 = recv_msg(&mut attachment).await;
    assert_eq!(acc4.value()["params"]["stage"], "api_accepted");
    assert_eq!(acc4.value()["params"]["requestId"], 4);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), attachment.recv())
            .await
            .is_err(),
        "identical-text Stop(D, \"continue\") must NOT falsely complete transcript-only prompt 4"
    );

    append_line(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_id,
                "fullyIdle": true,
                "lastUserInput": "continue",
                "terminationReason": "NO_TOOL_CALL",
                "transcriptPath": transcript_path
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink,
        None,
        Some(completion as Arc<dyn AntigravityHookObservationSink>),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let res4 = recv_msg(&mut attachment).await;
    assert_eq!(res4.value()["id"], 4);
    assert_eq!(res4.value()["result"]["stopReason"], "end_turn");

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn umi_fu1_unindexed_agy_transcript_responses_carry_incarnation_scoped_monotonic_item_ids() {
    use nexus_contracts::events::{AgentUpdateKind, WsEvent};
    use nexus_contracts::ids::SessionId;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;

    struct CapturingSink(std::sync::Mutex<Vec<(AgentUpdateKind, serde_json::Value)>>);

    #[async_trait]
    impl nexus_contracts::ports::EventSink for CapturingSink {
        async fn emit(&self, event: WsEvent) {
            if let WsEvent::AgentUpdate { kind, data, .. } = event {
                self.0.lock().unwrap().push((kind, data));
            }
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let root_dir = tempfile::tempdir().unwrap();
    let root = root_dir.path();
    let session = SessionId("s_agy_umi_fu1".into());
    let paths = AntigravityNativeBridgePaths::new(&root.join("state"), &session);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain_root = root.join("brain");
    let conv_id = "conv-umi-fu1";
    let transcript_dir = brain_root.join(conv_id);
    std::fs::create_dir_all(&transcript_dir).unwrap();
    let transcript_path = transcript_dir.join("transcript_full.jsonl");

    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: paths.bridge_dir.clone(),
        antigravity_session_id: Some(conv_id.into()),
        launch_cwd: root.to_path_buf(),
        transcript_path: Some(transcript_path.clone()),
        bridge_pid: None,
        add_dirs: Vec::new(),
        execution_mode: None,
    })
    .await
    .unwrap();

    let sink = Arc::new(CapturingSink(std::sync::Mutex::new(Vec::new())));

    // Pass 1: first unindexed background PLANNER_RESPONSE (step_index omitted).
    std::fs::write(
        &transcript_path,
        format!(
            "{}\n",
            json!({
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "thinking": "thought one",
                "content": "reply one"
            })
        ),
    )
    .unwrap();
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    // Pass 2: second unindexed PLANNER_RESPONSE + an indexed PLANNER_RESPONSE (step_index: 9).
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript_path)
            .unwrap();
        writeln!(
            file,
            "{}",
            json!({
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "content": "reply two"
            })
        )
        .unwrap();
        writeln!(
            file,
            "{}",
            json!({
                "step_index": 9,
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "content": "indexed reply"
            })
        )
        .unwrap();
    }
    forward_once_with_observations_in_brain_root(
        store,
        session,
        paths,
        sink.clone(),
        None,
        None,
        Some(&brain_root),
    )
    .await
    .unwrap();

    let captured = sink.0.lock().unwrap();
    let thought_ids: Vec<&str> = captured
        .iter()
        .filter(|(k, _)| *k == AgentUpdateKind::Thinking)
        .filter_map(|(_, d)| d.get("itemId").and_then(serde_json::Value::as_str))
        .collect();
    let text_ids: Vec<&str> = captured
        .iter()
        .filter(|(k, _)| *k == AgentUpdateKind::Text)
        .filter_map(|(_, d)| d.get("itemId").and_then(serde_json::Value::as_str))
        .collect();
    assert_eq!(thought_ids.len(), 1);
    assert_eq!(text_ids.len(), 3);

    let parse_incarnation_step = |item_id: &str, prefix: &str| -> (String, u64) {
        let step = item_id
            .strip_prefix(prefix)
            .expect("expected prefix")
            .strip_prefix('r')
            .expect("expected unindexed r-prefix");
        let (inc, seq) = step.rsplit_once('-').expect("expected incarnation-seq");
        assert!(
            inc.starts_with("b_") && inc.len() == 34,
            "expected uuid-backed incarnation id, got {inc}"
        );
        (inc.to_string(), seq.parse::<u64>().expect("numeric seq"))
    };

    let (t_inc, t_seq) = parse_incarnation_step(thought_ids[0], "agy_thought:bg:");
    let (m1_inc, m1_seq) = parse_incarnation_step(text_ids[0], "agy_msg:bg:");
    let (m2_inc, m2_seq) = parse_incarnation_step(text_ids[1], "agy_msg:bg:");
    assert_eq!(t_inc, m1_inc);
    assert_eq!(t_seq, m1_seq);
    assert_eq!(m1_inc, m2_inc);
    assert!(m2_seq > m1_seq, "subsequent unindexed passes must advance seq");
    assert_eq!(text_ids[2], "agy_msg:bg:s9");
}

#[tokio::test]
async fn agy_dropped_registration_with_observed_hook_after_transcript_acceptance_still_absorbs_hook(
) {
    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some("conv-drop-race".into()),
        None,
    ));
    let accepted_flag = Arc::new(AtomicBool::new(false));
    let reg = completion.register_accepted_input(
        "same prompt observed before drop",
        Arc::new(FlagObserver(accepted_flag.clone())),
    );
    let pre = parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "conv-drop-race",
                "invocationNum": 0,
                "lastUserInput": "same prompt observed before drop"
            }
        }),
        100,
    );
    completion.observe_hooks(std::slice::from_ref(&pre), Some(100), true);
    completion.credit_transcript_user_inputs(&["same prompt observed before drop".into()]);
    completion.accept_drained_inputs().await;
    assert!(reg.was_accepted());
    drop(reg);
    assert!(
        completion.accept_native_user_input(&pre).await,
        "dropped registration after transcript acceptance must still absorb its observed PreInvocation hook"
    );
    assert!(!completion.accept_native_user_input(&pre).await);
}

#[tokio::test]
async fn root_session_start_rotates_conversation_transcript_and_completion() {
    use std::io::Write;
    use std::sync::Mutex;

    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::{SessionId, TurnState};
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::native::model_reporting::capture_response_source_in_brain_root;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;

    struct CollectSink(Mutex<Vec<WsEvent>>);
    #[async_trait]
    impl EventSink for CollectSink {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let bridge_dir = dir.path().join("bridge");
    let brain_root = dir.path().join("brain");
    let first_conv = "f2933c96-47c0-4802-bd91-b6fcc694501a";
    let second_conv = "21ecff08-67f0-489f-b7c6-997803244aec";
    let tpath1 = brain_root
        .join(first_conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    let tpath2 = brain_root
        .join(second_conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(&bridge_dir).unwrap();
    std::fs::create_dir_all(tpath1.parent().unwrap()).unwrap();
    std::fs::create_dir_all(tpath2.parent().unwrap()).unwrap();

    // Conversation 1 initially has only USER_INPUT; the reply lands before the next poll.
    std::fs::write(
        &tpath1,
        format!(
            "{}\n",
            json!({
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "content": "<USER_REQUEST>\nrename yourself to Kernel\n</USER_REQUEST>"
            })
        ),
    )
    .unwrap();

    let paths = AntigravityNativeBridgePaths::from_bridge_dir(bridge_dir);
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_t1269_rotate".into());
    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let sink = Arc::new(CollectSink(Mutex::new(Vec::new())));
    let completion = Arc::new(AntigravityTurnCompletion::new(
        None,
        Some(paths.hook_log_path.clone()),
    ));

    let append = |path: &std::path::Path, value: serde_json::Value| {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{value}").unwrap();
    };

    // Pass 1: conv1 starts and receives input.
    append(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "at": 1796964998752_u64,
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": first_conv,
                "rootConversationId": first_conv,
                "modelName": "gemini-4-neon-medium",
                "transcriptPath": tpath1
            }
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "at": 1796964998757_u64,
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": first_conv,
                "rootConversationId": first_conv,
                "invocationNum": 0,
                "lastUserInput": "rename yourself to Kernel",
                "transcriptPath": tpath1
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let stored1 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored1.antigravity_session_id.as_deref(), Some(first_conv));

    // The old conversation finishes, and the new root starts, between two polls.
    // The old reply is already durable and must not disappear from the forwarder.
    let old_tail = "final reply from the previous root";
    let limit = nexus_harness_antigravity::native::forwarder::MAX_FORWARDER_PASS_RECORDS;
    for i in 1..=(limit * 3) {
        append(
            &tpath1,
            json!({
                "step_index": i,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "model": "gemini-4-neon-medium",
                "content": format!("previous-root chunk {i}")
            }),
        );
    }
    append(
        &tpath1,
        json!({
            "step_index": limit * 3 + 1,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "status": "DONE",
            "model": "gemini-4-neon-medium",
            "content": old_tail
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": 1796964999388_u64,
            "payload": {
                "hookEventName": "Stop",
                "conversationId": first_conv,
                "rootConversationId": first_conv,
                "fullyIdle": true,
                "transcriptPath": tpath1
            }
        }),
    );
    // Pass 2: account switch / new root conversation conv2 starts and produces a real reply.
    std::fs::write(
        &tpath2,
        format!(
            "{}\n{}\n",
            json!({
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "content": "<USER_REQUEST>\nhello kernel\n</USER_REQUEST>"
            }),
            json!({
                "step_index": 1,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "model": "gemini-4-neon-medium",
                "input_tokens": 500,
                "output_tokens": 40,
                "content": "Hello from Kernel's new account"
            })
        ),
    )
    .unwrap();
    append(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "at": 1796965040829_u64,
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": second_conv,
                "rootConversationId": second_conv,
                "modelName": "gemini-4-neon-medium",
                "transcriptPath": tpath2
            }
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "at": 1796965040835_u64,
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": second_conv,
                "rootConversationId": second_conv,
                "invocationNum": 0,
                "lastUserInput": "hello kernel",
                "transcriptPath": tpath2
            }
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": 1796965045000_u64,
            "payload": {
                "hookEventName": "Stop",
                "conversationId": second_conv,
                "rootConversationId": second_conv,
                "fullyIdle": true,
                "transcriptPath": tpath2
            }
        }),
    );

    let stats = forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();

    // Each file is read with a per-poll budget. A rotation must not turn the
    // old root backlog into one unbounded read/accumulate/emit pass.
    let old_page_events = sink.0.lock().unwrap().iter().filter(|event| {
        matches!(event, WsEvent::AgentUpdate { data, .. }
            if data["text"].as_str().is_some_and(|text| text.starts_with("previous-root chunk ")))
    }).count();
    assert!(
        old_page_events <= limit,
        "rotation emitted {old_page_events} old-root records in one poll; budget is {limit}"
    );

    let draining = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert!(stored1.active_turn_id.is_some(), "fixture must start an old turn");
    assert_eq!(
        draining.active_turn_id, stored1.active_turn_id,
        "old Stop must not close the turn while its durable reply still has unread pages"
    );

    // A bounded drain may defer rotation. Give subsequent polls a chance to
    // recover the final record before testing that it was permanently skipped.
    for _ in 0..3 {
        forward_once_with_observations_in_brain_root(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            None,
            Some(completion.clone()),
            Some(&brain_root),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        completion.observe_turn().state,
        TurnState::VerifiedIdle,
        "T-1269: rotated root conversation Stop must settle VerifiedIdle, not stay stuck Unknown"
    );
    let stored = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.antigravity_session_id.as_deref(),
        Some(second_conv),
        "T-1269: forwarder must persist rotated root conversationId"
    );
    assert!(
        stats.text_events > 0,
        "T-1269: assistant text from rotated root conversation's transcript must be forwarded"
    );
    let events = sink.0.lock().unwrap();
    let saw_text = |text| events.iter().any(|event| {
        matches!(event, WsEvent::AgentUpdate { data, .. } if data["text"].as_str() == Some(text))
    });
    assert!(saw_text("Hello from Kernel's new account"), "new root text must be emitted");
    assert!(saw_text("previous-root chunk 1"), "the bounded drain forwarded its first page");
    assert!(saw_text(old_tail), "rotation dropped the old tail after one bounded page");
    let captured =
        capture_response_source_in_brain_root(&paths.hook_log_path, 0, None, None, Some(&brain_root))
            .unwrap()
            .expect("model response source must resolve after root rotation");
    assert_eq!(
        captured.root(),
        second_conv,
        "T-1269: cold hook scan for model reporting must resolve the rotated root conversation"
    );
}

#[tokio::test]
async fn subagent_or_missing_root_session_start_cannot_hijack_pinned_conversation() {
    use std::io::Write;
    use std::sync::Mutex;

    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::SessionId;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;

    struct CollectSink(Mutex<Vec<WsEvent>>);
    #[async_trait]
    impl EventSink for CollectSink {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let bridge_dir = dir.path().join("bridge");
    let brain_root = dir.path().join("brain");
    let first_conv = "aaaaaaaa-1111-2222-3333-444444444444";
    let child = "bbbbbbbb-1111-2222-3333-444444444444";
    let legacy = "cccccccc-1111-2222-3333-444444444444";
    let tpath1 = brain_root
        .join(first_conv)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    let tpath_child = brain_root
        .join(child)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    let tpath_legacy = brain_root
        .join(legacy)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(&bridge_dir).unwrap();
    for p in [&tpath1, &tpath_child, &tpath_legacy] {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, "").unwrap();
    }

    let paths = AntigravityNativeBridgePaths::from_bridge_dir(bridge_dir);
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_t1269_no_hijack".into());
    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let sink = Arc::new(CollectSink(Mutex::new(Vec::new())));
    let completion = Arc::new(AntigravityTurnCompletion::new(
        None,
        Some(paths.hook_log_path.clone()),
    ));
    let append = |path: &std::path::Path, value: serde_json::Value| {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{value}").unwrap();
    };

    append(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "at": 1796964998000_u64,
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": first_conv,
                "rootConversationId": first_conv,
                "transcriptPath": tpath1
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let stored1 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored1.antigravity_session_id.as_deref(), Some(first_conv));

    // Subagent SessionStart (rootConversationId == parent conv1 != child) and legacy SessionStart
    // (missing rootConversationId) must NEVER hijack the pinned root conversation.
    append(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "at": 1796964999000_u64,
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": child,
                "rootConversationId": first_conv,
                "transcriptPath": tpath_child
            }
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "at": 1796965000000_u64,
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": legacy,
                "transcriptPath": tpath_legacy
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();

    let stored = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.antigravity_session_id.as_deref(),
        Some(first_conv),
        "subagent or missing-root SessionStart must not hijack stored root conversationId"
    );
}

#[tokio::test]
async fn verified_root_pre_invocation_rotates_past_missed_session_start_and_settles_receipt() {
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::SessionId;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::storage::{AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo};
    use nexus_store::Store;
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    struct CollectSink(Mutex<Vec<WsEvent>>);
    #[async_trait]
    impl EventSink for CollectSink {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let brain_root = dir.path().join("brain");
    let bridge_dir = dir.path().join("bridge");
    std::fs::create_dir_all(&bridge_dir).unwrap();
    let first_conv = "f2933c96-47c0-4802-bd91-b6fcc694501a";
    let second_conv = "21ecff08-67f0-489f-b7c6-997803244aec";
    let child = "cccccccc-4444-4444-8444-cccccccccccc";
    let tdir1 = brain_root.join(first_conv).join(".system_generated/logs");
    let tdir2 = brain_root.join(second_conv).join(".system_generated/logs");
    std::fs::create_dir_all(&tdir1).unwrap();
    std::fs::create_dir_all(&tdir2).unwrap();
    let tpath1 = tdir1.join("transcript_full.jsonl");
    let tpath2 = tdir2.join("transcript_full.jsonl");
    std::fs::write(&tpath1, "").unwrap();
    std::fs::write(&tpath2, "").unwrap();

    let paths = AntigravityNativeBridgePaths::from_bridge_dir(bridge_dir);
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_agy_missed_ss".into());
    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let sink = Arc::new(CollectSink(Mutex::new(Vec::new())));
    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some(first_conv.to_string()),
        Some(paths.hook_log_path.clone()),
    ));
    let append = |path: &std::path::Path, value: serde_json::Value| {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{value}").unwrap();
    };

    // Simulate a pre-T-1269 daemon that pinned conv1 and already advanced hook_cursor past conv2's
    // SessionStart before upgrading.
    append(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "at": 1796964998000_u64,
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": first_conv,
                "rootConversationId": first_conv,
                "transcriptPath": tpath1
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let stored1 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored1.antigravity_session_id.as_deref(), Some(first_conv));

    // Register a pending operator prompt receipt ("you there?") before the new root's PreInvocation.
    let accepted_flag = Arc::new(AtomicBool::new(false));
    let receipt = completion.register_accepted_input(
        "you there?",
        Arc::new(FlagObserver(accepted_flag.clone())),
    );

    // Now conv2 (whose SessionStart was already passed) emits verified root PreInvocation + Stop
    // and writes its reply to conv2's transcript.
    append(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "at": 1796994594788_u64,
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": second_conv,
                "rootConversationId": second_conv,
                "invocationNum": 0,
                "lastUserInput": "you there?",
                "modelName": "gemini-4-neon-medium",
                "transcriptPath": tpath2
            }
        }),
    );
    let fresh_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 1_000_000);
    append(
        &tpath2,
        json!({
            "step_index": 1,
            "type": "USER_INPUT",
            "created_at": fresh_ts,
            "content": "<USER_REQUEST>\nyou there?\n</USER_REQUEST>"
        }),
    );
    append(
        &tpath2,
        json!({
            "step_index": 2,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "status": "DONE",
            "created_at": fresh_ts,
            "model": "gemini-4-neon-medium",
            "content": "Yes, I am here on conv2."
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": 1796994604379_u64,
            "payload": {
                "hookEventName": "Stop",
                "conversationId": second_conv,
                "rootConversationId": second_conv,
                "fullyIdle": true,
                "lastUserInput": "you there?",
                "transcriptPath": tpath2
            }
        }),
    );

    // Subagent PreInvocation (conversationId != rootConversationId) must NOT hijack conv2.
    append(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "at": 1796994605000_u64,
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": child,
                "rootConversationId": second_conv,
                "invocationNum": 0,
                "lastUserInput": "subagent work",
                "transcriptPath": tpath2
            }
        }),
    );

    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;

    let stored2 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored2.antigravity_session_id.as_deref(),
        Some(second_conv),
        "verified root PreInvocation/Stop must rotate stored root conversationId past a missed SessionStart"
    );
    assert!(
        receipt.was_accepted() || accepted_flag.load(Ordering::SeqCst),
        "pending operator receipt must be settled by the rotated root's PreInvocation"
    );
    let emitted = sink.0.lock().unwrap();
    assert!(
        emitted.iter().any(|event| {
            matches!(event, WsEvent::AgentUpdate { data, .. }
                if data["text"].as_str().is_some_and(|text| text.contains("Yes, I am here on conv2.")))
        }),
        "assistant reply from conv2 must be forwarded to the Lens stream; got: {:?}",
        *emitted
    );
}

#[tokio::test]
async fn retired_root_late_stop_in_same_batch_and_next_poll_never_rotates_back() {
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::SessionId;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::storage::{AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo};
    use nexus_store::Store;
    use std::io::Write;
    use std::sync::Mutex;

    struct CollectSink(Mutex<Vec<WsEvent>>);
    #[async_trait]
    impl EventSink for CollectSink {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let brain_root = dir.path().join("brain");
    let conv_a = "aaaaaaaa-1111-4111-8111-111111111111";
    let conv_b = "bbbbbbbb-2222-4222-8222-222222222222";
    let tpath_a = brain_root
        .join(conv_a)
        .join(".system_generated/logs/transcript_full.jsonl");
    let tpath_b = brain_root
        .join(conv_b)
        .join(".system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(tpath_a.parent().unwrap()).unwrap();
    std::fs::create_dir_all(tpath_b.parent().unwrap()).unwrap();
    std::fs::write(&tpath_a, "").unwrap();
    std::fs::write(&tpath_b, "").unwrap();

    let paths = AntigravityNativeBridgePaths::from_bridge_dir(dir.path().join("bridge"));
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_agy_retired_root_fence".into());
    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let sink = Arc::new(CollectSink(Mutex::new(Vec::new())));
    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some(conv_a.to_string()),
        Some(paths.hook_log_path.clone()),
    ));
    let append = |path: &std::path::Path, value: serde_json::Value| {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(f, "{value}").unwrap();
    };

    // Poll 0: bind root A with an open turn.
    let ts0 = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    append(
        &paths.hook_log_path,
        json!({
            "event": "SessionStart",
            "at": 1796995000000_u64,
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": conv_a,
                "rootConversationId": conv_a,
                "transcriptPath": tpath_a
            }
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "at": 1796995001000_u64,
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": conv_a,
                "rootConversationId": conv_a,
                "invocationNum": 0,
                "lastUserInput": "work on A",
                "transcriptPath": tpath_a
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let stored_a = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_a.antigravity_session_id.as_deref(), Some(conv_a));

    // Register a pending operator prompt receipt for root B.
    let accepted_b = Arc::new(AtomicBool::new(false));
    let receipt_b = completion.register_accepted_input(
        "hello on B",
        Arc::new(FlagObserver(accepted_b.clone())),
    );
    let ts_b = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 1_000_000);

    // Poll 1 (same-batch late Stop from old root A AFTER new root B's recovery PreInvocation):
    // Root A writes its final reply tail, root B starts via PreInvocation, then a late Stop from
    // old root A arrives in the same batch.
    append(
        &tpath_a,
        json!({
            "step_index": 2,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "status": "DONE",
            "created_at": ts0,
            "model": "gemini-4-neon-medium",
            "content": "final tail from A before rotation"
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "PreInvocation",
            "at": 1796995002000_u64,
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": conv_b,
                "rootConversationId": conv_b,
                "invocationNum": 0,
                "lastUserInput": "hello on B",
                "transcriptPath": tpath_b
            }
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": 1796995002500_u64,
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_a,
                "rootConversationId": conv_a,
                "fullyIdle": true,
                "lastUserInput": "work on A",
                "transcriptPath": tpath_a
            }
        }),
    );
    append(
        &tpath_b,
        json!({
            "step_index": 1,
            "type": "USER_INPUT",
            "created_at": ts_b,
            "content": "<USER_REQUEST>\nhello on B\n</USER_REQUEST>"
        }),
    );

    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    completion.accept_drained_inputs().await;

    let stored_b1 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored_b1.antigravity_session_id.as_deref(),
        Some(conv_b),
        "late Stop from old root A in the same batch must not rotate B back to A"
    );
    assert!(
        stored_b1.active_turn_id.is_some(),
        "root B's active turn must remain open after same-batch late Stop from A"
    );
    assert_eq!(
        completion.observe_turn().state,
        TurnState::NativeOpen,
        "late Stop from old root A in the same batch must not clear or poison B's open turn state"
    );
    assert!(
        receipt_b.was_accepted() || accepted_b.load(Ordering::SeqCst),
        "root B's operator receipt must settle even when A's late Stop is in the same batch"
    );
    assert!(
        sink.0.lock().unwrap().iter().any(|event| {
            matches!(event, WsEvent::AgentUpdate { data, .. }
                if data["text"].as_str().is_some_and(|text| text.contains("final tail from A before rotation")))
        }),
        "old root A's unread transcript tail must still be drained on rotation"
    );

    // Poll 2 (next-poll late Stop from retired root A while B is still open):
    append(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": 1796995003000_u64,
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_a,
                "rootConversationId": conv_a,
                "fullyIdle": true,
                "lastUserInput": "work on A",
                "transcriptPath": tpath_a
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();

    let stored_b2 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored_b2.antigravity_session_id.as_deref(),
        Some(conv_b),
        "late Stop from retired root A on the next poll must not rotate B back to A"
    );
    assert_eq!(
        stored_b2.active_turn_id, stored_b1.active_turn_id,
        "late Stop from retired root A on the next poll must not close B's active turn"
    );
    assert_eq!(
        completion.observe_turn().state,
        TurnState::NativeOpen,
        "late Stop from retired root A on the next poll must not clear or poison B's open turn state"
    );

    // Poll 3: root B's own reply + Stop completes B's turn cleanly.
    append(
        &tpath_b,
        json!({
            "step_index": 2,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "status": "DONE",
            "created_at": ts_b,
            "model": "gemini-4-neon-medium",
            "content": "reply from B after retired A stops"
        }),
    );
    append(
        &paths.hook_log_path,
        json!({
            "event": "Stop",
            "at": 1796995004000_u64,
            "payload": {
                "hookEventName": "Stop",
                "conversationId": conv_b,
                "rootConversationId": conv_b,
                "fullyIdle": true,
                "lastUserInput": "hello on B",
                "transcriptPath": tpath_b
            }
        }),
    );
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();

    assert_eq!(
        completion.observe_turn().state,
        TurnState::VerifiedIdle,
        "root B's own Stop must settle B to VerifiedIdle"
    );
    assert!(
        sink.0.lock().unwrap().iter().any(|event| {
            matches!(event, WsEvent::AgentUpdate { data, .. }
                if data["text"].as_str().is_some_and(|text| text.contains("reply from B after retired A stops")))
        }),
        "root B's assistant reply must be forwarded cleanly"
    );
}

#[tokio::test]
async fn headed_acp_cold_root_settles_from_native_first_turn() {
    cold_root_prompt_settles(false).await;
}

#[tokio::test]
async fn headed_acp_receipt_after_stop_preserves_reply_and_settles_once() {
    cold_root_prompt_settles(true).await;
}

async fn cold_root_prompt_settles(receipt_after_stop: bool) {
    use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
    use nexus::daemon::headed_acp::{self, HeadedTurnPort, HeadedUpdateSource};
    use nexus_contracts::acp::AcpMessage;
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::{AcpSessionTarget, AgentId, OperatorPromptAdmission, SessionId};
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_store::Store;
    use std::sync::atomic::AtomicI64;
    use std::sync::Mutex;

    struct Sink(GatewayStreamPublisher, AtomicI64);
    #[async_trait]
    impl EventSink for Sink {
        async fn emit(&self, event: WsEvent) {
            if let WsEvent::AgentUpdate {
                session_id,
                kind,
                data,
                ..
            } = event
            {
                self.0.publish_agent_update(
                    &session_id,
                    self.1.fetch_add(1, Ordering::SeqCst),
                    kind,
                    data,
                );
            }
        }
    }

    type Registration =
        nexus::daemon::antigravity_native_forwarder::AntigravityAcceptedInputRegistration;
    struct Input(
        Arc<AntigravityTurnCompletion>,
        Mutex<Option<(Registration, i128)>>,
    );
    #[async_trait]
    impl HeadedTurnPort for Input {
        fn is_current(&self) -> bool {
            self.0.is_current()
        }
        async fn admit_prompt(
            &self,
            text: &str,
            observer: Arc<dyn TurnAcceptanceObserver>,
        ) -> Result<OperatorPromptAdmission, String> {
            let before = nexus_common::time::now_ns();
            let registration = self.0.register_accepted_input(text, observer);
            *self.1.lock().unwrap() = Some((registration, before));
            Ok(OperatorPromptAdmission::NativeQueued)
        }
        async fn interrupt(&self) -> Result<(), String> {
            Ok(())
        }
        async fn send_queued_now(&self) -> Result<bool, String> {
            Ok(false)
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let paths = AntigravityNativeBridgePaths::from_bridge_dir(tmp.path().join("bridge"));
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let brain = tmp.path().join("brain");
    let root = "1561754c-d888-4af1-b86b-e52bf6925230";
    let transcript = brain
        .join(root)
        .join(".system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
    let completion = Arc::new(AntigravityTurnCompletion::new(
        None,
        Some(paths.hook_log_path.clone()),
    ));
    let input = Arc::new(Input(completion.clone(), Mutex::new(None)));
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_t1216".into());
    nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(
            nexus_harness_antigravity::storage::AntigravityRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                antigravity_session_id: None,
                launch_cwd: tmp.path().to_owned(),
                transcript_path: None,
                bridge_pid: None,
                add_dirs: Vec::new(),
                execution_mode: None,
            },
        )
        .await
        .unwrap();
    let publisher = GatewayStreamPublisher::new(64);
    let sink = Arc::new(Sink(publisher.clone(), AtomicI64::new(1)));
    let mut channel = headed_acp::attach(
        input.clone(),
        &AcpSessionTarget {
            agent_id: AgentId("a_t1216".into()),
            runtime_id: session.clone(),
            session_id: session.clone(),
            conversation_id: None,
        },
        HeadedUpdateSource::from_publisher(&publisher, &session.0),
    )
    .unwrap();
    const PROMPT: &str = "Reply with just: ok (T1199_SEND)";
    channel
        .sender()
        .send(
            AcpMessage::parse(
                1,
                &json!({
                    "jsonrpc":"2.0","id":1,"method":"session/prompt",
                    "params":{"sessionId":"primary","prompt":[{"type":"text","text":PROMPT}]}
                })
                .to_string(),
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let admitted = tokio::time::timeout(Duration::from_secs(1), channel.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .message()
        .value()
        .clone();
    assert_eq!(admitted["params"]["stage"], "terminal_received");
    let registered_ns = input.1.lock().unwrap().as_ref().unwrap().1;
    let at = (registered_ns / 1_000_000 + 1) as u64;
    let second = registered_ns.div_euclid(1_000_000_000) * 1_000_000_000;
    let timestamp = nexus_common::time::format_rfc3339_ns(second).replace(".000000000Z", "Z");
    assert!(
        !nexus_common::input_receipt::parse_rfc3339_timestamp(&timestamp)
            .unwrap()
            .has_subsecond
    );
    let hook = |event: &str, at: u64| {
        json!({
            "event":event, "at":at, "payload":{
                "hookEventName":event,"conversationId":root,"rootConversationId":root,
                "transcriptPath":transcript,"invocationNum":0,"lastUserInput":PROMPT,
                "fullyIdle":true,"terminationReason":"NO_TOOL_CALL",
            }
        })
    };
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n{}\n{}\n",
            hook("SessionStart", at),
            hook("PreInvocation", at + 1),
            hook("Stop", at + 2)
        ),
    )
    .unwrap();
    let forward = || {
        forward_once_with_observations_in_brain_root(
            store.clone(),
            session.clone(),
            paths.clone(),
            sink.clone(),
            None,
            Some(completion.clone()),
            Some(&brain),
        )
    };
    if receipt_after_stop {
        std::fs::write(&transcript, "").unwrap();
        let stats = forward().await.unwrap();
        assert_eq!(stats.turn_end_events, 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), channel.recv())
                .await
                .is_err(),
            "a Stop before native input evidence must not settle an ACP prompt"
        );
    }
    std::fs::write(&transcript, format!("{}\n{}\n", json!({
        "step_index":0,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE",
        "created_at":timestamp,"content":format!("<USER_REQUEST>\n{PROMPT}\n</USER_REQUEST>")
    }), json!({
        "step_index":1,"type":"PLANNER_RESPONSE","status":"DONE","created_at":timestamp,
        "content":"<RESPONSE>\nok (T1199_SEND)\n</RESPONSE>"
    }))).unwrap();
    let stats = forward().await.unwrap();
    assert_eq!(
        stats.turn_end_events,
        usize::from(!receipt_after_stop),
        "the fixture's real Stop must be projected once"
    );
    let result = tokio::time::timeout(Duration::from_millis(225), async {
        let mut stages = Vec::new();
        let mut reply = String::new();
        loop {
            let frame = channel.recv().await.unwrap().unwrap();
            let v = frame.message().value();
            if v["id"] == 1 {
                break (stages, reply, v.clone());
            }
            if let Some(stage) = v["params"]["stage"].as_str() {
                stages.push(stage.to_owned());
            }
            let update = &v["params"]["update"];
            if update["sessionUpdate"] == "agent_message_chunk" {
                reply.push_str(update["content"]["text"].as_str().unwrap());
            }
        }
    })
    .await
    .expect("the ACP prompt must settle from its own cold-root native transcript and Stop");
    assert_eq!(result.0, ["api_accepted"]);
    assert!(
        result.1.contains("ok (T1199_SEND)"),
        "reply must arrive before completion"
    );
    assert_eq!(result.2["result"]["stopReason"], "end_turn");
    assert_eq!(
        result.2["result"]["_meta"]["nexus"]["evidence"],
        "native-turn-end-record"
    );

    use std::io::Write;
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap(),
        "{}",
        hook("Stop", at + 2)
    )
    .unwrap();
    forward().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(25), channel.recv())
            .await
            .is_err(),
        "a repeated Stop must not publish a second prompt result"
    );
}

#[tokio::test]
async fn mid_turn_and_non_idle_auxiliary_session_start_cannot_hijack_root() {
    use nexus_contracts::events::WsEvent;
    use nexus_contracts::ports::EventSink;
    use nexus_contracts::SessionId;
    use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
    use nexus_harness_antigravity::native::forwarder::forward_once_with_observations_in_brain_root;
    use nexus_harness_antigravity::storage::{
        AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo,
    };
    use nexus_store::Store;
    use std::io::Write;
    use std::sync::Mutex;

    struct CollectSink(Mutex<Vec<WsEvent>>);
    #[async_trait]
    impl EventSink for CollectSink {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let brain_root = dir.path().join("brain");
    let root_conv = "bf915df3-9d31-4f26-b092-f85e43b24be0";
    let aux_mid_turn = "12d9849a-e27b-4df5-a5d8-523a0ec12a2f";
    let aux_bg_active = "cc62d0cd-425a-4bd7-a2ab-92319144e4db";
    let mk_transcript = |cid: &str, model: &str| {
        let log_dir = brain_root.join(cid).join(".system_generated").join("logs");
        std::fs::create_dir_all(&log_dir).unwrap();
        let path = log_dir.join("transcript_full.jsonl");
        std::fs::write(
            &path,
            format!(
                "{}\n",
                json!({
                    "step_index": 1,
                    "type": "PLANNER_RESPONSE",
                    "source": "MODEL",
                    "model": model,
                    "created_at": "2026-12-17T08:38:49Z",
                    "input_tokens": 5000,
                    "output_tokens": 50
                })
            ),
        )
        .unwrap();
        path.to_string_lossy().into_owned()
    };
    let root_tpath = mk_transcript(root_conv, "gemini-4-neon-medium");
    let aux1_tpath = mk_transcript(aux_mid_turn, "gemini-4-hydrogen-low");
    let aux2_tpath = mk_transcript(aux_bg_active, "gemini-4-hydrogen-low");

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_t1763_no_aux_hijack".into());
    let paths = AntigravityNativeBridgePaths::from_bridge_dir(dir.path().join("bridge"));
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    AntigravityRuntimeStateRepo::new(&store)
        .upsert_launch(AntigravityRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            antigravity_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: None,
            bridge_pid: None,
            add_dirs: Vec::new(),
            execution_mode: None,
        })
        .await
        .unwrap();

    let sink = Arc::new(CollectSink(Mutex::new(Vec::new())));
    let completion = Arc::new(AntigravityTurnCompletion::new(
        None,
        Some(paths.hook_log_path.clone()),
    ));
    let append = |value: serde_json::Value| {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(f, "{value}").unwrap();
    };

    // 1. Real Neon root starts and opens a foreground turn.
    append(json!({
        "event": "SessionStart", "at": 1797496700000_u64,
        "payload": {
            "hookEventName": "SessionStart",
            "conversationId": root_conv,
            "rootConversationId": root_conv,
            "modelName": "gemini-4-neon-medium",
            "transcriptPath": root_tpath
        }
    }));
    append(json!({
        "event": "PreInvocation", "at": 1797496701000_u64,
        "payload": {
            "hookEventName": "PreInvocation",
            "conversationId": root_conv,
            "rootConversationId": root_conv,
            "invocationNum": 0,
            "modelName": "gemini-4-neon-medium",
            "transcriptPath": root_tpath
        }
    }));
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert!(!completion.can_rotate_root());
    let stored0 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored0.antigravity_session_id.as_deref(), Some(root_conv));

    // 2. While the Neon turn is open, an auxiliary Hydrogen invocation emits SessionStart..Stop
    // with rootConversationId == conversationId. It must NOT hijack or retire root_conv.
    for ev in ["SessionStart", "PreInvocation", "PostInvocation", "Stop"] {
        append(json!({
            "event": ev, "at": 1797496705000_u64,
            "payload": {
                "hookEventName": ev,
                "conversationId": aux_mid_turn,
                "rootConversationId": aux_mid_turn,
                "modelName": "gemini-4-hydrogen-low",
                "transcriptPath": aux1_tpath,
                "fullyIdle": ev == "Stop"
            }
        }));
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    let stored = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.antigravity_session_id.as_deref(),
        Some(root_conv),
        "mid-turn auxiliary Hydrogen SessionStart must not hijack Neon root"
    );
    assert!(
        !stored.retired_roots.iter().any(|r| r == root_conv),
        "real Nimbus root must not be retired by mid-turn auxiliary call"
    );

    // 3. Foreground turn stops with fullyIdle=false (background command still running), and
    // another auxiliary Hydrogen invocation fires before PostToolUse returns to root_conv.
    append(json!({
        "event": "Stop", "at": 1797496710000_u64,
        "payload": {
            "hookEventName": "Stop",
            "conversationId": root_conv,
            "rootConversationId": root_conv,
            "modelName": "gemini-4-neon-medium",
            "fullyIdle": false,
            "transcriptPath": root_tpath
        }
    }));
    for ev in ["SessionStart", "PreInvocation", "PostInvocation", "Stop"] {
        append(json!({
            "event": ev, "at": 1797496711000_u64,
            "payload": {
                "hookEventName": ev,
                "conversationId": aux_bg_active,
                "rootConversationId": aux_bg_active,
                "modelName": "gemini-4-hydrogen-low",
                "transcriptPath": aux2_tpath,
                "fullyIdle": ev == "Stop"
            }
        }));
    }
    forward_once_with_observations_in_brain_root(
        store.clone(),
        session.clone(),
        paths.clone(),
        sink.clone(),
        None,
        Some(completion.clone()),
        Some(&brain_root),
    )
    .await
    .unwrap();
    assert!(!completion.can_rotate_root());
    let stored2 = AntigravityRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored2.antigravity_session_id.as_deref(),
        Some(root_conv),
        "fullyIdle=false auxiliary Hydrogen SessionStart must not hijack Neon root"
    );
    assert!(!stored2.retired_roots.iter().any(|r| r == root_conv));
}
