//! Tests for bounded tail-scanning of >16 MiB Antigravity `hooks.jsonl` logs and headed
//! Antigravity `PLANNER_RESPONSE` context-occupancy reporting.

use std::io::Write;
use std::path::PathBuf;

use nexus_contracts::telemetry::{
    NativeTelemetryUpdate, NativeTelemetryValue, TelemetryProvenance,
};
use nexus_contracts::ModelEvidenceCapability;
use nexus_harness_antigravity::native::model_reporting::{
    capture_response_source_in_brain_root, parse_response_model, profile, AntigravityResponseUsage,
};
use serde_json::json;

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-agy-large-hooks-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn capture_response_source_tail_scans_over_16mib_hook_log_and_preserves_stored_fallback() {
    let root = temp_dir("over-16mib-hooks");
    let brain_root = root.join("brain");
    let conv_id = "11111111-2222-3333-4444-555555555555";
    let transcript_path = brain_root
        .join(conv_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(transcript_path.parent().unwrap()).unwrap();
    std::fs::write(&transcript_path, "").unwrap();

    // 1. >16 MiB hooks.jsonl whose tail window lands mid-line and has a valid PreInvocation near EOF.
    let hook_path_tail = root.join("hooks_tail.jsonl");
    {
        let mut f = std::fs::File::create(&hook_path_tail).unwrap();
        let pad_line = format!(
            "{}\n",
            json!({
                "event": "PostToolUse",
                "payload": {
                    "hookEventName": "PostToolUse",
                    "conversationId": conv_id,
                    "lastUserInput": "x".repeat(4001)
                }
            })
        );
        let mut written = 0usize;
        let target = 16 * 1024 * 1024 + 128 * 1024;
        while written < target {
            f.write_all(pad_line.as_bytes()).unwrap();
            written += pad_line.len();
        }
        writeln!(
            f,
            "{}",
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": conv_id,
                    "invocationNum": 0,
                    "lastUserInput": "recent after 16mib",
                    "transcriptPath": transcript_path
                }
            })
        )
        .unwrap();
    }
    assert!(std::fs::metadata(&hook_path_tail).unwrap().len() > 16 * 1024 * 1024);

    let captured_reboot = capture_response_source_in_brain_root(
        &hook_path_tail,
        0,
        Some(conv_id),
        None,
        Some(&brain_root),
    )
    .unwrap()
    .expect("reboot capture on >16 MiB hooks.jsonl must find recent transcriptPath in tail");
    assert_eq!(captured_reboot.root(), conv_id);
    assert!(captured_reboot
        .into_checkpoint()
        .matches_path(&transcript_path));

    let captured_fresh =
        capture_response_source_in_brain_root(&hook_path_tail, 0, None, None, Some(&brain_root))
            .unwrap()
            .expect("unretained capture on >16 MiB hooks.jsonl must tail-scan cleanly");
    assert_eq!(captured_fresh.root(), conv_id);

    // 2. >16 MiB hooks.jsonl where retained_root's transcriptPath rotated out of the last 16 MiB:
    //    must fall back to stored_source instead of returning Ok(None) and wedging model reporting.
    let hook_path_fallback = root.join("hooks_fallback.jsonl");
    {
        let mut f = std::fs::File::create(&hook_path_fallback).unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "event": "SessionStart",
                "payload": {
                    "hookEventName": "SessionStart",
                    "conversationId": conv_id,
                    "transcriptPath": transcript_path
                }
            })
        )
        .unwrap();
        let pad_line = format!(
            "{}\n",
            json!({
                "event": "PostToolUse",
                "payload": {
                    "hookEventName": "PostToolUse",
                    "conversationId": "99999999-8888-7777-6666-555555555555",
                    "lastUserInput": "y".repeat(4003)
                }
            })
        );
        let mut written = 0usize;
        let target = 16 * 1024 * 1024 + 128 * 1024;
        while written < target {
            f.write_all(pad_line.as_bytes()).unwrap();
            written += pad_line.len();
        }
    }
    let captured_fallback = capture_response_source_in_brain_root(
        &hook_path_fallback,
        0,
        Some(conv_id),
        Some((conv_id, transcript_path.as_path())),
        Some(&brain_root),
    )
    .unwrap()
    .expect("when >16 MiB tail has no transcriptPath for retained_root, stored_source fallback must succeed");
    assert_eq!(captured_fallback.root(), conv_id);
    assert!(captured_fallback
        .into_checkpoint()
        .matches_path(&transcript_path));

    // 3. Control: a real partial JSON line at OS EOF (writer mid-flush) still fails closed Ok(None).
    let hook_path_partial = root.join("hooks_partial.jsonl");
    std::fs::write(
        &hook_path_partial,
        r#"{"event":"SessionStart","payload":{"conversationId":"11111111-2222-3333-4444-555555555555""#,
    )
    .unwrap();
    assert!(
        capture_response_source_in_brain_root(
            &hook_path_partial,
            0,
            None,
            None,
            Some(&brain_root),
        )
        .unwrap()
        .is_none(),
        "genuine partial write at EOF must remain pending (Ok(None))"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn headed_antigravity_reports_used_tokens_only_context_without_fabricating_capacity() {
    let prof = profile();
    let telemetry = prof.telemetry().expect("telemetry profile");
    assert_eq!(
        telemetry.context().capability(),
        ModelEvidenceCapability::Supported
    );
    assert_eq!(
        telemetry.context().source().map(|s| s.as_str()),
        Some("antigravity.transcript.planner.context")
    );
    assert_eq!(
        telemetry.quota().capability(),
        ModelEvidenceCapability::Unverified
    );

    let row = json!({
        "step_index": 4,
        "source": "MODEL",
        "type": "PLANNER_RESPONSE",
        "created_at": "2026-11-30T10:00:00Z",
        "model": "gemini-4-neon-high",
        "input_tokens": 2114,
        "cache_read_tokens": 13709,
        "output_tokens": 735
    });
    let parsed = parse_response_model(&row, "conv-ctx").expect("planner response");
    let usage = parsed.usage.expect("usage");
    let Some(NativeTelemetryUpdate::Context {
        native_session_id,
        value: NativeTelemetryValue::Observed(context),
    }) = usage.context_update("conv-ctx", 1_700_000_000_000)
    else {
        panic!("expected observed context update");
    };
    assert_eq!(native_session_id, "conv-ctx");
    assert_eq!(
        context.metadata.source.as_str(),
        "antigravity.transcript.planner.context"
    );
    let used = context.used_tokens.expect("used_tokens");
    assert_eq!(used.value.get(), 2114 + 13709);
    assert_eq!(used.provenance, TelemetryProvenance::Estimated);
    assert_eq!(
        used.basis.as_ref().map(|b| b.as_str()),
        Some("antigravity.transcript:last-planner-input-and-cache-read")
    );
    assert!(
        context.effective_capacity_tokens.is_none(),
        "must never fabricate model context capacity"
    );
    assert!(context.remaining_tokens.is_none());
    assert!(context.used_percent.is_none());
    assert!(context.remaining_percent.is_none());

    // Zero input + zero cache_read (output-only row) emits no bogus zero context observation.
    let output_only = AntigravityResponseUsage {
        input_tokens: 0,
        output_tokens: 42,
        cache_read_tokens: None,
    };
    assert!(output_only
        .context_update("conv-ctx", 1_700_000_000_000)
        .is_none());
}

#[test]
fn unbound_over_16mib_tail_scan_preserves_parent_root_and_refuses_child_hijack() {
    let root = temp_dir("parent-prefix-child-tail");
    let brain_root = root.join("brain");
    let parent_id = "11111111-aaaa-bbbb-cccc-555555555555";
    let child_id = "22222222-dddd-eeee-ffff-666666666666";
    let parent_transcript = brain_root
        .join(parent_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    let child_transcript = brain_root
        .join(child_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript_full.jsonl");
    std::fs::create_dir_all(parent_transcript.parent().unwrap()).unwrap();
    std::fs::create_dir_all(child_transcript.parent().unwrap()).unwrap();
    std::fs::write(&parent_transcript, "").unwrap();
    std::fs::write(&child_transcript, "").unwrap();

    // Case 1: Parent A SessionStart (without transcriptPath) at offset 0 -> >16 MiB padding ->
    // tail begins with Child B hook carrying Child B's valid transcriptPath, with NO Parent A
    // transcriptPath anywhere. Unbound (`retained_root = None`) must remain unresolved (`Ok(None)`)
    // and NEVER select Child B as the runtime root.
    let hook_child_only_tail = root.join("hooks_child_only_tail.jsonl");
    {
        let mut f = std::fs::File::create(&hook_child_only_tail).unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "event": "SessionStart",
                "payload": {
                    "hookEventName": "SessionStart",
                    "conversationId": parent_id
                }
            })
        )
        .unwrap();
        let pad_line = format!(
            "{}\n",
            json!({
                "event": "PostToolUse",
                "payload": {
                    "hookEventName": "PostToolUse",
                    "conversationId": parent_id,
                    "lastUserInput": "p".repeat(4001)
                }
            })
        );
        let mut written = 0usize;
        let target = 16 * 1024 * 1024 + 128 * 1024;
        while written < target {
            f.write_all(pad_line.as_bytes()).unwrap();
            written += pad_line.len();
        }
        writeln!(
            f,
            "{}",
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": child_id,
                    "invocationNum": 0,
                    "lastUserInput": "child subagent task",
                    "transcriptPath": child_transcript
                }
            })
        )
        .unwrap();
    }
    assert!(
        capture_response_source_in_brain_root(
            &hook_child_only_tail,
            0,
            None,
            None,
            Some(&brain_root),
        )
        .unwrap()
        .is_none(),
        "unbound >16 MiB tail scan must NEVER hijack parent root onto a tail-first child transcript"
    );

    // Case 2: Same file with Parent A's PreInvocation (and valid transcriptPath) appended AFTER
    // Child B in the tail. Both unbound (`retained_root = None`) and retained-parent
    // (`retained_root = Some(parent_id)`) must skip Child B and select Parent A.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&hook_child_only_tail)
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "event": "PreInvocation",
                "payload": {
                    "hookEventName": "PreInvocation",
                    "conversationId": parent_id,
                    "invocationNum": 0,
                    "lastUserInput": "parent later turn",
                    "transcriptPath": parent_transcript
                }
            })
        )
        .unwrap();
    }
    let unbound_parent = capture_response_source_in_brain_root(
        &hook_child_only_tail,
        0,
        None,
        None,
        Some(&brain_root),
    )
    .unwrap()
    .expect(
        "unbound >16 MiB scan must select authoritative Parent A from tail after skipping Child B",
    );
    assert_eq!(unbound_parent.root(), parent_id);
    assert!(unbound_parent
        .into_checkpoint()
        .matches_path(&parent_transcript));

    let retained_parent = capture_response_source_in_brain_root(
        &hook_child_only_tail,
        0,
        Some(parent_id),
        None,
        Some(&brain_root),
    )
    .unwrap()
    .expect("retained-parent >16 MiB scan must skip Child B and select Parent A");
    assert_eq!(retained_parent.root(), parent_id);
    assert!(retained_parent
        .into_checkpoint()
        .matches_path(&parent_transcript));

    // Case 3: Unrooted >16 MiB prefix (no valid conversationId in the head prefix) + Child B in
    // tail with `retained_root = None`: must fail closed (`Ok(None)`), never pin arbitrary tail root.
    let hook_unrooted_prefix = root.join("hooks_unrooted_prefix.jsonl");
    {
        let mut f = std::fs::File::create(&hook_unrooted_prefix).unwrap();
        let pad_line = format!(
            "{}\n",
            json!({"event": "Noise", "payload": {"blob": "n".repeat(4007)}})
        );
        let mut written = 0usize;
        let target = 16 * 1024 * 1024 + 128 * 1024;
        while written < target {
            f.write_all(pad_line.as_bytes()).unwrap();
            written += pad_line.len();
        }
        writeln!(
            f,
            "{}",
            json!({
                "event": "SessionStart",
                "payload": {
                    "hookEventName": "SessionStart",
                    "conversationId": child_id,
                    "transcriptPath": child_transcript
                }
            })
        )
        .unwrap();
    }
    assert!(
        capture_response_source_in_brain_root(
            &hook_unrooted_prefix,
            0,
            None,
            None,
            Some(&brain_root),
        )
        .unwrap()
        .is_none(),
        "unbound >16 MiB scan without an authoritative root in the head prefix must remain unresolved"
    );

    let _ = std::fs::remove_dir_all(&root);
}
