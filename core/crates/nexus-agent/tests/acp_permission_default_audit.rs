//! Subprocess integration tests proving unattached headless ACP permission & `interaction_`
//! requests fail closed to `Cancelled` (zero silent auto-answer) and are logged visibly at WARN
//! under the REAL `nexus_common::init_tracing()` default configuration (`RUST_LOG` unset),
//! without exposing raw ACP SDK wire traces, unrelated INFO logs, or prompt/title secrets.

use std::process::Command;

use agent_client_protocol::schema::v1::{RequestPermissionOutcome, RequestPermissionResponse};
use nexus_agent::adapter::{AcpEngine, HarnessCommand};
use nexus_agent::LaunchCtx;
use nexus_contracts::HarnessId;
use serde_json::json;

const FAKE_HARNESS: &str = env!("CARGO_BIN_EXE_fake_acp_agent");
const CHILD_MODE_ENV: &str = "NEXUS_TEST_PERMISSION_DEFAULT_AUDIT_CHILD";

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

async fn run_child_turn(
    harness: &str,
    prompt: &str,
    spec: serde_json::Value,
) -> RequestPermissionResponse {
    let outcome_path = std::env::temp_dir().join(format!(
        "acp-perm-default-audit-{}.json",
        nexus_common::new_binding_id()
    ));
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_PERMISSION".to_string(), spec.to_string()),
            (
                "FAKE_ACP_PERMISSION_OUTCOME_PATH".to_string(),
                outcome_path.display().to_string(),
            ),
        ],
    };
    let engine = AcpEngine::for_harness(HarnessId::new(harness).expect("valid harness"));
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");
    engine
        .inject_completion_observed(prompt.to_string())
        .await
        .expect("prompt completes");
    engine.kill().await;

    let raw = std::fs::read_to_string(&outcome_path).expect("permission outcome written");
    let _ = std::fs::remove_file(&outcome_path);
    serde_json::from_str(&raw).expect("valid RequestPermissionResponse JSON")
}

#[tokio::test]
async fn default_init_tracing_with_rust_log_unset_emits_permission_and_question_audits_and_suppresses_raw_sdk(
) {
    if std::env::var(CHILD_MODE_ENV).as_deref() == Ok("1") {
        // Real production tracing initializer with RUST_LOG completely unset!
        assert!(
            std::env::var_os("RUST_LOG").is_none(),
            "child test must run with RUST_LOG unset"
        );
        nexus_common::init_tracing();

        // 1. Ordinary permission request without a HookDecisionPort MUST fail closed to Cancelled
        //    (never silently selecting `allow_once`).
        let perm_spec = json!({
            "toolCallId": "call_default_audit_1",
            "title": "SECRET_TOOL_TITLE_8822",
            "options": [
                { "optionId": "deny-first", "name": "Deny", "kind": "reject_once" },
                { "optionId": "once-default", "name": "Allow once", "kind": "allow_once" }
            ]
        });
        let perm_resp =
            run_child_turn("antigravity", "SECRET_PROMPT_SENTINEL_9911", perm_spec).await;
        assert!(
            matches!(perm_resp.outcome, RequestPermissionOutcome::Cancelled),
            "unattached engine must fail closed to Cancelled (never auto-select allow_once); got {:?}",
            perm_resp.outcome
        );

        // 2. Agent question (`interaction_`) without a HookDecisionPort MUST also fail closed to
        //    Cancelled (never auto-selecting `options[0]`).
        let question_spec = json!({
            "toolCallId": "interaction_default_q1",
            "title": "SECRET_QUESTION_TITLE_7733",
            "options": [
                { "optionId": "choice-first", "name": "Option A", "kind": "reject_once" },
                { "optionId": "choice-second", "name": "Option B", "kind": "allow_once" }
            ]
        });
        let question_resp =
            run_child_turn("antigravity", "SECRET_QUESTION_PROMPT_6644", question_spec).await;
        assert!(
            matches!(question_resp.outcome, RequestPermissionOutcome::Cancelled),
            "unattached engine must fail closed to Cancelled (never auto-select options[0]); got {:?}",
            question_resp.outcome
        );
        return;
    }

    let current_exe = std::env::current_exe().expect("current test binary");
    let output = Command::new(current_exe)
        .arg("--exact")
        .arg("default_init_tracing_with_rust_log_unset_emits_permission_and_question_audits_and_suppresses_raw_sdk")
        .arg("--nocapture")
        .env(CHILD_MODE_ENV, "1")
        .env_remove("RUST_LOG")
        .output()
        .expect("spawn child test process");

    let combined_raw = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let combined = strip_ansi(&combined_raw);
    assert!(
        output.status.success(),
        "child process failed with status {:?}:\n{combined}",
        output.status
    );

    // 1. Ordinary permission fail-closed audit line MUST appear at WARN with RUST_LOG unset.
    assert!(
        combined.contains("WARN")
            && combined.contains("nexus_agent::acp::permission_audit")
            && combined.contains("cancelled unattached ACP permission request (zero silent auto-answer)")
            && combined.contains("request_kind=\"permission\"")
            && combined.contains("harness=antigravity")
            && combined.contains("session=fake-session-1")
            && combined.contains("tool=call_default_audit_1")
            && combined.contains("option=\"cancelled\"")
            && combined.contains("reason=\"no_permission_port\""),
        "default init_tracing (RUST_LOG unset) must emit fail-closed permission audit line; got:\n{combined}"
    );

    // 2. Agent-question fail-closed audit line MUST appear distinctly at WARN with RUST_LOG unset.
    assert!(
        combined.contains("WARN")
            && combined.contains("nexus_agent::acp::permission_audit")
            && combined.contains("cancelled unattached ACP permission request (zero silent auto-answer)")
            && combined.contains("request_kind=\"agent_question\"")
            && combined.contains("tool=interaction_default_q1")
            && combined.contains("option=\"cancelled\"")
            && combined.contains("reason=\"no_permission_port\""),
        "default init_tracing (RUST_LOG unset) must emit distinct WARN agent_question fail-closed audit line; got:\n{combined}"
    );

    // 3. Non-audit INFO logs, raw ACP SDK traces, and raw prompt/title payloads MUST stay suppressed.
    for forbidden in [
        "auto-answered ACP",
        "sending ACP session/prompt",
        "ACP turn-end received",
        "sent SIGTERM to ACP harness process group",
        "respond called",
        "parsed ok",
        "handle_incoming_dispatch",
        "SECRET_PROMPT_SENTINEL_9911",
        "SECRET_TOOL_TITLE_8822",
        "SECRET_QUESTION_TITLE_7733",
        "SECRET_QUESTION_PROMPT_6644",
    ] {
        assert!(
            !combined.contains(forbidden),
            "default init_tracing (RUST_LOG unset) must NOT emit `{forbidden}`; got:\n{combined}"
        );
    }
}
