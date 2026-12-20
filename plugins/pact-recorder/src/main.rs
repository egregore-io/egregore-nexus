// SPDX-License-Identifier: Apache-2.0
//! Rust PACT recorder plugin for Nexus (T-1869 Slice 1).
//! Links `pactree` directly with zero Python and zero `egregore` dependencies.

mod codec;
mod delivery_notify;
mod gap;
mod history;
mod hook_runner;
mod hook_service;
mod protocol;
mod storage;

use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "nexus-pact-recorder", version)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Gateway-owned output hook JSONL runner.
    #[command(name = "hook-runner", alias = "hook_runner")]
    HookRunner {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        gateway: String,
        #[arg(long)]
        generation: String,
        #[arg(long = "max-open-lanes", default_value_t = hook_runner::DEFAULT_MAX_OPEN_LANES)]
        max_open_lanes: usize,
    },
    /// Bounded read-only history/status/gaps worker.
    #[command(name = "hook-service", alias = "hook_service")]
    HookService {
        #[arg(long)]
        root: PathBuf,
        #[arg(long = "read-only")]
        read_only: bool,
    },
    /// Process-lifetime kernel fence for Gateway recording root ownership.
    #[command(name = "root-fence", alias = "root_fence")]
    RootFence {
        #[arg(long)]
        root: PathBuf,
        #[arg(long = "lock-file")]
        lock_file: String,
    },
    /// T-1866 plugin lifecycle hooks.
    #[command(name = "on-enable")]
    OnEnable,
    #[command(name = "on-disable")]
    OnDisable,
    #[command(name = "on-upgrade")]
    OnUpgrade,
    #[command(name = "on-remove")]
    OnRemove,
}

fn refuse_agent_session_caller() {
    for var in [
        "NEXUS_CLIENT_KEY",
        "NEXUS_AGENT_ID",
        "NEXUS_SESSION_ID",
        "NEXUS_RUNTIME_ID",
    ] {
        if std::env::var(var)
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
        {
            eprintln!("nexus-pact-recorder: refused invocation from agent session ({var} is set)");
            std::process::exit(1);
        }
    }
}

fn main() {
    refuse_agent_session_caller();
    let cli = Cli::parse();
    let code = match cli.command {
        Commands::HookRunner {
            root,
            gateway,
            generation,
            max_open_lanes,
        } => hook_runner::run_hook_runner(&root, &gateway, &generation, max_open_lanes),
        Commands::HookService { root, read_only } => {
            if !read_only {
                eprintln!("hook-service requires --read-only");
                2
            } else {
                hook_service::run_hook_service(&root)
            }
        }
        Commands::RootFence { root, lock_file } => storage::run_root_fence(&root, &lock_file),
        Commands::OnEnable | Commands::OnDisable | Commands::OnUpgrade | Commands::OnRemove => 0,
    };
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;

    fn sample_binding() -> serde_json::Value {
        json!({
            "gateway": "http://127.0.0.1:4100",
            "agentId": "agent_alpha",
            "sessionId": "sess_01",
        })
    }

    fn sample_event(inv_id: &str, text: &str) -> serde_json::Value {
        json!({
            "protocol": codec::HOOK_PROTOCOL,
            "invocationId": inv_id,
            "binding": {
                "agentId": "agent_alpha",
                "runtimeId": "rt_01",
                "sessionId": "sess_01",
            },
            "document": {
                "kind": "text",
                "data": { "text": text },
            }
        })
    }

    #[test]
    fn canonical_json_matches_python_ensure_ascii_and_sort_keys() {
        let v = json!({
            "b": "hello \u{1F600} café",
            "a": [1, true, null],
        });
        let encoded = String::from_utf8(protocol::encode_response(&v).unwrap()).unwrap();
        assert_eq!(
            encoded,
            "{\"a\":[1,true,null],\"b\":\"hello \\ud83d\\ude00 caf\\u00e9\"}\n"
        );
    }

    #[test]
    fn write_and_read_history_status_gaps_roundtrip_via_pactree() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let binding = sample_binding();

        let mut rec = storage::AgentHookRecorder::open_or_create(
            tmp.path(),
            "http://127.0.0.1:4100",
            "agent_alpha",
            "gen_1",
        )
        .unwrap();

        let r1 = rec.record(&binding, &sample_event("inv_1", "first message")).unwrap();
        assert_eq!(r1["status"], "committed");
        // Exact retry is idempotent.
        let r1_dup = rec.record(&binding, &sample_event("inv_1", "first message")).unwrap();
        assert_eq!(r1_dup["status"], "already_committed");

        let r2 = rec
            .record_batch(
                &binding,
                &[
                    sample_event("inv_2", "second"),
                    sample_event("inv_3", "third"),
                ],
                Some("cp_3"),
            )
            .unwrap();
        assert_eq!(r2["status"], "committed");

        // Record a gap marker as well.
        let g = rec
            .record_gap(
                &binding,
                &json!({
                    "gapId": "gap_1",
                    "fromSeq": 10,
                    "toSeq": 12,
                    "missedCount": 3,
                    "fromMs": 1000,
                    "toMs": 2000,
                    "reason": "rolled_off",
                }),
                Some("cp_4"),
            )
            .unwrap();
        assert_eq!(g["status"], "committed");

        drop(rec);

        // Read back via read-only hook_service.
        let hist = history::read_history(
            tmp.path(),
            &binding,
            &json!({ "cursor": null, "direction": "before", "limit": 10 }),
        )
        .unwrap();
        let records = hist["records"].as_array().unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(
            records[0]["record"]["payload"]["event"]["document"]["data"]["text"],
            "first message"
        );
        assert_eq!(
            records[2]["record"]["payload"]["event"]["document"]["data"]["text"],
            "third"
        );

        let st = history::read_status(tmp.path(), &binding).unwrap();
        assert_eq!(st["exists"], true);
        assert_eq!(st["hasRecords"], true);

        let gaps = history::read_gaps(tmp.path(), &binding).unwrap();
        assert_eq!(gaps["totalMissed"], 3);
        assert_eq!(gaps["unresolvedCount"], 1);
    }

    #[test]
    fn large_event_chunks_and_decodes_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let binding = sample_binding();
        let big_text = "x".repeat(600 * 1024);

        let mut rec = storage::AgentHookRecorder::open_or_create(
            tmp.path(),
            "http://127.0.0.1:4100",
            "agent_alpha",
            "gen_big",
        )
        .unwrap();
        let r = rec.record(&binding, &sample_event("inv_big", &big_text)).unwrap();
        assert_eq!(r["status"], "committed");
        drop(rec);

        let hist = history::read_history(
            tmp.path(),
            &binding,
            &json!({ "cursor": null, "direction": "before", "limit": 5 }),
        )
        .unwrap();
        let records = hist["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0]["hook"]["document"]["data"]["text"].as_str().unwrap().len(),
            600 * 1024
        );
    }

    #[test]
    fn delivery_notify_is_body_free_and_includes_client_message_id_trace_id_and_ts() {
        let binding = sample_binding();
        let ev = json!({
            "protocol": codec::HOOK_PROTOCOL,
            "invocationId": "inv_u1",
            "binding": {
                "agentId": "agent_alpha",
                "runtimeId": "rt_01",
                "sessionId": "sess_01",
            },
            "document": {
                "kind": "user_input",
                "data": {
                    "text": "SUPER_SECRET_PROMPT_BODY",
                    "clientMessageId": "cm_123",
                    "traceId": "tr_456",
                },
            }
        });
        let notes = delivery_notify::extract_user_input_notifications(&binding, &[ev]);
        assert_eq!(notes.len(), 1);
        let n = &notes[0];
        assert_eq!(n["kind"], "pact_recorded");
        assert_eq!(n["tier"], "pact");
        assert_eq!(n["agentId"], "agent_alpha");
        assert_eq!(n["sessionId"], "sess_01");
        assert_eq!(n["clientMessageId"], "cm_123");
        assert_eq!(n["traceId"], "tr_456");
        assert!(n["ts"].as_u64().unwrap_or(0) > 0);
        assert!(n.get("textPreview").is_none());
        assert!(!n.to_string().contains("SUPER_SECRET_PROMPT_BODY"));
    }
}
