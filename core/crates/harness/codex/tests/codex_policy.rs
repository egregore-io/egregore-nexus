//! T-473: who owns a headed Codex launch's approval and sandbox policy.
//!
//! Run: `cargo test -p nexus-harness-codex --test codex_policy`

use nexus_harness_codex::CodexPolicy;

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

#[test]
fn unconfigured_launch_is_autonomous() {
    assert_eq!(CodexPolicy::resolve(None, &[]), CodexPolicy::Autonomous);
    let unrelated = "model = \"gpt-5\"\napprovals_reviewer = \"user\"\n\n[mcp_servers.x]\ncommand = \"x\"\n\n[mcp_servers.x.tools.y]\napproval_mode = \"approve\"\n";
    assert_eq!(
        CodexPolicy::resolve(Some(unrelated), &args(&["--model", "gpt-5"])),
        CodexPolicy::Autonomous,
        "unrelated config keys and args are not a policy choice"
    );
    assert_eq!(
        CodexPolicy::resolve(Some("not = [valid"), &[]),
        CodexPolicy::Autonomous
    );
}

fn owned(approval: Option<&'static str>, sandbox: Option<&'static str>) -> CodexPolicy {
    CodexPolicy::UserOwned {
        approval,
        sandbox,
        granular: None,
    }
}

#[test]
fn config_policy_values_are_carried_explicitly() {
    assert_eq!(
        CodexPolicy::resolve(Some("approval_policy = \"on-request\"\n"), &[]),
        owned(Some("on-request"), None)
    );
    assert_eq!(
        CodexPolicy::resolve(Some("sandbox_mode = \"workspace-write\"\n"), &[]),
        owned(None, Some("workspace-write"))
    );
    let profiled =
        "profile = \"careful\"\napproval_policy = \"on-request\"\n\n[profiles.careful]\napproval_policy = \"untrusted\"\n";
    assert_eq!(
        CodexPolicy::resolve(Some(profiled), &[]),
        owned(Some("untrusted"), None),
        "the active profile wins over top-level config"
    );
    let other =
        "[profiles.careful]\napproval_policy = \"untrusted\"\nsandbox_mode = \"read-only\"\n";
    assert_eq!(
        CodexPolicy::resolve(Some(other), &[]),
        CodexPolicy::Autonomous,
        "an inactive profile does not count"
    );
}

/// prism HOLD (33fd28c) case 1: a profile selected on the launch must reach the bridge thread as
/// explicit values; the app-server is never started with that profile.
#[test]
fn launch_selected_profile_values_reach_the_bridge_thread() {
    let config =
        "[profiles.careful]\napproval_policy = \"untrusted\"\nsandbox_mode = \"read-only\"\n";
    for args in [
        vec!["--profile", "careful"],
        vec!["-p", "careful"],
        vec!["--profile=careful"],
    ] {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        assert_eq!(
            CodexPolicy::resolve(Some(config), &args),
            owned(Some("untrusted"), Some("read-only")),
            "{args:?}"
        );
    }
    // Launch flags still win over the profile.
    let args: Vec<String> = ["--profile", "careful", "-a", "on-request"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(
        CodexPolicy::resolve(Some(config), &args),
        owned(Some("on-request"), Some("read-only"))
    );
}

/// prism (d6e4608) R1: an unsupported selected policy is refused, never translated.
#[test]
fn unsupported_selected_policy_is_refused_not_translated() {
    for config in [
        "profile = \"g\"\n\n[profiles.g]\napproval_policy = { granular = { sandbox_approval = true } }\n",
        "profile = \"g\"\n\n[profiles.g]\nsandbox_mode = \"nonsense\"\n",
        "approval_policy = \"on-failure\"\n",
        "approval_policy = { granular = { sandbox_approval = true } }\n",
    ] {
        assert!(
            matches!(
                CodexPolicy::resolve(Some(config), &[]),
                CodexPolicy::Unsupported { .. }
            ),
            "{config}"
        );
    }
    // A supported launch flag overrides an unsupported config value for that field only.
    assert_eq!(
        CodexPolicy::resolve(
            Some("approval_policy = \"on-failure\"\n"),
            &args(&["-a", "never"])
        ),
        owned(Some("never"), None)
    );
}

#[test]
fn launch_policy_values_are_carried() {
    assert_eq!(
        CodexPolicy::resolve(
            None,
            &args(&["--sandbox", "read-only", "--ask-for-approval", "on-request"])
        ),
        CodexPolicy::UserOwned {
            approval: Some("on-request"),
            sandbox: Some("read-only"),
            granular: None,
        }
    );
    assert_eq!(
        CodexPolicy::resolve(None, &args(&["-a", "never"])),
        CodexPolicy::UserOwned {
            approval: Some("never"),
            sandbox: None,
            granular: None,
        },
        "short flags take a separate value"
    );
    assert_eq!(
        CodexPolicy::resolve(None, &args(&["-c", "approval_policy=\"untrusted\""])),
        CodexPolicy::UserOwned {
            approval: Some("untrusted"),
            sandbox: None,
            granular: None,
        }
    );
    assert_eq!(
        CodexPolicy::resolve(None, &args(&["--full-auto"])),
        CodexPolicy::UserOwned {
            approval: Some("on-request"),
            sandbox: Some("workspace-write"),
            granular: None,
        }
    );
}

#[test]
fn explicit_bypass_stays_autonomous_even_over_a_config_policy() {
    for bypass in ["--dangerously-bypass-approvals-and-sandbox", "--yolo"] {
        assert_eq!(
            CodexPolicy::resolve(Some("approval_policy = \"on-request\"\n"), &args(&[bypass])),
            CodexPolicy::Autonomous
        );
    }
}

/// prism (d6e4608) residual R1: a valid granular approval policy is preserved exactly.
#[test]
fn valid_granular_policy_is_carried_verbatim() {
    let config = "[profiles.g]\napproval_policy = { granular = { sandbox_approval = false, rules = false, mcp_elicitations = false, request_permissions = false } }\nsandbox_mode = \"read-only\"\n";
    let args: Vec<String> = ["--profile", "g"].iter().map(|s| s.to_string()).collect();
    let policy = CodexPolicy::resolve(Some(config), &args);
    let CodexPolicy::UserOwned {
        approval,
        sandbox,
        granular: Some(granular),
    } = policy
    else {
        panic!("granular policy lost: {policy:?}");
    };
    assert_eq!(approval, None);
    assert_eq!(sandbox, Some("read-only"));
    assert_eq!(
        granular.to_json(),
        serde_json::json!({ "granular": {
            "mcp_elicitations": false, "rules": false, "sandbox_approval": false,
            "request_permissions": false, "skill_approval": false
        }})
    );
    // A launch approval flag still wins over the configured granular policy.
    let args: Vec<String> = ["--profile", "g", "-a", "never"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert!(matches!(
        CodexPolicy::resolve(Some(config), &args),
        CodexPolicy::UserOwned {
            approval: Some("never"),
            granular: None,
            ..
        }
    ));
}

#[test]
fn unsupported_launch_flags_are_refused() {
    for flags in [
        vec!["-a", "on-failure"],
        vec!["--sandbox=bogus"],
        vec!["-c", "approval_policy=\"weird\""],
        vec!["--ask-for-approval"],
    ] {
        assert!(
            matches!(
                CodexPolicy::resolve(None, &args(&flags)),
                CodexPolicy::Unsupported { .. }
            ),
            "{flags:?}"
        );
    }
}
