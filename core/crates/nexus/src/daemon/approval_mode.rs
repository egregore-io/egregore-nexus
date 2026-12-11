//! Per-agent default approval mode (T-1234), translated into each harness's own mechanism.
//!
//! The mode is stored as agent metadata `default_mode` (operator-only). It is applied on every
//! launch, resume and headed/headless switch:
//!
//! * headed launches get the harness's native flag appended to the launch tail, unless the tail
//!   already carries an explicit native approval flag (an explicit flag always wins);
//! * headless ACP sessions get `session/set_mode` with the first advertised candidate mode id.
//!
//! Unset means no change: every harness keeps its historical default (claude and codex headed run
//! without approvals, agy runs `--mode auto`).
//!
//! Mapping, verified against claude 2.1.337, codex-cli 0.175.0 and agy 1.5.28:
//!
//! | mode         | claude `--permission-mode` | codex `-a` / `-s`              | agy                              |
//! |--------------|----------------------------|--------------------------------|----------------------------------|
//! | skip-all     | `bypassPermissions`        | `never` / `danger-full-access` | `--dangerously-skip-permissions` |
//! | auto         | `auto`                     | `on-request` / `workspace-write` | `--mode auto`                  |
//! | accept-edits | `acceptEdits`              | `on-request` / `workspace-write` | `--mode accept-edits`          |
//! | ask          | `manual`                   | `on-request` / `read-only`     | `--mode default`                 |
//!
//! codex 0.175 has no `untrusted` approval policy, so `ask` keeps the model on `on-request` inside
//! a read-only sandbox (every write needs approval). codex has no policy between `auto` and
//! `accept-edits`, so both map to the `--full-auto` pair.

use nexus_contracts::ApprovalMode;

/// The harness's native approval flags for `mode`. Empty for ACP-only harnesses.
pub fn native_mode_args(harness: &str, mode: ApprovalMode) -> Vec<String> {
    use ApprovalMode::*;
    let args: &[&str] = match (harness, mode) {
        ("claude", SkipAll) => &["--permission-mode", "bypassPermissions"],
        ("claude", Auto) => &["--permission-mode", "auto"],
        ("claude", AcceptEdits) => &["--permission-mode", "acceptEdits"],
        ("claude", Ask) => &["--permission-mode", "manual"],
        ("codex", SkipAll) => &["-a", "never", "-s", "danger-full-access"],
        ("codex", Auto | AcceptEdits) => &["-a", "on-request", "-s", "workspace-write"],
        ("codex", Ask) => &["-a", "on-request", "-s", "read-only"],
        ("agy", SkipAll) => &["--dangerously-skip-permissions"],
        ("agy", Auto) => &["--mode", "auto"],
        ("agy", AcceptEdits) => &["--mode", "accept-edits"],
        ("agy", Ask) => &["--mode", "default"],
        _ => &[],
    };
    args.iter().map(|arg| (*arg).to_string()).collect()
}

/// Whether `tail` already chooses the harness's approval behaviour explicitly.
pub fn tail_sets_native_mode(harness: &str, tail: &[String]) -> bool {
    let flag = |arg: &str, names: &[&str]| {
        names
            .iter()
            .any(|name| arg == *name || arg.starts_with(&format!("{name}=")))
    };
    match harness {
        "claude" => tail.iter().any(|arg| {
            flag(
                arg,
                &["--permission-mode", "--dangerously-skip-permissions"],
            )
        }),
        "codex" => tail.iter().enumerate().any(|(i, arg)| {
            flag(
                arg,
                &[
                    "-a",
                    "--ask-for-approval",
                    "-s",
                    "--sandbox",
                    "--full-auto",
                    "--yolo",
                    "--dangerously-bypass-approvals-and-sandbox",
                ],
            ) || ((arg == "-c" || arg == "--config")
                && tail.get(i + 1).is_some_and(|kv| {
                    kv.starts_with("approval_policy=") || kv.starts_with("sandbox_mode=")
                }))
        }),
        "agy" => tail
            .iter()
            .any(|arg| flag(arg, &["--mode", "--dangerously-skip-permissions"])),
        _ => false,
    }
}

/// The launch tail with the agent default applied: unchanged when unset or when the tail already
/// carries an explicit native approval flag, otherwise the native flags appended.
pub fn with_default_mode(
    harness: &str,
    tail: &[String],
    mode: Option<ApprovalMode>,
) -> Vec<String> {
    let mut out = tail.to_vec();
    if let Some(mode) = mode {
        if !tail_sets_native_mode(harness, tail) {
            out.extend(native_mode_args(harness, mode));
        }
    }
    out
}

/// ACP `session/set_mode` ids to try, in preference order; the first one the session advertises is
/// applied. The ids differ per ACP bridge, so unknown harnesses get the union of the known names.
pub fn acp_mode_candidates(harness: &str, mode: ApprovalMode) -> Vec<&'static str> {
    use ApprovalMode::*;
    let ids: &[&'static str] = match (harness, mode) {
        ("claude", SkipAll) => &["bypassPermissions"],
        ("claude", Auto) => &["auto", "acceptEdits"],
        ("claude", AcceptEdits) => &["acceptEdits"],
        ("claude", Ask) => &["manual", "default"],
        ("agy", SkipAll | Auto) => &["auto"],
        ("agy", AcceptEdits) => &["accept-edits"],
        ("agy", Ask) => &["default"],
        ("codex", SkipAll) => &["full-access", "danger-full-access"],
        ("codex", Auto | AcceptEdits) => &["auto", "workspace-write"],
        ("codex", Ask) => &["read-only"],
        (_, SkipAll) => &["bypassPermissions", "full-access", "yolo"],
        (_, Auto) => &["auto"],
        (_, AcceptEdits) => &["acceptEdits", "accept-edits"],
        (_, Ask) => &["manual", "ask", "default", "read-only"],
    };
    ids.to_vec()
}

impl crate::daemon::AppState {
    /// The agent's stored default approval mode. A missing agent or unreadable metadata is
    /// logged and treated as unset, so a launch never fails over this optional setting.
    pub async fn agent_default_mode(&self, agent_id: &str) -> Option<ApprovalMode> {
        match nexus_store::repos::Agents::new(&self.store)
            .find_by_id(agent_id)
            .await
        {
            Ok(row) => row.and_then(|row| {
                nexus_store::repos::parse_agent_default_mode(row.metadata_json.as_deref())
            }),
            Err(error) => {
                tracing::warn!(
                    target: "nexus::approval_mode",
                    agent_id,
                    %error,
                    "failed to read the agent's default approval mode; using the harness default"
                );
                None
            }
        }
    }

    /// `tail` with the agent's default approval mode applied for `harness` (see
    /// [`with_default_mode`]).
    pub async fn launch_tail_with_default_mode(
        &self,
        agent_id: Option<&str>,
        harness: &str,
        tail: &[String],
    ) -> Vec<String> {
        let mode = match agent_id {
            Some(agent_id) => self.agent_default_mode(agent_id).await,
            None => None,
        };
        let out = with_default_mode(harness, tail, mode);
        if let Some(mode) = mode {
            tracing::debug!(
                target: "nexus::approval_mode",
                harness,
                mode = mode.as_str(),
                explicit = tail_sets_native_mode(harness, tail),
                "applied the agent default approval mode to the launch tail"
            );
        }
        out
    }
}

/// Remove every native approval flag from a daemon-built revive tail, so the agent default can
/// replace a mode captured from the previous run (T-1234: the default is reapplied on resume).
pub fn strip_native_mode(harness: &str, tail: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(tail.len());
    let mut skip_value = false;
    for (i, arg) in tail.iter().enumerate() {
        if skip_value {
            skip_value = false;
            continue;
        }
        if !tail_sets_native_mode(harness, std::slice::from_ref(arg))
            && !((arg == "-c" || arg == "--config")
                && tail_sets_native_mode(harness, &tail[i..(i + 2).min(tail.len())]))
        {
            out.push(arg.clone());
            continue;
        }
        // A bare flag (`--mode`, `-a`, `-c k=v`) consumes its value; `--flag=value` and switches
        // (`--full-auto`, `--dangerously-*`) stand alone.
        skip_value = !arg.contains('=')
            && !arg.starts_with("--dangerously")
            && arg != "--full-auto"
            && arg != "--yolo";
    }
    out
}

/// The candidate list for `LaunchCtx::initial_session_mode` (`|`-separated).
pub fn acp_mode_spec(harness: &str, mode: ApprovalMode) -> String {
    acp_mode_candidates(harness, mode).join("|")
}

impl crate::daemon::AppState {
    /// A daemon-built revive tail with the agent default applied: any captured native mode is
    /// replaced by the default; with no default the tail is unchanged.
    pub async fn revive_tail_with_default_mode(
        &self,
        agent_id: Option<&str>,
        harness: &str,
        tail: &[String],
    ) -> Vec<String> {
        let mode = match agent_id {
            Some(agent_id) => self.agent_default_mode(agent_id).await,
            None => None,
        };
        match mode {
            Some(mode) => with_default_mode(harness, &strip_native_mode(harness, tail), Some(mode)),
            None => tail.to_vec(),
        }
    }

    /// The ACP initial mode for a launch or revive: the agent default's candidates when set,
    /// otherwise `fallback` (for example agy's captured mode).
    pub async fn acp_initial_mode(
        &self,
        agent_id: Option<&str>,
        harness: &str,
        fallback: Option<String>,
    ) -> Option<String> {
        let mode = match agent_id {
            Some(agent_id) => self.agent_default_mode(agent_id).await,
            None => None,
        };
        mode.map(|mode| acp_mode_spec(harness, mode)).or(fallback)
    }
}
