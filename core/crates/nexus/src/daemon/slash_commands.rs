//! Slash-command routing for direct operator prompts.
//!
//! The generic `prompt` path is text injection. Slash commands are different: if a harness cannot
//! execute a slash command natively, dispatch must fail the command intent immediately instead of
//! queueing text that can hang the serial HarnessPrompt lane.

use nexus_contracts::{codes, ContractError};
use nexus_harness_core::{SlashCommand, SlashCommandAction};
use nexus_store::{
    repos::{AgentRef, Sessions},
    types::SessionRow,
    Store,
};

use crate::daemon::app::harness_from_token;
use crate::harness_registry::harness_registry_by_id;

/// Native prompt handling decision for a parsed slash command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PromptSlashAction {
    /// Send the prompt text through the normal harness prompt injection path.
    PromptVerbatim,
    /// Execute the runtime's native context-compaction operation with optional instructions.
    NativeCompact(Option<String>),
    /// Queue a headed model change through the exact session configuration port.
    QueueModelSwitch(String),
}

/// Return the slash-command action for this prompt target.
pub(crate) fn prompt_slash_action(
    row: &SessionRow,
    text: &str,
) -> Result<Option<PromptSlashAction>, ContractError> {
    let Some(command) = SlashCommand::parse(text) else {
        return Ok(None);
    };
    let kind = harness_from_token(row.agent.as_deref());
    let harness = harness_registry_by_id(&kind);
    let translated = harness
        .translate_slash_command(&command)
        .map_err(|_| unsupported(row, &command, "not declared by harness adapter"))?;

    match translated {
        SlashCommandAction::QueueModelSwitch => {
            if !has_headed_model_switch(row) {
                return Err(unsupported(
                    row,
                    &command,
                    "requires headed Codex or Claude",
                ));
            }
            let mut words = command.args.split_whitespace();
            let model = words
                .next()
                .filter(|_| words.next().is_none())
                .ok_or_else(|| unsupported(row, &command, "expected /model <modelId>"))?;
            Ok(Some(PromptSlashAction::QueueModelSwitch(model.to_owned())))
        }
        SlashCommandAction::InjectVerbatim => {
            if row.transport.as_deref() == Some("pty") {
                Ok(Some(PromptSlashAction::PromptVerbatim))
            } else {
                Err(unsupported(
                    row,
                    &command,
                    "verbatim slash injection is supported only for headed PTY sessions",
                ))
            }
        }
        SlashCommandAction::NativeCompact => {
            if matches!(
                row.transport.as_deref(),
                Some("pty") | Some("codex-appserver")
            ) || (kind.as_str() == "codex" && row.transport.as_deref() == Some("acp"))
            {
                let note = command.args.trim();
                Ok(Some(PromptSlashAction::NativeCompact(
                    (!note.is_empty()).then(|| note.to_owned()),
                )))
            } else {
                Err(unsupported(
                    row,
                    &command,
                    "requires a native compact-capable transport",
                ))
            }
        }
    }
}

pub(crate) fn is_model_switch(text: &str) -> bool {
    text.split_whitespace().next() == Some("/model")
}

pub(crate) fn has_headed_model_switch(row: &SessionRow) -> bool {
    matches!(
        (
            harness_from_token(row.agent.as_deref()).as_str(),
            row.transport.as_deref()
        ),
        ("codex", Some("codex-appserver")) | ("claude", Some("pty"))
    )
}

pub(crate) fn text_control_error() -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: "/model requires the exact session configuration operation".into(),
    }
}

/// Resolve the existing session without allocating a harness or changing its lifecycle.
pub(crate) async fn existing_model_target(
    store: &Store,
    agent_id: Option<&str>,
    name: &str,
) -> Result<Option<SessionRow>, ContractError> {
    let sessions = Sessions::new(store);
    match AgentRef::from_request(agent_id, name) {
        AgentRef::Name(name) => sessions.find_unique_by_name_any_project(&name).await,
        AgentRef::Id(id) => {
            match sessions
                .active_runtime_session_for_agent(&id)
                .await
                .map_err(|error| error.to_contract_error())?
            {
                Some(active) => return Ok(Some(active)),
                None => sessions.find_by_agent_id(&id).await,
            }
        }
    }
    .map_err(|error| error.to_contract_error())
}

/// Reject known headed control commands before insertion. Check the actual binding again at dispatch
/// for retained rows, subsequent edits, and names which resolved differently at acceptance.
pub(crate) async fn reject_queued_model_switch(
    store: &Store,
    kind: &str,
    params: &serde_json::Value,
) -> Result<(), ContractError> {
    use nexus_store::command_kinds::harness;
    if !matches!(kind, harness::PROMPT | harness::STEER)
        || !params["text"].as_str().is_some_and(is_model_switch)
    {
        return Ok(());
    }
    let target = existing_model_target(
        store,
        params["agentId"].as_str(),
        params["name"].as_str().unwrap_or_default(),
    )
    .await?;
    if target.as_ref().is_some_and(has_headed_model_switch) {
        return Err(text_control_error());
    }
    Ok(())
}

fn unsupported(row: &SessionRow, command: &SlashCommand, reason: &str) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: format!(
            "unsupported slash command {} for {} transport {}: {}",
            command.display_name(),
            row.agent.as_deref().unwrap_or("claude"),
            row.transport.as_deref().unwrap_or("unknown"),
            reason
        ),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/slash_commands.rs"]
mod tests;
