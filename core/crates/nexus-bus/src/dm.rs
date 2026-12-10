//! DM scope (backend §3): a strictly-private 2-party message. Runtime DMs resolve to exactly one
//! recipient session; local-operator DMs resolve to a durable read-view row with no runtime
//! recipient. In both cases the message never enters any third agent's context
//! (context-hygiene invariant, req #4).

use crate::broadcast_messages::WriteSpec;
use crate::router::Recipient;
use nexus_contracts::enums::Scope;
use nexus_contracts::ids::AgentId;

/// Build the durable write spec for a DM to a single recipient session.
pub(crate) fn spec(recipient: &[Recipient]) -> WriteSpec<'_> {
    WriteSpec {
        scope: Scope::Dm,
        thread: None,
        topic: None,
        dm_name: recipient.first().and_then(|r| r.name.clone()),
        dm_agent_id: None,
        thread_name: None,
        topic_name: None,
        project: None,
        expected_thread_id: None,
        recipients: recipient,
    }
}

/// Build the durable write spec for a DM addressed to the local web-console operator / human owner.
/// The human owner is a read-view sink, not a runtime session, so this deliberately carries no
/// recipients while preserving the owner's durable `agent_id` (`h_*`) when known.
pub(crate) fn local_operator_spec<'a>(
    operator_name: String,
    agent_id: Option<AgentId>,
    recipients: &'a [Recipient],
) -> WriteSpec<'a> {
    WriteSpec {
        scope: Scope::Dm,
        thread: None,
        topic: None,
        dm_name: Some(operator_name),
        dm_agent_id: agent_id,
        thread_name: None,
        topic_name: None,
        project: None,
        expected_thread_id: None,
        recipients,
    }
}

/// Build a notification-kind DM scope carrying one canonical body to a resolved group. The group
/// label is display metadata; each member receives only an `in_flight` state row.
pub(crate) fn group_spec(group: String, recipients: &[Recipient]) -> WriteSpec<'_> {
    WriteSpec {
        scope: Scope::Dm,
        thread: None,
        topic: None,
        dm_name: Some(group),
        dm_agent_id: None,
        thread_name: None,
        topic_name: None,
        project: None,
        expected_thread_id: None,
        recipients,
    }
}
