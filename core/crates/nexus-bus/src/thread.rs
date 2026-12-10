//! Thread scope (backend §3): a named, shared conversation. One `messages` row, fan-out to all
//! members (N `in_flight` rows). Threads are named with ids hidden from agents; `--mention` inside
//! a thread is a soft highlight, never a routing change.

use nexus_contracts::enums::Scope;
use nexus_contracts::ids::ThreadId;

use crate::broadcast_messages::WriteSpec;
use crate::router::Recipient;

/// Build the durable write spec for a thread post fanning out to `members`.
pub(crate) fn spec<'a>(
    thread_id: &ThreadId,
    thread_name: String,
    thread_project: String,
    members: &'a [Recipient],
) -> WriteSpec<'a> {
    spec_checked(thread_id, thread_name, thread_project, members, None)
}

/// Build a conditionally fenced thread write spec that verifies `expected_thread_id` inside the
/// broadcast write transaction.
pub(crate) fn spec_checked<'a>(
    thread_id: &ThreadId,
    thread_name: String,
    thread_project: String,
    members: &'a [Recipient],
    expected_thread_id: Option<String>,
) -> WriteSpec<'a> {
    WriteSpec {
        scope: Scope::Thread,
        thread: Some(thread_id.clone()),
        topic: None,
        dm_name: None,
        dm_agent_id: None,
        thread_name: Some(thread_name),
        topic_name: None,
        project: Some(thread_project),
        expected_thread_id,
        recipients: members,
    }
}
