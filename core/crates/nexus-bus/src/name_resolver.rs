//! The identity directory of this computer: which identities exist and which ones a name fits.
//! Read-only; a lookup reports every match and never prefers one kind. Exact spelling only, the same as addressing a message.

use nexus_common::NexusError;
use nexus_contracts::ids::ThreadId;
use nexus_contracts::ports::Caller;
use nexus_contracts::{
    LocalIdentityList, LocalIdentityListRequest, LocalNameMatch, LocalNameMatches, NameKind,
    ResolveRequest, ResolveSubject,
};
use nexus_store::repos::{
    AgentGroups, AgentRuntimes, Agents, SessionBindingStatus, SessionBindings, Threads, Topics,
};
use nexus_store::types::AgentRow;
use nexus_store::Store;

use crate::router::is_local_operator_name;

/// Longest accepted name or ID, in bytes.
const MAX_NAME_BYTES: usize = 256;

/// Answer one `identities.resolve` request for an authenticated caller.
pub async fn resolve(
    store: &Store,
    caller: &Caller,
    request: ResolveRequest,
) -> Result<LocalNameMatches, NexusError> {
    require_visible_directory(caller)?;
    match (request.name, request.id, request.subject) {
        (Some(name), None, None) => resolve_name(store, &name, request.kind).await,
        (None, Some(id), None) => {
            check_length(&id)?;
            let found = find_by_id(store, &id, request.kind).await?;
            Ok(LocalNameMatches {
                exact_id: found.is_some(),
                matches: found.into_iter().collect(),
            })
        }
        (None, None, Some(subject)) if request.kind.is_none() => {
            let row = match subject {
                ResolveSubject::Operator => owner(store).await?,
                ResolveSubject::Caller => caller_identity(store, caller).await?,
            };
            Ok(LocalNameMatches {
                matches: vec![identity_match(row)],
                exact_id: true,
            })
        }
        _ => Err(NexusError::Invalid(
            "give exactly one of name, id (each with an optional kind) and subject".into(),
        )),
    }
}

/// Answer one `identities.list` request: everything [`resolve`] can find.
pub async fn list(
    store: &Store,
    caller: &Caller,
    request: LocalIdentityListRequest,
) -> Result<LocalIdentityList, NexusError> {
    require_visible_directory(caller)?;
    let wanted = |kind: NameKind| request.kind.is_none_or(|only| only == kind);
    let mut identities = Vec::new();
    if wanted(NameKind::Person) || wanted(NameKind::Agent) {
        for row in Agents::new(store).list(None, false).await? {
            if wanted(identity_kind(&row.agent_id)) && is_living(store, &row).await? {
                identities.push(identity_match(row));
            }
        }
    }
    if wanted(NameKind::Thread) {
        identities.extend(
            Threads::new(store)
                .list()
                .await?
                .into_iter()
                .map(thread_match),
        );
    }
    if wanted(NameKind::Group) {
        let names = AgentGroups::new(store).list_any_project().await?;
        identities.extend(
            names
                .iter()
                .map(|name| named_by_itself(NameKind::Group, name)),
        );
    }
    if wanted(NameKind::Topic) {
        let names = Topics::new(store).list_all().await?;
        identities.extend(
            names
                .iter()
                .map(|name| named_by_itself(NameKind::Topic, name)),
        );
    }
    Ok(LocalIdentityList { identities })
}

/// Paired devices, linked computers and guests see only granted resources. The Gateway decides
/// those, so this lookup refuses them instead of telling them more than they may see.
fn require_visible_directory(caller: &Caller) -> Result<(), NexusError> {
    if matches!(
        caller.access.as_deref(),
        Some("device" | "peer" | "peer:owner" | "guest")
    ) {
        return Err(NexusError::Forbidden(
            "the identity directory is not available to paired devices, linked computers or guests"
                .into(),
        ));
    }
    Ok(())
}

/// The one owner of this computer. None or several is an error, never a pick.
async fn owner(store: &Store) -> Result<AgentRow, NexusError> {
    let mut owners = Agents::new(store).list_human_owners().await?;
    match owners.len() {
        0 => Err(NexusError::NotFound(
            "this computer has no operator identity".into(),
        )),
        1 => Ok(owners.remove(0)),
        count => Err(NexusError::Conflict(format!(
            "this computer has {count} operator identities"
        ))),
    }
}

/// The identity bound to the caller's verified credential. A name is never evidence.
async fn caller_identity(store: &Store, caller: &Caller) -> Result<AgentRow, NexusError> {
    if let Some(agent_id) = caller.agent_id.as_ref() {
        return Agents::new(store)
            .find_by_id(&agent_id.0)
            .await?
            .ok_or_else(|| NexusError::NotFound("the caller's identity is not registered".into()));
    }
    if crate::service::is_human_owner_caller(caller) {
        return owner(store).await;
    }
    Err(NexusError::NotFound(
        "this login has no durable Nexus identity".into(),
    ))
}

fn check_length(value: &str) -> Result<(), NexusError> {
    if value.trim().is_empty()
        || value.len() > MAX_NAME_BYTES
        || value.chars().any(char::is_control)
    {
        return Err(NexusError::Invalid(format!(
            "a name or ID must be 1 to {MAX_NAME_BYTES} bytes without control characters"
        )));
    }
    Ok(())
}

/// The active identity that owns this ID. A group or topic is its own ID, but only when that kind
/// is asked for: otherwise a stale agent ID could land on a topic of the same spelling.
async fn find_by_id(
    store: &Store,
    id: &str,
    kind: Option<NameKind>,
) -> Result<Option<LocalNameMatch>, NexusError> {
    match kind {
        Some(NameKind::Group) => {
            let exists = AgentGroups::new(store).exists_any_project(id).await?;
            return Ok(exists.then(|| named_by_itself(NameKind::Group, id)));
        }
        Some(NameKind::Topic) => {
            let exists = Topics::new(store).exists(id).await?;
            return Ok(exists.then(|| named_by_itself(NameKind::Topic, id)));
        }
        _ => {}
    }
    let found = match Agents::new(store).find_by_id(id).await? {
        Some(row) if is_living(store, &row).await? => Some(identity_match(row)),
        Some(_) => None,
        None => Threads::new(store)
            .find_active_by_id(&ThreadId(id.to_string()))
            .await?
            .map(thread_match),
    };
    Ok(found.filter(|found| kind.is_none_or(|kind| kind == found.kind)))
}

async fn resolve_name(
    store: &Store,
    name: &str,
    kind: Option<NameKind>,
) -> Result<LocalNameMatches, NexusError> {
    check_length(name)?;
    // An ID stands for itself, whatever else took its spelling as a name.
    if let Some(found) = find_by_id(store, name, kind).await? {
        return Ok(LocalNameMatches {
            matches: vec![found],
            exact_id: true,
        });
    }

    let agents = Agents::new(store);
    let mut identities = agents.find_all_by_name(name).await?;
    // "operator" addresses the owner under any display name, exactly as a direct message does.
    if is_local_operator_name(name) {
        identities.extend(agents.list_human_owners().await?);
    }
    let mut matches: Vec<LocalNameMatch> = Vec::new();
    for row in identities {
        if !matches.iter().any(|seen| seen.id == row.agent_id) && is_living(store, &row).await? {
            matches.push(identity_match(row));
        }
    }
    matches.extend(
        Threads::new(store)
            .find_active_any_by_name(name)
            .await?
            .map(thread_match),
    );
    if AgentGroups::new(store).exists_any_project(name).await? {
        matches.push(named_by_itself(NameKind::Group, name));
    }
    if Topics::new(store).exists(name).await? {
        matches.push(named_by_itself(NameKind::Topic, name));
    }
    matches.retain(|found| kind.is_none_or(|kind| kind == found.kind));
    Ok(LocalNameMatches {
        matches,
        exact_id: false,
    })
}

/// Whether an identity still exists for others. Stopped and offline ones do; disabled, archived and
/// dead-marked ones do not. The dead mark is never cleared, so a running agent outweighs it.
async fn is_living(store: &Store, row: &AgentRow) -> Result<bool, NexusError> {
    if row.disabled_at.is_some() {
        return Ok(false);
    }
    let archived = SessionBindings::new(store)
        .get(&row.agent_id)
        .await?
        .is_some_and(|binding| binding.status == SessionBindingStatus::Archived);
    if archived {
        return Ok(false);
    }
    let (lifecycle, _) = Agents::new(store).lifecycle_for_id(&row.agent_id).await?;
    Ok(lifecycle.as_deref() != Some("dead")
        || AgentRuntimes::new(store)
            .active_for_agent(&row.agent_id)
            .await?
            .is_some())
}

fn identity_kind(agent_id: &str) -> NameKind {
    if agent_id.starts_with("h_") {
        NameKind::Person
    } else {
        NameKind::Agent
    }
}

fn identity_match(row: AgentRow) -> LocalNameMatch {
    let kind = identity_kind(&row.agent_id);
    LocalNameMatch {
        name: row.name.unwrap_or_else(|| match kind {
            NameKind::Person => "operator".to_string(),
            _ => row.agent_id.clone(),
        }),
        kind,
        id: row.agent_id,
    }
}

fn thread_match(row: nexus_store::repos::threads::ThreadRow) -> LocalNameMatch {
    LocalNameMatch {
        id: row.thread_id.0,
        kind: NameKind::Thread,
        name: row.name,
    }
}

fn named_by_itself(kind: NameKind, name: &str) -> LocalNameMatch {
    LocalNameMatch {
        id: name.to_string(),
        kind,
        name: name.to_string(),
    }
}
