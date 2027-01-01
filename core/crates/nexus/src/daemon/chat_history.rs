//! A stamped turn belongs to one recorder. The ownership row also orders the
//! source changes, independently of wall clocks, process boots and reader state.
use libsql::params;
use nexus_common::NexusError;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_store::Store;
use serde_json::Value;
use std::path::Path;

fn error(e: impl std::fmt::Display) -> NexusError {
    NexusError::Store(format!("chat history: {e}"))
}

fn plain(home: &Path, recorder_attached: bool) -> Result<bool, NexusError> {
    // An installed reader can serve archives while no writer is connected.
    if !recorder_attached {
        return Ok(true);
    }
    let text = match std::fs::read_to_string(home.join("nexus.toml")) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(error(e)),
    };
    let settings: toml::Value = toml::from_str(&text).map_err(error)?;
    if let Some(enabled) = settings.get("recording").and_then(|s| s.get("enabled")) {
        if !enabled
            .as_bool()
            .ok_or_else(|| error("invalid recording.enabled"))?
        {
            return Ok(true);
        }
    }
    Ok(std::env::var("NEXUS_RECORDING_ENABLED").is_ok_and(|s| s.trim() == "0"))
}

pub(super) struct OpenTurn {
    pub id: String,
    pub producer: Option<String>,
    pub client: Option<String>,
    pub next: u64,
    pub clients: Vec<String>,
    pub incomplete: bool,
}

pub(super) async fn resume(
    store: &Store,
    session: &str,
    helper: &str,
) -> Result<Option<OpenTurn>, NexusError> {
    let mut rows = store.identity_conn().query(
        "SELECT turn_id,producer,client,(SELECT MAX(seq) FROM chat_plain_pieces WHERE turn_position=position),position,incomplete
         FROM chat_turn_owners WHERE session_id=? AND helper_id=? AND owner='sqlite'
         AND finished IS NULL ORDER BY position DESC LIMIT 1",params![session,helper]).await.map_err(error)?;
    let Some(row) = rows.next().await.map_err(error)? else {
        return Ok(None);
    };
    let mut inputs=store.identity_conn().query("SELECT data FROM chat_plain_pieces WHERE turn_position=? AND kind='user_input' ORDER BY seq",
        params![row.get::<i64>(4).map_err(error)?]).await.map_err(error)?;
    let mut clients = Vec::new();
    while let Some(input) = inputs.next().await.map_err(error)? {
        let data: Value =
            serde_json::from_str(&input.get::<String>(0).map_err(error)?).map_err(error)?;
        if let Some(cid) = data["clientMessageId"]
            .as_str()
            .or_else(|| data["client_message_id"].as_str())
        {
            if !clients.iter().any(|c| c == cid) {
                clients.push(cid.to_owned());
            }
            if clients.len() == 32 {
                break;
            }
        }
    }
    Ok(Some(OpenTurn {
        clients,
        incomplete: row.get::<i64>(5).map_err(error)? != 0,
        id: row.get(0).map_err(error)?,
        producer: row.get(1).map_err(error)?,
        client: row.get(2).map_err(error)?,
        next: row.get::<i64>(3).map_err(error)? as u64 + 1,
    }))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Destination {
    Pact,
    Plain,
    /// Turn was durably committed to local plain SQLite (`chat_plain_pieces`) with `incomplete=1`
    /// (for example truncated upstream response or dropped flag). Terminal for spool ACK, never
    /// certified as complete.
    PlainIncomplete,
    /// Write failed / could not be durably committed (caller must withhold ACK and retry).
    Incomplete,
    /// Another durable turn (`turn_id`) already owns this `clientMessageId` or model `toolCallId`
    /// inside the serialized SQLite write transaction (atomic cross-path dedup between native and
    /// proxy writers). Caller must skip emitting to PACT/plain and skip duplicate receipts.
    AlreadyOwnedByPeer,
}

pub(super) fn tool_id(data: &Value) -> Option<&str> {
    ["toolCallId", "tool_call_id", "id"]
        .iter()
        .find_map(|k| data[*k].as_str().map(str::trim).filter(|s| !s.is_empty()))
}

/// Consult the durable mapping under the lane lock before minting a new turn.
pub(super) async fn sealed_tool(
    store: &Store,
    sid: &str,
    helper: &str,
    data: &Value,
) -> Result<Option<String>, NexusError> {
    let Some(tool) = tool_id(data) else {
        return Ok(None);
    };
    let row=store.identity_conn().query("SELECT t.turn_id FROM chat_tool_owners o JOIN chat_turn_owners t
        ON t.position=o.turn_position WHERE o.session_id=? AND o.helper_id=? AND o.tool_id=? AND t.finished IS NOT NULL",
        params![sid,helper,tool]).await.map_err(error)?.next().await.map_err(error)?;
    row.map(|r| r.get::<String>(0).map_err(error)).transpose()
}

/// Completion state of one exact proxy-owned PACT turn (`owner = 'pact'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TurnCompletionState {
    Completed,
    Open,
    Missing,
}

/// Inspect the completion state of one exact proxy-owned PACT turn by
/// `(session_id, helper_id, turn_id)`. Requires `finished IS NOT NULL AND incomplete = 0`
/// (PACT's durable acknowledgement) before reporting `Completed`.
pub(crate) async fn seen_turn_completion_state(
    store: &Store,
    session_id: &str,
    helper_id: &str,
    turn_id: &str,
) -> Result<TurnCompletionState, NexusError> {
    let tid = turn_id.trim();
    if tid.is_empty() {
        return Ok(TurnCompletionState::Missing);
    }
    let row = store
        .identity_conn()
        .query(
            "SELECT finished, incomplete FROM chat_turn_owners
             WHERE session_id = ?1 AND helper_id = ?2 AND owner = 'pact' AND turn_id = ?3
             ORDER BY position DESC LIMIT 1",
            params![session_id, helper_id, tid],
        )
        .await
        .map_err(error)?
        .next()
        .await
        .map_err(error)?;
    match row {
        None => Ok(TurnCompletionState::Missing),
        Some(r) => {
            let finished: Option<i64> = r.get(0).map_err(error)?;
            let incomplete: i64 = r.get(1).map_err(error)?;
            if finished.is_some() && incomplete == 0 {
                Ok(TurnCompletionState::Completed)
            } else {
                Ok(TurnCompletionState::Open)
            }
        }
    }
}

/// A steer filled in by the proxy under the native owner may later
/// arrive on the native transcript. Only an actual user-input link counts.
pub(crate) async fn native_input_recorded(
    store: &Store, session: &str, helper: &str, client: &str,
) -> Result<bool, NexusError> {
    let mut rows = store.identity_conn().query(
        "SELECT 1 FROM chat_prompt_links l JOIN chat_turn_owners t ON t.position=l.turn_position
         WHERE t.session_id=?1 AND t.helper_id=?2 AND t.turn_id NOT LIKE 'seen-turn-%'
         AND l.relation='client' AND l.identifier=?3 LIMIT 1",
        params![session,helper,client],
    ).await.map_err(error)?;
    Ok(rows.next().await.map_err(error)?.is_some())
}

/// A SQLite fallback still owns its turn even though it has no PACT receipt.
pub(crate) async fn has_turn_owner(
    store: &Store,
    session_id: &str,
    helper_id: &str,
    turn_id: &str,
) -> Result<bool, NexusError> {
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT 1 FROM chat_turn_owners WHERE session_id=?1 AND helper_id=?2 AND turn_id=?3",
            params![session_id, helper_id, turn_id],
        )
        .await
        .map_err(error)?;
    Ok(rows.next().await.map_err(error)?.is_some())
}

/// Consult durable turn ownership for `(session_id, helper_id, client_message_id)` across both
/// native (`"reported"`) and proxy (`"seen"`) paths so disconnect/reconnect replays never
/// double-record the same prompt under a second `turn_id`.
pub(crate) async fn owner_turn_for_client_message(
    store: &Store,
    session_id: &str,
    helper_id: &str,
    client_message_id: &str,
) -> Result<Option<String>, NexusError> {
    let cid = client_message_id.trim();
    if cid.is_empty() {
        return Ok(None);
    }
    let row = store
        .identity_conn()
        .query(
            "SELECT t.turn_id FROM chat_turn_owners t
             WHERE t.session_id = ?1 AND t.helper_id = ?2
               AND (
                 t.client = ?3
                 OR EXISTS (
                   SELECT 1 FROM chat_prompt_links l
                   WHERE l.turn_position = t.position AND l.relation = 'client' AND l.identifier = ?3
                 )
               )
             ORDER BY t.position DESC LIMIT 1",
            params![session_id, helper_id, cid],
        )
        .await
        .map_err(error)?
        .next()
        .await
        .map_err(error)?;
    row.map(|r| r.get::<String>(0).map_err(error)).transpose()
}

/// Consult durable turn ownership for a model-native `tool_call_id` across both native
/// (`"reported"`) and proxy (`"seen"`) paths so fallback hooks cannot double what the proxy
/// already wrote (and vice versa).
pub(crate) async fn owner_turn_for_tool_call(
    store: &Store,
    session_id: &str,
    helper_id: &str,
    tool_call_id: &str,
) -> Result<Option<String>, NexusError> {
    let tid = tool_call_id.trim();
    if tid.is_empty() {
        return Ok(None);
    }
    let row = store
        .identity_conn()
        .query(
            "SELECT t.turn_id FROM chat_tool_owners o
             JOIN chat_turn_owners t ON t.position = o.turn_position
             WHERE o.session_id = ?1 AND o.helper_id = ?2 AND o.tool_id = ?3
             ORDER BY t.position DESC LIMIT 1",
            params![session_id, helper_id, tid],
        )
        .await
        .map_err(error)?
        .next()
        .await
        .map_err(error)?;
    row.map(|r| r.get::<String>(0).map_err(error)).transpose()
}

/// Look up the `clientMessageId` already durably bound to an exact `(session_id, helper_id,
/// turn_id)` row so replaying the same proxy spool after restarts or thousands of exchanges
/// reproduces byte-identical payloads for PACT per-record idempotency.
pub(crate) async fn client_message_for_turn(
    store: &Store,
    session_id: &str,
    helper_id: &str,
    turn_id: &str,
) -> Result<Option<String>, NexusError> {
    let tid = turn_id.trim();
    if tid.is_empty() {
        return Ok(None);
    }
    let row = store
        .identity_conn()
        .query(
            "SELECT client FROM chat_turn_owners
             WHERE session_id = ?1 AND helper_id = ?2 AND turn_id = ?3
             LIMIT 1",
            params![session_id, helper_id, tid],
        )
        .await
        .map_err(error)?
        .next()
        .await
        .map_err(error)?;
    Ok(row
        .and_then(|r| r.get::<Option<String>>(0).ok().flatten())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty()))
}

/// Called under the lane lock, before offering any piece to the recorder.
pub async fn record(
    store: &Store,
    session: &SessionId,
    kind: AgentUpdateKind,
    data: &Value,
    created: i64,
    hook: bool,
    premark_pact_incomplete: bool,
) -> Result<Destination, NexusError> {
    use Destination::*;
    let Some(turn) = data["turnId"].as_str() else {
        return Ok(Pact);
    };
    let late = data["lateAfterEnd"] == true || data["scopedAfterEnd"] == true;
    let seq = if late {
        0
    } else {
        data["pieceSeq"]
            .as_i64()
            .ok_or_else(|| error("unstamped chat piece"))?
    };
    let helper = data["helperId"]
        .as_str()
        .or_else(|| data["helper_id"].as_str())
        .unwrap_or("");
    let sid = session.0.as_str();
    // Unchanged PACT ownership must not take the continuity writer on each token.
    if seq>1 && !matches!(kind,AgentUpdateKind::TurnEnd|AgentUpdateKind::ToolCall|AgentUpdateKind::UserInput) && store.identity_conn().query(
        "SELECT 1 FROM chat_turn_owners WHERE session_id=? AND helper_id=? AND turn_id=? AND owner='pact'",
        params![sid,helper,turn]).await.map_err(error)?.next().await.map_err(error)?.is_some() {
        return Ok(Pact);
    }
    // A restored proxy lane can outlive its opener. Preserve the surviving
    // sequence numbers and use the same peer checks as a normal opener.
    let orphan = seq != 1
        && turn.starts_with("seen-turn-")
        && !has_turn_owner(store, sid, helper, turn).await?;
    let proposed = if seq == 1 || orphan {
        let home = store
            .identity_home()
            .ok_or_else(|| error("no identity home"))?;
        Some(if plain(home, hook)? { "sqlite" } else { "pact" })
    } else {
        None
    };
    let txn = store.begin_identity_write_txn("chat_piece").await?;
    // A proxy continuation can introduce a second input. Its link and the
    // hook's first-piece claim must serialize on this same writer.
    let client_id = data["clientMessageId"]
        .as_str()
        .or_else(|| data["client_message_id"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let is_proxy_seen = i64::from(turn.starts_with("seen-turn-"));
    if proposed.is_some() || (seq > 1 && kind == AgentUpdateKind::UserInput && is_proxy_seen == 1) {
        if let Some(cid) = client_id {
            let peer = txn
                .query(
                    "SELECT t.turn_id FROM chat_turn_owners t
                     WHERE t.session_id = ?1 AND t.helper_id = ?2 AND t.turn_id != ?3
                       AND (CASE WHEN t.turn_id LIKE 'seen-turn-%' THEN 1 ELSE 0 END) != ?5
                       AND (
                         t.client = ?4
                         OR EXISTS (
                           SELECT 1 FROM chat_prompt_links l
                           WHERE l.turn_position = t.position AND l.relation = 'client' AND l.identifier = ?4
                         )
                       )
                     LIMIT 1",
                    params![sid, helper, turn, cid, is_proxy_seen],
                )
                .await?
                .next()
                .await
                .map_err(error)?;
            if peer.is_some() {
                return Ok(AlreadyOwnedByPeer);
            }
        }
    }
    if let Some(owner) = proposed {
        let initial_incomplete = if orphan || (owner == "pact" && premark_pact_incomplete) {
            1i64
        } else {
            0i64
        };
        if kind == AgentUpdateKind::ToolCall {
            if let Some(tid) = tool_id(data) {
                let peer = txn
                    .query(
                        "SELECT t.turn_id FROM chat_tool_owners o
                         JOIN chat_turn_owners t ON t.position = o.turn_position
                         WHERE o.session_id = ?1 AND o.helper_id = ?2 AND o.tool_id = ?3 AND t.turn_id != ?4
                           AND (CASE WHEN t.turn_id LIKE 'seen-turn-%' THEN 1 ELSE 0 END) != ?5
                         LIMIT 1",
                        params![sid, helper, tid, turn, is_proxy_seen],
                    )
                    .await?
                    .next()
                    .await
                    .map_err(error)?;
                if peer.is_some() {
                    return Ok(AlreadyOwnedByPeer);
                }
            }
        }
        txn.execute("INSERT INTO chat_turn_owners(session_id,helper_id,turn_id,owner,segment,producer,client,started,incomplete)
          VALUES(?1,?2,?3,?4,COALESCE((SELECT CASE WHEN owner=?4 THEN segment END
          FROM chat_turn_owners WHERE session_id=?1 ORDER BY position DESC LIMIT 1),?3),?5,?6,?7,?8)
          ON CONFLICT(session_id,helper_id,turn_id) DO NOTHING",
          params![sid,helper,turn,owner,data["producerTurnId"].as_str(),client_id,created,initial_incomplete]).await?;
    }
    let Some(row) = txn
        .query(
            "SELECT position,owner,finished,incomplete FROM chat_turn_owners
        WHERE session_id=? AND helper_id=? AND turn_id=?",
            params![sid, helper, turn],
        )
        .await?
        .next()
        .await
        .map_err(error)?
    else {
        // Subsequent pieces of a turn whose `seq == 1` was atomically rejected as
        // `AlreadyOwnedByPeer` have no owner row; check whether a peer turn owns this turn's
        // client/tool identity or treat missing owner on seq > 1 safely.
        let is_proxy_seen: i64 = i64::from(turn.starts_with("seen-turn-"));
        if let Some(cid) = data["clientMessageId"]
            .as_str()
            .or_else(|| data["client_message_id"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if txn
                .query(
                    "SELECT 1 FROM chat_turn_owners t
                     WHERE t.session_id = ?1 AND t.helper_id = ?2 AND t.turn_id != ?3
                       AND (CASE WHEN t.turn_id LIKE 'seen-turn-%' THEN 1 ELSE 0 END) != ?5
                       AND (t.client = ?4 OR EXISTS (
                         SELECT 1 FROM chat_prompt_links l
                         WHERE l.turn_position = t.position AND l.relation = 'client' AND l.identifier = ?4
                       ))
                     LIMIT 1",
                    params![sid, helper, turn, cid, is_proxy_seen],
                )
                .await?
                .next()
                .await
                .map_err(error)?
                .is_some()
            {
                return Ok(AlreadyOwnedByPeer);
            }
        }
        return Err(error("missing turn owner"));
    };
    let pos = row.get::<i64>(0).map_err(error)?;
    let local = row.get::<String>(1).map_err(error)? == "sqlite";
    if !late && kind == AgentUpdateKind::ToolCall {
        if let Some(tool) = tool_id(data) {
            // A delayed tool update cannot steal a link reserved by a recovered turn.
            let inserted = txn.execute(
                "INSERT INTO chat_tool_owners VALUES(?,?,?,?)
                 ON CONFLICT(session_id,helper_id,tool_id) DO NOTHING",
                params![sid,helper,tool,pos],
            ).await?;
            if inserted == 0 && txn.query(
                "SELECT 1 FROM chat_tool_owners WHERE session_id=? AND helper_id=? AND tool_id=? AND turn_position!=?",
                params![sid,helper,tool,pos],
            ).await?.next().await.map_err(error)?.is_some() {
                return Ok(AlreadyOwnedByPeer);
            }
        }
    }
    if (!late || data["scopedAfterEnd"] == true) && kind == AgentUpdateKind::UserInput {
        let links = [
            ("client", &data["clientMessageId"]),
            ("client", &data["client_message_id"]),
            ("parent", &data["parentUuid"]),
            ("supersedes", &data["supersedesClientMessageId"]),
        ];
        for (relation, value) in links.into_iter().chain(
            data["supersedesClientMessageIds"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|v| ("supersedes", v)),
        ) {
            if let Some(id) = value.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                txn.execute(
                    "INSERT OR IGNORE INTO chat_prompt_links VALUES(?,?,?)",
                    params![pos, relation, id],
                )
                .await?;
            }
        }
    }
    let flagged = ["incomplete", "incompleteContinuation", "dropped"]
        .iter()
        .any(|k| data[*k] == true);
    let incomplete = row.get::<i64>(3).map_err(error)? != 0 || flagged;
    if flagged {
        txn.execute(
            "UPDATE chat_turn_owners SET incomplete=1 WHERE position=?",
            params![pos],
        )
        .await?;
    }
    if late && local {
        txn.execute("INSERT INTO chat_plain_pieces SELECT ?1,COALESCE(MAX(seq),0)+1,?2,?3,?4 FROM chat_plain_pieces WHERE turn_position=?1",
            params![pos,serde_json::to_value(kind).map_err(error)?.as_str().unwrap_or_default(),data.to_string(),created]).await?;
    } else if !late {
        let already_finished = row.get::<Option<i64>>(2).map_err(error)?.is_some();
        if local {
            let name = serde_json::to_value(kind).map_err(error)?;
            let kind_str = name.as_str().ok_or_else(|| error("invalid kind"))?;
            let data_str = data.to_string();
            let existing = txn
                .query(
                    "SELECT kind, data FROM chat_plain_pieces WHERE turn_position=?1 AND seq=?2",
                    params![pos, seq],
                )
                .await?
                .next()
                .await
                .map_err(error)?;
            let is_identical_replay = if let Some(ex_row) = existing {
                let ex_kind: String = ex_row.get(0).map_err(error)?;
                let ex_data: String = ex_row.get(1).map_err(error)?;
                if ex_kind != kind_str || ex_data != data_str {
                    return Err(error("conflicting replay piece at existing plain seq"));
                }
                true
            } else {
                false
            };

            if !already_finished {
                if kind == AgentUpdateKind::TurnEnd && !incomplete {
                    let prior = txn
                        .query(
                            "SELECT COUNT(*) FROM chat_plain_pieces WHERE turn_position=?",
                            params![pos],
                        )
                        .await?
                        .next()
                        .await
                        .map_err(error)?
                        .ok_or_else(|| error("missing pieces"))?
                        .get::<i64>(0)
                        .map_err(error)?;
                    let expected_prior = if is_identical_replay { seq } else { seq - 1 };
                    if prior != expected_prior || data["pieceCount"].as_i64() != Some(seq) {
                        return Err(error("cannot finalize incomplete plain turn"));
                    }
                }
                if !is_identical_replay {
                    txn.execute(
                        "INSERT INTO chat_plain_pieces VALUES(?,?,?,?,?)",
                        params![pos, seq, kind_str, data_str, created],
                    )
                    .await?;
                }
                if kind == AgentUpdateKind::TurnEnd {
                    txn.execute(
                        "UPDATE chat_turn_owners SET finished=? WHERE position=?",
                        params![created, pos],
                    )
                    .await?;
                }
            }
        } else if !already_finished && kind == AgentUpdateKind::TurnEnd {
            txn.execute(
                "UPDATE chat_turn_owners SET finished=? WHERE position=?",
                params![created, pos],
            )
            .await?;
        }
    }
    txn.commit().await?;
    Ok(if !local {
        Pact
    } else if incomplete {
        PlainIncomplete
    } else {
        Plain
    })
}

/// Clear `chat_turn_owners.incomplete = 0` for a daemon-owned PACT turn only after the durable
/// way-station spool has verified full `1..=pieceCount` acknowledgement from `hook-runner`.
pub(crate) async fn settle_pact_turn_complete(
    store: &Store,
    session_id: &str,
    helper_id: &str,
    turn_id: &str,
    finished_at: i64,
) -> Result<(), NexusError> {
    if !store.has_split_authority() {
        return Ok(());
    }
    let txn = store.begin_identity_write_txn("chat_pact_settle").await?;
    txn.execute(
        "UPDATE chat_turn_owners
         SET finished = COALESCE(finished, ?1), incomplete = 0
         WHERE session_id = ?2 AND helper_id = ?3 AND turn_id = ?4 AND owner = 'pact'",
        params![finished_at, session_id, helper_id, turn_id],
    )
    .await?;
    txn.commit().await?;
    Ok(())
}

use super::pact_history::{
    fetch_pact_turns_page, is_recorder_unavailable_error, resolve_pact_reader_config_with_active,
    PactPageCursor, SeamContext,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use nexus_contracts::{codes, RpcError};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Serialize, Deserialize, Default)]
struct Cursor {
    session: String,
    before: Option<i64>,
    pact: Option<PactPageCursor>,
    archive: bool,
    pact_exhausted: bool,
}

pub(super) struct Page {
    pub source: String,
    pub segment: String,
    pub turns: Vec<Value>,
    pub next: Option<String>,
    pub history_source: &'static str,
    pub history_source_reason: Option<String>,
}

fn unavailable(reason: impl std::fmt::Display) -> RpcError {
    RpcError {
        code: codes::INTERNAL_ERROR,
        message: format!("Chat history unavailable: {reason}"),
        data: None,
    }
}

fn boundary() -> RpcError {
    RpcError {
        code: codes::INTERNAL_ERROR,
        message: "PACT history unavailable: check the recorder and recording folder.".into(),
        data: Some(
            json!({"reason":"recording_segment_unavailable","recordingSourceVersion":1,"recordingSource":"pact"}),
        ),
    }
}

// Embedded libSQL rows refer to the current statement. Own the values before
// advancing the query or awaiting another read.
struct SavedTurn {
    position: i64,
    source: String,
    segment: String,
    id: String,
    helper: String,
    started: i64,
    finished: i64,
    incomplete: bool,
}

impl SavedTurn {
    fn read(row: &libsql::Row) -> Result<Self, RpcError> {
        Ok(Self {
            position: row.get(0).map_err(unavailable)?,
            source: row.get(1).map_err(unavailable)?,
            segment: row.get(2).map_err(unavailable)?,
            id: row.get(3).map_err(unavailable)?,
            helper: row.get(4).map_err(unavailable)?,
            started: row.get(5).map_err(unavailable)?,
            finished: row.get(6).map_err(unavailable)?,
            incomplete: row.get::<i64>(7).map_err(unavailable)? != 0,
        })
    }
}

async fn read_plain(
    store: &Store,
    sid: &str,
    row: &SavedTurn,
    truncate: bool,
) -> Result<Value, RpcError> {
    let pos = row.position;
    let mut rows=store.identity_conn().query(
        "SELECT seq,kind,data,created FROM chat_plain_pieces WHERE turn_position=? ORDER BY seq",
        params![pos]).await.map_err(unavailable)?;
    let mut events = Vec::new();
    while let Some(piece) = rows.next().await.map_err(unavailable)? {
        let seq = piece.get::<i64>(0).map_err(unavailable)?;
        if seq != events.len() as i64 + 1 {
            return Err(unavailable("incomplete turn"));
        }
        events.push(nexus_store::repos::StreamEventRow {
            id: seq,
            session_id: sid.into(),
            kind: piece.get(1).map_err(unavailable)?,
            data: piece.get(2).map_err(unavailable)?,
            created_at: piece.get(3).map_err(unavailable)?,
        });
    }
    super::agent_session_materializer::plain_turn(
        &row.id,
        &row.helper,
        row.started,
        row.finished,
        row.incomplete,
        &events,
        |block, id| {
            super::session_views::normalize_history_block(block, id, !row.incomplete, truncate)
        },
    )
    .map_err(unavailable)
}

// Legacy archive turns have no ownership row. Use the same replacement
// rules as chat_active_turns, with scope taken from each original user block.
async fn legacy_replaced(store: &Store, sid: &str, turn: &Value) -> Result<bool, RpcError> {
    let prompts = turn["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message["role"] == "user")
        .flat_map(|message| message["blocks"].as_array().into_iter().flatten());
    for prompt in prompts {
        let client = prompt["clientMessageId"].as_str();
        let parent = prompt["parentUuid"].as_str();
        if client.is_none() && parent.is_none() {
            continue;
        }
        let helper = prompt["helperId"].as_str().unwrap_or("");
        let mut matches = store.identity_conn().query(
            "SELECT 1 FROM chat_prompt_links l JOIN chat_turn_owners t ON t.position=l.turn_position
             WHERE t.session_id=?1 AND t.helper_id=?2 AND t.finished IS NOT NULL
               AND ((l.relation='supersedes' AND l.identifier=?3)
                 OR (l.relation='parent' AND l.identifier=?4)) LIMIT 1",
            params![sid, helper, client, parent],
        ).await.map_err(unavailable)?;
        if matches.next().await.map_err(unavailable)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The cursor advances one source at a time. A plain page never opens PACT.
#[allow(clippy::too_many_arguments)]
pub(super) async fn page(
    store: &Store,
    home: &Path,
    active_binding: Option<(Option<std::path::PathBuf>, super::pact_recorder::ReadGrantIssuer)>,
    active_hooks_root: Option<std::path::PathBuf>,
    sid: &str,
    aid: Option<&str>,
    before: Option<&str>,
    limit: usize,
) -> Result<Option<Page>, RpcError> {
    if !store.has_split_authority() {
        return Ok(None);
    }
    let invalid = || RpcError {
        code: codes::INVALID_PARAMS,
        message: "invalid history segment cursor".into(),
        data: None,
    };
    let mut cursor = match before {
        Some(s) if s.starts_with("chat:") && s.len() <= 65536 => {
            let c: Cursor =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(&s[5..]).map_err(|_| invalid())?)
                    .map_err(|_| invalid())?;
            if c.session != sid {
                return Err(invalid());
            }
            c
        }
        Some(_) => return Ok(None),
        None => Cursor {
            session: sid.into(),
            ..Default::default()
        },
    };
    let conn = store.identity_conn();
    if before.is_none()
        && conn
            .query(
                "SELECT 1 FROM chat_turn_owners WHERE session_id=? AND owner='sqlite' LIMIT 1",
                params![sid],
            )
            .await
            .map_err(unavailable)?
            .next()
            .await
            .map_err(unavailable)?
            .is_none()
    {
        return Ok(None);
    }
    let mut rows = conn
        .query(
            "SELECT position,owner,segment,turn_id,helper_id,started,finished,incomplete
        FROM chat_active_turns WHERE session_id=?1 AND position<?2
        ORDER BY position DESC LIMIT ?3",
            params![sid, cursor.before.unwrap_or(i64::MAX), limit as i64 + 1],
        )
        .await
        .map_err(unavailable)?;
    let mut batch = Vec::new();
    while let Some(row) = rows.next().await.map_err(unavailable)? {
        batch.push(SavedTurn::read(&row)?);
    }
    let (mut source, mut segment) = if let Some(first) = batch.first() {
        (first.source.clone(), first.segment.clone())
    } else if cursor.archive {
        ("pact".into(), "archive".into())
    } else if before.is_some() {
        return Err(invalid());
    } else {
        let mut rows=conn.query("SELECT segment FROM chat_turn_owners WHERE session_id=? AND owner='sqlite' ORDER BY position DESC LIMIT 1",params![sid]).await.map_err(unavailable)?;
        let Some(open) = rows.next().await.map_err(unavailable)? else {
            return Ok(None);
        };
        ("sqlite".into(), open.get(0).map_err(unavailable)?)
    };
    let mut turns = Vec::new();
    let mut more = false;
    let mut history_source: &'static str = if source == "sqlite" { "plain" } else { "recorder" };
    let mut history_source_reason: Option<String> = None;
    if source == "sqlite" {
        for row in &batch {
            if turns.len() == limit || row.segment != segment {
                more = true;
                break;
            }
            turns.push(read_plain(store, sid, row, true).await?);
            cursor.before = Some(row.position);
        }
        if !more
            && !cursor.pact_exhausted
            && (cursor.pact.is_some()
                || active_hooks_root.is_some()
                || home.join("recordings/hooks").exists()
                || super::pact_history::configured_root(home).map_or(true, |p| p.is_some()))
        {
            if cursor.before.is_none() {
                cursor.before = Some(0);
            }
            cursor.archive = true;
            more = true;
        }
    } else {
        let fallback_plain = |reason: &str| -> Result<(Option<String>, &'static str), RpcError> {
            Ok((Some(reason.to_string()), "plain"))
        };
        let cfg_res = resolve_pact_reader_config_with_active(home, active_binding, active_hooks_root);
        let cfg_opt = match cfg_res {
            Ok(Some(c)) => Ok(Some(c)),
            Ok(None) => {
                let (r, hs) = fallback_plain("recorder_not_installed")?;
                history_source_reason = r;
                history_source = hs;
                Ok(None)
            }
            Err(err) => {
                if let Some(reason) = is_recorder_unavailable_error(&err) {
                    let (r, hs) = fallback_plain(reason)?;
                    history_source_reason = r;
                    history_source = hs;
                    Ok(None)
                } else {
                    Err(boundary())
                }
            }
        }?;
        if let Some(cfg) = cfg_opt {
            let aid = aid.ok_or_else(boundary)?;
            // Ownership positions, not a count of PACT rows, delimit an interval.
            // Rewinds can remove multiple turns. A cursor issued while PACT was
            // offline must also skip newer commits when the archive returns.
            let ceiling = cursor.before.unwrap_or(i64::MAX);
            let lower = conn
                .query(
                    "SELECT max(position) FROM chat_active_turns WHERE session_id=? AND owner='sqlite'
            AND finished IS NOT NULL AND position<?",
                    params![sid, ceiling],
                )
                .await
                .map_err(unavailable)?
                .next()
                .await
                .map_err(unavailable)?
                .ok_or_else(boundary)?
                .get::<Option<i64>>(0)
                .map_err(unavailable)?;
            let mut reached_boundary = cursor.pact_exhausted;
            let mut hit_sliced_turn = false;
            let mut fell_back_to_plain = false;
            for _ in 0..32 {
                if reached_boundary {
                    break;
                }
                let page = match fetch_pact_turns_page(
                    &cfg,
                    aid,
                    sid,
                    limit.max(20),
                    cursor.pact.as_ref(),
                    &SeamContext::default(),
                )
                .await
                {
                    Ok(p) => p,
                    Err(err) => {
                        if let Some(reason) = is_recorder_unavailable_error(&err) {
                            history_source = "plain";
                            history_source_reason = Some(reason.to_string());
                            fell_back_to_plain = true;
                            break;
                        }
                        return Err(boundary());
                    }
                };
                for item in page.turn_items {
                    let id = item
                        .canonical_turn_id
                        .as_deref()
                        .or_else(|| item.turn_json["turnId"].as_str())
                        .unwrap_or("");
                    let mut owners=conn.query("SELECT position,owner FROM chat_turn_owners WHERE session_id=? AND turn_id=?",
                        params![sid,id]).await.map_err(unavailable)?;
                    let position = if let Some(row) = owners.next().await.map_err(unavailable)? {
                        if row.get::<String>(1).map_err(unavailable)? != "pact" {
                            continue;
                        }
                        row.get::<i64>(0).map_err(unavailable)?
                    } else {
                        0
                    }; // The archive can predate the ownership index.
                    if position != 0 && position >= ceiling {
                        continue;
                    }
                    if lower.is_some_and(|n| position < n) {
                        reached_boundary = true;
                        break;
                    }
                    // A hidden PACT turn can have been replaced by a plain prompt.
                    if position > 0 {
                        if conn
                            .query(
                                "SELECT 1 FROM chat_active_turns WHERE position=?",
                                params![position],
                            )
                            .await
                            .map_err(unavailable)?
                            .next()
                            .await
                            .map_err(unavailable)?
                            .is_none()
                        {
                            continue;
                        }
                    } else if legacy_replaced(store, sid, &item.turn_json).await? {
                        continue;
                    }
                    if turns.len() == limit {
                        break;
                    }
                    let is_sliced = item.continues_before;
                    cursor.pact = item.before_cursor;
                    turns.push(item.turn_json);
                    if is_sliced {
                        hit_sliced_turn = true;
                        break;
                    }
                    // A full page can end exactly on the source boundary. Commit that
                    // transition now so the next read does not depend on PACT.
                    if turns.len()==limit && lower.is_some() && conn.query(
                        "SELECT 1 FROM chat_active_turns WHERE session_id=? AND position>? AND position<? LIMIT 1",
                        params![sid,lower,position]).await.map_err(unavailable)?.next().await.map_err(unavailable)?.is_none(){
                        cursor.pact_exhausted=!item.has_older;
                        reached_boundary=true;
                        break;
                    }
                    if turns.len() == limit && !item.has_older {
                        cursor.pact_exhausted = true;
                        reached_boundary = cursor.pact_exhausted;
                        break;
                    }
                }
                if reached_boundary || hit_sliced_turn || turns.len() == limit {
                    break;
                }
                cursor.pact = page.next_cursor;
                cursor.pact_exhausted = !page.has_more;
                reached_boundary = cursor.pact_exhausted;
                if !reached_boundary && cursor.pact.is_none() {
                    return Err(boundary());
                }
            }
            if fell_back_to_plain {
                source = "sqlite".into();
                segment = "plain".into();
                turns.clear();
                let mut plain_rows = conn
                    .query(
                        "SELECT position,owner,segment,turn_id,helper_id,started,finished,incomplete
                         FROM chat_active_turns
                         WHERE session_id=?1 AND owner='sqlite' AND position<?2
                         ORDER BY position DESC LIMIT ?3",
                        params![sid, ceiling, limit as i64 + 1],
                    )
                    .await
                    .map_err(unavailable)?;
                let mut plain_batch = Vec::new();
                while let Some(row) = plain_rows.next().await.map_err(unavailable)? {
                    plain_batch.push(SavedTurn::read(&row)?);
                }
                if let Some(first_plain) = plain_batch.first() {
                    segment = first_plain.segment.clone();
                }
                for row in &plain_batch {
                    if turns.len() == limit {
                        more = true;
                        break;
                    }
                    turns.push(read_plain(store, sid, row, true).await?);
                    cursor.before = Some(row.position);
                }
                if before.is_some() && turns.is_empty() {
                    return Err(boundary());
                }
                cursor.archive = false;
                cursor.pact = None;
            } else if reached_boundary {
                more = lower.is_some();
                cursor.before = lower.map(|pos| pos + 1);
                cursor.archive = false;
            } else {
                if cursor.pact.is_none() {
                    return Err(boundary());
                }
                more = true;
            }
        } else {
            // Recorder plugin disabled or not installed: serve plain SQLite turns immediately.
            let ceiling = cursor.before.unwrap_or(i64::MAX);
            source = "sqlite".into();
            segment = "plain".into();
            let mut plain_rows = conn
                .query(
                    "SELECT position,owner,segment,turn_id,helper_id,started,finished,incomplete
                     FROM chat_active_turns
                     WHERE session_id=?1 AND owner='sqlite' AND position<?2
                     ORDER BY position DESC LIMIT ?3",
                    params![sid, ceiling, limit as i64 + 1],
                )
                .await
                .map_err(unavailable)?;
            let mut plain_batch = Vec::new();
            while let Some(row) = plain_rows.next().await.map_err(unavailable)? {
                plain_batch.push(SavedTurn::read(&row)?);
            }
            if let Some(first_plain) = plain_batch.first() {
                segment = first_plain.segment.clone();
            }
            for row in &plain_batch {
                if turns.len() == limit {
                    more = true;
                    break;
                }
                turns.push(read_plain(store, sid, row, true).await?);
                cursor.before = Some(row.position);
            }
            if before.is_some() && turns.is_empty() {
                return Err(boundary());
            }
            cursor.archive = false;
            cursor.pact = None;
        }
    }
    let next = if more {
        if let Some(p) = cursor.pact.as_mut() {
            p.trim_to_json_budget(32768);
        }
        Some(format!(
            "chat:{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).map_err(unavailable)?)
        ))
    } else {
        None
    };
    Ok(Some(Page {
        source,
        segment,
        turns,
        next,
        history_source,
        history_source_reason,
    }))
}

pub(super) async fn block(store: &Store, sid: &str, id: &str) -> Result<Value, RpcError> {
    let missing = || RpcError {
        code: codes::NOT_FOUND,
        message: "plain history block not found".into(),
        data: None,
    };
    let turn = id.split(':').nth(1).ok_or_else(missing)?;
    let row=store.identity_conn().query("SELECT position,owner,segment,turn_id,helper_id,started,finished,incomplete
        FROM chat_turn_owners WHERE session_id=? AND turn_id=? AND owner='sqlite' AND finished IS NOT NULL",
        params![sid,turn]).await.map_err(unavailable)?.next().await.map_err(unavailable)?.ok_or_else(missing)?;
    let value = read_plain(store, sid, &SavedTurn::read(&row)?, false).await?;
    value["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|m| m["blocks"].as_array().into_iter().flatten())
        .find(|b| b["blockId"] == id)
        .cloned()
        .ok_or_else(missing)
}

pub(super) async fn receipt(
    store: &Store,
    sid: &str,
    helper: &str,
    turn: &str,
) -> Result<Option<Value>, RpcError> {
    let mut rows=store.identity_conn().query(
        "SELECT finished,COUNT(*),incomplete FROM chat_turn_owners JOIN chat_plain_pieces ON position=turn_position
         WHERE session_id=? AND helper_id=? AND turn_id=? AND owner='sqlite' AND json_extract(data,'$.pieceSeq') IS NOT NULL GROUP BY position",
        params![sid,helper,turn]).await.map_err(unavailable)?;
    let Some(row) = rows.next().await.map_err(unavailable)? else {
        return Ok(None);
    };
    let at = row.get::<Option<i64>>(0).map_err(unavailable)?;
    let incomplete = row.get::<i64>(2).map_err(unavailable)? != 0;
    let saved = at.is_some() && !incomplete;
    let n = row.get::<i64>(1).map_err(unavailable)?;
    Ok(Some(
        json!({"source":"sqlite","recordingSourceVersion":1,"sessionId":sid,"turnId":turn,
        "helperId":if helper.is_empty(){None}else{Some(helper)},"saved":saved,
        "status":if saved{"saved"}else if incomplete{"incomplete"}else{"unknown"},
        "reason":if saved{"complete_1_to_n"}else if incomplete{"marked_incomplete"}else{"not_finalized"},
        "expectedPieces":at.map(|_|n),"recordedPieces":n,"missingPieces":[],
        "contiguousFinishedStep":null,"finalizedAt":at}),
    ))
}

#[cfg(test)]
mod completion_state_tests {
    use super::{seen_turn_completion_state, TurnCompletionState};
    use nexus_store::DaemonStore;

    #[tokio::test]
    async fn rapid_turn_a_closed_does_not_flag_turn_b_open() {
        let dir = tempfile::tempdir().unwrap();
        let daemon = DaemonStore::open_with_transport(
            &dir.path().join("nexus.db").to_string_lossy(),
            &dir.path().join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = daemon.compatibility_store();
        store
            .identity_conn()
            .execute(
                "INSERT INTO chat_turn_owners(session_id,helper_id,turn_id,owner,segment,producer,client,started,finished,incomplete)
                 VALUES ('s_ab','', 'seen-turn-a', 'pact', 0, 'seen', 'cm_a', 1000, 1005, 0),
                        ('s_ab','', 'seen-turn-unacked', 'pact', 1, 'seen', 'cm_u', 1005, 1006, 1),
                        ('s_ab','', 'seen-turn-b', 'pact', 2, 'seen', 'cm_b', 1006, NULL, 0),
                        ('s_ab','helper_x', 'seen-turn-h', 'pact', 3, 'seen', 'cm_h', 1007, 1008, 0)",
                (),
            )
            .await
            .unwrap();

        assert_eq!(
            seen_turn_completion_state(&store, "s_ab", "", "seen-turn-a")
                .await
                .unwrap(),
            TurnCompletionState::Completed
        );
        // `finished IS NOT NULL` while `incomplete = 1` (before durable PACT ack) MUST stay Open.
        assert_eq!(
            seen_turn_completion_state(&store, "s_ab", "", "seen-turn-unacked")
                .await
                .unwrap(),
            TurnCompletionState::Open
        );
        assert_eq!(
            seen_turn_completion_state(&store, "s_ab", "", "seen-turn-b")
                .await
                .unwrap(),
            TurnCompletionState::Open
        );
        // Exact helper_id isolation.
        assert_eq!(
            seen_turn_completion_state(&store, "s_ab", "", "seen-turn-h")
                .await
                .unwrap(),
            TurnCompletionState::Missing
        );
        assert_eq!(
            seen_turn_completion_state(&store, "s_ab", "helper_x", "seen-turn-h")
                .await
                .unwrap(),
            TurnCompletionState::Completed
        );
        assert_eq!(
            seen_turn_completion_state(&store, "s_ab", "", "seen-turn-missing")
                .await
                .unwrap(),
            TurnCompletionState::Missing
        );
    }
}
