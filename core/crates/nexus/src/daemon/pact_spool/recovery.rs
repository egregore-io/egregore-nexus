//! Join a suppressed native turn to acknowledged and queued proxy pieces. All
//! decisions about the suffix and the change of writer share one spool transaction.
use super::*;
use crate::daemon::chat_history::{self, TurnCompletionState};
use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus_contracts::AgentUpdateKind as Kind;
use nexus_contracts::SessionId;
use nexus_store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

use chat_history::tool_id as tool;

pub(super) fn identity(kind: Kind, data: &Value) -> String {
    match kind {
        Kind::UserInput => "input".into(),
        Kind::TurnEnd => "end".into(),
        Kind::ToolCall => {
            let status = match data["status"].as_str() {
                Some("completed") => "completed",
                Some("failed") => "failed",
                Some("cancelled" | "canceled") => "cancelled",
                _ => "active",
            };
            format!(
                "tool:{}:{status}",
                digest(tool(data).unwrap_or_default().as_bytes())
            )
        }
        Kind::Thinking | Kind::Text => {
            let text = data["text"].as_str().unwrap_or_default();
            format!("{kind:?}:{}:{}", text.len(), digest(text.as_bytes()))
        }
        _ => format!("{kind:?}:{}", digest(data.to_string().as_bytes())),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    session_id: String,
    helper_id: String,
    turn_id: String,
    client_message_id: Option<String>,
    kind: String,
    created_at_ms: i64,
    data: Value,
}

// Keep only the evidence needed to distinguish a new suffix from a replay.
pub(super) fn reported_identity(kind: Kind, data: &Value) -> String {
    match kind {
        Kind::UserInput => format!(
            "client:{}",
            digest(
                data["clientMessageId"]
                    .as_str()
                    .unwrap_or_default()
                    .as_bytes()
            )
        ),
        Kind::ToolCall => identity(kind, data),
        _ => "other".into(),
    }
}

struct Piece {
    kind: Kind,
    data: Value,
    created: i64,
}

fn decode(
    contents: &str,
    sid: &str,
    helper: &str,
    native: &str,
) -> Option<(Vec<Piece>, Option<String>)> {
    decode_rows(contents, sid, helper, native, false)
}

fn decode_rows(
    contents: &str,
    sid: &str,
    helper: &str,
    native: &str,
    continuation: bool,
) -> Option<(Vec<Piece>, Option<String>)> {
    let mut pieces = Vec::<Piece>::new();
    let mut client = None;
    for line in contents.lines() {
        let Ok(row) = serde_json::from_str::<Row>(line) else {
            continue;
        };
        if row.session_id != sid || row.helper_id != helper || row.turn_id != native {
            continue;
        }
        let kind = match row.kind.as_str() {
            "Text" => Kind::Text,
            "Thinking" => Kind::Thinking,
            "UserInput" => Kind::UserInput,
            "TurnEnd" => Kind::TurnEnd,
            "ToolCall" => Kind::ToolCall,
            "Plan" => Kind::Plan,
            "Commands" => Kind::Commands,
            "Compaction" => Kind::Compaction,
            "DeliveryStatus" => Kind::DeliveryStatus,
            _ => return None,
        };
        // The sink consumes its private stop marker before persistence.
        // The persisted incomplete status is itself a terminal refusal.
        if kind == Kind::TurnEnd && row.data["status"] == "incomplete" {
            return None;
        }
        if continuation {
            if row.data["incompleteContinuation"] != true
                || row.data["incomplete"] == true
                || row.data["dropped"] == true
                || row.data["_syntheticStop"] == true
                || row.data["lateAfterEnd"] == true
                || row.data["scopedAfterEnd"] == true
            {
                return None;
            }
            if kind == Kind::UserInput {
                let cid = row
                    .client_message_id
                    .as_deref()
                    .filter(|v| !v.trim().is_empty())?;
                if row.data["clientMessageId"] != cid {
                    return None;
                }
            }
        } else if let Some(c) = row.client_message_id.filter(|c| !c.trim().is_empty()) {
            if client.as_ref().is_some_and(|other| other != &c) {
                return None;
            }
            client = Some(c);
        }
        let data = row.data;
        if data["lateAfterEnd"] == true || data["scopedAfterEnd"] == true {
            continue;
        }
        if data["turnId"].as_str() != Some(native)
            || data["helperId"]
                .as_str()
                .or_else(|| data["helper_id"].as_str())
                .unwrap_or("")
                != helper
            || (!continuation && has_explicit_incomplete_flag(&data))
            || (kind == Kind::ToolCall && tool(&data).is_none())
        {
            return None;
        }
        let seq = usize::try_from(data["pieceSeq"].as_u64()?).ok()?;
        if let Some(old) = pieces.get(seq.checked_sub(1)?) {
            if old.kind != kind || old.data != data {
                return None;
            }
            continue;
        }
        if seq != pieces.len() + 1 || pieces.last().is_some_and(|p| p.kind == Kind::TurnEnd) {
            return None;
        }
        pieces.push(Piece {
            kind,
            data,
            created: row.created_at_ms,
        });
    }
    let last = pieces.last()?;
    if last.kind != Kind::TurnEnd || last.data["pieceCount"].as_u64()? != pieces.len() as u64 {
        return None;
    }
    Some((pieces, client))
}

// Consume text in order, even if the two producers used different chunk boundaries.
// Equal strings at later positions are distinct output.
fn suffix(prefix: &[String], pieces: Vec<Piece>) -> Option<Vec<Piece>> {
    let unmatched = pieces;
    // The hook may report tool results in completion order even if starts
    // arrived in a different order. Match each exact tool and phase once.
    let mut counts = std::collections::HashMap::new();
    let mut terminals = std::collections::HashMap::new();
    let mut compatible = |key: &str| {
        let Some((id, status)) = key.rsplit_once(':') else {
            return false;
        };
        let Some(hash) = id.strip_prefix("tool:") else {
            return false;
        };
        if hash.len() != 64
            || !hash.bytes().all(|b| b.is_ascii_hexdigit())
            || !matches!(status, "active" | "completed" | "failed" | "cancelled")
        {
            tracing::error!("Unknown proxy tool identity shape. Backup left untouched");
            return false;
        }
        status == "active"
            || terminals
                .insert(id.to_owned(), status.to_owned())
                .is_none_or(|old| old == status)
    };
    for key in prefix.iter().filter(|key| key.starts_with("tool:")) {
        if !compatible(key) {
            return None;
        }
        *counts.entry(key.as_str()).or_insert(0usize) += 1;
    }
    let mut remaining = std::collections::VecDeque::new();
    for p in unmatched {
        if p.kind == Kind::ToolCall {
            let key = identity(p.kind, &p.data);
            if !compatible(&key) {
                return None;
            }
            if let Some(n) = counts.get_mut(key.as_str()).filter(|n| **n > 0) {
                *n -= 1;
                continue;
            }
        }
        remaining.push_back(p);
    }
    let mut unmatched = remaining;
    for key in prefix {
        if key.starts_with("tool:") {
            continue;
        }
        if key == "end" {
            return None;
        }
        if key.starts_with("Text:") || key.starts_with("Thinking:") {
            let (kind, rest) = key.split_once(':')?;
            let (len, hash) = rest.split_once(':')?;
            let len = len.parse::<usize>().ok()?;
            let mut text = String::new();
            loop {
                let mut p = unmatched.pop_front()?;
                if format!("{:?}", p.kind) != kind {
                    return None;
                }
                let chunk = p.data["text"].as_str()?;
                let take = (len - text.len()).min(chunk.len());
                text.push_str(chunk.get(..take)?);
                if take < chunk.len() {
                    let remainder = json!(&chunk[take..]);
                    p.data["text"] = remainder;
                    unmatched.push_front(p);
                }
                if text.len() == len {
                    break;
                }
            }
            if digest(text.as_bytes()) != hash {
                return None;
            }
        } else if key == "input" {
            if unmatched.front()?.kind == Kind::UserInput {
                unmatched.pop_front();
            }
        } else {
            let next = unmatched.front()?;
            if identity(next.kind, &next.data) == *key {
                unmatched.pop_front();
            } else {
                return None;
            }
        }
    }
    Some(unmatched.into())
}

/// Revalidate the complete evidence set under the identity writer. A tool
/// lookup alone cannot override a different client or a second client link.
struct Claim<'a> {
    session: &'a str,
    helper: &'a str,
    native: &'a str,
    turn: &'a str,
    client: Option<&'a str>,
    tools: BTreeSet<String>,
    continuation_inputs: Option<BTreeSet<String>>,
    producer: Option<String>,
}

impl Claim<'_> {
    async fn confirm(&self, store: &Store, link_tools: bool) -> Option<()> {
        let txn = store
            .begin_identity_write_txn("confirm_backup_owner")
            .await
            .ok()?;
        let mut rows = txn
            .query(
                "SELECT position,turn_id,owner, CASE WHEN ?5 IS NULL OR client=?5 OR EXISTS (
                SELECT 1 FROM chat_prompt_links l WHERE l.turn_position=t.position
                AND l.relation='client' AND l.identifier=?5) THEN 1 ELSE 0 END AS matches_client,producer
             FROM chat_turn_owners t WHERE session_id=?1 AND helper_id=?2 AND
             (turn_id IN (?3,?4) OR client=?5 OR EXISTS (
                SELECT 1 FROM chat_prompt_links l WHERE l.turn_position=t.position
                AND l.relation='client' AND l.identifier=?5)) LIMIT 2",
                params![
                    self.session,
                    self.helper,
                    self.turn,
                    self.native,
                    self.client
                ],
            )
            .await
            .ok()?;
        let row = rows.next().await.ok()??;
        // Embedded libsql rows borrow the statement's current position.
        // Copy every column before advancing to check for a second owner.
        let pos = row.get::<i64>(0).ok()?;
        if row.get::<String>(1).ok()? != self.turn
            || row.get::<String>(2).ok()? != "pact"
            || row.get::<i64>(3).ok()? != 1
            || matches!((&self.producer, row.get::<Option<String>>(4).ok()?), (Some(a), Some(b)) if a != &b)
            || rows.next().await.ok()?.is_some()
        {
            return None;
        }
        drop(rows);
        let mut linked = false;
        for id in &self.tools {
            let other = txn
                .query(
                    "SELECT turn_position FROM chat_tool_owners
                WHERE session_id=? AND helper_id=? AND tool_id=?",
                    params![self.session, self.helper, id.as_str()],
                )
                .await
                .ok()?
                .next()
                .await
                .ok()?;
            if let Some(other) = other {
                if other.get::<i64>(0).ok()? != pos {
                    return None;
                }
                linked = true;
            } else if link_tools {
                txn.execute(
                    "INSERT INTO chat_tool_owners(session_id,helper_id,tool_id,turn_position)
                    VALUES(?,?,?,?)",
                    params![self.session, self.helper, id.as_str(), pos],
                )
                .await
                .ok()?;
            }
        }
        if self.client.is_none() && self.native != self.turn && !linked {
            return None;
        }
        if let Some(inputs) = &self.continuation_inputs {
            if !linked {
                return None;
            }
            for cid in inputs {
                if self.client == Some(cid.as_str()) {
                    return None;
                }
                let mut owners = txn.query(
                    "SELECT position FROM chat_turn_owners t WHERE session_id=? AND helper_id=?
                      AND (client=? OR EXISTS (SELECT 1 FROM chat_prompt_links WHERE turn_position=t.position
                          AND relation='client' AND identifier=?))",
                    params![self.session,self.helper,cid.as_str(),cid.as_str()],
                ).await.ok()?;
                let mut present = false;
                while let Some(owner) = owners.next().await.ok()? {
                    if owner.get::<i64>(0).ok()? != pos {
                        return None;
                    }
                    present = true;
                }
                drop(owners);
                if !present {
                    if !link_tools {
                        return None;
                    }
                    txn.execute(
                        "INSERT INTO chat_prompt_links VALUES(?,'client',?)",
                        params![pos, cid.as_str()],
                    )
                    .await
                    .ok()?;
                }
            }
        }
        txn.commit().await.ok()?;
        Some(())
    }
}

async fn reported_next(conn: &Connection, sid: &str, helper: &str, turn: &str) -> Option<u64> {
    let row = conn
        .query(
            "WITH pending AS MATERIALIZED (
            SELECT json_extract(j.value,'$.pieceSeq') seq,
                   json_extract(j.value,'$.pieceCount') total
            FROM pact_spool_pending_batches b, json_each(b.turn_meta_json) j
            WHERE json_extract(j.value,'$.sessionId')=?1
              AND COALESCE(json_extract(j.value,'$.helperId'),'')=?2
              AND json_extract(j.value,'$.turnId')=?3
         )
         SELECT MAX(p.piece_seq)+1 FROM pact_spool_seen_pieces p
         JOIN pact_spool_turn_source t USING(session_id,helper_id,turn_id)
         WHERE p.session_id=?1 AND p.helper_id=?2 AND p.turn_id=?3
           AND t.source='reported' AND t.sealed=0 AND NOT EXISTS (SELECT 1 FROM pending WHERE total IS NOT NULL)
           AND NOT EXISTS (SELECT 1 FROM pact_spool_turn_flags
               WHERE session_id=?1 AND helper_id=?2 AND turn_id=?3 AND dropped!=0)
           AND NOT EXISTS (SELECT 1 FROM pact_spool_pieces
               WHERE session_id=?1 AND helper_id=?2 AND turn_id=?3 AND piece_count IS NOT NULL)
         HAVING MIN(p.piece_seq)=1 AND COUNT(*)=MAX(p.piece_seq)
            AND SUM(CASE WHEN EXISTS (SELECT 1 FROM pact_spool_turn_coverage c
                 WHERE c.session_id=?1 AND c.helper_id=?2 AND c.turn_id=?3 AND c.piece_seq=p.piece_seq)
                OR EXISTS (SELECT 1 FROM pact_spool_pieces q
                 WHERE q.session_id=?1 AND q.helper_id=?2 AND q.turn_id=?3 AND q.piece_seq=p.piece_seq)
                OR p.piece_seq IN (SELECT seq FROM pending) THEN 1 ELSE 0 END)=COUNT(*)",
            params![sid, helper, turn],
        )
        .await
        .ok()?
        .next()
        .await
        .ok()??;
    u64::try_from(row.get::<i64>(0).ok()?).ok()
}

impl PactWaystationSpool {
    /// Include acknowledged, prepared and queued pieces.
    /// A queued end has not necessarily set sealed yet.
    pub(crate) async fn reported_next(&self, sid: &str, helper: &str, turn: &str) -> Option<u64> {
        let conn = self.conn.lock().await;
        reported_next(&conn, sid, helper, turn).await
    }

    async fn has_recovered_tail(&self, claim: &Claim<'_>) -> bool {
        let conn = self.conn.lock().await;
        let Ok(mut rows) = conn.query(
            "SELECT 1 FROM pact_spool_turn_source WHERE session_id=? AND helper_id=? AND turn_id=? AND exchange_id=?",
            params![claim.session,claim.helper,claim.turn,format!("backup:{}",claim.native)],
        ).await else { return false };
        matches!(rows.next().await, Ok(Some(_)))
    }

    async fn finish_from_backup(
        &self,
        binding: AgentHookBinding,
        store: &Store,
        claim: &Claim<'_>,
        pieces: Vec<Piece>,
    ) -> Result<bool, libsql::Error> {
        let sid = binding.session_id.as_str();
        let helper = claim.helper;
        let turn = claim.turn;
        let client = claim.client.map(str::to_owned);
        let new_turn = turn == claim.native && client.is_some();
        if sid != claim.session {
            return Ok(false);
        }
        let conn = self.conn.lock().await;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let continuation = claim.continuation_inputs.is_some();
        let (offset, rest) = if continuation {
            let Some(next) = reported_next(&tx, sid, helper, turn).await else {
                return Ok(false);
            };
            // A position in the identity store proves ownership, not that the
            // terminal result or a subsequent input is absent from PACT.
            let mut rows = tx
                .query(
                    "SELECT identity FROM pact_spool_proxy_prefix
                WHERE session_id=? AND helper_id=? AND turn_id=? ORDER BY piece_seq",
                    params![sid, helper, turn],
                )
                .await?;
            let mut prefix = BTreeSet::new();
            let mut count = 0;
            while let Some(row) = rows.next().await? {
                prefix.insert(row.get::<String>(0)?);
                count += 1;
            }
            drop(rows);
            if count != next - 1 {
                return Ok(false);
            }
            for (index, piece) in pieces.iter().enumerate() {
                match piece.kind {
                    Kind::UserInput
                        if prefix.contains(&reported_identity(piece.kind, &piece.data)) =>
                    {
                        return Ok(false)
                    }
                    Kind::ToolCall => {
                        let Some(id) = tool(&piece.data) else {
                            return Ok(false);
                        };
                        let base = format!("tool:{}", digest(id.as_bytes()));
                        if (index == 0 && !prefix.contains(&format!("{base}:active")))
                            || ["completed", "failed", "cancelled"]
                                .iter()
                                .any(|s| prefix.contains(&format!("{base}:{s}")))
                        {
                            return Ok(false);
                        }
                    }
                    _ => {}
                }
            }
            (next - 1, pieces)
        } else {
            let mut rows = tx
                .query(
                    "SELECT source,sealed FROM pact_spool_turn_source
             WHERE session_id=? AND helper_id=? AND turn_id=?",
                    params![sid, helper, turn],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                if row.get::<String>(0)? != "seen" || row.get::<i64>(1)? != 0 {
                    return Ok(false);
                }
            } else if !new_turn {
                return Ok(false);
            }
            drop(rows);
            let mut rows = tx
                .query(
                    "SELECT s.piece_seq,p.identity FROM pact_spool_seen_pieces s
             LEFT JOIN pact_spool_proxy_prefix p USING(session_id,helper_id,turn_id,piece_seq)
             WHERE s.session_id=? AND s.helper_id=? AND s.turn_id=? ORDER BY s.piece_seq",
                    params![sid, helper, turn],
                )
                .await?;
            let mut prefix = Vec::new();
            while let Some(row) = rows.next().await? {
                if row.get::<i64>(0)? != prefix.len() as i64 + 1 {
                    return Ok(false);
                }
                prefix.push(row.get::<String>(1)?);
            }
            drop(rows);
            let Some(rest) = suffix(&prefix, pieces) else {
                return Ok(false);
            };
            (prefix.len() as u64, rest)
        };
        let count = offset + rest.len() as u64;
        let mut bytes = self.tracked_bytes.load(Ordering::Acquire);
        let mut added = 0;
        for (idx, p) in rest.into_iter().enumerate() {
            let seq = offset + idx as u64 + 1;
            let mut data = p.data;
            data["turnId"] = json!(turn);
            data["pieceSeq"] = json!(seq);
            data["source"] = json!("reported");
            data["recordingSource"] = json!("reported");
            if !helper.is_empty() {
                data["helperId"] = json!(helper)
            }
            let piece_client = if continuation {
                data.as_object_mut()
                    .unwrap()
                    .remove("incompleteContinuation");
                if p.kind == Kind::UserInput {
                    data["clientMessageId"].as_str().map(str::to_owned)
                } else if p.kind == Kind::TurnEnd {
                    client.clone()
                } else {
                    None
                }
            } else {
                client.clone()
            };
            if let Some(c) = &piece_client {
                data["clientMessageId"] = json!(c)
            }
            let piece_count = (p.kind == Kind::TurnEnd).then_some(count);
            if piece_count.is_some() {
                data["pieceCount"] = json!(count)
            }
            let raw = data.to_string();
            let size = raw.len() + 512;
            bytes = bytes.saturating_add(size as u64);
            if size >= MAX_SINGLE_SPOOL_FRAME_BYTES
                || bytes > self.cap_bytes
                || self.inject_enospc.load(Ordering::Acquire)
            {
                return Ok(false);
            }
            let input = SpoolPieceInput {
                source: RecorderPieceSource::Reported,
                exchange_id: None,
                step_number: data["stepNumber"].as_u64(),
                invocation_id: format!(
                    "backup_{}",
                    digest(json!([sid, helper, turn, seq]).to_string().as_bytes())
                ),
                binding: binding.clone(),
                helper_id: (!helper.is_empty()).then(|| helper.to_owned()),
                turn_id: Some(turn.into()),
                client_message_id: piece_client,
                piece_seq: Some(seq),
                piece_count,
                late_after_end: false,
                kind: p.kind,
                data,
                created_at: p.created,
            };
            tx.execute(
                "INSERT INTO pact_spool_seen_pieces VALUES(?,?,?,?)",
                params![sid, helper, turn, seq as i64],
            )
            .await?;
            Self::insert_piece(
                &tx,
                input,
                json!(p.kind).as_str().unwrap().to_owned(),
                raw,
                size,
            )
            .await?;
            added += 1;
        }
        if added == 0 {
            return Ok(false);
        }
        tx.execute("INSERT INTO pact_spool_turn_source(session_id,helper_id,turn_id,source,sealed,updated_at)
             VALUES(?,?,?,'reported',0,?) ON CONFLICT(session_id,helper_id,turn_id)
             DO UPDATE SET source='reported',updated_at=excluded.updated_at",params![sid,helper,turn,nexus_common::now()]).await?;
        if continuation {
            tx.execute("UPDATE pact_spool_turn_source SET exchange_id=? WHERE session_id=? AND helper_id=? AND turn_id=?",
                params![format!("backup:{}",claim.native),sid,helper,turn]).await?;
        }
        // Commit routing before making the suffix drainable. If interrupted
        // between databases, retry binds the same IDs to the same open owner.
        if claim.confirm(store, true).await.is_none() {
            tx.rollback().await?;
            return Ok(false);
        }
        tx.commit().await?;
        self.tracked_bytes.store(bytes, Ordering::Release);
        Ok(true)
    }
}

async fn read(path: &Path) -> Option<String> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        crate::daemon::gateway_stream_socket::read_backup_spool(&path)
    })
    .await
    .ok()?
    .ok()?
}

/// Match the closing hook against durable ownership after the proxy grace period.
/// A failed or ambiguous join leaves the private backup intact.
pub(crate) async fn recover(
    gateway: &GatewayStreamPublisher,
    store: &Store,
    sid: &SessionId,
    helper: &str,
    native: &str,
) -> Option<()> {
    if gateway
        .flush_backup_spool_status(sid, helper, native)
        .await
        .is_some()
    {
        return None;
    }
    let path = gateway.proxy_backup_spool_path(sid)?;
    let contents = read(&path).await?;
    let mut continuation_inputs = None;
    let mut producer = None;
    let (mut pieces, client) = if let Some(whole) = decode(&contents, &sid.0, helper, native) {
        whole
    } else {
        let (tail, _) = decode_rows(&contents, &sid.0, helper, native, true)?;
        for piece in &tail {
            for key in ["producerTurnId", "runId", "run_id"] {
                if let Some(id) = piece.data[key]
                    .as_str()
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                {
                    if producer.as_deref().is_some_and(|other| other != id) {
                        return None;
                    }
                    producer = Some(id.to_owned());
                }
            }
        }
        let first = tail.first()?;
        if first.kind != Kind::ToolCall
            || !matches!(
                first.data["status"].as_str(),
                Some("completed" | "failed" | "cancelled" | "canceled")
            )
        {
            return None;
        }
        let owner =
            chat_history::owner_turn_for_tool_call(store, &sid.0, helper, tool(&first.data)?)
                .await
                .ok()??;
        if owner == native || owner.starts_with("seen-turn-") {
            return None;
        }
        let opener = chat_history::client_message_for_turn(store, &sid.0, helper, &owner)
            .await
            .ok()??;
        let mut ids = BTreeSet::new();
        for input in tail.iter().filter(|p| p.kind == Kind::UserInput) {
            if !ids.insert(input.data["clientMessageId"].as_str()?.to_owned()) {
                return None;
            }
        }
        continuation_inputs = Some(ids);
        (tail, Some(opener))
    };
    let mut owners = BTreeSet::new();
    if let Some(cid) = client.as_deref() {
        if let Some(turn) = chat_history::owner_turn_for_client_message(store, &sid.0, helper, cid)
            .await
            .ok()?
        {
            owners.insert(turn);
        }
    }
    let tools = pieces
        .iter()
        .filter(|p| p.kind == Kind::ToolCall)
        .filter_map(|p| tool(&p.data))
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    for id in &tools {
        if let Some(turn) = chat_history::owner_turn_for_tool_call(store, &sid.0, helper, id)
            .await
            .ok()?
        {
            owners.insert(turn);
        }
    }
    if owners.len() > 1 {
        return None;
    }
    let turn = owners
        .into_iter()
        .next()
        .unwrap_or_else(|| native.to_owned());
    let claim = Claim {
        session: &sid.0,
        helper,
        native,
        turn: &turn,
        client: client.as_deref(),
        tools,
        continuation_inputs,
        producer,
    };
    let feeder = gateway.daemon_pact_feeder()?;
    let mut settled = feeder.spool().settled.subscribe();
    let state = chat_history::seen_turn_completion_state(store, &sid.0, helper, &turn)
        .await
        .ok()?;
    if state == TurnCompletionState::Completed {
        claim.confirm(store, false).await?;
        if claim.continuation_inputs.is_some() && !feeder.spool().has_recovered_tail(&claim).await {
            return None;
        }
        gateway.prune_proxy_backup_spool(sid, helper, native);
        return Some(());
    }
    if !feeder.accepts_new_turns() {
        return None;
    }
    let binding = crate::daemon::gateway_agent_hook::resolve_verified_agent_binding(store, sid)
        .await
        .ok()?;
    let native_claim = turn == native && client.is_some();
    if state == TurnCompletionState::Missing {
        if !native_claim {
            return None;
        }
        let first = pieces.first_mut()?;
        first.data["clientMessageId"] = json!(client);
        first.data["turnId"] = json!(turn);
        if chat_history::record(
            store,
            sid,
            first.kind,
            &first.data,
            first.created,
            true,
            true,
        )
        .await
        .ok()?
            != chat_history::Destination::Pact
        {
            return None;
        }
    }
    if feeder
        .spool()
        .finish_from_backup(binding, store, &claim, pieces)
        .await
        .ok()?
    {
        feeder.wake_recovered_turn();
    }
    // Subscribe before inspection so even a concurrent proxy close is observed.
    let wait = async {
        loop {
            if chat_history::seen_turn_completion_state(store, &sid.0, helper, &turn)
                .await
                .ok()?
                == TurnCompletionState::Completed
            {
                claim.confirm(store, false).await?;
                if claim.continuation_inputs.is_some()
                    && !feeder.spool().has_recovered_tail(&claim).await
                {
                    return None;
                }
                gateway.prune_proxy_backup_spool(sid, helper, native);
                return Some(());
            }
            loop {
                match settled.recv().await {
                    Ok((s, h, t)) if s == sid.0 && h == helper && t == turn => break,
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => break,
                    Err(_) => return None,
                }
            }
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), wait)
        .await
        .ok()?
}

pub(crate) fn resume(gateway: GatewayStreamPublisher, store: Arc<Store>) {
    if !store.has_split_authority() {
        return;
    }
    let Some(feeder) = gateway.daemon_pact_feeder() else {
        return;
    };
    let dir = feeder
        .config()
        .nexus_home
        .join("runtime/proxy-backup-spool");
    tokio::spawn(async move {
        let Ok(mut files) = tokio::fs::read_dir(dir).await else {
            return;
        };
        while let Ok(Some(file)) = files.next_entry().await {
            let path = file.path();
            if path.extension().and_then(|s| s.to_str()) != Some("jsonl")
                || !file.file_type().await.is_ok_and(|t| t.is_file())
            {
                continue;
            }
            let Some(contents) = read(&path).await else {
                continue;
            };
            let ended = contents
                .lines()
                .filter_map(|s| serde_json::from_str::<Row>(s).ok())
                .filter(|r| r.kind == "TurnEnd")
                .map(|r| (r.session_id, r.helper_id, r.turn_id))
                .collect::<BTreeSet<_>>();
            for (session, helper, native) in ended {
                let sid = SessionId(session);
                if gateway.proxy_backup_spool_path(&sid).as_ref() == Some(&path) {
                    let _ = recover(&gateway, &store, &sid, &helper, &native).await;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unversioned_or_unknown_prefix_database_is_left_intact_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.db");
        for version in [0, 99] {
            let db = Builder::new_local(&path).build().await.unwrap();
            let conn = db.connect().unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS pact_spool_proxy_prefix (identity TEXT);
                INSERT INTO pact_spool_proxy_prefix VALUES('tool:unknown');
                PRAGMA user_version={version};"
            ))
            .await
            .unwrap();
            drop(conn);
            drop(db);
            let original = std::fs::read(&path).unwrap();
            assert!(
                matches!(PactWaystationSpool::open(&path).await,Err(SpoolEnqueueError::StoreError(msg)) if msg.contains("version"))
            );
            assert_eq!(std::fs::read(&path).unwrap(), original);
        }
    }

    #[test]
    fn each_proxy_tool_occurrence_covers_only_one_matching_hook_outcome() {
        let event = |status: &str| Piece {
            kind: Kind::ToolCall,
            data: json!({"id":"toolu_one","status":status}),
            created: 1,
        };
        let key = identity(Kind::ToolCall, &event("completed").data);
        let prefix = [key];
        let rest = suffix(&prefix, vec![event("completed"), event("completed")]).unwrap();
        assert_eq!(rest.len(), 1);
        for status in ["failed", "cancelled"] {
            assert!(suffix(&prefix, vec![event(status)]).is_none());
        }
    }

    #[tokio::test]
    async fn resumed_reported_backup_joins_only_contiguous_rows_once() {
        let mut rows = Vec::new();
        for seq in 1..=37 {
            let (kind, mut data) = match seq {
                1 => (Kind::ToolCall, json!({"id":"anchor","status":"completed"})),
                12 | 25 | 31 => (
                    Kind::UserInput,
                    json!({"clientMessageId":format!("input-{seq}"),"text":"more"}),
                ),
                13 | 32 | 35 | 36 => (Kind::Text, json!({"text":format!("answer-{seq}")})),
                37 => (Kind::TurnEnd, json!({"pieceCount":37})),
                _ => (
                    Kind::ToolCall,
                    json!({"id":format!("tool-{seq}"),"status":"completed"}),
                ),
            };
            data["incompleteContinuation"] = json!(true);
            data["turnId"] = json!("tail");
            data["pieceSeq"] = json!(seq);
            rows.push(
                json!({"sessionId":"session","helperId":"","turnId":"tail",
                "clientMessageId":data["clientMessageId"],"kind":format!("{kind:?}"),
                "createdAtMs":seq+23,"data":data})
                .to_string(),
            );
        }
        let raw = rows.join("\n");
        let mut interrupted = rows.clone();
        let mut end: Value = serde_json::from_str(interrupted.last().unwrap()).unwrap();
        end["data"]["status"] = json!("incomplete");
        assert!(end["data"].get("_syntheticStop").is_none());
        *interrupted.last_mut().unwrap() = end.to_string();
        let saved = interrupted.join("\n");
        assert!(decode_rows(&saved, "session", "", "tail", true).is_none());
        assert!(decode(&saved, "session", "", "tail").is_none());
        rows.remove(12);
        assert!(decode_rows(&rows.join("\n"), "session", "", "tail", true).is_none());
        exercise_reported_backup(&raw).await;
    }

    async fn exercise_reported_backup(raw: &str) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.db");
        let spool = PactWaystationSpool::open(&path).await.unwrap();
        let daemon = nexus_store::DaemonStore::open_with_transport(
            &dir.path().join("nexus.db").to_string_lossy(),
            &dir.path().join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = daemon.compatibility_store();
        let first: Row = serde_json::from_str(raw.lines().next().unwrap()).unwrap();
        let sid = first.session_id.as_str();
        let native = first.turn_id.as_str();
        let anchor = tool(&first.data).unwrap();
        let binding = AgentHookBinding {
            agent_id: "agent".into(),
            runtime_id: "session".into(),
            session_id: sid.into(),
        };
        let turn = "open";
        store.identity_conn().execute(
            "INSERT INTO chat_turn_owners(session_id,helper_id,turn_id,owner,segment,client,started,incomplete)
             VALUES (?1,'',?2,'pact','part','opener',1,1)",params![sid,turn]).await.unwrap();
        store.identity_conn().execute(
            "INSERT INTO chat_tool_owners SELECT session_id,helper_id,?,position FROM chat_turn_owners",
            params![anchor]).await.unwrap();
        for seq in 1..=23 {
            let (kind, mut data) = match seq {
                1 => (
                    Kind::UserInput,
                    json!({"clientMessageId":"opener","text":"start"}),
                ),
                23 => (Kind::ToolCall, json!({"id":anchor,"status":"in_progress"})),
                _ => (Kind::Text, json!({"text":"before"})),
            };
            data["pieceSeq"] = json!(seq);
            data["turnId"] = json!(turn);
            spool
                .enqueue(SpoolPieceInput {
                    source: RecorderPieceSource::Reported,
                    exchange_id: None,
                    step_number: None,
                    invocation_id: format!("before-{seq}"),
                    binding: binding.clone(),
                    helper_id: None,
                    turn_id: Some(turn.into()),
                    client_message_id: Some("opener".into()),
                    piece_seq: Some(seq),
                    piece_count: None,
                    late_after_end: false,
                    kind,
                    data,
                    created_at: 1,
                })
                .await
                .unwrap();
        }
        let batch = spool
            .prepare_next_batch(64, 2000000)
            .await
            .unwrap()
            .unwrap();
        drop(spool);
        let spool = PactWaystationSpool::open(&path).await.unwrap();
        assert_eq!(spool.reported_next(sid, "", turn).await, Some(24));

        let (expected, _) = decode_rows(raw, sid, "", native, true).unwrap();
        let ids = expected
            .iter()
            .filter(|p| p.kind == Kind::UserInput)
            .map(|p| p.data["clientMessageId"].as_str().unwrap().to_owned())
            .collect::<BTreeSet<_>>();
        assert_eq!(ids.len(), 3);
        let claim = Claim {
            session: sid,
            helper: "",
            native,
            turn,
            client: Some("opener"),
            tools: expected
                .iter()
                .filter(|p| p.kind == Kind::ToolCall)
                .filter_map(|p| tool(&p.data).map(str::to_owned))
                .collect(),
            continuation_inputs: Some(ids),
            producer: Some("a".into()),
        };
        store
            .identity_conn()
            .execute("UPDATE chat_turn_owners SET producer='other'", ())
            .await
            .unwrap();
        let (pieces, _) = decode_rows(raw, sid, "", native, true).unwrap();
        assert!(!spool
            .finish_from_backup(binding.clone(), &store, &claim, pieces)
            .await
            .unwrap());
        assert_eq!(spool.reported_next(sid, "", turn).await, Some(24));
        // A refused claim schedules a rollback while holding the write lock.
        // Use the same lock so the test cannot write inside that transaction.
        let txn = store.begin_identity_write_txn("fixture_owner").await.unwrap();
        txn.execute("UPDATE chat_turn_owners SET producer='a'", ()).await.unwrap();
        txn.commit().await.unwrap();
        for overlap in [
            reported_identity(Kind::ToolCall, &first.data),
            reported_identity(Kind::UserInput, &expected[11].data),
        ] {
            spool
                .conn
                .lock()
                .await
                .execute(
                    "UPDATE pact_spool_proxy_prefix SET identity=? WHERE piece_seq=22",
                    params![overlap],
                )
                .await
                .unwrap();
            let (pieces, _) = decode_rows(raw, sid, "", native, true).unwrap();
            assert!(!spool
                .finish_from_backup(binding.clone(), &store, &claim, pieces)
                .await
                .unwrap());
            assert_eq!(spool.reported_next(sid, "", turn).await, Some(24));
        }
        spool
            .conn
            .lock()
            .await
            .execute(
                "UPDATE pact_spool_proxy_prefix SET identity='other' WHERE piece_seq=22",
                (),
            )
            .await
            .unwrap();
        for accepted in [true, false] {
            let (pieces, _) = decode_rows(raw, sid, "", native, true).unwrap();
            assert_eq!(
                spool
                    .finish_from_backup(binding.clone(), &store, &claim, pieces)
                    .await
                    .unwrap(),
                accepted
            );
        }
        // The original prepared batch must still be first, even after
        // accepting the tool completion and suffix before its ACK.
        let retry = spool
            .prepare_next_batch(64, 2000000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retry.invocation_ids, batch.invocation_ids);
        spool.ack_batch(&retry).await.unwrap();
        let batch = spool
            .prepare_next_batch(64, 2000000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(batch.events.len(), 37);
        for (idx, (actual, prior)) in batch.events.iter().zip(&expected).enumerate() {
            assert_eq!(actual.kind, prior.kind);
            assert_eq!(actual.data["pieceSeq"], idx + 24);
            assert_eq!(actual.data["turnId"], turn);
            assert!(actual.data.get("incompleteContinuation").is_none());
            for (key, value) in prior.data.as_object().unwrap() {
                if !matches!(
                    key.as_str(),
                    "pieceSeq"
                        | "turnId"
                        | "incompleteContinuation"
                        | "pieceCount"
                        | "source"
                        | "recordingSource"
                ) {
                    assert!(actual.data[key] == *value);
                }
            }
        }
        assert_eq!(batch.events[36].data["pieceCount"], 60);
        let ack = spool.ack_batch(&batch).await.unwrap();
        assert_eq!(ack.completed_turns.len(), 1);
        assert!(spool.has_recovered_tail(&claim).await);
        assert!(claim.confirm(&store, false).await.is_some());
        assert!(spool.reported_next(sid, "", turn).await.is_none());
    }

    #[tokio::test]
    async fn missed_tool_results_and_answer_survive_reopen_and_late_replay() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.db");
        let spool = PactWaystationSpool::open(&path).await.unwrap();
        let binding = AgentHookBinding {
            agent_id: "agent".into(),
            runtime_id: "session".into(),
            session_id: "session".into(),
        };
        let turn = "seen-turn-tools";
        let client = Some("bus:m_stage_one".to_owned());
        // Sanitized captured exchange. Leave the proxy at the two pending calls
        // as when a trailing system message hid the tool_result continuation.
        let seen = vec![
            (
                Kind::UserInput,
                json!({"text":"Run echo ONE and echo TWO using Bash, then reply with exactly STAGE_PROOF_ONE_OK."}),
            ),
            (
                Kind::ToolCall,
                json!({"id":"toolu_one","tool":"Bash","status":"running"}),
            ),
            (
                Kind::ToolCall,
                json!({"id":"toolu_two","tool":"Bash","status":"running"}),
            ),
        ];
        let proxy = |seq: u64, kind: Kind, mut data: Value| {
            data["turnId"] = json!(turn);
            data["pieceSeq"] = json!(seq);
            SpoolPieceInput {
                source: RecorderPieceSource::Seen,
                exchange_id: Some("exchange".into()),
                step_number: Some(1),
                invocation_id: format!("seen-{seq}"),
                binding: binding.clone(),
                helper_id: None,
                turn_id: Some(turn.into()),
                client_message_id: client.clone(),
                piece_seq: Some(seq),
                piece_count: None,
                late_after_end: false,
                kind,
                data,
                created_at: 1,
            }
        };
        for (idx, (kind, data)) in seen.iter().enumerate() {
            spool
                .enqueue(proxy(idx as u64 + 1, *kind, data.clone()))
                .await
                .unwrap();
        }
        let batch = spool.prepare_next_batch(32, 100000).await.unwrap().unwrap();
        assert!(spool
            .ack_batch(&batch)
            .await
            .unwrap()
            .completed_turns
            .is_empty());
        drop(spool);
        let spool = PactWaystationSpool::open(&path).await.unwrap();
        let mut hook = seen;
        hook.extend([
            (
                Kind::ToolCall,
                json!({"id":"toolu_one","status":"completed","result":"ONE"}),
            ),
            (
                Kind::ToolCall,
                json!({"id":"toolu_two","status":"completed","result":"TWO"}),
            ),
            (
                Kind::ToolCall,
                json!({"id":"reported-only","status":"completed","result":"extra"}),
            ),
            (Kind::Text, json!({"text":"STAGE_PROOF_ONE_OK"})),
            (Kind::TurnEnd, json!({"pieceCount":8})),
        ]);
        let raw=hook.into_iter().enumerate().map(|(i,(kind,mut data))|{
            data["pieceSeq"]=json!(i+1);
            data["turnId"]=json!("native");
            json!({"sessionId":"session","helperId":"","turnId":"native","clientMessageId":if i==0{client.clone()}else{None},"kind":format!("{kind:?}"),"createdAtMs":1,"data":data}).to_string()
        }).collect::<Vec<_>>().join("\n");
        let daemon = nexus_store::DaemonStore::open_with_transport(
            &dir.path().join("nexus.db").to_string_lossy(),
            &dir.path().join("transport.db").to_string_lossy(),
        )
        .await
        .unwrap();
        let store = daemon.compatibility_store();
        store.identity_conn().execute(
            "INSERT INTO chat_turn_owners(session_id,helper_id,turn_id,owner,segment,client,started,incomplete)
             VALUES ('session','',?1,'pact','part',?2,1,1)",params![turn,client.as_deref()]).await.unwrap();
        let claim = Claim {
            session: "session",
            helper: "",
            native: "native",
            turn,
            client: client.as_deref(),
            continuation_inputs: None,
            producer: None,
            tools: [
                "toolu_one".to_owned(),
                "toolu_two".to_owned(),
                "reported-only".to_owned(),
            ]
            .into_iter()
            .collect(),
        };
        // If the proxy's end already reached the spool, even without ACK,
        // backup must not append an alternative end.
        let closed = PactWaystationSpool::open(&dir.path().join("closed.db"))
            .await
            .unwrap();
        let mut end = proxy(1, Kind::TurnEnd, json!({"pieceCount":1}));
        end.piece_count = Some(1);
        closed.enqueue(end).await.unwrap();
        let (backup, _) = decode(&raw, "session", "", "native").unwrap();
        assert!(!closed
            .finish_from_backup(binding.clone(), &store, &claim, backup)
            .await
            .unwrap());
        let first = closed
            .prepare_next_batch(32, 100000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.events.len(), 1);
        assert_eq!(first.events[0].data["recordingSource"], "seen");
        for expected in [true, false] {
            let (pieces, cid) = decode(&raw, "session", "", "native").unwrap();
            assert_eq!(cid, client);
            assert_eq!(
                spool
                    .finish_from_backup(binding.clone(), &store, &claim, pieces)
                    .await
                    .unwrap(),
                expected
            );
        }
        let batch = spool.prepare_next_batch(32, 100000).await.unwrap().unwrap();
        assert_eq!(batch.events.len(), 5);
        for (i, event) in batch.events.iter().enumerate() {
            assert_eq!(event.data["turnId"], turn);
            assert_eq!(event.data["source"], "reported");
            assert_eq!(event.data["pieceSeq"], (i + 4) as u64);
        }
        assert_eq!(batch.events[0].data["result"], "ONE");
        assert_eq!(batch.events[1].data["result"], "TWO");
        assert_eq!(batch.events[2].data["id"], "reported-only");
        assert_eq!(batch.events[3].data["text"], "STAGE_PROOF_ONE_OK");
        assert_eq!(batch.events[4].kind, Kind::TurnEnd);
        assert_eq!(batch.events[4].data["pieceCount"], 8);
        let ack = spool.ack_batch(&batch).await.unwrap();
        assert_eq!(ack.completed_turns.len(), 1);
        assert_eq!(ack.completed_turns[0].turn_id, turn);
        chat_history::settle_pact_turn_complete(&store, "session", "", turn, 2)
            .await
            .unwrap();
        assert!(claim.confirm(&store, false).await.is_some());
        let wrong = Claim {
            client: Some("another-client"),
            ..claim
        };
        assert!(wrong.confirm(&store, false).await.is_none());
        let replay = json!({"turnId":"fresh-exchange","pieceSeq":1,"id":"reported-only","status":"completed"});
        assert_eq!(
            chat_history::record(
                &store,
                &SessionId("session".into()),
                Kind::ToolCall,
                &replay,
                3,
                true,
                true
            )
            .await
            .unwrap(),
            chat_history::Destination::AlreadyOwnedByPeer
        );
        assert!(matches!(
            spool
                .enqueue(proxy(7, Kind::Text, json!({"text":"STAGE_PROOF_ONE_OK"})))
                .await
                .unwrap(),
            SpoolEnqueueOutcome::DuplicateSourceRejected { .. }
        ));
        assert!(spool
            .prepare_next_batch(32, 100000)
            .await
            .unwrap()
            .is_none());
    }
}
