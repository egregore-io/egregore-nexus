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
        if let Some(c) = row.client_message_id.filter(|c| !c.trim().is_empty()) {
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
            || has_explicit_incomplete_flag(&data)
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
                AND l.relation='client' AND l.identifier=?5) THEN 1 ELSE 0 END AS matches_client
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
        txn.commit().await.ok()?;
        Some(())
    }
}

impl PactWaystationSpool {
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
        let count = (prefix.len() + rest.len()) as u64;
        let mut bytes = self.tracked_bytes.load(Ordering::Acquire);
        let mut added = 0;
        for (idx, p) in rest.into_iter().enumerate() {
            let seq = (prefix.len() + idx + 1) as u64;
            let mut data = p.data;
            data["turnId"] = json!(turn);
            data["pieceSeq"] = json!(seq);
            data["source"] = json!("reported");
            data["recordingSource"] = json!("reported");
            if !helper.is_empty() {
                data["helperId"] = json!(helper)
            }
            if let Some(c) = &client {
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
                client_message_id: client.clone(),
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
    let (mut pieces, client) = decode(&read(&path).await?, &sid.0, helper, native)?;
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
    };
    let feeder = gateway.daemon_pact_feeder()?;
    let mut settled = feeder.spool().settled.subscribe();
    let state = chat_history::seen_turn_completion_state(store, &sid.0, helper, &turn)
        .await
        .ok()?;
    if state == TurnCompletionState::Completed {
        claim.confirm(store, false).await?;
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
