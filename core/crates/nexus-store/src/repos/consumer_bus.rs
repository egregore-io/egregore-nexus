//! One durable recipient ledger. Adapters own injection; pull clients own expiring leases.
//! The caller identity comes from verified daemon IPC, never from an envelope field.
use crate::repos::sessions::{get_opt_text, get_text};
use crate::{error::store_err, Store, WriteTxn};
use base64::{engine::general_purpose::STANDARD, Engine};
use libsql::params;
use nexus_common::{
    input_receipt::sha256_hex_parts, new_binding_id, new_message_id, NexusError as E,
};
use serde_json::{json, Value};

const DAY: i64 = 86_400_000;
const DEFAULT_TTL: i64 = 1_800_000;

/// Supplied by the daemon only. The ledger never renders application bytes.
type Adapter<'a> = dyn Fn(&str, &Value) -> Result<Value, E> + Sync + 'a;

pub struct Principal<'a> {
    pub owner: &'a str,
    pub name: &'a str,
    pub operator: bool,
    pub system: bool,
    pub peer: bool,
    pub agent: Option<&'a str>,
    pub runtime: Option<&'a str>,
    pub adapter: Option<&'a Adapter<'a>>,
}
impl<'a> Principal<'a> {
    pub fn consumer(owner: &'a str, name: &'a str) -> Self {
        Self {
            owner,
            name,
            operator: false,
            system: false,
            peer: false,
            agent: None,
            runtime: None,
            adapter: None,
        }
    }
}
pub struct ConsumerBus<'a>(&'a Store);
fn invalid(msg: &str) -> E {
    E::Invalid(msg.into())
}
fn label(s: &str) -> Result<&str, E> {
    if s.is_empty()
        || s.len() > 256
        || s.contains('@')
        || s.trim() != s
        || s.chars().any(char::is_control)
    {
        Err(invalid("expected an unqualified local name"))
    } else {
        Ok(s)
    }
}
fn number(p: &Value, k: &str, default: i64, min: i64, max: i64) -> Result<i64, E> {
    match p.get(k) {
        None => Ok(default),
        Some(v) => v
            .as_i64()
            .filter(|n| (min..=max).contains(n))
            .ok_or_else(|| E::Invalid(format!("invalid {k}"))),
    }
}
fn field<'a>(p: &'a Value, k: &str) -> Result<Option<&'a str>, E> {
    p.get(k)
        .filter(|v| !v.is_null())
        .map(|v| v.as_str().ok_or_else(|| E::Invalid(format!("invalid {k}"))))
        .transpose()
}
fn decode(s: &str) -> Result<Value, E> {
    serde_json::from_str(s).map_err(|e| E::Store(e.to_string()))
}
async fn one(mut rows: libsql::Rows) -> Result<Option<libsql::Row>, E> {
    rows.next().await.map_err(store_err)
}
async fn consumer(tx: &WriteTxn, name: &str) -> Result<Option<(String, String)>, E> {
    let row = one(tx
        .query(
            "SELECT owner,consumer FROM bus_consumers WHERE name=?1",
            params![name],
        )
        .await?)
    .await?;
    row.map(|r| Ok((get_text(&r, 0)?, get_text(&r, 1)?)))
        .transpose()
}

impl<'a> ConsumerBus<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self(store)
    }
    pub async fn request(
        &self,
        who: Principal<'_>,
        op: &str,
        p: Value,
        now: i64,
    ) -> Result<Value, E> {
        if !p.is_object() {
            return Err(invalid("expected bus options"));
        }
        let tx = self.0.begin_identity_write_txn("consumer_bus").await?;
        let result = execute(&tx, who, op, p, now, self.0.delivery_retention()).await;
        match result {
            Ok(v) => {
                tx.commit().await?;
                Ok(v)
            }
            Err(e) => {
                tx.rollback(&e).await?;
                Err(e)
            }
        }
    }
    pub async fn sweep(&self, now: i64) -> Result<(), E> {
        if !self.0.has_split_authority() {
            return Ok(());
        }
        super::thread_history::flush(self.0).await;
        let tx = self.0.begin_identity_write_txn("bus_retention").await?;
        expire(&tx, now).await?;
        tx.commit().await
    }
}
async fn expire(tx: &WriteTxn, now: i64) -> Result<(), E> {
    tx.execute("DELETE FROM bus_latest WHERE expires<=?1", params![now])
        .await?;
    tx.execute("DELETE FROM bus_receipts WHERE expires<=?1", params![now])
        .await?;
    tx.execute("DELETE FROM bus_audit WHERE at<=?1", params![now - DAY])
        .await?;
    // Never settle native injection behind the adapter's back. Its own expiry transaction
    // terminalizes in_flight first and archives the same durable position.
    let expired = tx
        .execute(
            "INSERT INTO bus_dead
      SELECT p.seq,p.id,d.message_id,p.consumer,d.recipient_runtime_id,d.payload_json,d.dedupe_key,
             d.attempt,d.state,p.expires,'timeout'
      FROM bus_positions p JOIN delivery_obligations d ON d.message_id=p.message_id
        AND d.recipient_agent_id=p.consumer WHERE p.expires<=?1 AND d.state='queued'",
            params![now],
        )
        .await?;
    if expired != 0 {
        tracing::warn!(target: "nexus_store::retention", expired, "bus.delivery.expired");
    }
    tx.execute(
        "DELETE FROM delivery_obligations WHERE (message_id,recipient_agent_id) IN
      (SELECT message_id,consumer FROM bus_positions WHERE expires<=?1) AND state='queued'",
        params![now],
    )
    .await?;
    tx.execute(
        "INSERT INTO bus_audit SELECT id,envelope_id,consumer,'nexus','retention',?1,origin
                FROM bus_dead WHERE expired<=?2",
        params![now, now - DAY],
    )
    .await?;
    tx.execute("DELETE FROM bus_dead WHERE expired<=?1", params![now - DAY])
        .await?;
    tx.execute(
        "UPDATE bus_positions SET leased_until=NULL WHERE leased_until<=?1",
        params![now],
    )
    .await?;
    Ok(())
}
async fn execute(
    tx: &WriteTxn,
    who: Principal<'_>,
    op: &str,
    p: Value,
    now: i64,
    policy: crate::delivery_retention::DeliveryRetention,
) -> Result<Value, E> {
    let name = match field(&p, "name")? {
        Some(s) => label(s)?,
        None => who.name,
    };
    let channel = field(&p, "channel")?.map(label).transpose()?;
    let limit = number(&p, "limit", 32, 1, 100)?;
    let cursor = number(&p, "cursor", 0, 0, i64::MAX)?;
    let ttl = number(&p, "ttlMs", DEFAULT_TTL, 1, 31_536_000_000)?;
    expire(tx, now).await?;
    if op == "register" {
        label(name)?;
        if !who.operator && name != who.name {
            return Err(E::Unauthorized);
        }
        if let Some((owner, existing)) = consumer(tx, name).await? {
            if owner != who.owner || who.agent.is_some_and(|a| a != existing) {
                return Err(E::Unauthorized);
            }
            if p.get("ttlMs").is_some() {
                tx.execute(
                    "UPDATE bus_consumers SET ttl=?1 WHERE name=?2",
                    params![ttl, name],
                )
                .await?;
            }
        } else {
            let changed=tx.execute(
                "INSERT INTO bus_consumers(name,owner,consumer,ttl,runtime) VALUES(?1,?2,?3,?4,?5)
                ON CONFLICT(consumer) DO UPDATE SET name=excluded.name,runtime=excluded.runtime,
                   ttl=coalesce(?6,bus_consumers.ttl)
                WHERE bus_consumers.owner=excluded.owner",
                params![
                    name,
                    who.owner,
                    who.agent.map(str::to_owned).unwrap_or_else(new_binding_id),
                    ttl,who.runtime,p.get("ttlMs").and_then(Value::as_i64)
                ],
            )
            .await?;
            if changed == 0 {
                return Err(E::Unauthorized);
            }
        }
        return Ok(json!({"name":name,"registered":true}));
    }
    if op == "create" {
        let ch = channel.ok_or_else(|| invalid("channel required"))?;
        if ch.starts_with("sys.") {
            return Err(E::Unauthorized);
        }
        let kind = field(&p, "channelType")?
            .filter(|s| matches!(*s, "normal" | "ephemeral"))
            .ok_or_else(|| invalid("channelType required"))?;
        tx.execute(
            "INSERT OR IGNORE INTO bus_channels(channel,kind,owner,created_at,updated_at) VALUES (?1,?2,?3,?4,?4)",
            params![ch, kind, who.owner,now],
        )
        .await?;
        if one(tx
            .query(
                "SELECT 1 FROM bus_channels WHERE channel=?1 AND kind=?2 AND owner=?3",
                params![ch, kind, who.owner],
            )
            .await?)
        .await?
        .is_none()
        {
            return Err(E::Conflict("channel already exists".into()));
        }
        return Ok(json!({"channel":ch,"channelType":kind}));
    }
    let ephemeral = if let Some(ch) = channel {
        if op == "publishStatus" && who.system && ch.starts_with("sys.") {
            tx.execute(
                "INSERT OR IGNORE INTO bus_channels(channel,kind,owner,created_at,updated_at) VALUES (?1,'ephemeral',?2,?3,?3)",
                params![ch, who.owner, now],
            )
            .await?;
        }
        let row = one(tx
            .query(
                "SELECT kind FROM bus_channels WHERE channel=?1",
                params![ch],
            )
            .await?)
        .await?
        .ok_or_else(|| E::NotFound(ch.into()))?;
        get_text(&row, 0)? == "ephemeral"
    } else {
        false
    };
    if matches!(op, "send" | "publishStatus") {
        if channel.is_some_and(|c| c.starts_with("sys.")) != (op == "publishStatus")
            || (op == "publishStatus" && !who.system)
        {
            return Err(E::Unauthorized);
        }
        return send(
            tx,
            &who,
            &p,
            channel,
            ephemeral,
            now,
            ttl,
            policy.channel_cap_ms(),
        )
        .await;
    }
    if ephemeral && op == "receive" {
        let mut rows = tx
            .query(
                "SELECT seq,envelope,expires FROM bus_latest WHERE channel=?1 AND seq>?2
             AND (audience IS NULL OR audience=?4) ORDER BY seq LIMIT ?3",
                params![channel, cursor, limit, who.owner],
            )
            .await?;
        let mut values = vec![];
        let mut last = cursor;
        let mut bytes = 0;
        while let Some(r) = rows.next().await.map_err(store_err)? {
            let raw = get_text(&r, 1)?;
            bytes += raw.len();
            if bytes > 2 * 1024 * 1024 && !values.is_empty() {
                break;
            }
            let mut v = decode(&raw)?;
            last = r.get(0).map_err(store_err)?;
            v["sequence"] = json!(last);
            v["expiresAt"] = json!(r.get::<i64>(2).map_err(store_err)?);
            values.push(v);
        }
        return Ok(json!({"deliveries":values,"cursor":last}));
    }
    if who.peer {
        return Err(E::Unauthorized);
    }
    if op == "dlq" {
        if let Some(agent) = who.agent {
            if !who.operator && who.owner != agent {
                return Err(E::Unauthorized);
            }
            return dlq(tx, &who, agent, &p, now, cursor, limit).await;
        }
    }
    let (owner, c) = consumer(tx, name)
        .await?
        .ok_or_else(|| E::NotFound(name.into()))?;
    if owner != who.owner && !(op == "dlq" && who.operator) {
        return Err(E::Unauthorized);
    }
    match op {
        "subscribe" => {
            let ch = channel.ok_or_else(|| invalid("channel required"))?;
            let group = field(&p, "group")?.map(label).transpose()?;
            tx.execute("INSERT INTO bus_subscribers(channel,consumer,team,subscribed_at,updated_at) VALUES (?1,?2,?3,?4,?4) ON CONFLICT(channel,consumer) DO UPDATE SET team=excluded.team, updated_at=excluded.updated_at",params![ch,c.as_str(),group,now]).await?;
            Ok(json!({"subscribed":true,"channel":ch}))
        }
        "unsubscribe" => {
            let ch = channel.ok_or_else(|| invalid("channel required"))?;
            tx.execute(
                "DELETE FROM bus_subscribers WHERE channel=?1 AND consumer=?2",
                params![ch, c.as_str()],
            )
            .await?;
            tx.execute(
                "DELETE FROM delivery_obligations
                 WHERE recipient_agent_id=?1
                   AND state='queued'
                   AND json_extract(payload_json, '$.busEnvelope.channel')=?2",
                params![c.as_str(), ch],
            )
            .await?;
            Ok(json!({"unsubscribed":true,"channel":ch}))
        }
        "receive" => receive(tx, &c, &p, channel, now, limit).await,
        "ack" | "nack" => {
            settle(
                tx,
                &c,
                &p,
                cursor,
                op == "nack",
                now,
                policy.dm_cleanup_on_delivery,
            )
            .await
        }
        "dlq" => dlq(tx, &who, &c, &p, now, cursor, limit).await,
        _ => Err(invalid("unknown bus operation")),
    }
}

#[allow(clippy::too_many_arguments)]
async fn send(
    tx: &WriteTxn,
    who: &Principal<'_>,
    p: &Value,
    channel: Option<&str>,
    ephemeral: bool,
    now: i64,
    ttl: i64,
    channel_cap_ms: i64,
) -> Result<Value, E> {
    let to = field(p, "to")?.map(label).transpose()?;
    if to.is_some() == channel.is_some() {
        return Err(invalid("provide exactly one of to or channel"));
    }
    let payload = field(p, "payload")?.ok_or_else(|| invalid("payload required"))?;
    if payload.len() > 1024 * 1024
        || p["headers"].to_string().len() > 16384
        || p.to_string().len() > 2 * 1024 * 1024
    {
        return Err(invalid("envelope too large"));
    }
    if STANDARD.decode(payload).is_err() {
        return Err(invalid("invalid base64 payload"));
    }
    let key = field(p, "idempotencyKey")?;
    let fingerprint = sha256_hex_parts(&[&p.to_string()]);
    if let Some(k) = key {
        if k.is_empty() || k.len() > 256 {
            return Err(invalid("invalid idempotency key"));
        }
        if let Some(row) = one(tx
            .query(
                "SELECT fingerprint,result FROM bus_receipts WHERE owner=?1 AND k=?2",
                params![who.owner, k],
            )
            .await?)
        .await?
        {
            if get_text(&row, 0)? != fingerprint {
                return Err(E::Conflict(
                    "idempotency key reused for another envelope".into(),
                ));
            }
            return decode(&get_text(&row, 1)?);
        }
    }
    let id = new_message_id().0;
    let mut v = p.clone();
    v["id"] = json!(id);
    v["messageId"] = json!(id);
    v["origin"] = json!(who.name);
    v["acceptedAt"] = json!(now);
    let mut count = 0;
    let mut wake = vec![];
    let mut retain = DAY;
    if ephemeral {
        let k = field(p, "key")?
            .filter(|key| !key.is_empty() && key.len() <= 512)
            .ok_or_else(|| invalid("latest-value channel requires key"))?;
        tx.execute(
            "INSERT OR REPLACE INTO bus_latest(channel,k,envelope,expires) VALUES(?1,?2,?3,?4)",
            params![channel, k, v.to_string(), now + ttl],
        )
        .await?;
    } else {
        let mut rows = tx
            .query(
                "SELECT c.consumer,c.ttl,s.team,c.runtime FROM bus_consumers c
              LEFT JOIN bus_subscribers s ON s.consumer=c.consumer AND s.channel=?2
              WHERE c.name=?1 OR s.channel=?2 ORDER BY c.high_water,c.consumer",
                params![to, channel],
            )
            .await?;
        let mut recipients = Vec::new();
        let mut groups = std::collections::HashSet::new();
        while let Some(r) = rows.next().await.map_err(store_err)? {
            if get_opt_text(&r, 2)?.is_some_and(|g| !groups.insert(g)) {
                continue;
            }
            recipients.push((
                get_text(&r, 0)?,
                r.get::<i64>(1).map_err(store_err)?,
                get_opt_text(&r, 3)?,
            ));
        }
        drop(rows);
        if recipients.is_empty() && to.is_some() {
            return Err(E::NotFound("destination consumer".into()));
        }
        for (consumer, default, runtime) in recipients {
            let effective = if p.get("ttlMs").is_some() {
                ttl
            } else {
                default
            };
            // Freeze the admission deadline. A reload must not retroactively
            // shorten an outstanding lease or extend a bounded channel.
            let effective = if channel.is_some() {
                effective.min(channel_cap_ms)
            } else {
                effective
            };
            retain = retain.max(effective);
            v["ttlMs"] = json!(effective);
            // Compatibility messages have per-recipient metadata, the envelope ID stays shared.
            let (local, state, mut capsule) = if runtime.is_some() {
                let local = new_message_id().0;
                let adapter = who
                    .adapter
                    .ok_or_else(|| invalid("native delivery adapter unavailable"))?;
                let capsule = adapter(&local, &v)?;
                wake.push(json!([local, consumer]));
                (local, "pending", capsule)
            } else {
                (id.clone(), "queued", json!({"busEnvelope":v}))
            };
            capsule["producer"] = json!(who.owner);
            tx.execute(
                "INSERT INTO delivery_obligations
             (message_id,recipient_agent_id,payload_json,dedupe_key,state,created_at,updated_at,recipient_runtime_id)
             VALUES(?1,?2,?3,?4,?6,?5,?5,?7)",
                params![
                    local,
                    consumer.as_str(),
                    capsule.to_string(),
                    format!("{id}:{consumer}"),
                    now,state,runtime
                ],
            )
            .await?;
            count += 1;
        }
    }
    let mut result = json!({"id":id,"messageId":id,"admitted":true,"fanout":count});
    if let Some(k) = key.filter(|_| count > 0) {
        tx.execute(
            "INSERT INTO bus_receipts VALUES(?1,?2,?3,?4,?5)",
            params![who.owner, k, fingerprint, result.to_string(), now + retain],
        )
        .await?;
    }
    if !wake.is_empty() {
        result["rehydrate"] = Value::Array(wake);
    }
    Ok(result)
}

async fn receive(
    tx: &WriteTxn,
    c: &str,
    p: &Value,
    ch: Option<&str>,
    now: i64,
    limit: i64,
) -> Result<Value, E> {
    let lease = number(p, "leaseMs", 30_000, 1, 300_000)?;
    let mut rows=tx.query("SELECT b.seq,b.id,b.expires,d.attempt,d.payload_json FROM bus_positions b
      JOIN delivery_obligations d ON d.message_id=b.message_id AND d.recipient_agent_id=b.consumer
      WHERE b.consumer=?1 AND d.state='queued' AND (b.leased_until IS NULL OR b.leased_until<=?2)
      AND (?3 IS NULL OR json_extract(d.payload_json,'$.busEnvelope.channel')=?3) ORDER BY b.seq LIMIT ?4",
      params![c,now,ch,limit]).await?;
    let mut deliveries = Vec::new();
    let mut bytes = 0;
    while let Some(row) = rows.next().await.map_err(store_err)? {
        let capsule = get_text(&row, 4)?;
        bytes += capsule.len();
        if bytes > 2 * 1024 * 1024 && !deliveries.is_empty() {
            break;
        }
        let mut v = decode(&capsule)?["busEnvelope"].take();
        let expires = row.get::<i64>(2).map_err(store_err)?;
        let id = get_text(&row, 1)?;
        v["id"] = json!(id);
        v["deliveryId"] = json!(id);
        v["sequence"] = json!(row.get::<i64>(0).map_err(store_err)?);
        v["attempt"] = json!(row.get::<i64>(3).map_err(store_err)? + 1);
        v["expiresAt"] = json!(expires);
        v["leaseUntil"] = json!((now + lease).min(expires));
        deliveries.push(v);
    }
    drop(rows);
    for v in &deliveries {
        tx.execute(
            "UPDATE bus_positions SET leased_until=min(expires,?1) WHERE id=?2",
            params![now + lease, v["id"].as_str()],
        )
        .await?;
        tx.execute("UPDATE delivery_obligations SET attempt=attempt+1,updated_at=?1 WHERE message_id=?2 AND recipient_agent_id=?3",params![now,v["messageId"].as_str(),c]).await?;
    }
    Ok(json!({"deliveries":deliveries,"cursor":watermark(tx,c).await?}))
}

async fn watermark(tx: &WriteTxn, c: &str) -> Result<i64, E> {
    one(tx
        .query(
            "SELECT cursor FROM bus_consumers WHERE consumer=?1",
            params![c],
        )
        .await?)
    .await?
    .ok_or(E::Unauthorized)?
    .get(0)
    .map_err(store_err)
}
fn ids(p: &Value) -> Result<String, E> {
    let list = p["ids"]
        .as_array()
        .filter(|l| {
            !l.is_empty()
                && l.len() <= 100
                && l.iter().all(|v| v.as_str().is_some_and(|v| !v.is_empty()))
        })
        .ok_or_else(|| invalid("provide delivery ids"))?;
    Ok(json!(list).to_string())
}
async fn settle(
    tx: &WriteTxn,
    c: &str,
    p: &Value,
    cursor: i64,
    nack: bool,
    now: i64,
    cleanup_dm: bool,
) -> Result<Value, E> {
    let selected = if p.get("cursor").is_some() {
        if p.get("ids").is_some() || nack {
            return Err(invalid("use ids or an ack cursor"));
        }
        if one(tx.query("SELECT 1 FROM bus_positions WHERE consumer=?1 AND seq<=?2 AND leased_until IS NULL LIMIT 1",params![c,cursor]).await?).await?.is_some(){
            return Err(E::Conflict("cursor crosses an unreceived delivery".into()))
        }
        "[]".to_string()
    } else {
        ids(p)?
    };
    if !nack {
        tx.execute(
            "INSERT INTO core_delivery_receipts
               (message_id,recipient_agent_id,delivered_at,stage,settled_at)
             SELECT d.message_id,d.recipient_agent_id,?4,'delivered',?4
             FROM delivery_obligations d WHERE d.recipient_agent_id=?1 AND d.state='queued'
               AND d.message_id IN (SELECT message_id FROM bus_positions
                 WHERE consumer=?1 AND leased_until IS NOT NULL
                   AND (id IN (SELECT value FROM json_each(?2)) OR seq<=?3))
             ON CONFLICT(message_id,recipient_agent_id) DO UPDATE
               SET delivered_at=excluded.delivered_at,stage=excluded.stage,settled_at=excluded.settled_at
               WHERE core_delivery_receipts.delivered_at IS NULL",
            params![c, selected.as_str(), cursor, now],
        ).await?;
    }
    // Opted-out direct sends leave a terminal payload, never a receivable
    // position. They do not pin a consumer cursor or cause another delivery.
    let retained = if !nack && !cleanup_dm {
        let saved = tx
            .execute(
                "UPDATE delivery_obligations SET state='delivered', updated_at=?4
             WHERE recipient_agent_id=?1 AND state='queued'
             AND json_extract(payload_json,'$.busEnvelope.channel') IS NULL
             AND message_id IN (SELECT message_id FROM bus_positions
               WHERE consumer=?1 AND leased_until IS NOT NULL
               AND (id IN (SELECT value FROM json_each(?2)) OR seq<=?3))",
                params![c, selected.as_str(), cursor, now],
            )
            .await?;
        if saved > 0 {
            tx.execute(
                "DELETE FROM bus_positions WHERE consumer=?1 AND leased_until IS NOT NULL
                AND (id IN (SELECT value FROM json_each(?2)) OR seq<=?3)
                AND message_id IN (SELECT message_id FROM delivery_obligations
                 WHERE recipient_agent_id=?1 AND state='delivered')",
                params![c, selected.as_str(), cursor],
            )
            .await?;
            tx.execute(
                "UPDATE bus_consumers SET cursor=coalesce(
                (SELECT min(seq)-1 FROM bus_positions WHERE consumer=?1),high_water)
                WHERE consumer=?1",
                params![c],
            )
            .await?;
        }
        saved
    } else {
        0
    };
    let count=tx.execute(if nack{
        "UPDATE bus_positions SET leased_until=NULL WHERE consumer=?1 AND leased_until IS NOT NULL
          AND (id IN (SELECT value FROM json_each(?2)) OR seq<=?3)"
    }else{
        "DELETE FROM delivery_obligations WHERE recipient_agent_id=?1 AND state='queued'
          AND message_id IN (SELECT message_id FROM bus_positions WHERE consumer=?1 AND leased_until IS NOT NULL
            AND (id IN (SELECT value FROM json_each(?2)) OR seq<=?3))"
    },params![c,selected,cursor]).await?;
    Ok(json!({"count":count+retained,"cursor":watermark(tx,c).await?}))
}

async fn dlq(
    tx: &WriteTxn,
    who: &Principal<'_>,
    c: &str,
    p: &Value,
    now: i64,
    cursor: i64,
    limit: i64,
) -> Result<Value, E> {
    let action = field(p, "action")?.unwrap_or("list");
    let all = p["all"] == true;
    if all && p.get("ids").is_some() {
        return Err(invalid("choose ids or all"));
    }
    let selected = if action == "list" || (all && action != "peek") {
        "[]".to_string()
    } else {
        ids(p)?
    };
    if matches!(action, "list" | "peek") {
        let mut rows = tx
            .query(
                "SELECT seq,id,envelope_id,attempt,expired,reason,
            CASE WHEN ?1 THEN capsule END,origin FROM bus_dead WHERE consumer=?2 AND seq>?3
            AND (NOT ?1 OR id IN (SELECT value FROM json_each(?4))) ORDER BY seq LIMIT ?5",
                params![
                    i64::from(action == "peek"),
                    c,
                    cursor,
                    selected,
                    if action == "peek" { 1 } else { limit }
                ],
            )
            .await?;
        let mut entries = Vec::new();
        let mut last = cursor;
        while let Some(r) = rows.next().await.map_err(store_err)? {
            last = r.get(0).map_err(store_err)?;
            let mut item = if let Some(capsule) = get_opt_text(&r, 6)? {
                let mut raw = decode(&capsule)?;
                if raw["busEnvelope"].is_object() {
                    raw["busEnvelope"].take()
                } else {
                    json!({"message":raw})
                }
            } else {
                json!({})
            };
            item["sequence"] = json!(last);
            item["id"] = json!(get_text(&r, 1)?);
            item["messageId"] = json!(get_text(&r, 2)?);
            item["attempt"] = json!(r.get::<i64>(3).map_err(store_err)?);
            item["deadLetteredAt"] = json!(r.get::<i64>(4).map_err(store_err)?);
            item["reason"] = json!(get_text(&r, 5)?);
            item["origin"] = json!(get_opt_text(&r, 7)?);
            entries.push(item);
        }
        return Ok(json!({"entries":entries,"cursor":last}));
    }
    if !matches!(action, "discard" | "expire" | "requeue") {
        return Err(invalid("invalid DLQ action"));
    }
    let count = tx
        .execute(
            "INSERT INTO bus_audit SELECT id,envelope_id,consumer,?4,?5,?6,origin FROM bus_dead
        WHERE consumer=?1 AND (?2 OR id IN (SELECT value FROM json_each(?3)))",
            params![c, i64::from(all), selected.as_str(), who.owner, action, now],
        )
        .await?;
    let mut rehydrate = Vec::new();
    if action == "requeue" {
        let mut rows = tx
            .query(
                "SELECT message_id FROM bus_dead WHERE consumer=?1 AND adapter!='queued'
            AND (?2 OR id IN (SELECT value FROM json_each(?3))) ORDER BY seq",
                params![c, i64::from(all), selected.as_str()],
            )
            .await?;
        while let Some(r) = rows.next().await.map_err(store_err)? {
            rehydrate.push(json!([get_text(&r, 0)?, c]))
        }
        drop(rows);
        tx.execute(
            "INSERT INTO delivery_obligations(message_id,recipient_agent_id,recipient_runtime_id,
            payload_json,dedupe_key,attempt,state,created_at,updated_at)
            SELECT message_id,consumer,runtime,CASE WHEN json_type(capsule,'$.busEnvelope')='object'
            THEN json_set(capsule,'$.busEnvelope.acceptedAt',?4,'$.retryAt',?4)
            ELSE json_set(capsule,'$.retryAt',?4) END,dedupe,attempt,
            CASE WHEN adapter='queued' THEN 'queued' ELSE 'pending' END,?4,?4 FROM bus_dead
            WHERE consumer=?1 AND (?2 OR id IN (SELECT value FROM json_each(?3))) ORDER BY seq",
            params![c, i64::from(all), selected.as_str(), now],
        )
        .await?;
    }
    tx.execute("DELETE FROM bus_dead WHERE consumer=?1 AND (?2 OR id IN (SELECT value FROM json_each(?3)))",
        params![c,i64::from(all),selected]).await?;
    Ok(json!({"count":count,"rehydrate":rehydrate}))
}
