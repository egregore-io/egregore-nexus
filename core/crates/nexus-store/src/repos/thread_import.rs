//! T-1868. Offline history transfer. Use only a frozen Gateway snapshot and a staged
//! core database. The caller owns cutover and must leave the old writer authoritative
//! until both datasets validate. No dispatch, tombstones or cleanup during import.
use crate::{
    error::{store_err, store_msg},
    state::Store,
};
use libsql::{params, params_from_iter, Connection, Value};
use nexus_common::NexusError;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
type Result<T> = std::result::Result<T, NexusError>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Dataset {
    Threads,
    Receipts,
}

impl Dataset {
    fn name(self) -> &'static str {
        match self {
            Self::Threads => "core_thread_messages",
            Self::Receipts => "core_delivery_receipts",
        }
    }
    fn columns(self) -> &'static str {
        match self {
 Self::Threads=>"message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,project,sender_session_id,idempotency_key",
 Self::Receipts=>"message_id,recipient_agent_id,delivered_at,stage,settled_at"}
    }
    fn keys(self) -> usize {
        if self == Self::Threads {
            1
        } else {
            2
        }
    }
    fn header(self) -> Vec<u8> {
        format!("nexus-history-v1/{}/{}\n", self.name(), self.columns()).into_bytes()
    }
    fn source(self) -> &'static str {
        match self {
 Self::Threads=>"SELECT message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json,NULL,NULL,NULL FROM bus_messages WHERE kind='thread' OR thread_id IS NOT NULL",
 Self::Receipts=>"SELECT message_id,recipient_agent_id,CASE WHEN state IN ('delivered','acked') THEN settled_at ELSE NULL END,state,settled_at FROM delivery_outcomes WHERE settled_at IS NOT NULL"}
    }
}

// Keep the exchange independent of SQL syntax and driver-specific type codes.
// Neither durable dataset permits REALs or blobs.
fn encode(row: &[Value]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for field in row {
        let number;
        let (tag, bytes): (u8, &[u8]) = match field {
            Value::Null => (0, &[]),
            Value::Integer(i) => {
                number = i.to_be_bytes();
                (1, &number)
            }
            Value::Text(s) => (3, s.as_bytes()),
            _ => return Err(store_msg("invalid durable history type")),
        };
        out.push(tag);
        out.extend((bytes.len() as u64).to_be_bytes());
        out.extend(bytes);
    }
    Ok(out)
}
fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if n > buf.len() {
        return Err(store_msg("truncated history frame"));
    }
    let (part, rest) = buf.split_at(n);
    *buf = rest;
    Ok(part)
}
fn size(buf: &mut &[u8]) -> Result<usize> {
    let bytes = take(buf, 8)?.try_into().map_err(store_msg)?;
    usize::try_from(u64::from_be_bytes(bytes)).map_err(store_msg)
}
fn decode(set: Dataset, mut buf: &[u8]) -> Result<Vec<Value>> {
    let mut row = Vec::new();
    for column in set.columns().split(',') {
        let tag = take(&mut buf, 1)?[0];
        let n = size(&mut buf)?;
        let field = take(&mut buf, n)?;
        let time = matches!(column, "created_at" | "delivered_at" | "settled_at");
        let v = match tag {
            0 if n == 0 => Value::Null,
            1 if time && n == 8 => {
                Value::Integer(i64::from_be_bytes(field.try_into().map_err(store_msg)?))
            }
            3 if !time => Value::Text(std::str::from_utf8(field).map_err(store_msg)?.to_owned()),
            _ => return Err(store_msg("invalid history field")),
        };
        row.push(v)
    }
    let text = |i: usize| matches!(&row[i],Value::Text(s) if !s.trim().is_empty());
    if !buf.is_empty() || !text(0) || !text(1) {
        return Err(store_msg("invalid history key or frame"));
    }
    match set {
        Dataset::Threads if row[1] != Value::Text("thread".into()) || !text(6) => {
            return Err(store_msg("unresolved thread"))
        }
        Dataset::Receipts
            if !text(3)
                || (!matches!(&row[3],Value::Text(s) if s=="delivered"||s=="acked")
                    && row[2] != Value::Null) =>
        {
            return Err(store_msg("invalid receipt"))
        }
        _ => {}
    }
    Ok(row)
}

/// A sorted, content-addressed exchange for a frozen migration snapshot.
/// Call once per dataset. Never log the bytes, keys or message content.
pub struct Archive {
    set: Dataset,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}
impl Archive {
    pub fn len(&self) -> usize {
        self.rows.len()
    }
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
    fn add(&mut self, bytes: Vec<u8>) -> Result<()> {
        let row = decode(self.set, &bytes)?;
        let key = encode(&row[..self.set.keys()])?;
        if self.rows.insert(key, bytes).is_some() {
            return Err(store_msg("duplicate history key"));
        }
        Ok(())
    }
    pub fn write_to(&self, mut out: impl std::io::Write) -> Result<()> {
        out.write_all(&self.set.header()).map_err(store_msg)?;
        for bytes in self.rows.values() {
            out.write_all(&(bytes.len() as u64).to_be_bytes())
                .map_err(store_msg)?;
            out.write_all(bytes).map_err(store_msg)?;
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<[u8; 32]> {
        let mut h = Sha256::new();
        self.write_to(&mut h)?;
        Ok(h.finalize().into())
    }
    pub fn read(set: Dataset, bytes: &[u8], expected: [u8; 32]) -> Result<Self> {
        let mut buf = bytes
            .strip_prefix(set.header().as_slice())
            .ok_or_else(|| store_msg("history version mismatch"))?;
        let mut data = Self {
            set,
            rows: BTreeMap::new(),
        };
        while !buf.is_empty() {
            let len = size(&mut buf)?;
            data.add(take(&mut buf, len)?.to_vec())?
        }
        if data.digest()? != expected {
            return Err(store_msg("history digest mismatch"));
        }
        Ok(data)
    }
    async fn collect(set: Dataset, mut rows: libsql::Rows) -> Result<Self> {
        let mut data = Self {
            set,
            rows: BTreeMap::new(),
        };
        while let Some(row) = rows.next().await.map_err(store_err)? {
            data.add(encode(&fields(&row, set)?)?)?;
        }
        Ok(data)
    }
    pub async fn gateway(snapshot: &Connection, set: Dataset) -> Result<Self> {
        Self::collect(
            set,
            snapshot.query(set.source(), ()).await.map_err(store_err)?,
        )
        .await
    }
    pub async fn export(store: &Store, set: Dataset) -> Result<Self> {
        let sql = format!("SELECT {} FROM {}", set.columns(), set.name());
        Self::collect(
            set,
            store
                .identity_conn()
                .query(&sql, ())
                .await
                .map_err(store_err)?,
        )
        .await
    }
}
fn fields(row: &libsql::Row, set: Dataset) -> Result<Vec<Value>> {
    set.columns()
        .split(',')
        .enumerate()
        .map(|(i, _)| row.get_value(i as i32).map_err(store_err))
        .collect()
}

impl Archive {
    /// Run exclusively on a staged database. Retry the same frozen generation after
    /// interruption. Already committed ranges are compared again, never overwritten.
    pub async fn import(&self, store: &Store, generation: &str) -> Result<usize> {
        if generation.trim().is_empty() {
            return Err(store_msg("missing migration generation"));
        }
        let set = self.set;
        let columns = set.columns();
        let table = set.name();
        let binds = (1..=columns.split(',').count())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let insert = format!("INSERT INTO {table} ({columns}) VALUES ({binds})");
        let predicate = if set == Dataset::Threads {
            "message_id=?1"
        } else {
            "message_id=?1 AND recipient_agent_id=?2"
        };
        let select = format!("SELECT {columns} FROM {table} WHERE {predicate}");
        let mut inserted = 0;
        let mut pending = self.rows.values().peekable();
        while pending.peek().is_some() {
            let tx = store.begin_identity_write_txn("history_import").await?;
            let result=async {
 for bytes in pending.by_ref().take(64){
 let row=decode(set,bytes)?;
 let key=||params_from_iter(row[..set.keys()].iter().cloned());
 let existing=tx.query(&select,key()).await?.next().await.map_err(store_err)?;
 let added=existing.is_none();
 if added{
 tx.execute(&insert,params_from_iter(row.iter().cloned())).await?;
 inserted+=1;
 }
 let actual=tx.query(&select,key()).await?.next().await.map_err(store_err)?.ok_or_else(||store_msg("missing imported row"))?;
 if encode(&fields(&actual,set)?)?!=*bytes{return Err(store_msg("history content conflict"))}
 let recipient=if set==Dataset::Threads{Value::Text(String::new())}else{row[1].clone()};
 let digest=hex::encode(Sha256::digest(bytes));
 let changed=tx.execute("INSERT INTO core_history_imports
 (migration_id,dataset,message_id,recipient_key,row_digest,inserted)
 VALUES (?1,?2,?3,?4,?5,?6)
 ON CONFLICT(migration_id,dataset,message_id,recipient_key) DO UPDATE SET row_digest=excluded.row_digest
 WHERE core_history_imports.row_digest=excluded.row_digest",
 params![generation,table,row[0].clone(),recipient,digest,i64::from(added)]).await?;
 if changed!=1{return Err(store_msg("history generation conflict"))}
 }
 Ok::<(),NexusError>(())
 }.await;
            if let Err(err) = result {
                tx.rollback(&err).await?;
                return Err(err);
            }
            tx.commit().await?;
        }
        let key = if set == Dataset::Threads {
            "l.recipient_key=''"
        } else {
            "l.recipient_key=t.recipient_agent_id"
        };
        let qualified = columns
            .split(',')
            .map(|c| format!("t.{c}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql=format!("SELECT {qualified} FROM {table} t JOIN core_history_imports l ON l.message_id=t.message_id AND {key} WHERE l.migration_id=?1 AND l.dataset=?2");
        let rows = store
            .identity_conn()
            .query(&sql, params![generation, table])
            .await
            .map_err(store_err)?;
        let actual = Self::collect(set, rows).await?;
        if actual.len() != self.len() || actual.digest()? != self.digest()? {
            return Err(store_msg("history cohort parity failed"));
        }
        tracing::info!(target:"nexus_store::history",dataset=table,inserted,verified=self.len(),"history.import.verified");
        Ok(inserted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon_store::DaemonStore;
    #[tokio::test]
    async fn gateway_history_portable_replay() {
        let db = libsql::Builder::new_local(":memory:")
            .build()
            .await
            .unwrap();
        let old = db.connect().unwrap();
        old.execute_batch("CREATE TABLE bus_messages(message_id,kind,from_name,from_agent_id,to_name,to_agent_id,thread_id,topic,summary,body,provenance_json,created_at,metadata_json,mention_json);
 INSERT INTO bus_messages VALUES('t','thread','n',NULL,NULL,NULL,'th',NULL,'','café','{}',1780000000001,'{}','[]'),
 ('d','dm','n',NULL,'a',NULL,NULL,NULL,NULL,'private','{}',2,'{}','[]');
 CREATE TABLE delivery_outcomes(message_id,recipient_agent_id,state,settled_at);
 INSERT INTO delivery_outcomes VALUES('t','a','delivered',12),('t','b','error',15),('d','c','unknown',16),('d','d','pending',NULL);").await.unwrap();
        let scratch = std::env::temp_dir().join(format!("t1868-{}", std::process::id()));
        std::fs::create_dir(&scratch).unwrap();
        {
            let db = DaemonStore::open(scratch.join("nexus.db").to_str().unwrap())
                .await
                .unwrap();
            let store = db.identity();
            for (set, count) in [(Dataset::Threads, 1), (Dataset::Receipts, 3)] {
                let src = Archive::gateway(&old, set).await.unwrap();
                assert_eq!(src.len(), count);
                let mut bytes = vec![];
                src.write_to(&mut bytes).unwrap();
                let hash = src.digest().unwrap();
                let archive = Archive::read(set, &bytes, hash).unwrap();
                assert_eq!(archive.import(store, "trial").await.unwrap(), count);
                assert_eq!(archive.import(store, "trial").await.unwrap(), 0);
                assert_eq!(
                    Archive::export(store, set).await.unwrap().digest().unwrap(),
                    hash
                );
                bytes.pop();
                assert!(Archive::read(set, &bytes, hash).is_err());
            }
            let n = store
                .conn
                .query(
                    "SELECT COUNT(*) FROM core_delivery_receipts WHERE delivered_at IS NOT NULL",
                    (),
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>(0)
                .unwrap();
            assert_eq!(n, 1);
            old.execute(
                "UPDATE bus_messages SET body='conflict' WHERE message_id='t'",
                (),
            )
            .await
            .unwrap();
            assert!(Archive::gateway(&old, Dataset::Threads)
                .await
                .unwrap()
                .import(store, "trial")
                .await
                .is_err());
        }
        std::fs::remove_dir_all(scratch).unwrap();
    }
}
