-- The payload authority remains delivery_obligations, including for pull consumers.
-- Positions are independent of message identity: requeue always gets a new delivery id.
CREATE TABLE IF NOT EXISTS bus_consumers(
  name TEXT PRIMARY KEY, owner TEXT NOT NULL, consumer TEXT UNIQUE NOT NULL,
  ttl INTEGER NOT NULL DEFAULT 1800000, cursor INTEGER NOT NULL DEFAULT 0,
  high_water INTEGER NOT NULL DEFAULT 0, runtime TEXT
);
CREATE TABLE IF NOT EXISTS bus_channels(
  channel TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('normal','ephemeral')),
  owner TEXT NOT NULL, project TEXT, created_at INTEGER, updated_at INTEGER
);
INSERT OR IGNORE INTO bus_channels(channel,kind,owner) VALUES
 ('sys.delivery.expired','ephemeral','system'),
 ('sys.agent.status','ephemeral','system'), ('sys.agent.lifecycle','ephemeral','system'),
 ('sys.link.status','ephemeral','system'), ('sys.runtime.model','ephemeral','system'),
 ('sys.permissions','ephemeral','system');
CREATE TABLE IF NOT EXISTS bus_subscribers(
  channel TEXT NOT NULL, consumer TEXT NOT NULL, team TEXT, subscribed_at INTEGER,
  updated_at INTEGER,
  PRIMARY KEY(channel,consumer)
);
CREATE TABLE IF NOT EXISTS bus_positions(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL,
  message_id TEXT NOT NULL, consumer TEXT NOT NULL, expires INTEGER NOT NULL,
  leased_until INTEGER, UNIQUE(message_id,consumer)
);
CREATE INDEX IF NOT EXISTS bus_receive ON bus_positions(consumer,seq);
CREATE INDEX IF NOT EXISTS bus_expire ON bus_positions(expires);
CREATE INDEX IF NOT EXISTS bus_leases ON bus_positions(leased_until) WHERE leased_until IS NOT NULL;
CREATE TABLE IF NOT EXISTS bus_dead(
  seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, message_id TEXT NOT NULL,
  consumer TEXT NOT NULL, runtime TEXT, capsule TEXT NOT NULL, dedupe TEXT NOT NULL,
  attempt INTEGER NOT NULL, adapter TEXT NOT NULL, expired INTEGER NOT NULL,
  reason TEXT NOT NULL,
  envelope_id TEXT GENERATED ALWAYS AS (
    coalesce(json_extract(capsule,'$.busEnvelope.messageId'),message_id)) STORED,
  origin TEXT GENERATED ALWAYS AS (
    coalesce(json_extract(capsule,'$.message.from'),json_extract(capsule,'$.busEnvelope.origin'),
             json_extract(capsule,'$.from'))) STORED
);
CREATE INDEX IF NOT EXISTS bus_dead_by_owner ON bus_dead(consumer,seq);
CREATE INDEX IF NOT EXISTS bus_dead_by_time ON bus_dead(expired);
CREATE TABLE IF NOT EXISTS bus_latest(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, channel TEXT NOT NULL, k TEXT NOT NULL,
  envelope TEXT NOT NULL, expires INTEGER NOT NULL, audience TEXT, UNIQUE(channel,k)
);
CREATE INDEX IF NOT EXISTS bus_latest_expire ON bus_latest(expires);
CREATE INDEX IF NOT EXISTS bus_latest_channel ON bus_latest(channel,seq);
-- The producer identity belongs to the admission capsule, never to a client header.
-- A timeout notice carries no application content and cannot itself dead-letter.
CREATE TRIGGER IF NOT EXISTS bus_expiry_notice AFTER INSERT ON bus_dead
BEGIN
  INSERT INTO bus_latest(channel,k,envelope,expires,audience)
  SELECT 'sys.delivery.expired', NEW.id,
    json_object('channel','sys.delivery.expired','key',NEW.id,'origin','nexus',
       'payload','','acceptedAt',NEW.expired,'messageId',NEW.envelope_id,
       'destination',coalesce(json_extract(NEW.capsule,'$.busEnvelope.to'),
         (SELECT name FROM bus_consumers WHERE consumer=NEW.consumer),NEW.consumer),
       'reason',NEW.reason),NEW.expired+86400000,json_extract(NEW.capsule,'$.producer')
  WHERE EXISTS (SELECT 1 FROM bus_consumers WHERE owner=json_extract(NEW.capsule,'$.producer'));
END;
CREATE TABLE IF NOT EXISTS bus_receipts(
  owner TEXT NOT NULL, k TEXT NOT NULL, fingerprint TEXT NOT NULL, result TEXT NOT NULL,
  expires INTEGER NOT NULL, PRIMARY KEY(owner,k)
);
CREATE INDEX IF NOT EXISTS bus_receipt_expire ON bus_receipts(expires);
CREATE INDEX IF NOT EXISTS bus_native_rollback ON bus_receipts(result) WHERE fingerprint='native';
CREATE TABLE IF NOT EXISTS bus_audit(
  id TEXT NOT NULL, message_id TEXT NOT NULL, consumer TEXT NOT NULL, actor TEXT NOT NULL,
  outcome TEXT NOT NULL, at INTEGER NOT NULL, origin TEXT
);
CREATE INDEX IF NOT EXISTS bus_audit_time ON bus_audit(at);

CREATE TRIGGER IF NOT EXISTS bus_allocate AFTER INSERT ON delivery_obligations
BEGIN
  DELETE FROM bus_dead WHERE message_id=NEW.message_id AND consumer=NEW.recipient_agent_id;
  INSERT INTO bus_positions(id,message_id,consumer,expires)
  VALUES(lower(hex(randomblob(16))),NEW.message_id,NEW.recipient_agent_id,
    coalesce(CASE WHEN json_valid(NEW.payload_json)
      THEN json_extract(NEW.payload_json,'$.retryAt') END,NEW.created_at)
    + coalesce(CASE WHEN json_valid(NEW.payload_json)
      THEN json_extract(NEW.payload_json,'$.busEnvelope.ttlMs') END,
      (SELECT ttl FROM bus_consumers WHERE consumer=NEW.recipient_agent_id),1800000));
  UPDATE bus_consumers SET high_water=(SELECT seq FROM bus_positions
    WHERE message_id=NEW.message_id AND consumer=NEW.recipient_agent_id)
    WHERE consumer=NEW.recipient_agent_id;
  INSERT INTO bus_receipts(owner,k,fingerprint,result,expires)
    SELECT json_extract(NEW.payload_json,'$.admission.owner'),
           json_extract(NEW.payload_json,'$.admission.key'),'native',NEW.message_id,
           NEW.created_at+max(86400000,json_extract(NEW.payload_json,'$.busEnvelope.ttlMs'))
    WHERE CASE WHEN json_valid(NEW.payload_json)
      THEN json_extract(NEW.payload_json,'$.admission.at')=NEW.created_at END
    ON CONFLICT(owner,k) DO UPDATE SET result=excluded.result,expires=excluded.expires
      WHERE bus_receipts.expires<=NEW.created_at;
  SELECT RAISE(ABORT,'duplicate admission') WHERE changes()=0 AND
    CASE WHEN json_valid(NEW.payload_json)
      THEN json_extract(NEW.payload_json,'$.admission.at')=NEW.created_at END;
END;
CREATE TRIGGER IF NOT EXISTS bus_settle AFTER DELETE ON delivery_obligations
BEGIN
  DELETE FROM bus_positions WHERE message_id=OLD.message_id AND consumer=OLD.recipient_agent_id;
  UPDATE bus_consumers SET cursor=coalesce(
    (SELECT min(seq)-1 FROM bus_positions WHERE consumer=OLD.recipient_agent_id),high_water)
    WHERE consumer=OLD.recipient_agent_id;
END;
-- Existing unacknowledged work survives an in-place upgrade.
INSERT OR IGNORE INTO bus_positions(id,message_id,consumer,expires)
 SELECT lower(hex(randomblob(16))),message_id,recipient_agent_id,created_at+1800000
 FROM delivery_obligations WHERE state <> 'delivered' ORDER BY created_at,message_id;
