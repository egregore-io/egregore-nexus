"""T-1868 9A1. Read-only contract probe. No row values are printed."""
import argparse
import sqlite3
from itertools import zip_longest
from contextlib import closing
from pathlib import Path

TABLES = Path(__file__).with_name("tables.txt")
MARKER = (13, "im_messaging_core_v1")
# Runtime-DDL tables created lazily on gateway.db (classified in tables.txt as retire-review,
# allowed when present on live copies and gated by cutoverDrainFence before retirement).
RUNTIME_OPTIONAL_TABLES = frozenset({"hook_receipt_merge_inflight"})
# Ratified core, identities, and accounts shared read views (T-1868 Slice 1a + 1b).
# Only request the fields needed by the consumer. Account references are not secrets.
AVAILABLE = {
    "core_shared_sessions_v1": "session_id agent_id harness presence active started_at stopped_at",
    "core_shared_delivery_v1": "message_id recipient_agent_id recipient_runtime_id state attempt updated_at",
    "core_shared_thread_messages_v1": "message_id kind from_name from_agent_id to_name to_agent_id thread_id topic summary body provenance_json created_at metadata_json mention_json project",
    "core_shared_delivery_receipts_v1": "message_id recipient_agent_id delivered_at stage settled_at",
    "core_shared_threads_v1": "thread_id name project archived_at created_at updated_at",
    "core_shared_thread_members_v1": "thread_id agent_id session_name joined_at left_at",
    "core_shared_topics_v1": "topic project owner created_at updated_at",
    "core_shared_topic_subscriptions_v1": "topic agent_id group_name cursor created_at updated_at",
    "core_shared_runtime_status_v1": "runtime_id session_id agent_id harness mode backend status started_at updated_at account_ref model_report_revision supervision_revision",
    "identities_directory_v1": "agent_id name tier status active_session_id updated_at",
    "accounts_references_v1": "account_id harness label is_default updated_at",
    "accounts_bindings_v1": "agent_id account_id mode updated_at",
}
# Proposed contracts not yet published by their owners.
PROPOSED = {
    "identities_metadata_v1": "agent_id metadata_json revision updated_at",
    "identities_subject_bindings_v1": "provider external_user_id principal_id display_name created_at",
}


def readonly(path):
    db = sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True, timeout=1)
    db.execute("PRAGMA query_only=ON")
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("BEGIN")
    return db


def check_gateway(db):
    expected = [line.split()[0] for line in TABLES.read_text().splitlines()]
    actual = {r[0] for r in db.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'")}
    expected_set = set(expected)
    required = expected_set - RUNTIME_OPTIONAL_TABLES
    if (
        len(expected) != 74
        or len(expected_set) != 74
        or not required.issubset(actual)
        or not actual.issubset(expected_set)
    ):
        raise ValueError("Gateway table inventory differs from the reviewed 74 tables")
    if db.execute("SELECT version,name FROM gateway_schema_migrations LIMIT 2").fetchall() != [MARKER]:
        raise ValueError("Gateway migration marker mismatch")


def gaps(db, contracts):
    result = []
    for name, spec in contracts.items():
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE type='view' AND name=?", (name,)).fetchone():
            result.append(name + " missing view")
            continue
        fields = {r[1] for r in db.execute(f'PRAGMA table_info("{name}")')}
        missing = sorted(set(spec.split()) - fields)
        if missing:
            result.append(name + " missing columns " + ",".join(missing))
            continue
        db.execute(f'SELECT {",".join(spec.split())} FROM "{name}" LIMIT 0')
    return result


# Only equivalent columns and keys can participate. Never equate session and
# runtime IDs or compare a pending obligation to a settled outcome.
PAIRS = {
    "bus_messages": ("core_shared_thread_messages_v1", "message_id", "message_id kind from_name from_agent_id to_name to_agent_id thread_id topic summary body provenance_json created_at metadata_json mention_json"),
    "delivery_outcomes": ("core_shared_delivery_receipts_v1", "message_id,recipient_agent_id", "message_id recipient_agent_id delivered_at stage settled_at"),
    "threads": ("core_shared_threads_v1", "thread_id", "thread_id name archived_at created_at updated_at"),
    "thread_members": ("core_shared_thread_members_v1", "thread_id,agent_id", "thread_id agent_id joined_at left_at"),
    "topics": ("core_shared_topics_v1", "topic", "topic created_at updated_at"),
    "topic_subscriptions": ("core_shared_topic_subscriptions_v1", "topic,agent_id,group_name", "topic agent_id group_name cursor created_at updated_at"),
    "agent_metadata": ("identities_metadata_v1", "agent_id", "agent_id metadata_json revision updated_at"),
    "subject_bindings": ("identities_subject_bindings_v1", "provider,external_user_id", "provider external_user_id principal_id display_name created_at"),
}


def matches(gateway, owner, table):
    view, key, projection = PAIRS[table]
    cols = projection.split()
    indices = [cols.index(field) for field in key.split(",")]
    def rows(db, source):
        return db.execute(f'SELECT {",".join(cols)} FROM "{source}" ORDER BY {key}')
    previous = None
    for left, right in zip_longest(rows(gateway, table), rows(owner, view)):
        if left != right or any(type(a) != type(b) for a, b in zip(left, right)):
            return False
        identity = tuple(left[i] for i in indices)
        # Subscriptions may be keyed to a group or an agent.
        missing_key = (identity[0] is None or identity[1:] == (None, None)
                       if table == "topic_subscriptions" else None in identity)
        if previous == identity or missing_key:
            return False
        previous = identity
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gateway", type=Path)
    parser.add_argument("persistent", type=Path)
    parser.add_argument("--compare-fixtures", action="store_true",
                        help="Compare paired, frozen synthetic databases only")
    args = parser.parse_args()
    try:
        with closing(readonly(args.gateway)) as gateway, closing(readonly(args.persistent)) as owner:
            check_gateway(gateway)
            existing = gaps(owner, AVAILABLE)
            proposed = gaps(owner, PROPOSED)
            for issue in existing + proposed:
                print(issue)
            print(f"Gateway v{MARKER[0]} inventory matched. Existing gaps {len(existing)}, proposed gaps {len(proposed)}.")
            if existing or proposed:
                return 1
            if args.compare_fixtures:
                failed = [table for table in PAIRS if not matches(gateway, owner, table)]
                print("Mismatched projections:", failed)
                return int(bool(failed))
            return 0
    except (OSError, ValueError, sqlite3.Error) as exc:
        print("Contract check failed:", exc)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
