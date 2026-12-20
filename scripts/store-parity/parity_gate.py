"""T-1868 9A2: Deterministic binary-tuple parity comparator, migration ledger check,
and reverse-changelog rollback verifier.

Operates strictly on isolated, PID-cleared, WAL-consistent SQLite copies (never live ~/.nexus).
Implements exact 9A2 binary tuple rules:
- Type tags: 0=NULL (len 0), 1=INT (signed 64-bit BE, len 8), 2=REAL (IEEE-754 binary64 BE,
  rejecting NaN/Inf, preserving -0.0 vs +0.0), 3=TEXT (UTF-8, empty string distinct from NULL),
  4=BLOB (raw bytes).
- Lexicographic sort on binary-encoded full key tuple (identical comparator on both sides).
- Enforces the 4 keyless table tuples:
    * topic_subscriptions: (topic, agent_id, group_name) — rejects missing topic, both
      recipients NULL, and duplicate encoded tuples even if SQLite allows duplicate NULLs.
    * principal_aliases: (alias)
    * subject_bindings: (provider, external_user_id)
    * transport_lane_bindings: (provider, external_chat_id, account_id)
- Separates imported cohort vs pre-existing destination-only counts and SHA-256 digests.
- Auth tables redact all row values and emit only counts + pass/fail.
- Reverse-changelog replay verifies post-switch writes (insert, update, delete tombstone,
  revocation) with contiguous sequence enforcement and exact digest parity against the
  replayed legacy copy.
"""
from __future__ import annotations

import hashlib
import math
import sqlite3
import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

# Exact 9A2 ordered key tuples for the four keyless Gateway tables.
KEYLESS_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    "topic_subscriptions": ("topic", "agent_id", "group_name"),
    "principal_aliases": ("alias",),
    "subject_bindings": ("provider", "external_user_id"),
    "transport_lane_bindings": ("provider", "external_chat_id", "account_id"),
}

# Auth-sensitive tables whose row values/key bodies must never appear in reports or logs.
AUTH_REDACTED_TABLES: frozenset[str] = frozenset({
    "credentials",
    "gateway_credentials",
    "rest_bearer_token",
    "gateway_rest_bearer_token",
    "human_session",
    "gateway_human_session",
    "device_sessions",
    "gateway_device_sessions",
    "device_challenges",
    "gateway_device_challenges",
    "transport_secrets",
    "gateway_transport_secrets",
})

TAG_NULL = 0
TAG_INT = 1
TAG_REAL = 2
TAG_TEXT = 3
TAG_BLOB = 4


class ParityError(ValueError):
    """Raised on schema drift, invalid tuple/key, non-finite float, or parity mismatch."""


def encode_field(value: Any) -> bytes:
    """Encode a single SQL value using the 9A2 1-byte tag + 8-byte BE length + payload format."""
    if value is None:
        return struct.pack(">BQ", TAG_NULL, 0)
    if isinstance(value, bool):
        # Python bool subclasses int; reject ambiguous bools unless explicitly cast to int.
        raise ParityError("boolean field must be normalized to integer 0/1")
    if isinstance(value, int):
        if value < -(1 << 63) or value >= (1 << 63):
            raise ParityError("integer out of signed 64-bit range")
        return struct.pack(">BQq", TAG_INT, 8, value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ParityError("non-finite REAL value rejected")
        # IEEE-754 binary64 big-endian preserves signed zero (-0.0 != +0.0).
        return struct.pack(">BQd", TAG_REAL, 8, value)
    if isinstance(value, str):
        raw = value.encode("utf-8")
        return struct.pack(">BQ", TAG_TEXT, len(raw)) + raw
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return struct.pack(">BQ", TAG_BLOB, len(raw)) + raw
    raise ParityError(f"unsupported SQL value type: {type(value).__name__}")


def encode_tuple(values: Sequence[Any]) -> bytes:
    """Concatenate encoded fields into one deterministic binary tuple."""
    return b"".join(encode_field(v) for v in values)


def validate_key_tuple(table: str, key_values: Sequence[Any]) -> bytes:
    """Validate table key invariants and return the binary-encoded full key tuple."""
    if table == "topic_subscriptions":
        if len(key_values) != 3:
            raise ParityError("topic_subscriptions requires (topic, agent_id, group_name)")
        topic, agent_id, group_name = key_values
        if not isinstance(topic, str) or not topic:
            raise ParityError("topic_subscriptions missing topic")
        if agent_id is None and group_name is None:
            raise ParityError("topic_subscriptions requires at least one of agent_id or group_name")
    else:
        if any(v is None for v in key_values):
            raise ParityError(f"{table} contains NULL in primary/ordered key")
    return encode_tuple(key_values)


@dataclass(frozen=True)
class TableProjection:
    table: str
    version: int
    columns: tuple[str, ...]
    key_columns: tuple[str, ...]
    redacted: bool = False

    def header(self) -> bytes:
        cols = ",".join(self.columns)
        return f"nexus-parity-v{self.version}/{self.table}/{cols}\n".encode("utf-8")


@dataclass(frozen=True)
class CohortDigest:
    count: int
    sha256: str


@dataclass(frozen=True)
class TableParityReport:
    table: str
    version: int
    passed: bool
    source_count: int
    imported_count: int
    destination_only_count: int
    source_sha256: str | None
    imported_sha256: str | None
    destination_only_sha256: str | None
    redacted: bool
    reason: str | None = None


def collect_sorted_rows(
    conn: sqlite3.Connection,
    sql: str,
    params: Sequence[Any],
    projection: TableProjection,
) -> dict[bytes, bytes]:
    """Query rows, validate keys, reject duplicate encoded keys, and return key->row map."""
    key_indices = [projection.columns.index(col) for col in projection.key_columns]
    rows: dict[bytes, bytes] = {}
    for row in conn.execute(sql, params):
        if len(row) != len(projection.columns):
            raise ParityError(f"{projection.table} column count drift")
        key_vals = [row[i] for i in key_indices]
        encoded_key = validate_key_tuple(projection.table, key_vals)
        if encoded_key in rows:
            raise ParityError(f"{projection.table} duplicate encoded key tuple")
        rows[encoded_key] = encode_tuple(row)
    return rows


def digest_rows(projection: TableProjection, rows: Mapping[bytes, bytes]) -> CohortDigest:
    """Compute SHA-256 over header + lexicographically sorted length-delimited encoded rows."""
    h = hashlib.sha256()
    h.update(projection.header())
    for key in sorted(rows.keys()):
        payload = rows[key]
        h.update(struct.pack(">Q", len(payload)))
        h.update(payload)
    return CohortDigest(count=len(rows), sha256=h.hexdigest())


def verify_migration_ledger(
    source_keys: Iterable[bytes],
    ledger_mappings: Sequence[tuple[bytes, bytes]],
) -> dict[bytes, bytes]:
    """Verify every source key maps 1:1 to a destination key (no unmapped, extra, or colliding targets)."""
    src_set = set(source_keys)
    src_to_dst: dict[bytes, bytes] = {}
    dst_seen: set[bytes] = set()
    for src_key, dst_key in ledger_mappings:
        if src_key not in src_set:
            raise ParityError("migration ledger contains source key not present in source cohort")
        if src_key in src_to_dst and src_to_dst[src_key] != dst_key:
            raise ParityError("conflicting destination key for source key in migration ledger")
        if dst_key in dst_seen and src_to_dst.get(src_key) != dst_key:
            raise ParityError("two source keys resolved to the same destination key")
        src_to_dst[src_key] = dst_key
        dst_seen.add(dst_key)
    missing = src_set - set(src_to_dst.keys())
    if missing:
        raise ParityError(f"migration ledger missing {len(missing)} source key mapping(s)")
    return src_to_dst


def compare_table_parity(
    source_conn: sqlite3.Connection,
    dest_conn: sqlite3.Connection,
    source_sql: str,
    dest_sql: str,
    projection: TableProjection,
    preexisting_dest_keys: set[bytes],
    ledger_mappings: Sequence[tuple[bytes, bytes]] | None = None,
    preexisting_dest_rows: Mapping[bytes, bytes] | None = None,
) -> TableParityReport:
    """Compare source and destination cohorts independently from pre-existing destination-only rows.

    Verifies:
    - Exact 1:1 source->destination mapping pairs (swapped ledger destinations fail closed).
    - Every pre-existing destination-only row survives intact (missing rows fail closed; when
      `preexisting_dest_rows` snapshot is supplied, pre-existing count, digest, and identical
      overlap invariants are also verified).
    - Zero unknown extras, zero count mismatches, and exact SHA-256 parity.
    """
    redacted = projection.redacted or (projection.table in AUTH_REDACTED_TABLES)
    src_rows = collect_sorted_rows(source_conn, source_sql, (), projection)
    dst_all = collect_sorted_rows(dest_conn, dest_sql, (), projection)

    if preexisting_dest_rows is not None and set(preexisting_dest_rows.keys()) != preexisting_dest_keys:
        raise ParityError("preexisting_dest_keys does not match preexisting_dest_rows snapshot")

    if ledger_mappings is not None:
        key_map = verify_migration_ledger(src_rows.keys(), ledger_mappings)
        imported_dest_keys = set(key_map.values())
    else:
        key_map = {k: k for k in src_rows.keys()}
        imported_dest_keys = set(src_rows.keys())

    # Separate imported cohort (including identical overlaps with preexisting keys) from
    # strictly destination-only rows.
    dest_only_keys = preexisting_dest_keys - imported_dest_keys
    unknown_extras = set(dst_all.keys()) - imported_dest_keys - dest_only_keys
    missing_preexisting = dest_only_keys - set(dst_all.keys())
    imported_rows = {k: dst_all[k] for k in imported_dest_keys if k in dst_all}
    dest_only_rows = {k: dst_all[k] for k in dest_only_keys if k in dst_all}

    src_digest = digest_rows(projection, src_rows)
    imp_digest = digest_rows(projection, imported_rows)
    dst_only_digest = digest_rows(projection, dest_only_rows)

    # Verify exact source->destination pair parity (catches swapped ledger destinations even
    # when the destination table has the right set of rows under different keys).
    pair_mismatches = 0
    for sk in sorted(src_rows.keys()):
        dk = key_map[sk]
        if dk not in dst_all or dst_all[dk] != src_rows[sk]:
            pair_mismatches += 1

    # Verify preexisting destination-only count/digest and non-conflicting overlaps when snapshot provided.
    preexisting_reason: str | None = None
    if missing_preexisting:
        preexisting_reason = f"missing_preexisting:{len(missing_preexisting)}"
    elif preexisting_dest_rows is not None:
        expected_prior_rows = {k: preexisting_dest_rows[k] for k in dest_only_keys}
        expected_prior_digest = digest_rows(projection, expected_prior_rows)
        if dst_only_digest.count != expected_prior_digest.count:
            preexisting_reason = (
                f"preexisting_count_mismatch:{expected_prior_digest.count}!={dst_only_digest.count}"
            )
        elif dst_only_digest.sha256 != expected_prior_digest.sha256:
            preexisting_reason = "preexisting_digest_mismatch"
        else:
            for dk in preexisting_dest_keys & imported_dest_keys:
                if dk in dst_all and preexisting_dest_rows[dk] != dst_all[dk]:
                    preexisting_reason = "preexisting_overlap_conflict"
                    break

    reason = None
    if unknown_extras:
        reason = f"unknown_extras:{len(unknown_extras)}"
    elif preexisting_reason is not None:
        reason = preexisting_reason
    elif len(imported_rows) != len(src_rows):
        reason = f"count_mismatch:{len(src_rows)}!={len(imported_rows)}"
    elif ledger_mappings is not None and pair_mismatches > 0:
        reason = f"ledger_mapping_mismatch:{pair_mismatches}"
    elif imp_digest.sha256 != src_digest.sha256 or pair_mismatches > 0:
        reason = "digest_mismatch"

    passed = reason is None
    return TableParityReport(
        table=projection.table,
        version=projection.version,
        passed=passed,
        source_count=src_digest.count,
        imported_count=imp_digest.count,
        destination_only_count=dst_only_digest.count,
        source_sha256=None if redacted else src_digest.sha256,
        imported_sha256=None if redacted else imp_digest.sha256,
        destination_only_sha256=None if redacted else dst_only_digest.sha256,
        redacted=redacted,
        reason=reason,
    )


@dataclass(frozen=True)
class ChangeLogEntry:
    seq: int
    op: str  # "insert" | "update" | "delete" | "revoke"
    table: str
    key_values: tuple[Any, ...]
    row_values: tuple[Any, ...] | None = None


def verify_reverse_rollback(
    legacy_copy: sqlite3.Connection,
    active_conn: sqlite3.Connection,
    projection: TableProjection,
    legacy_table: str,
    active_sql: str,
    changelog: Sequence[ChangeLogEntry],
) -> TableParityReport:
    """Replay ordered post-switch change log onto an isolated copy of the legacy snapshot
    and prove exact binary-tuple parity against the active post-switch store.

    - Uses NULL-safe `IS ?` predicates (required for keyless tables with nullable keys such as
      `topic_subscriptions(topic, agent_id, group_name)`).
    - Uses explicit INSERT / UPDATE / DELETE (never `INSERT OR REPLACE`, which duplicates
      nullable keys on keyless tables in SQLite).
    - Runs inside a single transaction/savepoint and rolls back completely on any error OR
      post-replay parity mismatch.
    - Missing or out-of-order sequences fail closed and block reversal.
    """
    expected_seq = 1
    key_indices = [projection.columns.index(col) for col in projection.key_columns]
    cols_sql = ",".join(f'"{c}"' for c in projection.columns)
    placeholders = ",".join("?" for _ in projection.columns)
    set_sql = ", ".join(f'"{c}" = ?' for c in projection.columns)
    where_sql = " AND ".join(f'"{k}" IS ?' for k in projection.key_columns)
    legacy_sql = f'SELECT {cols_sql} FROM "{legacy_table}"'

    started_tx = not legacy_copy.in_transaction
    if started_tx:
        legacy_copy.execute("BEGIN IMMEDIATE")
    else:
        legacy_copy.execute("SAVEPOINT t1868_reverse_replay")

    def rollback_replay() -> None:
        if started_tx:
            legacy_copy.execute("ROLLBACK")
        else:
            legacy_copy.execute("ROLLBACK TO SAVEPOINT t1868_reverse_replay")
            legacy_copy.execute("RELEASE SAVEPOINT t1868_reverse_replay")

    def commit_replay() -> None:
        if started_tx:
            legacy_copy.execute("COMMIT")
        else:
            legacy_copy.execute("RELEASE SAVEPOINT t1868_reverse_replay")

    try:
        for entry in changelog:
            if entry.seq != expected_seq:
                raise ParityError(
                    f"changelog sequence gap or reorder: expected {expected_seq}, got {entry.seq}"
                )
            expected_seq += 1
            if entry.table != projection.table:
                continue
            encoded_key = validate_key_tuple(projection.table, entry.key_values)

            if entry.row_values is not None:
                if len(entry.row_values) != len(projection.columns):
                    raise ParityError(f"changelog {entry.op} missing full row values")
                row_key_vals = tuple(entry.row_values[i] for i in key_indices)
                if validate_key_tuple(projection.table, row_key_vals) != encoded_key:
                    raise ParityError(f"changelog {entry.op} row_values key does not match key_values")

            if entry.op == "insert":
                if entry.row_values is None:
                    raise ParityError("changelog insert missing full row values")
                existing = legacy_copy.execute(
                    f'SELECT COUNT(*) FROM "{legacy_table}" WHERE {where_sql}',
                    entry.key_values,
                ).fetchone()[0]
                if existing != 0:
                    raise ParityError("reverse replay insert key already exists in legacy snapshot")
                legacy_copy.execute(
                    f'INSERT INTO "{legacy_table}" ({cols_sql}) VALUES ({placeholders})',
                    entry.row_values,
                )
            elif entry.op == "update" or (entry.op == "revoke" and entry.row_values is not None):
                if entry.row_values is None:
                    raise ParityError(f"changelog {entry.op} missing full row values")
                existing = legacy_copy.execute(
                    f'SELECT COUNT(*) FROM "{legacy_table}" WHERE {where_sql}',
                    entry.key_values,
                ).fetchone()[0]
                if existing == 0:
                    raise ParityError(f"reverse replay {entry.op} target row missing")
                if existing > 1:
                    raise ParityError(f"reverse replay {entry.op} matched duplicate nullable keys")
                cur = legacy_copy.execute(
                    f'UPDATE "{legacy_table}" SET {set_sql} WHERE {where_sql}',
                    (*entry.row_values, *entry.key_values),
                )
                if cur.rowcount != 1:
                    raise ParityError(f"reverse replay {entry.op} expected 1 updated row, got {cur.rowcount}")
            elif entry.op in ("delete", "revoke"):
                existing = legacy_copy.execute(
                    f'SELECT COUNT(*) FROM "{legacy_table}" WHERE {where_sql}',
                    entry.key_values,
                ).fetchone()[0]
                if existing == 0:
                    raise ParityError(f"reverse replay {entry.op} target row missing")
                if existing > 1:
                    raise ParityError(f"reverse replay {entry.op} matched duplicate nullable keys")
                cur = legacy_copy.execute(
                    f'DELETE FROM "{legacy_table}" WHERE {where_sql}',
                    entry.key_values,
                )
                if cur.rowcount != 1:
                    raise ParityError(f"reverse replay {entry.op} expected 1 deleted row, got {cur.rowcount}")
            else:
                raise ParityError(f"unsupported changelog op: {entry.op}")

        report = compare_table_parity(
            source_conn=active_conn,
            dest_conn=legacy_copy,
            source_sql=active_sql,
            dest_sql=legacy_sql,
            projection=projection,
            preexisting_dest_keys=set(),
        )
    except Exception:
        rollback_replay()
        raise

    if not report.passed:
        rollback_replay()
        return report

    commit_replay()
    return report


def open_isolated_readonly(path: Path) -> sqlite3.Connection:
    """Open an isolated snapshot strictly read-only with trusted_schema disabled."""
    conn = sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True, timeout=1)
    conn.execute("PRAGMA query_only=ON")
    conn.execute("PRAGMA trusted_schema=OFF")
    return conn
