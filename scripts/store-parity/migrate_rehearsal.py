"""T-1868 Slice 4a: Isolated, PID-cleared, WAL-consistent migration, parity, mutation-injection,
and reverse-changelog rollback rehearsal runner.

Hard safety invariants:
- NEVER opens or mutates live `~/.nexus` or `$NEXUS_HOME` or any symlinked path.
- Copies source SQLite files using SQLite's online backup API (`conn.backup`) into an isolated
  rehearsal directory so WAL pages are folded into a clean, WAL-consistent, PID-cleared copy.
- Always captures and passes `preexisting_dest_rows` to `compare_table_parity` for every
  destination cohort (enforcing preexisting count, digest, and non-conflicting overlap checks).
- Auth-sensitive tables emit counts + pass/fail ONLY (digests strictly redacted).
"""
from __future__ import annotations

import os
import sqlite3
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from parity_gate import (
    AUTH_REDACTED_TABLES,
    ChangeLogEntry,
    ParityError,
    TableParityReport,
    TableProjection,
    collect_sorted_rows,
    compare_table_parity,
    encode_tuple,
    open_isolated_readonly,
    validate_key_tuple,
    verify_reverse_rollback,
)

EXPECTED_LEGACY_MARKER = (13, "im_messaging_core_v1")


class RehearsalIsolationError(ValueError):
    """Raised when a rehearsal target points at live ~/.nexus, $NEXUS_HOME, a symlink, or collides."""


_PID_COLUMN_NAMES = frozenset(
    {"pid", "os_pid", "pgid", "os_pgid", "owner_pid", "daemon_pid", "worker_pid"}
)


def _reject_symlink_chain(path: Path) -> None:
    """Reject symlinks at the leaf OR any ancestor component of `path`."""
    abs_path = Path(os.path.abspath(str(path)))
    cur = abs_path
    while True:
        if cur.is_symlink():
            raise RehearsalIsolationError(
                f"refusing symlink path or ancestor ({cur}): {path}"
            )
        parent = cur.parent
        if parent == cur:
            break
        cur = parent


def _forbidden_nexus_homes() -> list[Path]:
    roots: list[Path] = []
    live_default = Path.home() / ".nexus"
    roots.append(Path(os.path.abspath(str(live_default))))
    roots.append(live_default.resolve())
    env_home = os.environ.get("NEXUS_HOME", "").strip()
    if env_home:
        env_path = Path(env_home).expanduser()
        roots.append(Path(os.path.abspath(str(env_path))))
        roots.append(env_path.resolve())
    return roots


def assert_isolated_path(path: Path) -> Path:
    """Refuse symlinks (leaf or ancestor), live `~/.nexus`, or `$NEXUS_HOME` for any rehearsal path."""
    _reject_symlink_chain(path)
    abs_path = Path(os.path.abspath(str(path)))
    resolved = abs_path.resolve()
    for root in _forbidden_nexus_homes():
        if (
            abs_path == root
            or root in abs_path.parents
            or resolved == root
            or root in resolved.parents
        ):
            raise RehearsalIsolationError(
                f"refusing rehearsal inside live Nexus home ({root}): {resolved}"
            )
    return resolved


def assert_isolated_source_file(path: Path) -> Path:
    """Validate that a frozen rehearsal source database is an isolated regular file."""
    safe_src = assert_isolated_path(path)
    if not safe_src.exists() or not safe_src.is_file():
        raise RehearsalIsolationError(
            f"rehearsal source database must be an existing regular file: {safe_src}"
        )
    for suffix in ("-wal", "-shm"):
        sidecar = Path(f"{safe_src}{suffix}")
        if sidecar.is_symlink():
            raise RehearsalIsolationError(
                f"refusing symlink SQLite sidecar: {sidecar}"
            )
    return safe_src


def _ensure_private_fresh_dir(workdir: Path, sources: Sequence[Path]) -> Path:
    """Validate and prepare a fresh, private (0700) output directory with no source collisions."""
    safe_dir = assert_isolated_path(workdir)
    for src in sources:
        if safe_dir == src or safe_dir in src.parents or src in safe_dir.parents:
            raise RehearsalIsolationError(
                f"rehearsal output directory {safe_dir} collides with source {src}"
            )
    if safe_dir.exists():
        if not safe_dir.is_dir():
            raise RehearsalIsolationError(
                f"rehearsal output path exists and is not a directory: {safe_dir}"
            )
        if any(safe_dir.iterdir()):
            raise RehearsalIsolationError(
                f"refusing non-empty rehearsal output directory: {safe_dir}"
            )
        os.chmod(safe_dir, 0o700)
    else:
        safe_dir.mkdir(parents=True, exist_ok=False)
        os.chmod(safe_dir, 0o700)
    return safe_dir


def scrub_process_state(conn: sqlite3.Connection) -> dict[str, int]:
    """Scrub live PIDs, process ownership locks, and boot-ephemeral live process state from a copy."""
    scrubbed: dict[str, int] = {}
    tables = [
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
    ]
    with conn:
        for table in tables:
            cols_info = conn.execute(f'PRAGMA table_info("{table}")').fetchall()
            col_notnull = {str(row[1]).lower(): (str(row[1]), int(row[3])) for row in cols_info}

            if table == "live_sessions":
                cur = conn.execute('DELETE FROM "live_sessions"')
                if cur.rowcount > 0:
                    scrubbed["live_sessions"] = cur.rowcount
                continue

            if table == "processing_owner":
                cur = conn.execute('DELETE FROM "processing_owner"')
                if cur.rowcount > 0:
                    scrubbed["processing_owner"] = cur.rowcount
                continue

            if table == "daemon_state" and "key" in col_notnull:
                cur = conn.execute(
                    "DELETE FROM \"daemon_state\" WHERE key IN ('daemon_pid', 'pid', 'owner_pid', 'boot_epoch') OR key LIKE '%_pid'"
                )
                if cur.rowcount > 0:
                    scrubbed["daemon_state"] = cur.rowcount
                continue

            assignments: list[str] = []
            for lower_name, (orig_name, notnull) in col_notnull.items():
                if lower_name in _PID_COLUMN_NAMES:
                    assignments.append(f'"{orig_name}" = {0 if notnull else "NULL"}')
            if table == "agent_runtimes":
                if "active" in col_notnull:
                    assignments.append(f'"{col_notnull["active"][0]}" = 0')
                if "presence" in col_notnull:
                    assignments.append(f'"{col_notnull["presence"][0]}" = \'offline\'')
            elif table == "sessions":
                if "presence" in col_notnull:
                    assignments.append(f'"{col_notnull["presence"][0]}" = \'offline\'')

            if assignments:
                cur = conn.execute(f'UPDATE "{table}" SET {", ".join(assignments)}')
                if cur.rowcount > 0:
                    scrubbed[table] = cur.rowcount
    return scrubbed


def snapshot_sqlite_consistent(source_path: Path, dest_path: Path) -> Path:
    """Create a WAL-consistent, PID-cleared, private (0600) fresh isolated copy via online backup."""
    safe_src = assert_isolated_source_file(source_path)
    safe_dest = assert_isolated_path(dest_path)
    if safe_src == safe_dest:
        raise RehearsalIsolationError(
            f"refusing in-place snapshot collision: {safe_src}"
        )
    if safe_dest.exists() or safe_dest.is_symlink():
        if safe_dest.exists() and os.path.samefile(safe_src, safe_dest):
            raise RehearsalIsolationError(
                f"refusing same-file snapshot collision: {safe_dest}"
            )
        raise RehearsalIsolationError(
            f"refusing to overwrite existing rehearsal destination: {safe_dest}"
        )
    if not safe_dest.parent.exists():
        safe_dest.parent.mkdir(parents=True, exist_ok=True)
        os.chmod(safe_dest.parent, 0o700)

    # Atomically claim the fresh destination with 0600 permissions before opening SQLite.
    fd = os.open(str(safe_dest), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    try:
        src = open_isolated_readonly(safe_src)
        try:
            dst = sqlite3.connect(str(safe_dest))
            try:
                src.backup(dst)
                scrub_process_state(dst)
                dst.commit()
                dst.execute("PRAGMA journal_mode=DELETE")
            finally:
                dst.close()
        finally:
            src.close()
        os.chmod(safe_dest, 0o600)
    except Exception:
        if safe_dest.exists():
            safe_dest.unlink()
        raise
    return safe_dest


@dataclass(frozen=True)
class TableMigrationSpec:
    projection: TableProjection
    source_table: str
    dest_table: str

    def select_sql(self, table_name: str) -> str:
        cols = ",".join(f'"{c}"' for c in self.projection.columns)
        return f'SELECT {cols} FROM "{table_name}"'


@dataclass(frozen=True)
class RehearsalRunEvidence:
    migration_id: str
    schema_marker: tuple[int, str]
    table_reports: dict[str, TableParityReport]
    conflicts: int
    mutation_injection_failed_closed: bool
    rollback_reports: dict[str, TableParityReport]
    phase_timings_ms: dict[str, float]


def verify_legacy_marker(conn: sqlite3.Connection) -> tuple[int, str]:
    rows = conn.execute(
        "SELECT version, name FROM gateway_schema_migrations ORDER BY version ASC LIMIT 2"
    ).fetchall()
    if rows != [EXPECTED_LEGACY_MARKER]:
        raise ParityError(f"legacy schema marker drift: expected {EXPECTED_LEGACY_MARKER}, got {rows}")
    return EXPECTED_LEGACY_MARKER


def backfill_table(
    source_conn: sqlite3.Connection,
    dest_conn: sqlite3.Connection,
    spec: TableMigrationSpec,
) -> tuple[list[tuple[bytes, bytes]], int]:
    """Backfill rows from source_table into dest_table in deterministic binary-key order.

    - Preserves original IDs, nulls, timestamps, and payloads.
    - Identical existing destination rows count once without overwriting.
    - Conflicting content for an existing destination key fails closed with ParityError.
    """
    proj = spec.projection
    src_sql = spec.select_sql(spec.source_table)
    dst_sql = spec.select_sql(spec.dest_table)

    src_encoded = collect_sorted_rows(source_conn, src_sql, (), proj)
    dst_existing = collect_sorted_rows(dest_conn, dst_sql, (), proj)

    key_indices = [proj.columns.index(c) for c in proj.key_columns]
    raw_by_key: dict[bytes, tuple[Any, ...]] = {}
    for row in source_conn.execute(src_sql):
        k = validate_key_tuple(proj.table, [row[i] for i in key_indices])
        raw_by_key[k] = tuple(row)

    cols_sql = ",".join(f'"{c}"' for c in proj.columns)
    placeholders = ",".join("?" for _ in proj.columns)
    ledger: list[tuple[bytes, bytes]] = []
    conflicts = 0

    with dest_conn:
        for key in sorted(src_encoded.keys()):
            src_payload = src_encoded[key]
            if key in dst_existing:
                if dst_existing[key] != src_payload:
                    conflicts += 1
                    raise ParityError(
                        f"content conflict on existing destination key in {spec.dest_table}"
                    )
                ledger.append((key, key))
                continue
            dest_conn.execute(
                f'INSERT INTO "{spec.dest_table}" ({cols_sql}) VALUES ({placeholders})',
                raw_by_key[key],
            )
            ledger.append((key, key))

    return ledger, conflicts


def run_isolated_rehearsal(
    migration_id: str,
    frozen_gateway_db: Path,
    frozen_nexus_db: Path,
    specs: Sequence[TableMigrationSpec],
    mutation_target_table: str | None = None,
    post_switch_changelogs: Mapping[str, Sequence[ChangeLogEntry]] | None = None,
    workdir: Path | None = None,
) -> RehearsalRunEvidence:
    """Execute one full 9A2 isolated rehearsal:
    1. Snapshot WAL-consistent, PID-cleared copies into isolated workdir.
    2. Preflight marker + capture preexisting_dest_rows for every destination table.
    3. Backfill in deterministic key order with conflict refusal.
    4. Run compare_table_parity with ledger_mappings AND preexisting_dest_rows.
    5. Clone migrated destination, inject an equal-count content mutation, and assert failure.
    6. Replay post-switch changelogs onto a legacy copy via verify_reverse_rollback.
    """
    # Validate BOTH frozen source paths and reject source-source collisions BEFORE creating
    # any output directory or touching disk.
    safe_gw = assert_isolated_source_file(frozen_gateway_db)
    safe_nx = assert_isolated_source_file(frozen_nexus_db)
    if safe_gw == safe_nx or os.path.samefile(safe_gw, safe_nx):
        raise RehearsalIsolationError(
            f"refusing identical frozen gateway and nexus paths: {safe_gw}"
        )

    owned_tmp: tempfile.TemporaryDirectory[str] | None = None
    if workdir is None:
        owned_tmp = tempfile.TemporaryDirectory(prefix="t1868-rehearsal-")
        run_dir = assert_isolated_path(Path(owned_tmp.name))
        os.chmod(run_dir, 0o700)
    else:
        run_dir = _ensure_private_fresh_dir(workdir, (safe_gw, safe_nx))

    timings: dict[str, float] = {}
    try:
        t0 = time.perf_counter()
        gw_copy = snapshot_sqlite_consistent(safe_gw, run_dir / "gateway.copy.db")
        nx_copy = snapshot_sqlite_consistent(safe_nx, run_dir / "nexus.copy.db")
        timings["snapshot_ms"] = round((time.perf_counter() - t0) * 1000.0, 3)

        src_conn = open_isolated_readonly(gw_copy)
        dst_conn = sqlite3.connect(str(nx_copy))
        try:
            t1 = time.perf_counter()
            marker = verify_legacy_marker(src_conn)
            prior_snapshots: dict[str, dict[bytes, bytes]] = {}
            for spec in specs:
                prior_snapshots[spec.projection.table] = collect_sorted_rows(
                    dst_conn, spec.select_sql(spec.dest_table), (), spec.projection
                )
            timings["preflight_ms"] = round((time.perf_counter() - t1) * 1000.0, 3)

            t2 = time.perf_counter()
            ledgers: dict[str, list[tuple[bytes, bytes]]] = {}
            total_conflicts = 0
            for spec in specs:
                ledger, conflicts = backfill_table(src_conn, dst_conn, spec)
                ledgers[spec.projection.table] = ledger
                total_conflicts += conflicts
            timings["backfill_ms"] = round((time.perf_counter() - t2) * 1000.0, 3)

            t3 = time.perf_counter()
            reports: dict[str, TableParityReport] = {}
            for spec in specs:
                tname = spec.projection.table
                prior = prior_snapshots[tname]
                report = compare_table_parity(
                    source_conn=src_conn,
                    dest_conn=dst_conn,
                    source_sql=spec.select_sql(spec.source_table),
                    dest_sql=spec.select_sql(spec.dest_table),
                    projection=spec.projection,
                    preexisting_dest_keys=set(prior.keys()),
                    ledger_mappings=ledgers[tname],
                    preexisting_dest_rows=prior,
                )
                if not report.passed:
                    raise ParityError(f"parity failed on {tname}: {report.reason}")
                reports[tname] = report
            timings["parity_ms"] = round((time.perf_counter() - t3) * 1000.0, 3)

            # Equal-count content mutation injection check on a cloned destination copy.
            t4 = time.perf_counter()
            mutation_failed_closed = False
            mut_spec = next(
                (
                    s
                    for s in specs
                    if (mutation_target_table is None or s.projection.table == mutation_target_table)
                    and reports[s.projection.table].source_count > 0
                    and s.projection.table not in AUTH_REDACTED_TABLES
                ),
                None,
            )
            if mut_spec is not None:
                mut_copy = snapshot_sqlite_consistent(nx_copy, run_dir / "nexus.mutated.db")
                mut_conn = sqlite3.connect(str(mut_copy))
                try:
                    proj = mut_spec.projection
                    non_key_cols = [c for c in proj.columns if c not in proj.key_columns]
                    if non_key_cols:
                        target_col = non_key_cols[0]
                        imported_keys = {dk for _, dk in ledgers[proj.table]}
                        key_indices = [proj.columns.index(c) for c in proj.key_columns]
                        target_row = None
                        for candidate_row in mut_conn.execute(mut_spec.select_sql(mut_spec.dest_table)):
                            k = validate_key_tuple(proj.table, [candidate_row[i] for i in key_indices])
                            if k in imported_keys:
                                target_row = candidate_row
                                break
                        if target_row is not None:
                            key_vals = tuple(target_row[i] for i in key_indices)
                            col_idx = proj.columns.index(target_col)
                            orig_val = target_row[col_idx]
                            new_val = (
                                orig_val + 1
                                if isinstance(orig_val, int)
                                else f"{orig_val}_MUTATED"
                            )
                            where = " AND ".join(f'"{k}" IS ?' for k in proj.key_columns)
                            with mut_conn:
                                mut_conn.execute(
                                    f'UPDATE "{mut_spec.dest_table}" SET "{target_col}" = ? WHERE {where}',
                                    (new_val, *key_vals),
                                )
                            prior = prior_snapshots[proj.table]
                            mut_report = compare_table_parity(
                                source_conn=src_conn,
                                dest_conn=mut_conn,
                                source_sql=mut_spec.select_sql(mut_spec.source_table),
                                dest_sql=mut_spec.select_sql(mut_spec.dest_table),
                                projection=proj,
                                preexisting_dest_keys=set(prior.keys()),
                                ledger_mappings=ledgers[proj.table],
                                preexisting_dest_rows=prior,
                            )
                            mutation_failed_closed = (not mut_report.passed) and (
                                mut_report.reason
                                in ("digest_mismatch", "ledger_mapping_mismatch:1", "preexisting_overlap_conflict")
                            )
                finally:
                    mut_conn.close()
            if mut_spec is not None and not mutation_failed_closed:
                raise ParityError("equal-count mutation injection did NOT fail parity check")
            timings["mutation_check_ms"] = round((time.perf_counter() - t4) * 1000.0, 3)

            # Post-switch reverse-changelog rollback verification (when changelogs supplied).
            t5 = time.perf_counter()
            rollback_reports: dict[str, TableParityReport] = {}
            if post_switch_changelogs:
                legacy_rb_path = snapshot_sqlite_consistent(gw_copy, run_dir / "gateway.rollback.db")
                active_rb_path = snapshot_sqlite_consistent(nx_copy, run_dir / "nexus.active.db")
                legacy_rb = sqlite3.connect(str(legacy_rb_path))
                active_rb = sqlite3.connect(str(active_rb_path))
                try:
                    spec_by_table = {s.projection.table: s for s in specs}
                    for table_name, changelog in post_switch_changelogs.items():
                        spec = spec_by_table[table_name]
                        proj = spec.projection
                        # Apply post-switch changelog to active_rb first to simulate post-switch writes.
                        _apply_changelog_to_active(active_rb, spec.dest_table, proj, changelog)
                        rb_report = verify_reverse_rollback(
                            legacy_copy=legacy_rb,
                            active_conn=active_rb,
                            projection=proj,
                            legacy_table=spec.source_table,
                            active_sql=spec.select_sql(spec.dest_table),
                            changelog=changelog,
                        )
                        if not rb_report.passed:
                            raise ParityError(
                                f"reverse rollback parity failed on {table_name}: {rb_report.reason}"
                            )
                        rollback_reports[table_name] = rb_report
                finally:
                    legacy_rb.close()
                    active_rb.close()
            timings["rollback_ms"] = round((time.perf_counter() - t5) * 1000.0, 3)
        finally:
            src_conn.close()
            dst_conn.close()

        return RehearsalRunEvidence(
            migration_id=migration_id,
            schema_marker=marker,
            table_reports=reports,
            conflicts=total_conflicts,
            mutation_injection_failed_closed=mutation_failed_closed,
            rollback_reports=rollback_reports,
            phase_timings_ms=timings,
        )
    finally:
        if owned_tmp is not None:
            owned_tmp.cleanup()


def _apply_changelog_to_active(
    conn: sqlite3.Connection,
    table: str,
    projection: TableProjection,
    changelog: Sequence[ChangeLogEntry],
) -> None:
    cols_sql = ",".join(f'"{c}"' for c in projection.columns)
    placeholders = ",".join("?" for _ in projection.columns)
    set_sql = ", ".join(f'"{c}" = ?' for c in projection.columns)
    where_sql = " AND ".join(f'"{k}" IS ?' for k in projection.key_columns)
    with conn:
        for entry in changelog:
            if entry.table != projection.table:
                continue
            if entry.op == "insert":
                assert entry.row_values is not None
                conn.execute(
                    f'INSERT INTO "{table}" ({cols_sql}) VALUES ({placeholders})',
                    entry.row_values,
                )
            elif entry.op == "update" or (entry.op == "revoke" and entry.row_values is not None):
                assert entry.row_values is not None
                conn.execute(
                    f'UPDATE "{table}" SET {set_sql} WHERE {where_sql}',
                    (*entry.row_values, *entry.key_values),
                )
            elif entry.op in ("delete", "revoke"):
                conn.execute(
                    f'DELETE FROM "{table}" WHERE {where_sql}',
                    entry.key_values,
                )


def run_rehearsal_twice_deterministic(
    migration_id: str,
    frozen_gateway_db: Path,
    frozen_nexus_db: Path,
    specs: Sequence[TableMigrationSpec],
    mutation_target_table: str | None = None,
    post_switch_changelogs: Mapping[str, Sequence[ChangeLogEntry]] | None = None,
) -> tuple[RehearsalRunEvidence, RehearsalRunEvidence]:
    """Run the full isolated rehearsal twice on the same frozen fixtures and require identical
    counts, digests, schema pins, and conflict totals across both runs."""
    run1 = run_isolated_rehearsal(
        migration_id=f"{migration_id}-run1",
        frozen_gateway_db=frozen_gateway_db,
        frozen_nexus_db=frozen_nexus_db,
        specs=specs,
        mutation_target_table=mutation_target_table,
        post_switch_changelogs=post_switch_changelogs,
    )
    run2 = run_isolated_rehearsal(
        migration_id=f"{migration_id}-run2",
        frozen_gateway_db=frozen_gateway_db,
        frozen_nexus_db=frozen_nexus_db,
        specs=specs,
        mutation_target_table=mutation_target_table,
        post_switch_changelogs=post_switch_changelogs,
    )
    if run1.schema_marker != run2.schema_marker:
        raise ParityError("non-deterministic schema marker across two rehearsals")
    if run1.table_reports != run2.table_reports:
        raise ParityError("non-deterministic table parity reports across two rehearsals")
    if run1.rollback_reports != run2.rollback_reports:
        raise ParityError("non-deterministic rollback parity reports across two rehearsals")
    if run1.conflicts != 0 or run2.conflicts != 0:
        raise ParityError("unexpected migration conflicts across rehearsals")
    return run1, run2
