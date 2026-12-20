"""Unit tests for T-1868 Slice 4a isolated migration, parity, mutation-injection, and rollback rehearsal."""
import os
import sqlite3
import stat
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from migrate_rehearsal import (
    EXPECTED_LEGACY_MARKER,
    RehearsalIsolationError,
    TableMigrationSpec,
    assert_isolated_path,
    run_isolated_rehearsal,
    run_rehearsal_twice_deterministic,
    snapshot_sqlite_consistent,
)
from parity_gate import KEYLESS_TABLE_KEYS, ChangeLogEntry, ParityError, TableProjection


class MigrateRehearsalTest(unittest.TestCase):
    def _build_frozen_fixtures(self, root: Path) -> tuple[Path, Path, list[TableMigrationSpec]]:
        gw_path = root / "frozen_gateway.db"
        nx_path = root / "frozen_nexus.db"

        gw = sqlite3.connect(str(gw_path))
        gw.execute("PRAGMA journal_mode=WAL")
        gw.executescript(
            """
            CREATE TABLE gateway_schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL);
            INSERT INTO gateway_schema_migrations VALUES (13, 'im_messaging_core_v1');

            CREATE TABLE threads (thread_id TEXT PRIMARY KEY, name TEXT NOT NULL, updated_at INTEGER NOT NULL);
            INSERT INTO threads VALUES ('th_1', 'ops', 100), ('th_2', 'dev', 200);

            CREATE TABLE topic_subscriptions (
                topic TEXT NOT NULL, agent_id TEXT, group_name TEXT, cursor TEXT NOT NULL
            );
            INSERT INTO topic_subscriptions VALUES
                ('alerts', 'ag_1', NULL, 'c1'),
                ('alerts', NULL, 'team_ops', 'c2');

            CREATE TABLE transport_lane_bindings (
                provider TEXT NOT NULL, external_chat_id TEXT NOT NULL,
                account_id TEXT NOT NULL, lane_kind TEXT NOT NULL,
                lane_name TEXT NOT NULL, created_at INTEGER NOT NULL
            );
            INSERT INTO transport_lane_bindings VALUES
                ('telegram', 'chat_1', 'acct_a', 'thread', 'ops-a', 500),
                ('telegram', 'chat_1', 'acct_b', 'thread', 'ops-b', 501);

            CREATE TABLE credentials (
                credential_id TEXT PRIMARY KEY, principal_id TEXT NOT NULL,
                kind TEXT NOT NULL, secret_hash TEXT NOT NULL, revoked_at INTEGER
            );
            INSERT INTO credentials VALUES
                ('cr_1', 'pr_1', 'device', 'SECRET_HASH_1', NULL);
            """
        )
        gw.commit()
        gw.close()

        nx = sqlite3.connect(str(nx_path))
        nx.execute("PRAGMA journal_mode=WAL")
        nx.executescript(
            """
            CREATE TABLE core_threads (thread_id TEXT PRIMARY KEY, name TEXT NOT NULL, updated_at INTEGER NOT NULL);
            -- Preexisting destination-only row + 1 identical overlap row!
            INSERT INTO core_threads VALUES ('th_local_prior', 'local', 50), ('th_1', 'ops', 100);

            CREATE TABLE core_topic_subscriptions (
                topic TEXT NOT NULL, agent_id TEXT, group_name TEXT, cursor TEXT NOT NULL
            );
            CREATE TABLE gateway_transport_lane_bindings (
                provider TEXT NOT NULL, external_chat_id TEXT NOT NULL,
                account_id TEXT NOT NULL, lane_kind TEXT NOT NULL,
                lane_name TEXT NOT NULL, created_at INTEGER NOT NULL
            );
            CREATE TABLE gateway_credentials (
                credential_id TEXT PRIMARY KEY, principal_id TEXT NOT NULL,
                kind TEXT NOT NULL, secret_hash TEXT NOT NULL, revoked_at INTEGER
            );
            """
        )
        nx.commit()
        nx.close()

        specs = [
            TableMigrationSpec(
                projection=TableProjection(
                    table="threads",
                    version=1,
                    columns=("thread_id", "name", "updated_at"),
                    key_columns=("thread_id",),
                ),
                source_table="threads",
                dest_table="core_threads",
            ),
            TableMigrationSpec(
                projection=TableProjection(
                    table="topic_subscriptions",
                    version=1,
                    columns=("topic", "agent_id", "group_name", "cursor"),
                    key_columns=KEYLESS_TABLE_KEYS["topic_subscriptions"],
                ),
                source_table="topic_subscriptions",
                dest_table="core_topic_subscriptions",
            ),
            TableMigrationSpec(
                projection=TableProjection(
                    table="transport_lane_bindings",
                    version=1,
                    columns=("provider", "external_chat_id", "account_id", "lane_kind", "lane_name", "created_at"),
                    key_columns=KEYLESS_TABLE_KEYS["transport_lane_bindings"],
                ),
                source_table="transport_lane_bindings",
                dest_table="gateway_transport_lane_bindings",
            ),
            TableMigrationSpec(
                projection=TableProjection(
                    table="gateway_credentials",
                    version=1,
                    columns=("credential_id", "principal_id", "kind", "secret_hash", "revoked_at"),
                    key_columns=("credential_id",),
                ),
                source_table="credentials",
                dest_table="gateway_credentials",
            ),
        ]
        return gw_path, nx_path, specs

    def test_refuses_live_nexus_home_ancestor_symlinks_collisions_and_nonfresh_output(self):
        with self.assertRaises(RehearsalIsolationError):
            assert_isolated_path(Path.home() / ".nexus" / "rehearsal")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            real_dir = root / "real"
            real_dir.mkdir()
            sym_dir = root / "sym_dir"
            sym_dir.symlink_to(real_dir)
            # Leaf symlink rejected.
            with self.assertRaises(RehearsalIsolationError):
                assert_isolated_path(sym_dir)
            # Ancestor symlink rejected even when leaf is a non-symlink file.
            with self.assertRaises(RehearsalIsolationError):
                assert_isolated_path(sym_dir / "nested" / "gateway.db")

            # Temp fake NEXUS_HOME: source inside NEXUS_HOME MUST be rejected before any write.
            fake_home = root / "fake_nexus_home"
            fake_home.mkdir()
            gw_in_home, nx_in_home, specs = self._build_frozen_fixtures(fake_home)
            fresh_out = root / "fresh_out"
            with mock.patch.dict(os.environ, {"NEXUS_HOME": str(fake_home)}):
                with self.assertRaises(RehearsalIsolationError):
                    run_isolated_rehearsal(
                        "t1868-live-src",
                        gw_in_home,
                        nx_in_home,
                        specs,
                        workdir=fresh_out,
                    )
            self.assertFalse(fresh_out.exists(), "must fail before creating output directory")

            # snapshot(f, f) and hardlink collisions MUST fail closed without unlinking source!
            isolated = root / "isolated"
            isolated.mkdir()
            gw_ok, nx_ok, specs_ok = self._build_frozen_fixtures(isolated)
            orig_bytes = gw_ok.read_bytes()
            with self.assertRaises(RehearsalIsolationError):
                snapshot_sqlite_consistent(gw_ok, gw_ok)
            self.assertEqual(gw_ok.read_bytes(), orig_bytes, "source file must remain intact")

            hardlink = isolated / "gw_hardlink.db"
            os.link(gw_ok, hardlink)
            with self.assertRaises(RehearsalIsolationError):
                snapshot_sqlite_consistent(gw_ok, hardlink)
            self.assertTrue(gw_ok.exists())

            # Identical gateway and nexus source paths rejected before writing workdir.
            out_same = root / "out_same"
            with self.assertRaises(RehearsalIsolationError):
                run_isolated_rehearsal("t1868-same", gw_ok, gw_ok, specs_ok, workdir=out_same)
            self.assertFalse(out_same.exists())

            # Non-empty output workdir rejected.
            non_empty = root / "non_empty"
            non_empty.mkdir()
            (non_empty / "existing.txt").write_text("keep")
            with self.assertRaises(RehearsalIsolationError):
                run_isolated_rehearsal("t1868-dirty", gw_ok, nx_ok, specs_ok, workdir=non_empty)

    def test_snapshot_actually_scrubs_process_state_and_enforces_private_permissions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_path = root / "source_with_pids.db"
            conn = sqlite3.connect(str(src_path))
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(
                """
                CREATE TABLE agent_runtimes (
                    runtime_id TEXT PRIMARY KEY,
                    agent_id TEXT NOT NULL,
                    pid INTEGER,
                    os_pid INTEGER,
                    os_pgid INTEGER,
                    active INTEGER NOT NULL DEFAULT 1,
                    presence TEXT
                );
                INSERT INTO agent_runtimes VALUES ('rt_1', 'ag_1', 12345, 54321, 54321, 1, 'online');

                CREATE TABLE live_sessions (runtime_id TEXT PRIMARY KEY, presence TEXT NOT NULL);
                INSERT INTO live_sessions VALUES ('rt_1', 'online');

                CREATE TABLE processing_owner (singleton INTEGER PRIMARY KEY CHECK(singleton = 1));
                INSERT INTO processing_owner VALUES (1);

                CREATE TABLE daemon_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO daemon_state VALUES ('daemon_pid', '99999'), ('boot_epoch', 'ep1'), ('keep_key', 'ok');
                """
            )
            conn.commit()
            conn.close()

            dest_path = root / "out" / "scrubbed.db"
            copied = snapshot_sqlite_consistent(src_path, dest_path)
            self.assertEqual(stat.S_IMODE(copied.stat().st_mode), 0o600)

            # Copy must have ALL process/PID state scrubbed.
            dst = sqlite3.connect(str(copied))
            try:
                rt_row = dst.execute(
                    "SELECT pid, os_pid, os_pgid, active, presence FROM agent_runtimes WHERE runtime_id = 'rt_1'"
                ).fetchone()
                self.assertEqual(rt_row, (None, None, None, 0, "offline"))
                self.assertEqual(dst.execute("SELECT COUNT(*) FROM live_sessions").fetchone()[0], 0)
                self.assertEqual(dst.execute("SELECT COUNT(*) FROM processing_owner").fetchone()[0], 0)
                ds_keys = [r[0] for r in dst.execute("SELECT key FROM daemon_state ORDER BY key").fetchall()]
                self.assertEqual(ds_keys, ["keep_key"])
            finally:
                dst.close()

            # Original frozen source MUST stay completely unmodified.
            orig = sqlite3.connect(str(src_path))
            try:
                self.assertEqual(
                    orig.execute("SELECT pid, active FROM agent_runtimes WHERE runtime_id = 'rt_1'").fetchone(),
                    (12345, 1),
                )
            finally:
                orig.close()

    def test_double_rehearsal_is_deterministic_checks_prior_cohort_mutation_redaction_and_nullable_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gw_path, nx_path, specs = self._build_frozen_fixtures(root)
            changelogs = {
                "topic_subscriptions": [
                    ChangeLogEntry(1, "delete", "topic_subscriptions", ("alerts", "ag_1", None)),
                    ChangeLogEntry(
                        2,
                        "update",
                        "topic_subscriptions",
                        ("alerts", None, "team_ops"),
                        ("alerts", None, "team_ops", "c99"),
                    ),
                    ChangeLogEntry(
                        3,
                        "insert",
                        "topic_subscriptions",
                        ("deploy", "ag_9", None),
                        ("deploy", "ag_9", None, "c1"),
                    ),
                ],
                "gateway_credentials": [
                    ChangeLogEntry(
                        1,
                        "revoke",
                        "gateway_credentials",
                        ("cr_1",),
                        ("cr_1", "pr_1", "device", "SECRET_HASH_1", 999),
                    ),
                ],
            }
            run1, run2 = run_rehearsal_twice_deterministic(
                migration_id="t1868-rehearsal",
                frozen_gateway_db=gw_path,
                frozen_nexus_db=nx_path,
                specs=specs,
                mutation_target_table="threads",
                post_switch_changelogs=changelogs,
            )
            self.assertEqual(run1.schema_marker, EXPECTED_LEGACY_MARKER)
            self.assertEqual(run1.table_reports, run2.table_reports)
            self.assertTrue(run1.mutation_injection_failed_closed)
            # Preexisting destination-only cohort preserved separately from imported cohort.
            self.assertEqual(run1.table_reports["threads"].source_count, 2)
            self.assertEqual(run1.table_reports["threads"].imported_count, 2)
            self.assertEqual(run1.table_reports["threads"].destination_only_count, 1)
            # Auth table strictly redacted (counts + pass/fail only).
            cred_report = run1.table_reports["gateway_credentials"]
            self.assertTrue(cred_report.passed)
            self.assertTrue(cred_report.redacted)
            self.assertIsNone(cred_report.source_sha256)
            self.assertIsNone(cred_report.imported_sha256)
            # Post-switch reverse rollback verified on nullable topic_subscriptions + revoked credentials.
            self.assertTrue(run1.rollback_reports["topic_subscriptions"].passed)
            self.assertTrue(run1.rollback_reports["gateway_credentials"].passed)

    def test_rehearsal_refuses_conflicting_preexisting_overlap(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gw_path, nx_path, specs = self._build_frozen_fixtures(root)
            # Corrupt the overlapping row th_1 in destination so content conflicts!
            nx = sqlite3.connect(str(nx_path))
            nx.execute("UPDATE core_threads SET name = 'CONFLICT' WHERE thread_id = 'th_1'")
            nx.commit()
            nx.close()
            with self.assertRaisesRegex(ParityError, "content conflict"):
                run_isolated_rehearsal("t1868-conflict", gw_path, nx_path, specs)


if __name__ == "__main__":
    unittest.main()
