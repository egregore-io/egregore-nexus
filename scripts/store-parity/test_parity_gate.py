"""Unit tests for T-1868 9A2 deterministic binary-tuple parity and reverse-changelog gate."""
import math
import sqlite3
import unittest

from parity_gate import (
    KEYLESS_TABLE_KEYS,
    ChangeLogEntry,
    ParityError,
    TableProjection,
    collect_sorted_rows,
    compare_table_parity,
    encode_field,
    encode_tuple,
    validate_key_tuple,
    verify_migration_ledger,
    verify_reverse_rollback,
)


class ParityGateTest(unittest.TestCase):
    def test_binary_tuple_types_null_empty_signed_zero_and_non_finite_rejection(self):
        # NULL sorts before every non-null type; empty string is distinct from NULL.
        self.assertLess(encode_field(None), encode_field(-999999))
        self.assertLess(encode_field(0), encode_field(0.0))
        self.assertNotEqual(encode_field(None), encode_field(""))
        # Signed zero preserved via IEEE-754 binary64 big-endian.
        self.assertNotEqual(encode_field(-0.0), encode_field(0.0))
        # Reject NaN and +/-Inf.
        for bad in (math.nan, math.inf, -math.inf):
            with self.assertRaises(ParityError):
                encode_field(bad)

    def test_four_keyless_table_tuples_and_duplicate_null_rejection(self):
        self.assertEqual(
            set(KEYLESS_TABLE_KEYS.keys()),
            {
                "topic_subscriptions",
                "principal_aliases",
                "subject_bindings",
                "transport_lane_bindings",
            },
        )
        # topic_subscriptions rejects missing topic and both-null recipients.
        with self.assertRaises(ParityError):
            validate_key_tuple("topic_subscriptions", (None, "ag_1", None))
        with self.assertRaises(ParityError):
            validate_key_tuple("topic_subscriptions", ("alerts", None, None))
        # Valid agent-only and group-only slots stay distinct.
        k_agent = validate_key_tuple("topic_subscriptions", ("alerts", "ag_1", None))
        k_group = validate_key_tuple("topic_subscriptions", ("alerts", None, "ops"))
        self.assertNotEqual(k_agent, k_group)

        # transport_lane_bindings includes account_id (migrations.ts:1619) so two distinct
        # accounts on the same (provider, external_chat_id) do NOT falsely collide.
        self.assertEqual(
            KEYLESS_TABLE_KEYS["transport_lane_bindings"],
            ("provider", "external_chat_id", "account_id"),
        )
        tl_src = sqlite3.connect(":memory:")
        tl_dst = sqlite3.connect(":memory:")
        self.addCleanup(tl_src.close)
        self.addCleanup(tl_dst.close)
        tl_ddl = (
            "CREATE TABLE transport_lane_bindings("
            "provider TEXT, external_chat_id TEXT, account_id TEXT, lane_kind TEXT, lane_name TEXT, created_at INTEGER)"
        )
        tl_src.execute(tl_ddl)
        tl_dst.execute(tl_ddl)
        tl_rows = [
            ("telegram", "chat_1", "acct_a", "thread", "ops-a", 100),
            ("telegram", "chat_1", "acct_b", "thread", "ops-b", 101),
        ]
        tl_src.executemany("INSERT INTO transport_lane_bindings VALUES(?,?,?,?,?,?)", tl_rows)
        tl_dst.executemany("INSERT INTO transport_lane_bindings VALUES(?,?,?,?,?,?)", tl_rows)
        tl_proj = TableProjection(
            table="transport_lane_bindings",
            version=1,
            columns=("provider", "external_chat_id", "account_id", "lane_kind", "lane_name", "created_at"),
            key_columns=KEYLESS_TABLE_KEYS["transport_lane_bindings"],
        )
        tl_sql = "SELECT provider,external_chat_id,account_id,lane_kind,lane_name,created_at FROM transport_lane_bindings"
        tl_report = compare_table_parity(tl_src, tl_dst, tl_sql, tl_sql, tl_proj, set())
        self.assertTrue(tl_report.passed)
        self.assertEqual(tl_report.source_count, 2)

        # Duplicate encoded tuple in SQLite (permitted by SQLite UNIQUE with NULL!) MUST fail.
        src = sqlite3.connect(":memory:")
        dst = sqlite3.connect(":memory:")
        self.addCleanup(src.close)
        self.addCleanup(dst.close)
        ddl = "CREATE TABLE topic_subscriptions(topic TEXT, agent_id TEXT, group_name TEXT, cursor TEXT)"
        src.execute(ddl)
        dst.execute(ddl)
        src.executemany(
            "INSERT INTO topic_subscriptions VALUES(?,?,?,?)",
            [("alerts", None, "ops", "1"), ("alerts", None, "ops", "2")],
        )
        proj = TableProjection(
            table="topic_subscriptions",
            version=1,
            columns=("topic", "agent_id", "group_name", "cursor"),
            key_columns=KEYLESS_TABLE_KEYS["topic_subscriptions"],
        )
        with self.assertRaisesRegex(ParityError, "duplicate encoded key"):
            compare_table_parity(
                src,
                dst,
                "SELECT topic,agent_id,group_name,cursor FROM topic_subscriptions",
                "SELECT topic,agent_id,group_name,cursor FROM topic_subscriptions",
                proj,
                set(),
            )

    def test_cohort_separation_equal_count_mutation_failure_and_auth_redaction(self):
        src = sqlite3.connect(":memory:")
        dst = sqlite3.connect(":memory:")
        self.addCleanup(src.close)
        self.addCleanup(dst.close)
        src.execute("CREATE TABLE threads(thread_id TEXT, name TEXT, updated_at INTEGER)")
        dst.execute("CREATE TABLE core_threads(thread_id TEXT, name TEXT, updated_at INTEGER)")
        src.executemany(
            "INSERT INTO threads VALUES(?,?,?)",
            [("t1", "ops", 10), ("t2", "dev", 20)],
        )
        # Destination has 1 pre-existing destination-only row ('t_existing') + both imported rows.
        dst.executemany(
            "INSERT INTO core_threads VALUES(?,?,?)",
            [("t_existing", "local", 5), ("t1", "ops", 10), ("t2", "dev", 20)],
        )
        proj = TableProjection(
            table="threads",
            version=1,
            columns=("thread_id", "name", "updated_at"),
            key_columns=("thread_id",),
        )
        preexisting = {encode_tuple(("t_existing",))}
        report = compare_table_parity(
            src,
            dst,
            "SELECT thread_id,name,updated_at FROM threads",
            "SELECT thread_id,name,updated_at FROM core_threads",
            proj,
            preexisting,
        )
        self.assertTrue(report.passed)
        self.assertEqual(report.source_count, 2)
        self.assertEqual(report.imported_count, 2)
        self.assertEqual(report.destination_only_count, 1)
        self.assertIsNotNone(report.source_sha256)
        self.assertEqual(report.source_sha256, report.imported_sha256)

        # Inject equal-count content mutation -> MUST fail with digest_mismatch!
        dst.execute("UPDATE core_threads SET name='mutated' WHERE thread_id='t2'")
        mutated = compare_table_parity(
            src,
            dst,
            "SELECT thread_id,name,updated_at FROM threads",
            "SELECT thread_id,name,updated_at FROM core_threads",
            proj,
            preexisting,
        )
        self.assertFalse(mutated.passed)
        self.assertEqual(mutated.reason, "digest_mismatch")

        # Auth table redacts digests (emits counts + pass/fail only).
        src.execute("CREATE TABLE credentials(id TEXT, hash TEXT)")
        dst.execute("CREATE TABLE gateway_credentials(id TEXT, hash TEXT)")
        src.execute("INSERT INTO credentials VALUES('c1','SECRET_HASH_1')")
        dst.execute("INSERT INTO gateway_credentials VALUES('c1','SECRET_HASH_1')")
        auth_proj = TableProjection(
            table="gateway_credentials",
            version=1,
            columns=("id", "hash"),
            key_columns=("id",),
        )
        auth_report = compare_table_parity(
            src,
            dst,
            "SELECT id,hash FROM credentials",
            "SELECT id,hash FROM gateway_credentials",
            auth_proj,
            set(),
        )
        self.assertTrue(auth_report.passed)
        self.assertTrue(auth_report.redacted)
        self.assertIsNone(auth_report.source_sha256)
        self.assertIsNone(auth_report.imported_sha256)

    def test_migration_ledger_rejects_unmapped_and_colliding_keys(self):
        k1 = encode_tuple(("s1",))
        k2 = encode_tuple(("s2",))
        d1 = encode_tuple(("d1",))
        with self.assertRaisesRegex(ParityError, "missing 1"):
            verify_migration_ledger([k1, k2], [(k1, d1)])
        with self.assertRaisesRegex(ParityError, "same destination key"):
            verify_migration_ledger([k1, k2], [(k1, d1), (k2, d1)])

    def test_reverse_changelog_replay_and_sequence_gap_refusal(self):
        legacy = sqlite3.connect(":memory:")
        active = sqlite3.connect(":memory:")
        self.addCleanup(legacy.close)
        self.addCleanup(active.close)
        ddl = "CREATE TABLE gateway_devices(device_id TEXT PRIMARY KEY, label TEXT, revoked INTEGER)"
        legacy.execute(ddl)
        active.execute(ddl)
        # Initial frozen snapshot at cutover: d1, d2
        initial = [("d1", "phone", 0), ("d2", "tablet", 0)]
        legacy.executemany("INSERT INTO gateway_devices VALUES(?,?,?)", initial)
        # Post-switch mutations on active store: insert d3, revoke d1, delete d2.
        active.executemany(
            "INSERT INTO gateway_devices VALUES(?,?,?)",
            [("d1", "phone", 1), ("d3", "laptop", 0)],
        )
        proj = TableProjection(
            table="gateway_devices",
            version=1,
            columns=("device_id", "label", "revoked"),
            key_columns=("device_id",),
        )
        # Missing sequence (1, 3) MUST fail closed!
        bad_log = [
            ChangeLogEntry(1, "insert", "gateway_devices", ("d3",), ("d3", "laptop", 0)),
            ChangeLogEntry(3, "delete", "gateway_devices", ("d2",)),
        ]
        with self.assertRaisesRegex(ParityError, "sequence gap"):
            verify_reverse_rollback(
                legacy,
                active,
                proj,
                "gateway_devices",
                "SELECT device_id,label,revoked FROM gateway_devices",
                bad_log,
            )
        # Verify sequence-gap failure rolled back entry 1 ('d3') completely!
        self.assertEqual(
            sorted(legacy.execute("SELECT device_id,label,revoked FROM gateway_devices").fetchall()),
            initial,
        )

        # Complete ordered changelog (1, 2, 3) replays onto legacy copy with exact parity!
        full_log = [
            ChangeLogEntry(1, "insert", "gateway_devices", ("d3",), ("d3", "laptop", 0)),
            ChangeLogEntry(2, "revoke", "gateway_devices", ("d1",), ("d1", "phone", 1)),
            ChangeLogEntry(3, "delete", "gateway_devices", ("d2",)),
        ]
        report = verify_reverse_rollback(
            legacy,
            active,
            proj,
            "gateway_devices",
            "SELECT device_id,label,revoked FROM gateway_devices",
            full_log,
        )
        self.assertTrue(report.passed)
        self.assertEqual(report.source_count, 2)
        self.assertEqual(report.imported_count, 2)
        self.assertEqual(report.source_sha256, report.imported_sha256)

    def test_swapped_ledger_destinations_and_lost_or_mutated_preexisting_rows_fail_closed(self):
        src = sqlite3.connect(":memory:")
        dst = sqlite3.connect(":memory:")
        self.addCleanup(src.close)
        self.addCleanup(dst.close)
        src.execute("CREATE TABLE threads(thread_id TEXT, name TEXT, updated_at INTEGER)")
        dst.execute("CREATE TABLE core_threads(thread_id TEXT, name TEXT, updated_at INTEGER)")
        proj = TableProjection(
            table="threads",
            version=1,
            columns=("thread_id", "name", "updated_at"),
            key_columns=("thread_id",),
        )

        # 1. Lost preexisting row (empty src + empty dst + 1 prior key) MUST fail closed!
        k_prior = encode_tuple(("t_prior",))
        lost_report = compare_table_parity(
            src,
            dst,
            "SELECT thread_id,name,updated_at FROM threads",
            "SELECT thread_id,name,updated_at FROM core_threads",
            proj,
            {k_prior},
        )
        self.assertFalse(lost_report.passed)
        self.assertEqual(lost_report.reason, "missing_preexisting:1")

        # 2. Mutated preexisting destination-only row MUST fail closed when snapshot supplied.
        dst.execute("INSERT INTO core_threads VALUES('t_prior', 'original', 1)")
        prior_snapshot = collect_sorted_rows(
            dst, "SELECT thread_id,name,updated_at FROM core_threads", (), proj
        )
        dst.execute("UPDATE core_threads SET name='corrupted' WHERE thread_id='t_prior'")
        mutated_prior = compare_table_parity(
            src,
            dst,
            "SELECT thread_id,name,updated_at FROM threads",
            "SELECT thread_id,name,updated_at FROM core_threads",
            proj,
            set(prior_snapshot.keys()),
            preexisting_dest_rows=prior_snapshot,
        )
        self.assertFalse(mutated_prior.passed)
        self.assertEqual(mutated_prior.reason, "preexisting_digest_mismatch")

        # Restore prior row and insert two source + destination rows.
        dst.execute("UPDATE core_threads SET name='original' WHERE thread_id='t_prior'")
        src.executemany(
            "INSERT INTO threads VALUES(?,?,?)",
            [("t1", "alpha", 10), ("t2", "beta", 20)],
        )
        dst.executemany(
            "INSERT INTO core_threads VALUES(?,?,?)",
            [("t1", "alpha", 10), ("t2", "beta", 20)],
        )
        k1 = encode_tuple(("t1",))
        k2 = encode_tuple(("t2",))

        # 3. Exact 1:1 ledger passes with intact prior snapshot.
        ok_report = compare_table_parity(
            src,
            dst,
            "SELECT thread_id,name,updated_at FROM threads",
            "SELECT thread_id,name,updated_at FROM core_threads",
            proj,
            set(prior_snapshot.keys()),
            ledger_mappings=[(k1, k1), (k2, k2)],
            preexisting_dest_rows=prior_snapshot,
        )
        self.assertTrue(ok_report.passed)
        self.assertEqual(ok_report.destination_only_count, 1)

        # 4. Swapped ledger destinations [(k1, k2), (k2, k1)] MUST fail closed!
        swapped_report = compare_table_parity(
            src,
            dst,
            "SELECT thread_id,name,updated_at FROM threads",
            "SELECT thread_id,name,updated_at FROM core_threads",
            proj,
            set(prior_snapshot.keys()),
            ledger_mappings=[(k1, k2), (k2, k1)],
            preexisting_dest_rows=prior_snapshot,
        )
        self.assertFalse(swapped_report.passed)
        self.assertEqual(swapped_report.reason, "ledger_mapping_mismatch:2")

    def test_reverse_rollback_nullable_topic_subscriptions_and_transaction_rollback_on_mismatch(self):
        legacy = sqlite3.connect(":memory:")
        active = sqlite3.connect(":memory:")
        self.addCleanup(legacy.close)
        self.addCleanup(active.close)
        # Keyless table with nullable agent_id / group_name (SQLite treats NULL != NULL in UNIQUE!).
        ddl = (
            "CREATE TABLE topic_subscriptions("
            "topic TEXT NOT NULL, agent_id TEXT, group_name TEXT, cursor TEXT NOT NULL)"
        )
        legacy.execute(ddl)
        active.execute(ddl)
        legacy.executemany(
            "INSERT INTO topic_subscriptions VALUES(?,?,?,?)",
            [
                ("alerts", "ag_1", None, "c1"),
                ("alerts", None, "ops", "c2"),
            ],
        )
        # Active post-switch state:
        # - ('alerts', 'ag_1', None) was DELETED
        # - ('alerts', None, 'ops') was UPDATED cursor c2 -> c9 (must NOT duplicate!)
        # - ('deploy', 'ag_2', None) was INSERTED
        active.executemany(
            "INSERT INTO topic_subscriptions VALUES(?,?,?,?)",
            [
                ("alerts", None, "ops", "c9"),
                ("deploy", "ag_2", None, "c10"),
            ],
        )
        proj = TableProjection(
            table="topic_subscriptions",
            version=1,
            columns=("topic", "agent_id", "group_name", "cursor"),
            key_columns=KEYLESS_TABLE_KEYS["topic_subscriptions"],
        )
        sql = "SELECT topic,agent_id,group_name,cursor FROM topic_subscriptions"

        # 1. Mismatch on replay (missing insert) MUST return failed report AND roll back legacy_copy!
        incomplete_log = [
            ChangeLogEntry(1, "delete", "topic_subscriptions", ("alerts", "ag_1", None)),
            ChangeLogEntry(
                2,
                "update",
                "topic_subscriptions",
                ("alerts", None, "ops"),
                ("alerts", None, "ops", "c9"),
            ),
        ]
        legacy.commit()
        failed = verify_reverse_rollback(
            legacy, active, proj, "topic_subscriptions", sql, incomplete_log
        )
        self.assertFalse(failed.passed)
        # Verify legacy_copy was completely rolled back to its exact pre-replay rows!
        remaining_after_rollback = sorted(
            legacy.execute(sql).fetchall(), key=lambda r: (r[0], str(r[1]), str(r[2]))
        )
        self.assertEqual(
            remaining_after_rollback,
            sorted(
                [("alerts", "ag_1", None, "c1"), ("alerts", None, "ops", "c2")],
                key=lambda r: (r[0], str(r[1]), str(r[2])),
            ),
        )

        # 2. Full ordered changelog with nullable DELETE, nullable UPDATE (no duplicate!), and INSERT passes!
        full_log = [
            ChangeLogEntry(1, "delete", "topic_subscriptions", ("alerts", "ag_1", None)),
            ChangeLogEntry(
                2,
                "update",
                "topic_subscriptions",
                ("alerts", None, "ops"),
                ("alerts", None, "ops", "c9"),
            ),
            ChangeLogEntry(
                3,
                "insert",
                "topic_subscriptions",
                ("deploy", "ag_2", None),
                ("deploy", "ag_2", None, "c10"),
            ),
        ]
        passed = verify_reverse_rollback(
            legacy, active, proj, "topic_subscriptions", sql, full_log
        )
        self.assertTrue(passed.passed)
        self.assertEqual(passed.source_count, 2)
        self.assertEqual(passed.imported_count, 2)
        self.assertEqual(legacy.execute("SELECT COUNT(*) FROM topic_subscriptions").fetchone()[0], 2)


if __name__ == "__main__":
    unittest.main()
