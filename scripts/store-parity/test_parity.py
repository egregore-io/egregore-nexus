"""Synthetic 9A1 oracle tests. Nothing connects to a live service."""
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path

from check import AVAILABLE, MARKER, PROPOSED, TABLES, PAIRS, matches, check_gateway, gaps, readonly

ROOT = Path(__file__).resolve().parents[2]


class ContractTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)

    def test_active_delivery_view_is_not_settled_history(self):
        source = (ROOT / "core/crates/nexus-store/src/daemon_store.rs").read_text()
        migration = (ROOT / "core/migrations/identity/0001_identity.sql").read_text()
        for text, kind in [(migration, "TABLE IF NOT EXISTS delivery_obligations"),
                           (source, "VIEW IF NOT EXISTS core_shared_delivery_v1")]:
            self.db.execute(re.search(f"CREATE {kind}[^;]+;", text).group())
        self.db.executemany(
            "INSERT INTO delivery_obligations VALUES('m',?,?, '{}',?,2,'pending',10,20)",
            [('a','r1','k1'), ('b','r2','k2')])
        name = "core_shared_delivery_v1"
        self.assertFalse(gaps(self.db, {name: AVAILABLE[name]}))
        self.assertTrue(gaps(self.db, {name: AVAILABLE["core_shared_delivery_receipts_v1"]}))
        self.db.execute("DELETE FROM delivery_obligations WHERE recipient_agent_id='a'")
        self.assertEqual(self.db.execute(
            "SELECT message_id,recipient_agent_id,attempt FROM core_shared_delivery_v1"
        ).fetchall(), [('m','b',2)])

    def test_message_pagination_and_duplicate_drift(self):
        # Independent expected rows include a timestamp tie and same body under distinct IDs.
        rows = [('m1',10,'same'), ('m2',10,'same'), ('m3',11,'next')]
        self.db.executescript("""
            CREATE TABLE history(message_id,created_at,body);
            CREATE VIEW core_message_history_v1 AS SELECT message_id,created_at,body FROM history;
        """)
        self.db.executemany("INSERT INTO history VALUES(?,?,?)", rows)
        def page(after):
            return self.db.execute("""SELECT message_id,created_at,body FROM core_message_history_v1
                WHERE (created_at,message_id) > (?,?) ORDER BY created_at,message_id LIMIT 2""", after).fetchall()
        self.assertEqual(page((0,'')), rows[:2])
        self.assertEqual(page((10,'m1')), rows[1:])
        self.db.execute("UPDATE history SET body='changed' WHERE message_id='m2'")
        self.assertNotEqual(page((0,'')), rows[:2])
        self.db.execute("UPDATE history SET message_id='m1', body='same' WHERE message_id='m2'")
        self.assertNotEqual(page((0,'')), rows[:2])

    def test_account_switch_does_not_relabel_running_session(self):
        self.db.executescript("""
            CREATE TABLE sessions(session_id,agent_id,account_ref);
            CREATE TABLE bindings(agent_id,account_id);
            CREATE VIEW core_runtime_status_v1 AS SELECT session_id,agent_id,account_ref FROM sessions;
            CREATE VIEW accounts_bindings_v1 AS SELECT agent_id,account_id FROM bindings;
            INSERT INTO sessions VALUES ('s1','a','old'), ('s2','a',NULL), ('s3','b','old');
            INSERT INTO bindings VALUES ('a','new'),('b','old');
        """)
        self.assertEqual(self.db.execute("""SELECT session_id,account_ref,account_id
            FROM core_runtime_status_v1 JOIN accounts_bindings_v1 USING(agent_id)
            ORDER BY session_id""").fetchall(), [('s1','old','new'),('s2',None,'new'),('s3','old','old')])

    def test_owner_parity(self):
        owner = sqlite3.connect(":memory:")
        self.addCleanup(owner.close)
        for table, (view, key, projection) in PAIRS.items():
            with self.subTest(table=table):
                fields = projection.split()
                cols = ",".join(fields)
                self.db.execute(f"CREATE TABLE {table}({cols})")
                owner.execute(f"CREATE TABLE fixture_{table}({cols})")
                owner.execute(f"CREATE VIEW {view} AS SELECT {cols} FROM fixture_{table}")
                row = tuple(f"synthetic-{field}" for field in fields)
                if table == "topic_subscriptions":
                    row = (row[0], None, *row[2:])
                insert = " VALUES (" + ",".join("?" for _ in fields) + ")"
                self.db.execute(f"INSERT INTO {table}" + insert, row)
                self.assertFalse(matches(self.db, owner, table))
                owner.execute(f"INSERT INTO fixture_{table}" + insert, row)
                self.assertTrue(matches(self.db, owner, table))
                owner.execute(f"UPDATE fixture_{table} SET {fields[-1]}=NULL")
                self.assertFalse(matches(self.db, owner, table))
                owner.execute(f"DELETE FROM fixture_{table}")
                owner.executemany(f"INSERT INTO fixture_{table}" + insert, [row, row])
                self.db.execute(f"INSERT INTO {table}" + insert, row)
                self.assertFalse(matches(self.db, owner, table))

    def test_skew_and_wrong_kind(self):
        self.db.executescript("""
            CREATE VIEW core_shared_sessions_v2 AS SELECT 's' AS session_id;
            CREATE TABLE core_shared_sessions_v1(session_id);
        """)
        contract = {"core_shared_sessions_v1": "session_id agent_id"}
        self.assertIn("missing view", gaps(self.db, contract)[0])
        self.db.executescript("""DROP TABLE core_shared_sessions_v1;
            CREATE VIEW core_shared_sessions_v1 AS SELECT 's' AS session_id;""")
        self.assertIn("missing columns agent_id", gaps(self.db, contract)[0])

    def test_marker_and_inventory_drift(self):
        for line in TABLES.read_text().splitlines():
            self.db.execute(f'CREATE TABLE "{line.split()[0]}"(version,name)')
        self.db.execute("INSERT INTO gateway_schema_migrations VALUES(?,?)", MARKER)
        check_gateway(self.db)
        # Optional runtime-DDL table hook_receipt_merge_inflight may be absent before first merge.
        self.db.execute('DROP TABLE "hook_receipt_merge_inflight"')
        check_gateway(self.db)
        self.db.execute('CREATE TABLE "hook_receipt_merge_inflight"(version,name)')
        for version in [12,14]:
            self.db.execute("UPDATE gateway_schema_migrations SET version=?", (version,))
            with self.assertRaisesRegex(ValueError, "marker"):
                check_gateway(self.db)
        self.db.execute("UPDATE gateway_schema_migrations SET version=?", (MARKER[0],))
        self.db.execute("CREATE TABLE unexpected(id)")
        with self.assertRaisesRegex(ValueError, "inventory"):
            check_gateway(self.db)

    def test_read_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "db"
            with self.assertRaises(FileNotFoundError):
                readonly(path)
            path.touch()
            db = readonly(path)
            try:
                with self.assertRaises(sqlite3.OperationalError):
                    db.execute("CREATE TABLE forbidden(x)")
            finally:
                db.close()


if __name__ == "__main__":
    unittest.main()
