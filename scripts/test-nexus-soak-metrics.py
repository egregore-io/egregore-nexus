#!/usr/bin/env python3
"""Unit tests for scripts/nexus-soak-metrics (T-586 / T-1658)."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import sqlite3
import tempfile
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parent / "nexus-soak-metrics"


def _load_module():
    loader = importlib.machinery.SourceFileLoader("nexus_soak_metrics", str(SCRIPT_PATH))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    assert spec is not None
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def _seed_isolated_nexus_home(root: Path, *, now_ms: int, pact_seq: int = 100, head_seq: int = 105, poison: int = 0) -> None:
    (root / "logs").mkdir(parents=True, exist_ok=True)
    (root / "accounts").mkdir(parents=True, exist_ok=True)

    gw = sqlite3.connect(root / "gateway.db")
    gw.execute(
        "CREATE TABLE hotcache_cursors (consumer_id TEXT, epoch TEXT, chunk_id TEXT, last_seq INTEGER, updated_ms INTEGER)"
    )
    gw.executemany(
        "INSERT INTO hotcache_cursors VALUES (?, ?, ?, ?, ?)",
        [
            ("history-projection", "ep1", "c1", head_seq, now_ms),
            ("pact-recorder", "ep1", "c1", pact_seq, now_ms),
        ],
    )
    gw.commit()
    gw.close()

    logs = sqlite3.connect(root / "logs" / "logs.db")
    logs.execute("CREATE TABLE log_events (id INTEGER PRIMARY KEY, ts_ms INTEGER, event TEXT, duration_ms INTEGER)")
    rows = [
        (now_ms - 1000, "delivery.proxy.input_seen", None),
        (now_ms - 900, "proxy.usage.observed", 120),
        (now_ms - 800, "proxy.usage.observed", 240),
    ]
    for _ in range(poison):
        rows.append((now_ms - 500, "recording.poison.quarantined", None))
    logs.executemany("INSERT INTO log_events (ts_ms, event, duration_ms) VALUES (?, ?, ?)", rows)
    logs.commit()
    logs.close()

    ndb = sqlite3.connect(root / "nexus.db")
    ndb.execute("CREATE TABLE bus_dead (seq INTEGER)")
    ndb.execute("CREATE TABLE command_intents (command_id TEXT, status TEXT, created_at INTEGER)")
    ndb.execute("CREATE TABLE agents (agent_id TEXT, disabled_at TEXT, lifecycle_state TEXT)")
    ndb.execute("INSERT INTO agents VALUES ('a_1', NULL, 'active')")
    ndb.commit()
    ndb.close()

    reg = sqlite3.connect(root / "accounts" / "registry.sqlite3")
    reg.execute("CREATE TABLE accounts (id TEXT, status TEXT)")
    reg.execute("INSERT INTO accounts VALUES ('acc_1', 'active')")
    reg.commit()
    reg.close()


class TestNexusSoakMetrics(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = _load_module()

    def test_green_sample_from_isolated_databases(self) -> None:
        now_ms = 1_797_435_000_000
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            _seed_isolated_nexus_home(home, now_ms=now_ms, pact_seq=100, head_seq=105, poison=0)
            sample = self.mod.collect_sample(home, check_services=False, now_ms=now_ms)
            self.assertEqual(sample["status"], "green")
            self.assertEqual(sample["breaches"], [])
            self.assertEqual(sample["pact"]["lag_events"], 5)
            self.assertEqual(sample["logs"]["usage_observed_24h"], 2)
            self.assertEqual(sample["logs"]["usage_latency_p95_ms"], 240.0)
            self.assertEqual(sample["accounts"]["active"], 1)

    def test_red_on_high_pact_lag_and_poison_quarantine(self) -> None:
        now_ms = 1_797_435_000_000
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            _seed_isolated_nexus_home(home, now_ms=now_ms, pact_seq=100, head_seq=900, poison=1)
            sample = self.mod.collect_sample(home, check_services=False, now_ms=now_ms)
            self.assertEqual(sample["status"], "red")
            metrics = {b["metric"] for b in sample["breaches"]}
            self.assertIn("lag_events", metrics)
            self.assertIn("poison_quarantined_24h", metrics)

    def test_daily_summary_counts_consecutive_green_days_for_launch_bar(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td)
            for day, status in [
                ("2026-12-13", "red"),
                ("2026-12-14", "green"),
                ("2026-12-15", "green"),
                ("2026-12-16", "green"),
            ]:
                self.mod.append_sample(
                    out_dir,
                    {
                        "ts": f"{day}T12:00:00Z",
                        "status": status,
                        "pact": {"lag_events": 2},
                        "logs": {"proxy_errors_24h": 0, "poison_quarantined_24h": 0, "usage_latency_p95_ms": 150.0},
                    },
                )
            summary = self.mod.build_daily_summary(out_dir, days=14)
            self.assertEqual(summary["consecutive_green_days"], 3)
            self.assertFalse(summary["launch_ready"])
            self.assertEqual(len(summary["days"]), 4)

    def test_calendar_gap_resets_consecutive_green_days(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td)
            # Missing 2026-12-14 between green days must break the consecutive streak.
            for day in ("2026-12-12", "2026-12-13", "2026-12-15", "2026-12-16"):
                self.mod.append_sample(
                    out_dir,
                    {
                        "ts": f"{day}T12:00:00Z",
                        "status": "green",
                        "pact": {"lag_events": 0},
                        "logs": {"proxy_errors_24h": 0, "poison_quarantined_24h": 0, "usage_latency_p95_ms": 100.0},
                    },
                )
            summary = self.mod.build_daily_summary(out_dir, days=14)
            self.assertEqual(summary["consecutive_green_days"], 2)
            self.assertFalse(summary["launch_ready"])

    def test_missing_or_corrupt_core_dbs_fail_closed_to_red(self) -> None:
        now_ms = 1_797_435_000_000
        with tempfile.TemporaryDirectory() as td:
            empty_home = Path(td) / "empty"
            empty_home.mkdir()
            sample = self.mod.collect_sample(empty_home, check_services=False, now_ms=now_ms)
            self.assertEqual(sample["status"], "red")
            breached = {(b["subsystem"], b["metric"]) for b in sample["breaches"]}
            self.assertIn(("pact", "db_available"), breached)
            self.assertIn(("logs", "db_available"), breached)
            self.assertIn(("bus", "db_available"), breached)

            corrupt_home = Path(td) / "corrupt"
            _seed_isolated_nexus_home(corrupt_home, now_ms=now_ms)
            # Drop log_events table to simulate schema drift / corrupt DB.
            conn = sqlite3.connect(corrupt_home / "logs" / "logs.db")
            conn.execute("DROP TABLE log_events")
            conn.commit()
            conn.close()
            sample2 = self.mod.collect_sample(corrupt_home, check_services=False, now_ms=now_ms)
            self.assertEqual(sample2["status"], "red")
            breached2 = {(b["subsystem"], b["metric"]) for b in sample2["breaches"]}
            self.assertIn(("logs", "query_error"), breached2)


if __name__ == "__main__":
    unittest.main()
