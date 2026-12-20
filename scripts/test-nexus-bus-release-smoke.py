#!/usr/bin/env python3
"""Unit tests for scripts/nexus-bus-release-smoke (T-1658)."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "nexus-bus-release-smoke"


def _load_smoke_module():
    loader = importlib.machinery.SourceFileLoader("nexus_bus_release_smoke", str(SCRIPT))
    spec = importlib.util.spec_from_loader("nexus_bus_release_smoke", loader)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class BusReleaseSmokeCliTests(unittest.TestCase):
    def test_list_json_contains_all_required_scenarios(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(SCRIPT), "--list", "--json"],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        scenarios = json.loads(proc.stdout)
        ids = [s["id"] for s in scenarios]
        self.assertEqual(
            ids,
            [
                "gateway-bus-contracts",
                "pact-recorder-contracts",
                "live-daemon-boot",
                "live-dm-send-and-receipt",
                "live-queued-offline-drain",
                "live-daemon-restart-recovery",
            ],
        )

    def test_missing_explicit_binary_fails_cleanly_and_writes_json_output(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out_file = Path(td) / "report.json"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--skip-contracts",
                    "--binary",
                    str(Path(td) / "does-not-exist"),
                    "--json",
                    "--output",
                    str(out_file),
                ],
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            payload = json.loads(proc.stdout)
            self.assertFalse(payload["ok"])
            self.assertEqual(payload["failed"], 1)
            self.assertEqual(payload["results"][0]["id"], "live-daemon-boot")
            self.assertTrue(out_file.is_file())
            self.assertEqual(json.loads(out_file.read_text(encoding="utf-8")), payload)

    def test_proxy_boot_race_guard_flags_fallback_before_supervisor_ready(self) -> None:
        mod = _load_smoke_module()
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            logs_dir = home / "logs"
            logs_dir.mkdir(parents=True, exist_ok=True)
            db = logs_dir / "logs.db"
            con = sqlite3.connect(str(db))
            try:
                con.execute(
                    "CREATE TABLE log_events (ts_ms INTEGER, event TEXT, data_json TEXT)"
                )
                # Clean boot: supervisor ready before any other events -> passes.
                con.execute(
                    "INSERT INTO log_events VALUES (?, ?, ?)",
                    (1_000_200, "proxy.supervisor.ready", "{}"),
                )
                con.commit()
            finally:
                con.close()
            mod._assert_no_proxy_boot_race(home)

            # Boot race: fallback_direct ("authenticated health is unavailable") 100ms before ready -> fails.
            con = sqlite3.connect(str(db))
            try:
                con.execute(
                    "INSERT INTO log_events VALUES (?, ?, ?)",
                    (
                        1_000_100,
                        "proxy.route.fallback_direct",
                        json.dumps(
                            {
                                "harness": "claude",
                                "reason": "proxy_unavailable: Nexus Proxy is installed but authenticated health is unavailable",
                            }
                        ),
                    ),
                )
                con.commit()
            finally:
                con.close()
            with self.assertRaisesRegex(RuntimeError, "proxy boot race detected"):
                mod._assert_no_proxy_boot_race(home)


if __name__ == "__main__":
    unittest.main()
