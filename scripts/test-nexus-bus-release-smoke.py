#!/usr/bin/env python3
"""Unit tests for scripts/nexus-bus-release-smoke (T-1658)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "nexus-bus-release-smoke"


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


if __name__ == "__main__":
    unittest.main()
