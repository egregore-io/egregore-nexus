"""Offline checks only: no provider, daemon, Gateway or network."""

import importlib.util
import json
import os
import sqlite3
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

script = Path(__file__).resolve().parents[1] / "bundled-acp-smoke.py"
spec = importlib.util.spec_from_file_location("gate", script)
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


class RuntimeChecks(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.runtime = Path(directory.name)
        self.tools = self.runtime / "tools"
        self.tools.mkdir()
        for name in ("claude", "codex", "node"):
            (self.tools / name).symlink_to(sys.executable)

    def test_path_and_overrides(self):
        env = {"PATH": str(self.tools)}
        with patch.object(gate.os, "environ", env):
            for harness, adapter in gate.ADAPTERS.items():
                with self.subTest(harness=harness):
                    path = gate.validator_path(self.runtime, harness)
                    self.assertEqual(path, f"{self.runtime}/bin:{self.tools}")
                    for key in ("NEXUS_HOME", f"NEXUS_{harness.upper()}_ACP_CMD",
                                "CLAUDE_CODE_EXECUTABLE", "CODEX_PATH"):
                        with patch.dict(env, {key: "override"}), self.assertRaises(gate.GateFailure):
                            gate.validator_path(self.runtime, harness)
                    (self.tools / adapter).symlink_to(sys.executable)
                    with self.assertRaisesRegex(gate.GateFailure, "adapters"):
                        gate.validator_path(self.runtime, harness)
                    (self.tools / adapter).unlink()
                    (self.tools / harness).unlink()
                    with self.assertRaisesRegex(gate.GateFailure, "missing installed"):
                        gate.validator_path(self.runtime, harness)

    def test_node_must_run_the_deployed_entrypoint_in_daemon_tree(self):
        proc = self.runtime / "proc"
        task = proc / "12/task/13"
        task.mkdir(parents=True)
        (task / "children").write_text("14")
        child = proc / "14"
        child.mkdir()
        (child / "exe").symlink_to(sys.executable)
        adapter = self.runtime / "acp/bin/codex-acp.mjs"
        (child / "cmdline").write_bytes(b"node\0" + os.fsencode(adapter) + b"\0")
        with patch.object(gate, "Path", return_value=proc):
            self.assertEqual(gate.bundled_process(12, self.tools / "node", adapter), 14)
            self.assertIsNone(gate.bundled_process(12, self.tools / "node", self.tools / adapter.name))
            self.assertIsNone(gate.bundled_process(17, self.tools / "node", adapter))


class ReplyChecks(unittest.TestCase):
    prompt = "Reply only abcdef"

    def test_private_retained_reply(self):
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE stream_events(id INTEGER PRIMARY KEY, session_id, kind, data)")
            def emit(kind, sid="s_test", **data):
                db.execute("INSERT INTO stream_events(session_id,kind,data) VALUES (?,?,?)",
                           (sid, kind, json.dumps(data)))
            def read():
                return gate.final_reply(db, "s_test", self.prompt, "abcdef")
            emit("user_input", source="initial_prompt", text=self.prompt)
            emit("thinking", text="not a reply")
            emit("text", text="abc")
            emit("text", text="ignored", sid="s_other")
            emit("text", text="def")
            self.assertIsNone(read())
            emit("turn_end", stopReason="end_turn")
            self.assertEqual(read(), 6)
            for kind, data in [
                ("turn_end", {"outcome":"error"}),
                ("turn_end", {"stopReason":"cancelled"}),
                ("user_input", {"source":"initial_prompt", "text":"other"}),
                ("user_input", {"source":"other", "text":self.prompt}),
                ("text", {"text":"wrong"}),
            ]:
                with self.subTest(kind=kind, data=data):
                    db.execute("SAVEPOINT mismatch")
                    db.execute("UPDATE stream_events SET data=? WHERE kind=?", (json.dumps(data),kind))
                    with self.assertRaises(gate.GateFailure):
                        read()
                    db.execute("ROLLBACK TO mismatch")
                    db.execute("RELEASE mismatch")

    def test_missing_turn_times_out(self):
        with patch.object(gate.time, "monotonic", side_effect=[0, 95]):
            with self.assertRaisesRegex(gate.GateFailure, "timeout"):
                gate.wait_for(lambda: None, [], "reply", 90)


if __name__ == "__main__":
    unittest.main()
