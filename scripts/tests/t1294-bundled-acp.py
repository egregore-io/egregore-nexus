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

script = Path(__file__).resolve().parents[1] / "t1294-bundled-acp.py"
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


def event(kind, sid="s_test", **data):
    body = {"type": "agent.update", "sessionId": sid, "kind": kind, "data": data}
    return b"data: " + json.dumps({"event": body}).encode() + b"\n"


class ReplyChecks(unittest.TestCase):
    prompt = "Reply only abcdef"

    def test_private_materialized_receipt(self):
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
                CREATE TABLE agent_session_turns(id, session_id, status, last_stream_event_id);
                CREATE TABLE agent_session_messages(turn_id, session_id, status, role, content_json, ordinal);
                INSERT INTO agent_session_turns VALUES ('turn', 's_test', 'streaming', 5);
            """)
            def add(role, blocks, ordinal):
                db.execute("INSERT INTO agent_session_messages VALUES ('turn','s_test','final',?,?,?)",
                           (role, json.dumps({"blocks":blocks}), ordinal))
            add("user", [{"type":"text","source":"initial_prompt","text":self.prompt}], 0)
            add("assistant", [{"type":"thinking","text":"skip"}, {"type":"text","text":"abcdef"}], 1)
            def read(sid="s_test", expected="abcdef"):
                return gate.final_reply(db, sid, self.prompt, expected)
            self.assertIsNone(read())
            db.execute("UPDATE agent_session_turns SET status='final'")
            self.assertIsNone(read("s_other"))
            self.assertEqual(read(), 5)
            with self.assertRaises(gate.GateFailure):
                read(expected="incorrect")
            db.execute("DELETE FROM agent_session_messages WHERE role='assistant'")
            add("assistant", [{"type":"text","text":"abcdef"}, {"type":"turn_error"}], 1)
            with self.assertRaises(gate.GateFailure):
                read()
    user = event("user_input", source="initial_prompt", text=prompt)
    reply = event("text", text="abcdef")
    end = event("turn_end", streamEventId=5)

    def verify(self, lines):
        return gate.verify_reply(lines, "s_test", self.prompt, "abcdef")

    def test_split_reply(self):
        self.assertEqual(self.verify([
            self.user, b": ping\n", event("thinking", text="not a reply"),
            event("text", text="abc"), event("text", text="def\n"), self.end,
        ]), 5)

    def test_reject_unconfirmed_turns(self):
        for lines in (
            [self.user, self.reply],
            [self.user, self.end],
            [self.reply, self.end],
            [self.user, event("text", text=self.prompt), self.end],
            [self.user, event("text", "s_other", text="abcdef"), self.end],
            [self.user, self.reply, event("turn_end", outcome="error")],
            [self.user, self.reply, event("turn_end", stopReason="cancelled")],
            [self.user, self.reply, b'data: {"event":{"type":"resync"}}', self.end],
        ):
            with self.subTest(lines=lines), self.assertRaises(gate.GateFailure):
                self.verify(lines)

    def test_heartbeats_cannot_extend_deadline(self):
        with patch.object(gate.time, "monotonic", side_effect=[0, 50]):
            with self.assertRaisesRegex(gate.GateFailure, "timeout"):
                self.verify([b": ping\n"])


if __name__ == "__main__":
    unittest.main()
