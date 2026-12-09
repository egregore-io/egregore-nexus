# SPDX-License-Identifier: Apache-2.0
"""T-1049 Part C migration tests against real native pactree (disposable roots only)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import unittest

from nexus_pact_recorder.hook_codec import agent_recording_identity
from nexus_pact_recorder.hook_history import read_history, read_status
from nexus_pact_recorder.hook_storage import AgentHookRecorder, HookRecorder, SEGMENTS_FILENAME
from nexus_pact_recorder.migrate_v5 import PACTBIN2_MAGIC, guard_isolated_output, migrate_root
from nexus_pact_recorder.protocol import RecorderError


GATEWAY = "http://127.0.0.1:4100"
GENERATION = "t1049-part-c-test"


def _binding(agent_id: str, session_id: str) -> dict[str, str]:
    return {"gateway": GATEWAY, "agentId": agent_id, "sessionId": session_id}


def _event(binding: dict[str, str], inv_id: str, text: str) -> dict:
    return {
        "protocol": "nexus.agent-hook/v1",
        "invocationId": inv_id,
        "binding": {
            "agentId": binding["agentId"],
            "runtimeId": binding["sessionId"],
            "sessionId": binding["sessionId"],
        },
        "document": {"kind": "text", "data": {"text": text}},
    }


def _all_events(root: Path, binding: dict[str, str]) -> list[dict]:
    out: list[dict] = []
    cursor = None
    while True:
        page = read_history(root, binding, {"cursor": cursor, "direction": "after", "limit": 50})
        for entry in page["records"]:
            pl = entry["record"]["payload"]
            out.append(pl["event"] if "event" in pl else entry["hook"])
        if not page["has_after"] or page["after"] is None:
            break
        cursor = page["after"]
    return out


class T1049PartCMigrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="t1049-part-c-")
        self.addCleanup(self.tmp.cleanup)
        base = Path(self.tmp.name)
        os.chmod(base, 0o700)
        self.source_root = base / "legacy-hooks"
        self.source_root.mkdir(mode=0o700)
        self.output_root = base / "migrated-v5"
        self.output_root.mkdir(mode=0o700)

    def test_refuses_live_or_overlapping_output_paths(self):
        with self.assertRaises(RecorderError) as ctx:
            guard_isolated_output(self.source_root, self.source_root)
        self.assertEqual(ctx.exception.code, "unsafe_path")

        with self.assertRaises(RecorderError) as ctx2:
            guard_isolated_output(
                Path.home() / ".local" / "share" / "nexus" / "recordings-sdk-20261006" / "hooks",
                self.source_root,
            )
        self.assertEqual(ctx2.exception.code, "unsafe_path")

    def test_migrates_rotated_multi_segment_and_multi_session_agents_losslessly_and_stays_writable(self):
        # Agent A: 1 rotated session (multiple segments + chunked large event) + 1 second session.
        b_a1 = _binding("agent-alpha", "sess-a1")
        b_a2 = _binding("agent-alpha", "sess-a2")
        b_b1 = _binding("agent-beta", "sess-b1")

        # 1) Rotated session sess-a1 with small max_segment_bytes to force >=3 segments + 1 chunked event.
        w_a1 = HookRecorder.open(self.source_root, b_a1, GENERATION, create=True, max_segment_bytes=4096)
        sent_a1 = []
        for idx in range(18):
            body = f"alpha-s1-turn-{idx}-" + ("payload " * 140)
            ev = _event(b_a1, f"a1-inv-{idx}", body)
            w_a1.record(ev, checkpoint=f"cp-a1-{idx}")
            sent_a1.append(ev)
        # Add a genuinely chunked event (> 128 KiB CHUNK_BYTES so chunkIds are emitted & reassembled)
        big_ev = _event(b_a1, "a1-inv-chunked", "BIG:" + ("X" * 200_000))
        w_a1.record(big_ev, checkpoint="cp-a1-final")
        sent_a1.append(big_ev)
        seg_doc = json.loads((w_a1.recorder.directory / SEGMENTS_FILENAME).read_text())
        self.assertGreaterEqual(len(seg_doc["segments"]), 2)
        w_a1.close()

        # 2) Second session sess-a2 for SAME agent-alpha (different generation token).
        w_a2 = HookRecorder.open(self.source_root, b_a2, "gen-2", create=True)
        sent_a2 = []
        for idx in range(5):
            ev = _event(b_a2, f"a2-inv-{idx}", f"alpha-s2-turn-{idx}")
            w_a2.record(ev, checkpoint=f"cp-a2-{idx}")
            sent_a2.append(ev)
        w_a2.close()

        # 3) Separate agent-beta session sess-b1.
        w_b1 = HookRecorder.open(self.source_root, b_b1, GENERATION, create=True)
        sent_b1 = []
        for idx in range(4):
            ev = _event(b_b1, f"b1-inv-{idx}", f"beta-s1-turn-{idx}")
            w_b1.record(ev, checkpoint=f"cp-b1-{idx}")
            sent_b1.append(ev)
        w_b1.close()

        # Snapshot source directory mtimes/files to prove strictly read-only source handling.
        before_files = sorted(
            (str(p.relative_to(self.source_root)), p.stat().st_size, p.stat().st_mtime_ns)
            for p in self.source_root.rglob("*")
            if p.is_file()
        )

        report = migrate_root(
            self.source_root,
            self.output_root,
            batch_size=8,
            maintain_every=2,
            validate_file=True,
        )

        # Source root was untouched.
        after_files = sorted(
            (str(p.relative_to(self.source_root)), p.stat().st_size, p.stat().st_mtime_ns)
            for p in self.source_root.rglob("*")
            if p.is_file()
        )
        self.assertEqual(before_files, after_files)

        self.assertEqual(report["agent_count"], 2)
        self.assertEqual(report["session_count"], 3)
        self.assertEqual(report["total_records"], len(sent_a1) + len(sent_a2) + len(sent_b1))

        # Exactly 2 v5 agent directories exist, each with valid PACTBIN2 agent.pact and no scratch ownership DB.
        alpha_id = agent_recording_identity(GATEWAY, "agent-alpha")
        beta_id = agent_recording_identity(GATEWAY, "agent-beta")
        for aid in (alpha_id, beta_id):
            adir = self.output_root / aid
            pact_file = adir / "pact" / "agent.pact"
            self.assertTrue(pact_file.is_file())
            self.assertEqual(pact_file.read_bytes()[:8], PACTBIN2_MAGIC)
            self.assertFalse((adir / "ownership.sqlite3").exists())
            manifest = json.loads((adir / "manifest.json").read_text())
            self.assertEqual(manifest["version"], 5)
            self.assertEqual(manifest["branch_id"], "main")

        # Record-for-record exact parity across ALL 3 sessions (including rotated & chunked sess-a1).
        self.assertEqual(_all_events(self.output_root, b_a1), sent_a1)
        self.assertEqual(_all_events(self.output_root, b_a2), sent_a2)
        self.assertEqual(_all_events(self.output_root, b_b1), sent_b1)

        # read_status works and preserves final checkpoints!
        self.assertEqual(read_status(self.output_root, b_a1)["receipt"]["checkpoint"], "cp-a1-final")
        self.assertEqual(read_status(self.output_root, b_a2)["receipt"]["checkpoint"], "cp-a2-4")
        self.assertEqual(read_status(self.output_root, b_b1)["receipt"]["checkpoint"], "cp-b1-3")

        # Post-migration writability (P2-3 compatible!): resume sess-a1 AND start brand-new sess-a3!
        resumed = AgentHookRecorder.open(self.output_root, GATEWAY, "agent-alpha", "gen-live", create=False)
        try:
            ev_new_a1 = _event(b_a1, "a1-inv-resumed", "after-migration-turn")
            resumed.record(b_a1, ev_new_a1, checkpoint="cp-a1-resumed")
            b_a3 = _binding("agent-alpha", "sess-a3")
            ev_a3 = _event(b_a3, "a3-inv-0", "brand-new-session")
            resumed.record(b_a3, ev_a3, checkpoint="cp-a3-0")
        finally:
            resumed.close()

        self.assertEqual(_all_events(self.output_root, b_a1), [*sent_a1, ev_new_a1])
        self.assertEqual(_all_events(self.output_root, b_a3), [ev_a3])
        self.assertEqual(_all_events(self.output_root, b_a2), sent_a2)

    def test_multipage_after_cursor_pagination_never_truncates(self):
        from unittest.mock import patch
        import nexus_pact_recorder.migrate_v5 as mv5

        b = _binding("agent-paged", "sess-paged")
        w = HookRecorder.open(self.source_root, b, GENERATION, create=True)
        sent = []
        for idx in range(25):
            ev = _event(b, f"pg-{idx}", f"paged-turn-{idx}")
            w.record(ev, checkpoint=f"cp-pg-{idx}")
            sent.append(ev)
        w.close()

        orig_iter = mv5._iter_legacy_records_forward

        def small_page_iter(src, binding):
            return orig_iter(src, binding, page_limit=4)

        with patch.object(mv5, "_iter_legacy_records_forward", side_effect=small_page_iter):
            report = migrate_root(self.source_root, self.output_root, batch_size=7, maintain_every=0)
        self.assertEqual(report["total_records"], 25)
        self.assertEqual(_all_events(self.output_root, b), sent)


if __name__ == "__main__":
    unittest.main()
