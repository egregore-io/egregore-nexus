# SPDX-License-Identifier: Apache-2.0
"""Tests for disabling native automatic maintenance on hook writers."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from nexus_pact_recorder.protocol import RecorderError
from test_hook_codec import BINDING, GENERATION, event
from test_hook_runner import request as hook_request
from test_native import WriterProxy


class HookMaintenancePolicyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "hooks"

    def test_hook_writer_disables_automatic_maintenance_before_create_open_reconcile_and_append(self):
        import pactree
        from nexus_pact_recorder.hook_codec import batch_identity, encode_records
        from nexus_pact_recorder.hook_storage import HookRecorder

        trace: list[tuple[str, object]] = []
        actual_open = pactree.open_append_writer

        def spy_open(*args, **kwargs):
            native = actual_open(*args, **kwargs)
            trace.append(("open", str(native.path)))

            def spy_set_auto(enabled):
                trace.append(("set_automatic_maintenance", enabled))
                return native.set_automatic_maintenance(enabled)

            def spy_version():
                trace.append(("version", None))
                return native.version()

            def spy_append(batch):
                trace.append(("append_extensions", batch["batch_id"]))
                return native.append_extensions(batch)

            def spy_maintain(*m_args, **m_kwargs):
                trace.append(("maintain", None))
                return native.maintain(*m_args, **m_kwargs)

            return WriterProxy(
                native,
                set_automatic_maintenance=spy_set_auto,
                version=spy_version,
                append_extensions=spy_append,
                maintain=spy_maintain,
            )

        with patch.object(pactree, "open_append_writer", side_effect=spy_open):
            # 1. Create path + append
            writer = HookRecorder.open(self.root, BINDING, GENERATION, create=True)
            self.assertFalse(writer.recorder.automatic_maintenance)
            writer.record(event("inv-1"))
            writer.close()

            # 2. Clean reopen + prepare pending.json for reconcile test
            writer = HookRecorder.open(self.root, BINDING, GENERATION, create=False)
            state = writer.status()
            e = event("inv-2")
            legacyItem = {
                "source": writer.recorder.source,
                "batch_id": batch_identity(BINDING, e),
                "expected": state["version"],
                "previous_checkpoint": None,
                "checkpoint": None,
                "records": encode_records(BINDING, e, GENERATION),
            }
            writer.recorder.prepare(legacyItem)
            writer.close()
            self.assertTrue((writer.recorder.directory / "pending.json").exists())

            # 3. Reopen with pending.json -> reconciles inside open()
            writer = HookRecorder.open(self.root, BINDING, GENERATION, create=False)
            self.assertFalse((writer.recorder.directory / "pending.json").exists())
            writer.record(event("inv-3"))
            writer.close()

        open_indices = [i for i, item in enumerate(trace) if item[0] == "open"]
        self.assertEqual(len(open_indices), 3)
        for idx in open_indices:
            self.assertGreater(len(trace), idx + 1)
            self.assertEqual(trace[idx + 1], ("set_automatic_maintenance", False))
        for i, item in enumerate(trace):
            if item[0] in ("version", "append_extensions"):
                prior_opens = [j for j in open_indices if j < i]
                self.assertTrue(prior_opens)
                self.assertEqual(trace[prior_opens[-1] + 1], ("set_automatic_maintenance", False))
        self.assertFalse(any(item[0] == "maintain" for item in trace), trace)

    def test_hook_writer_refuses_binding_without_set_automatic_maintenance(self):
        import pactree
        from nexus_pact_recorder.hook_storage import HookRecorder

        actual_open = pactree.open_append_writer

        class MissingSwitchWriter:
            def __init__(self, native):
                self._native = native

            def __getattr__(self, name):
                if name == "set_automatic_maintenance":
                    raise AttributeError(name)
                return getattr(self._native, name)

        with patch.object(pactree, "open_append_writer", side_effect=lambda *a, **kw: MissingSwitchWriter(actual_open(*a, **kw))):
            with self.assertRaises(RecorderError) as caught:
                HookRecorder.open(self.root, BINDING, GENERATION, create=True)
        self.assertEqual(caught.exception.code, "native_unavailable")

    def test_hook_writer_multi_append_past_max_hot_segments_triggers_zero_repacks(self):
        from nexus_pact_recorder.hook_history import read_history, read_status
        from nexus_pact_recorder.hook_storage import HookRecorder

        writer = HookRecorder.open(self.root, BINDING, GENERATION, create=True)
        self.addCleanup(writer.close)
        pact_path = writer.recorder.path
        initial_stat = pact_path.stat()
        initial_id = (initial_stat.st_dev, initial_stat.st_ino)

        for i in range(25):
            ev = event(f"inv-{i}", {"kind": "text", "data": {"text": f"payload-{i}-" + ("x" * 200)}})
            res = writer.record(ev)
            self.assertEqual(res["status"], "committed")
            cur = pact_path.stat()
            self.assertEqual(
                (cur.st_dev, cur.st_ino),
                initial_id,
                f"automatic repack replaced inode on append {i + 1}",
            )
        writer.close()

        status = read_status(self.root, BINDING)
        self.assertEqual(status["receipt"]["version"]["revision"], "25")
        page = read_history(self.root, BINDING, {"cursor": None, "direction": "before", "limit": 50})
        self.assertEqual(len(page["records"]), 25)

    def test_hook_runner_append_and_close_never_call_maintain(self):
        import pactree
        from egregore_nexus.hooks import HookEvent
        from nexus_pact_recorder.hook_runner import HookLaneRecorder

        actual_open = pactree.open_append_writer
        set_auto_calls: list[bool] = []
        maintain_mock = Mock(side_effect=AssertionError("maintain must never be called by hook_runner"))

        def spy_open(*args, **kwargs):
            native = actual_open(*args, **kwargs)

            def spy_set_auto(enabled):
                set_auto_calls.append(enabled)
                return native.set_automatic_maintenance(enabled)

            return WriterProxy(
                native,
                set_automatic_maintenance=spy_set_auto,
                maintain=maintain_mock,
            )

        owner = HookLaneRecorder(self.root, BINDING["gateway"], GENERATION)
        self.addCleanup(owner.close)
        with patch.object(pactree, "open_append_writer", side_effect=spy_open):
            for i in range(20):
                req = hook_request(event(f"runner-{i}"))
                res = owner.observe(HookEvent.from_request(req))
                self.assertEqual(res.to_wire(), {"action": "continue"})
            owner.close()

        self.assertEqual(set_auto_calls, [False])
        maintain_mock.assert_not_called()


if __name__ == "__main__":
    unittest.main()
