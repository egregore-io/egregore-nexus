# SPDX-License-Identifier: Apache-2.0
import copy
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import Mock, patch


def batch_for(recorder, batch_id="b1", checkpoint="cp1", row_id="r1"):
    state = recorder.status()
    return {"source": "gateway", "batch_id": batch_id, "expected": state["version"],
            "previous_checkpoint": (state["latest_receipt"]["checkpoint"]
                                    if state["latest_receipt"] is not None else None),
            "checkpoint": checkpoint, "messages": [{"row_id": row_id, "role": "user",
            "parts": [{"componentType": "text_content", "content": "secret payload"}],
            "aux": {"when_ms": 1}}]}


class WriterProxy:
    """Fault the boundary response, while keeping actual native file operations."""
    def __init__(self, writer, **overrides):
        self.writer = writer
        self.overrides = overrides

    def __getattr__(self, name):
        return self.overrides.get(name, getattr(self.writer, name))


@unittest.skipUnless(importlib.util.find_spec("nexus_pact_recorder"), "package not implemented")
class NativeTests(unittest.TestCase):
    def setUp(self):
        from nexus_pact_recorder.native import Recorder
        from nexus_pact_recorder.protocol import RecorderError
        self.Recorder, self.Error = Recorder, RecorderError
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "recordings"

    def open(self, create=True, recording_id="rec", source="gateway"):
        recorder = self.Recorder.open(self.root, recording_id, source, create=create)
        self.addCleanup(recorder.close)
        return recorder

    def test_full_native_receipt_null_checkpoint_and_exact_duplicate(self):
        recorder = self.open()
        self.assertIsNone(recorder.status()["latest_receipt"])
        batch = batch_for(recorder, checkpoint=None)
        result = recorder.append(batch)
        self.assertEqual(result["status"], "committed")
        receipt = result["receipt"]
        self.assertEqual(set(receipt), {"version", "transaction_id", "source", "batch_id",
                                       "request_digest", "checkpoint", "row_ids"})
        self.assertIsNone(receipt["checkpoint"])
        self.assertEqual(recorder.status()["latest_receipt"], receipt)
        self.assertEqual(recorder.append(batch), {"status": "already_committed", "receipt": receipt})
        self.assertEqual(recorder.status()["version"]["revision"], 1)
        recorder.close()
        reopened = self.open(False)
        self.assertEqual(reopened.status()["latest_receipt"], receipt)
        self.assertFalse((self.root / "rec/pending.json").exists())

    def test_changed_same_id_refused_and_successor_blocked(self):
        recorder = self.open()
        batch = batch_for(recorder)
        recorder.append(batch)
        changed = copy.deepcopy(batch)
        changed["messages"][0]["parts"][0]["content"] = "drifted"
        with self.assertRaises(self.Error):
            recorder.append(changed)
        pending = (self.root / "rec/pending.json").read_bytes()
        with self.assertRaises(self.Error):
            recorder.append(batch_for(recorder, "b2", "cp2", "r2"))
        self.assertEqual((self.root / "rec/pending.json").read_bytes(), pending)
        self.assertEqual(recorder.status()["version"]["revision"], 1)
        recorder.close()
        with self.assertRaises(self.Error):
            self.open(False)

    def test_pending_is_frozen_and_predecessor_is_full_receipt(self):
        recorder = self.open()
        first = recorder.append(batch_for(recorder, checkpoint=None))["receipt"]
        second = batch_for(recorder, "b2", "cp2", "r2")
        recorder.prepare(second)
        second["messages"][0]["parts"][0]["content"] = "mutated caller"
        saved = json.loads((self.root / "rec/pending.json").read_text())
        self.assertEqual(saved["predecessor"], first)
        self.assertEqual(saved["batch"]["messages"][0]["parts"][0]["content"], "secret payload")
        recorder.close()
        reopened = self.open(False)
        self.assertEqual(reopened.status()["version"]["revision"], 2)

    def test_live_pending_binding_rejects_boolean_and_float_versions(self):
        for replacement in (True, 1.0):
            with self.subTest(version=replacement):
                recorder = self.open(recording_id="pending-" + type(replacement).__name__)
                batch = batch_for(recorder)
                recorder.prepare(batch)
                pending_path = recorder.directory / "pending.json"
                pending = json.loads(pending_path.read_text())
                pending["binding"]["version"] = replacement
                raw = json.dumps(pending).encode()
                pending_path.write_bytes(raw)
                before = recorder.path.read_bytes()
                native = recorder.writer
                append = Mock(wraps=native.append_batch)
                recorder.writer = WriterProxy(native, append_batch=append)
                with self.assertRaises(self.Error) as caught:
                    recorder.reconcile()
                self.assertEqual(caught.exception.code, "corrupt_state")
                append.assert_not_called()
                self.assertEqual(pending_path.read_bytes(), raw)
                self.assertEqual(recorder.path.read_bytes(), before)
                self.assertEqual(native.version()["revision"], 0)
                self.assertIsNone(native.lookup("gateway", "b1"))

    def test_reopened_pending_binding_rejects_boolean_and_float_versions(self):
        import pactree
        for replacement in (True, 1.0):
            with self.subTest(version=replacement):
                recorder = self.open(recording_id="reopen-pending-" + type(replacement).__name__)
                recorder.prepare(batch_for(recorder))
                pending_path = recorder.directory / "pending.json"
                pending = json.loads(pending_path.read_text())
                pending["binding"]["version"] = replacement
                raw = json.dumps(pending).encode()
                pending_path.write_bytes(raw)
                recorder.close()
                before = recorder.path.read_bytes()
                open_native = pactree.open_append_writer
                appends = []
                def spy_open(*args, **kwargs):
                    native = open_native(*args, **kwargs)
                    append = Mock(wraps=native.append_batch)
                    appends.append(append)
                    return WriterProxy(native, append_batch=append)
                with patch.object(pactree, "open_append_writer", side_effect=spy_open):
                    with self.assertRaises(self.Error) as caught:
                        self.open(False, recorder.directory.name)
                self.assertEqual(caught.exception.code, "corrupt_state")
                for append in appends:
                    append.assert_not_called()
                self.assertEqual(pending_path.read_bytes(), raw)
                self.assertEqual(recorder.path.read_bytes(), before)
                self.assertEqual(pactree.open_handle(recorder.path).info()["revision"], 0)

    def test_live_manifest_rejects_boolean_and_float_versions_before_status_or_append(self):
        for replacement in (True, 1.0):
            for operation in ("status", "append"):
                with self.subTest(version=replacement, operation=operation):
                    recorder = self.open(recording_id="manifest-" + type(replacement).__name__ + "-" + operation)
                    batch = batch_for(recorder)
                    recorder.prepare(batch)
                    pending_path = recorder.directory / "pending.json"
                    pending_before = pending_path.read_bytes()
                    manifest_path = recorder.directory / "manifest.json"
                    manifest = json.loads(manifest_path.read_text())
                    manifest["version"] = replacement
                    raw = json.dumps(manifest).encode()
                    manifest_path.write_bytes(raw)
                    before = recorder.path.read_bytes()
                    native = recorder.writer
                    append = Mock(wraps=native.append_batch)
                    recorder.writer = WriterProxy(native, append_batch=append)
                    with self.assertRaises(self.Error) as caught:
                        if operation == "status":
                            recorder.status()
                        else:
                            recorder.append(batch)
                    self.assertEqual(caught.exception.code, "corrupt_state")
                    append.assert_not_called()
                    self.assertEqual(pending_path.read_bytes(), pending_before)
                    self.assertEqual(manifest_path.read_bytes(), raw)
                    self.assertEqual(recorder.path.read_bytes(), before)
                    self.assertEqual(native.version()["revision"], 0)
                    self.assertIsNone(native.lookup("gateway", "b1"))

    def test_reopened_manifest_rejects_boolean_and_float_versions_without_mutation(self):
        import pactree
        for replacement in (True, 1.0):
            with self.subTest(version=replacement):
                recorder = self.open(recording_id="reopen-manifest-" + type(replacement).__name__)
                recorder.prepare(batch_for(recorder))
                pending_path = recorder.directory / "pending.json"
                pending_before = pending_path.read_bytes()
                recorder.close()
                manifest_path = recorder.directory / "manifest.json"
                manifest = json.loads(manifest_path.read_text())
                manifest["version"] = replacement
                raw = json.dumps(manifest).encode()
                manifest_path.write_bytes(raw)
                before = recorder.path.read_bytes()
                with patch.object(pactree, "open_append_writer", wraps=pactree.open_append_writer) as opened:
                    with self.assertRaises(self.Error) as caught:
                        self.open(False, recorder.directory.name)
                    opened.assert_not_called()
                self.assertEqual(caught.exception.code, "corrupt_state")
                self.assertEqual(pending_path.read_bytes(), pending_before)
                self.assertEqual(manifest_path.read_bytes(), raw)
                self.assertEqual(recorder.path.read_bytes(), before)
                self.assertEqual(pactree.open_handle(recorder.path).info()["revision"], 0)

    def test_source_version_and_path_binding_refused_before_native_mutation(self):
        recorder = self.open()
        wrong = batch_for(recorder)
        wrong["source"] = "other"
        with self.assertRaises(self.Error):
            recorder.append(wrong)
        self.assertFalse((self.root / "rec/pending.json").exists())
        recorder.close()
        with self.assertRaises(self.Error):
            self.open(False, source="other")
        manifest_path = self.root / "rec/manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["file_identity"] = "f" * 64
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaises(self.Error):
            self.open(False)

    def test_predecessor_change_with_null_checkpoint_blocks_reconciliation(self):
        recorder = self.open()
        recorder.append(batch_for(recorder, checkpoint=None))
        recorder.prepare(batch_for(recorder, "b2", None, "r2"))
        path = self.root / "rec/pending.json"
        pending = json.loads(path.read_text())
        pending["predecessor"]["transaction_id"] = "different"
        path.write_text(json.dumps(pending))
        recorder.close()
        with self.assertRaises(self.Error):
            self.open(False)
        self.assertTrue(path.exists())

    def test_corrupt_journal_never_repaired(self):
        recorder = self.open()
        recorder.prepare(batch_for(recorder))
        recorder.close()
        path = self.root / "rec/pending.json"
        path.write_bytes(b"not json secret")
        with self.assertRaises(self.Error) as caught:
            self.open(False)
        self.assertNotIn("secret", str(caught.exception))
        self.assertEqual(path.read_bytes(), b"not json secret")

    def test_nonobject_journal_is_never_absence_or_overwritten(self):
        for value in (None, [], "corrupt", 0, True):
            with self.subTest(value=value):
                recorder = self.open(recording_id="bad-" + str(type(value).__name__))
                batch = batch_for(recorder)
                recorder.prepare(batch)
                path = recorder.directory / "pending.json"
                raw = json.dumps(value).encode()
                path.write_bytes(raw)
                with self.assertRaises(self.Error) as caught:
                    recorder.append(batch)
                self.assertEqual(caught.exception.code, "corrupt_state")
                self.assertEqual(path.read_bytes(), raw)
                self.assertEqual(recorder.status()["version"]["revision"], 0)
                recorder.close()
                import pactree
                with patch.object(pactree, "open_append_writer", wraps=pactree.open_append_writer) as opened:
                    with self.assertRaises(self.Error):
                        self.open(False, recorder.directory.name)
                    opened.assert_not_called()
                self.assertEqual(path.read_bytes(), raw)

    def test_invalid_manifest_never_opens_native_or_creates_ownership(self):
        for index, value in enumerate((None, [], "corrupt", 0, True, {})):
            with self.subTest(value=value):
                directory = self.root / ("bad-" + str(index))
                (directory / "pact").mkdir(parents=True, mode=0o700)
                self.root.chmod(0o700)
                directory.chmod(0o700)
                manifest = directory / "manifest.json"
                manifest.write_text(json.dumps(value))
                manifest.chmod(0o600)
                import pactree
                with patch.object(pactree, "open_append_writer", wraps=pactree.open_append_writer) as opened:
                    with self.assertRaises(self.Error):
                        self.open(False, directory.name)
                    opened.assert_not_called()
                self.assertFalse((directory / "pact/session.pact").exists())
                self.assertFalse((directory / "ownership.sqlite3").exists())

    def test_open_pins_main_and_prior_derived_depth_policy(self):
        import pactree
        with patch.object(pactree, "open_append_writer", wraps=pactree.open_append_writer) as opened:
            recorder = self.open()
        opened.assert_called_once_with(recorder.path, branch_id="main", derived_depth=True)

    def test_stdout_guard_releases_fds_and_helpers_even_with_held_native_duplicate(self):
        from nexus_pact_recorder.native import native_call
        import threading
        held = []
        before = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").exists() else None
        def noise():
            held.append(os.dup(1))
            os.write(1, b"private-native-output")
        try:
            with self.assertRaises(self.Error) as caught:
                native_call(noise)
            self.assertEqual(caught.exception.code, "native_stdout")
            self.assertFalse(any(thread.name == "pact-recorder-stdout" for thread in threading.enumerate()))
        finally:
            for fd in held:
                os.close(fd)
        if before is not None:
            self.assertEqual(len(os.listdir("/proc/self/fd")), before)

    def test_unavailable_runtime_stdout_flush_fails_before_native_or_storage(self):
        with patch("ctypes.CDLL", side_effect=OSError("unsupported runtime")):
            with self.assertRaises(self.Error) as caught:
                self.open()
        self.assertEqual(caught.exception.code, "native_stdout_unavailable")
        self.assertFalse(self.root.exists())

    def test_native_call_restores_scoped_umask_after_success_and_failure(self):
        if os.name != "posix":
            self.skipTest("POSIX umask qualification")
        from nexus_pact_recorder.native import native_call
        prior = os.umask(0o022)
        observed = []
        def inspect(fail=False):
            current = os.umask(0o077)
            os.umask(current)
            observed.append(current)
            if fail:
                raise RuntimeError("native failure")
        try:
            native_call(inspect)
            with self.assertRaises(self.Error):
                native_call(inspect, True)
            current = os.umask(0o022)
            self.assertEqual(current, 0o022)
            self.assertEqual(observed, [0o077, 0o077])
        finally:
            os.umask(prior)

    def test_empty_parts_rejected_before_journal_or_append(self):
        recorder = self.open()
        batch = batch_for(recorder)
        batch["messages"][0]["parts"] = []
        with self.assertRaises(self.Error):
            recorder.append(batch)
        self.assertFalse((recorder.directory / "pending.json").exists())

    def test_opaque_checkpoints_roundtrip_without_identifier_normalization(self):
        recorder = self.open()
        checkpoints = ("", "provider/session/token", "line\nfeed\x00", "é" * 2048)
        for index, checkpoint in enumerate(checkpoints):
            batch = batch_for(recorder, "b" + str(index), checkpoint, "r" + str(index))
            receipt = recorder.append(batch)["receipt"]
            self.assertEqual(receipt["checkpoint"], checkpoint)
            self.assertEqual(recorder.append(batch)["receipt"], receipt)

    def test_exclusive_lock_and_create_never_adopts(self):
        recorder = self.open()
        with self.assertRaises(self.Error):
            self.open(False)
        recorder.close()
        self.open(False).close()
        with self.assertRaises(self.Error):
            self.open(True)
        (self.root / "unowned/pact").mkdir(parents=True)
        (self.root / "unowned/pact/session.pact").write_bytes(b"unowned")
        with self.assertRaises(self.Error):
            self.open(False, "unowned")

    def test_symlinks_and_relative_roots_refused(self):
        with self.assertRaises(self.Error):
            self.Recorder.open(Path("relative"), "rec", "gateway", create=True)
        link = Path(self.temp.name) / "link"
        link.symlink_to(Path(self.temp.name), target_is_directory=True)
        with self.assertRaises(self.Error):
            self.Recorder.open(link / "child", "rec", "gateway", create=True)
        recorder = self.open()
        recorder.close()
        path = self.root / "rec/pending.json"
        path.symlink_to(Path(self.temp.name) / "missing")
        with self.assertRaises(self.Error):
            self.open(False)

    def test_missing_native_capability_fails_without_creating_root(self):
        with patch("nexus_pact_recorder.native.importlib.import_module", return_value=types.SimpleNamespace()):
            with self.assertRaises(self.Error) as caught:
                self.open()
        self.assertEqual(caught.exception.code, "native_unavailable")
        self.assertFalse(self.root.exists())

    def test_owned_directory_permissions(self):
        self.open()
        if os.name == "posix":
            for path in (self.root, self.root / "rec", self.root / "rec/pact"):
                self.assertEqual(path.stat().st_mode & 0o777, 0o700)

    def test_live_file_replacement_is_detected_before_append(self):
        recorder = self.open()
        batch = batch_for(recorder)
        import pactree
        replacement = self.root / "other.pact"
        other = pactree.open_append_writer(replacement)
        other.close()
        replacement.chmod(0o600)
        replacement.replace(self.root / "rec/pact/session.pact")
        with self.assertRaises(self.Error):
            recorder.append(batch)
        self.assertFalse((self.root / "rec/pending.json").exists())

    def test_target_and_directory_symlinks_never_adopted(self):
        recorder = self.open()
        recorder.close()
        directory = self.root / "rec"
        moved = self.root / "moved"
        directory.rename(moved)
        directory.symlink_to(moved, target_is_directory=True)
        with self.assertRaises(self.Error):
            self.open(False)
        directory.unlink()
        moved.rename(directory)
        native = directory / "pact/session.pact"
        target = Path(self.temp.name) / "native.pact"
        native.rename(target)
        native.symlink_to(target)
        with self.assertRaises(self.Error):
            self.open(False)

    def test_older_exact_retry_returns_original_receipt(self):
        recorder = self.open()
        first_batch = batch_for(recorder)
        first = recorder.append(first_batch)
        second = recorder.append(batch_for(recorder, "b2", "cp2", "r2"))
        self.assertEqual(recorder.append(first_batch), {"status": "already_committed", "receipt": first["receipt"]})
        self.assertEqual(recorder.status()["latest_receipt"], second["receipt"])
        self.assertEqual(recorder.status()["version"]["revision"], 2)

    def test_no_native_receipt_cannot_be_acknowledged(self):
        recorder = self.open()
        original = recorder.writer
        def lost_receipt(batch):
            original.append_batch(batch)
            return {"status": "committed", "receipt": None}
        recorder.writer = WriterProxy(original, append_batch=lost_receipt)
        with self.assertRaises(self.Error):
            recorder.append(batch_for(recorder))
        self.assertTrue((self.root / "rec/pending.json").exists())
        recorder.close()
        recovered = self.open(False)
        self.assertEqual(recovered.status()["version"]["revision"], 1)

    def test_missing_latest_receipt_is_not_empty_committed_file(self):
        recorder = self.open()
        recorder.append(batch_for(recorder))
        recorder.writer = WriterProxy(recorder.writer, latest_receipt=lambda source: None)
        with self.assertRaises(self.Error):
            recorder.status()

    def test_retry_compares_json_types_not_python_numeric_equality(self):
        recorder = self.open()
        batch = batch_for(recorder)
        recorder.prepare(batch)
        batch["messages"][0]["aux"]["when_ms"] = True
        with self.assertRaises(self.Error):
            recorder.append(batch)
        self.assertEqual(recorder.status()["version"]["revision"], 0)

    def test_all_receipt_fields_are_verified_before_journal_clearance(self):
        for key, value in (("source", "wrong"), ("batch_id", "wrong"), ("request_digest", "0" * 64),
                           ("transaction_id", "wrong"), ("checkpoint", "wrong"), ("row_ids", ["other"]),
                           ("version", {"file_identity": "f" * 64, "generation": True,
                                        "branch_id": "main", "revision": 1})):
            with self.subTest(key=key):
                recorder = self.open(recording_id="rec-" + key)
                original = recorder.writer
                def tampered(batch):
                    result = original.append_batch(batch)
                    result["receipt"][key] = value
                    return result
                recorder.writer = WriterProxy(original, append_batch=tampered)
                with self.assertRaises(self.Error):
                    recorder.append(batch_for(recorder))
                self.assertTrue((recorder.directory / "pending.json").exists())
                recorder.close()

    def test_lookup_receipt_types_are_independently_strict_before_ack(self):
        for field, replacement in (("revision", True), ("generation", 2.0)):
            with self.subTest(field=field):
                recorder = self.open(recording_id="lookup-" + field)
                original = recorder.writer
                def changed_lookup(source, batch_id):
                    receipt = original.lookup(source, batch_id)
                    if receipt is not None:
                        receipt["version"][field] = replacement
                    return receipt
                recorder.writer = WriterProxy(original, lookup=changed_lookup)
                batch = batch_for(recorder)
                with self.assertRaises(self.Error):
                    recorder.append(batch)
                self.assertTrue((recorder.directory / "pending.json").exists())
                actual = original.lookup("gateway", batch["batch_id"])
                self.assertIs(type(actual["version"][field]), int)
                self.assertEqual(original.version()["revision"], 1)
                recorder.close()
                recovered = self.open(False, recorder.directory.name)
                self.assertEqual(recovered.status()["latest_receipt"], actual)
                self.assertEqual(recovered.append(batch), {"status": "already_committed", "receipt": actual})
                self.assertEqual(recovered.status()["version"]["revision"], 1)

    def test_native_failure_keeps_pending_and_never_echoes_exception(self):
        recorder = self.open()
        batch = batch_for(recorder)
        def failure(_):
            raise RuntimeError("private secret payload")
        recorder.writer = WriterProxy(recorder.writer, append_batch=failure)
        with self.assertRaises(self.Error) as caught:
            recorder.append(batch)
        self.assertEqual(caught.exception.code, "native_failure")
        self.assertNotIn("secret", str(caught.exception))
        with self.assertRaises(self.Error):
            recorder.append(batch_for(recorder, "b2", "cp2", "r2"))
        recorder.close()
        recovered = self.open(False)
        self.assertEqual(recovered.status()["version"]["revision"], 1)

    def test_uncertain_journal_clearance_restores_pending_and_blocks_successor(self):
        recorder = self.open()
        batch = batch_for(recorder)
        recorder.prepare(batch)
        with patch("nexus_pact_recorder.storage.sync_directory", side_effect=OSError("disk uncertainty")):
            with self.assertRaises(Exception):
                recorder.reconcile()
        self.assertTrue((recorder.directory / "pending.json").exists())
        with self.assertRaises(self.Error):
            recorder.append(batch_for(recorder, "b2", "cp2", "r2"))
        recorder.close()
        self.assertEqual(self.open(False).status()["version"]["revision"], 1)


if __name__ == "__main__":
    unittest.main()
