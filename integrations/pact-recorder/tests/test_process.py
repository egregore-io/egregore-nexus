# SPDX-License-Identifier: Apache-2.0
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


@unittest.skipUnless(importlib.util.find_spec("nexus_pact_recorder"), "package not implemented")
class ProcessTests(unittest.TestCase):
    def test_native_stdout_contamination_never_reaches_jsonl_or_ack(self):
        from nexus_pact_recorder.native import Recorder
        from test_native import batch_for
        script = '''
import os, sys
import pactree
import nexus_pact_recorder.native as boundary
root, phase, kind = sys.argv[1:]
def noise():
    if kind == "python":
        print("private-native-output")
    elif kind == "libc":
        import ctypes
        ctypes.CDLL(None).printf(b"private-native-output")
    else:
        chunk = b"private-native-output" * 2048
        for _ in range(256):
            remaining = memoryview(chunk)
            while remaining:
                written = os.write(1, remaining)
                remaining = remaining[written:]
original_import = boundary.importlib.import_module
def imported(name):
    result = original_import(name)
    if phase == "import" and name == "pactree":
        noise()
    return result
boundary.importlib.import_module = imported
original_open = pactree.open_append_writer
class Writer:
    def __init__(self, writer): self.writer = writer
    def __getattr__(self, name): return getattr(self.writer, name)
    def append_batch(self, batch):
        result = self.writer.append_batch(batch)
        if phase == "append": noise()
        return result
def opened(*args, **kwargs):
    result = original_open(*args, **kwargs)
    if phase == "open": noise()
    return Writer(result)
pactree.open_append_writer = opened
from nexus_pact_recorder.__main__ import main
sys.argv = ["recorder", "--root", root]
raise SystemExit(main())
'''
        for phase in ("import", "open", "append"):
            for kind in ("python", "fd", "libc"):
                with self.subTest(phase=phase, kind=kind), tempfile.TemporaryDirectory() as temp:
                    root = Path(temp) / "owned"
                    requests = [{"version": 1, "request_id": "open", "op": "open", "recording_id": "rec",
                                 "source": "gateway", "create": phase != "append"}]
                    if phase == "append":
                        recorder = Recorder.open(root, "rec", "gateway", create=True)
                        batch = batch_for(recorder)
                        recorder.close()
                        requests += [{"version": 1, "request_id": "append", "op": "append", "batch": batch},
                                     {"version": 1, "request_id": "close", "op": "close"}]
                    result = subprocess.run([sys.executable, "-c", script, str(root), phase, kind],
                                            input=b"".join(json.dumps(request).encode() + b"\n" for request in requests),
                                            capture_output=True, timeout=20)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertFalse(b"private-native-output" in result.stdout, "native output leaked into protocol")
                    self.assertEqual(result.stderr, b"")
                    responses = [json.loads(line) for line in result.stdout.splitlines()]
                    failed = responses[1 if phase == "append" else 0]
                    self.assertFalse(failed["ok"])
                    self.assertEqual(failed["error"]["code"], "native_stdout")
                    if phase == "import":
                        self.assertFalse(root.exists())
                    elif phase == "append":
                        self.assertTrue((root / "rec/pending.json").exists())
                        recovered = Recorder.open(root, "rec", "gateway", create=False)
                        self.assertEqual(recovered.status()["version"]["revision"], 1)
                        recovered.close()

    def test_buffered_libc_stdout_is_refused_before_following_json_response(self):
        script = '''
import ctypes, json
from nexus_pact_recorder.native import native_call
from nexus_pact_recorder.protocol import RecorderError
try:
    native_call(ctypes.CDLL(None).printf, b"buffered-native-noise")
except RecorderError as error:
    result = {"ok": False, "code": error.code}
else:
    result = {"ok": True}
print(json.dumps(result), flush=True)
'''
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, timeout=10)
        self.assertFalse(b"buffered-native-noise" in result.stdout, "libc buffer escaped native isolation")
        self.assertEqual(json.loads(result.stdout), {"ok": False, "code": "native_stdout"})
        self.assertEqual(result.stderr, b"")

    def test_gil_retained_native_output_and_buffered_overflow_are_bounded(self):
        script = '''
import ctypes, json, os, sys, threading
from nexus_pact_recorder.native import native_call
from nexus_pact_recorder.protocol import RecorderError
mode = sys.argv[1]
runtime = ctypes.PyDLL(None)
runtime.write.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t]
runtime.write.restype = ctypes.c_ssize_t
runtime.setvbuf.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int, ctypes.c_size_t]
runtime.setvbuf.restype = ctypes.c_int
runtime.fwrite.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_size_t, ctypes.c_void_p]
runtime.fwrite.restype = ctypes.c_size_t
runtime.ferror.argtypes = [ctypes.c_void_p]
runtime.ferror.restype = ctypes.c_int
stdout = ctypes.c_void_p.in_dll(runtime, "stdout")
payload = b"native-buffer-payload" * 65536
buffer = ctypes.create_string_buffer(len(payload) * 2)
retained_stdout = sys.__stdout__ if mode == "dunder" else sys.stdout
written = None
def noise():
    global written
    if mode == "write":
        written = runtime.write(1, payload, len(payload))
    elif mode in ("retained", "dunder"):
        written = retained_stdout.write(payload.decode())
    else:
        assert runtime.setvbuf(stdout, buffer, 0, len(buffer)) == 0
        written = runtime.fwrite(payload, 1, len(payload), stdout)
before = len(os.listdir("/proc/self/fd"))
try:
    native_call(noise)
except RecorderError as error:
    result = {"ok":False, "code":error.code}
else:
    result = {"ok":True}
native_call(lambda: None)
result.update(fd_delta=len(os.listdir("/proc/self/fd"))-before,
              helper_alive=any(t.name == "pact-recorder-stdout" for t in threading.enumerate()),
              stdio_error=runtime.ferror(stdout),
              short_write=written is not None and written < len(payload))
print(json.dumps(result), flush=True)
'''
        for mode in ("write", "buffered", "retained", "dunder"):
            with self.subTest(mode=mode):
                try:
                    result = subprocess.run([sys.executable, "-c", script, mode],
                                            capture_output=True, timeout=3)
                except subprocess.TimeoutExpired:
                    self.fail("GIL-retained native stdout exceeded the 3-second watchdog")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertFalse(b"native-buffer-payload" in result.stdout, "native buffer escaped at restore/exit")
                response = json.loads(result.stdout)
                self.assertFalse(response["ok"])
                self.assertEqual(response["code"], "native_stdout")
                self.assertEqual(response["fd_delta"], 0)
                self.assertFalse(response["helper_alive"])
                self.assertEqual(response["stdio_error"], 0)
                if mode == "write":
                    self.assertTrue(response["short_write"])
                self.assertEqual(result.stderr, b"")

    def test_another_process_cannot_steal_live_owner(self):
        from nexus_pact_recorder.native import Recorder
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "owned"
            owner = Recorder.open(root, "r", "gateway", create=True)
            self.addCleanup(owner.close)
            request = {"version": 1, "request_id": "lock", "op": "open", "recording_id": "r",
                       "source": "gateway", "create": False}
            result = subprocess.run([sys.executable, "-m", "nexus_pact_recorder", "--root", str(root)],
                                    input=json.dumps(request).encode() + b"\n", capture_output=True, timeout=10)
            response = json.loads(result.stdout)
            self.assertEqual(response["error"]["code"], "recording_locked")
            self.assertEqual(owner.status()["version"]["revision"], 0)

    def test_oversized_frame_terminates_without_opening_following_request(self):
        from nexus_pact_recorder.protocol import MAX_FRAME_BYTES
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "owned"
            request = {"version": 1, "request_id": "after", "op": "open", "recording_id": "r",
                       "source": "gateway", "create": True}
            result = subprocess.run([sys.executable, "-m", "nexus_pact_recorder", "--root", str(root)],
                                    input=b"x" * MAX_FRAME_BYTES + b"\n" + json.dumps(request).encode() + b"\n",
                                    capture_output=True, timeout=10)
            self.assertEqual(len(result.stdout.splitlines()), 1)
            self.assertEqual(json.loads(result.stdout)["error"]["code"], "frame_too_large")
            self.assertFalse(root.exists())

    def test_help_has_no_native_import_or_data_mutation(self):
        result = subprocess.run([sys.executable, "-S", "-m", "nexus_pact_recorder", "--help"],
                                capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(b"--root", result.stdout)

    def test_jsonl_errors_do_not_echo_payload_and_eof_releases_lock(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "owned"
            lines = [b'{"secret":"never-echo-me"}\n', json.dumps({"version": 1,
                     "request_id": "open", "op": "open", "recording_id": "r",
                     "source": "gateway", "create": True}).encode() + b"\n"]
            result = subprocess.run([sys.executable, "-m", "nexus_pact_recorder", "--root", str(root)],
                                    input=b"".join(lines), capture_output=True, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stderr, b"")
            replies = [json.loads(line) for line in result.stdout.splitlines()]
            self.assertFalse(replies[0]["ok"])
            self.assertNotIn(b"never-echo-me", result.stdout)
            self.assertTrue(replies[1]["ok"])
            from nexus_pact_recorder.native import Recorder
            reopened = Recorder.open(root, "r", "gateway", create=False)
            reopened.close()

    def test_actual_native_commit_then_crash_before_clearance_or_ack(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "owned"
            script = '''
import os, sys
from pathlib import Path
from nexus_pact_recorder.native import Recorder
r = Recorder.open(Path(sys.argv[1]), "r", "gateway", create=True)
b = {"source":"gateway", "batch_id":"b1", "expected":r.status()["version"],
     "previous_checkpoint":None, "checkpoint":None,
     "messages":[{"row_id":"r1", "role":"user", "parts":[
       {"componentType":"text_content", "content":"exactly once"}], "aux":{}}]}
r.prepare(b)
r.writer.append_batch(b)
os._exit(73)
'''
            crashed = subprocess.run([sys.executable, "-c", script, str(root)],
                                     capture_output=True, timeout=20)
            self.assertEqual(crashed.returncode, 73, crashed.stderr)
            self.assertEqual(crashed.stdout, b"")
            pending = root / "r/pending.json"
            frozen = json.loads(pending.read_text())["batch"]
            import pactree
            before = pactree.open_append_writer(root / "r/pact/session.pact")
            receipt = before.lookup("gateway", "b1")
            self.assertIsNotNone(receipt)
            self.assertIsNone(receipt["checkpoint"])
            before.close()
            from nexus_pact_recorder.native import Recorder
            restarted = Recorder.open(root, "r", "gateway", create=False)
            try:
                self.assertFalse(pending.exists())
                self.assertEqual(restarted.status()["latest_receipt"], receipt)
                self.assertEqual(restarted.append(frozen), {"status": "already_committed", "receipt": receipt})
                self.assertEqual(restarted.status()["version"]["revision"], 1)
            finally:
                restarted.close()
            handle = pactree.open_handle(root / "r/pact/session.pact")
            page = handle.stream(mode="message_surface", direction="before", limit=20)
            self.assertEqual(len(page["rows"]), 1)
            self.assertEqual(page["rows"][0]["payload"]["children"][0]["content"], "exactly once")

    def test_third_native_append_crash_leaves_private_recoverable_replacement(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "owned"
            script = '''
import os, sys
from pathlib import Path
from nexus_pact_recorder.native import Recorder
r = Recorder.open(Path(sys.argv[1]), "rec", "gateway", create=True)
def batch(index, checkpoint):
    state = r.status()
    previous = state["latest_receipt"]
    return {"source":"gateway", "batch_id":"b"+str(index), "expected":state["version"],
      "previous_checkpoint":previous["checkpoint"] if previous is not None else None,
      "checkpoint":checkpoint, "messages":[{"row_id":"r"+str(index), "role":"user",
      "parts":[{"componentType":"text_content", "content":"secret payload"}], "aux":{"when_ms":1}}]}
r.append(batch(1, ""))
r.append(batch(2, "provider/session/token"))
third = batch(3, "line\\nfeed\\x00")
original = r.writer
class CrashAfterNativeCommit:
    def __getattr__(self, name): return getattr(original, name)
    def append_batch(self, frozen):
        original.append_batch(frozen)
        os._exit(73)
r.writer = CrashAfterNativeCommit()
r.append(third)
'''
            result = subprocess.run([sys.executable, "-c", script, str(root)], capture_output=True, timeout=20)
            self.assertEqual(result.returncode, 73, result.stderr)
            self.assertEqual(result.stdout, b"")
            native_path = root / "rec/pact/session.pact"
            self.assertEqual(native_path.stat().st_mode & 0o777, 0o600)
            pending = root / "rec/pending.json"
            self.assertEqual(pending.stat().st_mode & 0o777, 0o600)
            frozen = json.loads(pending.read_text())["batch"]
            from nexus_pact_recorder.native import Recorder
            recovered = Recorder.open(root, "rec", "gateway", create=False)
            try:
                state = recovered.status()
                self.assertEqual(state["version"]["revision"], 3)
                self.assertEqual(state["latest_receipt"]["batch_id"], "b3")
                self.assertEqual(state["latest_receipt"]["checkpoint"], "line\nfeed\x00")
                self.assertEqual(recovered.append(frozen), {"status":"already_committed", "receipt":state["latest_receipt"]})
                self.assertEqual(recovered.status()["version"]["revision"], 3)
                self.assertFalse(pending.exists())
            finally:
                recovered.close()
            import pactree
            handle = pactree.open_handle(native_path)
            self.assertEqual(len(handle.stream(mode="message_surface", direction="before", limit=10)["rows"]), 3)


if __name__ == "__main__":
    unittest.main()
