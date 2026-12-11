"""Native fixture controls only: no provider access and no synthetic input.

The quota-unavailable gate models a native process refusing to open. Clearing it
proves process readiness, never actual provider allowance recovery.
"""
import json
import os
import pathlib
import sys
import threading
import time


class NativeFixture:
    def __init__(self, harness, native_id):
        self.harness = harness
        self.native_id = native_id
        self.home = pathlib.Path(os.environ["NEXUS_HOME"])
        self.control = self.home / "fixture-controls" / harness
        self.control.mkdir(parents=True, exist_ok=True)
        self.record("native-launches.jsonl", {
            "pid": os.getpid(), "argv": sys.argv[1:], "nativeId": native_id,
        })
        if (self.control / "unavailable").exists():
            self.record("native-exits.jsonl", {"reason": "simulated-quota-unavailable-open"})
            sys.exit(42)

    def record(self, filename, record):
        row = {"harness": self.harness,
               "sessionId": os.environ.get("NEXUS_SESSION_ID", ""),
               "agentId": os.environ.get("NEXUS_AGENT_ID", ""),
               "nativeId": self.native_id, **record}
        # One O_APPEND write keeps records intact across old/new native processes.
        fd = os.open(self.home / filename, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, (json.dumps(row) + "\n").encode())
        finally:
            os.close(fd)

    def tick(self):
        trigger = self.control / "self-exit"
        try:
            reason = trigger.read_text().strip()
        except FileNotFoundError:
            return
        trigger.unlink()
        self.record("native-exits.jsonl", {"reason": reason})
        os._exit(42 if reason == "simulated-quota" else 0)

    def watch(self):
        def loop():
            while True:
                self.tick()
                time.sleep(.05)
        threading.Thread(target=loop, daemon=True).start()

    def unresponsive(self):
        return (self.control / "unresponsive").exists()

    def input(self, text):
        self.record("native-inputs.jsonl", {"phase": "input", "text": text})

    def completed(self):
        self.record("native-inputs.jsonl", {"phase": "completed"})
