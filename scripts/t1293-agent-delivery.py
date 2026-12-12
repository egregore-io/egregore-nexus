#!/usr/bin/env python3
"""Prove agent bus delivery inside a disposable Linux validator with provisioned harnesses.

python3 scripts/t1293-agent-delivery.py --runtime /staged/runtime
Use --harness and/or --mode to repeat only a failed case. Output is JSONL with
receipt identifiers only. Never start a service, use a live home, or install providers.
"""

import argparse
import base64
import ctypes
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing

HARNESSES = ("claude", "codex", "agy")
MODES = ("headed", "headless")


class GateFailure(Exception):
    pass


def wait_for(check, children, stage, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if any(child.poll() is not None for child in children):
            raise GateFailure(f"private stack exited during {stage}")
        result = check()
        if result:
            return result
        time.sleep(0.2)
    raise GateFailure(f"timeout: {stage}")


def shutdown(children):
    # Detached muxes can outlive the daemon's process group. As a subreaper we
    # adopt our descendants only, even if a provider creates its own session.
    for child in reversed(children):
        if child.poll() is None:
            child.terminate()
    for child in children:
        try:
            child.wait(timeout=4)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=3)
    child_file = Path(f"/proc/self/task/{os.getpid()}/children")
    for sig in (signal.SIGTERM, signal.SIGKILL):
        end = time.monotonic() + 4
        while time.monotonic() < end:
            try:
                while os.waitpid(-1, os.WNOHANG)[0]:
                    pass
            except ChildProcessError:
                return
            for pid in child_file.read_text().split():
                try:
                    os.kill(int(pid), sig)
                except ProcessLookupError:
                    pass
            time.sleep(0.1)
    raise GateFailure("private process cleanup incomplete")


def matrix_case(runtime, harness, mode, root, children):
    home, work = root / "nexus", root / "work"
    # The operator can complete first-run setup for this exact path. Always
    # create it empty on the disposable container's tmpfs, never reuse content.
    if harness in ("claude", "agy") and mode == "headed":
        work = Path(f"/tmp/t1293-{harness}-work")
    home.mkdir()
    work.mkdir(mode=0o700)
    executable = runtime / "bin/nexus"
    gateway = runtime / "gateway"
    db = home / "gateway.db"
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    if port == 4100:
        raise GateFailure("reserved port selected")
    env = dict(os.environ, NEXUS_HOME=str(home), NEXUS_NO_SYSTEMD_SCOPE="1",
               NEXUS_GATEWAY_DB=f"file:{db}", NEXUS_GATEWAY_PORT=str(port),
               NEXUS_GATEWAY_BIND="127.0.0.1", HOST="127.0.0.1", PORT=str(port),
               RUST_MIN_STACK="33554432", PATH=f"{executable.parent}:{os.environ['PATH']}")
    if harness == "codex" and mode == "headless":
        bridge = env.get("NEXUS_CODEX_ACP_CMD") or "codex-acp"
        if not shutil.which(bridge, path=env["PATH"]):
            raise GateFailure("provide codex-acp on PATH or set NEXUS_CODEX_ACP_CMD")

    def spawn(args, cwd):
        child = subprocess.Popen(args, env=env, cwd=cwd, start_new_session=True,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                 stderr=subprocess.DEVNULL)
        children.append(child)
        return child

    def cli(op, *args):
        try:
            result = subprocess.run([executable, "--json", op, *args], env=env, cwd=work,
                                    timeout=120, check=True, stdin=subprocess.DEVNULL,
                                    capture_output=True)
            return json.loads(result.stdout)
        except (subprocess.SubprocessError, json.JSONDecodeError) as error:
            raise GateFailure(f"{op}: {type(error).__name__}") from None

    spawn([executable, "daemon", "run"], work)
    endpoint = home / "daemon-ipc-endpoint.json"
    wait_for(endpoint.is_file, children, "daemon endpoint", 30)
    if json.loads(endpoint.read_text())["path"] != str(home / "daemon-ipc.sock"):
        raise GateFailure("wrong daemon endpoint")
    server = spawn(["node", "scripts/gateway-serve.mjs", "--api-only", "--discovery=write"], gateway)
    discovery = home / "gateway.json"
    wait_for(discovery.is_file, children, "gateway discovery", 45)
    record = json.loads(discovery.read_text())
    if record["pid"] != server.pid or record["url"] != f"http://127.0.0.1:{port}":
        raise GateFailure("wrong gateway endpoint")
    flags = ["--tui", "--backend", "mux"] if mode == "headed" else ["--headless"]
    # The receipt test needs no tool privileges. Use Claude's ordinary approval
    # policy rather than asking the operator to consent to bypassing permissions.
    tail = ["--permission-mode", "default"] if (harness, mode) == ("claude", "headed") else []
    name = f"worker-{secrets.token_hex(4)}"
    sid = cli("launch", *flags, "--detach", "--fresh", "--name", name,
              "--project", "default", "--cwd", str(work), harness, *tail)["sessionId"]

    def read(sql, *params):
        with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            return conn.execute(sql, params).fetchone()

    agent_id, backend = wait_for(lambda: read(
        """SELECT agent_id, backend FROM runtime_descriptors
           WHERE session_id=? AND harness=? AND mode=? AND status!='stopped'""",
        sid, harness, mode), children, "matching runtime projection", 60)
    expected = "acp" if mode == "headless" else ("codex-appserver" if harness == "codex" else "pty")
    if backend != expected:
        raise GateFailure(f"expected {expected} transport")
    token = secrets.token_hex(10)
    body = f"Reply with only {token}. Do not use tools."
    request = {"to": name, "payload": base64.b64encode(body.encode()).decode(),
               "headers": {"priority": "normal"}, "idempotencyKey": token}
    ack = cli("bus", "send", json.dumps(request))
    if ack.get("admitted") is not True:
        raise GateFailure("message not admitted")
    mid = ack["messageId"]
    state, = wait_for(lambda: read(
        """SELECT d.state FROM delivery_outcomes d JOIN bus_messages m
             ON d.message_id=m.message_id AND d.recipient_agent_id=m.to_agent_id
           WHERE d.message_id=? AND m.body=? AND d.recipient_agent_id=?
             AND d.recipient_session_id=? AND d.state IN ('acked','delivered','unknown','error')""",
        mid, body, agent_id, sid), children, "matching delivery receipt", 180)
    if state not in ("acked", "delivered"):
        raise GateFailure(f"terminal state: {state}")
    return dict(sessionId=sid, messageId=mid, backend=backend, state=state)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", required=True, type=Path)
    parser.add_argument("--harness", choices=HARNESSES)
    parser.add_argument("--mode", choices=MODES)
    args = parser.parse_args()
    if not any(Path(p).is_file() for p in ("/.dockerenv", "/run/.containerenv")):
        parser.error("run inside a disposable Linux validator")
    if any(k.startswith("NEXUS_") and k != "NEXUS_CODEX_ACP_CMD" for k in os.environ):
        parser.error("start with a clean validator environment, not an existing Nexus session")
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):  # PR_SET_CHILD_SUBREAPER
        parser.error("cannot adopt detached test processes")
    runtime = args.runtime.resolve(strict=True)
    with (runtime / "bin/nexus").open("rb") as binary:
        print(json.dumps({"sha256": hashlib.file_digest(binary, "sha256").hexdigest()}), flush=True)
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    failed = 0
    for harness in [args.harness] if args.harness else HARNESSES:
        for mode in [args.mode] if args.mode else MODES:
            children = []
            with tempfile.TemporaryDirectory(prefix="t1293-", dir="/tmp") as root:
                try:
                    result = matrix_case(runtime, harness, mode, Path(root), children)
                except GateFailure as error:
                    result = {"failure": str(error)}
                    failed += 1
                except (OSError, KeyError, ValueError, sqlite3.Error) as error:
                    result = {"failure": type(error).__name__}
                    failed += 1
                finally:
                    shutdown(children)
            print(json.dumps(dict(harness=harness, mode=mode, **result)), flush=True)
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
