#!/usr/bin/env python3
"""Prove bundled headless ACP launches inside a disposable Linux validator.

python3 scripts/t1294-bundled-acp.py --runtime /staged/runtime [--harness claude|codex]
Requires a clean environment, Node and authenticated provider CLIs provisioned
in the disposable container (including a configured Codex model). Sends one
real initial prompt per harness. Never install adapters or mount live homes.
"""

import argparse
import ctypes
import hashlib
import http.client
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
from urllib.parse import urlencode

ADAPTERS = {"claude": "claude-agent-acp", "codex": "codex-acp"}


class GateFailure(Exception):
    pass


def validator_path(runtime, harness):
    if any(k.startswith("NEXUS_") or k in ("CODEX_PATH", "CLAUDE_CODE_EXECUTABLE")
           for k in os.environ):
        raise GateFailure("start outside Nexus with no command overrides")
    path = os.pathsep.join([str(runtime / "bin"), os.environ["PATH"]])
    if any(not Path(entry).is_absolute() for entry in path.split(os.pathsep)):
        raise GateFailure("absolute PATH entries required")
    for name in ADAPTERS.values():
        if shutil.which(name, path=path) or shutil.which(name + ".mjs", path=path):
            raise GateFailure("remove ACP adapters from PATH")
    for name in ("node", harness):
        if not shutil.which(name, path=path):
            raise GateFailure(f"missing installed {name}")
    return path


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
    for child in reversed(children):
        if child.poll() is None:
            child.terminate()
    for child in children:
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=3)
    # PR_SET_CHILD_SUBREAPER adopts only this driver's detached descendants.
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


def bundled_process(daemon_pid, node, adapter):
    # Only inspect descendants of the fresh private daemon, never host processes.
    pending = [daemon_pid]
    while pending:
        proc = Path("/proc") / str(pending.pop())
        for children in proc.glob("task/*/children"):
            try:
                pending.extend(children.read_text().split())
            except (FileNotFoundError, ProcessLookupError):
                continue
        try:
            if (proc / "exe").samefile(node):
                argv = (proc / "cmdline").read_bytes().split(b"\0")
                if argv[1:2] == [os.fsencode(adapter)]:
                    return int(proc.name)
        except (FileNotFoundError, ProcessLookupError):
            continue


def verify_reply(lines, sid, prompt, expected):
    # An idle Gateway sends heartbeat comments faster than the socket timeout.
    deadline = time.monotonic() + 45
    accepted = False
    chunks = []
    for line in lines:
        if time.monotonic() >= deadline:
            raise GateFailure("timeout: assistant turn end")
        if not line.startswith(b"data:"):
            continue
        frame = json.loads(line[5:])
        if frame.get("name") == "nexus.recording.source" and frame["value"]["sessionId"] == sid:
            continue
        event = frame.get("event", {})
        if event.get("type") != "agent.update" or event.get("sessionId") != sid:
            raise GateFailure("unexpected session event or replay gap")
        kind, data = event["kind"], event["data"]
        if kind == "user_input":
            if accepted or data.get("source") != "initial_prompt" or data.get("text") != prompt:
                raise GateFailure("unexpected prompt")
            accepted = True
        elif kind == "text" and accepted:
            chunks.append(data["text"])
        elif kind == "turn_end":
            if data.get("outcome") == "error" or data.get("stopReason", "end_turn") != "end_turn":
                raise GateFailure("failed assistant turn")
            if not accepted or "".join(chunks).strip() != expected:
                raise GateFailure("assistant reply mismatch")
            return data["streamEventId"]
    raise GateFailure("missing assistant turn end")


def read_reply(port, aid, sid, prompt, expected):
    params = urlencode(dict(agentId=aid, expectedSessionId=sid, replay="retained", view="nexus"))
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=30)) as connection:
        connection.request("GET", f"/api/v1/agent-sessions/{sid}/events?{params}")
        with connection.getresponse() as stream:
            if (stream.status != 200 or stream.headers.get("x-nexus-session-id") != sid
                    or stream.headers.get("x-nexus-agent-id") != aid):
                raise GateFailure(f"unbound session stream, HTTP {stream.status}")
            return verify_reply(stream, sid, prompt, expected)


def prove(runtime, harness, root, children):
    path = validator_path(runtime, harness)
    executable = runtime / "bin/nexus"
    adapter = runtime / "acp/bin" / (ADAPTERS[harness] + ".mjs")
    if not adapter.is_file() or not adapter.resolve().is_relative_to(runtime / "acp"):
        raise GateFailure("missing bundled ACP entrypoint")
    home, work = root / "nexus", root / "work"
    home.mkdir()
    work.mkdir()
    db = home / "gateway.db"
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    if port == 4100:
        raise GateFailure("reserved port selected")
    env = dict(os.environ, PATH=path, NEXUS_HOME=str(home), NEXUS_NO_SYSTEMD_SCOPE="1",
               NEXUS_NO_AUTOSTART="1", NEXUS_GATEWAY_DB=f"file:{db}",
               NEXUS_GATEWAY_PORT=str(port), NEXUS_GATEWAY_BIND="127.0.0.1",
               HOST="127.0.0.1", PORT=str(port), RUST_MIN_STACK="33554432")

    def spawn(args, cwd):
        child = subprocess.Popen(args, cwd=cwd, env=env, start_new_session=True,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                 stderr=subprocess.DEVNULL)
        children.append(child)
        return child

    daemon = spawn([executable, "daemon", "run"], work)
    endpoint = home / "daemon-ipc-endpoint.json"
    wait_for(endpoint.is_file, children, "daemon endpoint", 30)
    if json.loads(endpoint.read_text())["path"] != str(home / "daemon-ipc.sock"):
        raise GateFailure("wrong daemon endpoint")
    node = shutil.which("node", path=path)
    server = spawn([node, "scripts/gateway-serve.mjs", "--api-only", "--discovery=write"],
                   runtime / "gateway")
    discovery = home / "gateway.json"
    wait_for(discovery.is_file, children, "gateway discovery", 45)
    record = json.loads(discovery.read_text())
    if record["pid"] != server.pid or record["url"] != f"http://127.0.0.1:{port}":
        raise GateFailure("wrong gateway endpoint")

    expected = secrets.token_hex(10)
    prompt = f"Reply with only {expected}. Do not use tools."
    args = [executable, "--json", "launch", "--headless", "--detach", "--fresh",
            "--name", "probe-" + secrets.token_hex(4), "--project", "default",
            "--cwd", str(work), "--initial-prompt", prompt, harness]
    result = subprocess.run(args, env=env, cwd=work, timeout=180, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    if result.returncode:
        raise GateFailure(f"headless launch failed ({result.returncode})")
    sid = json.loads(result.stdout)["sessionId"]
    pid = bundled_process(daemon.pid, node, adapter)
    if not pid:
        raise GateFailure("deployed adapter not observed under daemon")

    def descriptor():
        with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            return conn.execute(
                """SELECT agent_id FROM runtime_descriptors
                   WHERE session_id=? AND harness=? AND mode='headless'
                   AND backend='acp' AND status!='stopped'""", (sid, harness)).fetchone()

    aid, = wait_for(descriptor, children, "active headless ACP descriptor", 45)
    event_id = read_reply(port, aid, sid, prompt, expected)
    return dict(sessionId=sid, agentId=aid, backend="acp", adapter=str(adapter.relative_to(runtime)),
                adapterPid=pid, turnEndEventId=event_id, replyMatched=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", required=True, type=Path)
    parser.add_argument("--harness", choices=ADAPTERS)
    args = parser.parse_args()
    if not any(Path(p).is_file() for p in ("/.dockerenv", "/run/.containerenv")):
        parser.error("run inside a disposable Linux validator")
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):  # PR_SET_CHILD_SUBREAPER
        parser.error("cannot adopt detached test processes")
    runtime = args.runtime.resolve(strict=True)
    hashes = {}
    for filename in ("bin/nexus", "acp/manifest.json", "acp/SHA256SUMS"):
        with (runtime / filename).open("rb") as file:
            hashes[filename] = hashlib.file_digest(file, "sha256").hexdigest()
    print(json.dumps({"sha256": hashes}), flush=True)
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    failed = False
    for harness in [args.harness] if args.harness else ADAPTERS:
        children = []
        with tempfile.TemporaryDirectory(prefix="t1294-", dir="/tmp") as root:
            try:
                result = prove(runtime, harness, Path(root), children)
            except GateFailure as error:
                result = {"failure": str(error)}
            except (OSError, KeyError, ValueError, sqlite3.Error, http.client.HTTPException,
                    subprocess.SubprocessError) as error:
                result = {"failure": type(error).__name__}
            finally:
                shutdown(children)
        failed |= "failure" in result
        print(json.dumps(dict(harness=harness, mode="headless", **result)), flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
