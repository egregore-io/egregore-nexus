"""Check a Linux release in a fresh home under the disposable real-keyring wrapper."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def trial(stage):
    home = Path.home()
    root = home / ".nexus"
    require(not root.exists() and not root.is_symlink() and
            os.environ.get("XDG_RUNTIME_DIR") == str(home / "run") and
            os.environ.get("DBUS_SESSION_BUS_ADDRESS"), "expected a fresh trial home")
    checks = """PROCESS_ANCESTRY SESSION_KEY_PROOF OPERATOR_TTY PROVENANCE_KIND
        SCRIPT_IDENTITY SCRIPT_ENVELOPE SESSION_MINT SESSION_SUCCESSION
        FORK_ISOLATION WORKSPACE_CWD""".split()
    os.environ.update({"NEXUS_ENFORCE_" + name: "1" for name in checks})
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    os.environ.update(NEXUS_HOME=str(root), NEXUS_NO_SYSTEMD="1",
                      NEXUS_GATEWAY_ENABLED="1", NEXUS_SUPERVISE_GATEWAY="1",
                      NEXUS_GATEWAY_BIND="127.0.0.1", NEXUS_GATEWAY_PORT=str(port),
                      NEXUS_GATEWAY_NODE_BIN=shutil.which("node") or "",
                      NEXUS_GATEWAY_ENTRY=str(stage / "gateway/scripts/nexus-gateway.mjs"))
    print("enforcement enabled", *checks, flush=True)

    def cli(*args):
        # Keep bash as the direct foreground parent. Capture only CLI stdout.
        cmd = shlex.join([str(stage / "bin/nexus"), *args]) + ' > "$HOME/result"; exit $?\n'
        result = subprocess.run(["script", "-qec", "bash --norc -i", "/dev/null"],
                                input=cmd, capture_output=True, text=True, timeout=90)
        print(*args, "exit", result.returncode, flush=True)
        return result.returncode == 0

    def gateway_ready():
        try:
            pid = int(json.loads((root / "gateway.json").read_text())["pid"])
            parent = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1])
            if parent != int((root / "daemon.pid").read_text().strip()):
                return False
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/v1/health", timeout=2) as res:
                data = json.load(res)
                return data["status"] == "ok" and data.get("projection", {"status": "ok"})["status"] == "ok"
        except (OSError, ValueError, TypeError, KeyError, IndexError):
            return False

    try:
        started = cli("daemon", "start")
        deadline = time.monotonic() + 45
        while started and time.monotonic() < deadline and not gateway_ready():
            time.sleep(1)
        healthy = started and gateway_ready()
        print("supervised Gateway health", healthy, flush=True)
        require(started and cli("plugins", "list", "--json"), "startup or list failed")
        rows = {row["id"]: row for row in json.loads((home / "result").read_text())}
        expected = {"gateway"} | {p.name for p in (stage / "plugins").iterdir() if p.is_dir()}
        for name in sorted(expected):
            row = rows.get(name, {})
            active = (row.get("desiredState") == row.get("actualState") == "enabled"
                      and row.get("activeInDaemon") is True and not row.get("failureReason"))
            print(name, "active" if active else "FAIL", row.get("actualState"), flush=True)
            healthy &= active
    finally:
        stopped = cli("daemon", "stop")
        log = (root / "daemon.log").read_text(errors="replace")
        denied = [line for line in log.splitlines() if re.search(
            r'auth\.\S+\.(denied|enforced|would_deny)|error_code=-320(01|15)\b|boot migration failed', line)]
        print("refusals or migration failures", len(denied))
        for line in denied[:10]:
            print(*re.findall(r'(?:comm|method|operation|reason|error_code|plugin_id)="?[\w.-]+', line))
        require(log.strip() and stopped and not denied, "daemon receipt failed")
    require(healthy, "packaged startup failed")
    print("PASS packaged startup", len(expected), "active plugins")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path)
    parser.add_argument("digest")
    parser.add_argument("--keyring", type=Path, required=True)
    args = parser.parse_args()
    stage = args.stage.resolve()
    require(hashlib.sha256((stage / "SHA256SUMS").read_bytes()).hexdigest() == args.digest,
            "stage manifest mismatch")
    print((stage / "SOURCE-COMMIT").read_text().strip(), args.digest, flush=True)
    if os.environ.get("PACKAGED_TRIAL_ROOT") == str(Path.home()):
        trial(stage)
        sys.exit(0)
    subprocess.run(["sha256sum", "--check", "--quiet", "SHA256SUMS"], cwd=stage, check=True)
    with tempfile.TemporaryDirectory() as home:
        subprocess.run(["sh", str(args.keyring.resolve()), "env", "PACKAGED_TRIAL_ROOT=" + home,
                        "python3", str(Path(__file__).resolve()), str(stage), args.digest,
                        "--keyring", str(args.keyring.resolve())],
                       env=dict(os.environ, TRIAL_HOME=home), check=True)
