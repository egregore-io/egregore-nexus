"""Run exact remote-built native tests in one locked, disposable local container.

Fallback authority: remote bq Docker setup is unavailable (exit 70, tests unrun).
No Cargo/compiler runs locally. Only the exact source and verified binary artifacts
are mounted. Docker's default PID namespace is private; network is explicitly none.
"""
import argparse
import fcntl
import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys

def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()

parser = argparse.ArgumentParser()
parser.add_argument("--artifacts", type=pathlib.Path, required=True)
parser.add_argument("--source", type=pathlib.Path, required=True)
parser.add_argument("--image", required=True, help="resolved sha256 Docker image ID")
parser.add_argument("--source-sha", required=True)
parser.add_argument("--source-tree", required=True)
parser.add_argument("--diagnostic-native-only", action="store_true",
    help="explicit component diagnostic only; final smoke gates remain mandatory by default")
parser.add_argument("--lock", type=pathlib.Path, default=pathlib.Path(os.environ.get("NEXUS_BUILD_LOCK", str(pathlib.Path.home() / "Builds" / ".local-build.lock"))))
args = parser.parse_args()
receipt = json.loads((args.artifacts / "receipt.json").read_text())
if receipt["source"]["commit"] != args.source_sha or receipt["source"]["tree"] != args.source_tree:
    parser.error("artifact source differs from exact bq archive receipt")
if not re.fullmatch(r"sha256:[0-9a-f]{64}", args.image):
    parser.error("image must be an exact resolved sha256 ID")
target = receipt["targetDir"]
if not re.fullmatch(r"/work/jobs/bq-[0-9a-f]{32}/\.cargo-target", target):
    parser.error("unexpected embedded target path")
for name, artifact in receipt["artifacts"].items():
    path = args.artifacts / "target" / artifact["path"]
    if not path.resolve().is_relative_to((args.artifacts / "target").resolve()):
        parser.error("artifact escaped target mount")
    digest = sha256_file(path)
    if digest != artifact["sha256"]:
        parser.error("artifact hash mismatch: " + name)
image = json.loads(subprocess.check_output(["docker", "image", "inspect", args.image], text=True))[0]
print("T636_LOCAL_RUNTIME_RECEIPT " + json.dumps({"source": receipt["source"],
    "imageId": image["Id"], "imageRepoDigests": image["RepoDigests"],
    "binaryHashes": {k: v["sha256"] for k, v in receipt["artifacts"].items()},
    "diagnosticComponentOnly": args.diagnostic_native_only,
    "fallback": "bq cloud Docker unavailable exit70; tests previously UNRUN",
    "network": "none", "privatePid": True, "memory": "8g", "cpus": 6,
    "mounts": [str(args.source.resolve()), str((args.artifacts / "target").resolve())]}), flush=True)
program = r'''
import json, os, pathlib, subprocess, sys
from gi.repository import Gio, GLib
assert pathlib.Path('/usr/bin/busctl').is_file(), 'production AGY readiness prerequisite busctl absent'
receipt = json.loads(os.environ.pop('T636_ARTIFACT_RECEIPT'))
target = pathlib.Path(receipt['targetDir'])
artifacts = receipt['artifacts']
diagnostic = os.environ.pop('T636_DIAGNOSTIC_NATIVE_ONLY') == '1'
if diagnostic:
    print('T636_DIAGNOSTIC_COMPONENT native-test-binary-only; not final assembled-pin qualification', flush=True)
    commands = [[str(target / artifacts['native_recovery']['path']), '--test-threads=1', '--nocapture']]
else:
    subprocess.run(['/usr/bin/python3', '/work/source/core/crates/nexus/tests/support/native_harness/receipt_precision_control.py'], check=True)
    # Final qualification always retains the exact reaper probe and original owned-root smoke.
    commands = [
        [str(target / artifacts['acp_engine']['path']), '--exact',
         't636_generic_acp_owner_liveness_tracks_live_exit_and_failed_open_cleanup', '--test-threads=1', '--nocapture'],
        [str(target / artifacts['app_server_supervisor']['path']), '--exact',
         't636_owned_child_reaping_preserves_live_owner_and_reaps_exact_exit', '--test-threads=1', '--nocapture'],
        [str(target / artifacts['startup_revive_reboot_e2e']['path']), '--exact',
         'owned_root_exit_is_reaped_and_conditionally_recovered', '--test-threads=1', '--nocapture'],
        [str(target / artifacts['startup_revive_reboot_e2e']['path']), '--exact',
         'scratch_daemon_reboot_revives_agy_claude_codex_and_keeps_stopped_agent_stopped', '--test-threads=1', '--nocapture'],
        [str(target / artifacts['native_recovery']['path']), '--test-threads=1', '--nocapture'],
        [str(target / artifacts['native_recovery']['path']), '--exact',
         'claude_native_conditional_recovery', '--test-threads=1', '--nocapture'],
    ]
code = 0
for index, command in enumerate(commands):
    try:
        result = subprocess.run(command, timeout=180 if diagnostic else None)
    except subprocess.TimeoutExpired:
        print('T636_RUNTIME_TEST_TIMEOUT bounded-diagnostic=180s', flush=True)
        sys.exit(124)
    print('T636_RUNTIME_TEST_EXIT ' + json.dumps({'command': command, 'exit': result.returncode}), flush=True)
    if result.returncode and not code: code = result.returncode
    if not diagnostic and index in (0, 1, 2) and result.returncode:
        reason = ['native-acp-owner-probe-failed', 'native-reaping-probe-failed', 'owned-root-smoke-failed'][index]
        print('T636_RUNTIME_SKIPPED reason=' + reason + ' remaining=' + str(len(commands) - index - 1), flush=True)
        break
sys.exit(code)
'''
command = ["docker", "run", "--rm", "--init", "--interactive", "--network", "none", "--ipc", "private",
    "--memory", "8g", "--cpus", "6", "--cpu-shares", "128", "--blkio-weight", "100",
    "--pids-limit", "1024", "--read-only", "--tmpfs", "/tmp:rw,exec,size=1g",
    "--mount", "type=bind,source=" + str(args.source.resolve()) + ",target=/work/source,readonly",
    "--mount", "type=bind,source=" + str((args.artifacts / "target").resolve()) + ",target=" + target + ",readonly",
    "--env", "HOME=/tmp/t636-home", "--env", "NEXUS_HOME=/tmp/t636-nexus",
    "--env", "CODEX_HOME=/tmp/t636-home/.codex", "--env", "NEXUS_NO_SYSTEMD_SCOPE=1",
    "--env", "NEXUS_NO_AUTOSTART=1", "--env", "NEXUS_NO_SETUP=1",
    "--env", "NEXUS_EDGE_BIND=127.0.0.1:44163", "--env", "NEXUS_GATEWAY_PORT=44164",
    "--env", "T636_ARTIFACT_RECEIPT=" + json.dumps(receipt),
    "--env", "T636_DIAGNOSTIC_NATIVE_ONLY=" + ("1" if args.diagnostic_native_only else "0"),
    "--workdir", "/work/source", args.image, "/usr/bin/python3", "-"]
with args.lock.open("a") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    sys.exit(subprocess.run(command, input=program, text=True).returncode)
