"""Focused remote compile/export only; this script never runs a Nexus binary.

The artifact receipt records exact source/binary hashes and embedded build paths.
Mount the extracted target directory at receipt.targetDir in the disposable runtime
container so Cargo's CARGO_BIN_EXE paths resolve without touching operator paths.
"""
import argparse
import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tarfile

def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()

parser = argparse.ArgumentParser()
parser.add_argument("--source-sha", required=True)
parser.add_argument("--source-tree", required=True)
args = parser.parse_args()
for value in [args.source_sha, args.source_tree]:
    if len(value) != 40 or any(c not in "0123456789abcdef" for c in value):
        parser.error("source SHA/tree must be exact 40-character hashes from the bq source receipt")
root = pathlib.Path(__file__).resolve().parents[6]
target = pathlib.Path(os.environ["CARGO_TARGET_DIR"]).resolve()
output = root / "t636-native-artifacts"
output.mkdir()
source = {"commit": args.source_sha, "tree": args.source_tree,
          "authority": "external exact bq/buildbox archive receipt; archive has no Git metadata"}
commands = [
    ["cargo", "test", "--manifest-path", str(root / "core/Cargo.toml"),
     "-p", "egregore-nexus", "--test", "t636_native_recovery",
     "--test", "startup_revive_reboot_e2e", "--no-run", "--message-format=json"],
    ["cargo", "test", "--manifest-path", str(root / "core/Cargo.toml"),
     "-p", "nexus-harness-codex", "--test", "app_server_supervisor",
     "--no-run", "--message-format=json"],
    ["cargo", "test", "--manifest-path", str(root / "core/Cargo.toml"),
     "-p", "nexus-agent", "--test", "acp_engine",
     "--no-run", "--message-format=json"],
]
artifacts = {}
for command in commands:
    proc = subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, text=True)
    for line in proc.stdout:
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            print(line, end="", flush=True)
            continue
        if event.get("reason") == "compiler-message":
            print(event["message"].get("rendered", ""), end="", flush=True)
        if event.get("reason") == "compiler-artifact" and event.get("executable"):
            path = pathlib.Path(event["executable"])
            relative = path.relative_to(target)
            destination = output / "target" / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, destination)
            artifacts[event["target"]["name"]] = {
                "path": str(relative), "embeddedPath": str(path),
                "sha256": sha256_file(destination),
                "ldd": subprocess.run(["ldd", str(path)], text=True, capture_output=True).stdout,
            }
    code = proc.wait()
    if code:
        print("T636_ARTIFACT_BUILD_FAILED exit=" + str(code), flush=True)
        sys.exit(code)
expected = {"nexus", "nexus_fake_codex_app_server", "t636_native_recovery",
            "startup_revive_reboot_e2e", "app_server_supervisor", "fake_codex_app_server",
            "acp_engine", "fake_acp_agent", "nexus_model_fixture_acp"}
if expected - artifacts.keys():
    raise RuntimeError("missing required binaries: " + str(expected - artifacts.keys()))
receipt = {"source": source, "targetDir": str(target), "command": commands[0], "additionalCommands": commands[1:], "artifacts": artifacts,
           "runtimeTestsRun": False, "osRelease": pathlib.Path("/etc/os-release").read_text()}
(output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
archive = root / "t636-native-artifacts.tar.gz"
with tarfile.open(archive, "w:gz") as tar:
    tar.add(output, arcname="t636-native-artifacts")
print("T636_ARTIFACT_RECEIPT " + json.dumps({"source": source, "archive": str(archive),
    "sha256": sha256_file(archive), "runtimeTestsRun": False}), flush=True)
