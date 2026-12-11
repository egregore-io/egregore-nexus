"""Focused remote compile/export only; this script never runs a Nexus binary.

The artifact receipt records exact source/binary hashes and embedded build paths.
Mount the extracted target directory at receipt.targetDir in the disposable runtime
container so Cargo's CARGO_BIN_EXE paths resolve without touching operator paths.
"""
import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tarfile

root = pathlib.Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip())
target = pathlib.Path(os.environ["CARGO_TARGET_DIR"]).resolve()
output = root / "t636-native-artifacts"
output.mkdir()
source = {key: subprocess.check_output(["git", "rev-parse", ref], text=True).strip()
          for key, ref in [("commit", "HEAD"), ("tree", "HEAD^{tree}")]}
command = ["cargo", "test", "--manifest-path", str(root / "core/Cargo.toml"),
           "-p", "egregore-nexus", "--test", "t636_native_recovery",
           "--test", "startup_revive_reboot_e2e", "--no-run", "--message-format=json"]
proc = subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, text=True)
artifacts = {}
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
            "sha256": hashlib.file_digest(destination.open("rb"), "sha256").hexdigest(),
            "ldd": subprocess.run(["ldd", str(path)], text=True, capture_output=True).stdout,
        }
code = proc.wait()
if code:
    print("T636_ARTIFACT_BUILD_FAILED exit=" + str(code), flush=True)
    sys.exit(code)
expected = {"nexus", "nexus_fake_codex_app_server", "t636_native_recovery", "startup_revive_reboot_e2e"}
if expected - artifacts.keys():
    raise RuntimeError("missing required binaries: " + str(expected - artifacts.keys()))
receipt = {"source": source, "targetDir": str(target), "command": command, "artifacts": artifacts,
           "runtimeTestsRun": False, "osRelease": pathlib.Path("/etc/os-release").read_text()}
(output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
archive = root / "t636-native-artifacts.tar.gz"
with tarfile.open(archive, "w:gz") as tar:
    tar.add(output, arcname="t636-native-artifacts")
print("T636_ARTIFACT_RECEIPT " + json.dumps({"source": source, "archive": str(archive),
    "sha256": hashlib.file_digest(archive.open("rb"), "sha256").hexdigest(), "runtimeTestsRun": False}), flush=True)
