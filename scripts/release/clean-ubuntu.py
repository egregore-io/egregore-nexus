#!/usr/bin/env python3
"""Run on a disposable Linux validator with LXD, Ubuntu remotes and Node 22.
Each guest has only loopback. Install the unpacked stage as a local distribution.
"""
import argparse
import hashlib
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import uuid


def run(*args, **kw):
    return subprocess.run(args, check=True, timeout=kw.pop("timeout", 300), **kw)


def trial(mode):
    # Never execute lifecycle commands outside the throwaway guest.
    if Path("/run/clean-guest").read_text() != mode or os.getuid() == 0:
        raise RuntimeError("expected the unprivileged guest account")
    init = Path("/proc/1/comm").read_text().strip()
    if init != ("systemd" if mode == "systemd" else "sleep"):
        raise RuntimeError(f"unexpected PID 1: {init}")
    if mode == "systemd":
        # Publish this guest bus to units started by its login manager.
        manager = Path(f"/run/user/{os.getuid()}/systemd")
        (Path(os.environ["XDG_RUNTIME_DIR"]) / "systemd").symlink_to(manager)
        run("systemctl", "--user", "import-environment", "HOME", "DBUS_SESSION_BUS_ADDRESS")
    failed = []

    def step(label, action):
        start = time.monotonic()
        try:
            result = action()
        except Exception as exc:
            failed.append(label)
            detail = getattr(exc, "stderr", None) or getattr(exc, "stdout", None)
            if isinstance(detail, bytes):
                detail = detail.decode(errors="replace")
            print("FAIL", label, (detail or str(exc)).strip(), flush=True)
        else:
            print("PASS", label, round(time.monotonic() - start, 2), "s", flush=True)
            return result

    def terminal(*args):
        # Run the public commands in the foreground of a real guest login shell.
        command = shlex.join(args) + "; exit $?\n"
        return run("script", "-qec", "bash --norc -i", "/dev/null", input=command,
                   capture_output=True, text=True, timeout=65).stdout

    def cli(*args):
        return terminal("/opt/nexus/bin/nexus" if mode == "direct" else "nexus", *args)

    def signed_in_fixture():
        # The accounts CLI uses daemon IPC. Prepare the fixture on its own
        # boot, then stop before measuring the cold start and first launch.
        cli("daemon", "start")
        try:
            accounts = ("/opt/nexus/plugins/accounts/bin/nexus-accounts",
                        "--nexus-home", str(Path.home() / ".nexus"))
            terminal(*accounts, "add", "--harness", "antigravity", "--label", "sample", "--isolated")
            result = terminal(*accounts, "resume", "sample")
            if "status=active" not in result.lower():
                raise RuntimeError("stand-in account did not become active")
        finally:
            cli("daemon", "stop")
        status = run("agy", "login", "--status", capture_output=True, text=True)
        if "Signed in as operator@example.com" not in status.stdout:
            raise RuntimeError("stand-in is not signed in")

    def daemon(action):
        step("daemon " + action, lambda: cli("daemon", action))

    def processes():
        for link in Path("/proc").glob("[0-9]*/exe"):
            try:
                name = link.readlink().name
                if name == "nexus-pact-recorder":
                    args = link.with_name("cmdline").read_bytes().split(b"\0")
                    if b"hook-runner" not in args:
                        continue
                yield name
            except OSError:
                continue

    services = ("nexus-pact-recorder", "nexus-proxy")

    def services_ready(wait=15):
        # A one-shot hub status command must not count as a running hub.
        deadline = time.monotonic() + wait
        previous = set(processes())
        while True:
            time.sleep(1)
            current = set(processes())
            live = current & previous
            if set(services) <= live or time.monotonic() >= deadline:
                break
            previous = current
        for name in services:
            def check():
                if name not in live:
                    raise RuntimeError(f"{name} absent. Running: {sorted(live)}")
            step(name, check)
        step("tools hub health", lambda: exchange("health"))

    pidfile = Path.home() / ".nexus/daemon.pid"

    def running_pid():
        pid = int(pidfile.read_text().split()[0])
        if Path(f"/proc/{pid}/exe").readlink().name != "nexus":
            raise RuntimeError("daemon PID does not belong to Nexus")
        return pid

    def restarted():
        if running_pid() == before:
            raise RuntimeError("daemon PID unchanged after restart")

    def stopped():
        live = set(processes()).intersection((*services, "nexus", "nexus-mcp-hub"))
        if live:
            raise RuntimeError(f"still running after uninstall: {sorted(live)}")

    def exchange(phase):
        output = terminal("node", "--no-warnings", "/opt/release/first-answer.mjs", phase)
        if phase in ("first", "again"):
            for line in output.splitlines():
                if line.startswith(("TARGET ", "SEND ", "REPLY ")):
                    print(line, flush=True)
            if not any(line.startswith("REPLY ") for line in output.splitlines()):
                raise RuntimeError("missing reply receipt")

    if mode == "systemd":
        daemon("install")
    if mode == "direct":
        step("signed-in fixture", signed_in_fixture)
    daemon("start")
    hub = None
    if mode == "supervised":
        home = Path.home() / ".nexus"
        hub = subprocess.Popen(["/opt/nexus/bin/nexus-mcp-hub", "--nexus-home", home,
                                "--state-dir", home / "mcp-hub", "run"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    started = time.monotonic()

    def launch():
        if mode == "direct" and time.monotonic() - started >= 1:
            raise RuntimeError("first launch missed the one-second window")
        cli("launch", "--headless", "--detach", "--name", "sample", "agy")

    if mode == "direct":
        step("immediate first agent", launch)
    before = step("daemon running", running_pid)
    step("daemon IPC after start", lambda: exchange("ping"))
    services_ready()
    if mode != "direct":
        step("first agent", launch)
    step("message and answer", lambda: exchange("first"))
    print("RESTART begin", int(time.time()*1000), flush=True)
    daemon("restart")
    print("RESTART done", int(time.time()*1000), flush=True)
    step("new daemon", restarted)
    step("daemon IPC after restart", lambda: exchange("ping"))
    # Keep the post-restart send time independent of missing services.
    services_ready(wait=1)
    try:
        status = cli("daemon", "status")
    except subprocess.CalledProcessError as exc:
        status = exc.stdout
    for line in status.splitlines():
        if "startup_revive:" in line or " agent=" in line and " state=" in line:
            print("RECOVERY", line.strip(), flush=True)
    print("Node processes", sum(n == "node" for n in processes()), flush=True)
    step("answer after restart", lambda: exchange("again"))
    if "answer after restart" in failed:
        def inspect():
            listing = cli("admin", "dlq", "list")
            print("SENDER", listing, flush=True)
            ids = re.findall(r"dlq_cmd_[0-9a-f-]+", listing)
            if len(ids) == 1:
                print("REQUEUE", cli("admin", "dlq", "requeue", ids[0]), flush=True)
                marker = ids[0].removeprefix("dlq_cmd_")
                journal = Path.home().parent / "observations"
                for _ in range(20):
                    if journal.exists() and marker in journal.read_text():
                        break
                    time.sleep(.5)
                reached = journal.exists() and marker in journal.read_text()
                print("RETRY reached stand-in", reached)
                if not reached:
                    raise RuntimeError("requeue acknowledged without delivery within ten seconds")
                print("AFTER REQUEUE", cli("admin", "dlq", "list"), flush=True)
        step("inspect undelivered prompt", inspect)
    if hub is not None:
        hub.terminate()
        hub.wait(timeout=10)
    daemon("stop")
    if mode == "systemd":
        daemon("uninstall")
    step("services removed", stopped)
    if mode == "standalone":
        # Probe the documented installer separately so a half-written unit
        # cannot mask the direct-start path on machines without systemd.
        daemon("install")
        daemon("start")
        daemon("stop")
        daemon("uninstall")
    return bool(failed)


def install_keyring(name, release, cache):
    """Download signed Ubuntu dependencies outside the sealed guest, once per release."""
    root = cache / release
    archives = root / "archives"
    if not (root / "ready").exists():
        (archives / "partial").mkdir(parents=True, exist_ok=True)
        (root / "lists/partial").mkdir(parents=True, exist_ok=True)
        suite = {"22.04": "jammy", "24.04": "noble"}[release]
        (root / "sources.list").write_text(
            f"deb https://archive.ubuntu.com/ubuntu {suite} main\n"
            f"deb https://archive.ubuntu.com/ubuntu {suite}-updates main\n")
        with (root / "status").open("wb") as status:
            run("lxc", "exec", name, "--", "cat", "/var/lib/dpkg/status", stdout=status)
        apt = ["apt-get", "-qq", "-o", "Dir::Etc::sourceparts=-",
               "-o", f"Dir::Etc::sourcelist={root}/sources.list",
               "-o", f"Dir::State::status={root}/status",
               "-o", f"Dir::State::lists={root}/lists", "-o", f"Dir::Cache={root}",
               "-o", "Acquire::Languages=none", "-o", "Acquire::Retries=2"]
        run(*apt, "update")
        run(*apt, "install", "-y", "--download-only", "--no-install-recommends",
            "gnome-keyring", "dbus", "openssl")
        (root / "ready").touch()
    run("lxc", "file", "push", "--quiet", *archives.glob("*.deb"), name + "/tmp/")
    run("lxc", "exec", name, "--", "sh", "-ec",
        "DEBIAN_FRONTEND=noninteractive dpkg -i /tmp/*.deb",
        stdout=subprocess.DEVNULL)


def guest(stage, pool, release, mode, cache, keyring):
    name = "chat-" + uuid.uuid4().hex[:12]
    print(f"=== Ubuntu {release} {mode} ===", flush=True)
    options = [] if mode == "systemd" else ["-c", "raw.lxc=lxc.init.cmd = /bin/sleep infinity"]
    run("lxc", "init", "ubuntu:" + release, name, "--no-profiles", "-s", pool,
        "-c", "limits.memory=3GiB", "-c", "cloud-init.user-data=#cloud-config", *options)
    try:
        def execute(*cmd, **kw):
            run("lxc", "exec", name, "--", *cmd, **kw)

        run("lxc", "start", name)
        install_keyring(name, release, cache)
        run("lxc", "file", "push", keyring, name + "/opt/with-keyring.sh")
        execute("mkdir", "-p", "/opt/nexus", "/opt/release", "/opt/agent-matrix")
        scripts = Path(__file__).resolve().parents[1]
        for path in ("release/first-answer.mjs", "agent-matrix/standin-acp.mjs", "agent-matrix/rpc.mjs"):
            run("lxc", "file", "push", scripts / path, name + "/opt/" + path)
        with subprocess.Popen(["tar", "-C", stage, "-cf", "-", "."], stdout=subprocess.PIPE) as tar:
            execute("tar", "-C", "/opt/nexus", "-xf", "-", stdin=tar.stdout)
            if tar.wait():
                raise RuntimeError("stage transfer failed")
        run("lxc", "file", "push", str(Path(shutil.which("node")).resolve()), name + "/usr/local/bin/node")
        run("lxc", "file", "push", __file__, name + "/opt/check.py")
        execute("sh", "-ec", """
            cd /opt/nexus
            sha256sum --quiet -c SHA256SUMS
            if [ "$1" != direct ]; then ln -s /opt/nexus/bin/nexus /usr/local/bin/nexus; fi
            chmod +x /opt/agent-matrix/standin-acp.mjs
            cat >/usr/local/bin/agy <<'EOF'
#!/bin/sh
if [ "$*" = "login --status" ]; then
    echo 'Signed in as operator@example.com (Google OAuth).'
    exit 0
fi
export STANDIN_HARNESS=agy STANDIN_JOURNAL="$(getent passwd visitor | cut -d: -f6)/observations"
exec node /opt/agent-matrix/standin-acp.mjs "$@"
EOF
            chmod +x /usr/local/bin/agy
            useradd -m -s /bin/bash visitor
            guest_home=$(getent passwd visitor | cut -d: -f6)
            install -d -m700 -o visitor -g visitor "$guest_home"/trial
            chmod 755 /opt/with-keyring.sh
            echo -n "$1" >/run/clean-guest
            if [ "$1" = systemd ]; then
                # Guest login manager and the trial shell share one disposable home.
                install -d -o visitor -g visitor "$guest_home"/trial/.config
                ln -s trial/.config "$guest_home"/.config
                timeout 45 sh -c 'until loginctl enable-linger visitor; do sleep 1; done'
                timeout 30 sh -c 'until test -S /run/user/$(id -u visitor)/bus; do sleep 1; done'
            fi
        """, "prepare", mode)
        print("PASS verify stage" if mode == "direct" else "PASS install staged files", flush=True)
        try:
            execute("runuser", "-l", "visitor", "-c",
                    'TRIAL_HOME="$HOME/trial" /opt/with-keyring.sh '
                    f'/usr/bin/python3 -u /opt/check.py {mode}',
                    timeout=720)
        finally:
            if mode != "direct":
                execute("sh", "-ec", "unlink /usr/local/bin/nexus && rm -r /opt/nexus && ! command -v nexus")
                print("PASS remove staged files", flush=True)
    finally:
        run("lxc", "delete", "--force", name)


def check_imports(stage):
    failed = False
    for path in sorted(stage.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        with path.open("rb") as file:
            if file.read(4) != b"\x7fELF":
                continue
        result = subprocess.run(["objdump", "-T", path], capture_output=True, text=True)
        versions = re.findall(r"GLIBC_([0-9.]+)", result.stdout)
        highest = max((tuple(map(int, v.split("."))) for v in versions), default=())
        verifier = Path(__file__).resolve().parents[1] / "nexus-linux-abi.mjs"
        abi = subprocess.run(["node", verifier, path], capture_output=True, text=True)
        bad = bool(abi.returncode or result.returncode)
        if highest > (2, 34):
            print("WARN", path.relative_to(stage), "above launch target GLIBC_2.34")
        if abi.returncode:
            print(abi.stderr.strip())
        print("FAIL" if bad else "PASS", path.relative_to(stage),
              result.stderr.strip() or "GLIBC_" + ".".join(map(str, highest)), flush=True)
        failed |= bad
    return failed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path)
    parser.add_argument("--keyring", type=Path, required=True, help="disposable with-keyring.sh launcher")
    parser.add_argument("--manifest", help="expected SHA256 of SHA256SUMS")
    parser.add_argument("--mode", action="append", choices=["direct", "standalone", "systemd", "supervised"])
    parser.add_argument("--ubuntu", choices=["22.04", "24.04"])
    args = parser.parse_args()
    stage = args.stage.resolve()
    if not (stage / "bin/nexus").is_file():
        parser.error("expected a Linux stage containing bin/nexus")
    print((stage / "SOURCE-COMMIT").read_text(), flush=True)
    digest = hashlib.sha256((stage / "SHA256SUMS").read_bytes()).hexdigest()
    print("Manifest", digest, flush=True)
    if args.manifest and args.manifest != digest:
        parser.error("stage manifest mismatch")
    failed = check_imports(stage)
    proxy = stage / "nexus-proxy/bin/nexus-proxy"
    if not os.access(proxy, os.X_OK):
        print("FAIL missing executable", proxy, "available:", sorted(stage.glob("*proxy*/bin/*")))
        failed = True
    pool = "chat-" + uuid.uuid4().hex[:12]
    temp = tempfile.TemporaryDirectory(prefix="ubuntu-deps-")
    run("lxc", "storage", "create", pool, "dir")
    try:
        for mode in args.mode or ("direct", "standalone", "systemd"):
            for release in ([args.ubuntu] if args.ubuntu else ["24.04", "22.04"]):
                try:
                    guest(stage, pool, release, mode, Path(temp.name), args.keyring)
                except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
                    print("FAIL", release, mode, exc, flush=True)
                    failed = True
    finally:
        temp.cleanup()
        run("lxc", "storage", "delete", pool)
    return failed


if __name__ == "__main__":
    sys.exit(trial(sys.argv[1]) if __file__ == "/opt/check.py" else main())
