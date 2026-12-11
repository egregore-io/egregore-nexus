"""Explicit real-daemon/Gateway/SDK policy qualification inside a disposable container.

Run only with remote-built artifacts, a private PID/network namespace and no host credentials.
This standalone file is deliberately excluded from normal unittest discovery.
"""
import argparse
import asyncio
import contextlib
import hashlib
import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
import uuid


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def records(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def alive(pid):
    try:
        os.kill(pid, 0)
        status = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()[0]
        return status != 'Z'
    except (ProcessLookupError, FileNotFoundError):
        return False


def await_line(process, expected, timeout=10):
    if not select.select([process.stdout], [], [], timeout)[0]:
        raise AssertionError('private process readiness timed out')
    line = process.stdout.readline().decode().strip()
    assert line.startswith(expected), 'private process did not publish readiness'
    return line


class Scratch:
    """Same private setup and native assets as shared_t636_native_fixture.rs."""
    def __init__(self, args):
        self.args = args
        self.temporary = tempfile.TemporaryDirectory(prefix='nxe-', dir='/tmp')
        self.root = Path(self.temporary.name)
        self.home, self.nexus, self.bin, self.sysbin, self.work, self.tmp = [
            self.root / name for name in ('h', 'n', 'b', 's', 'w', 't')]
        for directory in (self.home, self.nexus, self.bin, self.sysbin, self.work, self.tmp):
            directory.mkdir(mode=0o700)
        self.children = []
        self.logs = []
        self.pids = self.root / 'native-pids.log'
        self.env = {
            'PATH': f'{self.bin}:{self.sysbin}', 'HOME': str(self.home),
            'NEXUS_HOME': str(self.nexus), 'CODEX_HOME': str(self.home / '.codex'),
            'XDG_CONFIG_HOME': str(self.root / 'xdg'), 'TMPDIR': str(self.tmp),
            'NEXUS_NO_SYSTEMD_SCOPE': '1', 'NEXUS_NO_AUTOSTART': '1', 'NEXUS_NO_SETUP': '1',
            'NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL': '1', 'NEXUS_SKIP_AGENT_HOOK_INSTALL': '1',
            'NEXUS_E2E_BIN': str(args.nexus_bin), 'NEXUS_NATIVE_PID_LOG': str(self.pids),
            'NEXUS_EDGE_BIND': '127.0.0.1:44163', 'NEXUS_GATEWAY_PORT': '44164',
            'NEXUS_GATEWAY_BIND': '127.0.0.1', 'NEXUS_WEB_AUTH_MODE': 'local-operator',
        }
        for tool in ('sh', 'bash', 'env', 'python3', 'sleep', 'cat', 'echo', 'mkdir', 'rm',
                     'touch', 'date', 'tr', 'head', 'tail', 'grep', 'kill'):
            source = Path('/usr/bin') / tool
            if not source.exists():
                source = Path('/bin') / tool
            if source.exists():
                (self.sysbin / tool).symlink_to(source)
        assets = args.native_source / 'core/crates/nexus/tests/support/t636_native'
        shutil.copy2(assets / 'controls.py', self.bin / 'controls.py')
        shutil.copy2(assets / 'claude.py', self.bin / 'claude')
        (self.bin / 'claude').chmod(0o755)
        (self.nexus / 'operator.json').write_text('{"name":"operator"}')
        (self.nexus / 'nexus.toml').write_text(
            'revive_on_startup = true\nheartbeat_ttl_ms = 2000\n'
            'revive_crash_loop_window_ms = 1000\nrevive_base_backoff_ms = 200\nrevive_max_backoff_ms = 500\n')

    def spawn(self, command, *, label=None, stdin=None, stdout=None):
        if label:
            log = (self.root / (label + '.log')).open('wb')
            self.logs.append(log)
            stdout = log
        child = subprocess.Popen(command, cwd=self.work, env=self.env, stdin=stdin or subprocess.DEVNULL,
                                 stdout=stdout, stderr=stdout, start_new_session=True)
        self.children.append(child)
        return child

    def setup_keyring(self):
        # Execute the existing shared Rust fixture's exact responder, rather than inventing
        # another secret-service fake or weakening the daemon's locked-keyring startup gate.
        fixture = self.args.native_source / 'core/crates/nexus/tests/support/shared_t636_native_fixture.rs'
        responder = fixture.read_text().split('const RESPONDER: &str = r#"', 1)[1].split('"#;', 1)[0]
        dbus = self.root / 'dbus'
        dbus.mkdir()
        config = dbus / 'bus.conf'
        config.write_text(f'<busconfig><type>session</type><listen>unix:tmpdir={dbus}</listen>'
                          '<policy context="default"><allow send_destination="*"/><allow own="*"/>'
                          '<allow receive_sender="*"/></policy></busconfig>')
        daemon = self.spawn(['/usr/bin/dbus-daemon', '--nofork', f'--config-file={config}', '--print-address=1'],
                            stdout=subprocess.PIPE)
        self.env['DBUS_SESSION_BUS_ADDRESS'] = await_line(daemon, 'unix:')
        service = self.spawn(['/usr/bin/python3', '-'], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        service.stdin.write(responder.encode())
        service.stdin.close()
        await_line(service, 'READY')

    def cli(self, *arguments):
        result = subprocess.run([str(self.args.nexus_bin), *arguments], cwd=self.work, env=self.env,
                                capture_output=True, timeout=35)
        assert result.returncode == 0, f'private Nexus CLI failed with exit {result.returncode}'
        return result.stdout.decode()

    def ipc_query(self, method, params):
        # Only this fresh fixture's manifest is read. The daemon checks OS peer operator
        # provenance; this canonical envelope is not a registered agent privilege grant.
        endpoint = json.loads((self.nexus / 'daemon-ipc-endpoint.json').read_text())
        request_id = 'e2e-' + uuid.uuid4().hex
        request = {'version': 1, 'token': endpoint['token'], 'requestId': request_id,
                   'caller': {'name': 'operator', 'project': 'default', 'sessionId': 'local-operator',
                              'runtimeId': 'local-operator', 'kind': 'human', 'tier': 'admin', 'locality': 'local'},
                   'call': {'mode': 'query', 'method': method, 'params': params}}
        with socket.socket(socket.AF_UNIX) as peer:
            peer.settimeout(10)
            peer.connect(endpoint['path'])
            data = json.dumps(request).encode()
            peer.sendall(struct.pack('>I', len(data)) + data)

            def read_exact(size):
                result = b''
                while len(result) < size:
                    chunk = peer.recv(size - len(result))
                    assert chunk, 'private daemon IPC closed before complete frame'
                    result += chunk
                return result

            size = struct.unpack('>I', read_exact(4))[0]
            assert size <= 8 * 1024 * 1024, 'private daemon IPC response exceeded bound'
            result = json.loads(read_exact(size))
        assert result['requestId'] == request_id and not result.get('error'), 'private operator IPC refused'
        return result['result']

    def launches(self):
        return records(self.nexus / 'native-launches.jsonl')

    def owners(self):
        return [row for row in self.launches() if alive(row['pid'])]

    def native_key(self, session):
        # Read-only assertion on this scratch durable artifact, matching the shared native
        # Rust qualification. Only the daemon writes runtime identity.
        with contextlib.closing(sqlite3.connect(f'file:{self.nexus / "nexus.db"}?mode=ro', uri=True)) as database:
            row = database.execute('SELECT native_resume_key FROM identity_sessions WHERE runtime_id=?',
                                   (session,)).fetchone()
        return row[0] if row else None

    def silent(self):
        assert not records(self.nexus / 'native-inputs.jsonl'), 'recovery injected native input or a model turn'
        assert not self.ipc_query('local.store.export', {'kind': 'delivery_outcomes', 'limit': 100})['rows'], \
            'recovery manufactured delivery outcomes'

    def close(self):
        for row in self.launches():
            if alive(row['pid']):
                with contextlib.suppress(ProcessLookupError):
                    os.kill(row['pid'], signal.SIGKILL)
        for child in reversed(self.children):
            with contextlib.suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGTERM)
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=5)
        for log in self.logs:
            log.close()
        self.temporary.cleanup()


async def wait_until(description, predicate, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = await predicate()
        if result:
            return result
        await asyncio.sleep(.1)
    raise AssertionError(f'bounded E2E timeout: {description}')


async def qualify(args):
    source = Path(__file__).resolve().parents[3]
    sys.path[:0] = [str(args.python_deps), str(source / 'sdk/python/src'),
                   str(source / 'integrations/harness-readiness/src')]
    import httpx
    from egregore.nexus import Nexus
    from nexus_harness_readiness import Config, Controller, Ledger

    scratch = Scratch(args)
    ledger = None
    try:
        scratch.setup_keyring()
        print('T636_POLICY_E2E_CHECKPOINT private_keyring_ready', flush=True)
        scratch.spawn([str(args.nexus_bin), 'daemon', 'run'], label='daemon')

        async def daemon_ready():
            return (scratch.nexus / 'daemon-ipc-endpoint.json').exists()

        await wait_until('private daemon endpoint', daemon_ready)
        print('T636_POLICY_E2E_CHECKPOINT private_daemon_ready', flush=True)
        scratch.spawn([str(args.node_bin), str(args.gateway_root / 'scripts/nexus-gateway.mjs')], label='gateway')
        url = 'http://127.0.0.1:44164'
        async with httpx.AsyncClient(timeout=10, trust_env=False) as http:
            async def gateway_ready():
                try:
                    return (await http.get(url + '/api/v1/whoami')).status_code == 401
                except httpx.TransportError:
                    return False

            await wait_until('authenticated private Gateway', gateway_ready)
            print('T636_POLICY_E2E_CHECKPOINT private_gateway_ready', flush=True)
            operator = scratch.ipc_query('local.operator.token', {})['token']
            issued = await http.post(url + '/api/v1/auth/tokens', headers={'x-nexus-operator-token': operator},
                                     json={'name': 'operator', 'scopes': ['admin:*', 'agent:read', 'agent:lifecycle'],
                                           'ttlMs': 300000})
            assert issued.status_code == 201, 'canonical operator bearer issue failed'
            token = issued.json()['accessToken']
            del operator, issued
            print('T636_POLICY_E2E_CHECKPOINT canonical_bearer_ready', flush=True)

        launch = json.loads(scratch.cli('launch', '--tui', '--detach', '--json', '--name', 't636-policy-e2e',
                                        '--project', 'default', '--cwd', str(scratch.work), 'claude'))
        session = launch['sessionId']
        async with Nexus(url=url, token=token) as client:
            del token

            async def agent_row():
                rows = (await client.agents.runtimes(include_stopped=True))['runtimes']
                return next((row for row in rows if row.get('runtimeId') == session), None)

            row = await wait_until('public runtime row', agent_row)
            agent = row['agentId']

            async def ready_owner():
                snap = await client.agents.recovery_snapshot(agent, session)
                hooks = records(scratch.nexus / 'claude-sessions' / session / 'bridge/hooks.jsonl')
                return snap if (snap['status'] == 'running' and snap['desired'] == 'running'
                                and len(scratch.owners()) == 1 and scratch.native_key(session)
                                and any(item['event'] == 'SessionStart' for item in hooks)) else None

            await wait_until('initial native owner and durable resume', ready_owner)
            print('T636_POLICY_E2E_CHECKPOINT native_owner_ready', flush=True)
            first = scratch.launches()[0]
            scratch.silent()
            config = Config.parse({'poll_seconds': 1, 'agents': [{'agent_id': agent, 'action': 'recover',
                                   'restart_window_seconds': 60, 'attempt_cap': 3, 'backoff_seconds': 1}]})
            ledger = Ledger(scratch.root / 'policy.sqlite3')
            events = []
            controller = Controller(client.agents, config, ledger, notify=events.append)

            async def exited():
                snap = await client.agents.recovery_snapshot(agent, session)
                return snap if snap['status'] == 'exited' and snap['resumable'] and not scratch.owners() else None

            controls = scratch.nexus / 'fixture-controls/claude'
            (controls / 'self-exit').write_text('ordinary')
            await wait_until('authoritative native exit', exited)
            await controller.once()
            pending = ledger.pending(agent)
            assert pending and pending['command'], 'actual SDK controller did not obtain recovery receipt'

            async def resumed():
                status = await client.agents.lifecycle_status(agent, pending['command'], session)
                assert status['phase'] not in ('failed', 'cancelled', 'unknown'), 'real lifecycle recovery failed'
                return status if status['phase'] == 'resumed' else None

            await wait_until('real Gateway recovery receipt settlement', resumed)
            await wait_until('same-session resumed native owner', ready_owner)
            print('T636_POLICY_E2E_CHECKPOINT actual_sdk_recovery_ready', flush=True)
            launches = scratch.launches()
            assert len(launches) == 2 and len(scratch.owners()) == 1, 'recovery created duplicate native owners'
            assert all(item['sessionId'] == session and item['agentId'] == agent
                       and item['nativeId'] == first['nativeId'] for item in launches), 'native identity changed'
            assert '--resume' in launches[-1]['argv'] and first['nativeId'] in launches[-1]['argv'], \
                'native recovery did not resume exact original conversation'
            scratch.silent()
            await controller.once()  # Reconcile the accepted receipt before the next exit.

            (controls / 'self-exit').write_text('ordinary')
            await wait_until('second authoritative native exit', exited)

            class StopAfterSnapshot:
                def __init__(self):
                    self.did_stop = False

                def __getattr__(self, name):
                    return getattr(client.agents, name)

                async def recovery_snapshot(self, agent_id, session_id):
                    snapshot = await client.agents.recovery_snapshot(agent_id, session_id)
                    if not self.did_stop:
                        self.did_stop = True
                        receipt = await client.agents.stop(agent_id, session_id, idempotency_key='e2e-stop-after-read')

                        async def stopped():
                            status = await client.agents.lifecycle_status(agent_id, receipt['commandId'], session_id)
                            return status['phase'] == 'stopped'

                        await wait_until('real operator Stop after read', stopped)
                    return snapshot

            race = StopAfterSnapshot()
            await asyncio.sleep(1.1)  # Explicit configured backoff, not a readiness/model probe.
            await Controller(race, config, ledger, notify=events.append).once()
            assert race.did_stop
            raced = ledger.pending(agent)
            assert raced and raced['command'], 'Stop race did not reach real conditional recovery ingress'

            async def race_rejected():
                status = await client.agents.lifecycle_status(agent, raced['command'], session)
                assert status['action'] == 'recover' and status['phase'] != 'resumed', \
                    'conditional recovery overrode operator Stop'
                return status if status['phase'] in ('failed', 'cancelled') else None

            rejected = await wait_until('raced recovery terminal rejection', race_rejected)
            await asyncio.sleep(1.1)
            await controller.once()
            stopped = await client.agents.recovery_snapshot(agent, session)
            assert stopped['desired'] == 'operator_stopped' and stopped['status'] == 'exited'
            assert len(scratch.launches()) == 2 and not scratch.owners(), 'operator Stop was revived'
            scratch.silent()
            print('T636_POLICY_E2E_RECEIPT ' + json.dumps({'result': 'passed', 'agentId': agent,
                  'sessionId': session, 'nativeIdentityPreserved': True, 'nativeLaunches': 2,
                  'recoverLifecyclePhase': 'resumed', 'stopAfterSnapshot': 'stays_down',
                  'racedRecoveryPhase': rejected['phase'],
                  'syntheticInputs': 0, 'modelTurns': 0, 'bearer': 'canonical_private_operator',
                  'nexusSha256': digest(args.nexus_bin), 'nodeSha256': digest(args.node_bin),
                  'gatewaySha256': digest(args.gateway_root / 'dist-gateway/headless.mjs')}), flush=True)
    finally:
        if ledger is not None:
            ledger.close()
        scratch.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ('nexus-bin', 'node-bin', 'gateway-root', 'native-source', 'python-deps'):
        parser.add_argument('--' + argument, required=True, type=Path)
    args = parser.parse_args()
    if not Path('/.dockerenv').exists():
        parser.error('this qualification requires the approved disposable runtime container')
    asyncio.run(qualify(args))


if __name__ == '__main__':
    main()
