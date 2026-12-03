"""Opt-in installed-wheel process acceptance; only disposable files/HTTP fixtures."""
import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import threading
import time
import unittest
from urllib.parse import parse_qs, urlsplit

PYTHON = os.environ.get('NEXUS_RECORDER_TEST_PYTHON')
PACKET = Path(__file__).resolve().parents[3] / 'sdk/fixtures/session-events.v1.json'


class Child:
    def __init__(self, root, read_only=False):
        command = [PYTHON, '-I', '-u', '-m', 'nexus_pact_recorder.service', '--root', str(root)]
        if read_only:
            command.append('--read-only')
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, bufsize=0)
        self.counter = 0
        self.buffer = b''

    def request(self, op, **extra):
        self.counter += 1
        rid = 'q' + str(self.counter)
        request = {'version': 1, 'request_id': rid, 'op': op, **extra}
        self.process.stdin.write(json.dumps(request).encode() + b'\n')
        self.process.stdin.flush()
        deadline = time.monotonic() + 8
        while b'\n' not in self.buffer:
            left = deadline - time.monotonic()
            if left <= 0 or not select.select([self.process.stdout], [], [], left)[0]:
                raise AssertionError('worker response deadline')
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise AssertionError('worker exited before response: ' + self.process.stderr.read().decode(errors='replace'))
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b'\n', 1)
        value = json.loads(line)
        assert value['request_id'] == rid and value['ok'], value
        return value['result']

    def close(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
                raise AssertionError('worker failed to close after EOF')
        self.process.stdout.close()
        self.process.stderr.close()
        if not self.process.stdin.closed:
            self.process.stdin.close()


@unittest.skipUnless(PYTHON, 'set NEXUS_RECORDER_TEST_PYTHON to a qualified installed-wheel interpreter')
class InstalledRoundTrip(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / 'recordings'
        self.packet = json.loads(PACKET.read_text())
        self.requests = []
        self.mode = 'events'
        self.stop = threading.Event()
        case = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass
            def do_GET(self):
                case.requests.append((self.command, self.path, self.headers.get('Authorization')))
                query = parse_qs(urlsplit(self.path).query)
                assert query['agentId'] == ['a_fixture'] and query['expectedSessionId'] == ['s_fixture']
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream')
                for name, value in case.packet['headers'].items(): self.send_header(name, value)
                self.end_headers()
                if case.mode == 'gap':
                    frames = [case.packet['gap']]
                else:
                    after = query.get('after', [None])[0]
                    frames = [case.packet['source']]
                    events = case.packet['events']
                    if after is not None:
                        index = next(i for i, row in enumerate(events) if row['cursor'] == after)
                        events = events[index + 1:]
                    frames += events
                try:
                    for frame in frames:
                        self.wfile.write(b'data: ' + json.dumps(frame).encode() + b'\n\n')
                        self.wfile.flush()
                    case.stop.wait(10)
                except (BrokenPipeError, ConnectionResetError): pass

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.binding = {'gateway': 'http://127.0.0.1:' + str(self.server.server_port), **self.packet['binding']}

    def stop_server(self):
        self.stop.set()
        self.server.shutdown()
        self.server.server_close()

    def child(self, read_only=False):
        child = Child(self.root, read_only)
        self.addCleanup(child.close)
        return child

    def wait(self, child, predicate):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            status = child.request('status')
            if predicate(status): return status
            self.assertNotEqual(status['state'], 'error', status)
            time.sleep(.02)
        self.fail('recording did not reach expected state')

    def test_real_http_sdk_native_commit_restart_and_complete_index_pagination(self):
        child = self.child()
        child.request('start', binding=self.binding, token='disposable-fixture-token')
        state = self.wait(child, lambda s: s['receipt'] is not None and s['receipt']['version']['revision'] == 7)
        receipt = state['receipt']
        self.assertEqual(receipt['checkpoint'], self.packet['events'][-1]['cursor'])
        self.assertEqual(set(receipt), {'version', 'transaction_id', 'source', 'batch_id', 'request_digest', 'checkpoint', 'row_ids'})
        child.close()
        self.assertEqual(child.process.returncode, 0)
        # A separate read-only process enumerates all rows, without an append owner.
        records, cursor = [], None
        while True:
            reader = self.child(True)
            page = reader.request('history', binding=self.binding,
                                  query={'cursor': cursor, 'direction': 'before', 'limit': 2})
            reader.close()
            records = page['records'] + records
            if not page['has_before']: break
            cursor = page['before']
        self.assertEqual([row['record']['payload']['envelope'] for row in records], self.packet['events'])
        self.assertEqual([row['revision'] for row in records], list(range(1, 8)))
        self.assertEqual(len({row['record']['record_id'] for row in records}), 7)
        self.assertEqual(records[2]['record']['payload']['envelope']['event']['data']['output'], '')
        resumed = self.child()
        resumed.request('start', binding=self.binding, token='disposable-fixture-token')
        deadline = time.monotonic() + 4
        while len(self.requests) < 2 and time.monotonic() < deadline: time.sleep(.02)
        self.assertEqual(resumed.request('status')['receipt'], receipt)
        self.assertEqual(parse_qs(urlsplit(self.requests[-1][1]).query)['after'], [receipt['checkpoint']])
        self.assertTrue(all(row[0] == 'GET' and row[2] == 'Bearer disposable-fixture-token' for row in self.requests))
        resumed.close()
        for file in self.root.rglob('*'):
            self.assertEqual(file.stat().st_mode & 0o777, 0o700 if file.is_dir() else 0o600)

    def test_gap_commits_null_checkpoint_and_does_not_silently_resume_after_restart(self):
        self.mode = 'gap'
        child = self.child()
        child.request('start', binding=self.binding, token='disposable-fixture-token')
        gap = self.wait(child, lambda s: s['state'] == 'gap')
        self.assertIsNone(gap['receipt']['checkpoint'])
        self.assertEqual(gap['receipt']['version']['revision'], 1)
        child.close()
        before = len(self.requests)
        reopened = self.child()
        status = reopened.request('start', binding=self.binding, token='disposable-fixture-token')
        self.assertEqual(status['state'], 'gap')
        self.assertEqual(status['receipt'], gap['receipt'])
        page = reopened.request('history', query={'cursor': None, 'direction': 'before', 'limit': 80})
        self.assertEqual(page['records'][0]['record']['payload']['envelope'], self.packet['gap'])
        self.assertEqual(len(self.requests), before)


if __name__ == '__main__': unittest.main()
