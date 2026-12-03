# SPDX-License-Identifier: Apache-2.0
"""Gateway-supervised SDK recorder. Private stdin control, protocol-only stdout."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
import sys

from egregore_nexus import Client

from .consumer import consume
from .evidence import recording_identity, source_identity, validate_binding
from .history import read_history
from .native import EvidenceRecorder
from .protocol import MAX_FRAME_BYTES, RecorderError, decode_json, encode_response, fields, identifier, require, response


class Service:
    def __init__(self, root: Path, *, read_only: bool = False):
        self.root, self.read_only = root, read_only
        self.binding = None
        self.recorder = None
        self.client = None
        self.intake = None
        self.state = {"state": "starting", "error": None, "receipt": None}
        self.closed = False

    async def request(self, request: dict) -> dict:
        require(not self.closed and type(request) is dict)
        require(type(request.get('version')) is int and request['version'] == 1)
        identifier(request.get('request_id'))
        op = request.get('op')
        common = {'version', 'request_id', 'op'}
        if op == 'history' and self.read_only:
            fields(request, common | {'binding', 'query'})
            return read_history(self.root, request['binding'], request['query'])
        require(not self.read_only, 'read_only')
        if op == 'start':
            fields(request, common | {'binding', 'token'})
            require(self.binding is None, 'already_started')
            validate_binding(request['binding'])
            token = request['token']
            require(type(token) is str and 0 < len(token) <= 16384 and '\n' not in token and '\r' not in token)
            self.binding = decode_json(encode_response(request['binding']))
            try:
                recording_id = recording_identity(self.binding)
                target = self.root / recording_id
                create = not target.exists() and not target.is_symlink()
                self.recorder = EvidenceRecorder.open(self.root, recording_id, source_identity(self.binding), create=create)
                durable = self.recorder.status()
                self.state['receipt'] = durable['latest_receipt']
                latest = read_history(self.root, self.binding, {'cursor': None, 'direction': 'before', 'limit': 1})
                if latest['records'] and latest['records'][-1]['record']['payload']['type'] == 'gap':
                    self.state.update(state='gap', error='source_gap')
                else:
                    self.client = Client(self.binding['gateway'], token)
                    self.intake = asyncio.create_task(consume(self.client, self.binding, self.recorder, self.state))
            except Exception as error:
                self.state.update(state='error', error=error.code if isinstance(error, RecorderError) else 'recorder_unavailable')
            return self.status()
        require(self.binding is not None, 'not_started')
        if op == 'status':
            fields(request, common)
            return self.status()
        if op == 'history':
            fields(request, common | {'query'})
            return read_history(self.root, self.binding, request['query'])
        if op == 'close':
            fields(request, common)
            await self.close()
            return {'closed': True}
        raise RecorderError('invalid_request')

    def status(self) -> dict:
        return {'version': 1, 'binding': self.binding,
                'recordingId': recording_identity(self.binding), **self.state}

    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            if self.intake is not None:
                self.intake.cancel()
                # A task cancelled before its first poll cannot run consume's
                # cancellation handler. Still join it and close the HTTP client.
                await asyncio.gather(self.intake, return_exceptions=True)
            if self.client is not None:
                await self.client.close()
        finally:
            if self.recorder is not None:
                self.recorder.close()


async def serve(root: Path, read_only: bool) -> int:
    service = Service(root, read_only=read_only)
    reader = asyncio.StreamReader(limit=MAX_FRAME_BYTES)
    pipe, _ = await asyncio.get_running_loop().connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    try:
        while not service.closed:
            try:
                raw = await reader.readline()
                if not raw:
                    break
                require(len(raw) <= MAX_FRAME_BYTES, 'frame_too_large')
            except (ValueError, RecorderError):
                return 2
            request_id = None
            try:
                request = decode_json(raw)
                if type(request) is dict:
                    identifier(request.get('request_id'))
                    request_id = request['request_id']
                result = await service.request(request)
                value = response(request_id, result=result)
            except RecorderError as error:
                value = response(request_id, error=error)
            except Exception:
                value = response(request_id, error=RecorderError('recorder_failure'))
            sys.stdout.buffer.write(encode_response(value))
            sys.stdout.buffer.flush()
            if read_only:
                break
        return 0
    finally:
        pipe.close()
        await service.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True, type=Path)
    parser.add_argument('--read-only', action='store_true')
    args = parser.parse_args()
    if not args.root.is_absolute() or '..' in args.root.parts:
        parser.error('--root must be an absolute private directory')
    if args.read_only and sys.platform.startswith('linux'):
        import resource
        import signal
        resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
        resource.setrlimit(resource.RLIMIT_CPU, (30, 30))
        signal.alarm(35)
    return asyncio.run(serve(args.root, args.read_only))


if __name__ == '__main__':
    raise SystemExit(main())
