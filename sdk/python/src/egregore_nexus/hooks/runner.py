"""Configured, serial local hook worker; stdin/stdout are strict JSONL, not a bus."""

import argparse
import asyncio
import inspect
import json
import os
from pathlib import Path
import runpy
import sys

from . import _callbacks
from .events import HookEvent, HookResult, MAX_FRAME_BYTES, encode_frame, parse_request, _keys, _token, _same_json


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate key')
        result[key] = value
    return result


def _integer(token):
    # int('-0') erases a sign that the portable binary64 boundary rejects.
    # Reject at the wire parser, before callbacks can observe ordinary zero.
    if token == '-0':
        raise ValueError('invalid JSON')
    return int(token)


def _validate_result(event, result):
    if not isinstance(result, HookResult):
        raise ValueError('invalid result')
    value = result.to_wire()
    encode_frame(value)
    action = value.get('action') if type(value) is dict else None
    if action == 'continue':
        _keys(value, ('action',))
    elif action == 'reject_input':
        _keys(value, ('action', 'reason'))
        event.reject_input(value['reason'])
    elif action == 'replace':
        _keys(value, ('action', 'document'))
        document = value['document']
        before = event.document
        parse_request({'protocol': event.protocol, 'requestId': event.request_id,
                       'invocationId': event.invocation_id, 'generation': event.generation,
                       'event': event.event, 'binding': dict(event.binding), 'document': document})
        if document['kind'] != before['kind'] or document.get('purpose') != before.get('purpose'):
            raise ValueError('invalid replacement')
        from .events import _thaw
        old = _thaw(before['data'])
        new = dict(document['data'])
        editable = {'text': ('text',), 'thinking': ('text',), 'user_input': ('text',),
                    'plan': ('text', 'entries'), 'tool_call': ('title', 'input', 'output')}.get(document['kind'], ())
        for key in editable:
            if (key in old) != (key in new):
                raise ValueError('invalid replacement')
            old.pop(key, None)
            new.pop(key, None)
        if not _same_json(old, new):
            raise ValueError('invalid replacement')
    else:
        raise ValueError('invalid result')
    return value


async def _invoke(request, generation):
    identity = {key: request.get(key) for key in ('protocol', 'requestId', 'invocationId', 'generation')}
    try:
        parse_request(request)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, 'error': {'code': 'invalid_request'}}
    if request['generation'] != generation:
        return {**identity, 'error': {'code': 'identity_mismatch'}}
    event = HookEvent.from_request(request)
    callback = _callbacks.get(event.event)
    try:
        result = event.continue_() if callback is None else callback(event)
        if inspect.isawaitable(result):
            result = await result
    except BaseException:
        return {**identity, 'error': {'code': 'unavailable'}}
    try:
        value = _validate_result(event, result)
        response = {**identity, 'result': value}
        encode_frame(response)
        return response
    except (ValueError, TypeError, OverflowError, RecursionError):
        return {**identity, 'error': {'code': 'invalid_result'}}


async def _serve(generation, protocol_fd):
    while True:
        frame = sys.stdin.buffer.readline(MAX_FRAME_BYTES + 1)
        if not frame:
            return 0
        if len(frame) > MAX_FRAME_BYTES or not frame.endswith(b'\n'):
            return 1
        try:
            request = json.loads(frame.decode('utf-8', errors='strict'), object_pairs_hook=_pairs,
                                 parse_int=_integer,
                                 parse_constant=lambda _: (_ for _ in ()).throw(ValueError('invalid JSON')))
            if type(request) is not dict:
                return 1
            response = await _invoke(request, generation)
            output = encode_frame(response)
        except (ValueError, TypeError, OverflowError, RecursionError):
            return 1
        view = memoryview(output)
        while view:
            written = os.write(protocol_fd, view)
            view = view[written:]


def main():
    # Preserve an independent protocol fd before any configured code executes.
    protocol_fd = os.dup(1)
    os.set_inheritable(protocol_fd, False)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    parser = argparse.ArgumentParser(description='Nexus local processing worker')
    parser.add_argument('--script', required=True)
    parser.add_argument('--generation', required=True)
    try:
        args = parser.parse_args()
        _token(args.generation)
        script = Path(args.script)
        if not script.is_absolute() or not script.is_file():
            raise ValueError('invalid entry')
        _callbacks.clear()
        runpy.run_path(str(script), run_name='__nexus_hook__')
        return asyncio.run(_serve(args.generation, protocol_fd))
    except BaseException:
        # Tracebacks contain configured source and input. Never forward them.
        os.write(2, b'local processing unavailable\n')
        return 1
    finally:
        os.close(protocol_fd)


if __name__ == '__main__':
    raise SystemExit(main())
