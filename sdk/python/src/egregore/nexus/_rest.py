"""One bounded Gateway ``/api/v1`` request, shared by ``Messaging`` and ``Agents``.

Bearer only, no cookies or redirects, an 8 MiB response cap and a 35 s whole-call deadline;
nothing is retried. Argument helpers raise ``ValueError`` before any request is built.
"""
from __future__ import annotations

import asyncio
import zlib
from typing import Any
from urllib.parse import quote

import httpx

from .reader import MAX_ERROR_BODY_BYTES, GatewayError, ProtocolError, TransportError, _json

MAX_RESPONSE_BYTES = 8 * 1024 * 1024
_DEADLINE_S = 35
_OK = (200, 201, 202)


def _name(value: Any, what: str) -> str:
    if type(value) is not str or not value.strip() or len(value.encode('utf-8')) > 4096 or any(ord(c) < 32 for c in value):
        raise ValueError(f'{what} must be a nonempty bounded string')
    return value


def _segment(value: Any, what: str) -> str:
    return quote(_name(value, what), safe='')


def _exact_id(value: Any, what: str) -> str:
    """The Gateway's exact lifecycle identifier: 1..256 UTF-16 units, not ``.``/``..``, no
    whitespace, slashes, backslashes or C0/C1 controls."""
    if (type(value) is not str or not value or len(value.encode('utf-16-le')) // 2 > 256 or value in ('.', '..')
            or any(c.isspace() or c in '/\\﻿' or ord(c) < 32 or 0x7f <= ord(c) <= 0x9f for c in value)):
        raise ValueError(f'{what} must be an exact identifier: 1 to 256 characters, no spaces, slashes or controls')
    return value


def _bool(value: Any, what: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f'{what} must be a bool')
    return value


#: A background close of an error response is abandoned after this long.
ERROR_CLEANUP_DEADLINE_S = 5.0


def _close_later(client, response) -> None:
    """Close an error response in the background; the caller already has its answer.

    The task is owned by the client: bounded by ERROR_CLEANUP_DEADLINE_S, and cancelled and
    awaited by ``Client.close()``, so no cleanup outlives the client that started it.
    """
    task = asyncio.ensure_future(asyncio.wait_for(response.aclose(), ERROR_CLEANUP_DEADLINE_S))
    client._error_cleanups.add(task)
    task.add_done_callback(lambda done: (client._error_cleanups.discard(done), done.cancelled() or done.exception()))


def _bounded_decoder(content_encoding: str):
    """A ``feed(raw, chunk) -> bool`` that appends decoded bytes to ``raw`` and returns False
    once ``raw`` would exceed MAX_ERROR_BODY_BYTES (``chunk=None`` flushes). Identity, gzip and
    deflate only; anything else returns None (no detail)."""
    encoding = content_encoding.strip().lower()
    limit = MAX_ERROR_BODY_BYTES
    if encoding in ('', 'identity'):
        def feed(raw, chunk):
            if chunk:
                raw.extend(chunk)
            return len(raw) <= limit
        return feed
    if encoding in ('gzip', 'x-gzip'):
        state = {'d': zlib.decompressobj(16 + zlib.MAX_WBITS)}
    elif encoding == 'deflate':
        state = {'d': zlib.decompressobj()}
    else:
        return None

    def feed(raw, chunk):
        d = state['d']
        data = chunk if chunk is not None else b''
        while True:
            room = limit + 1 - len(raw)
            if room <= 0:
                return False
            out = d.decompress(data, room) if data else (d.flush(room) if chunk is None else b'')
            raw.extend(out)
            if len(raw) > limit:
                return False
            data = d.unconsumed_tail
            if not data:
                return True

    return feed


#: The encodings the SDK accepts: exactly what _bounded_decoder decodes.
ACCEPT_ENCODING = 'gzip, deflate'


#: An error body is read for at most this long; a stalled body adds no detail.
ERROR_BODY_DEADLINE_S = 1.0


async def _error(response) -> GatewayError:
    """The GatewayError for a non-success answer, with the Gateway's code and message when the
    body (bounded in size and time) carries them. A body that is too large, too slow, not UTF-8
    or not JSON adds no detail."""
    async def read():
        # A caller's response hook may already have buffered the body: use it as-is.
        try:
            buffered = response.content
        except httpx.ResponseNotRead:
            buffered = None
        if buffered is not None:
            return bytearray(buffered) if len(buffered) <= MAX_ERROR_BODY_BYTES else None
        # Otherwise read the raw stream, not aiter_bytes(): httpx closes the stream at EOF
        # inside its iterators, and a slow close must not cost a complete body its detail.
        # Retiring the response is separate (_close_later). gzip and deflate are decoded here
        # with a hard output bound, so no more than the cap (plus one byte) is ever produced,
        # however small the compressed input. Other encodings add no detail.
        decoder = _bounded_decoder(response.headers.get('content-encoding', ''))
        if decoder is None:
            return None
        raw = bytearray()
        async for chunk in response.stream:
            if not decoder(raw, chunk):
                return None
        return raw if decoder(raw, None) else None
    try:
        raw = await asyncio.wait_for(read(), ERROR_BODY_DEADLINE_S)
        if raw is None:
            return GatewayError(response.status_code)
        return GatewayError.from_body(response.status_code, _json(raw.decode('utf-8')) if raw else None)
    except (UnicodeError, ProtocolError, httpx.HTTPError, asyncio.TimeoutError, TimeoutError, zlib.error):
        return GatewayError(response.status_code)


class _Rest:
    """Base for typed Gateway REST surfaces.

    Construct with a ``Client``, or with a zero-argument callable returning one (how ``Nexus``
    defers configuration until the first call).
    """

    def __init__(self, client: Any):
        self._source = client

    def _client(self):
        source = self._source
        return source() if callable(source) else source

    async def _request(self, method: str, path: str, *, params: dict | None = None, body: dict | None = None,
                       headers: dict | None = None) -> Any:
        client = self._client()
        if client._closed:
            raise RuntimeError('client is closed')
        # Enrolled like ACP requests, so Client.close() cancels calls in flight.
        task = asyncio.create_task(self._http(client, method, path, params, body, headers))
        client._acp_requests.add(task)
        try:
            return await asyncio.wait_for(task, timeout=_DEADLINE_S)
        except (TimeoutError, asyncio.TimeoutError) as error:
            raise TransportError('Gateway deadline exceeded; a send may still have been accepted; not retried') from error
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if client._closed and task.cancelled() and not (current and current.cancelling()):
                raise RuntimeError('client is closed; a send may still have been accepted') from None
            raise
        finally:
            client._acp_requests.discard(task)

    @staticmethod
    async def _http(client, method, path, params, body, extra_headers=None):
        headers = {**(extra_headers or {}), 'Authorization': 'Bearer ' + client._token, 'Accept': 'application/json'}
        request = client._http.build_request(
            method, client._gateway + '/api/v1' + path, params=params or None, headers=headers,
            **({} if body is None else {'json': body}), timeout=httpx.Timeout(_DEADLINE_S))
        request.headers.pop('cookie', None)
        # Operation-scoped: a caller-owned client's default Idempotency-Key never leaks into a
        # call that did not opt in; an explicit key (extra_headers) still wins.
        if 'Idempotency-Key' not in (extra_headers or {}):
            request.headers.pop('Idempotency-Key', None)
        # Advertise only what the bounded error reader decodes (gzip, deflate), whatever
        # optional decoders (br, zstd) httpx or a caller-owned client would otherwise offer.
        request.headers['Accept-Encoding'] = ACCEPT_ENCODING
        response = None
        try:
            response = await client._http.send(request, stream=True, follow_redirects=False, auth=None)
            if response.status_code not in _OK:
                error = await _error(response)
                # The status is known: closing the body must not extend the error budget.
                closing, response = response, None
                _close_later(client, closing)
                raise error
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                if len(raw) + len(chunk) > MAX_RESPONSE_BYTES:
                    raise ProtocolError('Gateway response exceeds byte limit')
                raw.extend(chunk)
            if not raw:
                return None
            try:
                return _json(raw.decode('utf-8'))
            except UnicodeError as error:
                raise ProtocolError('Gateway response is not UTF-8') from error
        except httpx.TransportError as error:
            raise TransportError('Gateway transport failed; a send may still have been accepted; not retried') from error
        finally:
            if response is not None:
                await response.aclose()

    @staticmethod
    def _list(value: Any) -> list:
        if type(value) is not list or any(type(item) is not dict for item in value):
            raise ProtocolError('unexpected Gateway response shape')
        return value

    @staticmethod
    def _object(value: Any, key: str | None = None, kind: type | None = None) -> dict:
        if type(value) is not dict or (key is not None and type(value.get(key)) is not kind):
            raise ProtocolError('unexpected Gateway response shape')
        return value
