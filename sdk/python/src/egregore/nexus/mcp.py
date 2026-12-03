"""MCP tools through the Gateway: list the tools the caller can see and call one.

Client half only. Each call is one JSON-RPC 2.0 request to the Gateway's ``POST /api/mcp``
with the caller's bearer token; the Gateway resolves that token to the caller's verified
Principal, so identity never comes from tool arguments. Nothing is retried, cached or
reordered. A call that times out may still have run: pass an ``idempotency_key`` when the
caller intends to retry it.

Providing tools (register, heartbeat on the lease, answer calls) is not here yet: the
Gateway does not expose the MCP hub's dynamic provider registry. See
``sdk/fixtures/mcp.v1.json`` for the wire cases.
"""
from __future__ import annotations

import asyncio
import itertools
from typing import Any

import httpx

from .errors import NexusError
from .reader import GatewayError, ProtocolError, TransportError, _json

MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_PAGES = 100
# The hub caps one tool call at 60 s; leave headroom for the Gateway hop.
_DEADLINE_S = 65


class McpError(NexusError):
    """The Gateway answered with a JSON-RPC error (unknown tool, bad arguments, provider offline...)."""

    def __init__(self, code: int, message: str, data: Any = None):
        super().__init__(f'MCP returned error {code}: {message}')
        self.code = code
        self.remote_message = message
        self.data = data


def _name(value: Any, what: str) -> str:
    if type(value) is not str or not value.strip() or len(value.encode('utf-8')) > 4096 or any(ord(c) < 32 for c in value):
        raise ValueError(f'{what} must be a nonempty bounded string')
    return value


class Mcp:
    """The MCP side of Nexus for one Gateway caller.

    Construct with a ``Client``, or with a zero-argument callable returning one (how
    ``Nexus.mcp`` defers configuration until the first call).
    """

    def __init__(self, client: Any):
        self._source = client
        self._ids = itertools.count(1)

    def _client(self):
        source = self._source
        return source() if callable(source) else source

    async def _rpc(self, method: str, params: dict) -> Any:
        client = self._client()
        if client._closed:
            raise RuntimeError('client is closed')
        request_id = next(self._ids)
        envelope = {'jsonrpc': '2.0', 'id': request_id, 'method': method, 'params': params}
        # Enrolled like ACP requests, so Client.close() cancels calls in flight.
        task = asyncio.create_task(self._http(client, envelope))
        client._acp_requests.add(task)
        try:
            reply = await asyncio.wait_for(task, timeout=_DEADLINE_S)
        except (TimeoutError, asyncio.TimeoutError) as error:
            raise TransportError('Gateway deadline exceeded; a tool call may still have run; not retried') from error
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if client._closed and task.cancelled() and not (current and current.cancelling()):
                raise RuntimeError('client is closed; a tool call may still have run') from None
            raise
        finally:
            client._acp_requests.discard(task)
        if type(reply) is not dict or reply.get('jsonrpc') != '2.0' or reply.get('id') != request_id:
            raise ProtocolError('unexpected MCP response envelope')
        if 'error' in reply:
            error = reply['error']
            if 'result' in reply or type(error) is not dict or type(error.get('code')) is not int or type(error.get('message')) is not str:
                raise ProtocolError('unexpected MCP error shape')
            raise McpError(error['code'], error['message'], error.get('data'))
        if type(reply.get('result')) is not dict:
            raise ProtocolError('unexpected MCP response envelope')
        return reply['result']

    @staticmethod
    async def _http(client, envelope):
        headers = {'Authorization': 'Bearer ' + client._token, 'Accept': 'application/json'}
        request = client._http.build_request(
            'POST', client._gateway + '/api/mcp', headers=headers, json=envelope, timeout=httpx.Timeout(_DEADLINE_S))
        request.headers.pop('cookie', None)
        response = None
        try:
            response = await client._http.send(request, stream=True, follow_redirects=False, auth=None)
            if response.status_code != 200:
                raise GatewayError(response.status_code)
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                if len(raw) + len(chunk) > MAX_RESPONSE_BYTES:
                    raise ProtocolError('Gateway response exceeds byte limit')
                raw.extend(chunk)
            try:
                return _json(raw.decode('utf-8'))
            except UnicodeError as error:
                raise ProtocolError('Gateway response is not UTF-8') from error
        except httpx.TransportError as error:
            raise TransportError('Gateway transport failed; a tool call may still have run; not retried') from error
        finally:
            if response is not None:
                await response.aclose()

    async def tools(self) -> list[dict]:
        """Every tool the caller may call, in MCP ``tools/list`` shape (``name``, ``description``,
        ``inputSchema``, optional ``title``/``outputSchema``/``annotations``). Follows ``nextCursor``."""
        tools: list[dict] = []
        params: dict = {}
        for _ in range(MAX_PAGES):
            result = await self._rpc('tools/list', params)
            page = result.get('tools')
            if type(page) is not list or any(type(t) is not dict or type(t.get('name')) is not str for t in page):
                raise ProtocolError('unexpected tools/list shape')
            tools.extend(page)
            cursor = result.get('nextCursor')
            if cursor is None:
                return tools
            if type(cursor) is not str or not cursor:
                raise ProtocolError('unexpected tools/list cursor')
            params = {'cursor': cursor}
        raise ProtocolError(f'tools/list did not finish within {MAX_PAGES} pages')

    async def call(self, name: str, arguments: dict | None = None, *, idempotency_key: str | None = None) -> dict:
        """Call one tool by its wire name. Returns the MCP ``CallToolResult``:
        ``{'content': [...], 'isError': bool, 'structuredContent'?: ...}``.

        A tool that ran and failed comes back with ``isError: True``; a call the Gateway refused
        (unknown tool, bad arguments, provider offline, timeout) raises ``McpError``.
        """
        params: dict = {'name': _name(name, 'name'), 'arguments': {}}
        if arguments is not None:
            if type(arguments) is not dict:
                raise ValueError('arguments must be a dict')
            params['arguments'] = arguments
        if idempotency_key is not None:
            params['_meta'] = {'idempotencyKey': _name(idempotency_key, 'idempotency_key')}
        result = await self._rpc('tools/call', params)
        if type(result.get('content')) is not list or type(result.get('isError', False)) is not bool:
            raise ProtocolError('unexpected tools/call shape')
        return result
