"""MCP tools through the Gateway: call tools, and provide tools of your own.

Client half: ``tools()`` and ``call()``. Each call is one JSON-RPC 2.0 request to the Gateway's
``POST /api/mcp`` with the caller's bearer token; the Gateway resolves that token to the caller's
verified Principal, so identity never comes from tool arguments. Nothing is retried, cached or
reordered. A call that times out may still have run: pass an ``idempotency_key`` when the
caller intends to retry it.

Provider half: ``@mcp.tool(...)`` declares a tool and ``await mcp.serve(provider_id)`` publishes
the declared tools through the Gateway's ``/api/v1/mcp/providers`` routes and answers calls
until cancelled. Callers see each tool as ``<provider_id>__<tool name>``. A handler is called as
``handler(arguments, ctx)``: ``arguments`` is the JSON object the caller sent and ``ctx`` is a
``ToolContext`` carrying the hub-verified ``caller``, ``request_id`` and ``deadline_at_ms``. See
``sdk/fixtures/mcp.v1.json`` for the wire cases and the README for permissions and limits.
"""
from __future__ import annotations

import asyncio
import inspect
import itertools
import json
import logging
import re
import time
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import quote

import httpx

from .errors import NexusError
from .reader import GatewayError, ProtocolError, TransportError, _json

MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_PAGES = 100
# The hub caps one tool call at 60 s; leave headroom for the Gateway hop.
_DEADLINE_S = 65

# Provider half. Grammar and limits follow nexus-mcp-hub types.rs/dynamic.rs.
_PROVIDER_ID = re.compile(r'[a-z][a-z0-9_]{0,31}')
_TOOL_ID = re.compile(r'[A-Za-z0-9_-]{1,64}')
_REQUEST_ID = re.compile(r'[A-Za-z0-9_.:-]{1,128}')
EFFECTS = ('read', 'write', 'destructive', 'admin')
MAX_TOOL_TIMEOUT_MS = 60_000
MAX_LEASE_TTL_SEC = 300
MAX_RESULT_BYTES = 2 * 1024 * 1024
MAX_ERROR_TEXT = 1000
POLL_WAIT_MS = 25_000
# The Gateway allows 35 s for one hub long-poll; leave headroom.
_POLL_DEADLINE_S = 40
_CONTROL_DEADLINE_S = 15
_UNREGISTER_DEADLINE_S = 5
_MAX_BACKOFF_S = 30.0
# How long a handler that ignores its deadline or a stop keeps its concurrency slot (and holds up
# serve()'s shutdown) before serve() stops waiting for it and logs a warning.
_HANDLER_GRACE_S = 5.0
# Total backoff serve() spends retrying transient registration failures before it gives up.
_RECOVERY_BUDGET_S = 300.0
_log = logging.getLogger(__name__)


def _now_ms() -> int:
    return int(time.time() * 1000)


class McpError(NexusError):
    """The Gateway answered with a JSON-RPC error (unknown tool, bad arguments, provider offline...)."""

    def __init__(self, code: int, message: str, data: Any = None):
        super().__init__(f'MCP returned error {code}: {message}')
        self.code = code
        self.remote_message = message
        self.data = data


class McpProviderError(GatewayError):
    """The Gateway refused a provider request (``serve()``): conflict, forbidden, bad declaration...

    ``code`` and ``remote_message`` come from the Gateway's ``{"error": {...}}`` body when present.
    """

    def __init__(self, status_code: int, code: str | None = None, message: str | None = None):
        super().__init__(status_code)
        self.code, self.remote_message = code, message
        if message:
            self.args = (f'Gateway returned HTTP {status_code} ({code}): {message}; not retried',)


@dataclass(frozen=True)
class ToolContext:
    """What a tool handler knows about one invocation besides its arguments.

    ``caller`` is the hub-verified caller identity (``agentId``, ``sessionId``, ``name``,
    ``project``, ``role``, ``origin``, ...); trust it, never identity found in ``arguments``.
    ``deadline_at_ms`` is wall-clock epoch milliseconds; at that point serve() reports a timeout
    and cancels an async handler (a sync handler's thread cannot be stopped). serve() refuses an
    invocation without a caller object, an integer deadline or a registration id instead of
    running the handler, so these fields are always the hub's.
    """
    caller: dict
    request_id: str
    tool: str
    provider_id: str
    registration_id: str
    deadline_at_ms: int
    timeout_ms: int | None
    idempotency_key: str | None = None
    mcp_session_id: str | None = None


@dataclass
class _Tool:
    handler: Callable
    decl: dict


def _name(value: Any, what: str) -> str:
    if type(value) is not str or not value.strip() or len(value.encode('utf-8')) > 4096 or any(ord(c) < 32 for c in value):
        raise ValueError(f'{what} must be a nonempty bounded string')
    return value


class Mcp:
    """The MCP side of Nexus for one Gateway caller: call tools, or provide them.

    Construct with a ``Client``, or with a zero-argument callable returning one (how
    ``Nexus.mcp`` defers configuration until the first call).
    """

    def __init__(self, client: Any):
        self._source = client
        self._ids = itertools.count(1)
        self._tools: dict[str, _Tool] = {}
        self._serving = False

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
        # Exact id match: True and 1.0 are not the id 1.
        if type(reply) is not dict or reply.get('jsonrpc') != '2.0' or type(reply.get('id')) is not int or reply['id'] != request_id:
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
        """Every tool the caller may list, in MCP ``tools/list`` shape (``name``, ``description``,
        ``inputSchema``, optional ``title``/``outputSchema``/``annotations``). Follows ``nextCursor``.

        The Gateway's MCP access list decides listing and calling separately, so a listed tool
        may still be refused: ``call()`` then returns an ``isError`` result reading
        ``not allowed to call <name>``. Listing is not permission to call.
        """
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

        A tool that ran and failed comes back with ``isError: True``, and so does a call the
        Gateway's MCP access list does not allow (``not allowed to call <name>``); a call the
        Gateway or hub refused (unknown tool, bad arguments, provider offline, timeout) raises
        ``McpError``.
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

    # --- provider half ------------------------------------------------------------------------

    def tool(self, name: str | Callable | None = None, *, description: str | None = None,
             input_schema: dict | None = None, output_schema: dict | None = None, effect: str = 'read',
             title: str | None = None, annotations: dict | None = None, timeout_ms: int | None = None):
        """Declare a tool that ``serve()`` will publish. Use as ``@mcp.tool`` or ``@mcp.tool(...)``.

        The handler, sync or async, is called as ``handler(arguments, ctx)`` (see ``ToolContext``).
        It may return a ``str`` (text content), a ``dict`` (``structuredContent`` plus its JSON as
        text), an MCP-shaped ``{'content': [...], 'isError'?: bool, 'structuredContent'?: ...}``
        (passed through), ``None`` (no content) or any other JSON value (its JSON as text). An
        exception becomes an ``isError`` result carrying only the exception's message. A sync
        handler runs in a worker thread; a deadline stops waiting for it but cannot stop the thread
        (see ``serve()`` for how long its slot stays taken).

        ``name`` defaults to the function name and must match ``[A-Za-z0-9_-]{1,64}`` without
        ``__``; ``description`` defaults to the docstring; ``input_schema`` defaults to
        ``{"type": "object"}`` (no schema is derived from type hints). ``effect`` is one of
        ``read``, ``write``, ``destructive``, ``admin``; ``timeout_ms`` is at most 60000.
        """
        if callable(name):
            return self.tool()(name)
        if name is not None:
            _tool_id(name)
        if description is not None and type(description) is not str:
            raise ValueError('description must be a string')
        if effect not in EFFECTS:
            raise ValueError(f'effect must be one of {", ".join(EFFECTS)}')
        if title is not None:
            _name(title, 'title')
        if timeout_ms is not None and (type(timeout_ms) is not int or not 1 <= timeout_ms <= MAX_TOOL_TIMEOUT_MS):
            raise ValueError(f'timeout_ms must be an integer from 1 to {MAX_TOOL_TIMEOUT_MS}')
        schemas = {'inputSchema': {'type': 'object'} if input_schema is None else input_schema,
                   'outputSchema': output_schema, 'annotations': annotations}
        for key, value in schemas.items():
            if value is not None and type(value) is not dict:
                raise ValueError(f'{key} must be a dict')

        def register(handler):
            if not callable(handler):
                raise TypeError('a tool handler must be callable')
            tool_id = _tool_id(getattr(handler, '__name__', None) if name is None else name)
            if self._serving:
                raise RuntimeError('declare tools before serve()')
            if tool_id in self._tools:
                raise ValueError(f'tool {tool_id!r} is already declared')
            text = inspect.getdoc(handler) if description is None else description
            decl = {'id': tool_id, 'description': text or '', 'effect': effect}
            if title is not None:
                decl['title'] = title
            for key, value in schemas.items():
                if value is not None:
                    decl[key] = _json_copy(value, key)
            if timeout_ms is not None:
                decl['timeoutMs'] = timeout_ms
            self._tools[tool_id] = _Tool(handler, decl)
            return handler

        return register

    async def serve(self, provider_id: str, *, display_name: str | None = None, version: str | None = None,
                    lease_ttl_sec: int = 30, concurrency: int = 8) -> None:
        """Publish the declared tools as provider ``provider_id`` and answer calls until stopped.

        Registers, renews the lease every ``lease_ttl_sec / 3`` seconds, long-polls for calls and
        runs at most ``concurrency`` invocations at once. The caller needs the Gateway's MCP
        ``provide`` right for ``provider_id`` (by default only operators have it); without it the
        registration is refused with ``McpProviderError`` (HTTP 403).

        Deadlines and the concurrency bound: at a call's deadline serve() posts a timeout result
        and cancels an async handler; a sync handler's thread keeps running. Either way the
        invocation keeps its concurrency slot until the handler really finishes, for at most 5 s
        after the deadline; a handler still running then (one that swallows cancellation, or a
        blocked thread) is left running unobserved, a warning is logged and the slot is reused,
        so such handlers can exceed ``concurrency``. Its late result is discarded.

        Recovery: a transient failure (HTTP 408, 429, 5xx, transport) of the first registration
        or of a re-registration is retried with backoff from 1 s doubling to 30 s, until about
        5 minutes of waiting have passed; then the last failure is raised. When the hub forgets
        the registration (HTTP 410, or 404 after a Gateway restart) serve() registers again and
        continues. Lease renewals that fail transiently are retried with the same backoff but
        never later than ``lease_ttl_sec / 3`` apart; polls back off the same way without limit.
        Nothing a handler did is ever replayed: a result that could not be posted is dropped.

        Stopping: cancelling the task stops it (``CancelledError`` propagates); ``Nexus.close()``
        / ``Client.close()`` stops it and ``serve()`` returns ``None``. Either way handlers in
        flight are cancelled, serve() waits at most 5 s for them, then deletes the registration
        best-effort (5 s deadline). A registration whose answer was lost or interrupted is
        deleted by provider id. A refusal that registering again cannot fix raises
        ``McpProviderError``.
        """
        if type(provider_id) is not str or not _PROVIDER_ID.fullmatch(provider_id):
            raise ValueError('provider_id must match ^[a-z][a-z0-9_]{0,31}$')
        display_name = provider_id if display_name is None else _name(display_name, 'display_name')
        if version is not None:
            _name(version, 'version')
        if type(lease_ttl_sec) is not int or not 1 <= lease_ttl_sec <= MAX_LEASE_TTL_SEC:
            raise ValueError(f'lease_ttl_sec must be an integer from 1 to {MAX_LEASE_TTL_SEC}')
        if type(concurrency) is not int or concurrency < 1:
            raise ValueError('concurrency must be a positive integer')
        if not self._tools:
            raise ValueError('declare at least one tool with @mcp.tool before serve()')
        if self._serving:
            raise RuntimeError('this Mcp is already serving')
        client = self._client()
        if client._closed:
            raise RuntimeError('client is closed')
        body = {'providerId': provider_id, 'displayName': display_name, 'leaseTtlSec': lease_ttl_sec,
                'invoke': {'transport': 'pull'}, 'tools': [tool.decl for tool in self._tools.values()]}
        if version is not None:
            body['version'] = version
        provider = _Provider(client, provider_id, body, dict(self._tools), lease_ttl_sec, concurrency)
        self._serving = True
        # The loop runs as its own task enrolled with the client, so Client.close() cancels it and
        # waits for its cleanup (the DELETE) before closing the HTTP client.
        run = asyncio.create_task(provider.run())
        client._acp_requests.add(run)
        try:
            await run
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if client._closed and run.cancelled() and not (current and current.cancelling()):
                return None
            raise
        finally:
            client._acp_requests.discard(run)
            self._serving = False


def _tool_id(value: Any) -> str:
    if type(value) is not str or not _TOOL_ID.fullmatch(value) or '__' in value:
        raise ValueError('tool name must match [A-Za-z0-9_-]{1,64} and must not contain "__"')
    return value


def _json_copy(value: Any, what: str) -> Any:
    try:
        return json.loads(json.dumps(value, allow_nan=False))
    except (TypeError, ValueError) as error:
        raise ValueError(f'{what} must be JSON') from error


def _dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False)


def _text(text: str) -> list:
    return [{'type': 'text', 'text': text}]


def _error_text(error: BaseException) -> str:
    return (str(error) or type(error).__name__)[:MAX_ERROR_TEXT]


def _tool_result(value: Any) -> dict:
    """Map a handler's return value to the result body (without registrationId)."""
    if type(value) is str:
        return {'content': _text(value), 'isError': False}
    if value is None:
        return {'content': [], 'isError': False}
    if type(value) is dict and type(value.get('content')) is list:
        result = {'content': _json_copy(value['content'], 'content'), 'isError': value.get('isError') is True}
        if 'structuredContent' in value:
            result['structuredContent'] = _json_copy(value['structuredContent'], 'structuredContent')
        return result
    if type(value) is dict:
        return {'content': _text(_dumps(value)), 'isError': False, 'structuredContent': _json_copy(value, 'result')}
    return {'content': _text(_dumps(value)), 'isError': False}


def _refusal(code: str, message: str) -> dict:
    return {'isError': True, 'error': {'code': code, 'message': message}}


def _transient(status: int) -> bool:
    return status in (408, 429) or status >= 500


def _malformed(payload: dict) -> str | None:
    """Why a provider invocation is not trustworthy enough to run a handler for, or ``None``."""
    registration_id = payload.get('registrationId')
    if type(payload.get('toolId')) is not str:
        return 'malformed invocation: toolId'
    if type(registration_id) is not str or not registration_id:
        return 'malformed invocation: registrationId'
    if type(payload.get('caller')) is not dict:
        return 'malformed invocation: caller'
    if type(payload.get('deadlineAtMs')) is not int:
        return 'malformed invocation: deadlineAtMs'
    return None


def _retrieve(task: asyncio.Future) -> None:
    # Mark a handler's late exception as seen; serve() already reported the invocation.
    if not task.cancelled():
        task.exception()


class _Work:
    """The handler run behind one invocation, kept until it settles or its grace runs out."""

    def __init__(self):
        self.task: asyncio.Task | None = None
        # Async handlers are cancelled at the deadline or stop; a sync handler's thread cannot be.
        self.cancellable = False
        self.grace_end: float | None = None

    def stop(self):
        if self.task is None or self.grace_end is not None:
            return
        self.grace_end = asyncio.get_running_loop().time() + _HANDLER_GRACE_S
        if self.cancellable:
            self.task.cancel()


class _Provider:
    """One serve() run: registration, lease renewal, polling and dispatch."""

    def __init__(self, client, provider_id, register_body, tools, lease_ttl_sec, concurrency):
        self.client, self.provider_id, self.register_body = client, provider_id, register_body
        self.tools, self.lease_ttl_sec = tools, lease_ttl_sec
        self.base = '/mcp/providers/' + provider_id
        self.registration_id: str | None = None
        # True from a registration until the hub first answers a heartbeat or poll for it.
        self.unproven = False
        # True while a registration request may have been accepted without our learning its id
        # (lost response, cancellation in flight); cleared by the next successful registration.
        self.uncertain = False
        self.reregistering = asyncio.Lock()
        self.slots = asyncio.Semaphore(concurrency)
        self.handlers: set[asyncio.Task] = set()
        # Handler runs still going after their grace; referenced so they are not collected.
        self.orphans: set[asyncio.Task] = set()

    # --- HTTP -------------------------------------------------------------------------------

    async def rest(self, method, path, *, params=None, body=None, timeout=_CONTROL_DEADLINE_S, final=False):
        """One provider request; returns ``(status, parsed body or None)``. Never retried."""
        client = self.client
        if client._closed and not final:
            raise RuntimeError('client is closed')
        try:
            return await asyncio.wait_for(self._send(method, path, params, body, timeout), timeout)
        except (TimeoutError, asyncio.TimeoutError) as error:
            raise TransportError('Gateway deadline exceeded; not retried') from error

    async def _send(self, method, path, params, body, timeout):
        client = self.client
        headers = {'Authorization': 'Bearer ' + client._token, 'Accept': 'application/json'}
        content = None
        if body is not None:
            headers['Content-Type'] = 'application/json'
            content = json.dumps(body, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')
        request = client._http.build_request(
            method, client._gateway + '/api/v1' + path, params=params or None, headers=headers,
            content=content, timeout=httpx.Timeout(timeout))
        request.headers.pop('cookie', None)
        response = None
        try:
            response = await client._http.send(request, stream=True, follow_redirects=False, auth=None)
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                if len(raw) + len(chunk) > MAX_RESPONSE_BYTES:
                    raise ProtocolError('Gateway response exceeds byte limit')
                raw.extend(chunk)
            try:
                parsed = _json(raw.decode('utf-8')) if raw else None
            except (UnicodeError, ProtocolError) as error:
                if 200 <= response.status_code < 300:
                    raise ProtocolError('Gateway response is not JSON') from error
                parsed = None
            return response.status_code, parsed
        except httpx.TransportError as error:
            raise TransportError('Gateway transport failed; not retried') from error
        finally:
            if response is not None:
                await response.aclose()

    @staticmethod
    def refused(status, body) -> McpProviderError:
        error = body.get('error') if type(body) is dict else None
        if type(error) is dict:
            code, message = error.get('code'), error.get('message')
            return McpProviderError(status, code if type(code) is str else None, message if type(message) is str else None)
        return McpProviderError(status)

    # --- lifecycle ----------------------------------------------------------------------------

    async def run(self):
        loops: tuple = ()
        try:
            await self.register()
            heartbeat = asyncio.create_task(self.heartbeat_loop())
            poll = asyncio.create_task(self.poll_loop())
            loops = (heartbeat, poll)
            done, _ = await asyncio.wait(loops, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            tasks = (*loops, *self.handlers)
            for task in tasks:
                task.cancel()
            try:
                # Each handler run waits at most _HANDLER_GRACE_S for its handler (see outlast).
                await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                await self.unregister()

    async def register(self):
        """Register, retrying transient failures (HTTP 408, 429, 5xx, transport) with backoff.

        Backoff doubles from 1 s to at most 30 s; once the waits would exceed
        ``_RECOVERY_BUDGET_S`` in total the last failure is raised. A refusal is raised at once.
        """
        backoff = waited = 0.0
        while True:
            try:
                await self.register_once()
                return
            except TransportError as error:
                failure = error
            except McpProviderError as error:
                if not _transient(error.status_code):
                    raise
                failure = error
            backoff = min(_MAX_BACKOFF_S, backoff * 2 or 1.0)
            if waited + backoff > _RECOVERY_BUDGET_S:
                raise failure
            waited += backoff
            _log.info('MCP provider %s: registration failed (%s); retrying in %ss',
                      self.provider_id, type(failure).__name__, backoff)
            await self.client._sleep(backoff)

    async def register_once(self):
        try:
            status, body = await self.rest('POST', '/mcp/providers', body=self.register_body)
        except (TransportError, ProtocolError, asyncio.CancelledError):
            self.uncertain = True  # the Gateway may have accepted it
            raise
        if status != 200:
            raise self.refused(status, body)
        if type(body) is not dict or type(body.get('registrationId')) is not str or not body['registrationId']:
            self.uncertain = True
            raise ProtocolError('unexpected provider registration shape')
        self.registration_id, self.unproven, self.uncertain = body['registrationId'], True, False

    async def reregister(self, stale: str | None):
        """The hub no longer knows ``stale``: register again, once per lost registration."""
        async with self.reregistering:
            if self.registration_id != stale:
                return
            if self.unproven:
                raise McpProviderError(410, 'provider_gone', 'the registration was lost before the hub ever answered for it')
            try:
                await self.register()
            except McpProviderError as error:
                if error.status_code != 409 or error.code != 'provider_conflict':
                    raise
                # After a Gateway restart the hub still holds the old lease, and the Gateway no
                # longer knows it is ours. Wait for that lease to lapse, then try once more.
                await self.client._sleep(self.lease_ttl_sec + 1)
                await self.register()

    async def unregister(self):
        if self.client._http.is_closed:
            return
        if self.uncertain:
            # Registration id unknown: the Gateway removes this principal's registration by id.
            params = None
        elif self.registration_id is not None:
            params = {'registrationId': self.registration_id}
        else:
            return
        try:
            await self.rest('DELETE', self.base, params=params, timeout=_UNREGISTER_DEADLINE_S, final=True)
        except Exception as error:  # best-effort: the lease lapses on its own
            _log.debug('MCP provider %s: unregister failed: %s', self.provider_id, type(error).__name__)

    async def heartbeat_loop(self):
        # Transient failures back off from 1 s, but never wait longer than the renewal interval
        # (a third of the lease), so at least two renewals are attempted before the lease lapses.
        interval = self.lease_ttl_sec / 3
        delay, backoff = interval, 0.0
        while True:
            await self.client._sleep(delay)
            stale = self.registration_id
            try:
                status, body = await self.rest('POST', self.base + '/heartbeat',
                                               body={'registrationId': stale, 'leaseTtlSec': self.lease_ttl_sec})
            except (TransportError, ProtocolError):
                status, body = None, None
            if status == 200:
                delay, backoff = interval, 0.0
                if self.registration_id == stale:
                    self.unproven = False
            elif status in (404, 410):
                delay, backoff = interval, 0.0
                await self.reregister(stale)
            elif status is None or _transient(status):
                backoff = min(_MAX_BACKOFF_S, backoff * 2 or 1.0)
                delay = min(backoff, interval)
            else:
                raise self.refused(status, body)

    async def poll_loop(self):
        backoff = 0.0
        while True:
            await self.slots.acquire()
            handed_off = False
            try:
                stale = self.registration_id
                try:
                    status, body = await self.rest(
                        'POST', self.base + '/invocations/poll', params={'waitMs': str(POLL_WAIT_MS)},
                        body={'registrationId': stale}, timeout=_POLL_DEADLINE_S)
                except (TransportError, ProtocolError):
                    status, body = None, None
                if status in (200, 204):
                    backoff = 0.0
                    if self.registration_id == stale:
                        self.unproven = False
                    if status == 200:
                        handed_off = True
                        self.dispatch(body)
                elif status in (404, 410):
                    await self.reregister(stale)
                elif status is None or _transient(status):
                    backoff = min(_MAX_BACKOFF_S, backoff * 2 or 1.0)
                    await self.client._sleep(backoff)
                else:
                    raise self.refused(status, body)
            finally:
                if not handed_off:
                    self.slots.release()

    def dispatch(self, payload):
        """Run one invocation in its own task; the task owns one concurrency slot."""
        task = asyncio.create_task(self.invoke(payload))
        self.handlers.add(task)

        def done(finished):
            self.handlers.discard(finished)
            self.slots.release()
        task.add_done_callback(done)

    # --- one invocation -----------------------------------------------------------------------

    async def invoke(self, payload):
        request_id = payload.get('requestId') if type(payload) is dict else None
        if type(request_id) is not str or not _REQUEST_ID.fullmatch(request_id):
            _log.warning('MCP provider %s: dropped an invocation without a usable requestId', self.provider_id)
            return
        problem = _malformed(payload)
        if problem is not None:
            # Fail closed: never run a handler with a synthesized caller, deadline or registration.
            _log.warning('MCP provider %s: refused invocation %s: %s', self.provider_id, request_id, problem)
            await self.post_result(request_id, self.registration_id, _refusal('invalid_invocation', problem))
            return
        work = _Work()
        try:
            try:
                result = await self.execute(payload, work)
            except asyncio.CancelledError:
                raise
            except Exception as error:  # never let one invocation stop the provider
                result = {'content': _text(_error_text(error)), 'isError': True}
            await self.post_result(request_id, payload['registrationId'], result)
        finally:
            await self.outlast(work, request_id)

    async def outlast(self, work: _Work, request_id: str):
        """Hold this invocation's slot until its handler settles, at most a grace after the stop."""
        task = work.task
        if task is None or task.done():
            return
        work.stop()
        loop = asyncio.get_running_loop()
        await asyncio.wait({task}, timeout=max(0.0, work.grace_end - loop.time()))
        if not task.done():
            _log.warning('MCP provider %s: the handler for %s is still running %ss after its deadline or stop; '
                         'its concurrency slot is released', self.provider_id, request_id, _HANDLER_GRACE_S)
            self.orphans.add(task)
            task.add_done_callback(self.orphans.discard)

    async def execute(self, payload, work: _Work) -> dict:
        tool_id = payload['toolId']
        tool = self.tools.get(tool_id)
        if tool is None:
            return _refusal('unknown_tool', f'unknown tool {tool_id!r}')
        arguments = payload.get('arguments', {})
        if arguments is None:
            arguments = {}
        if type(arguments) is not dict:
            return _refusal('invalid_arguments', 'arguments must be a JSON object')
        deadline = payload['deadlineAtMs']
        timeout_ms = payload.get('timeoutMs')
        optional = lambda key: payload.get(key) if type(payload.get(key)) is str else None
        ctx = ToolContext(
            caller=payload['caller'], request_id=payload['requestId'], tool=tool_id,
            provider_id=self.provider_id, registration_id=payload['registrationId'], deadline_at_ms=deadline,
            timeout_ms=timeout_ms if type(timeout_ms) is int else None,
            idempotency_key=optional('idempotencyKey'), mcp_session_id=optional('mcpSessionId'))
        timed_out = {'content': _text(f"tool {tool_id!r} did not finish before its deadline"), 'isError': True}
        remaining = (deadline - _now_ms()) / 1000
        if remaining <= 0:
            return timed_out
        if inspect.iscoroutinefunction(tool.handler):
            work.task, work.cancellable = asyncio.create_task(tool.handler(arguments, ctx)), True
        else:
            work.task = asyncio.create_task(_threaded(tool.handler, arguments, ctx))
        work.task.add_done_callback(_retrieve)
        done, _ = await asyncio.wait({work.task}, timeout=remaining)
        if not done:
            work.stop()
            return timed_out
        if work.task.cancelled():
            return {'content': _text(f'tool {tool_id!r} was cancelled'), 'isError': True}
        error = work.task.exception()
        if error is not None:
            return {'content': _text(_error_text(error)), 'isError': True}
        try:
            return _tool_result(work.task.result())
        except (TypeError, ValueError):
            return {'content': _text(f'tool {tool_id!r} returned a value that is not JSON'), 'isError': True}

    async def post_result(self, request_id, registration_id, result):
        body = {'registrationId': registration_id, **result}
        try:
            size = len(json.dumps(body, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8'))
        except (TypeError, ValueError):
            body, size = {'registrationId': registration_id, 'content': _text('tool result is not JSON'), 'isError': True}, 0
        if size > MAX_RESULT_BYTES:
            body = {'registrationId': registration_id, 'isError': True,
                    'content': _text(f'tool result exceeds {MAX_RESULT_BYTES} bytes')}
        try:
            status, _ = await self.rest('POST', f'{self.base}/invocations/{quote(request_id, safe="")}/result', body=body)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            _log.warning('MCP provider %s: result for %s not delivered: %s', self.provider_id, request_id, type(error).__name__)
            return
        if status == 404:
            _log.debug('MCP provider %s: invocation %s expired before its result arrived', self.provider_id, request_id)
        elif status != 200:
            _log.warning('MCP provider %s: result for %s refused with HTTP %s', self.provider_id, request_id, status)


async def _threaded(handler, arguments, ctx):
    # A sync handler runs in a worker thread. This task ends when the thread returns; it is never
    # cancelled, because cancelling would only stop waiting for a thread that keeps running.
    value = await asyncio.to_thread(handler, arguments, ctx)
    if inspect.isawaitable(value):
        value = await value
    return value
