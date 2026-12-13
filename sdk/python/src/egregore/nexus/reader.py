"""Exact retained-agent reads over authenticated Gateway SSE only."""

from __future__ import annotations

import asyncio
import base64
import binascii
import copy
import json
import re
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Awaitable, Callable
from urllib.parse import quote, urlsplit

import httpx
from .errors import NexusError, ProtocolError, TransportError
from .acp_client import _Agents


class BufferLimitError(ProtocolError):
    """An event cannot fit the bounded unacknowledged ledger."""


class GatewayError(NexusError):
    """A non-success Gateway answer. ``code`` and ``remote_message`` come from the Gateway's
    ``{"error": {"code", "message"}}`` body when it has one, else ``None``."""

    def __init__(self, status_code: int, code: str | None = None, message: str | None = None):
        self.status_code = status_code
        self.code, self.remote_message = code, message
        if message:
            super().__init__(f"Gateway returned HTTP {status_code} ({code}): {message}; not retried")
        else:
            super().__init__(f"Gateway returned HTTP {status_code}; not retried")

    @classmethod
    def from_body(cls, status_code: int, body):
        """Build from a parsed error body; anything not shaped ``{"error": {...}}`` adds no detail."""
        error = body.get('error') if type(body) is dict else None
        if type(error) is dict:
            code, message = error.get('code'), error.get('message')
            return cls(status_code, code if type(code) is str else None, message if type(message) is str else None)
        return cls(status_code)


#: An error body is read only up to this many bytes for its code and message.
MAX_ERROR_BODY_BYTES = 64 * 1024


class StreamRemoteError(NexusError):
    def __init__(self, message: str):
        self.message = message
        super().__init__(f"Gateway stream.error: {message}")


class StreamGap(NexusError):
    def __init__(self, envelope: dict[str, Any]):
        self.envelope = copy.deepcopy(envelope)
        self.reason = envelope["event"]["reason"]
        self.cursor = envelope.get("cursor")
        self.epoch = envelope.get("epoch")
        super().__init__(f"Retained source gap: {self.reason}")


@dataclass(frozen=True)
class RetryPolicy:
    """Continuous capped backoff by default; optional finite reconnect budget."""

    max_attempts: int | None = None
    delay: float = 0.25

    def __post_init__(self):
        if self.max_attempts is not None and (
                type(self.max_attempts) is not int or not 0 <= self.max_attempts <= 100):
            raise ValueError("max_attempts must be None or an integer between 0 and 100")
        if type(self.delay) not in (int, float) or not 0 <= self.delay <= 60:
            raise ValueError("delay must be between 0 and 60 seconds")


@dataclass(frozen=True)
class StreamLimits:
    max_frame_bytes: int = 1024 * 1024
    max_unacked_items: int = 256
    max_unacked_bytes: int = 1024 * 1024

    def __post_init__(self):
        for name, maximum in (("max_frame_bytes", 16 * 1024 * 1024),
                              ("max_unacked_items", 65536),
                              ("max_unacked_bytes", 64 * 1024 * 1024)):
            value = getattr(self, name)
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be an integer between 1 and {maximum}")


@dataclass(frozen=True)
class StreamSource:
    version: int
    mode: str
    session_id: str
    daemon_boot_id: str
    descriptor: dict[str, Any] = field(repr=False)
    stream_id: str | None = None

    @property
    def epoch(self) -> str:
        return self.stream_id if self.stream_id is not None else self.daemon_boot_id


@dataclass(frozen=True)
class Delivery:
    """One canonical occurrence; ack is local delivery confirmation only."""

    cursor: str
    epoch: str
    event: dict[str, Any]
    source: StreamSource
    envelope: dict[str, Any]
    _acknowledge: Callable[[], None] = field(repr=False, compare=False)

    def ack(self) -> None:
        self._acknowledge()


def _json(value: str) -> Any:
    def pairs(items):
        result = {}
        for key, item in items:
            if key in result:
                raise ProtocolError("duplicate JSON object key")
            result[key] = item
        return result

    def constant(value):
        raise ProtocolError("non-finite JSON number")

    try:
        return json.loads(value, object_pairs_hook=pairs, parse_constant=constant)
    except (ValueError, RecursionError) as error:
        raise ProtocolError("malformed JSON frame") from error


def _cursor(value: str) -> tuple[int, str, int]:
    # Cursors remain opaque at the API boundary. Decoding only verifies source
    # and occurrence consistency; the received string is never regenerated.
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,4096}", value):
        raise ProtocolError("invalid opaque cursor")
    try:
        raw = base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)
        parsed = _json(raw.decode("utf-8"))
    except (ValueError, UnicodeError, binascii.Error) as error:
        raise ProtocolError("invalid cursor encoding") from error
    if not isinstance(parsed, dict) or type(parsed.get("v")) is not int or parsed["v"] not in (1, 2):
        raise ProtocolError("unsupported cursor version")
    version = parsed["v"]
    epoch = parsed.get("daemonBootId" if version == 1 else "streamId")
    number = parsed.get("id")
    if not isinstance(epoch, str) or not epoch or type(number) is not int or not 0 <= number <= 2**53 - 1:
        raise ProtocolError("invalid cursor occurrence")
    return version, epoch, number


async def _frames(response: httpx.Response, limit: int) -> AsyncIterator[Any]:
    """Incremental byte-bounded SSE, with strict UTF-8 and JSON frames."""
    line = bytearray()
    data: list[str] = []
    size = 0
    pending_cr = False

    def finish_line():
        nonlocal size
        try:
            decoded = line.decode("utf-8", errors="strict")
        except UnicodeError as error:
            raise ProtocolError("invalid UTF-8 SSE frame") from error
        line.clear()
        if not decoded:
            size = 0
            if data:
                value = _json("\n".join(data))
                data.clear()
                return True, value
            return False, None
        if not decoded.startswith(":"):
            name, separator, value = decoded.partition(":")
            if separator and value.startswith(" "):
                value = value[1:]
            if name == "data":
                data.append(value)
        return False, None

    async for chunk in response.aiter_bytes():
        for byte in chunk:
            if pending_cr and byte != 10:
                pending_cr = False
                emit, value = finish_line()
                if emit:
                    yield value
            size += 1
            if size > limit:
                raise ProtocolError("SSE frame exceeds max_frame_bytes")
            if byte == 13:
                pending_cr = True
            elif byte == 10:
                pending_cr = False
                emit, value = finish_line()
                if emit:
                    yield value
            else:
                line.append(byte)
    if pending_cr:
        emit, value = finish_line()
        if emit:
            yield value
    if line or data:
        raise ProtocolError("truncated SSE frame")


class Client:
    """A portable Gateway-only client. Injected HTTP clients remain caller-owned."""

    def __init__(self, gateway: str, token: str, http_client: httpx.AsyncClient | None = None,
                 *, transport: httpx.AsyncBaseTransport | None = None,
                 retry_policy: RetryPolicy | None = None, limits: StreamLimits | None = None,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        parsed = urlsplit(gateway)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname
                or parsed.username is not None or parsed.password is not None
                or "?" in gateway or "#" in gateway):
            raise ValueError("gateway requires HTTP(S) without credentials, query, or fragment")
        if not isinstance(token, str) or not token or any(c in token for c in "\r\n"):
            raise ValueError("a nonempty bearer token is required")
        if http_client is not None and transport is not None:
            raise ValueError("provide http_client or transport, not both")
        self._gateway = gateway.rstrip("/")
        self._token = token
        self._owns_http = http_client is None
        self._http = http_client if http_client is not None else httpx.AsyncClient(
            transport=transport, follow_redirects=False, timeout=httpx.Timeout(30, read=None))
        self.retry_policy = retry_policy or RetryPolicy()
        self.limits = limits or StreamLimits()
        self._sleep = sleep
        self._streams: set[EventStream] = set()
        self._acp_requests: set[asyncio.Task] = set()
        self._acp_channels = set()
        self._acp_connecting = set()
        self._acp_socket_cleanups = set()
        self._acp_handler_tasks = set()
        self._error_cleanups: set[asyncio.Task] = set()
        self._closed = False
        self.sessions = _Sessions(self)
        self.agents = _Agents(self)

    @property
    def bus(self):
        from .bus import Bus
        return Bus(self)

    async def __aenter__(self):
        if self._closed:
            raise RuntimeError("client is closed")
        return self

    async def __aexit__(self, *args):
        await self.close()

    async def close(self):
        if self._closed and not self._acp_channels and not self._acp_connecting and not self._acp_socket_cleanups and not self._error_cleanups:
            return
        self._closed = True
        connecting = tuple(self._acp_connecting)
        for task in connecting:
            task.cancel()
        if connecting:
            await asyncio.gather(*connecting, return_exceptions=True)
        channel_errors = []
        cleanups = tuple(self._acp_socket_cleanups)
        if cleanups:
            results = await asyncio.shield(asyncio.gather(*cleanups, return_exceptions=True))
            self._acp_socket_cleanups.difference_update(cleanups)
            channel_errors.extend(result for result in results if isinstance(result, BaseException))
        if self._acp_channels:
            results = await asyncio.gather(*(channel.close() for channel in tuple(self._acp_channels)), return_exceptions=True)
            channel_errors.extend(result for result in results if isinstance(result, BaseException))
        requests = tuple(self._acp_requests)
        for request in requests:
            request.cancel()
        if requests:
            await asyncio.gather(*requests, return_exceptions=True)
        cleanups = tuple(self._error_cleanups)
        for cleanup in cleanups:
            cleanup.cancel()
        if cleanups:
            await asyncio.gather(*cleanups, return_exceptions=True)
        for stream in tuple(self._streams):
            await stream.close()
        if self._owns_http:
            await self._http.aclose()
        if channel_errors:
            if len(channel_errors) > 1:
                from .acp_channel import AcpCloseError
                raise AcpCloseError(channel_errors)
            raise channel_errors[0]


class _Sessions:
    def __init__(self, client: Client):
        self._client = client

    def bind(self, agent_id: str, session_id: str) -> _Binding:
        for name, value in (("agent_id", agent_id), ("session_id", session_id)):
            if not isinstance(value, str) or not value.strip() or any(ord(c) < 32 for c in value):
                raise ValueError(f"{name} must be a nonempty exact identifier")
        return _Binding(self._client, agent_id, session_id)


class _Binding:
    def __init__(self, client: Client, agent_id: str, session_id: str):
        from .acp import SessionAcp
        from .history import SessionHistory, SessionRecording
        self.acp = SessionAcp(client, agent_id, session_id)
        self.events = _Events(client, agent_id, session_id)
        self.history = SessionHistory(client, agent_id, session_id)
        self.recording = SessionRecording(client, agent_id, session_id)


class _Events:
    def __init__(self, client: Client, agent_id: str, session_id: str):
        self._client, self._agent_id, self._session_id = client, agent_id, session_id

    def open(self, after: str | None = None) -> EventStream:
        return EventStream(self._client, self._agent_id, self._session_id, after)


@dataclass
class _Pending:
    cursor: str
    signature: str
    size: int
    acknowledged: bool = False


class EventStream:
    def __init__(self, client: Client, agent_id: str, session_id: str, after: str | None):
        if client._closed:
            raise RuntimeError("client is closed")
        self._client, self._agent_id, self._session_id = client, agent_id, session_id
        self._confirmed_cursor = after
        self._confirmed = _cursor(after) if after is not None else None
        self.source: StreamSource | None = None
        self._response: httpx.Response | None = None
        self._frames: AsyncIterator[Any] | None = None
        self._connection_source: StreamSource | None = None
        self._last_id = 0
        self._pending: OrderedDict[tuple[int, str, int], _Pending] = OrderedDict()
        # Confirmations can advance while the current replay is still behind.
        # Preserve exact payload proof until that connection passes the occurrence.
        self._confirmed_replay: dict[tuple[int, str, int], _Pending] = {}
        self._pending_bytes = 0
        self._capacity = asyncio.Event()
        self._active: asyncio.Task | None = None
        self._closed = False
        self._retries = 0
        self._retry_delay = min(30.0, client.retry_policy.delay)
        client._streams.add(self)

    @property
    def confirmed_cursor(self) -> str | None:
        """Read-only local checkpoint; only contiguous acknowledgements advance it."""
        return self._confirmed_cursor

    async def __aenter__(self):
        if self._closed:
            raise RuntimeError("stream is closed")
        return self

    async def __aexit__(self, *args):
        await self.close()

    def __aiter__(self):
        return self

    async def _drop_response(self):
        response, self._response = self._response, None
        frames, self._frames = self._frames, None
        self._connection_source = None
        self._pending_bytes -= sum(entry.size for entry in self._confirmed_replay.values())
        self._confirmed_replay.clear()
        if frames is not None:
            await frames.aclose()
        if response is not None:
            await response.aclose()

    async def close(self):
        self._closed = True
        self._capacity.set()
        active = self._active
        if active is not None and active is not asyncio.current_task():
            active.cancel()
            try:
                await active
            except asyncio.CancelledError:
                pass
        await self._drop_response()
        self._client._streams.discard(self)

    async def abort(self):
        await self.close()

    async def _connect(self):
        params = {"view": "nexus", "replay": "retained", "agentId": self._agent_id,
                  "expectedSessionId": self._session_id}
        if self.confirmed_cursor is not None:
            params["after"] = self.confirmed_cursor
        # Snapshot the request's resume point before awaiting connection; local
        # acknowledgements during that await may advance the public checkpoint.
        self._last_id = self._confirmed[2] if self._confirmed is not None else 0
        request = self._client._http.build_request("GET", self._client._gateway +
            "/api/v1/agent-sessions/" + quote(self._session_id, safe="") + "/events",
            params=params, headers={"Authorization": "Bearer " + self._client._token,
                                    "Accept": "text/event-stream"})
        # Gateway cookie auth has precedence over Bearer. Neither an injected
        # client's defaults/jar nor learned Set-Cookie may change selected identity.
        request.headers.pop("cookie", None)
        # Explicit per-request override also protects caller-owned clients that
        # normally follow redirects or have their own authentication policy.
        self._response = await self._client._http.send(request, stream=True,
                                                       follow_redirects=False, auth=None)
        response = self._response
        if response.status_code != 200:
            raise GatewayError(response.status_code)
        if (response.headers.get("x-nexus-agent-id") != self._agent_id
                or response.headers.get("x-nexus-session-id") != self._session_id):
            raise ProtocolError("Gateway exact binding headers mismatch")
        if response.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "text/event-stream":
            raise ProtocolError("Gateway response is not SSE")
        self._frames = _frames(response, self._client.limits.max_frame_bytes)

    async def _retry(self, error: BaseException):
        await self._drop_response()
        policy = self._client.retry_policy
        if policy.max_attempts is not None and self._retries >= policy.max_attempts:
            raise TransportError("retained stream reconnect budget exhausted") from error
        if policy.max_attempts is not None:
            # Preserve the explicitly requested finite budget and fixed delay.
            self._retries += 1
            delay = policy.delay
        else:
            # Store only the capped delay, not an ever-growing retry counter.
            delay = self._retry_delay
            self._retry_delay = min(30.0, delay * 2)
        await self._client._sleep(delay)

    def _source(self, value: dict[str, Any]):
        descriptor = value.get("value")
        if (self._connection_source is not None or not isinstance(descriptor, dict)
                or type(descriptor.get("version")) is not int or descriptor["version"] not in (1, 2)
                or descriptor.get("sessionId") != self._session_id
                or not isinstance(descriptor.get("daemonBootId"), str)
                or not descriptor["daemonBootId"]):
            raise ProtocolError("invalid or unsupported retained source descriptor")
        version, boot = descriptor["version"], descriptor["daemonBootId"]
        mode = "retained-agent" if version == 1 else "durable-agent"
        stream_id = descriptor.get("streamId") if version == 2 else None
        if descriptor.get("mode") != mode or (version == 2 and (
                not isinstance(stream_id, str) or not stream_id)):
            raise ProtocolError("invalid or unsupported retained source descriptor")
        epoch = stream_id if version == 2 else boot
        if ((self.source is not None and (self.source.version, self.source.epoch) != (version, epoch))
                or (self._confirmed is not None and self._confirmed[:2] != (version, epoch))):
            raise ProtocolError("retained source identity mismatch")
        proved = StreamSource(version, mode, self._session_id, boot, copy.deepcopy(value), stream_id)
        self.source = self._connection_source = proved

    def _ack(self, key: tuple[int, str, int], entry: _Pending):
        if self._pending.get(key) is not entry:
            return
        entry.acknowledged = True
        while self._pending:
            first_key, first = next(iter(self._pending.items()))
            if not first.acknowledged:
                break
            self._pending.pop(first_key)
            if first_key[2] > self._last_id:
                self._confirmed_replay[first_key] = first
            else:
                self._pending_bytes -= first.size
            self._confirmed_cursor = first.cursor
            self._confirmed = first_key
        self._capacity.set()

    def _delivery(self, value: dict[str, Any]) -> Delivery | None:
        source = self._connection_source
        update = value.get("event")
        if (source is None or not isinstance(update, dict) or update.get("type") != "agent.update"
                or update.get("sessionId") != self._session_id
                or not isinstance(update.get("kind"), str)
                or update.get("kind") not in {"text", "thinking", "tool_call", "plan", "commands", "user_input", "turn_end", "compaction"}
                or not isinstance(update.get("data"), dict)):
            raise ProtocolError("event is missing source proof or has unsupported schema")
        number = update["data"].get("streamEventId")
        if type(number) is not int or not 1 <= number <= 2**53 - 1:
            raise ProtocolError("streamEventId is not a positive safe integer")
        epoch = source.epoch
        key = _cursor(value.get("cursor"))
        if value.get("epoch") != epoch or key != (source.version, epoch, number):
            raise ProtocolError("event cursor/epoch/occurrence mismatch")
        if number < self._last_id:
            raise ProtocolError("event is before the connection cursor")
        self._last_id = number
        signature = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        if self._confirmed is not None and number <= self._confirmed[2]:
            proved = self._confirmed_replay.get(key)
            if proved is None:
                raise ProtocolError("confirmed replay has no retained occurrence proof")
            if proved.signature != signature:
                raise ProtocolError("same occurrence has changed canonical payload")
            self._confirmed_replay.pop(key)
            self._pending_bytes -= proved.size
            self._capacity.set()
            return None
        entry = self._pending.get(key)
        if entry is not None:
            if entry.signature != signature:
                raise ProtocolError("same occurrence has changed canonical payload")
        else:
            if len(self._pending) + len(self._confirmed_replay) >= self._client.limits.max_unacked_items:
                raise BufferLimitError("occurrence proof item capacity exceeded; no identity was evicted")
            size = len(signature.encode("utf-8"))
            if self._pending_bytes + size > self._client.limits.max_unacked_bytes:
                raise BufferLimitError("unacknowledged byte capacity exceeded; no identity was evicted")
            entry = _Pending(value["cursor"], signature, size)
            self._pending[key] = entry
            self._pending_bytes += size
            self._retry_delay = min(30.0, self._client.retry_policy.delay)
        return Delivery(value["cursor"], epoch, copy.deepcopy(update), source,
                        copy.deepcopy(value), lambda: self._ack(key, entry))

    async def __anext__(self) -> Delivery:
        if self._closed:
            raise StopAsyncIteration
        if self._active is not None:
            raise RuntimeError("concurrent iteration is not supported")
        # Own exactly the pending iteration, never the surrounding application
        # task: its finally block may itself need client.close() to finish first.
        pending = asyncio.create_task(self._read_next())
        self._active = pending
        try:
            return await pending
        except asyncio.CancelledError:
            # Also handles cancellation before the owned coroutine starts.
            await self.close()
            raise
        finally:
            if self._active is pending:
                self._active = None

    async def _read_next(self) -> Delivery:
        try:
            while not self._closed:
                while len(self._pending) >= self._client.limits.max_unacked_items:
                    self._capacity.clear()
                    await self._capacity.wait()
                    if self._closed:
                        raise StopAsyncIteration
                try:
                    if self._response is None:
                        await self._connect()
                    value = await anext(self._frames)
                except (StopAsyncIteration, httpx.TransportError) as error:
                    await self._retry(error)
                    continue
                except GatewayError as error:
                    if error.status_code not in (408, 429, 502, 503, 504):
                        raise
                    await self._retry(error)
                    continue
                if not isinstance(value, dict):
                    raise ProtocolError("SSE JSON frame must be an object")
                if value.get("type") == "stream.error":
                    message = value.get("message")
                    if not isinstance(message, str):
                        raise ProtocolError("invalid stream.error schema")
                    raise StreamRemoteError(message)
                update = value.get("event")
                if isinstance(update, dict) and update.get("type") == "resync":
                    if not isinstance(update.get("reason"), str) or not update["reason"]:
                        raise ProtocolError("invalid resync reason")
                    epoch = value.get("epoch")
                    if not isinstance(epoch, str) or not epoch:
                        raise ProtocolError("invalid resync epoch")
                    if _cursor(value.get("cursor"))[1] != epoch:
                        raise ProtocolError("resync cursor/epoch mismatch")
                    raise StreamGap(value)
                if value.get("type") == "CUSTOM" and value.get("name") == "nexus.recording.source":
                    self._source(value)
                    continue
                delivery = self._delivery(value)
                if delivery is not None:
                    return delivery
            raise StopAsyncIteration
        except BaseException:
            await self.close()
            raise
