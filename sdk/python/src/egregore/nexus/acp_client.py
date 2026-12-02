"""Explicit, loop-confined ACP-only authentication and lifetime ownership.

No HTTP client, ambient identity, reconnect, or replacement target. Revocation
is a synchronous fence, not a way to retract already disclosed application data.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import ipaddress
import re
from urllib.parse import urlsplit

_BEARER = re.compile(r'[A-Za-z0-9._~+/\-]+=*\Z')
_TOKEN = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z\-]+\Z")
_LABEL = re.compile(r'[a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?\Z')


def _credential(value, pattern=None):
    if type(value) is not str or not 1 <= len(value) <= 8192:
        raise ValueError('invalid explicit ACP authentication')
    if pattern is not None and not pattern.fullmatch(value):
        raise ValueError('invalid explicit ACP authentication')
    return value


@dataclass(frozen=True, slots=True, kw_only=True)
class AcpAuth:
    """Immutable explicit credentials; repr/str never include their values.

    None means absent. Each provided value is bounded to 8192 ASCII characters.
    A malformed or partial family is an error even beside another valid family.
    """
    bearer: str | None = field(default=None, repr=False)
    human_cookie: str | None = field(default=None, repr=False)
    csrf: str | None = field(default=None, repr=False)

    def __post_init__(self):
        if self.bearer is not None:
            _credential(self.bearer, _BEARER)
        if self.human_cookie is not None or self.csrf is not None:
            _credential(self.human_cookie)
            _credential(self.csrf, _TOKEN)
            # RFC 6265 cookie-octet: no quoting, separators, backslash, whitespace,
            # control characters, or non-ASCII. Emit exactly two named cookies.
            if any(not (ord(c) == 0x21 or 0x23 <= ord(c) <= 0x2b
                        or 0x2d <= ord(c) <= 0x3a or 0x3c <= ord(c) <= 0x5b
                        or 0x5d <= ord(c) <= 0x7e) for c in self.human_cookie):
                raise ValueError('invalid explicit ACP authentication')
            # CSRF is both a cookie value and one WebSocket protocol token.
            if any(c in self.csrf for c in ',;"\\'):
                raise ValueError('invalid explicit ACP authentication')
        if self.bearer is None and self.human_cookie is None:
            raise ValueError('explicit ACP authentication is required')


def _origin(gateway):
    error = 'ACP gateway must be a canonical root HTTP(S) origin'
    if (type(gateway) is not str or not gateway or len(gateway) > 2048
            or any(ord(c) <= 32 or ord(c) >= 127 for c in gateway)
            or any(c in gateway for c in '\\?#%')):
        raise ValueError(error)
    try:
        parts = urlsplit(gateway)
        host, port = parts.hostname, parts.port
        if (parts.scheme not in ('http', 'https') or not host or parts.username is not None
                or parts.password is not None or parts.path not in ('', '/')):
            raise ValueError(error)
        if ':' in host:
            authority = '[' + ipaddress.IPv6Address(host).compressed + ']'
        else:
            if len(host) > 253 or not all(_LABEL.fullmatch(label) for label in host.split('.')):
                raise ValueError(error)
            last = host.rsplit('.', 1)[-1]
            if last.isdigit() or re.fullmatch(r'0x[0-9a-f]+', last):
                host = str(ipaddress.IPv4Address(host))
            authority = host
        if port is not None:
            if not 1 <= port <= 65535:
                raise ValueError(error)
            if port != (443 if parts.scheme == 'https' else 80):
                authority += ':' + str(port)
        origin = parts.scheme + '://' + authority
        if gateway not in (origin, origin + '/'):
            raise ValueError(error)
        return origin
    except (ValueError, UnicodeError):
        raise ValueError(error) from None


def _identifier(value, name):
    if (type(value) is not str or not value.strip() or len(value.encode('utf-8')) > 4096
            or any(ord(c) < 32 for c in value)):
        raise ValueError(f'{name} must be a nonempty bounded identifier')
    return value


class _Agents:
    def __init__(self, client):
        self._client = client

    def bind(self, agent_id: str, expected_session_id: str):
        from .acp_channel import AgentAcp
        class Binding:
            pass
        binding = Binding()
        binding.acp = AgentAcp(self._client, _identifier(agent_id, 'agent_id'),
                               _identifier(expected_session_id, 'expected_session_id'))
        return binding


class AcpClient:
    """ACP-only owner with immutable explicit identity and exact target lenses.

    Use on one event loop (not thread-safe). ``revoke`` also works before there
    is a loop; no task is needed until an acquisition actually owns resources.
    """
    def __init__(self, gateway: str, *, auth: AcpAuth):
        if type(auth) is not AcpAuth:
            raise TypeError('auth must be an AcpAuth value')
        self._gateway = _origin(gateway)
        self._auth = auth
        self._closed = False
        self._loop = None
        self._revoked = asyncio.Event()
        self._close_task = None
        self._join_task = None
        self._acp_connections = set()
        self._acp_channels = set()
        self._acp_connecting = set()
        self._acp_socket_cleanups = set()
        self._acp_handler_tasks = set()
        self.agents = _Agents(self)

    @property
    def auth(self) -> AcpAuth:
        return self._auth

    @property
    def gateway(self) -> str:
        return self._gateway

    def _register_acp_connection(self, connection):
        from .acp_channel import AcpClosedError
        if self._closed:
            raise AcpClosedError()
        self._check_loop()
        # A joinable reservation precedes task creation/publication. Eager or
        # reentrant task factories may revoke while connection.task is still None.
        connection._completion = asyncio.get_running_loop().create_future()
        self._acp_connections.add(connection)

    def _check_loop(self):
        loop = asyncio.get_running_loop()
        if self._loop is not None and self._loop is not loop:
            raise RuntimeError('ACP owner belongs to another event loop')
        self._loop = loop

    async def _open_acp_socket(self, url, timeout):
        from .acp_transport import open_authenticated_socket
        return await open_authenticated_socket(url, self._auth, self._gateway, timeout)

    def _start_cleanup(self, *, retry=False):
        if self._close_task is None or (retry and self._close_task.done()):
            self._close_task = asyncio.create_task(self._finish_close(), name='nexus-acp-owner-close')
            self._close_task.add_done_callback(lambda done: None if done.cancelled() else done.exception())

    async def _finish_close(self):
        # Fence precedes this task. Acquisitions cannot publish new unowned work;
        # a late socket is registered/closed by _Connection even after cancellation.
        if self._acp_connections:
            await asyncio.gather(*(connection._completion for connection in tuple(self._acp_connections)))
        if self._acp_connecting:
            await asyncio.gather(*tuple(self._acp_connecting), return_exceptions=True)
        errors = []
        if self._acp_socket_cleanups:
            cleanups = tuple(self._acp_socket_cleanups)
            results = await asyncio.gather(*cleanups, return_exceptions=True)
            self._acp_socket_cleanups.difference_update(cleanups)
            errors.extend(result for result in results if isinstance(result, BaseException))
        if self._acp_channels:
            results = await asyncio.gather(*(channel.close() for channel in tuple(self._acp_channels)), return_exceptions=True)
            errors.extend(result for result in results if isinstance(result, BaseException))
        from .acp_channel import AcpIncompleteCloseError
        remaining = sum(not task.done() for task in self._acp_handler_tasks)
        if remaining and not any(isinstance(error, AcpIncompleteCloseError) for error in errors):
            errors.append(AcpIncompleteCloseError(remaining))
        return errors

    @staticmethod
    def _raise_errors(errors):
        if errors:
            from .acp_channel import AcpCloseError
            if len(errors) == 1:
                raise errors[0]
            raise AcpCloseError(errors)

    async def close(self) -> None:
        self._check_loop()
        self.revoke()
        self._start_cleanup(retry=bool(self._acp_channels))
        self._raise_errors(await asyncio.shield(self._close_task))
        if self._join_task is not None:
            await asyncio.shield(self._join_task)

    async def wait_closed(self) -> None:
        self._check_loop()
        if self._join_task is None:
            # One registered join survives any number of cancelled public waiters.
            self._join_task = asyncio.create_task(self._join_closed(), name='nexus-acp-owner-join')
            self._join_task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        await asyncio.shield(self._join_task)

    async def _join_closed(self):
        await self._revoked.wait()
        if self._close_task is None:
            self._start_cleanup()
        errors = await asyncio.shield(self._close_task)
        from .acp_channel import AcpIncompleteCloseError
        if self._acp_channels:
            results = await asyncio.shield(asyncio.gather(*(channel.wait_closed() for channel in tuple(self._acp_channels)), return_exceptions=True))
            errors.extend(result for result in results if isinstance(result, BaseException))
        if self._acp_handler_tasks:
            await asyncio.gather(*tuple(self._acp_handler_tasks), return_exceptions=True)
        errors[:] = [error for error in errors if not isinstance(error, AcpIncompleteCloseError)]
        self._raise_errors(errors)

    def revoke(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._revoked.set()
        for channel in tuple(self._acp_channels):
            channel._start_close()
        for connection in tuple(self._acp_connections):
            if connection.task is not None:
                connection.task.cancel()
        if self._loop is not None:
            self._start_cleanup()

    async def __aenter__(self):
        from .acp_channel import AcpClosedError
        if self._closed:
            raise AcpClosedError()
        return self

    async def __aexit__(self, *args):
        await self.close()
