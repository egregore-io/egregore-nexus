"""Lazy, pinned websockets adapter; no credential, proxy, or reconnect discovery.

The SDK's 32 MiB admission budget isn't RSS or a dependency-memory claim.
Separately, this adapter caps completed dependency payload staging at 32 MiB,
16 messages, and 1024 fragments, plus one <=16 MiB partially parsed frame.
Incoming callbacks are processed in <=64 KiB parser batches. No compression.
The single writer stages at most one <=16 MiB encoded WebSocket message.
"""
from __future__ import annotations

from collections import deque
import logging
import sys

from .errors import NexusError
from .acp_json import MAX_FRAME_BYTES


class AcpFeatureError(NexusError):
    pass


def connector():
    if sys.version_info < (3, 11):
        raise AcpFeatureError('ACP duplex requires Python 3.11 or later')
    try:
        import websockets
        from websockets.asyncio.client import ClientConnection, connect
        from websockets.frames import Frame, Opcode
    except ImportError:
        raise AcpFeatureError('install egregore-nexus-sdk[acp] for ACP duplex') from None
    if websockets.__version__ != '17.2':
        raise AcpFeatureError('ACP duplex requires the pinned websockets==17.2 extra')

    class BoundedConnection(ClientConnection):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._staged_bytes = self._staged_messages = self._staged_fragments = 0
            self._partial_bytes = self._partial_fragments = 0
            self._deliveries = deque()
            self._overflow = False

        def data_received(self, data):
            # Keep Protocol.events from staging an entire read's arbitrarily many tiny frames.
            for offset in range(0, len(data), 65536):
                if self._overflow:
                    return
                super().data_received(data[offset:offset + 65536])

        def process_event(self, event):
            if isinstance(event, Frame) and event.opcode in (Opcode.TEXT, Opcode.BINARY, Opcode.CONT):
                starts = event.opcode != Opcode.CONT
                if (self._staged_bytes + len(event.data) > 32 * 1024 * 1024
                        or self._staged_messages + int(starts) > 16
                        or self._staged_fragments >= 1024):
                    self._overflow = True
                    self.transport.abort()
                    return
                self._staged_bytes += len(event.data)
                self._staged_messages += int(starts)
                self._staged_fragments += 1
                self._partial_bytes += len(event.data)
                self._partial_fragments += 1
                if event.fin:
                    self._deliveries.append((self._partial_bytes, self._partial_fragments))
                    self._partial_bytes = self._partial_fragments = 0
            super().process_event(event)

        async def recv(self, decode=None):
            value = await super().recv(decode)
            size, fragments = self._deliveries.popleft()
            self._staged_bytes -= size
            self._staged_fragments -= fragments
            self._staged_messages -= 1
            return value

    class NoRedirect(connect):
        def process_redirect(self, exc):
            return exc

    return NoRedirect, BoundedConnection


async def open_socket(url, token, timeout):
    connect, connection = connector()
    return await connect(url, additional_headers={'Authorization': 'Bearer ' + token},
                         proxy=None, compression=None, open_timeout=timeout,
                         ping_interval=None, close_timeout=2, max_size=MAX_FRAME_BYTES,
                         max_queue=(1, 0), write_limit=65536, create_connection=connection)


async def open_authenticated_socket(url, auth, origin, timeout):
    """Explicit owner credentials only; no discovery, redirects, or cookie jar."""
    headers = {}
    if auth.bearer is not None:
        headers['Authorization'] = 'Bearer ' + auth.bearer
    protocols = ['nexus-acp-v1']
    if auth.human_cookie is not None:
        headers['Cookie'] = 'nexus_human=' + auth.human_cookie + '; nexus_csrf=' + auth.csrf
        protocols.append('nexus-csrf.' + auth.csrf)
    connect, connection = connector()
    # websockets DEBUG otherwise logs the full Cookie/Authorization/protocol
    # headers and native payloads. A private disabled logger cannot inherit a
    # caller's enabled global dependency logger or handlers.
    logger = logging.Logger('nexus.acp.transport', level=logging.CRITICAL + 1)
    logger.disabled = True
    logger.propagate = False
    return await connect(url, additional_headers=headers, origin=origin, subprotocols=protocols,
                         logger=logger,
                         proxy=None, compression=None, open_timeout=timeout,
                         ping_interval=None, close_timeout=2, max_size=MAX_FRAME_BYTES,
                         max_queue=(1, 0), write_limit=65536, create_connection=connection)
