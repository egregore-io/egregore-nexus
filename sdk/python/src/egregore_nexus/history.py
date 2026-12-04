"""Exact-session, bounded Gateway history and recording-health reads.

Stored evidence is opaque JSON to the SDK. Storage, assembly and projection
policies belong to the optional integration, never this portable transport.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx

from .reader import GatewayError, ProtocolError, TransportError, _json

MAX_PAGE_BYTES = 8 * 1024 * 1024


class SessionReadResource:
    def __init__(self, client: Any, agent_id: str, session_id: str):
        self._client, self._agent_id, self._session_id = client, agent_id, session_id

    async def _get(self, resource: str, params: dict) -> dict:
        client = self._client
        if client._closed:
            raise RuntimeError('client is closed')
        request = client._http.build_request('GET', client._gateway + '/api/v1/agent-sessions/'
            + quote(self._session_id, safe='') + '/' + resource,
            params={'agentId': self._agent_id, 'expectedSessionId': self._session_id, **params},
            headers={'Authorization': 'Bearer ' + client._token, 'Accept': 'application/json'},
            timeout=httpx.Timeout(40))
        request.headers.pop('cookie', None)
        response = None
        try:
            response = await client._http.send(request, stream=True, follow_redirects=False, auth=None)
            if response.status_code != 200:
                raise GatewayError(response.status_code)
            if (response.headers.get('x-nexus-agent-id') != self._agent_id
                    or response.headers.get('x-nexus-session-id') != self._session_id):
                raise ProtocolError('Gateway exact binding headers mismatch')
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                if len(raw) + len(chunk) > MAX_PAGE_BYTES:
                    raise ProtocolError('Gateway history response exceeds byte limit')
                raw.extend(chunk)
            try:
                value = _json(raw.decode('utf-8'))
            except UnicodeError as error:
                raise ProtocolError('Gateway history response is not UTF-8') from error
            if (type(value) is not dict or type(value.get('version')) is not int or value['version'] != 1
                    or type(value.get('binding')) is not dict
                    or value['binding'].get('agentId') != self._agent_id
                    or value['binding'].get('sessionId') != self._session_id
                    or value['binding'].get('gateway') != client._gateway):
                raise ProtocolError('Gateway history source binding mismatch')
            return value
        except httpx.TransportError as error:
            raise TransportError('Gateway history request failed') from error
        finally:
            if response is not None:
                await response.aclose()


class SessionHistory(SessionReadResource):
    async def page(self, *, cursor: str | None = None, direction: str = 'before', limit: int = 80) -> dict:
        if type(limit) is not int or not 1 <= limit <= 200 or direction not in ('before', 'after'):
            raise ValueError('history requires direction before/after and integer limit 1..200')
        if cursor is not None and (type(cursor) is not str or not 0 < len(cursor) <= 4096):
            raise ValueError('history cursor must be a bounded opaque string')
        params = {'direction': direction, 'limit': str(limit)}
        if cursor is not None:
            params['cursor'] = cursor
        return await self._get('history', params)


class SessionRecording(SessionReadResource):
    async def status(self) -> dict:
        return await self._get('recording', {})
