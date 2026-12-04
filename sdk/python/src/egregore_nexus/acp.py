"""Opinionated exact-session access to native ACP configuration through Gateway.

Native options remain ordinary ACP JSON, not an SDK-maintained provider catalog.
Mutations are sent once. A timeout/cancellation does not prove native rejection.
"""
from __future__ import annotations

import asyncio
from typing import Any
from urllib.parse import quote
from uuid import uuid4

import httpx

from .reader import GatewayError, NexusError, ProtocolError, TransportError, _json
from .acp_client import _identifier

MAX_CONFIG_BYTES = 8 * 1024 * 1024


class AcpError(NexusError):
    def __init__(self, code: int, message: str, data: Any = None):
        self.code, self.message, self.data = code, message, data
        super().__init__(f'ACP returned error {code}: {message}')


class SessionAcp:
    def __init__(self, client: Any, agent_id: str, session_id: str):
        self._client, self._agent_id, self._session_id = client, agent_id, session_id

    async def _exchange(self, route: str, body: dict | None = None) -> Any:
        client = self._client
        if client._closed:
            raise RuntimeError('client is closed')
        task = asyncio.create_task(self._exchange_http(route, body))
        client._acp_requests.add(task)
        try:
            # Whole-exchange deadline, not only httpx's per-chunk inactivity timer.
            return await asyncio.wait_for(task, timeout=35)
        except TimeoutError as error:
            raise TransportError('ACP deadline exceeded; mutation outcome may be unknown; not retried') from error
        finally:
            client._acp_requests.discard(task)

    async def _exchange_http(self, route: str, body: dict | None) -> Any:
        client = self._client
        request = client._http.build_request('GET' if body is None else 'POST',
            client._gateway + '/api/v1/sessions/' + quote(self._session_id, safe='') + '/' + route,
            params={'agentId': self._agent_id, 'expectedSessionId': self._session_id},
            headers={'Authorization': 'Bearer ' + client._token, 'Accept': 'application/json'},
            **({} if body is None else {'json': body}), timeout=httpx.Timeout(35))
        request.headers.pop('cookie', None)
        response = None
        try:
            response = await client._http.send(request, stream=True, follow_redirects=False, auth=None)
            if response.status_code not in (200, 204):
                raise GatewayError(response.status_code)
            if (response.headers.get('x-nexus-agent-id') != self._agent_id
                    or response.headers.get('x-nexus-session-id') != self._session_id):
                raise ProtocolError('ACP exact binding headers mismatch')
            if response.status_code == 204:
                if body is None or 'id' in body or body.get('method') != 'session/cancel':
                    raise ProtocolError('unexpected ACP notification response')
                return None
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                if len(raw) + len(chunk) > MAX_CONFIG_BYTES:
                    raise ProtocolError('ACP response exceeds byte limit')
                raw.extend(chunk)
            try:
                return _json(raw.decode('utf-8'))
            except UnicodeError as error:
                raise ProtocolError('ACP response is not UTF-8') from error
        except httpx.TransportError as error:
            raise TransportError('ACP transport failed; mutation outcome may be unknown; not retried') from error
        finally:
            if response is not None:
                await response.aclose()

    def _bound_state(self, value: Any) -> dict:
        if (type(value) is not dict or type(value.get('version')) is not int or value['version'] != 1
                or type(value.get('binding')) is not dict
                or value['binding'].get('agentId') != self._agent_id
                or value['binding'].get('sessionId') != self._session_id
                or type(value['binding'].get('runtimeId')) is not str or not value['binding']['runtimeId']):
            raise ProtocolError('ACP state source binding mismatch')
        return value

    async def state(self) -> dict:
        """Current complete native configuration, capabilities and exact binding; no warm."""
        value = self._bound_state(await self._exchange('config'))
        if (value.get('backend') not in ('acp', 'headed', 'unsupported')
                or type(value.get('revision')) is not int or not 0 <= value['revision'] <= 9007199254740991
                or type(value.get('methods')) is not list or any(type(method) is not str for method in value['methods'])
                or 'initialize' not in value or (value['initialize'] is not None and type(value['initialize']) is not dict)
                or 'session' not in value or (value['session'] is not None and
                    (type(value['session']) is not dict or type(value['session'].get('sessionId')) is not str or not value['session']['sessionId']))):
            raise ProtocolError('invalid ACP configuration envelope')
        return value

    async def models(self) -> dict:
        """Optional model-category projection; raw generic configOptions remain included."""
        return self._bound_state(await self._exchange('models'))

    async def _call(self, method: str, params: dict, *, notification: bool = False) -> Any:
        request = {'jsonrpc': '2.0', 'method': method, 'params': params}
        if not notification:
            request['id'] = 'sdk_' + uuid4().hex
        value = await self._exchange('acp', request)
        if notification and value is None:
            return None
        if (type(value) is not dict or value.get('jsonrpc') != '2.0'
                or value.get('id') != request.get('id')
                or ('result' in value) == ('error' in value)):
            raise ProtocolError('ACP result envelope mismatch')
        if 'error' in value:
            error = value['error']
            if type(error) is not dict or type(error.get('code')) is not int or type(error.get('message')) is not str:
                raise ProtocolError('invalid ACP error')
            raise AcpError(error['code'], error['message'], error.get('data'))
        if notification:
            raise ProtocolError('ACP notification unexpectedly returned a result')
        return value['result']

    async def initialize(self) -> dict:
        """Negotiate this bound configuration façade, not a second native connection."""
        return await self._call('initialize', {'protocolVersion': 1, 'clientCapabilities': {}})

    async def set_config_option(self, config_id: str, value: str | bool) -> dict:
        """Set an offered ID or explicit bool; Core certifies native capability/state."""
        params = {'sessionId': self._session_id, 'configId': _identifier(config_id, 'config_id')}
        params.update({'type': 'boolean', 'value': value} if type(value) is bool
                      else {'value': _identifier(value, 'value')})
        result = await self._call('session/set_config_option', params)
        if type(result) is not dict or type(result.get('configOptions')) is not list:
            raise ProtocolError('ACP setter did not return complete configOptions')
        return result

    async def set_mode(self, mode_id: str) -> dict:
        return await self._call('session/set_mode', {'sessionId': self._session_id, 'modeId': _identifier(mode_id, 'mode_id')})

    async def cancel(self) -> None:
        await self._call('session/cancel', {'sessionId': self._session_id}, notification=True)
