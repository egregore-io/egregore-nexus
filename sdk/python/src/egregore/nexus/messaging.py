"""Typed bus calls through the Gateway REST API: send, read, history, threads, membership, presence.

Shapes only. Every call is one HTTP request with the caller's bearer token; nothing is
retried, cached or reordered. A send that times out may still have been accepted: pass an
``idempotency_key`` when the caller intends to retry it.

Response shapes follow ``/api/v1`` exactly (see ``sdk/fixtures/messaging.v1.json``):
history, thread and member listings are JSON arrays; a thread roster is an object;
membership and thread commands return whatever the Gateway acknowledges (usually ``None``).
"""
from __future__ import annotations

import asyncio
from typing import Any
from urllib.parse import quote

import httpx

from .reader import GatewayError, ProtocolError, TransportError, _json

MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_WAIT_MS = 30_000
_DEADLINE_S = 35
_OK = (200, 201, 202)


def _name(value: Any, what: str) -> str:
    if type(value) is not str or not value.strip() or len(value.encode('utf-8')) > 4096 or any(ord(c) < 32 for c in value):
        raise ValueError(f'{what} must be a nonempty bounded string')
    return value


def _cursor(value: Any, what: str) -> str:
    if type(value) is int and value >= 0:
        return str(value)
    if type(value) is str and value and not any(ord(c) < 32 for c in value):
        return value
    raise ValueError(f'{what} must be a nonnegative integer or a nonempty cursor string')


def _segment(value: Any, what: str) -> str:
    return quote(_name(value, what), safe='')


class Messaging:
    """The broker side of Nexus for one Gateway caller.

    Construct with a ``Client``, or with a zero-argument callable returning one (how
    ``Nexus.messaging`` defers configuration until the first call).
    """

    def __init__(self, client: Any):
        self._source = client

    def _client(self):
        source = self._source
        return source() if callable(source) else source

    async def _request(self, method: str, path: str, *, params: dict | None = None, body: dict | None = None) -> Any:
        client = self._client()
        if client._closed:
            raise RuntimeError('client is closed')
        # Enrolled like ACP requests, so Client.close() cancels calls in flight.
        task = asyncio.create_task(self._http(client, method, path, params, body))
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
    async def _http(client, method, path, params, body):
        headers = {'Authorization': 'Bearer ' + client._token, 'Accept': 'application/json'}
        request = client._http.build_request(
            method, client._gateway + '/api/v1' + path, params=params or None, headers=headers,
            **({} if body is None else {'json': body}), timeout=httpx.Timeout(_DEADLINE_S))
        request.headers.pop('cookie', None)
        response = None
        try:
            response = await client._http.send(request, stream=True, follow_redirects=False, auth=None)
            if response.status_code not in _OK:
                raise GatewayError(response.status_code)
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

    # --- send -----------------------------------------------------------------------------

    async def _send(self, to: dict, body: Any, summary, mention, idempotency_key) -> dict:
        if type(body) is not str or not body.strip():
            raise ValueError('body must be a nonempty string')
        request: dict = {'to': to, 'body': body}
        if summary is not None:
            if type(summary) is not str:
                raise ValueError('summary must be a string')
            request['summary'] = summary
        if mention is not None:
            if type(mention) not in (list, tuple) or any(type(item) is not str or not item for item in mention):
                raise ValueError('mention must be a list of nonempty strings')
            request['mention'] = list(mention)
        if idempotency_key is not None:
            request['idempotencyKey'] = _name(idempotency_key, 'idempotency_key')
        ack = self._object(await self._request('POST', '/messages', body=request), 'messageId', str)
        if not ack['messageId']:
            raise ProtocolError('unexpected Gateway response shape')
        return ack

    async def post(self, thread: str, body: str, *, summary=None, mention=None, idempotency_key=None) -> dict:
        """Post to a thread. Returns ``{'messageId': ...}``; Nexus expands the recipients."""
        return await self._send({'verb': 'post', 'thread': _name(thread, 'thread')}, body, summary, mention, idempotency_key)

    async def dm(self, name: str, body: str, *, summary=None, mention=None, idempotency_key=None) -> dict:
        """Direct-message one member by current name."""
        return await self._send({'verb': 'dm', 'name': _name(name, 'name')}, body, summary, mention, idempotency_key)

    async def dm_by_id(self, agent_id: str, body: str, *, summary=None, mention=None, idempotency_key=None) -> dict:
        """Direct-message one agent by its stable ``a_*`` id, which survives renames."""
        return await self._send({'verb': 'dm', 'agentId': _name(agent_id, 'agent_id')}, body, summary, mention, idempotency_key)

    async def publish(self, topic: str, body: str, *, summary=None, mention=None, idempotency_key=None) -> dict:
        """Publish to a topic."""
        return await self._send({'verb': 'publish', 'topic': _name(topic, 'topic')}, body, summary, mention, idempotency_key)

    async def reply(self, body: str, *, summary=None, mention=None, idempotency_key=None) -> dict:
        """Reply into the caller's current conversation; the Gateway refuses it when there is none."""
        return await self._send({'verb': 'reply'}, body, summary, mention, idempotency_key)

    # --- read -----------------------------------------------------------------------------

    async def read(self, message_id: str) -> dict:
        """One full message by id."""
        return self._object(await self._request('GET', '/messages/' + _segment(message_id, 'message_id')))

    async def _history(self, path, limit, before, after, after_rowid, wait_ms) -> list:
        params: dict = {}
        if limit is not None:
            if type(limit) is not int or limit < 1:
                raise ValueError('limit must be a positive integer')
            params['limit'] = str(limit)
        if before is not None and after is not None:
            raise ValueError('give before (backward) or after (forward), not both')
        if after_rowid is not None and after is None:
            raise ValueError('after_rowid requires after')
        if wait_ms is not None and after is None:
            raise ValueError('wait_ms requires after')
        if before is not None:
            params['before'] = _cursor(before, 'before')
        if after is not None:
            params['after'] = _cursor(after, 'after')
        if after_rowid is not None:
            if type(after_rowid) is not int or after_rowid < 0:
                raise ValueError('after_rowid must be a nonnegative integer')
            params['afterRowid'] = str(after_rowid)
        if wait_ms is not None:
            if type(wait_ms) is not int or not 0 <= wait_ms <= MAX_WAIT_MS:
                raise ValueError(f'wait_ms must be an integer from 0 to {MAX_WAIT_MS}')
            params['waitMs'] = str(wait_ms)
        return self._list(await self._request('GET', path, params=params))

    async def thread_history(self, thread: str, *, limit=None, before=None, after=None, after_rowid=None, wait_ms=None) -> list:
        """A thread's messages: the newest page, a page ``before`` a cursor, or the page ``after`` one.

        ``wait_ms`` (with ``after``) long-polls up to 30 s for the next message. ``after_rowid``
        breaks ties between messages with the same timestamp. Both are passed through as given;
        a Gateway read path that does not support one ignores it.
        """
        return await self._history('/threads/' + _segment(thread, 'thread') + '/history',
                                   limit, before, after, after_rowid, wait_ms)

    async def dm_history(self, name: str, *, limit=None, before=None, after=None, after_rowid=None, wait_ms=None) -> list:
        """The caller's DM history with one member, paged like ``thread_history``."""
        return await self._history('/dms/' + _segment(name, 'name') + '/history',
                                   limit, before, after, after_rowid, wait_ms)

    # --- threads and membership -------------------------------------------------------------

    async def threads(self) -> list:
        """Every thread the caller can see (DM threads excluded)."""
        return self._list(await self._request('GET', '/threads'))

    async def create_thread(self, name: str, *, members=None) -> Any:
        body: dict = {'name': _name(name, 'name')}
        if members is not None:
            if type(members) not in (list, tuple):
                raise ValueError('members must be a list of names')
            body['members'] = [_name(member, 'member') for member in members]
        return await self._request('POST', '/threads', body=body)

    async def thread_members(self, thread: str) -> dict:
        """``{'threadId': ..., 'name': ..., 'members': [...]}``."""
        return self._object(await self._request('GET', '/threads/' + _segment(thread, 'thread') + '/members'), 'members', list)

    async def add_member(self, thread: str, member: str) -> Any:
        """Add one member; Nexus backfills the thread's earlier posts to them."""
        return await self._request('POST', '/threads/' + _segment(thread, 'thread') + '/members',
                                   body={'member': _name(member, 'member')})

    async def remove_member(self, thread: str, member: str) -> Any:
        return await self._request('DELETE', '/threads/' + _segment(thread, 'thread') + '/members/' + _segment(member, 'member'))

    async def join(self, thread: str) -> Any:
        """Join as the caller."""
        return await self._request('POST', '/threads/' + _segment(thread, 'thread') + '/join', body={})

    async def leave(self, thread: str) -> Any:
        return await self._request('POST', '/threads/' + _segment(thread, 'thread') + '/leave', body={})

    # --- presence ---------------------------------------------------------------------------

    async def members(self, *, include_offline: bool = False) -> list:
        """The member directory with presence. Offline members are hidden unless asked for."""
        if type(include_offline) is not bool:
            raise ValueError('include_offline must be a bool')
        return self._list(await self._request('GET', '/members', params={'includeOffline': 'true'} if include_offline else None))

    async def whoami(self) -> dict:
        """The caller's own identity as the Gateway sees it."""
        return self._object(await self._request('GET', '/whoami'))
