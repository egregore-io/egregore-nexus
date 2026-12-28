"""Identities and routes: who exists, which one a name means, and sending to exactly that one.

This module needs only the standard library. ``bind_identities(request)`` takes a coroutine
function that performs one authenticated Gateway request; ``Nexus`` binds the same code to its own
requests.

A route is a plain JSON dict ``{'id', 'kind', 'name', 'node': {'id', 'name', 'local'}}``. Keep it
whole, store it if you like, and hand it back to ``send``: the ID decides, so a rename in between
changes nothing.
"""
from __future__ import annotations

import re
from typing import Any, AsyncIterator, Awaitable, Callable, NamedTuple

from .errors import NexusError

IDENTITY_KINDS = ('person', 'agent', 'thread', 'group', 'topic')
_SUBJECT_ERRORS = ('operator_identity_missing', 'operator_identity_ambiguous',
                   'caller_identity_missing', 'caller_identity_ambiguous')
#: Needs no quoting in sh, cmd or PowerShell and cannot be read as an option.
_PLAIN_ARGUMENT = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_.-]*')


class IdentityError(NexusError):
    """``code`` is operator_identity_missing, operator_identity_ambiguous, caller_identity_missing,
    caller_identity_ambiguous, unsupported or bad_response."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _required(value: Any, what: str) -> str:
    if type(value) is not str or not value.strip() or len(value) > 256 or any(ord(c) < 32 for c in value):
        raise ValueError(f'{what} must be a nonempty string of at most 256 characters')
    return value


def _kind(kind: Any) -> str:
    if kind not in IDENTITY_KINDS:
        raise ValueError(f'kind must be one of {", ".join(IDENTITY_KINDS)}')
    return kind


def _node(node: Any) -> str:
    """A computer: its ID or label here, or the ``node`` of a route."""
    return _required(node.get('id') if type(node) is dict else node, 'node')


def _text(value: Any) -> bool:
    return type(value) is str and value != ''


def _is_route(value: Any) -> bool:
    if type(value) is not dict or not _text(value.get('id')) or not _text(value.get('name')):
        return False
    node = value.get('node')
    if value.get('kind') not in IDENTITY_KINDS or type(node) is not dict:
        return False
    if not _text(node.get('name')) or type(node.get('local')) is not bool:
        return False
    return node['local'] if node.get('id') is None else _text(node['id'])


def _route(value: Any, what: str = 'route') -> dict:
    if not _is_route(value):
        raise ValueError(f'{what} must be a route from identities.resolve, who_am_i, operator or list')
    return value


def _routes(value: Any) -> bool:
    return type(value) is list and all(_is_route(item) for item in value)


def _answer(value: Any, check: Callable[[dict], bool]) -> dict:
    if type(value) is not dict or type(value.get('notChecked')) is not list or not check(value):
        raise IdentityError('bad_response', 'unexpected Gateway response shape')
    return value


def _is_resolution(value: dict) -> bool:
    status = value.get('status')
    if status == 'found':
        return _is_route(value.get('route'))
    if status == 'ambiguous':
        return bool(value.get('choices')) and _routes(value['choices'])
    return status == 'not_found'


class Identities:
    """The identity directory for one Gateway caller. Obtain it as ``nexus.identities``."""

    def __init__(self, request: Callable[..., Awaitable[Any]]):
        if not callable(request):
            raise ValueError('Identities requires a Gateway request function')
        self._request = request

    @staticmethod
    def _query(kind, node, **query) -> dict:
        if kind is not None:
            query['kind'] = _kind(kind)
        if node is not None:
            query['node'] = _node(node)
        return query

    async def list(self, *, kind: str | None = None, node: Any = None) -> list[dict]:
        """Every identity the caller may see, here and as last shared by linked computers."""
        value = await self._request('GET', '/identities', query=self._query(kind, node))
        return _answer(value, lambda found: _routes(found.get('identities')))['identities']

    async def __aiter__(self) -> AsyncIterator[dict]:
        for route in await self.list():
            yield route

    async def resolve(self, name: str | None = None, *, id: str | None = None, kind: str | None = None,
                      node: Any = None) -> dict:
        """What a name (``review``, ``review@computer``) or an exact ``id`` stands for.

        ``{'status': 'found', 'route', 'notChecked'}``, ``{'status': 'ambiguous', 'choices',
        'notChecked'}`` or ``{'status': 'not_found', 'notChecked'}``. ``notChecked`` lists linked
        computers that could not answer; only when it is empty is "not found" certain. An ID is
        never looked up as a name.
        """
        if (name is None) == (id is None):
            raise ValueError('give a name or id=..., not both')
        given = {'name': _required(name, 'name')} if id is None else {'id': _required(id, 'id')}
        value = await self._request('GET', '/identities/resolve', query=self._query(kind, node, **given))
        return _answer(value, _is_resolution)

    async def _subject(self, subject: str) -> dict:
        try:
            value = await self._request('GET', '/identities/resolve', query={'subject': subject})
        except Exception as error:
            code = getattr(error, 'code', None)
            if code not in _SUBJECT_ERRORS:
                raise
            raise IdentityError(code, str(error)) from error
        return _answer(value, lambda found: _is_route(found.get('route')))['route']

    async def who_am_i(self) -> dict:
        """The route of the caller, as Nexus has verified its credential."""
        return await self._subject('caller')

    async def operator(self) -> dict:
        """The route of the person who owns this computer. Never another computer's operator."""
        return await self._subject('operator')


class BoundIdentities(NamedTuple):
    identities: Identities
    send: Callable[..., Awaitable[dict]]
    send_command: Callable[..., Awaitable[dict]]


def bind_identities(request: Callable[..., Awaitable[Any]]) -> BoundIdentities:
    """Bind the calls to ``await request(method, path, *, query=None, body=None)``.

    It sends one authenticated request to ``<gateway>/api/v1<path>`` and returns its parsed JSON.
    For an error answer it must raise an exception whose ``code`` is the Gateway's ``error.code``.
    """
    identities = Identities(request)

    async def send(route: dict, text: str, *, metadata: dict | None = None,
                   idempotency_key: str | None = None) -> dict:
        """Send to exactly this identity. Returns the normal receipt, ``{'messageId', ...}``."""
        target = _route(route)
        if type(text) is not str or not text.strip():
            raise ValueError('text must be a nonempty string')
        to = {'verb': 'route', 'kind': target['kind'], 'id': target['id']}
        if target['node'].get('id') is not None:
            to['nodeId'] = target['node']['id']
        message: dict = {'to': to, 'body': text}
        if metadata is not None:
            if type(metadata) is not dict:
                raise ValueError('metadata must be a dict')
            message['metadata'] = metadata
        if idempotency_key is not None:
            message['idempotencyKey'] = _required(idempotency_key, 'idempotency_key')
        receipt = await request('POST', '/messages', body=message)
        if type(receipt) is not dict or not _text(receipt.get('messageId')):
            raise IdentityError('bad_response', 'unexpected Gateway response shape')
        return receipt

    async def send_command(route: dict, *, for_agent: dict | None = None) -> dict:
        """The command an agent runs later to send its own message to this route, text on stdin.

        It names no sender and holds no credential. No argument needs quoting in sh, cmd or
        PowerShell, so ``' '.join(argv)`` is a safe command line.
        """
        target = _route(route)
        if for_agent is not None:
            if _route(for_agent, 'for_agent')['kind'] != 'agent':
                raise ValueError('for_agent must be the route of an agent')
            if not for_agent['node']['local']:
                raise IdentityError('unsupported', 'an agent on a linked computer cannot run this command yet')
        argv = ['nexus', 'msg', 'send-to', '--kind', target['kind']]
        if _PLAIN_ARGUMENT.fullmatch(target['id']):
            argv += ['--id', target['id']]
        else:
            argv += ['--id-hex', target['id'].encode('utf-8').hex()]
        node_id = target['node'].get('id')
        if node_id is not None:
            if not _PLAIN_ARGUMENT.fullmatch(node_id):
                raise ValueError('route has an invalid node id')
            argv += ['--node', node_id]
        return {'argv': argv, 'stdin': True}

    return BoundIdentities(identities, send, send_command)
