"""The harness side of Nexus through the Gateway: read agents and runtimes, launch, stop,
restart and resume, and reach a running session over ACP.

REST calls are shapes only: one HTTP request with the caller's bearer token, nothing retried.
A lifecycle request that times out may still have been accepted: pass an ``idempotency_key``
when the caller intends to retry it. Prompting, cancelling and permissions are ACP, through
``acp()`` (the duplex channel) and ``config()`` (native session configuration); this module adds
no REST for them.

Response shapes follow ``/api/v1`` exactly (see ``sdk/fixtures/agents.v1.json``).
"""
from __future__ import annotations

import re
from typing import Any

from ._rest import _Rest, _bool, _exact_id, _name, _segment
from .reader import ProtocolError

#: ``AutoReplyMode`` in the Nexus contracts.
AUTO_REPLY_MODES = ('off', 'humans', 'all')
_HARNESS = re.compile(r'[a-z][a-z0-9_-]{0,63}\Z')


def _harness(value: Any) -> str:
    if type(value) is not str or not _HARNESS.match(value):
        raise ValueError('kind must be a harness id: lower-case letter, then up to 63 of a-z 0-9 _ -')
    return value


_LIFECYCLE_ACTIONS = ('stop', 'restart', 'resume', 'recover')
_LIFECYCLE_PHASES = ('queued', 'stopping', 'resuming', 'stopped', 'resumed', 'failed', 'cancelled', 'unknown')


def _nonempty(value) -> bool:
    return type(value) is str and value != ''


def _count(value) -> bool:
    return type(value) is int and 0 <= value <= 2**53 - 1


class Agents(_Rest):
    """Agents and their runtimes for one Gateway caller.

    Construct with a ``Client``, or with a zero-argument callable returning one (how
    ``Nexus.agents`` defers configuration until the first call).
    """

    # --- read -----------------------------------------------------------------------------

    async def get(self, agent_id: str) -> dict:
        """One agent by stable ``a_*`` id or name: ``{'agent': {...}, 'runtimes': [...]}``.

        ``agent`` carries ``agentId``, ``name``, ``disabled`` and, when present, ``defaultHarness``,
        ``tier``, ``autoReply`` and ``activeRuntime``; ``runtimes`` includes stopped ones.
        """
        value = self._object(await self._request('GET', '/agents/' + _segment(agent_id, 'agent_id')), 'agent', dict)
        self._list(value.get('runtimes'))
        return value

    async def runtimes(self, agent_id: str | None = None, *, include_stopped: bool = False) -> dict:
        """Runtime rows: ``{'agentId': ..., 'runtimes': [...]}`` for one agent, or
        ``{'runtimes': [...]}`` across every agent the caller may see when ``agent_id`` is None.
        Stopped runtimes are left out unless asked for."""
        path = '/runtimes' if agent_id is None else '/agents/' + _segment(agent_id, 'agent_id') + '/runtimes'
        params = {'includeStopped': 'true'} if _bool(include_stopped, 'include_stopped') else None
        value = self._object(await self._request('GET', path, params=params), 'runtimes', list)
        self._list(value['runtimes'])
        return value

    # --- launch ---------------------------------------------------------------------------

    async def launch(self, kind: str, *, name: str | None = None, cwd: str | None = None, headless: bool | None = None,
                     initial_prompt: str | None = None, auto_reply: str | None = None) -> dict:
        """Launch a new agent runtime of harness ``kind``. Returns ``{'sessionId': ...}``.

        ``auto_reply`` is one of ``'off'``, ``'humans'``, ``'all'``. Omitted values take the
        Gateway's defaults.
        """
        body: dict = {'kind': _harness(kind)}
        if name is not None:
            body['name'] = _name(name, 'name')
        if cwd is not None:
            body['cwd'] = _name(cwd, 'cwd')
        if headless is not None:
            body['headless'] = _bool(headless, 'headless')
        if initial_prompt is not None:
            if type(initial_prompt) is not str or not initial_prompt.strip():
                raise ValueError('initial_prompt must be a nonempty string')
            body['initialPrompt'] = initial_prompt
        if auto_reply is not None:
            if type(auto_reply) is not str or auto_reply not in AUTO_REPLY_MODES:
                raise ValueError("auto_reply must be 'off', 'humans' or 'all'")
            body['autoReply'] = auto_reply
        ack = self._object(await self._request('POST', '/agents', body=body), 'sessionId', str)
        if not ack['sessionId']:
            raise ProtocolError('unexpected Gateway response shape')
        return ack

    # --- lifecycle ------------------------------------------------------------------------

    async def _lifecycle(self, action: str, agent_id, session_id, idempotency_key, expected_revision=None) -> dict:
        path = '/agents/' + _segment(agent_id, 'agent_id') + '/lifecycle'
        body = {'sessionId': _exact_id(session_id, 'session_id'), 'action': action}
        if action == 'recover':
            if not _count(expected_revision) or expected_revision == 0:
                raise ValueError('expected_revision must be a positive safe integer')
            body['expectedRevision'] = expected_revision
        headers = None if idempotency_key is None else {'Idempotency-Key': _exact_id(idempotency_key, 'idempotency_key')}
        receipt = self._object(await self._request('POST', path, body=body, headers=headers), 'commandId', str)
        if not (_nonempty(receipt['commandId']) and _nonempty(receipt.get('status'))
                and _count(receipt.get('createdAt')) and _count(receipt.get('revision'))
                and _count(receipt.get('seq')) and receipt.get('sessionId') == body['sessionId']):
            raise ProtocolError('unexpected Gateway response shape')
        return receipt

    async def stop(self, agent_id: str, session_id: str, *, idempotency_key: str | None = None) -> dict:
        """Queue a stop of one runtime of the agent. Returns the durable command receipt
        ``{'commandId', 'status', 'createdAt', 'revision', 'seq', 'sessionId'}``; follow it with
        ``lifecycle_status``."""
        return await self._lifecycle('stop', agent_id, session_id, idempotency_key)

    async def restart(self, agent_id: str, session_id: str, *, idempotency_key: str | None = None) -> dict:
        """Queue a restart of one runtime; returns the command receipt like ``stop``."""
        return await self._lifecycle('restart', agent_id, session_id, idempotency_key)

    async def resume(self, agent_id: str, session_id: str, *, idempotency_key: str | None = None) -> dict:
        """Queue a resume of one (stopped) runtime; returns the command receipt like ``stop``."""
        return await self._lifecycle('resume', agent_id, session_id, idempotency_key)

    async def recovery_snapshot(self, agent_id: str, session_id: str) -> dict:
        """Operator-only process/desired-state facts for one exact runtime; no probes or policy."""
        session_id = _exact_id(session_id, 'session_id')
        value = self._object(await self._request('GET', '/agents/' + _segment(agent_id, 'agent_id') + '/recovery',
                                                params={'sessionId': session_id}), 'agentId', str)
        if not (value['agentId'] == agent_id and value.get('sessionId') == session_id
                and _count(value.get('revision')) and value.get('desired') in ('running', 'operator_stopped', 'unmanaged')
                and value.get('status') in ('running', 'exited', 'unverified') and type(value.get('resumable')) is bool):
            raise ProtocolError('unexpected Gateway response shape')
        return value

    async def recover(self, agent_id: str, session_id: str, *, expected_revision: int,
                      idempotency_key: str | None = None) -> dict:
        """Conditionally recover an exited, desired-running snapshot. Never clears operator Stop.

        A stale revision is refused. No prompt is sent. Reuse an exact idempotency key after
        an ambiguous transport failure; inspect ``lifecycle_status`` once a receipt is known.
        """
        return await self._lifecycle('recover', agent_id, session_id, idempotency_key, expected_revision)

    async def memory_settings(self, agent_id: str) -> dict:
        """Admin-only existing per-agent memory settings; limits apply on the next natural restart."""
        return self._memory_response(await self._request('GET', self._memory_path(agent_id)), agent_id)

    async def set_memory_settings(self, agent_id: str, settings: dict) -> dict:
        """Replace the existing admin memory override. Read/merge first to preserve other fields.

        This is a thin settings adapter, not a resource enforcer. Server validation and platform
        enforcement remain authoritative; saving never restarts a process.
        """
        if (type(settings) is not dict or not settings or len(settings) > 7
                or set(settings) - {'mode', 'memoryHigh', 'memoryMax', 'tasksMax', 'agyGoMemLimit', 'env'}):
            raise ValueError('settings must be an existing per-agent memory override')
        return self._memory_response(await self._request('PUT', self._memory_path(agent_id), body=settings), agent_id)

    @staticmethod
    def _memory_path(agent_id):
        if type(agent_id) is not str or not re.fullmatch(r'[a-zA-Z0-9_-]{1,256}', agent_id):
            raise ValueError('agent_id must be a canonical agent identifier')
        return '/admin/settings/agent-memory/agents/' + agent_id

    def _memory_response(self, value, agent_id):
        value = self._object(value, 'agentId', str)
        if not (value['agentId'] == agent_id and 'override' in value and (value['override'] is None or type(value['override']) is dict)
                and type(value.get('effective')) is dict and type(value.get('global')) is dict
                and value.get('applyPolicy') == 'next_natural_restart' and value.get('appliesToNewLaunchesOnly') is True):
            raise ProtocolError('unexpected Gateway response shape')
        return value

    async def lifecycle_status(self, agent_id: str, command_id: str, session_id: str) -> dict:
        """One lifecycle command: ``{'commandId', 'agentId', 'sessionId', 'action', 'phase',
        'revision'}`` plus ``reason`` when a failure has a typed one. ``phase`` is one of
        ``queued``, ``stopping``, ``resuming``, ``stopped``, ``resumed``, ``failed``,
        ``cancelled``, ``unknown``."""
        path = ('/agents/' + _segment(agent_id, 'agent_id') + '/lifecycle/'
                + _segment(_exact_id(command_id, 'command_id'), 'command_id'))
        params = {'sessionId': _exact_id(session_id, 'session_id')}
        value = self._object(await self._request('GET', path, params=params), 'commandId', str)
        if not (value['commandId'] == command_id and value.get('agentId') == agent_id
                and value.get('sessionId') == params['sessionId'] and value.get('action') in _LIFECYCLE_ACTIONS
                and value.get('phase') in _LIFECYCLE_PHASES and _count(value.get('revision'))
                and ('reason' not in value or _nonempty(value['reason']))):
            raise ProtocolError('unexpected Gateway response shape')
        return value

    # --- ACP --------------------------------------------------------------------------------

    def config(self, agent_id: str, session_id: str):
        """Native ACP configuration of one exact session (``state``, ``models``,
        ``set_config_option``, ``set_mode``, ``cancel``): the SDK's ``SessionAcp`` on this
        Gateway client. Sends nothing until a method is awaited."""
        _name(agent_id, 'agent_id'), _name(session_id, 'session_id')
        return self._client().sessions.bind(agent_id, session_id).acp

    def acp(self, agent_id: str, session_id: str, **connect_kwargs):
        """The owned ACP duplex channel to one exact running session, as an async context
        manager: ``async with nexus.agents.acp(agent_id, session_id) as channel``. Keyword
        arguments go to the SDK's existing ``connect`` (``on_permission``, ``callbacks``,
        ``handshake_timeout``, ...). Closing the Gateway client closes the channel."""
        _name(agent_id, 'agent_id'), _name(session_id, 'session_id')
        return self._client().agents.bind(agent_id, session_id).acp.connect(**connect_kwargs)
