"""Typed wire helpers for the Nexus ``_nexus/session/*`` ACP extensions.

Shapes only: no retry, no policy, no invented evidence. Each helper returns what
the peer sent, validated, or raises. Unknown future fields are preserved.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from .acp_json import AcpFrame, AcpProtocolError

SEND_QUEUED_NOW = '_nexus/session/send_queued_now'
BACKGROUND_TASK = '_nexus/session/background_task'
RECEPTION = '_nexus/session/reception'
REQUEST_SETTLED = '_nexus/session/request_settled'
QUEUE_SNAPSHOT = '_nexus/session/queue/snapshot'
QUEUE_MUTATE = '_nexus/session/queue/mutate'
NEXUS_SESSION_METHODS = MappingProxyType({
    'send_queued_now': SEND_QUEUED_NOW, 'background_task': BACKGROUND_TASK,
    'reception': RECEPTION, 'request_settled': REQUEST_SETTLED,
    'queue_snapshot': QUEUE_SNAPSHOT, 'queue_mutate': QUEUE_MUTATE,
})
QUEUE_ACTIONS = ('cancel', 'edit', 'reorder', 'redirect_now')


@dataclass(frozen=True, slots=True)
class NexusReception:
    """One reception fact for a pending prompt: ``terminal_received``, then ``api_accepted``."""
    session_id: str
    stage: str
    #: Present on ``terminal_received``: ``submitted``, ``native_queued`` or ``written``.
    admission: str | None
    has_request_id: bool
    #: The JSON-RPC id of the ``session/prompt`` this fact belongs to.
    request_id: Any


@dataclass(frozen=True, slots=True)
class NexusRequestSettled:
    """Authoritative single settlement of one forwarded permission or question."""
    session_id: str
    request_id: str
    state: str
    resolved_by: str


def nexus_extensions(initialize_result) -> tuple[str, ...]:
    """Extension methods one ``initialize`` result advertises; absent means ``()``."""
    if not isinstance(initialize_result, Mapping):
        raise AcpProtocolError()
    meta = initialize_result.get('_meta')
    nexus = meta.get('nexus') if isinstance(meta, Mapping) else None
    if not isinstance(nexus, Mapping) or 'extensions' not in nexus:
        return ()
    extensions = nexus['extensions']
    if type(extensions) not in (tuple, list) or any(type(name) is not str for name in extensions):
        raise AcpProtocolError()
    return tuple(extensions)


def control_outcome(result):
    """``{outcome:'sent'}`` or ``{outcome:'not_sent', reason}``; anything else is a protocol failure."""
    if not isinstance(result, Mapping):
        raise AcpProtocolError()
    outcome = result.get('outcome')
    if type(outcome) is not str or not (outcome == 'sent' or (outcome == 'not_sent' and type(result.get('reason')) is str)):
        raise AcpProtocolError()
    return result


def queue_result(result):
    """A queue snapshot or mutation result must at least be an object; fields stay lossless."""
    if not isinstance(result, Mapping):
        raise AcpProtocolError()
    return result


def queue_mutate_params(action, client_mutation_id, *, command_id=None, expected_revision=None, text=None,
                        command_ids=None, expected_revisions=None):
    """Build ``_nexus/session/queue/mutate`` params; invalid input raises before anything is sent."""
    if type(action) is not str or action not in QUEUE_ACTIONS:
        raise ValueError('queue mutation action must be one of ' + ', '.join(QUEUE_ACTIONS))
    if type(client_mutation_id) is not str or not client_mutation_id.strip():
        raise ValueError('queue mutation requires a nonempty client_mutation_id')
    params = {'sessionId':'primary', 'action':action, 'clientMutationId':client_mutation_id}
    for key, value in (('commandId', command_id), ('expectedRevision', expected_revision), ('text', text),
                       ('commandIds', command_ids), ('expectedRevisions', expected_revisions)):
        if value is not None:
            params[key] = value
    return params


def nexus_session_event(frame: AcpFrame) -> NexusReception | NexusRequestSettled | None:
    """Classify one frame from ``channel.updates()``.

    Returns a typed reception or settlement fact, or ``None`` for every other
    frame (including ``session/update``). A frame naming one of these methods
    with the wrong shape raises instead of being silently skipped.
    """
    if not isinstance(frame, AcpFrame) or frame.kind != 'notification':
        return None
    method, params = frame.value.get('method'), frame.value.get('params')
    if method == RECEPTION:
        if (not isinstance(params, Mapping) or type(params.get('sessionId')) is not str or type(params.get('stage')) is not str
                or ('admission' in params and type(params['admission']) is not str)):
            raise AcpProtocolError()
        return NexusReception(params['sessionId'], params['stage'], params.get('admission'),
                              'requestId' in params, params.get('requestId'))
    if method == REQUEST_SETTLED:
        if not isinstance(params, Mapping) or any(type(params.get(key)) is not str
                                                  for key in ('sessionId', 'requestId', 'state', 'resolvedBy')):
            raise AcpProtocolError()
        return NexusRequestSettled(params['sessionId'], params['requestId'], params['state'], params['resolvedBy'])
    return None
