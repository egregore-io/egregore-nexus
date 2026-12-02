"""Owned, bounded raw ACP WebSocket channel to an exact existing Nexus runtime.

No replay, reconnect, implicit native cancellation, or resource execution.
The first supported profile is native-primary initialize/prompt/cancel.
"""
from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote
from uuid import uuid4

from .acp_json import AcpFrame, AcpProtocolError, JsonNumber, MAX_FRAME_BYTES, encode_json, id_key, parse_acp
from .acp_extensions import (
    BACKGROUND_TASK, QUEUE_MUTATE, QUEUE_SNAPSHOT, SEND_QUEUED_NOW, control_outcome, queue_mutate_params, queue_result,
)
from .acp_transport import open_socket
from .errors import NexusError, TransportError

MAX_RETAINED_BYTES = 32 * 1024 * 1024
MAX_RETAINED_FRAMES = 16
MAX_HANDLERS_PER_CLIENT = 16
_DEFAULT_CAPABILITIES = object()
_DEFAULT_INTENT = object()


class AcpClosedError(TransportError):
    def __init__(self):
        super().__init__('ACP channel closed; emitted request outcome may be unknown; not retried')


class AcpCapacityError(NexusError):
    def __init__(self):
        super().__init__('ACP retained admission limit exceeded')


class AcpIncompleteCloseError(NexusError):
    def __init__(self, pending_handlers):
        self.pending_handlers = pending_handlers
        super().__init__('ACP transport closed but cooperative handler shutdown is incomplete; await wait_closed or retry close')


class AcpCloseError(NexusError):
    def __init__(self, errors):
        self.errors = tuple(errors)
        super().__init__('multiple ACP channel shutdowns failed; inspect errors and retry close')


class AcpRemoteError(NexusError):
    def __init__(self, response):
        self.response = response
        self.code = response.value['error']['code']
        self.message = response.value['error']['message']
        self.data = response.value['error'].get('data')
        super().__init__('ACP returned a remote error; inspect response for native details')


class _Budget:
    def __init__(self):
        self.bytes = self.frames = self.data_bytes = self.data_frames = 0

    def acquire(self, size, control=False):
        if (size > MAX_FRAME_BYTES or self.bytes + size > MAX_RETAINED_BYTES
                or self.frames >= MAX_RETAINED_FRAMES
                or (not control and (self.data_bytes + size > MAX_RETAINED_BYTES - MAX_FRAME_BYTES
                                     or self.data_frames >= MAX_RETAINED_FRAMES - 2))):
            raise AcpCapacityError()
        self.bytes += size; self.frames += 1
        if not control:
            self.data_bytes += size; self.data_frames += 1
        return _Lease(self, size, control)


class _Lease:
    def __init__(self, budget, size, control):
        self._charge = [budget, size, control, 1]

    def retain(self):
        if self._charge is None:
            raise RuntimeError('cannot retain released ACP admission')
        self._charge[3] += 1
        owner = object.__new__(_Lease)
        owner._charge = self._charge
        return owner

    def release(self):
        if self._charge is not None:
            charge, self._charge = self._charge, None
            charge[3] -= 1
            if charge[3] == 0:
                budget, size, control, _ = charge
                budget.bytes -= size; budget.frames -= 1
                if not control:
                    budget.data_bytes -= size; budget.data_frames -= 1


def _future():
    future = asyncio.get_running_loop().create_future()
    # Detached caller waits still have errors observed; this doesn't alter await semantics.
    future.add_done_callback(lambda done: None if done.cancelled() else done.exception())
    return future


@dataclass
class _Pending:
    frame: AcpFrame
    lease: _Lease
    result: asyncio.Future
    waiting: bool


@dataclass(frozen=True)
class AcpCallbackContext:
    aborted: asyncio.Event


class AcpCallbackTicket:
    """Exact one-shot callback instance; never transfers to a later same-ID callback."""
    def __init__(self, channel, frame, lease):
        self._channel, self.frame, self._lease = channel, frame, lease
        self._consumed = False
        self._handler = False

    async def answer_raw(self, raw):
        channel = self._channel
        channel._check()
        response = parse_acp(raw)
        if self._consumed or response.kind != 'response' or response.id_key != self.frame.id_key:
            raise AcpProtocolError()
        if self.frame.value['method'] == 'session/request_permission' and 'result' in response.value:
            _permission(self.frame, response.value['result'])
        self._consumed = True  # Uncertain write never re-arms this instance.
        try:
            await channel._emit(response, control=True)
        finally:
            if not self._handler:
                self._finish()

    async def answer(self, result):
        await self.answer_raw(encode_json({'jsonrpc':'2.0', 'id':self.frame.value['id'], 'result':result}))

    def _finish(self):
        self._lease.release()
        if self._channel._tickets.get(self.frame.id_key) is self:
            self._channel._tickets.pop(self.frame.id_key)


def _permission(frame, result):
    if not isinstance(result, Mapping) or not isinstance(result.get('outcome'), Mapping):
        raise AcpProtocolError()
    outcome = result['outcome']
    if outcome.get('outcome') == 'cancelled':
        return
    if outcome.get('outcome') != 'selected' or type(outcome.get('optionId')) is not str:
        raise AcpProtocolError()
    params = frame.value.get('params')
    options = params.get('options') if isinstance(params, Mapping) else None
    if not isinstance(options, tuple) or not any(isinstance(option, Mapping) and option.get('optionId') == outcome['optionId'] for option in options):
        raise AcpProtocolError()


class _Inbox:
    def __init__(self, channel):
        self.channel = channel
        self.queue = deque()
        self.wake = asyncio.Event()
        self.held = None
        self.taken = False

    def put(self, value, lease=None):
        self.queue.append((value, lease)); self.wake.set()

    def clear(self):
        if self.held:
            self.held.release(); self.held = None
        while self.queue:
            _, lease = self.queue.popleft()
            if lease: lease.release()
        self.wake.set()

    def iterator(self):
        if self.taken:
            raise RuntimeError('ACP live iterator has one consumer')
        self.taken = True
        async def values():
            try:
                while True:
                    if self.held:
                        self.held.release(); self.held = None
                    while not self.queue:
                        if self.channel._closing:
                            if self.channel.failure:
                                raise type(self.channel.failure)()
                            return
                        self.wake.clear()
                        await self.wake.wait()
                    value, self.held = self.queue.popleft()
                    yield value
                    del value
            finally:
                self.clear()
        return values()


class AcpSession:
    session_id = 'primary'

    def __init__(self, channel):
        self._channel = channel

    async def prompt(self, content):
        result = await self._channel.request('session/prompt', {'sessionId':self.session_id, 'prompt':content})
        if (not isinstance(result, Mapping) or type(result.get('stopReason')) is not str
                or result['stopReason'] not in ('end_turn', 'max_tokens', 'max_turn_requests', 'refusal', 'cancelled')):
            raise AcpProtocolError()
        return result

    async def cancel(self):
        await self._channel.send_raw(encode_json({'jsonrpc':'2.0','method':'session/cancel','params':{'sessionId':self.session_id}}))

    # Nexus extensions. Each is one request with no retry; an unadvertised or refused
    # method raises AcpRemoteError exactly as the peer answered it.
    async def send_queued_now(self):
        return control_outcome(await self._channel.request(SEND_QUEUED_NOW, {'sessionId':self.session_id}))

    async def background_task(self):
        """Offered only when advertised; see nexus_extensions()."""
        return control_outcome(await self._channel.request(BACKGROUND_TASK, {'sessionId':self.session_id}))

    async def queue_snapshot(self):
        """Core's durable queue for this session. Numbers stay JsonNumber."""
        return queue_result(await self._channel.request(QUEUE_SNAPSHOT, {'sessionId':self.session_id}))

    async def queue_mutate(self, action, client_mutation_id, *, command_id=None, expected_revision=None, text=None,
                           command_ids=None, expected_revisions=None):
        """A revision conflict raises AcpRemoteError code -32000 and leaves the channel open."""
        params = queue_mutate_params(action, client_mutation_id, command_id=command_id, expected_revision=expected_revision,
                                     text=text, command_ids=command_ids, expected_revisions=expected_revisions)
        return queue_result(await self._channel.request(QUEUE_MUTATE, params))


class AcpChannel:
    def __init__(self, client, socket, on_permission, callbacks, handler_shutdown_timeout, intent=None):
        self._client, self._socket = client, socket
        self._intent = intent
        self._handlers = dict(callbacks or {})
        if on_permission is not None:
            self._handlers['session/request_permission'] = on_permission
        self._handler_timeout = handler_shutdown_timeout
        self._in, self._out = _Budget(), _Budget()
        self._pending = {}
        self._responses = {}
        self._tickets = {}
        self._handler_tasks = set()
        self._updates, self._callbacks = _Inbox(self), _Inbox(self)
        self._writes = asyncio.Queue()
        self._closing = False
        self.failure = None
        self._started_close = asyncio.Event()
        self._abort = asyncio.Event()
        self._network_close = None
        self._reader_task = self._writer_task = None

    def _start(self):
        if not self._closing:
            self._reader_task = asyncio.create_task(self._read(), name='nexus-acp-receive')
            self._writer_task = asyncio.create_task(self._write(), name='nexus-acp-write')

    @property
    def pending_count(self):
        return len(self._pending)

    @property
    def handler_count(self):
        return len(self._handler_tasks)

    def _check(self):
        if self._closing or self._client._closed:
            raise AcpClosedError()

    def attach_existing(self):
        self._check()
        if self._intent is not None:
            raise ValueError('bootstrap channel has no primary session; reconnect after promotion')
        return AcpSession(self)

    @property
    def intent(self):
        return self._intent

    async def initialize(self, *, client_capabilities=_DEFAULT_CAPABILITIES, client_info=None):
        """Default public bool opt-in only on omission; None/{} retain empty opt-out.

        Public cached negotiation never upgrades the running native connection.
        """
        capabilities = ({'session':{'configOptions':{'boolean':{}}}} if client_capabilities is _DEFAULT_CAPABILITIES
                        else {} if client_capabilities is None else client_capabilities)
        params = {'protocolVersion':1, 'clientCapabilities':capabilities}
        if client_info is not None:
            params['clientInfo'] = client_info
        result = await self.request('initialize', params)
        if (not isinstance(result, Mapping) or not isinstance(result.get('protocolVersion'), JsonNumber)
                or id_key(result['protocolVersion']) != 'n:1'):
            raise AcpProtocolError()
        return result

    async def request(self, method, params):
        response = await self.request_raw(encode_json({'jsonrpc':'2.0','id':'sdk_' + uuid4().hex,'method':method,'params':params}))
        if 'error' in response.value:
            raise AcpRemoteError(response)
        return response.value['result']

    async def request_raw(self, raw):
        frame = parse_acp(raw)
        if frame.kind != 'request':
            raise AcpProtocolError()
        pending, written = self._enqueue(frame, waiting=True)
        try:
            await asyncio.shield(written)
            response = await asyncio.shield(pending.result)
            self._check()  # A ready future is not yet application disclosure.
            return response
        finally:
            pending.waiting = False
            lease = self._responses.pop(pending.result, None)
            if lease: lease.release()

    async def send_raw(self, raw):
        frame = parse_acp(raw)
        if frame.kind == 'response':
            ticket = self._tickets.get(frame.id_key)
            if ticket is None:
                raise AcpProtocolError()
            return await ticket.answer_raw(raw)
        _, written = self._enqueue(frame)
        await asyncio.shield(written)

    def _enqueue(self, frame, waiting=False, control=False):
        self._check()
        control = control or frame.value.get('method') == 'session/cancel'
        if frame.kind == 'request' and frame.id_key in self._pending:
            raise AcpProtocolError()
        lease = self._out.acquire(len(frame.raw.encode('utf-8')), control)
        pending = None
        if frame.kind == 'request':
            pending = _Pending(frame, lease, _future(), waiting)
            self._pending[frame.id_key] = pending
            # Pending correlation and the active/queued writer own independent idempotent
            # handles to one encoded-frame charge. Either may settle before the other.
            lease = lease.retain()
        written = _future()
        # The writer owns this frame/handle only, not a pending response Future that could
        # otherwise keep an already-abandoned incoming result alive after its lease ends.
        self._writes.put_nowait((frame, lease, written))
        return pending, written

    async def _emit(self, response, control=False):
        _, written = self._enqueue(response, control=control)
        await asyncio.shield(written)

    def updates(self):
        return self._updates.iterator()

    def callbacks(self):
        return self._callbacks.iterator()

    async def _write(self):
        active = None
        try:
            while True:
                active = await self._writes.get()
                if active is None:
                    return
                frame, lease, written = active
                self._check()
                await self._socket.send(frame.raw)
                if not written.done(): written.set_result(None)
                lease.release()
                active = None
                del frame, lease, written
        except asyncio.CancelledError:
            self._start_close()
        except Exception as error:
            self._start_close(error)
        finally:
            if active is not None:
                _, lease, written = active
                lease.release()
                if not written.done(): written.set_exception(AcpClosedError())

    async def _read(self):
        try:
            while not self._closing:
                raw = await self._socket.recv()
                self._check()  # Revocation may have raced a ready dependency recv.
                frame = parse_acp(raw)
                lease = self._in.acquire(len(raw.encode('utf-8')), frame.kind != 'notification')
                try:
                    if frame.kind == 'response':
                        pending = self._pending.pop(frame.id_key, None)
                        if pending is None:
                            raise AcpProtocolError()
                        pending.lease.release()
                        if pending.waiting:
                            self._responses[pending.result] = lease
                            pending.result.set_result(frame)
                            lease = None
                        del pending
                    elif frame.kind == 'notification':
                        self._updates.put(frame, lease); lease = None
                    else:
                        self._callback(frame, lease); lease = None
                finally:
                    if lease: lease.release()
                del frame, raw
        except asyncio.CancelledError:
            self._start_close()
        except Exception as error:
            self._start_close(error)

    def _callback(self, frame, lease):
        if frame.id_key in self._tickets:
            raise AcpProtocolError()
        ticket = AcpCallbackTicket(self, frame, lease)
        self._tickets[frame.id_key] = ticket
        method = frame.value['method']
        if method in self._handlers and self._handlers[method] is None:
            self._callbacks.put(ticket)
            return
        if len(self._client._acp_handler_tasks) >= MAX_HANDLERS_PER_CLIENT:
            raise AcpCapacityError()
        ticket._handler = True
        # Reserve BEFORE task creation, including eager/reentrant task factories.
        # The gate prevents application code from polling until the actual task
        # replaces this joinable reservation in both ownership sets.
        ready = _future()
        self._handler_tasks.add(ready); self._client._acp_handler_tasks.add(ready)
        async def registered_handler():
            await ready
            await self._handle(ticket, self._handlers.get(method))
        work = registered_handler()
        try:
            task = asyncio.create_task(work, name='nexus-acp-callback')
        except BaseException:
            work.close(); ready.cancel()
            self._handler_tasks.discard(ready); self._client._acp_handler_tasks.discard(ready)
            ticket._finish()
            raise
        self._handler_tasks.discard(ready); self._client._acp_handler_tasks.discard(ready)
        self._handler_tasks.add(task); self._client._acp_handler_tasks.add(task)
        # A Task cancelled before its first poll never enters the coroutine's finally block.
        task.add_done_callback(lambda done: ticket._finish())
        task.add_done_callback(self._handler_tasks.discard)
        task.add_done_callback(self._client._acp_handler_tasks.discard)
        task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        if self._closing or ready.cancelled():
            task.cancel()
        else:
            ready.set_result(None)

    async def _handle(self, ticket, handler):
        permission = ticket.frame.value['method'] == 'session/request_permission'
        try:
            result = None
            if handler is not None:
                try:
                    result = await handler(ticket.frame, AcpCallbackContext(self._abort))
                    if permission: _permission(ticket.frame, result)
                except asyncio.CancelledError:
                    if self._closing:
                        raise
                    result = None
                except Exception:
                    result = None
            if self._closing:
                return
            if result is None and permission:
                result = {'outcome':{'outcome':'cancelled'}}
            if result is None:
                await ticket.answer_raw(encode_json({'jsonrpc':'2.0','id':ticket.frame.value['id'],'error':{'code':-32601,'message':'client callback unsupported'}}))
            else:
                await ticket.answer(result)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._start_close()
        finally:
            ticket._finish()

    def _start_close(self, error=None):
        if self._closing:
            return
        self._closing = True; self._abort.set(); self._started_close.set()
        if error is not None:
            # Fresh content-free errors don't retain exception tracebacks/native payloads.
            if isinstance(error, AcpCapacityError): self.failure = AcpCapacityError()
            elif isinstance(error, AcpProtocolError): self.failure = AcpProtocolError()
            elif self._socket.close_code not in (1000, 1001): self.failure = AcpClosedError()
        for task in tuple(self._handler_tasks): task.cancel()
        for pending in self._pending.values():
            pending.lease.release()
            if not pending.result.done(): pending.result.set_exception(AcpClosedError())
        self._pending.clear()
        for lease in self._responses.values(): lease.release()
        self._responses.clear()
        self._updates.clear(); self._callbacks.clear()
        for ticket in tuple(self._tickets.values()):
            ticket._consumed = True
            if not ticket._handler: ticket._finish()
        while not self._writes.empty():
            job = self._writes.get_nowait()
            if job is not None:
                _, lease, written = job
                lease.release()
                if not written.done(): written.set_exception(AcpClosedError())
        self._writes.put_nowait(None)
        self._network_close = asyncio.create_task(self._close_network(), name='nexus-acp-close')
        self._network_close.add_done_callback(lambda done: None if done.cancelled() else done.exception())

    async def _close_network(self):
        try:
            await self._socket.close()
            await self._socket.wait_closed()
        finally:
            tasks = tuple(task for task in (self._reader_task, self._writer_task) if task is not None)
            for task in tasks:
                if not task.done(): task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self):
        self._start_close()
        error = None
        try:
            await asyncio.shield(self._network_close)
        except Exception as caught:
            error = caught
        if self._handler_tasks:
            _, pending = await asyncio.wait(tuple(self._handler_tasks), timeout=self._handler_timeout)
            if pending:
                raise AcpIncompleteCloseError(len(pending)) from error
        self._client._acp_channels.discard(self)
        if error: raise error

    async def wait_closed(self):
        await self._started_close.wait()
        await asyncio.shield(self._network_close)
        if self._handler_tasks:
            await asyncio.shield(asyncio.gather(*tuple(self._handler_tasks), return_exceptions=True))
        self._client._acp_channels.discard(self)


class _Connection:
    def __init__(self, client, agent, session, kwargs):
        self.client, self.agent, self.session, self.kwargs = client, agent, session, kwargs
        self.task = None
        self._completion = None
        self.channel = None

    async def _open(self):
        if self.client._closed: raise AcpClosedError()
        url = self.client._gateway.replace('https:', 'wss:', 1).replace('http:', 'ws:', 1)
        url += '/api/v1/agents/' + quote(self.agent, safe='') + '/acp?expectedSessionId=' + quote(self.session, safe='')
        if self.kwargs['intent'] is not None:
            url += '&intent=initial-launch-authentication'
        try:
            opener = getattr(self.client, '_open_acp_socket', None)
            socket = (await open_socket(url, self.client._token, self.kwargs['handshake_timeout'])
                      if opener is None else await opener(url, self.kwargs['handshake_timeout']))
        except asyncio.CancelledError:
            raise
        except NexusError:
            raise
        except Exception:
            raise TransportError('ACP WebSocket handshake failed; not retried') from None
        channel = None
        try:
            if opener is not None and socket.subprotocol != 'nexus-acp-v1':
                raise AcpProtocolError()
            channel = AcpChannel(self.client, socket, self.kwargs['on_permission'], self.kwargs['callbacks'], self.kwargs['handler_shutdown_timeout'], self.kwargs['intent'])
            self.client._acp_channels.add(channel)
            if self.client._closed:
                raise AcpClosedError()
            # Register ownership before starting any independently polling network work.
            channel._start()
            self.channel = channel
            return channel
        except BaseException:
            if channel is not None:
                await channel.close()
            else:
                # Ready socket ownership must not disappear if channel construction fails.
                # Acquisition cancellation (including Client.close) must not cancel this
                # independently owned cleanup. Client.close joins it even if this waiter
                # is cancelled again while cleanup is pending.
                async def close_socket():
                    await socket.close()
                    await socket.wait_closed()
                cleanup = asyncio.create_task(close_socket(), name='nexus-acp-ready-close')
                self.client._acp_socket_cleanups.add(cleanup)
                cleanup.add_done_callback(lambda done: None if done.cancelled() else done.exception())
                try:
                    await asyncio.shield(cleanup)
                finally:
                    if cleanup.done():
                        self.client._acp_socket_cleanups.discard(cleanup)
            raise

    async def _get(self):
        if self.client._closed:
            raise AcpClosedError()
        if self.task is None:
            register = getattr(self.client, '_register_acp_connection', None)
            if register is not None:
                register(self)
            completion = self._completion
            work = self._open()
            try:
                self.task = asyncio.create_task(work, name='nexus-acp-connect')
            except BaseException:
                work.close()
                if register is not None:
                    self.client._acp_connections.discard(self)
                    if not completion.done(): completion.set_result(None)
                raise
            self.client._acp_connecting.add(self.task)
            self.task.add_done_callback(self.client._acp_connecting.discard)
            if register is not None:
                def retire(_):
                    self.client._acp_connections.discard(self)
                    if not completion.done(): completion.set_result(None)
                self.task.add_done_callback(retire)
                # Revoke may have run inside create_task before self.task existed.
                if self.client._closed and not self.task.done(): self.task.cancel()
        channel = await self.task
        if self.client._closed:
            raise AcpClosedError()
        return channel

    def __await__(self):
        return self._get().__await__()

    async def __aenter__(self):
        return await self

    async def __aexit__(self, *args):
        await self.channel.close()


class AgentAcp:
    def __init__(self, client, agent_id, session_id):
        self.client, self.agent_id, self.session_id = client, agent_id, session_id

    def connect(self, *, on_permission=None, callbacks=None, handshake_timeout=10, handler_shutdown_timeout=1, intent=_DEFAULT_INTENT):
        if intent is not _DEFAULT_INTENT and (type(intent) is not str or intent != 'initial-launch-authentication'):
            raise ValueError('invalid ACP channel intent')
        if intent is _DEFAULT_INTENT:
            intent = None
        for value in (handshake_timeout, handler_shutdown_timeout):
            if type(value) not in (int, float) or not 0 < value <= 60:
                raise ValueError('ACP lifecycle timeout must be positive and at most 60 seconds')
        if on_permission is not None and not callable(on_permission):
            raise TypeError('on_permission must be an async callable')
        if callbacks is not None and not isinstance(callbacks, Mapping):
            raise TypeError('callbacks must map method names to async handlers or None for pull tickets')
        # Caller Mapping methods may fail or reenter close. Snapshot them once before any
        # socket effect; only this private plain dict reaches post-acquisition assembly.
        captured = {} if callbacks is None else dict(callbacks)
        if any(type(key) is not str or (value is not None and not callable(value)) for key, value in captured.items()):
            raise TypeError('callbacks must map method names to async handlers or None for pull tickets')
        return _Connection(self.client, self.agent_id, self.session_id, dict(on_permission=on_permission, callbacks=captured,
                           handshake_timeout=handshake_timeout, handler_shutdown_timeout=handler_shutdown_timeout, intent=intent))
