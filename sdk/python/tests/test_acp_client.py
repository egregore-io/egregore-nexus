"""ACP-only explicit authentication and revocable ownership; local peers only."""
import asyncio
import dataclasses
import json
import logging
import os
import subprocess
import sys
import unittest
from unittest.mock import patch

from websockets.asyncio.server import serve

from egregore_nexus import (AcpAuth, AcpClient, AcpClosedError, AcpRemoteError,
                            AcpProtocolError, AcpIncompleteCloseError, TransportError)


class AcpClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_cookie_owner_uses_shared_explicit_bootstrap_intent(self):
        observed=[]
        async def peer(ws):
            observed.append(ws.request.path)
            self.assertEqual(ws.request.headers['cookie'],'nexus_human=fixture-human; nexus_csrf=fixture-csrf')
            await ws.wait_closed()
        owner,acp=await self.owner_peer(peer)
        async with acp.connect(intent='initial-launch-authentication') as channel:
            with self.assertRaises(ValueError): channel.attach_existing()
        self.assertEqual(observed,['/api/v1/agents/agent/acp?expectedSessionId=session&intent=initial-launch-authentication'])
    async def owner_peer(self, peer, **kwargs):
        kwargs.setdefault('subprotocols', ['nexus-acp-v1'])
        server = await serve(peer, '127.0.0.1', 0, **kwargs)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        owner = AcpClient('http://127.0.0.1:' + str(server.sockets[0].getsockname()[1]),
                          auth=AcpAuth(human_cookie='fixture-human', csrf='fixture-csrf'))
        self.addAsyncCleanup(owner.close)
        return owner, owner.agents.bind('agent', 'session').acp

    async def test_cookie_owner_exact_handshake_without_dummy_bearer(self):
        observed = asyncio.get_running_loop().create_future()

        async def peer(ws):
            observed.set_result((ws.request.path, dict(ws.request.headers), ws.subprotocol))
            await ws.wait_closed()

        async with serve(peer, '127.0.0.1', 0, subprotocols=['nexus-acp-v1']) as server:
            origin = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
            owner = AcpClient(origin, auth=AcpAuth(human_cookie='fixture-human', csrf='fixture-csrf'))
            try:
                try:
                    channel = await owner.agents.bind('a/日本語', 'exact session').acp.connect()
                except TransportError:
                    self.fail('explicit cookie authentication did not reach the bounded connector')
                path, headers, protocol = await observed
                self.assertEqual(path, '/api/v1/agents/a%2F%E6%97%A5%E6%9C%AC%E8%AA%9E/acp?expectedSessionId=exact%20session')
                self.assertEqual(headers['cookie'], 'nexus_human=fixture-human; nexus_csrf=fixture-csrf')
                self.assertNotIn('authorization', headers)
                self.assertEqual(headers['origin'], origin)
                self.assertEqual(headers['sec-websocket-protocol'], 'nexus-acp-v1, nexus-csrf.fixture-csrf')
                self.assertEqual(protocol, 'nexus-acp-v1')
                await channel.close()
            finally:
                await owner.close()

    async def test_revoke_is_synchronous_and_fences_unstarted_acquisition(self):
        owner = AcpClient('http://127.0.0.1', auth=AcpAuth(bearer='fixture-token'))
        acquisition = owner.agents.bind('agent', 'session').acp.connect()
        owner.revoke()
        owner.revoke()
        self.assertTrue(owner._closed, 'revocation fences synchronously, before acquisition polls')
        with self.assertRaises(AcpClosedError):
            await acquisition
        await owner.close()

    async def test_invalid_auth_families_fail_before_socket_effects_even_when_mixed(self):
        invalid = [dict(), dict(bearer=''), dict(bearer='bad secret'), dict(bearer=True),
                   dict(human_cookie='human'), dict(csrf='csrf'),
                   dict(human_cookie='', csrf='csrf'), dict(human_cookie='human', csrf=''),
                   dict(human_cookie='human; other=value', csrf='csrf'),
                   dict(human_cookie='human,other', csrf='csrf'),
                   dict(human_cookie='human\\value', csrf='csrf'),
                   dict(human_cookie='nonascii日本語', csrf='csrf'),
                   dict(human_cookie='human\r\n', csrf='csrf'),
                   dict(human_cookie='human', csrf='bad,protocol'),
                   dict(human_cookie='human', csrf='bad protocol')]
        with patch('egregore_nexus.acp_transport.connector') as connect:
            for value in invalid:
                for mixed in (False, True):
                    params = dict(value)
                    if mixed and 'bearer' not in params:
                        params['bearer'] = 'valid-bearer'
                    elif mixed:
                        params.update(human_cookie='valid-human', csrf='valid-csrf')
                    if not value and mixed:
                        continue
                    with self.subTest(fields=tuple(params), mixed=mixed):
                        with self.assertRaises(ValueError) as error:
                            AcpAuth(**params)
                        self.assertNotIn('valid-bearer', str(error.exception))
                        self.assertNotIn('human;', str(error.exception))
            connect.assert_not_called()

    async def test_auth_is_immutable_and_redacted(self):
        auth = AcpAuth(bearer='sensitive-bearer', human_cookie='sensitive-human', csrf='sensitive-csrf')
        for secret in ('sensitive-bearer', 'sensitive-human', 'sensitive-csrf'):
            self.assertNotIn(secret, repr(auth))
            self.assertNotIn(secret, str(auth))
        with self.assertRaises(dataclasses.FrozenInstanceError):
            auth.bearer = 'replacement'
        with self.assertRaises((TypeError, ValueError)):
            AcpClient('https://example.com', auth='not-auth')

    async def test_only_canonical_root_gateway_origins_are_accepted_before_effects(self):
        invalid = ['ws://example.com', 'https://user:secret@example.com',
                   'https://example.com/path', 'https://example.com//',
                   'https://example.com?', 'https://example.com#',
                   'https://example.com?query', 'https://example.com#fragment',
                   ' https://example.com', 'https://example.com\n',
                   'https://example.com\\evil', 'https://example.com:',
                   'https://example.com:080', 'https://example.com:0',
                   'https://example.com:65536', 'https://127.1', 'http://0177.0.0.1',
                   'https://example.com.', 'HTTPS://EXAMPLE.COM',
                   'https://%65xample.com', 'https://[fe80::1%25eth0]',
                   'https://example..com', 'https:///example.com']
        with patch('egregore_nexus.acp_transport.connector') as connect:
            for gateway in invalid:
                with self.subTest(gateway=gateway):
                    with self.assertRaises(ValueError):
                        AcpClient(gateway, auth=AcpAuth(bearer='fixture'))
            connect.assert_not_called()

    async def test_bearer_and_complete_mixed_auth_send_only_explicit_families(self):
        for auth in (AcpAuth(bearer='fixture-token'), AcpAuth(bearer='fixture-token', human_cookie='human', csrf='csrf')):
            observed = asyncio.get_running_loop().create_future()
            async def peer(ws):
                observed.set_result(dict(ws.request.headers))
                await ws.wait_closed()
            async with serve(peer, '127.0.0.1', 0, subprotocols=['nexus-acp-v1']) as server:
                origin = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
                owner = AcpClient(origin + '/', auth=auth)
                try:
                    async with owner.agents.bind('agent', 'session').acp.connect():
                        headers = await observed
                        self.assertEqual(headers['authorization'], 'Bearer fixture-token')
                        self.assertEqual(headers['origin'], origin)
                        self.assertEqual(headers.get('cookie'), 'nexus_human=human; nexus_csrf=csrf' if auth.human_cookie else None)
                        self.assertNotIn('permessage-deflate', headers.get('sec-websocket-extensions', ''))
                finally:
                    await owner.close()

    async def test_acp_only_owner_and_binding_do_not_import_http_or_optional_transport(self):
        script = '''
import importlib.abc, sys
class Deny(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, *args):
        if fullname.split('.')[0] in ('httpx', 'websockets'):
            raise ImportError('dependency intentionally absent')
sys.meta_path.insert(0, Deny())
from egregore_nexus import AcpAuth, AcpClient, AcpClosedError
owner = AcpClient('https://example.com', auth=AcpAuth(human_cookie='human', csrf='csrf'))
owner.agents.bind('agent', 'session').acp.connect()
owner.revoke()
assert owner._closed
assert 'httpx' not in sys.modules and 'websockets' not in sys.modules
'''
        result = await asyncio.to_thread(subprocess.run, [sys.executable, '-B', '-c', script], env=os.environ.copy(), capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    async def test_actual_peer_permission_updates_and_lossless_native_error_are_concurrent(self):
        answered = asyncio.get_running_loop().create_future()
        async def peer(ws):
            request = json.loads(await ws.recv())
            await ws.send('{"jsonrpc":"2.0","method":"session/update","params":{"number":1e0,"nullable":null}}')
            await ws.send('{"jsonrpc":"2.0","id":9007199254740993,"method":"session/request_permission","params":{"options":[{"optionId":"exact"}]}}')
            answer = await ws.recv()
            answered.set_result(answer)
            await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"error":{"code":-32042,"message":"private native error","data":{"number":1e0,"nullable":null}}}')
            await ws.wait_closed()
        async def permission(frame, context):
            self.assertFalse(context.aborted.is_set())
            return {'outcome': {'outcome':'selected', 'optionId':'exact'}}
        owner, acp = await self.owner_peer(peer)
        async with acp.connect(on_permission=permission) as channel:
            with self.assertRaises(AcpRemoteError) as caught:
                await channel.attach_existing().prompt([])
            self.assertIn('"number":1e0,"nullable":null', caught.exception.response.raw)
            self.assertNotIn('private native error', str(caught.exception))
            self.assertIn('9007199254740993', await answered)
            update = await anext(channel.updates())
            self.assertIn('"number":1e0,"nullable":null', update.raw)

    async def test_wrong_or_absent_selected_protocol_closes_ready_socket(self):
        for protocols in (['nexus-csrf.fixture-csrf'], None):
            closed = asyncio.Event()
            async def peer(ws):
                await ws.wait_closed(); closed.set()
            owner, acp = await self.owner_peer(peer, subprotocols=protocols)
            with self.assertRaises(AcpProtocolError):
                await acp.connect()
            await asyncio.wait_for(closed.wait(), 1)
            await owner.close()
            self.assertFalse(owner._acp_channels or owner._acp_connecting or owner._acp_socket_cleanups)

    async def test_redirect_never_forwards_cookie_identity_to_another_endpoint(self):
        targets = []
        async def target(reader, writer):
            targets.append(True); writer.close(); await writer.wait_closed()
        server = await asyncio.start_server(target, '127.0.0.1', 0)
        self.addAsyncCleanup(server.wait_closed); self.addCleanup(server.close)
        attempts = []
        async def redirect(connection, request):
            attempts.append(request.path)
            response = connection.respond(302, 'sensitive body')
            response.headers['Location'] = 'ws://127.0.0.1:' + str(server.sockets[0].getsockname()[1]) + '/stolen'
            return response
        owner, acp = await self.owner_peer(lambda ws: ws.wait_closed(), process_request=redirect)
        with self.assertRaises(TransportError) as caught:
            await acp.connect()
        self.assertNotIn('sensitive body', str(caught.exception))
        self.assertNotIn('fixture-human', str(caught.exception))
        self.assertEqual(len(attempts), 1)
        self.assertEqual(targets, [])

    async def test_dependency_debug_logging_cannot_disclose_auth_headers(self):
        records = []
        class Capture(logging.Handler):
            def emit(self, record): records.append(record.getMessage())
        logger = logging.getLogger('websockets.client')
        previous = logger.level
        capture = Capture(); logger.addHandler(capture); logger.setLevel(logging.DEBUG)
        self.addCleanup(logger.setLevel, previous); self.addCleanup(logger.removeHandler, capture)
        owner, acp = await self.owner_peer(lambda ws: ws.wait_closed())
        async with acp.connect():
            pass
        for secret in ('fixture-human', 'fixture-csrf'):
            self.assertFalse(any(secret in message for message in records), 'dependency debug logs contain authentication')

    async def test_revoke_clears_queued_updates_and_pull_tickets_and_fences_answers(self):
        sent = asyncio.Event()
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","method":"session/update","params":{}}')
            await ws.send('{"jsonrpc":"2.0","id":"permission","method":"session/request_permission","params":{"options":[]}}')
            sent.set(); await ws.wait_closed()
        owner, acp = await self.owner_peer(peer)
        channel = await acp.connect(callbacks={'session/request_permission':None})
        await sent.wait()
        ticket = await anext(channel.callbacks())
        self.assertTrue(channel._updates.queue)
        owner.revoke()
        self.assertFalse(channel._updates.queue)
        with self.assertRaises(AcpClosedError):
            await ticket.answer({'outcome': {'outcome':'cancelled'}})
        with self.assertRaises(AcpClosedError):
            await channel.send_raw('{"jsonrpc":"2.0","method":"fixture/denied"}')
        with self.assertRaises(StopAsyncIteration):
            await anext(channel.updates())
        await owner.wait_closed()

    async def test_revoked_completed_acquisition_cannot_redisclose_a_channel(self):
        owner, acp = await self.owner_peer(lambda ws: ws.wait_closed())
        acquisition = acp.connect()
        await acquisition
        owner.revoke()
        with self.assertRaises(AcpClosedError):
            await acquisition
        await owner.wait_closed()

    async def test_revoke_during_ready_receive_drops_future_disclosure(self):
        from egregore_nexus.acp_channel import AcpChannel
        receive_ready = asyncio.Event(); deliver = asyncio.Event(); finish_close = asyncio.Event()
        original_start = AcpChannel._start
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","method":"session/update","params":{"private":true}}')
            await ws.wait_closed()
        owner, acp = await self.owner_peer(peer)
        def gated_start(channel):
            receive = channel._socket.recv; close = channel._socket.close
            async def gated_receive():
                raw = await receive(); receive_ready.set(); await deliver.wait(); return raw
            async def gated_close():
                await finish_close.wait(); await close()
            channel._socket.recv = gated_receive; channel._socket.close = gated_close
            original_start(channel)
        with patch.object(AcpChannel, '_start', gated_start):
            channel = await acp.connect()
        await asyncio.wait_for(receive_ready.wait(), 1)
        try:
            owner.revoke(); deliver.set()
            await asyncio.sleep(0); await asyncio.sleep(0)
            self.assertFalse(channel._updates.queue, 'receive completed after revocation must not queue private data')
            with self.assertRaises(StopAsyncIteration):
                await anext(channel.updates())
        finally:
            finish_close.set(); deliver.set(); await owner.wait_closed()

    async def test_revoke_before_ready_response_waiter_resumes_cannot_disclose_result(self):
        received = asyncio.Event()
        async def peer(ws):
            await ws.recv(); received.set(); await ws.wait_closed()
        owner, acp = await self.owner_peer(peer)
        channel = await acp.connect()
        from egregore_nexus.acp_json import parse_acp
        # Settle the existing response future and revoke synchronously before the
        # application's shield waiter resumes: disclosure is a separate boundary.
        waiter = asyncio.create_task(channel.request_raw('{"jsonrpc":"2.0","id":"owned","method":"fixture/read","params":{}}'))
        try:
            await asyncio.wait_for(received.wait(), 1)
            pending = channel._pending['s:owned']
            pending.result.set_result(parse_acp('{"jsonrpc":"2.0","id":"owned","result":{"private":true}}'))
            owner.revoke()
            with self.assertRaises(AcpClosedError):
                await waiter
        finally:
            await owner.wait_closed(); await asyncio.gather(waiter, return_exceptions=True)

    async def test_revoke_during_handshake_cancels_and_joins_acquisition(self):
        started = asyncio.Event(); release = asyncio.Event()
        async def handshake(connection, request):
            started.set(); await release.wait()
        owner, acp = await self.owner_peer(lambda ws: ws.wait_closed(), process_request=handshake)
        async def acquire(): return await acp.connect()
        acquiring = asyncio.create_task(acquire())
        try:
            await asyncio.wait_for(started.wait(), 1)
            self.assertTrue(owner._acp_connections)
            owner.revoke()
            with self.assertRaises((AcpClosedError, asyncio.CancelledError)):
                await acquiring
            await asyncio.wait_for(owner.wait_closed(), 1)
            self.assertFalse(owner._acp_connections or owner._acp_connecting or owner._acp_channels)
        finally:
            release.set(); await asyncio.gather(acquiring, return_exceptions=True)

    async def test_late_ready_socket_is_owned_and_joined_after_revoke_and_close_waiter_cancel(self):
        from egregore_nexus import acp_transport
        ready = asyncio.Event(); cancelled = asyncio.Event(); release = asyncio.Event(); closed = asyncio.Event()
        async def peer(ws):
            await ws.wait_closed(); closed.set()
        owner, acp = await self.owner_peer(peer)
        original = acp_transport.open_authenticated_socket
        async def late_ready(*args):
            socket = await original(*args)
            ready.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                cancelled.set(); await release.wait()
            return socket
        async def acquire(): return await acp.connect()
        with patch.object(acp_transport, 'open_authenticated_socket', late_ready):
            acquiring = asyncio.create_task(acquire())
            await asyncio.wait_for(ready.wait(), 1)
            owner.revoke()
            await asyncio.wait_for(cancelled.wait(), 1)
            closing = asyncio.create_task(owner.close())
            await asyncio.sleep(0); closing.cancel()
            with self.assertRaises(asyncio.CancelledError): await closing
            joined = asyncio.create_task(owner.wait_closed())
            try:
                await asyncio.sleep(0)
                self.assertFalse(joined.done())
                self.assertTrue(owner._acp_connecting)
                self.assertFalse(closed.is_set())
            finally:
                release.set()
                await asyncio.wait_for(joined, 1)
                await asyncio.gather(acquiring, return_exceptions=True)
        await asyncio.wait_for(closed.wait(), 1)
        self.assertFalse(owner._acp_channels or owner._acp_connections or owner._acp_connecting or owner._acp_socket_cleanups)

    async def test_caller_cancellation_during_owned_ready_socket_cleanup_does_not_lose_join(self):
        import egregore_nexus.acp_channel as module
        from egregore_nexus import acp_transport
        cleaning = asyncio.Event(); release = asyncio.Event(); closed = asyncio.Event()
        async def peer(ws):
            await ws.wait_closed(); closed.set()
        owner, acp = await self.owner_peer(peer)
        original = acp_transport.open_authenticated_socket
        async def gated_open(*args):
            socket = await original(*args)
            close = socket.close
            async def gated_close():
                cleaning.set(); await release.wait(); await close()
            socket.close = gated_close
            return socket
        async def acquire(): return await acp.connect()
        with patch.object(acp_transport, 'open_authenticated_socket', gated_open), patch.object(module, 'AcpChannel', side_effect=RuntimeError('construction fixture')):
            acquiring = asyncio.create_task(acquire())
            await asyncio.wait_for(cleaning.wait(), 1)
            acquiring.cancel()
            await asyncio.gather(acquiring, return_exceptions=True)
            owner.revoke()
            joined = asyncio.create_task(owner.wait_closed())
            try:
                await asyncio.sleep(0)
                self.assertFalse(joined.done())
                self.assertTrue(owner._acp_socket_cleanups)
            finally:
                release.set(); await asyncio.wait_for(joined, 1)
        await asyncio.wait_for(closed.wait(), 1)
        self.assertFalse(owner._acp_socket_cleanups or owner._acp_connecting)

    async def test_acquisition_ownership_precedes_independently_polling_task_creation(self):
        owner, acp = await self.owner_peer(lambda ws: ws.wait_closed())
        original = asyncio.create_task
        observed = []
        def spawn(coro, *, name=None, **kwargs):
            if name == 'nexus-acp-connect':
                observed.append(bool(owner._acp_connections))
                owner.revoke()
            return original(coro, name=name, **kwargs)
        with patch('egregore_nexus.acp_channel.asyncio.create_task', spawn):
            with self.assertRaises((AcpClosedError, asyncio.CancelledError)):
                await acp.connect()
        await owner.wait_closed()
        self.assertEqual(observed, [True])

    async def test_blocked_write_does_not_allow_queued_callback_answer_or_update_after_revoke(self):
        blocked = asyncio.Event(); release = asyncio.Event(); callback = asyncio.Event(); sent = asyncio.Event()
        native = []
        async def peer(ws):
            await sent.wait()
            await ws.send('{"jsonrpc":"2.0","method":"session/update","params":{}}')
            await ws.send('{"jsonrpc":"2.0","id":"permission","method":"session/request_permission","params":{"options":[]}}')
            async for raw in ws: native.append(raw)
        async def permission(frame, context):
            callback.set(); return {'outcome': {'outcome':'cancelled'}}
        owner, acp = await self.owner_peer(peer)
        channel = await acp.connect(on_permission=permission)
        send = channel._socket.send
        async def gated_send(raw):
            blocked.set(); await release.wait(); await send(raw)
        channel._socket.send = gated_send
        write = asyncio.create_task(channel.send_raw('{"jsonrpc":"2.0","method":"fixture/blocked"}'))
        try:
            await asyncio.wait_for(blocked.wait(), 1); sent.set()
            await asyncio.wait_for(callback.wait(), 1)
            self.assertTrue(channel._updates.queue)
            owner.revoke()
            await asyncio.wait_for(owner.wait_closed(), 1)
            self.assertFalse(channel._updates.queue or channel._tickets or owner._acp_handler_tasks)
            with self.assertRaises(AcpClosedError): await write
            self.assertEqual(native, [], 'blocked admission may be unknown, but queued callback answer must not start')
        finally:
            release.set(); await asyncio.gather(write, return_exceptions=True)

    async def test_noncooperative_handler_reports_incomplete_then_wait_closed_joins(self):
        entered = asyncio.Event(); release = asyncio.Event(); aborted = asyncio.Event()
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","id":"permission","method":"session/request_permission","params":{"options":[]}}')
            await ws.wait_closed()
        async def handler(frame, context):
            entered.set()
            try: await release.wait()
            except asyncio.CancelledError:
                self.assertTrue(context.aborted.is_set()); aborted.set(); await release.wait()
            return {'outcome': {'outcome':'cancelled'}}
        owner, acp = await self.owner_peer(peer)
        await acp.connect(on_permission=handler, handler_shutdown_timeout=.01)
        await asyncio.wait_for(entered.wait(), 1)
        owner.revoke()
        try:
            with self.assertRaises(AcpIncompleteCloseError): await owner.close()
            self.assertTrue(aborted.is_set())
            self.assertTrue(owner._acp_channels and owner._acp_handler_tasks)
            joined = asyncio.create_task(owner.wait_closed())
            await asyncio.sleep(0)
            self.assertFalse(joined.done())
            joined.cancel()
            with self.assertRaises(asyncio.CancelledError): await joined
            self.assertTrue(owner._acp_handler_tasks, 'cancelled join waiter cannot abandon handler ownership')
        finally:
            release.set(); await asyncio.wait_for(owner.wait_closed(), 1)
        self.assertFalse(owner._acp_channels or owner._acp_handler_tasks)

    async def test_handler_budget_is_shared_across_owner_channels_and_stays_charged_until_join(self):
        release = asyncio.Event(); sixteen = asyncio.Event(); started = []
        peers = []
        async def peer(ws):
            peers.append(ws)
            await ws.wait_closed()
        async def handler(frame, context):
            started.append(frame)
            if len(started) == 16: sixteen.set()
            try: await release.wait()
            except asyncio.CancelledError: await release.wait()
            return {'outcome': {'outcome':'cancelled'}}
        owner, acp = await self.owner_peer(peer)
        first = await acp.connect(on_permission=handler, handler_shutdown_timeout=.01)
        second = await acp.connect(on_permission=handler, handler_shutdown_timeout=.01)
        try:
            for number in range(16):
                await peers[0].send('{"jsonrpc":"2.0","id":' + str(number) + ',"method":"session/request_permission","params":{"options":[]}}')
            await asyncio.wait_for(sixteen.wait(), 1)
            self.assertEqual(len(owner._acp_handler_tasks), 16)
            await peers[1].send('{"jsonrpc":"2.0","id":"overflow","method":"session/request_permission","params":{"options":[]}}')
            await asyncio.wait_for(second._started_close.wait(), 1)
            self.assertEqual(len(started), 16)
            self.assertEqual(len(owner._acp_handler_tasks), 16)
            owner.revoke()
            with self.assertRaises(AcpIncompleteCloseError): await owner.close()
            self.assertEqual(len(owner._acp_handler_tasks), 16)
            self.assertTrue(first._handler_tasks)
        finally:
            release.set(); await asyncio.wait_for(owner.wait_closed(), 1)
        self.assertFalse(owner._acp_handler_tasks)

    async def test_owner_close_retries_incomplete_join_without_recancelling_application(self):
        entered = asyncio.Event(); cancelled = asyncio.Event(); release = asyncio.Event()
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","id":"cb","method":"fixture/handler","params":{}}')
            await ws.wait_closed()
        async def handler(frame, context):
            entered.set()
            try: await release.wait()
            except asyncio.CancelledError:
                cancelled.set(); await release.wait()
            return {}
        owner, acp = await self.owner_peer(peer)
        await acp.connect(callbacks={'fixture/handler':handler}, handler_shutdown_timeout=.01)
        await asyncio.wait_for(entered.wait(), 1)
        try:
            with self.assertRaises(AcpIncompleteCloseError): await owner.close()
            await asyncio.wait_for(cancelled.wait(), 1)
            release.set()
            await asyncio.wait_for(owner.close(), 1)
            await owner.close()
            await owner.wait_closed()
        finally:
            release.set(); await owner.wait_closed()

    async def test_no_ambient_proxy_auth_or_refresh_is_used(self):
        from egregore_nexus import acp_transport
        selected = asyncio.get_running_loop().create_future()
        async def peer(ws):
            selected.set_result(dict(ws.request.headers)); await ws.wait_closed()
        owner, acp = await self.owner_peer(peer)
        connect, connection = acp_transport.connector()
        calls = []
        def capture(url, **kwargs):
            calls.append((url, kwargs)); return connect(url, **kwargs)
        with patch.dict(os.environ, {'HTTP_PROXY':'http://127.0.0.1:1', 'HTTPS_PROXY':'http://127.0.0.1:1', 'ALL_PROXY':'http://127.0.0.1:1', 'NEXUS_API_TOKEN':'ambient-identity'}), patch.object(acp_transport, 'connector', return_value=(capture, connection)):
            async with acp.connect():
                headers = await selected
                self.assertNotIn('authorization', headers)
        self.assertEqual(len(calls), 1)
        options = calls[0][1]
        self.assertIsNone(options['proxy']); self.assertIsNone(options['compression'])
        self.assertEqual(options['max_size'], 16 << 20)
        self.assertEqual(options['max_queue'], (1, 0))
        self.assertEqual(options['write_limit'], 65536)
        self.assertIs(options['create_connection'], connection)

    async def test_eager_handler_poll_cannot_precede_shared_ownership_registration(self):
        if not hasattr(asyncio, 'eager_task_factory'):
            self.skipTest('requires Python eager task factory support')
        observed = asyncio.get_running_loop().create_future()
        trigger = asyncio.Event()
        async def peer(ws):
            await trigger.wait()
            await ws.send('{"jsonrpc":"2.0","id":"cb","method":"fixture/handler","params":{}}')
            await ws.wait_closed()
        async def handler(frame, context):
            observed.set_result(len(owner._acp_handler_tasks))
            return {}
        owner, acp = await self.owner_peer(peer)
        await acp.connect(callbacks={'fixture/handler':handler})
        create = asyncio.create_task
        def eager(coro, *, name=None, **kwargs):
            if name != 'nexus-acp-callback': return create(coro, name=name, **kwargs)
            loop = asyncio.get_running_loop(); previous = loop.get_task_factory()
            loop.set_task_factory(asyncio.eager_task_factory)
            try: return create(coro, name=name, **kwargs)
            finally: loop.set_task_factory(previous)
        with patch('egregore_nexus.acp_channel.asyncio.create_task', eager):
            trigger.set()
            self.assertEqual(await asyncio.wait_for(observed, 1), 1, 'application handler polled before its owner/budget was registered')

    async def test_cancelled_wait_closed_callers_share_one_owned_join(self):
        entered = asyncio.Event(); release = asyncio.Event()
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","id":"cb","method":"fixture/handler","params":{}}')
            await ws.wait_closed()
        async def handler(frame, context):
            entered.set()
            try: await release.wait()
            except asyncio.CancelledError: await release.wait()
            return {}
        owner, acp = await self.owner_peer(peer)
        await acp.connect(callbacks={'fixture/handler':handler}, handler_shutdown_timeout=.01)
        await asyncio.wait_for(entered.wait(), 1)
        try:
            with self.assertRaises(AcpIncompleteCloseError): await owner.close()
            for _ in range(3):
                joined = asyncio.create_task(owner.wait_closed())
                for _ in range(4): await asyncio.sleep(0)
                joined.cancel()
                await asyncio.gather(joined, return_exceptions=True)
            channel_joins = [task for task in asyncio.all_tasks()
                             if task.get_coro().__qualname__ == 'AcpChannel.wait_closed']
            self.assertEqual(len(channel_joins), 1, 'cancelled callers must not leave accumulating independent join tasks')
        finally:
            release.set(); await asyncio.wait_for(owner.wait_closed(), 1)

    async def test_failed_acquisition_task_construction_retires_registered_lens(self):
        owner = AcpClient('https://example.com', auth=AcpAuth(bearer='fixture'))
        acquisition = owner.agents.bind('agent', 'session').acp.connect()
        create = asyncio.create_task
        def fail(coro, *, name=None, **kwargs):
            if name == 'nexus-acp-connect': raise RuntimeError('fixture task construction failed')
            return create(coro, name=name, **kwargs)
        with patch('egregore_nexus.acp_channel.asyncio.create_task', fail):
            with self.assertRaisesRegex(RuntimeError, 'fixture task construction failed'):
                await acquisition
        owner.revoke(); await owner.wait_closed()
        self.assertFalse(owner._acp_connections, 'failed task construction retained the target/callback lens')

    async def test_successful_close_also_joins_an_already_registered_wait_closed(self):
        owner = AcpClient('https://example.com', auth=AcpAuth(bearer='fixture'))
        waiter = asyncio.create_task(owner.wait_closed())
        await asyncio.sleep(0)
        try:
            await owner.close()
            self.assertTrue(owner._join_task.done(), 'successful close left its registered join task polling')
        finally:
            await waiter

    async def test_eager_reentrant_revoke_joins_acquisition_before_task_publication(self):
        if not hasattr(asyncio, 'eager_task_factory'):
            self.skipTest('requires Python eager task factory support')
        entered = asyncio.Event(); release = asyncio.Event()
        async def handshake(connection, request):
            entered.set(); await release.wait()
        owner, acp = await self.owner_peer(lambda ws: ws.wait_closed(), process_request=handshake)
        create = asyncio.create_task
        prematurely_complete = []
        def reentrant(coro, *, name=None, **kwargs):
            task = create(coro, name=name, **kwargs)
            if name == 'nexus-acp-connect':
                owner.revoke()  # task has started, but _Connection.task isn't assigned yet.
                prematurely_complete.append(owner._close_task.done())
            return task
        async def acquire(): return await acp.connect()
        loop = asyncio.get_running_loop(); previous = loop.get_task_factory()
        acquiring = closing = reached = None
        try:
            loop.set_task_factory(asyncio.eager_task_factory)
            with patch('egregore_nexus.acp_channel.asyncio.create_task', reentrant):
                acquiring = create(acquire())
                reached = create(entered.wait())
                done, _ = await asyncio.wait((acquiring, reached), timeout=1, return_when=asyncio.FIRST_COMPLETED)
                self.assertTrue(done, 'acquisition neither retired nor reached the actual peer')
                closing = create(owner.close())
                if not acquiring.done():
                    self.assertFalse(closing.done(), 'close returned while the registered handshake was pending')
                self.assertEqual(prematurely_complete, [False], 'drain ignored the registered pre-task lens')
        finally:
            release.set()
            if reached is not None: reached.cancel()
            await asyncio.gather(*(task for task in (acquiring, closing, reached) if task is not None), return_exceptions=True)
            await owner.close(); await owner.wait_closed()
            loop.set_task_factory(previous)
        self.assertFalse(owner._acp_connections or owner._acp_connecting or owner._acp_channels or owner._acp_socket_cleanups)

    async def test_reentrant_revoke_then_task_construction_failure_releases_join_reservation(self):
        if not hasattr(asyncio, 'eager_task_factory'):
            self.skipTest('requires Python eager task factory support')
        owner = AcpClient('https://example.com', auth=AcpAuth(bearer='fixture'))
        acquisition = owner.agents.bind('agent', 'session').acp.connect()
        create = asyncio.create_task
        def fail(coro, *, name=None, **kwargs):
            if name == 'nexus-acp-connect':
                owner.revoke()
                self.assertFalse(owner._close_task.done())
                raise RuntimeError('fixture task construction failed')
            return create(coro, name=name, **kwargs)
        loop = asyncio.get_running_loop(); previous = loop.get_task_factory()
        try:
            loop.set_task_factory(asyncio.eager_task_factory)
            with patch('egregore_nexus.acp_channel.asyncio.create_task', fail):
                with self.assertRaisesRegex(RuntimeError, 'fixture task construction failed'):
                    await acquisition
            await asyncio.wait_for(owner.close(), 1)
            await owner.wait_closed()
        finally:
            loop.set_task_factory(previous)
        self.assertFalse(owner._acp_connections or owner._acp_connecting)
