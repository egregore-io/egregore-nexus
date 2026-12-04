import asyncio
from collections.abc import Mapping
import json
import unittest
from unittest.mock import patch

import httpx
from websockets.asyncio.server import serve

from egregore_nexus import Client


async def receive(ws):
    return json.loads(await ws.recv())


class AcpChannelTests(unittest.IsolatedAsyncioTestCase):
    async def test_bootstrap_intent_is_explicit_and_primary_attach_is_zero_send(self):
        observed = []
        async def peer(ws):
            observed.append(ws.request.path)
            async for raw in ws:
                request = json.loads(raw)
                await ws.send(json.dumps({'jsonrpc':'2.0', 'id':request['id'], 'result':{}}))
        acp = await self.fixture(peer)
        async with acp.connect(intent='initial-launch-authentication') as channel:
            self.assertEqual(channel.intent, 'initial-launch-authentication')
            with self.assertRaises(ValueError): channel.attach_existing()
            await channel.request_raw('{"jsonrpc":"2.0","id":-0,"method":"authenticate","params":{"methodId":"offered"}}')
        self.assertEqual(observed, ['/api/v1/agents/a%2F%E6%97%A5%E6%9C%AC%E8%AA%9E/acp?expectedSessionId=exact%20session&intent=initial-launch-authentication'])

    async def test_invalid_bootstrap_intent_has_no_connection_attempt(self):
        acp = self.client.agents.bind('agent', 'session').acp
        for intent in [None, '', 'primary', 'initial-launch-authentication&extra=true', 1, False]:
            with self.assertRaises((ValueError, TypeError)):
                acp.connect(intent=intent)
        self.assertEqual(len(self.client._acp_connecting), 0)

    async def test_named_initialize_default_boolean_capability_preserves_explicit_opt_outs(self):
        captured = []
        async def peer(ws):
            async for raw in ws:
                request = json.loads(raw); captured.append(request['params']['clientCapabilities'])
                await ws.send(json.dumps({'jsonrpc':'2.0', 'id':request['id'], 'result':{'protocolVersion':1}}))
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            await channel.initialize()
            self.assertEqual(captured[-1], {'session':{'configOptions':{'boolean':{}}}})
            for capabilities in [{}, None, {'session':None}, {'session':{'configOptions':{'boolean':None}}}]:
                await channel.initialize(client_capabilities=capabilities)
                self.assertEqual(captured[-1], {} if capabilities is None else capabilities)

    async def asyncSetUp(self):
        self.client = Client('http://127.0.0.1', 'fixture-token')
        self.assertTrue(hasattr(self.client, 'agents'), 'owned duplex agent API is missing')
        self.addAsyncCleanup(self.client.close)

    async def fixture(self, handler):
        server = await serve(handler, '127.0.0.1', 0, compression=None, max_size=16 * 1024 * 1024)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        self.client._gateway = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
        return self.client.agents.bind('a/日本語', 'exact session').acp

    async def test_prompt_permission_updates_and_exact_raw_while_prompt_pending(self):
        trace = []
        async def peer(ws):
            self.assertEqual(ws.request.path, '/api/v1/agents/a%2F%E6%97%A5%E6%9C%AC%E8%AA%9E/acp?expectedSessionId=exact%20session')
            self.assertEqual(ws.request.headers['authorization'], 'Bearer fixture-token')
            self.assertNotIn('cookie', ws.request.headers)
            init = await receive(ws); trace.append(init['method'])
            await ws.send(json.dumps({'jsonrpc':'2.0','id':init['id'],'result':{'protocolVersion':1,'agentCapabilities':{}}}))
            prompt = await receive(ws); trace.append(prompt['method'])
            await ws.send('{"jsonrpc":"2.0","id":9007199254740993,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[{"optionId":"日本語","name":"Allow","kind":"allow_once"}]},"_meta":{"large":1e400}}')
            answer = await ws.recv(); trace.append(answer)
            self.assertIn('"id":9007199254740993', answer)
            self.assertEqual(json.loads(answer)['result']['outcome'], {'outcome':'selected','optionId':'日本語'})
            await ws.send('{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"chunk"}}},"_meta":{"n":1e400}}')
            await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(prompt['id']) + ',"result":{"stopReason":"cancelled","_meta":{"big":9007199254740993}}}')
            await ws.wait_closed()
        async def permission(frame, context):
            self.assertFalse(context.aborted.is_set())
            self.assertEqual(frame.value['_meta']['large'].token, '1e400')
            return {'outcome': {'outcome':'selected','optionId':'日本語'}}
        acp = await self.fixture(peer)
        async with acp.connect(on_permission=permission) as channel:
            self.assertEqual(trace, [])  # connect does not initialize implicitly.
            result = await channel.initialize()
            self.assertEqual(result['protocolVersion'].token, '1')
            session = channel.attach_existing()
            self.assertEqual(session.session_id, 'primary')
            result = await session.prompt([{'type':'text','text':'hello'}])
            self.assertEqual(result['stopReason'], 'cancelled')
            self.assertEqual(result['_meta']['big'].token, '9007199254740993')
            updates = channel.updates()
            update = await anext(updates)
            self.assertIn('1e400', update.raw)
            await updates.aclose()
        self.assertEqual(trace[:2], ['initialize','session/prompt'])

    async def test_missing_throwing_or_unoffered_permission_never_approves(self):
        for mode in ['missing', 'throws', 'unoffered']:
            observed = asyncio.Future()
            async def peer(ws):
                await ws.send('{"jsonrpc":"2.0","id":null,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[{"optionId":"yes","name":"Allow","kind":"allow_once"}]}}')
                observed.set_result(await receive(ws))
                await ws.wait_closed()
            async def permission(frame, context):
                if mode == 'throws': raise RuntimeError('private')
                return {'outcome': {'outcome':'selected','optionId':'not-offered'}}
            acp = await self.fixture(peer)
            async with acp.connect(on_permission=None if mode == 'missing' else permission):
                answer = await asyncio.wait_for(observed, 1)
                self.assertIsNone(answer['id'])
                self.assertEqual(answer['result']['outcome'], {'outcome':'cancelled'})

    async def test_pull_ticket_is_exact_one_shot_and_unknown_method_is_unsupported(self):
        answers = asyncio.Future()
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","id":-0,"method":"fixture/callback","params":{"opaque":true}}')
            answers.set_result(await ws.recv())
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect(callbacks={'fixture/callback': None}) as channel:
            tickets = channel.callbacks()
            ticket = await asyncio.wait_for(anext(tickets), 1)
            await ticket.answer_raw('{"jsonrpc":"2.0","id":0e0,"result":{"exact":1e400}}')
            self.assertIn('1e400', await answers)
            with self.assertRaises(Exception):
                await ticket.answer_raw('{"jsonrpc":"2.0","id":0,"result":{}}')
            await tickets.aclose()

    async def test_aborted_emitted_request_stays_correlated_without_cancel_or_replay(self):
        received = asyncio.Event(); release = asyncio.Event(); observations = []
        async def peer(ws):
            raw = await ws.recv(); observations.append(raw); received.set()
            await release.wait()
            await ws.send('{"jsonrpc":"2.0","id":1.0,"result":{"ok":true}}')
            observations.append(await ws.recv())
            await ws.send('{"jsonrpc":"2.0","id":1,"result":{}}')
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            raw = '{"jsonrpc":"2.0","id":1e0,"method":"fixture/pending","params":{}}'
            pending = asyncio.create_task(channel.request_raw(raw))
            await received.wait(); pending.cancel()
            with self.assertRaises(asyncio.CancelledError): await pending
            with self.assertRaises(Exception): await channel.request_raw(raw)
            release.set()
            for _ in range(100):
                if not channel.pending_count: break
                await asyncio.sleep(.001)
            await channel.request_raw(raw)
        self.assertEqual(observations, [raw, raw])

    async def test_unowned_response_and_binary_fail_closed(self):
        for raw in ['{"jsonrpc":"2.0","id":"unowned","result":{}}', b'{}']:
            async def peer(ws):
                await ws.send(raw)
                await ws.wait_closed()
            acp = await self.fixture(peer)
            async with acp.connect() as channel:
                await asyncio.wait_for(channel.wait_closed(), 1)
                with self.assertRaises(Exception): await channel.send_raw('{"jsonrpc":"2.0","method":"fixture/no"}')

    async def test_noncooperative_handler_close_is_visible_then_can_be_joined(self):
        from egregore_nexus.acp_channel import AcpIncompleteCloseError
        entered = asyncio.Event(); release = asyncio.Event(); socket_closed = asyncio.Event(); late = []
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","id":"p","method":"session/request_permission","params":{"options":[]}}')
            try:
                async for message in ws: late.append(message)
            finally: socket_closed.set()
        async def permission(frame, context):
            entered.set()
            while not release.is_set():
                try: await release.wait()
                except asyncio.CancelledError: pass
            self.assertTrue(context.aborted.is_set())
            return {'outcome': {'outcome':'cancelled'}}
        acp = await self.fixture(peer)
        channel = await acp.connect(on_permission=permission, handler_shutdown_timeout=.01)
        await entered.wait()
        try:
            with self.assertRaises(AcpIncompleteCloseError): await channel.close()
            await asyncio.wait_for(socket_closed.wait(), 1)
            self.assertIn(channel, self.client._acp_channels)
            self.assertEqual(channel.handler_count, 1)
            self.assertEqual(late, [])
        finally:
            release.set()
            await asyncio.wait_for(channel.wait_closed(), 1)
            await channel.close()
        self.assertNotIn(channel, self.client._acp_channels)

    async def test_client_close_joins_channels_but_not_borrowed_http(self):
        closed = asyncio.Event()
        async def peer(ws):
            await ws.wait_closed(); closed.set()
        acp = await self.fixture(peer)
        async with httpx.AsyncClient() as http:
            self.client._http = http; self.client._owns_http = False
            channel = await acp.connect()
            await self.client.close()
            await asyncio.wait_for(closed.wait(), 1)
            self.assertFalse(http.is_closed)
            self.assertEqual(channel.handler_count, 0)

    async def test_full_control_reserve_admits_cancel_with_data_pending(self):
        observed = asyncio.Future()
        async def peer(ws):
            raw = await ws.recv()
            self.assertGreater(len(raw), 1024 * 1024)
            observed.set_result(await ws.recv())
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            large = '{"jsonrpc":"2.0","id":"held","method":"fixture/pending","params":{"blob":"' + 'x' * (16 * 1024 * 1024 - 200) + '"}}'
            await channel.send_raw(large)
            with self.assertRaises(Exception): await channel.send_raw('{"jsonrpc":"2.0","id":"extra","method":"fixture/pending","params":{"blob":"' + 'x' * 300 + '"}}')
            await channel.attach_existing().cancel()
            self.assertEqual(json.loads(await observed)['method'], 'session/cancel')

    async def test_self_cancelled_permission_handler_returns_cancelled_not_silence(self):
        answer = asyncio.Future()
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","id":"p","method":"session/request_permission","params":{"options":[]}}')
            try: answer.set_result(await ws.recv())
            except Exception: pass
            await ws.wait_closed()
        async def handler(frame, context):
            raise asyncio.CancelledError()
        acp = await self.fixture(peer)
        async with acp.connect(on_permission=handler):
            reply = json.loads(await asyncio.wait_for(answer, .3))
            self.assertEqual(reply['result']['outcome']['outcome'], 'cancelled')

    async def test_settled_requests_are_not_still_retained_in_network_task_locals(self):
        async def peer(ws):
            request = await receive(ws)
            await ws.send(json.dumps({'jsonrpc':'2.0','id':request['id'],'result':{}}))
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            await channel.request('fixture/settle', {'private':'must-not-remain'})
            await asyncio.sleep(.01)
            writer_locals = channel._writer_task.get_coro().cr_frame.f_locals
            reader_locals = channel._reader_task.get_coro().cr_frame.f_locals
            self.assertNotIn('frame', writer_locals)
            self.assertNotIn('pending', reader_locals)

    async def test_receive_and_permission_dispatch_progress_while_writer_blocked(self):
        send_callback = asyncio.Event(); handled = asyncio.Event(); blocked = asyncio.Event(); release = asyncio.Event()
        async def peer(ws):
            prompt = await receive(ws)
            await send_callback.wait()
            await ws.send('{"jsonrpc":"2.0","id":"cb","method":"session/request_permission","params":{"options":[]}}')
            self.assertEqual((await receive(ws))['method'], 'fixture/blocked')
            self.assertEqual((await receive(ws))['result']['outcome']['outcome'], 'cancelled')
            await ws.send(json.dumps({'jsonrpc':'2.0','id':prompt['id'],'result':{'stopReason':'end_turn'}}))
            await ws.wait_closed()
        async def permission(frame, context):
            handled.set()
            return {'outcome': {'outcome':'cancelled'}}
        acp = await self.fixture(peer)
        async with acp.connect(on_permission=permission) as channel:
            original_send = channel._socket.send
            async def gated_send(raw):
                if 'fixture/blocked' in raw:
                    blocked.set(); await release.wait()
                await original_send(raw)
            channel._socket.send = gated_send
            prompt = asyncio.create_task(channel.attach_existing().prompt([]))
            await asyncio.sleep(.01)
            write = asyncio.create_task(channel.send_raw('{"jsonrpc":"2.0","method":"fixture/blocked"}'))
            await blocked.wait(); send_callback.set()
            try:
                await asyncio.wait_for(handled.wait(), 1)
                self.assertFalse(prompt.done())
                self.assertGreater(channel._in.bytes, 0)  # Original callback held through control write.
            finally: release.set()
            await write
            self.assertEqual((await prompt)['stopReason'], 'end_turn')

    async def test_explicit_pull_permission_validates_before_consumption_and_closes_revoked(self):
        answer = asyncio.Future()
        async def peer(ws):
            await ws.send('{"jsonrpc":"2.0","id":"p","method":"session/request_permission","params":{"options":[{"optionId":"yes"}]}}')
            answer.set_result(await receive(ws))
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect(callbacks={'session/request_permission':None}) as channel:
            tickets = channel.callbacks()
            ticket = await anext(tickets)
            with self.assertRaises(Exception):
                await ticket.answer({'outcome': {'outcome':'selected','optionId':'foreign'}})
            await ticket.answer({'outcome': {'outcome':'selected','optionId':'yes'}})
            self.assertEqual((await answer)['result']['outcome']['optionId'], 'yes')
            await tickets.aclose()
        with self.assertRaises(Exception): await ticket.answer({'outcome': {'outcome':'cancelled'}})

    async def test_native_error_envelope_remains_lossless_and_exception_sanitized(self):
        from egregore_nexus.acp_channel import AcpRemoteError
        async def peer(ws):
            async for raw in ws:
                request = json.loads(raw)
                await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"error":{"code":-32601,"message":"private-provider-error","data":{"large":1e400,"nil":null}}}')
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            response = await channel.request_raw('{"jsonrpc":"2.0","id":null,"method":"session/new","params":{}}')
            self.assertIn('1e400', response.raw)
            self.assertEqual(response.value['error']['data']['large'].token, '1e400')
            with self.assertRaises(AcpRemoteError) as caught: await channel.request('session/new', {})
            self.assertNotIn('private-provider-error', str(caught.exception))
            self.assertEqual(caught.exception.message, 'private-provider-error')

    async def test_unconsumed_notifications_fail_closed_at_retained_data_slots(self):
        from egregore_nexus.acp_channel import AcpCapacityError
        send = asyncio.Event()
        async def peer(ws):
            await send.wait()
            for index in range(15):
                await ws.send('{"jsonrpc":"2.0","method":"fixture/update","params":{"index":' + str(index) + '}}')
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            send.set()
            await asyncio.wait_for(channel.wait_closed(), 1)
            self.assertTrue(channel._closing)
            with self.assertRaises(AcpCapacityError): await anext(channel.updates())

    async def test_package_exposes_lossless_duplex_types_lazily(self):
        import egregore_nexus as sdk
        for name in ['AcpChannel', 'AcpFrame', 'JsonNumber', 'AcpIncompleteCloseError', 'AcpRemoteError']:
            self.assertTrue(hasattr(sdk, name), name + ' should be a public lazy export')

    async def test_optional_dependency_error_is_lazy_and_clear(self):
        from egregore_nexus.acp_transport import AcpFeatureError
        with patch.dict('sys.modules', {'websockets':None}):
            binding = self.client.agents.bind('a', 's')
            with self.assertRaisesRegex(AcpFeatureError, r'\[acp\]'):
                await binding.acp.connect()

    async def test_redirect_is_not_followed_and_bearer_never_leaves_exact_endpoint(self):
        target_connections = []
        async def target(reader, writer):
            target_connections.append(True)
            writer.close(); await writer.wait_closed()
        target_server = await asyncio.start_server(target, '127.0.0.1', 0)
        self.addAsyncCleanup(target_server.wait_closed)
        self.addCleanup(target_server.close)
        target_url = 'ws://127.0.0.1:' + str(target_server.sockets[0].getsockname()[1]) + '/stolen'
        attempts = []
        async def redirect(connection, request):
            attempts.append(request.headers['authorization'])
            response = connection.respond(302, 'private redirect body')
            response.headers['Location'] = target_url
            return response
        server = await serve(lambda ws: ws.wait_closed(), '127.0.0.1', 0, process_request=redirect)
        self.addAsyncCleanup(server.wait_closed); self.addCleanup(server.close)
        self.client._gateway = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
        with self.assertRaises(Exception) as caught: await self.client.agents.bind('a', 's').acp.connect()
        self.assertNotIn('private redirect body', str(caught.exception))
        self.assertEqual(attempts, ['Bearer fixture-token'])
        self.assertEqual(target_connections, [])

    async def test_callback_cancelled_before_handler_first_poll_releases_ticket(self):
        from egregore_nexus.acp_json import parse_acp
        async def peer(ws): await ws.wait_closed()
        async def permission(frame, context):
            self.fail('handler must not run after immediate revocation')
        acp = await self.fixture(peer)
        channel = await acp.connect(on_permission=permission)
        frame = parse_acp('{"jsonrpc":"2.0","id":"early","method":"session/request_permission","params":{"options":[]}}')
        channel._callback(frame, channel._in.acquire(len(frame.raw), True))
        channel._start_close()  # Before the newly owned handler task's first poll.
        await channel.close()
        self.assertEqual(channel._tickets, {})
        self.assertEqual(channel._in.bytes, 0)

    async def test_fragment_staging_has_finite_count_even_for_empty_fragments(self):
        async def peer(ws):
            try: await ws.send([''] * 1025)
            except Exception: pass
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            await asyncio.wait_for(channel.wait_closed(), 1)
            self.assertTrue(channel._closing)

    async def test_full_frame_control_metadata_uses_reserved_bytes(self):
        asyncio.get_running_loop().slow_callback_duration = 3
        answered = asyncio.Future()
        async def peer(ws):
            await ws.recv()  # Retained emitted data request fills ordinary byte allocation.
            await ws.send('{"jsonrpc":"2.0","id":"cb","method":"session/request_permission","params":{"options":[]}}')
            response = await ws.recv()
            answered.set_result(len(response.encode()))
            self.assertEqual(json.loads(response)['result']['outcome']['outcome'], 'cancelled')
            await ws.wait_closed()
        async def permission(frame, context):
            return {'outcome': {'outcome':'cancelled'}, '_meta': {'blob':'x' * (16 * 1024 * 1024 - 200)}}
        acp = await self.fixture(peer)
        async with acp.connect(on_permission=permission) as channel:
            await channel.send_raw('{"jsonrpc":"2.0","id":"held","method":"fixture/pending","params":{"blob":"' + 'x' * (16 * 1024 * 1024 - 200) + '"}}')
            size = await asyncio.wait_for(answered, 3)
            self.assertGreater(size, 16 * 1024 * 1024 - 500)
            self.assertLessEqual(size, 16 * 1024 * 1024)

    async def test_client_close_reports_all_incomplete_channels_and_still_closes_http(self):
        from egregore_nexus.acp_channel import AcpIncompleteCloseError
        class Incomplete:
            async def close(inner): raise AcpIncompleteCloseError(1)
        first, second = Incomplete(), Incomplete()
        self.client._acp_channels.update((first, second))
        try:
            with self.assertRaises(Exception) as caught: await self.client.close()
            self.assertEqual(len(caught.exception.errors), 2)
            self.assertTrue(self.client._http.is_closed)
        finally:
            self.client._acp_channels.clear()

    async def test_callback_mapping_failure_before_capture_has_zero_socket_effects(self):
        opened = asyncio.Event(); closed = asyncio.Event()
        async def peer(ws):
            opened.set()
            await ws.wait_closed(); closed.set()
        async def handler(frame, context): return {}
        class FailingCallbacks(Mapping):
            def __len__(self): return 1
            def __getitem__(self, key): return handler
            def items(self): return [('fixture/callback', handler)]
            def __iter__(self): raise RuntimeError('caller capture failure')
        acp = await self.fixture(peer)
        with self.assertRaisesRegex(RuntimeError, 'caller capture failure'):
            await acp.connect(callbacks=FailingCallbacks())
        await self.client.close()
        self.assertFalse(opened.is_set(), 'caller Mapping must be captured before WebSocket acquisition')
        self.assertFalse(self.client._acp_channels)
        self.assertFalse(self.client._acp_connecting)

    async def test_response_does_not_release_active_write_ownership_before_flush_completes(self):
        active = asyncio.Event(); release = asyncio.Event()
        async def peer(ws):
            request = await receive(ws)
            await ws.send(json.dumps({'jsonrpc':'2.0','id':request['id'],'result':{}}))
            await ws.wait_closed()
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            original = channel._socket.send
            async def gate(raw):
                await original(raw); active.set(); await release.wait()
            channel._socket.send = gate
            raw = '{"jsonrpc":"2.0","id":"early-response","method":"fixture/early","params":{"blob":"' + 'x' * 8192 + '"}}'
            request = asyncio.create_task(channel.request_raw(raw))
            try:
                await active.wait()
                for _ in range(100):
                    if not channel.pending_count: break
                    await asyncio.sleep(.001)
                self.assertEqual(channel.pending_count, 0)
                self.assertEqual(channel._out.bytes, len(raw.encode()), 'writer still owns the encoded original after native response')
            finally:
                release.set()
                await asyncio.gather(request, return_exceptions=True)
            self.assertEqual(channel._out.bytes, 0)

    async def test_early_response_active_bytes_cannot_be_reused_by_second_data_frame(self):
        from egregore_nexus.acp_channel import AcpCapacityError
        asyncio.get_running_loop().slow_callback_duration = 3
        active = asyncio.Event(); release = asyncio.Event()
        async def peer(ws):
            first = await receive(ws)
            await ws.send(json.dumps({'jsonrpc':'2.0','id':first['id'],'result':{}}))
            async for _ in ws: pass
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            original = channel._socket.send
            async def gate(raw):
                await original(raw); active.set(); await release.wait()
            channel._socket.send = gate
            def data(identity, size):
                return '{"jsonrpc":"2.0","id":"' + identity + '","method":"fixture/early","params":{"blob":"' + 'x' * size + '"}}'
            first_raw = data('first', 8 * 1024 * 1024)
            first = asyncio.create_task(channel.request_raw(first_raw))
            second = control = None
            try:
                await active.wait()
                for _ in range(100):
                    if not channel.pending_count: break
                    await asyncio.sleep(.001)
                second = asyncio.create_task(channel.send_raw(data('second', 16 * 1024 * 1024 - 256)))
                for _ in range(5): await asyncio.sleep(0)
                self.assertTrue(second.done(), 'over-budget data must refuse without waiting on blocked writer')
                self.assertIsInstance(second.exception(), AcpCapacityError)
                control_raw = '{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary","_meta":{"blob":"' + 'x' * (16 * 1024 * 1024 - 256) + '"}}}'
                control = asyncio.create_task(channel.send_raw(control_raw))
                for _ in range(5): await asyncio.sleep(0)
                self.assertEqual(channel._out.bytes, len(first_raw.encode()) + len(control_raw.encode()))
                self.assertLessEqual(channel._out.bytes, 32 * 1024 * 1024)
            finally:
                release.set()
                await channel.close()
                await asyncio.gather(*(task for task in (first, second, control) if task is not None), return_exceptions=True)

    async def test_ready_socket_is_close_joined_on_construction_or_start_failure(self):
        from egregore_nexus.acp_channel import AcpChannel
        for location in ['constructor', 'start']:
            opened = asyncio.Event(); closed = asyncio.Event()
            async def peer(ws):
                opened.set(); await ws.wait_closed(); closed.set()
            acp = await self.fixture(peer)
            guard = (patch('egregore_nexus.acp_channel.AcpChannel', side_effect=RuntimeError('assembly failure'))
                     if location == 'constructor' else patch.object(AcpChannel, '_start', side_effect=RuntimeError('assembly failure')))
            with guard, self.assertRaisesRegex(RuntimeError, 'assembly failure'):
                await acp.connect()
            await asyncio.wait_for(closed.wait(), 1)
            self.assertTrue(opened.is_set())
            self.assertFalse(self.client._acp_channels)
            self.assertFalse(self.client._acp_connecting)

    async def test_callback_mapping_is_captured_once_and_reentrant_close_cannot_open_socket(self):
        opened = asyncio.Event(); answered = asyncio.Future()
        async def peer(ws):
            opened.set()
            await ws.send('{"jsonrpc":"2.0","id":"cb","method":"fixture/callback","params":{}}')
            answered.set_result(await receive(ws))
            await ws.wait_closed()
        async def handler(frame, context): return {'captured':True}
        class Once(Mapping):
            def __init__(self, client=None): self.iterations = 0; self.client = client; self.closing = None
            def __len__(self): return 1
            def __getitem__(self, key): return handler
            def __iter__(self):
                self.iterations += 1
                if self.iterations > 1: raise RuntimeError('caller mapping captured twice')
                if self.client is not None:
                    self.closing = asyncio.create_task(self.client.close())
                return iter(['fixture/callback'])
        acp = await self.fixture(peer)
        once = Once()
        async with acp.connect(callbacks=once):
            self.assertTrue((await asyncio.wait_for(answered, 1))['result']['captured'])
        self.assertEqual(once.iterations, 1)
        opened.clear()
        reentrant = Once(self.client)
        with self.assertRaises((Exception, asyncio.CancelledError)):
            await acp.connect(callbacks=reentrant)
        await reentrant.closing
        self.assertFalse(opened.is_set())
        self.assertFalse(self.client._acp_channels)
        self.assertFalse(self.client._acp_connecting)

    async def test_client_close_joins_ready_socket_cleanup_despite_connect_cancellation(self):
        import egregore_nexus.acp_channel as module
        for location, cancel_connect in [('constructor', False), ('constructor', True), ('start', False), ('start', True)]:
            with self.subTest(location=location, cancel_connect=cancel_connect):
                client = self.client = Client('http://127.0.0.1', 'fixture-token')
                closed = asyncio.Event(); cleaning = asyncio.Event(); release = asyncio.Event()
                async def peer(ws):
                    await ws.wait_closed(); closed.set()
                acp = await self.fixture(peer)
                original_open = module.open_socket
                async def gated_open(*args):
                    socket = await original_open(*args)
                    original_close = socket.close
                    async def gated_close():
                        cleaning.set(); await release.wait(); await original_close()
                    socket.close = gated_close
                    return socket
                async def connect(): return await acp.connect()
                guard = (patch.object(module, 'AcpChannel', side_effect=RuntimeError('assembly failure'))
                         if location == 'constructor' else patch.object(module.AcpChannel, '_start', side_effect=RuntimeError('assembly failure')))
                with patch.object(module, 'open_socket', gated_open), guard:
                    connecting = asyncio.create_task(connect())
                    await asyncio.wait_for(cleaning.wait(), 1)
                    if cancel_connect:
                        connecting.cancel()
                        await asyncio.gather(connecting, return_exceptions=True)
                    closing = asyncio.create_task(client.close())
                    again = asyncio.create_task(client.close())
                    try:
                        with self.assertRaises(TimeoutError):
                            await asyncio.wait_for(asyncio.shield(closing), .05)
                        self.assertFalse(again.done())
                        self.assertFalse(closed.is_set())
                        self.assertTrue(client._acp_socket_cleanups or client._acp_channels)
                        closing.cancel()
                        await asyncio.gather(closing, return_exceptions=True)
                        self.assertFalse(again.done(), 'cancelling one close waiter must not cancel owned socket cleanup')
                        self.assertTrue(client._acp_socket_cleanups or client._acp_channels)
                    finally:
                        release.set()
                        await asyncio.gather(connecting, closing, again, return_exceptions=True)
                        await client.close()
                    await asyncio.wait_for(closed.wait(), 1)
                    self.assertFalse(client._acp_connecting)
                    self.assertFalse(client._acp_channels)
                    self.assertFalse(client._acp_socket_cleanups)

    async def test_write_and_pending_lease_handles_are_independently_idempotent(self):
        from egregore_nexus.acp_channel import _Budget
        budget = _Budget()
        pending = budget.acquire(100)
        writer = pending.retain()
        pending.release(); pending.release()
        self.assertEqual((budget.bytes, budget.frames), (100, 1))
        writer.release(); writer.release()
        self.assertEqual((budget.bytes, budget.frames), (0, 0))

    async def test_initialize_helper_refuses_unsupported_protocol_or_nonobject_result(self):
        from egregore_nexus.acp_json import AcpProtocolError
        for result in ['{"protocolVersion":2}', 'null', '[]', '{}', '{"protocolVersion":"1"}', '{"protocolVersion":true}', '{"protocolVersion":1.0001}', '{"protocolVersion":1e400}']:
            async def peer(ws):
                request = await receive(ws)
                await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"result":' + result + '}')
                await ws.wait_closed()
            acp = await self.fixture(peer)
            async with acp.connect() as channel:
                with self.assertRaises(AcpProtocolError): await channel.initialize()

    async def test_prompt_helper_refuses_missing_invalid_or_nonobject_stop_reason(self):
        from egregore_nexus.acp_json import AcpProtocolError
        for result in ['{"stopReason":"invented"}', 'null', '[]', '{}', '{"stopReason":1}']:
            async def peer(ws):
                request = await receive(ws)
                await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"result":' + result + '}')
                await ws.wait_closed()
            acp = await self.fixture(peer)
            async with acp.connect() as channel:
                with self.assertRaises(AcpProtocolError): await channel.attach_existing().prompt([])

    async def test_named_helpers_keep_exact_valid_protocol_tokens_metadata_and_native_errors(self):
        from egregore_nexus.acp_channel import AcpRemoteError
        async def peer(ws):
            index = 0
            async for raw in ws:
                request = json.loads(raw)
                if request['method'] == 'initialize':
                    result = '{"protocolVersion":1e0,"_meta":{"exact":1e400,"nil":null}}'
                    await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"result":' + result + '}')
                elif index < 5:
                    reason = ['end_turn','max_tokens','max_turn_requests','refusal','cancelled'][index]
                    await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"result":{"stopReason":' + json.dumps(reason) + ',"_meta":{"exact":9007199254740993}}}')
                    index += 1
                else:
                    await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"error":{"code":-32000,"message":"native refusal","data":{"exact":1e400}}}')
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            initialized = await channel.initialize()
            self.assertEqual(initialized['protocolVersion'].token, '1e0')
            self.assertEqual(initialized['_meta']['exact'].token, '1e400')
            self.assertIsNone(initialized['_meta']['nil'])
            for reason in ['end_turn','max_tokens','max_turn_requests','refusal','cancelled']:
                result = await channel.attach_existing().prompt([])
                self.assertEqual(result['stopReason'], reason)
                self.assertEqual(result['_meta']['exact'].token, '9007199254740993')
            with self.assertRaises(AcpRemoteError) as caught: await channel.attach_existing().prompt([])
            self.assertEqual(caught.exception.response.value['error']['data']['exact'].token, '1e400')

    async def test_generic_request_stays_opaque_when_named_helper_result_would_be_invalid(self):
        async def peer(ws):
            async for raw in ws:
                request = json.loads(raw)
                await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',"result":{"protocolVersion":2,"stopReason":"extension","_meta":{"exact":1e400}}}')
        acp = await self.fixture(peer)
        async with acp.connect() as channel:
            value = await channel.request('initialize', {})
            self.assertEqual(value['protocolVersion'].token, '2')
            raw = '{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{}}'
            response = await channel.request_raw(raw)
            self.assertEqual(response.value['result']['stopReason'], 'extension')
            self.assertIn('1e400', response.raw)


if __name__ == '__main__': unittest.main()
