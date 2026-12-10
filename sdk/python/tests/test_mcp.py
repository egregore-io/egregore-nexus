import asyncio
import json
import os
import threading
import time
import unittest
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch

import httpx

from egregore.nexus import (
    Client, GatewayError, Mcp, McpError, McpProviderError, Nexus, NexusConfigError, NexusError, ProtocolError,
    ToolContext, TransportError,
)
from egregore.nexus import mcp as mcp_module

FIXTURE = json.loads((Path(__file__).parents[2] / 'fixtures' / 'mcp.v1.json').read_text('utf-8'))
GATEWAY = FIXTURE['gateway']
TOKEN = FIXTURE['token']
ERRORS = {'McpError': McpError, 'GatewayError': GatewayError, 'ProtocolError': ProtocolError}
PROVIDER = FIXTURE['provider']
BASE = '/api/v1/mcp/providers/notes'
POLL, HEARTBEAT, RESULT = BASE + '/invocations/poll', BASE + '/heartbeat', BASE + '/invocations/{}/result'


def json_response(status, body):
    return httpx.Response(status, content=json.dumps(body).encode('utf-8'), headers={'content-type': 'application/json'})


class McpTests(unittest.IsolatedAsyncioTestCase):
    def make(self, *responses):
        """An Mcp over a Client whose transport answers with ``responses`` in order."""
        self.requests = []
        queue = list(responses)

        async def handle(request):
            self.requests.append(request)
            item = queue.pop(0)
            if isinstance(item, BaseException):
                raise item
            if callable(item):
                return await item(request)
            return item

        client = Client(GATEWAY, TOKEN, transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(client.close)
        return client, Mcp(client)

    def assert_wire(self, request, expected):
        self.assertEqual(request.method, expected['method'])
        self.assertEqual((request.url.scheme, request.url.host, request.url.port), ('http', 'gateway.test', 4100))
        self.assertEqual(request.url.raw_path.decode('ascii'), expected['path'])
        self.assertEqual(request.headers['authorization'], 'Bearer ' + TOKEN)
        self.assertEqual(request.headers['accept'], 'application/json')
        self.assertEqual(request.headers['content-type'], 'application/json')
        self.assertNotIn('cookie', request.headers)
        self.assertEqual(json.loads(request.content), expected['body'])

    async def test_fixture_cases(self):
        for case in FIXTURE['cases']:
            with self.subTest(case['name']):
                _, mcp = self.make(*[json_response(x['response']['status'], x['response']['body']) for x in case['exchanges']])
                call = getattr(mcp, case['call'])(*case['args'], **case['kwargs'])
                if 'error' in case:
                    expected = case['error']
                    with self.assertRaises(ERRORS[expected['type']]) as caught:
                        await call
                    if 'code' in expected:
                        self.assertEqual(caught.exception.code, expected['code'])
                        self.assertEqual(caught.exception.remote_message, expected['message'])
                        self.assertEqual(caught.exception.data, expected.get('data'))
                    if 'status' in expected:
                        self.assertEqual(caught.exception.status_code, expected['status'])
                    self.assertIsInstance(caught.exception, NexusError)
                else:
                    self.assertEqual(await call, case['result'])
                self.assertEqual(len(self.requests), len(case['exchanges']))
                for request, exchange in zip(self.requests, case['exchanges']):
                    self.assert_wire(request, exchange['request'])

    async def test_close_cancels_a_call_in_flight_even_with_a_caller_owned_http_client(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def handle(request):
            started.set()
            await release.wait()
            return json_response(200, {'jsonrpc': '2.0', 'id': 1, 'result': {'tools': []}})

        http = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(http.aclose)
        client = Client(GATEWAY, TOKEN, http)
        call = asyncio.create_task(Mcp(client).tools())
        await asyncio.wait_for(started.wait(), 5)
        await asyncio.wait_for(client.close(), 5)
        with self.assertRaisesRegex(RuntimeError, 'client is closed'):
            await asyncio.wait_for(call, 5)
        self.assertEqual(client._acp_requests, set())
        self.assertFalse(http.is_closed, 'a caller-owned HTTP client stays open')

    async def test_ids_increase_per_instance(self):
        reply = lambda i: json_response(200, {'jsonrpc': '2.0', 'id': i, 'result': {'tools': []}})
        _, mcp = self.make(reply(1), reply(2))
        await mcp.tools(); await mcp.tools()
        self.assertEqual([json.loads(r.content)['id'] for r in self.requests], [1, 2])

    async def test_arguments_are_validated_before_any_request(self):
        _, mcp = self.make()
        for args, kwargs in [(('',), {}), ((1,), {}), (('a\nb',), {}), (('x', []), {}), (('x', 'a'), {}),
                             (('x',), {'idempotency_key': ''})]:
            with self.subTest(args=args, kwargs=kwargs), self.assertRaises(ValueError):
                await mcp.call(*args, **kwargs)
        self.assertEqual(self.requests, [])

    async def test_envelope_problems_are_protocol_errors(self):
        bad = [
            httpx.Response(200, content=b'not json'),
            httpx.Response(200, content=b'\xff\xfe'),
            httpx.Response(200, content=b''),
            json_response(200, [1]),
            json_response(200, {'jsonrpc': '1.0', 'id': 1, 'result': {'tools': []}}),
            json_response(200, {'jsonrpc': '2.0', 'id': 1}),
            json_response(200, {'jsonrpc': '2.0', 'id': 1, 'error': {'code': 'x', 'message': 'm'}}),
            json_response(200, {'jsonrpc': '2.0', 'id': 1, 'error': {'code': 1, 'message': 'm'}, 'result': {}}),
            json_response(200, {'jsonrpc': '2.0', 'id': 1, 'result': {'tools': [], 'nextCursor': 3}}),
            # The id must be exactly the request id: not a float, string or bool equal to it.
            httpx.Response(200, content=b'{"jsonrpc":"2.0","id":1.0,"result":{"tools":[]}}'),
            json_response(200, {'jsonrpc': '2.0', 'id': '1', 'result': {'tools': []}}),
            json_response(200, {'jsonrpc': '2.0', 'id': True, 'result': {'tools': []}}),
            httpx.Response(200, content=b'\xef\xbb\xbf{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}'),
            httpx.Response(200, content=b'{"jsonrpc":"2.0","id":1,"id":1,"result":{"tools":[]}}'),
        ]
        for response in bad:
            with self.subTest(content=response.content[:60]):
                _, mcp = self.make(response)
                with self.assertRaises(ProtocolError):
                    await mcp.tools()

    async def test_oversized_response_is_refused(self):
        with patch.object(mcp_module, 'MAX_RESPONSE_BYTES', 16):
            _, mcp = self.make(json_response(200, {'jsonrpc': '2.0', 'id': 1, 'result': {'tools': []}}))
            with self.assertRaises(ProtocolError):
                await mcp.tools()

    async def test_endless_pagination_is_bounded(self):
        async def page(request):
            rid = json.loads(request.content)['id']
            return json_response(200, {'jsonrpc': '2.0', 'id': rid, 'result': {'tools': [], 'nextCursor': 'again'}})
        with patch.object(mcp_module, 'MAX_PAGES', 3):
            _, mcp = self.make(page, page, page)
            with self.assertRaises(ProtocolError):
                await mcp.tools()
        self.assertEqual(len(self.requests), 3)

    async def test_transport_failure_and_deadline_say_the_call_may_have_run(self):
        _, mcp = self.make(httpx.ConnectError('boom'))
        with self.assertRaises(TransportError) as caught:
            await mcp.call('post', {})
        self.assertIn('may still have run', str(caught.exception))

        async def slow(request):
            await asyncio.sleep(5)
        with patch.object(mcp_module, '_DEADLINE_S', 0.05):
            _, mcp = self.make(slow)
            with self.assertRaises(TransportError) as caught:
                await mcp.call('post', {})
        self.assertIn('may still have run', str(caught.exception))

    async def test_redirect_is_not_followed(self):
        _, mcp = self.make(httpx.Response(307, headers={'location': 'http://elsewhere.test/api/mcp'}))
        with self.assertRaises(GatewayError) as caught:
            await mcp.tools()
        self.assertEqual(caught.exception.status_code, 307)
        self.assertEqual(len(self.requests), 1)

    async def test_closed_client_is_refused(self):
        client, mcp = self.make()
        await client.close()
        with self.assertRaises(RuntimeError):
            await mcp.tools()


class NexusMcpTests(unittest.IsolatedAsyncioTestCase):
    async def test_attribute_access_resolves_nothing(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('NEXUS_GATEWAY_URL', None); os.environ.pop('NEXUS_REST_TOKEN', None)
            unconfigured = Nexus()
            mcp = unconfigured.mcp
            self.assertIsInstance(mcp, Mcp)
            self.assertIsNone(unconfigured._client)
            with self.assertRaises(NexusConfigError):
                await mcp.tools()

    async def test_uses_the_shared_client(self):
        seen = []

        async def handle(request):
            seen.append(request)
            return json_response(200, {'jsonrpc': '2.0', 'id': 1, 'result': {'tools': []}})

        async with Nexus(url=GATEWAY, token=TOKEN) as instance:
            instance._client = Client(GATEWAY, TOKEN, transport=httpx.MockTransport(handle))
            self.assertEqual(await instance.mcp.tools(), [])
        self.assertEqual(seen[0].url.raw_path, b'/api/mcp')



def spec_response(spec):
    content = json.dumps(spec['body']).encode('utf-8') if 'body' in spec else b''
    return httpx.Response(spec['status'], content=content, headers={'content-type': 'application/json'})


def invocation(request_id='req_1', deadline_in_ms=10_000, omit=(), **overrides):
    payload = dict(PROVIDER['invocation'], requestId=request_id, deadlineAtMs=int(time.time() * 1000) + deadline_in_ms)
    payload.update(overrides)
    for key in omit:
        payload.pop(key, None)
    return json_response(200, payload)


async def until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError('condition not reached')
        await asyncio.sleep(0.002)


class FakeGateway:
    """Provider routes answered from per-route queues. Without a queued answer a poll parks until
    cancelled; heartbeat, result and DELETE answer with the fixture's success shapes."""

    def __init__(self):
        self.requests = []
        self.queues = defaultdict(list)
        self.queue('POST', '/api/v1/mcp/providers', spec_response(PROVIDER['register']['response']))

    def queue(self, method, path, *responses):
        self.queues[(method, path)].extend(responses)

    def calls(self, method, path):
        return [r for r in self.requests if r.method == method and r.url.path == path]

    async def handle(self, request):
        self.requests.append(request)
        key = (request.method, request.url.path)
        if self.queues[key]:
            item = self.queues[key].pop(0)
        elif key == ('POST', POLL):
            await asyncio.Event().wait()
        elif key == ('POST', HEARTBEAT):
            item = spec_response(PROVIDER['heartbeat']['response'])
        elif request.method == 'POST' and request.url.path.endswith('/result'):
            item = spec_response(PROVIDER['result']['response'])
        elif request.method == 'DELETE':
            item = spec_response(PROVIDER['unregister']['response'])
        else:
            raise AssertionError(f'unexpected request {key}')
        if isinstance(item, BaseException):
            raise item
        if callable(item):
            return await item(request)
        return item


async def park(request):
    await asyncio.Event().wait()


class McpProviderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.gateway = FakeGateway()
        self.sleeps, self.ticks = [], asyncio.Queue()
        self.behaviour = lambda arguments, ctx: '2 hits'
        self.seen = []

    async def sleep(self, delay):
        """client._sleep: records the delay; a heartbeat wait parks until the test ticks."""
        self.sleeps.append(delay)
        if delay == PROVIDER['heartbeatIntervalSec']:
            await self.ticks.get()
        else:
            await asyncio.sleep(0)

    def make_mcp(self, client=None):
        client = client or Client(GATEWAY, TOKEN, transport=httpx.MockTransport(self.gateway.handle), sleep=self.sleep)
        self.client = client
        self.addAsyncCleanup(client.close)
        mcp = Mcp(client)
        self.declare(mcp)
        return mcp

    def declare(self, mcp):
        for spec in PROVIDER['tools']:
            async def handler(arguments, ctx):
                self.seen.append((arguments, ctx))
                value = self.behaviour(arguments, ctx)
                return await value if asyncio.iscoroutine(value) else value
            kwargs = {k: spec[k] for k in ('description', 'input_schema', 'effect', 'title', 'timeout_ms') if k in spec}
            mcp.tool(spec['name'], **kwargs)(handler)

    def serve(self, mcp, **overrides):
        serve = PROVIDER['serve']
        kwargs = dict(display_name=serve['displayName'], version=serve['version'], lease_ttl_sec=serve['leaseTtlSec'])
        kwargs.update(overrides)
        task = asyncio.create_task(mcp.serve(serve['providerId'], **kwargs))
        self.addAsyncCleanup(self.stop, task)
        return task

    @staticmethod
    async def stop(task):
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    def assert_wire(self, request, expected):
        self.assertEqual(request.method, expected['method'])
        self.assertEqual(request.url.raw_path.decode('ascii'), expected['path'])
        self.assertEqual(request.headers['authorization'], 'Bearer ' + TOKEN)
        self.assertNotIn('cookie', request.headers)
        if 'body' in expected:
            self.assertEqual(request.headers['content-type'], 'application/json')
            self.assertEqual(json.loads(request.content), expected['body'])

    def results(self, request_id='req_1'):
        return self.gateway.calls('POST', RESULT.format(request_id))

    async def test_register_heartbeat_cadence_poll_and_unregister_wire(self):
        self.gateway.queue('POST', POLL, spec_response(PROVIDER['poll']['idle']))
        task = self.serve(self.make_mcp())
        await until(lambda: len(self.gateway.calls('POST', POLL)) == 2 and self.sleeps)
        register, = self.gateway.calls('POST', '/api/v1/mcp/providers')
        self.assert_wire(register, PROVIDER['register']['request'])
        for poll in self.gateway.calls('POST', POLL):
            self.assert_wire(poll, PROVIDER['poll']['request'])
        self.assertEqual(self.sleeps, [PROVIDER['heartbeatIntervalSec']])
        self.assertEqual(self.gateway.calls('POST', HEARTBEAT), [])
        self.ticks.put_nowait(None)
        await until(lambda: len(self.sleeps) == 2)
        heartbeat, = self.gateway.calls('POST', HEARTBEAT)
        self.assert_wire(heartbeat, PROVIDER['heartbeat']['request'])
        self.assertEqual(self.sleeps, [PROVIDER['heartbeatIntervalSec']] * 2)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assert_wire(self.gateway.requests[-1], PROVIDER['unregister']['request'])

    async def test_poll_204_then_200_calls_the_handler_with_arguments_and_caller(self):
        self.gateway.queue('POST', POLL, spec_response(PROVIDER['poll']['idle']), invocation())
        self.serve(self.make_mcp())
        await until(lambda: self.results())
        (arguments, ctx), = self.seen
        self.assertEqual(arguments, PROVIDER['invocation']['arguments'])
        self.assertIsInstance(ctx, ToolContext)
        self.assertEqual(ctx.caller, PROVIDER['invocation']['caller'])
        self.assertEqual((ctx.request_id, ctx.tool, ctx.provider_id, ctx.registration_id, ctx.idempotency_key, ctx.timeout_ms),
                         ('req_1', 'search', 'notes', 'reg_1', 'k1', 5000))
        self.assertIsInstance(ctx.deadline_at_ms, int)
        result, = self.results()
        self.assert_wire(result, dict(PROVIDER['result']['request'], body=PROVIDER['results'][0]['body']))

    async def test_result_mapping_fixture_cases(self):
        for case in PROVIDER['results']:
            with self.subTest(case['name']):
                self.setUp()
                handler = case['handler']
                if 'raises' in handler:
                    def behaviour(arguments, ctx, message=handler['raises']):
                        raise RuntimeError(message)
                    self.behaviour = behaviour
                else:
                    self.behaviour = lambda arguments, ctx, value=handler['returns']: value
                self.gateway.queue('POST', POLL, invocation(**case.get('invocation', {})))
                task = self.serve(self.make_mcp())
                await until(lambda: self.results())
                self.assertEqual(json.loads(self.results()[0].content), case['body'])
                self.assertFalse(task.done())
                await self.stop(task)

    async def test_a_sync_handler_runs_and_its_dict_becomes_structured_content(self):
        mcp = Mcp(Client(GATEWAY, TOKEN, transport=httpx.MockTransport(self.gateway.handle), sleep=self.sleep))
        self.addAsyncCleanup(mcp._source.close)

        @mcp.tool
        def search(arguments, ctx):
            """Search notes by text."""
            return {'hits': 2, 'q': arguments['q']}

        self.gateway.queue('POST', POLL, invocation())
        self.serve(mcp)
        await until(lambda: self.results())
        self.assertEqual(json.loads(self.results()[0].content), PROVIDER['results'][1]['body'])
        register = json.loads(self.gateway.calls('POST', '/api/v1/mcp/providers')[0].content)
        self.assertEqual(register['tools'], [{'id': 'search', 'description': 'Search notes by text.',
                                              'inputSchema': {'type': 'object'}, 'effect': 'read'}])

    async def test_a_deadline_already_passed_reports_a_timeout_without_calling_the_handler(self):
        self.gateway.queue('POST', POLL, invocation(deadline_in_ms=-1))
        self.serve(self.make_mcp())
        await until(lambda: self.results())
        self.assertEqual(self.seen, [])
        body = json.loads(self.results()[0].content)
        self.assertEqual(body, {'registrationId': 'reg_1', 'isError': True, 'content': [{'type': 'text', 'text': PROVIDER['timeoutText']}]})

    async def test_a_handler_past_its_deadline_is_cancelled_and_reported_as_a_timeout(self):
        cancelled = asyncio.Event()

        async def hang(arguments, ctx):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
        self.behaviour = hang
        self.gateway.queue('POST', POLL, invocation(deadline_in_ms=50))
        task = self.serve(self.make_mcp())
        await until(lambda: self.results() and cancelled.is_set())
        self.assertEqual(json.loads(self.results()[0].content)['content'][0]['text'], PROVIDER['timeoutText'])
        self.assertFalse(task.done())

    async def test_a_lost_registration_is_registered_again_and_polling_continues(self):
        for gone in PROVIDER['gone']:
            with self.subTest(gone=gone['body']['error']['code']):
                self.setUp()
                self.gateway.queue('POST', '/api/v1/mcp/providers', spec_response(PROVIDER['reregister']['response']))
                self.gateway.queue('POST', POLL, spec_response(PROVIDER['poll']['idle']), spec_response(gone),
                                   invocation(registrationId='reg_2'))
                task = self.serve(self.make_mcp())
                await until(lambda: self.results())
                self.assertEqual(len(self.gateway.calls('POST', '/api/v1/mcp/providers')), 2)
                polls = [json.loads(r.content)['registrationId'] for r in self.gateway.calls('POST', POLL)]
                self.assertEqual(polls[:3], ['reg_1', 'reg_1', 'reg_2'])
                self.assertEqual(json.loads(self.results()[0].content)['registrationId'], 'reg_2')
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                self.assertEqual(self.gateway.requests[-1].url.raw_path, b'/api/v1/mcp/providers/notes?registrationId=reg_2')

    async def test_a_lost_lease_seen_by_the_heartbeat_is_registered_again(self):
        self.gateway.queue('POST', '/api/v1/mcp/providers', spec_response(PROVIDER['reregister']['response']))
        self.gateway.queue('POST', POLL, spec_response(PROVIDER['poll']['idle']))
        self.gateway.queue('POST', HEARTBEAT, spec_response(PROVIDER['gone'][1]))
        self.serve(self.make_mcp())
        await until(lambda: len(self.gateway.calls('POST', POLL)) == 2)
        self.ticks.put_nowait(None)
        await until(lambda: len(self.gateway.calls('POST', '/api/v1/mcp/providers')) == 2)
        self.ticks.put_nowait(None)
        await until(lambda: len(self.gateway.calls('POST', HEARTBEAT)) == 2)
        self.assertEqual(json.loads(self.gateway.calls('POST', HEARTBEAT)[1].content)['registrationId'], 'reg_2')

    async def test_after_a_gateway_restart_a_conflicting_old_lease_is_waited_out_once(self):
        self.gateway.queue('POST', '/api/v1/mcp/providers', spec_response(PROVIDER['conflict']),
                           spec_response(PROVIDER['reregister']['response']))
        self.gateway.queue('POST', POLL, spec_response(PROVIDER['poll']['idle']), spec_response(PROVIDER['gone'][2]),
                           invocation(registrationId='reg_2'))
        task = self.serve(self.make_mcp())
        await until(lambda: self.results())
        self.assertIn(PROVIDER['serve']['leaseTtlSec'] + 1, self.sleeps)
        self.assertEqual(len(self.gateway.calls('POST', '/api/v1/mcp/providers')), 3)
        self.assertFalse(task.done())

    async def test_a_registration_lost_before_the_hub_ever_answered_stops_serve(self):
        self.gateway.queue('POST', POLL, spec_response(PROVIDER['gone'][0]))
        with self.assertRaises(McpProviderError) as caught:
            await asyncio.wait_for(self.make_mcp().serve('notes'), 3)
        self.assertEqual((caught.exception.status_code, caught.exception.code), (410, 'provider_gone'))
        self.assertEqual(self.gateway.requests[-1].method, 'DELETE')

    async def test_a_refused_registration_raises_with_the_gateway_code_and_sends_no_delete(self):
        self.gateway.queues[('POST', '/api/v1/mcp/providers')] = [spec_response(PROVIDER['conflict'])]
        with self.assertRaises(McpProviderError) as caught:
            await asyncio.wait_for(self.make_mcp().serve('notes'), 3)
        error = caught.exception
        self.assertIsInstance(error, GatewayError)
        self.assertEqual((error.status_code, error.code), (409, 'provider_conflict'))
        self.assertIn('another principal', str(error))
        self.assertEqual([r.method for r in self.gateway.requests], ['POST'])

    async def test_cancel_cancels_handlers_in_flight_and_deletes_the_registration(self):
        started, cancelled = asyncio.Event(), asyncio.Event()

        async def hang(arguments, ctx):
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
        self.behaviour = hang
        self.gateway.queue('POST', POLL, invocation())
        mcp = self.make_mcp()
        task = self.serve(mcp)
        await asyncio.wait_for(started.wait(), 3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(cancelled.is_set())
        self.assertEqual(self.results(), [])
        self.assert_wire(self.gateway.requests[-1], PROVIDER['unregister']['request'])
        self.assertFalse(mcp._serving)
        self.assertEqual(self.client._acp_requests, set())

    async def test_client_close_stops_serve_which_returns_after_deleting_the_registration(self):
        self.gateway.queue('POST', POLL, spec_response(PROVIDER['poll']['idle']))
        task = self.serve(self.make_mcp())
        await until(lambda: len(self.gateway.calls('POST', POLL)) == 2)
        await asyncio.wait_for(self.client.close(), 3)
        self.assertIsNone(await asyncio.wait_for(task, 3))
        self.assert_wire(self.gateway.requests[-1], PROVIDER['unregister']['request'])

    async def test_concurrency_bound_is_respected(self):
        release = asyncio.Event()
        running = []

        async def block(arguments, ctx):
            running.append(ctx.request_id)
            await release.wait()
            return 'done'
        self.behaviour = block
        self.gateway.queue('POST', POLL, invocation('req_1'), invocation('req_2'), invocation('req_3'))
        self.serve(self.make_mcp(), concurrency=2)
        await until(lambda: len(running) == 2)
        await asyncio.sleep(0.05)
        self.assertEqual(running, ['req_1', 'req_2'])
        self.assertEqual(len(self.gateway.calls('POST', POLL)), 2, 'no poll while every slot is busy')
        release.set()
        await until(lambda: len(running) == 3 and self.results('req_3'))
        self.assertEqual(len(self.results('req_1')) + len(self.results('req_2')), 2)

    async def test_an_expired_result_or_failed_result_post_does_not_stop_the_loop(self):
        self.gateway.queue('POST', RESULT.format('req_1'), spec_response(PROVIDER['result']['expired']))
        self.gateway.queue('POST', RESULT.format('req_2'), httpx.ConnectError('boom'))
        self.gateway.queue('POST', POLL, invocation('req_1'), invocation('req_2'), invocation('req_3'))
        task = self.serve(self.make_mcp())
        await until(lambda: self.results('req_3'))
        self.assertFalse(task.done())

    async def test_a_bad_invocation_is_skipped(self):
        self.gateway.queue('POST', POLL, json_response(200, {'no': 'requestId'}), invocation())
        task = self.serve(self.make_mcp())
        await until(lambda: self.results())
        self.assertFalse(task.done())

    async def test_transient_poll_failures_back_off_and_recover(self):
        self.gateway.queue('POST', POLL, spec_response({'status': 503, 'body': {'error': {'code': 'mcp_hub_unavailable', 'message': 'x'}}}),
                           httpx.ConnectError('boom'), invocation())
        self.serve(self.make_mcp())
        await until(lambda: self.results())
        self.assertEqual([d for d in self.sleeps if d != PROVIDER['heartbeatIntervalSec']], [1.0, 2.0])

    async def test_malformed_invocation_fixture_cases_fail_closed(self):
        for case in PROVIDER['malformed']:
            with self.subTest(case['name']):
                self.setUp()
                self.gateway.queue('POST', POLL, invocation(omit=case.get('omit', ()), **case.get('invocation', {})),
                                   invocation('req_2'))
                with self.assertLogs(mcp_module._log, 'WARNING'):
                    task = self.serve(self.make_mcp())
                    await until(lambda: self.results('req_2'))
                self.assertEqual([ctx.request_id for _, ctx in self.seen], ['req_2'], 'no handler ran for the malformed one')
                posted = [r for r in self.gateway.requests if r.url.path.endswith('/result')]
                if case.get('skipped'):
                    self.assertEqual(len(posted), 1)
                else:
                    self.assertEqual(json.loads(self.results('req_1')[0].content), case['body'])
                self.assertFalse(task.done())
                await self.stop(task)

    async def test_an_async_handler_resisting_cancellation_keeps_its_slot_only_for_the_grace(self):
        release, resisted = asyncio.Event(), []

        async def stubborn(arguments, ctx):
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    resisted.append(ctx.request_id)
            return 'late'
        self.addCleanup(release.set)
        self.behaviour = stubborn
        self.gateway.queue('POST', POLL, invocation('req_1', deadline_in_ms=20), invocation('req_2', deadline_in_ms=20))
        with patch.object(mcp_module, '_HANDLER_GRACE_S', 0.1), self.assertLogs(mcp_module._log, 'WARNING') as logs:
            self.serve(self.make_mcp(), concurrency=1)
            await until(lambda: self.results('req_1') and resisted)
            self.assertEqual(json.loads(self.results('req_1')[0].content)['content'][0]['text'], PROVIDER['timeoutText'])
            self.assertEqual(len(self.gateway.calls('POST', POLL)), 1, 'the slot stays taken after the timeout result')
            await until(lambda: len(self.gateway.calls('POST', POLL)) >= 2)
        self.assertIn('still running', logs.output[0])

    async def test_a_handler_settling_after_its_deadline_frees_its_slot_without_waiting_the_grace(self):
        settle = threading.Event()

        def slow(arguments, ctx):
            settle.wait(3)
            return 'late'
        mcp = Mcp(Client(GATEWAY, TOKEN, transport=httpx.MockTransport(self.gateway.handle), sleep=self.sleep))
        self.addAsyncCleanup(mcp._source.close)
        self.addCleanup(settle.set)
        mcp.tool('search')(slow)
        self.gateway.queue('POST', POLL, invocation('req_1', deadline_in_ms=20))
        self.serve(mcp, concurrency=1)
        await until(lambda: self.results('req_1'))
        self.assertEqual(len(self.gateway.calls('POST', POLL)), 1, 'the thread still owns the slot')
        settle.set()
        await until(lambda: len(self.gateway.calls('POST', POLL)) == 2, timeout=1)
        self.assertEqual(json.loads(self.results('req_1')[0].content)['content'][0]['text'], PROVIDER['timeoutText'])

    async def test_a_blocked_sync_handler_keeps_its_slot_only_for_the_grace(self):
        gate = threading.Event()
        mcp = Mcp(Client(GATEWAY, TOKEN, transport=httpx.MockTransport(self.gateway.handle), sleep=self.sleep))
        self.addAsyncCleanup(mcp._source.close)
        self.addCleanup(gate.set)
        mcp.tool('search')(lambda arguments, ctx: gate.wait(3))
        self.gateway.queue('POST', POLL, invocation('req_1', deadline_in_ms=20))
        with patch.object(mcp_module, '_HANDLER_GRACE_S', 0.1), self.assertLogs(mcp_module._log, 'WARNING'):
            self.serve(mcp, concurrency=1)
            await until(lambda: self.results('req_1'))
            await until(lambda: len(self.gateway.calls('POST', POLL)) == 2)

    async def test_stopping_waits_at_most_the_grace_for_a_handler_that_ignores_cancellation(self):
        release, started = asyncio.Event(), asyncio.Event()

        async def stubborn(arguments, ctx):
            started.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    pass
        self.addCleanup(release.set)
        self.behaviour = stubborn
        self.gateway.queue('POST', POLL, invocation())
        with patch.object(mcp_module, '_HANDLER_GRACE_S', 0.1), self.assertLogs(mcp_module._log, 'WARNING'):
            task = self.serve(self.make_mcp())
            await asyncio.wait_for(started.wait(), 3)
            begun = time.monotonic()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(task, 3)
        self.assertLess(time.monotonic() - begun, 2)
        self.assert_wire(self.gateway.requests[-1], PROVIDER['unregister']['request'])
        self.assertEqual(self.results(), [])

    async def test_transient_registration_failures_back_off_then_register(self):
        self.gateway.queues[('POST', '/api/v1/mcp/providers')] = [
            spec_response({'status': 503, 'body': {'error': {'code': 'mcp_hub_unavailable', 'message': 'x'}}}),
            httpx.ConnectError('boom'), spec_response({'status': 429}), spec_response(PROVIDER['register']['response'])]
        self.gateway.queue('POST', POLL, invocation())
        task = self.serve(self.make_mcp())
        await until(lambda: self.results())
        self.assertEqual(len(self.gateway.calls('POST', '/api/v1/mcp/providers')), 4)
        self.assertEqual(self.sleeps[:3], [1.0, 2.0, 4.0])
        await self.stop(task)
        self.assert_wire(self.gateway.requests[-1], PROVIDER['unregister']['request'])

    async def test_registration_gives_up_after_the_recovery_budget_and_deletes_an_uncertain_one(self):
        unavailable = {'status': 503, 'body': {'error': {'code': 'mcp_hub_unavailable', 'message': 'x'}}}
        self.gateway.queues[('POST', '/api/v1/mcp/providers')] = [
            httpx.ReadTimeout('lost'), spec_response(unavailable), spec_response(unavailable)]
        with patch.object(mcp_module, '_RECOVERY_BUDGET_S', 3.0):
            with self.assertRaises(McpProviderError) as caught:
                await asyncio.wait_for(self.make_mcp().serve('notes'), 3)
        self.assertEqual(caught.exception.status_code, 503)
        self.assertEqual(self.sleeps, [1.0, 2.0])
        self.assertEqual([r.method for r in self.gateway.requests], ['POST'] * 3 + ['DELETE'])
        self.assertEqual(self.gateway.requests[-1].url.raw_path, b'/api/v1/mcp/providers/notes',
                         'the first answer was lost, so the registration is deleted by provider id')

    async def test_a_transient_failure_while_registering_again_is_retried(self):
        self.gateway.queue('POST', '/api/v1/mcp/providers', spec_response({'status': 502}), httpx.ConnectError('boom'),
                           spec_response(PROVIDER['reregister']['response']))
        self.gateway.queue('POST', POLL, spec_response(PROVIDER['poll']['idle']), spec_response(PROVIDER['gone'][0]),
                           invocation(registrationId='reg_2'))
        task = self.serve(self.make_mcp())
        await until(lambda: self.results())
        self.assertEqual(len(self.gateway.calls('POST', '/api/v1/mcp/providers')), 4)
        self.assertFalse(task.done())
        await self.stop(task)
        self.assertEqual(self.gateway.requests[-1].url.raw_path, b'/api/v1/mcp/providers/notes?registrationId=reg_2')

    async def test_transient_heartbeat_failures_back_off_within_the_renewal_interval(self):
        unavailable = spec_response({'status': 503})
        self.gateway.queue('POST', HEARTBEAT, unavailable, httpx.ConnectError('boom'), spec_response({'status': 503}),
                           spec_response({'status': 503}), spec_response({'status': 503}))
        self.serve(self.make_mcp())
        await until(lambda: self.sleeps == [10])
        self.ticks.put_nowait(None)
        # 1, 2, 4 and 8 s do not park; the fifth failure's 16 s is capped to the 10 s interval.
        await until(lambda: len(self.sleeps) == 6)
        self.assertEqual(self.sleeps, [10, 1.0, 2.0, 4.0, 8.0, 10])
        self.ticks.put_nowait(None)
        await until(lambda: len(self.gateway.calls('POST', HEARTBEAT)) == 6)
        await until(lambda: len(self.sleeps) == 7)
        self.assertEqual(self.sleeps[-1], 10, 'a renewal resets the backoff')

    async def test_cancel_during_registration_deletes_by_provider_id(self):
        self.gateway.queues[('POST', '/api/v1/mcp/providers')] = [park]
        task = self.serve(self.make_mcp())
        await until(lambda: self.gateway.requests)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 3)
        self.assertEqual([(r.method, r.url.raw_path) for r in self.gateway.requests],
                         [('POST', b'/api/v1/mcp/providers'), ('DELETE', b'/api/v1/mcp/providers/notes')])

    async def test_an_unreadable_registration_answer_raises_and_deletes_by_provider_id(self):
        self.gateway.queues[('POST', '/api/v1/mcp/providers')] = [json_response(200, {'providerId': 'notes'})]
        with self.assertRaises(ProtocolError):
            await asyncio.wait_for(self.make_mcp().serve('notes'), 3)
        self.assertEqual(self.gateway.requests[-1].method, 'DELETE')
        self.assertEqual(self.gateway.requests[-1].url.raw_path, b'/api/v1/mcp/providers/notes')

    async def test_tool_declarations_are_validated(self):
        mcp = Mcp(lambda: self.fail('no client needed'))

        @mcp.tool
        async def plain(arguments, ctx):
            """First line.

            More."""
        self.assertEqual(mcp._tools['plain'].decl, {'id': 'plain', 'description': 'First line.\n\nMore.',
                                                     'effect': 'read', 'inputSchema': {'type': 'object'}})
        mcp.tool('custom-name', description='', effect='admin', timeout_ms=60_000,
                 annotations={'destructiveHint': True}, output_schema={'type': 'object'})(lambda a, c: None)
        self.assertEqual(mcp._tools['custom-name'].decl['annotations'], {'destructiveHint': True})
        for kwargs in [{'name': 'a__b'}, {'name': 'has space'}, {'name': 'x' * 65}, {'name': ''}, {'effect': 'delete'},
                       {'input_schema': []}, {'timeout_ms': 0}, {'timeout_ms': 60_001}, {'title': ''}, {'description': 1}]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                mcp.tool(**kwargs)(lambda a, c: None)
        with self.assertRaises(ValueError):
            mcp.tool()(lambda a, c: None)  # '<lambda>' is not a tool name
        with self.assertRaises(ValueError):
            mcp.tool('plain')(lambda a, c: None)
        with self.assertRaises(TypeError):
            mcp.tool('other')(42)

    async def test_serve_arguments_are_validated_before_any_request(self):
        mcp = self.make_mcp()
        for args, kwargs in [(('Notes',), {}), (('1abc',), {}), (('n' * 33,), {}), (('notes',), {'lease_ttl_sec': 0}),
                             (('notes',), {'lease_ttl_sec': 301}), (('notes',), {'concurrency': 0}), (('notes',), {'display_name': ''})]:
            with self.subTest(args=args, kwargs=kwargs), self.assertRaises(ValueError):
                await mcp.serve(*args, **kwargs)
        with self.assertRaises(ValueError):
            await Mcp(self.client).serve('notes')  # no tools
        self.assertEqual(self.gateway.requests, [])

    async def test_declaring_while_serving_and_serving_twice_are_refused(self):
        mcp = self.make_mcp()
        self.serve(mcp)
        await until(lambda: self.gateway.calls('POST', POLL))
        with self.assertRaises(RuntimeError):
            mcp.tool('late')(lambda a, c: None)
        with self.assertRaises(RuntimeError):
            await mcp.serve('notes')


class NexusMcpProviderTests(unittest.IsolatedAsyncioTestCase):
    async def test_nexus_mcp_is_cached_so_declared_tools_survive_attribute_reads(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('NEXUS_GATEWAY_URL', None); os.environ.pop('NEXUS_REST_TOKEN', None)
            instance = Nexus()
            self.assertIs(instance.mcp, instance.mcp)

            @instance.mcp.tool(description='Echo.')
            def echo(arguments, ctx):
                return arguments
            self.assertIn('echo', instance.mcp._tools)
            self.assertIsNone(instance._client)
            with self.assertRaises(NexusConfigError):
                await instance.mcp.serve('notes')

    async def test_nexus_close_stops_serve(self):
        gateway = FakeGateway()
        instance = Nexus(url=GATEWAY, token=TOKEN)
        instance._client = Client(GATEWAY, TOKEN, transport=httpx.MockTransport(gateway.handle))
        instance.mcp.tool('echo')(lambda arguments, ctx: arguments)
        task = asyncio.create_task(instance.mcp.serve('notes'))
        await until(lambda: gateway.calls('POST', POLL))
        await asyncio.wait_for(instance.close(), 3)
        self.assertIsNone(await asyncio.wait_for(task, 3))
        self.assertEqual(gateway.requests[-1].method, 'DELETE')

if __name__ == '__main__':
    unittest.main()
