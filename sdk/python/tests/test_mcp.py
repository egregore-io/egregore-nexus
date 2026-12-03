import asyncio
import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from egregore.nexus import (
    Client, GatewayError, Mcp, McpError, Nexus, NexusConfigError, NexusError, ProtocolError, TransportError,
)
from egregore.nexus import mcp as mcp_module

FIXTURE = json.loads((Path(__file__).parents[2] / 'fixtures' / 'mcp.v1.json').read_text('utf-8'))
GATEWAY = FIXTURE['gateway']
TOKEN = FIXTURE['token']
ERRORS = {'McpError': McpError, 'GatewayError': GatewayError, 'ProtocolError': ProtocolError}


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


if __name__ == '__main__':
    unittest.main()
