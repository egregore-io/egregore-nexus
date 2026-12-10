import asyncio
import gzip
import json
import os
import tracemalloc
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

import egregore.nexus as sdk
from egregore.nexus import (
    Client, GatewayError, Messaging, Nexus, NexusConfigError, ProtocolError, TransportError,
)
from egregore.nexus import messaging as messaging_module
from egregore.nexus import _rest as rest_module

FIXTURE = json.loads((Path(__file__).parents[2] / 'fixtures' / 'messaging.v1.json').read_text('utf-8'))
GATEWAY = FIXTURE['gateway']
TOKEN = FIXTURE['token']
ERRORS = {'GatewayError': GatewayError, 'ProtocolError': ProtocolError, 'TransportError': TransportError}


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks
        self.closed = False

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk

    async def aclose(self):
        self.closed = True


class MessagingTests(unittest.IsolatedAsyncioTestCase):
    def make(self, *responses):
        """A Messaging over a Client whose transport answers with ``responses`` in order."""
        self.requests = []
        queue = list(responses)

        async def handle(request):
            self.requests.append(request)
            item = queue.pop(0)
            if isinstance(item, BaseException):
                raise item
            return item

        client = Client(GATEWAY, TOKEN, transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(client.close)
        return client, Messaging(client)

    @staticmethod
    def json_response(status, body):
        return httpx.Response(status, content=json.dumps(body).encode('utf-8'),
                              headers={'content-type': 'application/json'})

    def assert_wire(self, request, expected):
        self.assertEqual(request.method, expected['method'])
        self.assertEqual((request.url.scheme, request.url.host, request.url.port), ('http', 'gateway.test', 4100))
        self.assertEqual(request.url.raw_path.split(b'?', 1)[0].decode('ascii'), expected['path'])
        pairs = request.url.params.multi_items()
        self.assertEqual(len(pairs), len(dict(pairs)), 'no repeated query keys')
        self.assertEqual(dict(pairs), expected['query'])
        if expected['body'] is None:
            self.assertEqual(request.content, b'')
        else:
            self.assertEqual(json.loads(request.content), expected['body'])
            self.assertEqual(request.headers['content-type'], 'application/json')
        self.assertEqual(request.headers['authorization'], 'Bearer ' + TOKEN)
        self.assertNotIn('cookie', request.headers)
        self.assertEqual(request.headers['accept'], 'application/json')

    # --- fixture ---------------------------------------------------------------------------

    async def test_fixture_cases(self):
        self.assertEqual(FIXTURE['version'], 1)
        self.assertTrue(FIXTURE['cases'])
        for case in FIXTURE['cases']:
            with self.subTest(case['name']):
                _, messaging = self.make(self.json_response(case['response']['status'], case['response']['body']))
                result = await getattr(messaging, case['call'])(*case['args'], **case['kwargs'])
                self.assertEqual(len(self.requests), 1)
                self.assert_wire(self.requests[0], case['request'])
                self.assertEqual(result, case['result'])

    async def test_fixture_failures(self):
        self.assertTrue(FIXTURE['failures'])
        for case in FIXTURE['failures']:
            with self.subTest(case['name']):
                status = case['response']['status']
                if 'raw' in case:
                    response = httpx.Response(status, content=case['raw'].encode('utf-8'))
                else:
                    response = self.json_response(status, case['response']['body'])
                _, messaging = self.make(response)
                with self.assertRaises(ERRORS[case['error']]) as raised:
                    await getattr(messaging, case['call'])(*case['args'], **case['kwargs'])
                if 'status' in case:
                    self.assertEqual(raised.exception.status_code, case['status'])
                    self.assertIn('not retried', str(raised.exception))
                if 'code' in case:
                    self.assertEqual(raised.exception.code, case['code'])
                    self.assertEqual(raised.exception.remote_message, case['remoteMessage'])
                    if case['remoteMessage']:
                        self.assertIn(case['remoteMessage'], str(raised.exception))
                self.assertEqual(len(self.requests), 1, 'never retried')

    async def test_fixture_invalid_calls_never_reach_the_transport(self):
        self.assertTrue(FIXTURE['invalid'])
        for case in FIXTURE['invalid']:
            with self.subTest(case['name']):
                _, messaging = self.make()
                with self.assertRaises(ValueError):
                    await getattr(messaging, case['call'])(*case['args'], **case['kwargs'])
                self.assertEqual(self.requests, [])

    async def test_t898_error_body_cleanup_cannot_outlive_the_deadline(self):
        release = asyncio.Event()

        class SlowClose(Chunks):
            async def aclose(self):
                await release.wait()
                await super().aclose()

        _, messaging = self.make(httpx.Response(403, stream=SlowClose([bytes(64 * 1024 + 1)])))
        task = asyncio.create_task(messaging.whoami())
        try:
            done, _ = await asyncio.wait([task], timeout=1.5)
            self.assertIn(task, done, 'GatewayError still pending after 1.5s')
            with self.assertRaises(GatewayError) as raised:
                await task
            self.assertEqual(raised.exception.status_code, 403)
            self.assertEqual(len(self.requests), 1)
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)

    async def test_t898_client_close_retires_its_background_error_body_cleanup(self):
        entered, release, exited = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class HeldClose(Chunks):
            async def aclose(self):
                entered.set()
                try:
                    await release.wait()
                finally:
                    exited.set()

        client, messaging = self.make(httpx.Response(403, stream=HeldClose([bytes(64 * 1024 + 1)])))
        try:
            with self.assertRaises(GatewayError) as refused:
                await asyncio.wait_for(messaging.whoami(), timeout=1.5)
            self.assertEqual(refused.exception.status_code, 403)
            await asyncio.wait_for(entered.wait(), timeout=1)
            await asyncio.wait_for(client.close(), timeout=1.5)
            self.assertTrue(exited.is_set(), 'Client.close returned with its error-body cleanup still running')
            self.assertEqual(len(self.requests), 1)
        finally:
            release.set()
            await asyncio.wait_for(exited.wait(), timeout=1)

    async def test_t898_complete_error_detail_does_not_wait_for_eof_cleanup(self):
        release, closed = asyncio.Event(), asyncio.Event()

        class HeldEofClose(Chunks):
            async def aclose(self):
                await release.wait()
                await super().aclose()
                closed.set()

        error_body = b'{"error":{"code":"forbidden","message":"fixture refusal"}}'
        _, messaging = self.make(httpx.Response(403, stream=HeldEofClose([error_body])))
        try:
            with patch.object(rest_module, 'ERROR_BODY_DEADLINE_S', 0.15):
                with self.assertRaises(GatewayError) as refused:
                    await asyncio.wait_for(messaging.whoami(), timeout=1.5)
            self.assertEqual(refused.exception.status_code, 403)
            self.assertEqual((refused.exception.code, refused.exception.remote_message),
                             ('forbidden', 'fixture refusal'))
            release.set()
            await asyncio.wait_for(closed.wait(), timeout=1)
            self.assertEqual(len(self.requests), 1)
        finally:
            release.set()

    async def test_t898_error_detail_survives_a_caller_response_hook_buffering_the_body(self):
        payload = b'{"error":{"code":"forbidden","message":"fixture refusal"}}'
        requests = []
        buffered = []

        class OneShot(httpx.AsyncByteStream):
            async def __aiter__(self):
                if not buffered:
                    yield payload

        async def hook(response):
            buffered.append(await response.aread())

        async def handle(request):
            requests.append(request)
            return httpx.Response(403, stream=OneShot())

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle), event_hooks={"response": [hook]}) as http:
            async with Client(GATEWAY, TOKEN, http_client=http) as client:
                with self.assertRaises(GatewayError) as refused:
                    await Messaging(client).whoami()

        self.assertEqual(buffered, [payload])
        self.assertEqual(refused.exception.status_code, 403)
        self.assertEqual((refused.exception.code, refused.exception.remote_message), ('forbidden', 'fixture refusal'))
        self.assertEqual(len(requests), 1)

    async def test_t898_error_detail_survives_ordinary_content_negotiation(self):
        payload = b'{"error":{"code":"forbidden","message":"fixture refusal"}}'
        requests = []

        async def handle(request):
            encodings = [value.strip().lower() for value in request.headers.get('accept-encoding', '').split(',')]
            requests.append(encodings)
            encoded = 'gzip' in encodings and 'identity' not in encodings
            return httpx.Response(
                403, stream=Chunks([gzip.compress(payload) if encoded else payload]),
                headers={'content-encoding': 'gzip'} if encoded else {},
            )

        async with Client(GATEWAY, TOKEN, transport=httpx.MockTransport(handle)) as client:
            with self.assertRaises(GatewayError) as refused:
                await Messaging(client).whoami()

        self.assertEqual(refused.exception.status_code, 403)
        self.assertEqual((refused.exception.code, refused.exception.remote_message), ('forbidden', 'fixture refusal'),
                         f'advertised encodings: {requests!r}')
        self.assertEqual(len(requests), 1)

    async def test_t898_oversized_gzip_error_detail_does_not_materialize_the_body(self):
        # The small, ordinary fixture models a verbose over-cap diagnostic, not a socket.
        # Build it before tracing so only allocations made by reading the response count.
        payload = gzip.compress(json.dumps({
            "error": {"code": "forbidden", "message": "fixture diagnostic " * 100_000},
        }).encode("utf-8"))
        _, messaging = self.make(httpx.Response(
            403, stream=Chunks([payload]), headers={"content-encoding": "gzip"},
        ))
        tracemalloc.start()
        try:
            before, _ = tracemalloc.get_traced_memory()
            with self.assertRaises(GatewayError) as refused:
                await messaging.whoami()
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(refused.exception.status_code, 403)
        self.assertIsNone(refused.exception.code)
        self.assertLess(
            peak - before, 1024 * 1024,
            "rejecting detail over the 64 KiB cap must not materialize the entire decoded body",
        )

    async def test_t898_error_detail_survives_optional_httpx_content_negotiation(self):
        try:
            import brotli
        except ImportError:
            self.skipTest("requires HTTPX's optional Brotli decoder")
        payload = b'{"error":{"code":"forbidden","message":"fixture refusal"}}'
        advertised = []

        async def handle(request):
            encodings = [v.strip().lower() for v in request.headers.get('accept-encoding', '').split(',')]
            advertised.append(encodings)
            if 'br' in encodings:
                encoding, body = 'br', brotli.compress(payload)
            elif 'gzip' in encodings:
                encoding, body = 'gzip', gzip.compress(payload)
            else:
                encoding, body = 'identity', payload
            return httpx.Response(403, stream=Chunks([body]), headers={'content-encoding': encoding})

        async with Client(GATEWAY, TOKEN, transport=httpx.MockTransport(handle)) as client:
            with self.assertRaises(GatewayError) as refused:
                await Messaging(client).whoami()
        self.assertEqual(refused.exception.status_code, 403)
        self.assertEqual(
            (refused.exception.code, refused.exception.remote_message),
            ('forbidden', 'fixture refusal'),
            f'advertised encodings: {advertised!r}',
        )

    # --- transport behaviour ---------------------------------------------------------------

    async def test_empty_body_is_none(self):
        _, messaging = self.make(httpx.Response(200, content=b''))
        self.assertIsNone(await messaging.join('design'))

    async def test_closed_client_raises_runtime_error_without_a_request(self):
        client, messaging = self.make()
        await client.close()
        with self.assertRaises(RuntimeError):
            await messaging.whoami()
        self.assertEqual(self.requests, [])

    async def test_close_cancels_a_call_in_flight_even_with_a_caller_owned_http_client(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def handle(request):
            started.set()
            await release.wait()
            return self.json_response(201, {'messageId': 'late'})

        http = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(http.aclose)
        client = Client(GATEWAY, TOKEN, http)
        call = asyncio.create_task(Messaging(client).post('design', 'x'))
        await asyncio.wait_for(started.wait(), 5)
        await asyncio.wait_for(client.close(), 5)
        with self.assertRaisesRegex(RuntimeError, 'client is closed'):
            await asyncio.wait_for(call, 5)
        self.assertEqual(client._acp_requests, set())
        self.assertFalse(http.is_closed, 'a caller-owned HTTP client stays open')

    async def test_caller_cancellation_is_not_reported_as_close(self):
        started = asyncio.Event()

        async def handle(request):
            started.set()
            await asyncio.Event().wait()

        client, _ = self.make()
        client._http = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(client._http.aclose)
        call = asyncio.create_task(Messaging(client).whoami())
        await asyncio.wait_for(started.wait(), 5)
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call
        self.assertEqual(client._acp_requests, set())

    async def test_response_over_8_mib_is_a_protocol_error(self):
        self.assertEqual(messaging_module.MAX_RESPONSE_BYTES, 8 * 1024 * 1024)
        stream = Chunks([b' ' * (1024 * 1024)] * 8 + [b'[]'])
        _, messaging = self.make(httpx.Response(200, stream=stream))
        with self.assertRaises(ProtocolError):
            await messaging.threads()
        self.assertTrue(stream.closed, 'response closed after the cap')

    async def test_response_at_8_mib_is_accepted(self):
        body = b'[]' + b' ' * (8 * 1024 * 1024 - 2)
        _, messaging = self.make(httpx.Response(200, stream=Chunks([body])))
        self.assertEqual(await messaging.threads(), [])

    async def test_non_utf8_body_is_a_protocol_error(self):
        _, messaging = self.make(httpx.Response(200, content=b'{"name":"\xff"}'))
        with self.assertRaises(ProtocolError):
            await messaging.whoami()

    async def test_transport_error_is_not_retried(self):
        _, messaging = self.make(httpx.ConnectError('refused'))
        with self.assertRaises(TransportError) as raised:
            await messaging.post('design', 'hello')
        self.assertIn('not retried', str(raised.exception))
        self.assertIsInstance(raised.exception.__cause__, httpx.TransportError)
        self.assertEqual(len(self.requests), 1)

    async def test_redirect_is_a_gateway_error_and_not_followed(self):
        redirect = httpx.Response(302, headers={'location': GATEWAY + '/elsewhere'})
        _, messaging = self.make(redirect, self.json_response(200, {'name': 'x'}))
        with self.assertRaises(GatewayError) as raised:
            await messaging.whoami()
        self.assertEqual(raised.exception.status_code, 302)
        self.assertEqual(len(self.requests), 1, 'redirect not followed')

    async def test_send_never_carries_cookies_from_the_http_client(self):
        requests = []

        async def handle(request):
            requests.append(request)
            return self.json_response(201, {'messageId': 'm_1'})

        http = httpx.AsyncClient(transport=httpx.MockTransport(handle), cookies={'session': 'leak'})
        self.addAsyncCleanup(http.aclose)
        client = Client(GATEWAY, TOKEN, http)
        self.addAsyncCleanup(client.close)
        self.assertEqual(await Messaging(client).post('design', 'hello'), {'messageId': 'm_1'})
        self.assertNotIn('cookie', requests[0].headers)

    # --- entry point -----------------------------------------------------------------------

    def test_public_import(self):
        self.assertIs(sdk.Messaging, messaging_module.Messaging)
        self.assertIn('Messaging', sdk.__all__)

    async def test_nexus_messaging_resolves_nothing_until_first_call(self):
        instance = Nexus(url=GATEWAY, token=TOKEN)
        self.addAsyncCleanup(instance.close)
        messaging = instance.messaging
        self.assertIsInstance(messaging, Messaging)
        self.assertIsNone(instance._client, 'attribute access creates no client')
        self.assertIs(messaging._client(), instance.client, 'calls use the shared Nexus client')

    async def test_nexus_messaging_missing_configuration_surfaces_on_await(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('NEXUS_GATEWAY_URL', None); os.environ.pop('NEXUS_REST_TOKEN', None)
            instance = Nexus()
            messaging = instance.messaging
            pending = messaging.whoami()
            self.assertIsNone(instance._client)
            with self.assertRaises(NexusConfigError) as missing:
                await pending
            self.assertIn('NEXUS_GATEWAY_URL', str(missing.exception))
            with self.assertRaises(NexusConfigError) as missing_token:
                await Nexus(url=GATEWAY).messaging.threads()
            self.assertIn('NEXUS_REST_TOKEN', str(missing_token.exception))


if __name__ == '__main__':
    unittest.main()
