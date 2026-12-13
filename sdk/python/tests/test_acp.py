import asyncio
import json
import unittest

import httpx

from egregore.nexus import Client, GatewayError, ProtocolError, TransportError


HEADERS = {'x-nexus-agent-id': 'a', 'x-nexus-session-id': 's'}
OPTIONS = [{'id': 'native-model', 'name': 'Model', 'type': 'select', 'currentValue': 'a',
            'options': [{'group': 'recommended', 'name': 'Recommended', 'options': [{'value': 'a', 'name': '日本語'}]}]}]
STATE = {'version': 1, 'binding': {'agentId': 'a', 'runtimeId': 'r', 'sessionId': 's'},
         'backend': 'acp', 'revision': 1, 'initialize': {'protocolVersion': 1},
         'session': {'sessionId': 'native', 'configOptions': OPTIONS}, 'methods': ['session/set_config_option']}


class AcpTests(unittest.IsolatedAsyncioTestCase):
    async def test_boolean_setters_preserve_false_true_and_keep_strings_as_ids(self):
        requests = []
        def serve(request):
            body = json.loads(request.content); requests.append(body)
            return httpx.Response(200, headers=HEADERS, json={'jsonrpc':'2.0', 'id':body['id'],
                'result':{'configOptions':[{'id':'toggle', 'name':'Toggle', 'type':'boolean', 'currentValue':body['params']['value']}]}})
        async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
            acp = client.sessions.bind('a', 's').acp
            for value in [False, True]:
                result = await acp.set_config_option('toggle', value)
                self.assertIs(result['configOptions'][0]['currentValue'], value)
                self.assertEqual(requests[-1]['params'], {'sessionId':'s', 'configId':'toggle', 'type':'boolean', 'value':value})
            for value in ['false', 'true']:
                await acp.set_config_option('select-id', value)
                self.assertEqual(requests[-1]['params'], {'sessionId':'s', 'configId':'select-id', 'value':value})
            for value in [0, 1, 0.0, 1.0, [], {}]:
                with self.assertRaises(ValueError): await acp.set_config_option('toggle', value)
        self.assertEqual(len(requests), 4)

    async def test_exact_state_and_standard_setter_preserve_full_config(self):
        requests = []
        def serve(request):
            requests.append(request)
            self.assertEqual(request.url.params['agentId'], 'a')
            self.assertEqual(request.url.params['expectedSessionId'], 's')
            self.assertEqual(request.headers['authorization'], 'Bearer secret')
            self.assertNotIn('cookie', request.headers)
            if request.method == 'GET':
                return httpx.Response(200, headers=HEADERS, json=STATE)
            body = json.loads(request.content)
            self.assertEqual(body['method'], 'session/set_config_option')
            self.assertEqual(body['params'], {'sessionId': 's', 'configId': 'native-model', 'value': 'a'})
            return httpx.Response(200, headers=HEADERS, json={'jsonrpc': '2.0', 'id': body['id'], 'result': {'configOptions': OPTIONS}})
        async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
            acp = client.sessions.bind('a', 's').acp
            self.assertEqual(await acp.state(), STATE)
            self.assertEqual(await acp.set_config_option('native-model', 'a'), {'configOptions': OPTIONS})
        self.assertEqual([r.url.path for r in requests], ['/api/v1/sessions/s/config', '/api/v1/sessions/s/acp'])

    async def test_no_replay_after_transport_or_scoped_error(self):
        for transport_error in [False, True]:
            count = 0
            def serve(request):
                nonlocal count
                count += 1
                if transport_error:
                    raise httpx.ReadError('connection lost after mutation', request=request)
                return httpx.Response(403)
            async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
                with self.assertRaises(TransportError if transport_error else GatewayError):
                    await client.sessions.bind('a', 's').acp.set_config_option('native-model', 'a')
            self.assertEqual(count, 1)

    async def test_foreign_header_state_and_response_id_are_rejected(self):
        for fault in ['header', 'binding', 'id', 'both']:
            def serve(request):
                if request.method == 'GET':
                    body = {**STATE, 'binding': {**STATE['binding'], 'agentId': 'foreign'}}
                else:
                    call = json.loads(request.content)
                    body = {'jsonrpc': '2.0', 'id': 'different' if fault == 'id' else call['id'], 'result': {}}
                    if fault == 'both': body['error'] = {'code': -32601, 'message': 'unsupported'}
                return httpx.Response(200, headers={**HEADERS, 'x-nexus-agent-id': 'foreign'} if fault == 'header' else HEADERS, json=body)
            async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
                with self.assertRaises(ProtocolError):
                    acp = client.sessions.bind('a', 's').acp
                    await (acp.state() if fault in ['header', 'binding'] else acp.set_config_option('native-model', 'a'))

    async def test_native_error_is_typed_not_an_invented_success(self):
        from egregore.nexus.acp import AcpError
        def serve(request):
            call = json.loads(request.content)
            return httpx.Response(200, headers=HEADERS, json={'jsonrpc': '2.0', 'id': call['id'],
                'error': {'code': -32601, 'message': 'unsupported', 'data': {'native': True}}})
        async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
            with self.assertRaises(AcpError) as error:
                await client.sessions.bind('a', 's').acp.set_mode('code')
            self.assertEqual(error.exception.code, -32601)
            self.assertEqual(error.exception.data, {'native': True})

    async def test_cancel_is_a_notification_and_invalid_values_never_send(self):
        requests = []
        def serve(request):
            requests.append(request)
            call = json.loads(request.content)
            self.assertEqual(call, {'jsonrpc': '2.0', 'method': 'session/cancel', 'params': {'sessionId': 's'}})
            return httpx.Response(204, headers=HEADERS)
        async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
            acp = client.sessions.bind('a', 's').acp
            for value in [None, 0, 1, 0.0, 1.0, {}, [], '']:
                with self.assertRaises(ValueError): await acp.set_config_option('native-model', value)
            await acp.cancel()
        self.assertEqual(len(requests), 1)

    async def test_borrowed_cookie_auth_cannot_override_scoped_bearer(self):
        def serve(request):
            self.assertNotIn('cookie', request.headers)
            self.assertEqual(request.headers['authorization'], 'Bearer secret')
            return httpx.Response(200, headers=HEADERS, json=STATE)
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve), cookies={'nexus_human': 'wrong'}, auth=('wrong', 'wrong')) as http:
            async with Client('http://gateway', 'secret', http_client=http) as client:
                await client.sessions.bind('a', 's').acp.state()
            self.assertFalse(http.is_closed)

    async def test_close_cancels_and_joins_borrowed_http_setter(self):
        admitted = asyncio.Event()
        release = asyncio.Event()
        async def serve(request):
            admitted.set()
            await release.wait()
            body = json.loads(request.content)
            return httpx.Response(200, headers=HEADERS, json={'jsonrpc': '2.0', 'id': body['id'], 'result': {'configOptions': OPTIONS}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as http:
            client = Client('http://gateway', 'secret', http_client=http)
            pending = asyncio.create_task(client.sessions.bind('a', 's').acp.set_config_option('native-model', 'a'))
            try:
                await admitted.wait()
                await client.close()

                self.assertTrue(pending.done())
                with self.assertRaises(asyncio.CancelledError): await pending
                self.assertFalse(http.is_closed)
            finally:
                release.set()
                await asyncio.gather(pending, return_exceptions=True)
                await client.close()

    async def test_invalid_configuration_envelopes_fail_before_use(self):
        for field, value in [('backend', 'fabricated'), ('revision', True), ('methods', [None]), ('session', {})]:
            with self.subTest(field=field):
                async with Client('http://gateway', 'secret', transport=httpx.MockTransport(
                        lambda request: httpx.Response(200, headers=HEADERS, json={**STATE, field: value}))) as client:
                    with self.assertRaises(ProtocolError): await client.sessions.bind('a', 's').acp.state()


if __name__ == '__main__': unittest.main()
