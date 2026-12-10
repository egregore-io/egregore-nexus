import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

import egregore.nexus as sdk
from egregore.nexus import (
    Agents, Client, GatewayError, Nexus, NexusConfigError, ProtocolError, SessionAcp, TransportError,
)
from egregore.nexus import agents as agents_module

FIXTURE = json.loads((Path(__file__).parents[2] / 'fixtures' / 'agents.v1.json').read_text('utf-8'))
GATEWAY = FIXTURE['gateway']
TOKEN = FIXTURE['token']
ERRORS = {'GatewayError': GatewayError, 'ProtocolError': ProtocolError, 'TransportError': TransportError}


class AgentsTests(unittest.IsolatedAsyncioTestCase):
    def make(self, *responses):
        """Agents over a Client whose transport answers with ``responses`` in order."""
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
        return client, Agents(client)

    @staticmethod
    def json_response(status, body, headers=None):
        return httpx.Response(status, content=json.dumps(body).encode('utf-8'),
                              headers={'content-type': 'application/json', **(headers or {})})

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
        for name, value in expected['headers'].items():
            self.assertEqual(request.headers.get(name), value)
        if 'idempotency-key' not in expected['headers']:
            self.assertNotIn('idempotency-key', request.headers)
        self.assertEqual(request.headers['authorization'], 'Bearer ' + TOKEN)
        self.assertNotIn('cookie', request.headers)
        self.assertEqual(request.headers['accept'], 'application/json')

    # --- fixture ---------------------------------------------------------------------------

    async def test_fixture_cases(self):
        self.assertEqual(FIXTURE['version'], 1)
        self.assertTrue(FIXTURE['cases'])
        for case in FIXTURE['cases']:
            with self.subTest(case['name']):
                _, agents = self.make(self.json_response(case['response']['status'], case['response']['body']))
                result = await getattr(agents, case['call'])(*case['args'], **case['kwargs'])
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
                _, agents = self.make(response)
                with self.assertRaises(ERRORS[case['error']]) as raised:
                    await getattr(agents, case['call'])(*case['args'], **case['kwargs'])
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
                _, agents = self.make()
                with self.assertRaises(ValueError):
                    await getattr(agents, case['call'])(*case['args'], **case['kwargs'])
                self.assertEqual(self.requests, [])

    # --- argument rules beyond the fixture ---------------------------------------------------

    async def test_more_argument_checks_fail_before_any_request(self):
        _, agents = self.make()
        bad = [
            lambda: agents.get(42), lambda: agents.get('a' * 4097),
            lambda: agents.runtimes(None, include_stopped=1),
            lambda: agents.launch(None), lambda: agents.launch('claude', name=7), lambda: agents.launch('claude', cwd=''),
            lambda: agents.launch('claude', initial_prompt=3), lambda: agents.launch('claude', auto_reply='All'),
            lambda: agents.stop('a_ben', 's' * 257), lambda: agents.stop('a_ben', ' s'), lambda: agents.stop('a_ben', '.'),
            lambda: agents.stop('a_ben', 's\\x'), lambda: agents.stop('a_ben', 's\u007f'), lambda: agents.stop('a_ben', 's '),
            lambda: agents.stop('a_ben', 's_ben', idempotency_key='k' * 257),
            lambda: agents.restart('a_ben', 's_ben', idempotency_key=1),
            lambda: agents.lifecycle_status('a_ben', 'c_1', None),
        ]
        for call in bad:
            with self.assertRaises(ValueError):
                await call()
        self.assertEqual(self.requests, [])

    async def test_exact_ids_accept_256_characters(self):
        receipt = {'commandId': 'c', 'status': 'pending', 'createdAt': 1, 'revision': 1, 'seq': 1, 'sessionId': 's' * 256}
        _, agents = self.make(self.json_response(202, receipt))
        self.assertEqual(await agents.stop('a_ben', 's' * 256, idempotency_key='k' * 256), receipt)
        self.assertEqual(self.requests[0].headers['idempotency-key'], 'k' * 256)

    async def test_t898_lifecycle_key_requires_per_call_opt_in(self):
        requests = []
        receipt = next(case['result'] for case in FIXTURE['cases'] if case['call'] == 'stop')

        async def handle(request):
            requests.append(request)
            return self.json_response(202, receipt)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handle), headers={'Idempotency-Key': 'unrelated-default'},
        ) as http:
            async with Client(GATEWAY, TOKEN, http_client=http) as client:
                agents = Agents(client)
                await agents.stop('a_ben', 's_ben')
                await agents.stop('a_ben', 's_ben', idempotency_key='chosen-key')

        self.assertEqual([request.headers.get('idempotency-key') for request in requests], [None, 'chosen-key'])

    async def test_launch_config_is_not_exposed(self):
        _, agents = self.make()
        with self.assertRaises(TypeError):
            await agents.launch('claude', launch_config={'version': 1})
        self.assertEqual(self.requests, [])

    async def test_lifecycle_actions_share_one_private_call(self):
        self.assertFalse(hasattr(Agents, 'lifecycle'), 'no public free-form action entry point')
        for action in ('stop', 'restart', 'resume'):
            self.assertTrue(callable(getattr(Agents, action)))

    # --- transport behaviour (shared with Messaging) ----------------------------------------

    async def test_closed_client_raises_runtime_error_without_a_request(self):
        client, agents = self.make()
        await client.close()
        with self.assertRaises(RuntimeError):
            await agents.get('a_ben')
        self.assertEqual(self.requests, [])

    async def test_transport_error_is_not_retried(self):
        _, agents = self.make(httpx.ConnectError('refused'))
        with self.assertRaises(TransportError) as raised:
            await agents.stop('a_ben', 's_ben')
        self.assertIn('not retried', str(raised.exception))
        self.assertEqual(len(self.requests), 1)

    async def test_redirect_is_a_gateway_error_and_not_followed(self):
        redirect = httpx.Response(302, headers={'location': GATEWAY + '/elsewhere'})
        _, agents = self.make(redirect, self.json_response(200, {'runtimes': []}))
        with self.assertRaises(GatewayError) as raised:
            await agents.runtimes()
        self.assertEqual(raised.exception.status_code, 302)
        self.assertEqual(len(self.requests), 1, 'redirect not followed')

    # --- ACP reuse ---------------------------------------------------------------------------

    async def test_config_is_the_existing_session_acp_on_the_same_client(self):
        state = {'version': 1, 'binding': {'agentId': 'a_ben', 'sessionId': 's_ben', 'runtimeId': 's_ben'},
                 'backend': 'acp', 'revision': 1, 'initialize': None, 'session': None, 'methods': []}
        client, agents = self.make(self.json_response(200, state, {'x-nexus-agent-id': 'a_ben', 'x-nexus-session-id': 's_ben'}))
        config = agents.config('a_ben', 's_ben')
        self.assertIsInstance(config, SessionAcp)
        self.assertEqual(self.requests, [], 'binding sends nothing')
        self.assertEqual(await config.state(), state)
        request = self.requests[0]
        self.assertEqual(request.url.path, '/api/v1/sessions/s_ben/config')
        self.assertEqual(dict(request.url.params), {'agentId': 'a_ben', 'expectedSessionId': 's_ben'})
        self.assertEqual(request.headers['authorization'], 'Bearer ' + TOKEN)
        with self.assertRaises(ValueError):
            agents.config('a_ben', '')
        with self.assertRaises(ValueError):
            agents.config('', 's_ben')

    async def test_acp_is_the_existing_bound_connect_on_the_same_client(self):
        client, agents = self.make()
        connection = agents.acp('a_ben', 's_ben', handshake_timeout=5)
        self.assertIs(connection.client, client)
        self.assertEqual((connection.agent, connection.session), ('a_ben', 's_ben'))
        self.assertEqual(connection.kwargs['handshake_timeout'], 5)
        self.assertTrue(hasattr(connection, '__aenter__') and hasattr(connection, '__aexit__'))
        with self.assertRaises(ValueError):
            agents.acp('a_ben', 's_ben', handshake_timeout=0)
        with self.assertRaises(ValueError):
            agents.acp('a\nb', 's_ben')
        self.assertEqual(self.requests, [])

    # --- entry point -----------------------------------------------------------------------

    def test_public_import(self):
        self.assertIs(sdk.Agents, agents_module.Agents)
        self.assertIn('Agents', sdk.__all__)

    async def test_nexus_agents_resolves_nothing_until_first_call(self):
        instance = Nexus(url=GATEWAY, token=TOKEN)
        self.addAsyncCleanup(instance.close)
        agents = instance.agents
        self.assertIsInstance(agents, Agents)
        self.assertIsNone(instance._client, 'attribute access creates no client')
        self.assertIs(agents._client(), instance.client, 'calls use the shared Nexus client')
        self.assertIs(agents.acp('a_ben', 's_ben').client, instance.client)

    async def test_nexus_agents_missing_configuration_surfaces_on_await(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('NEXUS_GATEWAY_URL', None); os.environ.pop('NEXUS_REST_TOKEN', None)
            instance = Nexus()
            pending = instance.agents.runtimes()
            self.assertIsNone(instance._client)
            with self.assertRaises(NexusConfigError) as missing:
                await pending
            self.assertIn('NEXUS_GATEWAY_URL', str(missing.exception))
            with self.assertRaises(NexusConfigError):
                Nexus(url=GATEWAY).agents.config('a_ben', 's_ben')


if __name__ == '__main__':
    unittest.main()
