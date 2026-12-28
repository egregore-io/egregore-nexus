import json
import unittest
from pathlib import Path

import httpx

from egregore.nexus import Client, GatewayError, IdentityError, Nexus, bind_identities

FIXTURE = json.loads((Path(__file__).parents[2] / 'fixtures' / 'identities.json').read_text('utf-8'))
ERRORS = {'GatewayError': GatewayError, 'IdentityError': IdentityError}


async def invoke(nexus, case):
    owner = nexus if case['call'].startswith('send') else nexus.identities
    return await getattr(owner, case['call'])(*case['args'], **case['kwargs'])


class IdentitiesTests(unittest.IsolatedAsyncioTestCase):
    def nexus(self, response):
        self.requests = []

        def handle(request):
            self.requests.append(request)
            return httpx.Response(response['status'], json=response['body'])

        nexus = Nexus(FIXTURE['gateway'], FIXTURE['token'])
        nexus._client = Client(FIXTURE['gateway'], FIXTURE['token'], transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(nexus.close)
        return nexus

    async def test_fixture_cases(self):
        for case in FIXTURE['cases']:
            with self.subTest(case['name']):
                self.assertEqual(await invoke(self.nexus(case['response']), case), case['result'])
                expected = case['request']
                self.assertEqual(len(self.requests), 1 if expected else 0)
                if expected:
                    request = self.requests[0]
                    self.assertEqual((request.method, request.url.path), (expected['method'], expected['path']))
                    self.assertEqual(dict(request.url.params.multi_items()), expected['query'])
                    self.assertEqual(json.loads(request.content) if request.content else None, expected['body'])

    async def test_fixture_failures(self):
        for case in FIXTURE['failures']:
            with self.subTest(case['name']):
                with self.assertRaises(ERRORS[case['error']]) as caught:
                    await invoke(self.nexus(case['response']), case)
                self.assertEqual(caught.exception.code, case['code'])

    async def test_fixture_invalid(self):
        for case in FIXTURE['invalid']:
            with self.subTest(case['name']):
                nexus = self.nexus({'status': 200, 'body': {}})
                with self.assertRaises(ValueError):
                    await invoke(nexus, case)
                self.assertEqual(self.requests, [])

    async def test_standalone_binding_and_a_stored_route(self):
        person, agent = FIXTURE['cases'][0]['result'][:2]
        requests = []

        async def request(method, path, *, query=None, body=None):
            requests.append((method, path, body))
            if method == 'POST':
                return {'messageId': 'm_1'}
            return {'identities': [person, agent], 'notChecked': []}

        bound = bind_identities(request)
        self.assertEqual([route['name'] async for route in bound.identities], ['morgan', 'review'])
        await bound.send(json.loads(json.dumps(agent)), 'hello')
        self.assertEqual(len(requests), 2, 'sending looks nothing up')
        self.assertEqual(requests[1][2]['to'], {
            'verb': 'route', 'kind': 'agent', 'id': agent['id'], 'nodeId': agent['node']['id']})


if __name__ == '__main__':
    unittest.main()
