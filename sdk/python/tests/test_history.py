import unittest
import httpx

from egregore_nexus import Client, ProtocolError


class HistoryResourceTests(unittest.IsolatedAsyncioTestCase):
    async def test_exact_authenticated_bounded_history_and_status(self):
        requests = []
        def serve(request):
            requests.append(request)
            return httpx.Response(200, headers={'x-nexus-agent-id': 'a', 'x-nexus-session-id': 's'},
                                  json={'version': 1, 'binding': {'gateway': 'http://gateway', 'agentId': 'a', 'sessionId': 's'},
                                        'records': [], 'state': 'recording'})
        async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
            lane = client.sessions.bind('a', 's')
            page = await lane.history.page(cursor='opaque', direction='after', limit=7)
            state = await lane.recording.status()
        self.assertEqual(page['records'], [])
        self.assertEqual(state['state'], 'recording')
        self.assertEqual([r.url.path for r in requests], ['/api/v1/agent-sessions/s/history', '/api/v1/agent-sessions/s/recording'])
        self.assertEqual(requests[0].url.params['cursor'], 'opaque')
        self.assertEqual(requests[0].url.params['limit'], '7')
        for request in requests:
            self.assertEqual(request.method, 'GET')
            self.assertEqual(request.url.params['agentId'], 'a')
            self.assertEqual(request.url.params['expectedSessionId'], 's')
            self.assertEqual(request.headers['authorization'], 'Bearer secret')
            self.assertNotIn('cookie', request.headers)

    async def test_foreign_response_refused_and_bool_limit_rejected(self):
        def serve(request):
            return httpx.Response(200, headers={'x-nexus-agent-id': 'b', 'x-nexus-session-id': 's'},
                                  json={'version': 1, 'binding': {'agentId': 'b', 'sessionId': 's'}})
        async with Client('http://gateway', 'secret', transport=httpx.MockTransport(serve)) as client:
            lane = client.sessions.bind('a', 's')
            with self.assertRaises(ProtocolError): await lane.history.page()
            with self.assertRaises(ValueError): await lane.history.page(limit=True)

    async def test_cookie_jar_and_injected_auth_cannot_override_bearer(self):
        def serve(request):
            self.assertNotIn('cookie', request.headers)
            self.assertEqual(request.headers['authorization'], 'Bearer secret')
            return httpx.Response(200, headers={'x-nexus-agent-id': 'a', 'x-nexus-session-id': 's'},
                                  json={'version': 1, 'binding': {'gateway': 'http://gateway', 'agentId': 'a', 'sessionId': 's'}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve), cookies={'nexus_human': 'wrong'},
                                    auth=('wrong', 'wrong')) as http:
            async with Client('http://gateway', 'secret', http_client=http) as client:
                await client.sessions.bind('a', 's').recording.status()
            self.assertFalse(http.is_closed)


if __name__ == '__main__': unittest.main()
