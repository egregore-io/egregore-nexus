import json
import unittest

from websockets.asyncio.server import serve

from egregore.nexus import (
    AcpProtocolError, AcpRemoteError, Client, NEXUS_SESSION_METHODS, NexusReception, NexusRequestSettled,
    nexus_extensions, nexus_session_event,
)
from egregore.nexus.acp_json import parse_acp


def notification(method, params):
    return parse_acp(json.dumps({'jsonrpc':'2.0', 'method':method, 'params':params}))


def result(raw):
    return parse_acp('{"jsonrpc":"2.0","id":1,"result":' + raw + '}').value['result']


class AcpExtensionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = Client('http://127.0.0.1', 'fixture-token')
        self.addAsyncCleanup(self.client.close)
        self.sent = []

    async def fixture(self, answer):
        """One scripted peer: answer(request, ws) returns raw result JSON text or {'error': ...}."""
        async def peer(ws):
            async for raw in ws:
                request = json.loads(raw)
                self.sent.append((request['method'], request['params']))
                reply = await answer(request, ws) if callable(answer) else answer
                if reply is None:
                    continue
                body = '"result":' + reply if type(reply) is str else '"error":' + json.dumps(reply['error'])
                await ws.send('{"jsonrpc":"2.0","id":' + json.dumps(request['id']) + ',' + body + '}')
        server = await serve(peer, '127.0.0.1', 0, compression=None, max_size=16 * 1024 * 1024)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        self.client._gateway = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
        return self.client.agents.bind('agent', 'session').acp

    async def test_terminal_controls_send_one_exact_primary_request_and_return_the_outcome(self):
        async def answer(request, ws):
            if request['method'] == '_nexus/session/send_queued_now':
                return '{"outcome":"sent"}'
            return '{"outcome":"not_sent","reason":"no active turn is running","future":1e400}'
        acp = await self.fixture(answer)
        async with acp.connect() as channel:
            session = channel.attach_existing()
            self.assertEqual((await session.send_queued_now())['outcome'], 'sent')
            refused = await session.background_task()
            self.assertEqual((refused['outcome'], refused['reason']), ('not_sent', 'no active turn is running'))
            self.assertEqual(refused['future'].token, '1e400', 'unknown fields stay lossless')
        self.assertEqual(self.sent, [
            ('_nexus/session/send_queued_now', {'sessionId':'primary'}),
            ('_nexus/session/background_task', {'sessionId':'primary'}),
        ])

    async def test_malformed_control_outcome_is_a_protocol_failure(self):
        replies = iter(['{}', '{"outcome":"queued"}', '{"outcome":"not_sent"}', '{"outcome":"not_sent","reason":7}', '"sent"', 'null'])
        async def answer(request, ws):
            return next(replies)
        acp = await self.fixture(answer)
        async with acp.connect() as channel:
            for _ in range(6):
                with self.assertRaises(AcpProtocolError):
                    await channel.attach_existing().send_queued_now()
        self.assertEqual(len(self.sent), 6, 'one request each, never retried')

    async def test_refused_or_unadvertised_control_raises_the_peer_error_without_retry(self):
        async def answer(request, ws):
            if request['method'] == '_nexus/session/background_task':
                return {'error':{'code':-32601, 'message':'method not found'}}
            return {'error':{'code':-32000, 'message':'outcome unknown', 'data':{'outcome':'not_sent', 'reason':'key write failed'}}}
        acp = await self.fixture(answer)
        async with acp.connect() as channel:
            session = channel.attach_existing()
            with self.assertRaises(AcpRemoteError) as unsupported:
                await session.background_task()
            self.assertEqual(unsupported.exception.code.token, '-32601')
            with self.assertRaises(AcpRemoteError) as failed:
                await session.send_queued_now()
            self.assertEqual(failed.exception.code.token, '-32000')
            self.assertEqual(failed.exception.data['reason'], 'key write failed')
        self.assertEqual(len(self.sent), 2)

    async def test_queue_snapshot_and_mutate_use_core_field_names_and_stay_lossless(self):
        async def answer(request, ws):
            if request['method'] == '_nexus/session/queue/snapshot':
                return '{"target":"agent","turnActive":false,"seq":9007199254740993,"revision":4,"commands":[]}'
            return '{"revision":5,"commands":[]}'
        acp = await self.fixture(answer)
        async with acp.connect() as channel:
            session = channel.attach_existing()
            snapshot = await session.queue_snapshot()
            self.assertEqual((snapshot['seq'].token, snapshot['revision'].token), ('9007199254740993', '4'))
            mutated = await session.queue_mutate('edit', 'mut-1', command_id='cmd_1', expected_revision=4, text='Updated')
            self.assertEqual(mutated['revision'].token, '5')
            await session.queue_mutate('reorder', 'mut-2', command_ids=['b', 'a'],
                                       expected_revisions=[{'commandId':'a', 'revision':1}])
        self.assertEqual(self.sent, [
            ('_nexus/session/queue/snapshot', {'sessionId':'primary'}),
            ('_nexus/session/queue/mutate', {'sessionId':'primary', 'action':'edit', 'clientMutationId':'mut-1',
                                             'commandId':'cmd_1', 'expectedRevision':4, 'text':'Updated'}),
            ('_nexus/session/queue/mutate', {'sessionId':'primary', 'action':'reorder', 'clientMutationId':'mut-2',
                                             'commandIds':['b', 'a'], 'expectedRevisions':[{'commandId':'a', 'revision':1}]}),
        ])

    async def test_invalid_queue_mutation_sends_nothing_and_a_conflict_keeps_the_channel_usable(self):
        async def answer(request, ws):
            if request['method'] == '_nexus/session/queue/mutate':
                return {'error':{'code':-32000, 'message':'queue mutation conflict', 'data':{'error':'queue mutation conflict', 'revision':6}}}
            return '{"commands":[]}'
        acp = await self.fixture(answer)
        async with acp.connect() as channel:
            session = channel.attach_existing()
            for action, mutation_id in [('delete', 'm'), (None, 'm'), ('cancel', ''), ('cancel', '  '), ('cancel', None), ('cancel', 7)]:
                with self.assertRaises(ValueError):
                    await session.queue_mutate(action, mutation_id)
            with self.assertRaises(TypeError):
                await session.queue_mutate('cancel', 'm', session_id='s_other')
            self.assertEqual(self.sent, [])
            with self.assertRaises(AcpRemoteError) as conflict:
                await session.queue_mutate('cancel', 'm', command_id='c', expected_revision=5)
            self.assertEqual(conflict.exception.code.token, '-32000')
            self.assertEqual(conflict.exception.data['revision'].token, '6')
            self.assertEqual((await session.queue_snapshot())['commands'], (), 'channel still open after a conflict')

    async def test_reception_facts_arrive_through_updates_in_order_with_their_prompt(self):
        async def answer(request, ws):
            if request['method'] != 'session/prompt':
                return None
            rid = json.dumps(request['id'])
            await ws.send('{"jsonrpc":"2.0","method":"_nexus/session/reception","params":{"sessionId":"primary","requestId":' + rid + ',"stage":"terminal_received","admission":"written"}}')
            await ws.send('{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}}}')
            await ws.send('{"jsonrpc":"2.0","method":"_nexus/session/reception","params":{"sessionId":"primary","requestId":' + rid + ',"stage":"api_accepted"}}')
            return '{"stopReason":"end_turn"}'
        acp = await self.fixture(answer)
        seen = []
        async with acp.connect() as channel:
            result_ = await channel.attach_existing().prompt([{'type':'text', 'text':'hello'}])
            self.assertEqual(result_['stopReason'], 'end_turn')
            updates = channel.updates()
            for _ in range(3):
                frame = await anext(updates)
                fact = nexus_session_event(frame)
                seen.append((fact.stage, fact.admission, fact.has_request_id) if fact else frame.value['method'])
            await updates.aclose()
        self.assertEqual(seen, [('terminal_received', 'written', True), 'session/update', ('api_accepted', None, True)])


class AcpExtensionShapeTests(unittest.TestCase):
    def test_nexus_extensions_reads_the_advertisement_and_refuses_a_malformed_one(self):
        def initialized(extensions):
            return result('{"protocolVersion":1,"_meta":{"nexus":{"extensions":' + extensions + '}}}')
        offered = nexus_extensions(initialized('["_nexus/session/send_queued_now","_nexus/session/reception"]'))
        self.assertEqual(offered, ('_nexus/session/send_queued_now', '_nexus/session/reception'))
        self.assertNotIn(NEXUS_SESSION_METHODS['background_task'], offered)
        for absent in ['{"protocolVersion":1}', '{"protocolVersion":1,"_meta":null}', '{"protocolVersion":1,"_meta":{"nexus":{}}}']:
            self.assertEqual(nexus_extensions(result(absent)), ())
        for malformed in ['"all"', '[1]', 'null', '{}']:
            with self.assertRaises(AcpProtocolError, msg=malformed):
                nexus_extensions(initialized(malformed))
        with self.assertRaises(AcpProtocolError):
            nexus_extensions(None)

    def test_method_names_are_read_only(self):
        with self.assertRaises(TypeError):
            NEXUS_SESSION_METHODS['reception'] = 'other'

    def test_session_event_types_reception_and_settlement_and_ignores_everything_else(self):
        received = nexus_session_event(notification('_nexus/session/reception', {
            'sessionId':'primary', 'requestId':'p-1', 'stage':'terminal_received', 'admission':'submitted'}))
        self.assertEqual(received, NexusReception('primary', 'terminal_received', 'submitted', True, 'p-1'))
        accepted = nexus_session_event(parse_acp(
            '{"jsonrpc":"2.0","method":"_nexus/session/reception","params":{"sessionId":"primary","requestId":9007199254740993,"stage":"api_accepted"}}'))
        self.assertEqual((accepted.stage, accepted.admission, accepted.request_id.token), ('api_accepted', None, '9007199254740993'))
        self.assertFalse(nexus_session_event(notification('_nexus/session/reception', {'sessionId':'primary', 'stage':'api_accepted'})).has_request_id)
        settled = nexus_session_event(notification('_nexus/session/request_settled', {
            'sessionId':'primary', 'requestId':'req_abc', 'state':'resolved', 'resolvedBy':'acp'}))
        self.assertEqual(settled, NexusRequestSettled('primary', 'req_abc', 'resolved', 'acp'))

        self.assertIsNone(nexus_session_event(notification('session/update', {'sessionId':'primary', 'update':{}})))
        self.assertIsNone(nexus_session_event(parse_acp('{"jsonrpc":"2.0","id":1,"method":"_nexus/session/reception","params":{}}')))
        self.assertIsNone(nexus_session_event(None))
        for params in [{'stage':'api_accepted'}, {'sessionId':'primary'}, {'sessionId':'primary', 'stage':'x', 'admission':1}]:
            with self.assertRaises(AcpProtocolError):
                nexus_session_event(notification('_nexus/session/reception', params))
        for params in [{'sessionId':'primary', 'requestId':'r', 'state':'resolved'},
                       {'sessionId':'primary', 'requestId':1, 'state':'resolved', 'resolvedBy':'acp'}]:
            with self.assertRaises(AcpProtocolError):
                nexus_session_event(notification('_nexus/session/request_settled', params))


if __name__ == '__main__':
    unittest.main()
