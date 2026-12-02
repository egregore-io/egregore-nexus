import asyncio
import copy
import json
from pathlib import Path
from types import SimpleNamespace
import unittest

import httpx
from egregore.nexus import Client, RetryPolicy
from nexus_pact_recorder.protocol import RecorderError, validate_batch

FIXTURE = Path(__file__).resolve().parents[3] / 'sdk/fixtures/session-events.v1.json'


class Frames(httpx.AsyncByteStream):
    def __init__(self, packet, done): self.packet, self.done = packet, done
    async def __aiter__(self):
        for value in [self.packet['source'], *self.packet['events']]:
            yield b'data: ' + json.dumps(value).encode() + b'\n\n'
        self.done.set()
        await asyncio.Event().wait()


class BoundaryStore:
    """Consumer-only seam fake. Native durability has independent process tests."""
    def __init__(self, source, failure=False):
        self.source, self.failure = source, failure
        self.batches = []
        self.receipt = None
        self.version = {'file_identity': 'a' * 64, 'generation': 1, 'branch_id': 'main', 'revision': 0}
    def status(self): return {'version': copy.deepcopy(self.version), 'latest_receipt': copy.deepcopy(self.receipt)}
    def append(self, batch):
        if self.failure: raise RecorderError('native_outcome_unknown')
        validate_batch(batch)
        self.batches.append(copy.deepcopy(batch))
        self.version['revision'] += 1
        self.receipt = {'version': copy.deepcopy(self.version), 'transaction_id': 't' + str(self.version['revision']),
                        'source': self.source, 'batch_id': batch['batch_id'], 'checkpoint': batch['checkpoint'],
                        'request_digest': 'b' * 64, 'row_ids': [batch['records'][0]['record_id']]}
        return {'status': 'committed', 'receipt': copy.deepcopy(self.receipt)}


class ConsumerTests(unittest.IsolatedAsyncioTestCase):
    async def test_sdk_keeps_recording_after_large_inline_image(self):
        from nexus_pact_recorder.consumer import consume
        from nexus_pact_recorder.evidence import source_identity
        packet = json.loads(FIXTURE.read_text())
        packet['events'][2]['event']['data']['content'] = json.dumps([
            {'type': 'image', 'source': {'type': 'base64', 'media_type': 'image/png',
                                       'data': 'A' * 524_816}}], separators=(',', ':'))
        binding = {'gateway': 'http://gateway', **packet['binding']}
        store, done = BoundaryStore(source_identity(binding)), asyncio.Event()
        def serve(request):
            return httpx.Response(200, headers={**packet['headers'], 'content-type': 'text/event-stream'},
                                  stream=Frames(packet, done))
        async with Client('http://gateway', 'token', transport=httpx.MockTransport(serve),
                          retry_policy=RetryPolicy(max_attempts=0)) as client:
            state = {}
            task = asyncio.create_task(consume(client, binding, store, state))
            delivered = asyncio.create_task(done.wait())
            try:
                await asyncio.wait_for(asyncio.wait({task, delivered}, return_when=asyncio.FIRST_COMPLETED), 2)
                self.assertEqual(state['state'], 'recording')
                self.assertTrue(done.is_set())
                self.assertEqual([b['records'][0]['payload']['envelope'] for b in store.batches], packet['events'])
                self.assertEqual(store.receipt['checkpoint'], packet['events'][-1]['cursor'])
            finally:
                task.cancel()
                await task
                delivered.cancel()
                await asyncio.gather(delivered, return_exceptions=True)

    async def test_real_sdk_observes_all_seven_without_lens_or_input_calls(self):
        from nexus_pact_recorder.consumer import consume
        from nexus_pact_recorder.evidence import source_identity
        packet = json.loads(FIXTURE.read_text())
        binding = {'gateway': 'http://gateway', **packet['binding']}
        store, done, methods = BoundaryStore(source_identity(binding)), asyncio.Event(), []
        def serve(request):
            methods.append(request.method)
            return httpx.Response(200, headers={**packet['headers'], 'content-type': 'text/event-stream'},
                                  stream=Frames(packet, done))
        async with Client('http://gateway', 'token', transport=httpx.MockTransport(serve),
                          retry_policy=RetryPolicy(max_attempts=0)) as client:
            state = {}
            task = asyncio.create_task(consume(client, binding, store, state))
            await asyncio.wait_for(done.wait(), 2)
            self.assertEqual(len(store.batches), 7)
            self.assertEqual(store.receipt['checkpoint'], packet['events'][-1]['cursor'])
            self.assertEqual(state['receipt'], store.receipt)
            task.cancel()
            await task
        self.assertEqual(methods, ['GET'])
        self.assertEqual([x['records'][0]['payload']['envelope'] for x in store.batches], packet['events'])

    async def test_uncertain_append_stops_intake_and_does_not_ack(self):
        from nexus_pact_recorder.consumer import consume
        from nexus_pact_recorder.evidence import source_identity
        packet = json.loads(FIXTURE.read_text())
        binding = {'gateway': 'http://gateway', **packet['binding']}
        store = BoundaryStore(source_identity(binding), failure=True)
        acknowledgements = []
        delivery = SimpleNamespace(source=SimpleNamespace(descriptor=packet['source']),
                                   envelope=packet['events'][0], cursor=packet['events'][0]['cursor'],
                                   ack=lambda: acknowledgements.append(True))
        class Stream:
            async def __aenter__(self): return self
            async def __aexit__(self, *args): pass
            def __aiter__(self): return self
            async def __anext__(self): return delivery
        client = SimpleNamespace(sessions=SimpleNamespace(bind=lambda *a: SimpleNamespace(
            events=SimpleNamespace(open=lambda **kw: Stream()))))
        state = {}
        await asyncio.wait_for(consume(client, binding, store, state), 2)
        self.assertEqual(state['state'], 'error')
        self.assertEqual(state['error'], 'native_outcome_unknown')
        self.assertEqual(acknowledgements, [])
        self.assertIsNone(store.receipt)

    async def test_native_size_rejection_never_acks_or_skips_the_occurrence(self):
        from nexus_pact_recorder.consumer import commit_record, consume
        from nexus_pact_recorder.evidence import occurrence_record, source_identity
        packet = json.loads(FIXTURE.read_text())
        binding = {'gateway': 'http://gateway', **packet['binding']}
        store = BoundaryStore(source_identity(binding))
        state = {}
        first = packet['events'][0]
        commit_record(store, occurrence_record(binding, packet['source'], first, 1), first['cursor'], state)
        before = copy.deepcopy(store.receipt)
        oversized = copy.deepcopy(packet['events'][1])
        oversized['event']['data']['text'] = 'x' * (1024 * 1024)
        acknowledgements, delivered = [], []
        class Stream:
            async def __aenter__(self): return self
            async def __aexit__(self, *args): pass
            def __aiter__(self): return self
            async def __anext__(self):
                if delivered:
                    delivered.append('successor-requested')
                    raise StopAsyncIteration
                delivered.append('oversized')
                return SimpleNamespace(source=SimpleNamespace(descriptor=packet['source']),
                    envelope=oversized, cursor=oversized['cursor'],
                    ack=lambda: acknowledgements.append(True))
        client = SimpleNamespace(sessions=SimpleNamespace(bind=lambda *a: SimpleNamespace(
            events=SimpleNamespace(open=lambda **kw: Stream()))))
        await asyncio.wait_for(consume(client, binding, store, state), 2)
        self.assertEqual(state['state'], 'error')
        self.assertEqual(state['error'], 'frame_too_large')
        self.assertEqual(acknowledgements, [])
        self.assertEqual(delivered, ['oversized'])
        self.assertEqual(store.receipt, before)
        self.assertEqual(state['receipt'], before)


if __name__ == '__main__': unittest.main()
