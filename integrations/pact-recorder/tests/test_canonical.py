import copy
import json
from pathlib import Path
import unittest

from nexus_pact_recorder.protocol import MAX_FRAME_BYTES, RecorderError, encode_response

FIXTURE = Path(__file__).resolve().parents[3] / 'sdk/fixtures/session-events.v1.json'


class CanonicalTests(unittest.TestCase):
    def setUp(self):
        self.fixture = json.loads(FIXTURE.read_text())
        self.binding = {'gateway': 'http://127.0.0.1:4100', 'agentId': 'a_fixture', 'sessionId': 's_fixture'}

    def test_exact_evidence_preserves_all_frames_without_message_roles(self):
        from nexus_pact_recorder.evidence import occurrence_record, source_identity
        ids = []
        for index, envelope in enumerate(self.fixture['events'], 1):
            record = occurrence_record(self.binding, self.fixture['source'], envelope, index)
            ids.append(record['record_id'])
            self.assertEqual(record['payload']['envelope'], envelope)
            self.assertEqual(record['payload']['source'], self.fixture['source'])
            self.assertEqual(record['payload']['ordinal'], index)
            self.assertNotIn('role', record)
            self.assertEqual(record['index_keys'], [source_identity(self.binding)])
        self.assertEqual(len(set(ids)), 7)
        self.assertEqual(occurrence_record(self.binding, self.fixture['source'], self.fixture['events'][2], 3)
                         ['payload']['envelope']['event']['data']['output'], '')

    def test_identity_is_occurrence_not_payload_or_receive_order(self):
        from nexus_pact_recorder.evidence import occurrence_record
        first = self.fixture['events'][1]
        changed = copy.deepcopy(first)
        changed['event']['data']['text'] = 'different'
        a = occurrence_record(self.binding, self.fixture['source'], first, 2)
        b = occurrence_record(self.binding, self.fixture['source'], changed, 30)
        self.assertEqual(a['record_id'], b['record_id'])
        self.assertNotEqual(a['payload'], b['payload'])

    def test_inline_image_over_512_kib_is_preserved_exactly(self):
        from nexus_pact_recorder.evidence import occurrence_record
        event = copy.deepcopy(self.fixture['events'][2])
        # Synthetic opaque image data matches the observed base64 byte count;
        # recording preserves bytes rather than decoding or recompressing images.
        image = [{'type': 'image', 'source': {'type': 'base64',
                  'media_type': 'image/png', 'data': 'A' * 524_816}}]
        event['event']['data']['content'] = json.dumps(image, separators=(',', ':'))
        record = occurrence_record(self.binding, self.fixture['source'], event, 1)
        self.assertGreater(len(encode_response(record)), 512 * 1024)
        self.assertLess(len(encode_response(record)), 1024 * 1024)
        self.assertEqual(record['payload']['envelope'], event)
        self.assertEqual(json.loads(record['payload']['envelope']['event']['data']['content']), image)

    def test_foreign_source_and_protocol_oversize_rejected(self):
        from nexus_pact_recorder.evidence import occurrence_record
        for change in ('foreign', 'oversize', 'ordinal'):
            event = copy.deepcopy(self.fixture['events'][0])
            if change == 'foreign': event['event']['sessionId'] = 'elsewhere'
            if change == 'oversize': event['event']['data']['text'] = 'x' * MAX_FRAME_BYTES
            with self.assertRaises(RecorderError):
                occurrence_record(self.binding, self.fixture['source'], event, True if change == 'ordinal' else 1)

    def test_gap_fact_preserves_predecessor_and_does_not_adopt_resync_cursor(self):
        from nexus_pact_recorder.evidence import gap_record
        record = gap_record(self.binding, self.fixture['gap'], None, 1)
        self.assertEqual(record['payload']['type'], 'gap')
        self.assertIsNone(record['payload']['predecessor'])
        self.assertEqual(record['payload']['envelope'], self.fixture['gap'])
        self.assertNotIn('checkpoint', record)

    def test_compaction_occurrence_record_and_validate_evidence(self):
        from nexus_pact_recorder.evidence import occurrence_record, validate_evidence
        envelope = copy.deepcopy(self.fixture['events'][0])
        envelope['event']['kind'] = 'compaction'
        envelope['event']['data']['operationId'] = 'cmp-1'
        envelope['event']['data']['phase'] = 'started'
        record = occurrence_record(self.binding, self.fixture['source'], envelope, 1)
        self.assertEqual(record['payload']['envelope'], envelope)
        validate_evidence(record, self.binding, 1)

        bad = copy.deepcopy(envelope)
        bad['event']['kind'] = 'unknown_kind'
        with self.assertRaises(RecorderError):
            occurrence_record(self.binding, self.fixture['source'], bad, 1)


if __name__ == '__main__': unittest.main()
