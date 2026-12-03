import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from nexus_pact_recorder.protocol import RecorderError

BINDING = {'gateway': 'http://127.0.0.1:4100', 'agentId': 'a', 'sessionId': 's'}


class HistoryTests(unittest.TestCase):
    def test_native_record_limit_preserves_last_receipt_on_rejection(self):
        from nexus_pact_recorder.native import EvidenceRecorder
        from nexus_pact_recorder.evidence import recording_identity, source_identity, occurrence_record
        from nexus_pact_recorder.consumer import commit_record
        fixture = Path(__file__).resolve().parents[3] / 'sdk/fixtures/session-events.v1.json'
        packet = json.loads(fixture.read_text())
        binding = {'gateway': BINDING['gateway'], **packet['binding']}
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'recordings'
            recorder = EvidenceRecorder.open(root, recording_identity(binding), source_identity(binding), create=True)
            self.addCleanup(recorder.close)
            state = {}
            frame = packet['events'][0]
            commit_record(recorder, occurrence_record(binding, packet['source'], frame, 1), frame['cursor'], state)
            before = copy.deepcopy(recorder.status())
            oversized = copy.deepcopy(packet['events'][1])
            oversized['event']['data']['text'] = 'x' * (1024 * 1024)
            record = occurrence_record(binding, packet['source'], oversized, 2)
            with self.assertRaises(RecorderError) as failure:
                commit_record(recorder, record, oversized['cursor'], state)
            self.assertEqual(failure.exception.code, 'frame_too_large')
            self.assertEqual(recorder.status(), before)
            self.assertEqual(state['receipt'], before['latest_receipt'])
            self.assertIsNone(recorder.journal.read())

    def test_large_image_survives_native_receipt_reopen_and_history(self):
        from nexus_pact_recorder.history import read_history
        from nexus_pact_recorder.native import EvidenceRecorder
        from nexus_pact_recorder.evidence import recording_identity, source_identity, occurrence_record
        from nexus_pact_recorder.consumer import commit_record
        fixture = Path(__file__).resolve().parents[3] / 'sdk/fixtures/session-events.v1.json'
        packet = json.loads(fixture.read_text())
        binding = {'gateway': BINDING['gateway'], **packet['binding']}
        frame = copy.deepcopy(packet['events'][2])
        frame['event']['data']['content'] = json.dumps([
            {'type': 'image', 'source': {'type': 'base64', 'media_type': 'image/png',
                                       'data': 'A' * 524_816}}], separators=(',', ':'))
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'recordings'
            recorder = EvidenceRecorder.open(root, recording_identity(binding), source_identity(binding), create=True)
            self.addCleanup(recorder.close)
            state = {}
            commit_record(recorder, occurrence_record(binding, packet['source'], frame, 1), frame['cursor'], state)
            receipt = state['receipt']
            self.assertEqual(receipt['checkpoint'], frame['cursor'])
            self.assertEqual(receipt['version']['revision'], 1)
            recorder.close()
            reopened = EvidenceRecorder.open(root, recording_identity(binding), source_identity(binding), create=False)
            self.addCleanup(reopened.close)
            self.assertEqual(reopened.status()['latest_receipt'], receipt)
            reopened.close()
            page = read_history(root, binding, {'cursor': None, 'direction': 'before', 'limit': 1})
            self.assertEqual([r['record']['payload']['envelope'] for r in page['records']], [frame])

    def test_pagination_remains_on_original_revision_while_writer_advances(self):
        import json
        from nexus_pact_recorder.history import read_history
        from nexus_pact_recorder.native import EvidenceRecorder
        from nexus_pact_recorder.evidence import recording_identity, source_identity, occurrence_record
        from nexus_pact_recorder.consumer import commit_record
        fixture = Path(__file__).resolve().parents[3] / 'sdk/fixtures/session-events.v1.json'
        packet = json.loads(fixture.read_text())
        binding = {'gateway': BINDING['gateway'], **packet['binding']}
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'recordings'
            recorder = EvidenceRecorder.open(root, recording_identity(binding), source_identity(binding), create=True)
            self.addCleanup(recorder.close)
            for i, frame in enumerate(packet['events'][:2]):
                commit_record(recorder, occurrence_record(binding, packet['source'], frame, i + 1), frame['cursor'], {})
            page = read_history(root, binding, {'cursor': None, 'direction': 'after', 'limit': 1})
            frame = packet['events'][2]
            commit_record(recorder, occurrence_record(binding, packet['source'], frame, 3), frame['cursor'], {})
            continued = read_history(root, binding, {'cursor': page['after'], 'direction': 'after', 'limit': 10})
            self.assertEqual(continued['nativeVersion']['revision'], 2)
            self.assertEqual([r['revision'] for r in continued['records']], [2])
            fresh = read_history(root, binding, {'cursor': None, 'direction': 'before', 'limit': 10})
            self.assertEqual(fresh['nativeVersion']['revision'], 3)
            self.assertEqual([r['revision'] for r in fresh['records']], [1, 2, 3])

    def test_genesis_empty_native_page_has_no_optional_cursor_fields(self):
        from nexus_pact_recorder.history import read_history
        from nexus_pact_recorder.native import EvidenceRecorder
        from nexus_pact_recorder.evidence import recording_identity, source_identity
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'recordings'
            recorder = EvidenceRecorder.open(root, recording_identity(BINDING), source_identity(BINDING), create=True)
            self.addCleanup(recorder.close)
            page = read_history(root, BINDING, {'cursor': None, 'direction': 'before', 'limit': 1})
            self.assertEqual(page['records'], [])
            self.assertIsNone(page['before'])
            self.assertIsNone(page['after'])
            self.assertEqual(page['nativeVersion']['revision'], 0)

    def test_empty_history_is_read_only_and_does_not_load_native(self):
        from nexus_pact_recorder.history import read_history
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'absent'
            with patch('nexus_pact_recorder.history.load_native', side_effect=AssertionError('native')):
                page = read_history(root, BINDING, {'cursor': None, 'direction': 'before', 'limit': 80})
            self.assertFalse(root.exists())
            self.assertEqual(page['records'], [])
            self.assertFalse(page['has_before'])
            self.assertFalse(page['has_after'])

    def test_page_cursor_is_exact_source_and_file_bound(self):
        from nexus_pact_recorder.history import cursor_encode, cursor_decode
        native = {'revision': 5, 'ordinal': 0, 'record_id': 'r'}
        cursor = cursor_encode('source', 'f' * 64, native, 8)
        self.assertEqual(cursor_decode(cursor, 'source', 'f' * 64), (native, 8))
        for source, identity in [('elsewhere', 'f' * 64), ('source', 'e' * 64)]:
            with self.assertRaises(RecorderError): cursor_decode(cursor, source, identity)

    def test_invalid_query_is_rejected_before_read(self):
        from nexus_pact_recorder.history import read_history
        with tempfile.TemporaryDirectory() as temp:
            for limit in [True, 0, 201, 1.0]:
                with self.assertRaises(RecorderError):
                    read_history(Path(temp), BINDING, {'cursor': None, 'direction': 'before', 'limit': limit})


if __name__ == '__main__': unittest.main()
