import copy
import json
from pathlib import Path
import tempfile
import unittest

from nexus_pact_recorder.protocol import RecorderError, validate_batch


def neutral_batch():
    return {
        'source': 'nexus-test', 'batch_id': 'batch-1',
        'expected': {'file_identity': 'a' * 64, 'generation': 1, 'branch_id': 'main', 'revision': 0},
        'previous_checkpoint': None, 'checkpoint': '',
        'records': [{'schema': 'nexus.recording.evidence.v1', 'kind': 'nexus.recording.evidence.v1',
                     'record_id': 'occurrence-1', 'payload': {'text': '', 'value': None},
                     'content_refs': [], 'external_refs': [], 'index_keys': []}],
    }


class NeutralProtocolTests(unittest.TestCase):
    def test_neutral_batch_retains_null_and_empty_without_message_roles(self):
        batch = neutral_batch()
        before = copy.deepcopy(batch)
        validate_batch(batch)
        self.assertEqual(batch, before)

    def test_mixed_and_duplicate_records_rejected(self):
        for field in ('messages', 'duplicate'):
            batch = neutral_batch()
            if field == 'messages':
                batch['messages'] = []
            else:
                batch['records'].append(copy.deepcopy(batch['records'][0]))
            with self.assertRaises(RecorderError):
                validate_batch(batch)


class NeutralBindingTests(unittest.TestCase):
    def test_neutral_mode_rejects_legacy_manifest(self):
        from nexus_pact_recorder.native import EvidenceRecorder
        directory = Path('/private/test')
        value = {'version': 1, 'recording_id': 'test', 'source': 'test',
                 'native_path': str(directory / 'pact/session.pact'),
                 'file_identity': 'a' * 64, 'branch_id': 'main'}
        with self.assertRaises(RecorderError):
            EvidenceRecorder._validate_manifest(value, directory, 'test', 'test')

    def test_missing_native_capability_creates_nothing(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        from nexus_pact_recorder.native import EvidenceRecorder
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'new'
            with patch('nexus_pact_recorder.native.load_native', return_value=SimpleNamespace()):
                with self.assertRaises(RecorderError):
                    EvidenceRecorder.open(root, 'test', 'test', create=True)
            self.assertFalse(root.exists())

    def test_reserved_receipt_cannot_be_supplied_by_consumer(self):
        batch = neutral_batch()
        batch['records'][0]['kind'] = 'pactree.append.receipt.v1'
        with self.assertRaises(RecorderError):
            validate_batch(batch)

    def test_empty_or_unknown_neutral_shape_rejected(self):
        for change in ('empty', 'extra', 'large'):
            batch = neutral_batch()
            if change == 'empty':
                batch['records'] = []
            elif change == 'extra':
                batch['records'][0]['role'] = 'system'
            else:
                batch['records'][0]['payload'] = {'text': 'x' * 1024 * 1024}
            with self.assertRaises(RecorderError):
                validate_batch(batch)


if __name__ == '__main__':
    unittest.main()
