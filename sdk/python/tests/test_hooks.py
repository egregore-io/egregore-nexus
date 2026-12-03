import json
from pathlib import Path
import subprocess
import sys
import unittest

from egregore_nexus.hooks import HookEvent, HookResult
from egregore_nexus.hooks.events import parse_request, encode_frame


def fixture():
    return json.loads((Path(__file__).parents[3] / 'core/crates/nexus-contracts/fixtures/processing.v1.json').read_text())


def producers():
    return json.loads((Path(__file__).parents[3] / 'core/crates/nexus-contracts/fixtures/processing.producers.v1.json').read_text())


class HookTests(unittest.TestCase):
    def test_supported_producer_shapes_and_wrong_present_types(self):
        for case in producers()['valid']:
            request = fixture()
            request['document'] = case['document']
            with self.subTest(name=case['name']):
                self.assertEqual(parse_request(request), request)
                event = HookEvent.from_request(request)
                self.assertEqual(event.continue_().to_wire(), {'action': 'continue'})
        for document in producers()['invalidDocuments']:
            request = fixture()
            request['document'] = document
            with self.subTest(document=document), self.assertRaises(ValueError):
                parse_request(request)

    def test_replace_plan_text_only_when_original_has_text(self):
        for case in producers()['valid']:
            if case['document']['kind'] != 'plan':
                continue
            request = fixture()
            request['document'] = case['document']
            event = HookEvent.from_request(request)
            if 'text' in case['document']['data']:
                result = event.replace_text('processed:🦀').to_wire()
                expected = json.loads(json.dumps(case['document']))
                expected['data']['text'] = 'processed:🦀'
                self.assertEqual(result, {'action': 'replace', 'document': expected})
                self.assertEqual(event.document['data']['text'], case['document']['data']['text'])
            else:
                with self.assertRaises(ValueError):
                    event.replace_text('invented')

    def test_replace_text_on_existing_dual_plan(self):
        request = fixture()
        request['document'] = {'kind': 'plan', 'data': {'text': '', 'entries': []}}
        event = HookEvent.from_request(request)
        self.assertEqual(event.replace_text('processed').to_wire(), {
            'action': 'replace', 'document': {'kind': 'plan', 'data': {'text': 'processed', 'entries': []}}})

    def test_provider_strings_do_not_relax_binding_tokens_or_portable_metadata(self):
        for bad in ['', ' \n', 'source\x7f']:
            for key in ['agentId', 'runtimeId', 'sessionId']:
                request = fixture()
                request['document'] = {'kind': 'tool_call', 'data': {'id': '', 'tool': ''}}
                request['binding'][key] = bad
                with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                    parse_request(request)
        for case in producers()['valid']:
            request = fixture()
            request['document'] = case['document']
            request['document']['data']['unsafe'] = 9007199254740992
            with self.subTest(name=case['name']), self.assertRaises(ValueError):
                parse_request(request)

    def test_hooks_and_sdk_import_start_no_reader_network_or_loop(self):
        process = subprocess.run([sys.executable, '-I', '-c', """
import sys, threading
before = threading.active_count()
import egregore_nexus as sdk
from egregore_nexus.hooks import input_hook, output_hook
assert 'egregore_nexus.reader' not in sys.modules
assert 'httpx' not in sys.modules
assert threading.active_count() == before
assert sdk.Client is sdk.Client
assert 'egregore_nexus.reader' in sys.modules
assert all(hasattr(sdk, name) for name in sdk.__all__)
"""], capture_output=True, timeout=5)
        self.assertEqual(process.returncode, 0, process.stderr)

    def test_immutable_content_replacement_preserves_source_and_absence(self):
        request = fixture()
        event = HookEvent.from_request(request)
        request['document']['data']['text'] = 'mutated'
        self.assertEqual(event.document['data']['text'], '')
        with self.assertRaises(TypeError):
            event.binding['sessionId'] = 'other'
        with self.assertRaises(TypeError):
            event.document['data']['image']['data'] = 'other'
        result = event.replace_text('🦀 café')
        self.assertIsInstance(result, HookResult)
        value = result.to_wire()
        self.assertEqual(value['document']['data']['text'], '🦀 café')
        self.assertEqual(value['document']['data']['optional'], None)
        self.assertNotIn('purpose', value['document'])
        self.assertEqual(event.continue_().to_wire(), {'action': 'continue'})

    def test_input_rejection_and_unhandled_content(self):
        request = fixture()
        request.update(event='agent.input')
        request['document']['purpose'] = 'prompt'
        event = HookEvent.from_request(request)
        self.assertEqual(event.reject_input('policy').to_wire(), {'action': 'reject_input', 'reason': 'policy'})
        request.update(event='agent.output')
        request['document'] = {'kind': 'turn_end', 'data': {}}
        event = HookEvent.from_request(request)
        with self.assertRaises(ValueError):
            event.replace_text('bad')
        with self.assertRaises(ValueError):
            event.reject_input('bad')

    def test_strict_request_schema(self):
        for field, value in [('protocol', 'wrong'), ('requestId', ''), ('event', 'unknown'), ('binding', {})]:
            request = fixture()
            request[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                parse_request(request)
        request = fixture()
        request['authority'] = 'forbidden'
        with self.assertRaises(ValueError):
            parse_request(request)

    def test_portable_json_limits(self):
        for invalid in [float('nan'), float('inf'), -0.0, 9007199254740992, 10 ** 400, '\ud800', {1: 'key'}]:
            request = fixture()
            request['document']['data']['extra'] = invalid
            with self.subTest(value=repr(invalid)), self.assertRaises(ValueError):
                encode_frame(request)
        request = fixture()
        request['document']['data']['extra'] = '9007199254740992'
        self.assertIn(b'9007199254740992', encode_frame(request))
        nested = None
        for _ in range(65):
            nested = [nested]
        with self.assertRaises(ValueError):
            encode_frame(nested)
        with self.assertRaises(ValueError):
            encode_frame('x' * (8 * 1024 * 1024))

    def test_compaction_events_and_readonly_constraints(self):
        valid_docs = [
            {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'started', 'trigger': 'auto'}},
            {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'ended', 'durationMs': 412, 'detail': None}},
            {'kind': 'compaction', 'data': {'operationId': 'cmp-2', 'phase': 'cleared'}},
        ]
        for doc in valid_docs:
            request = fixture()
            request['document'] = doc
            with self.subTest(phase=doc['data']['phase']):
                self.assertEqual(parse_request(request), request)
                event = HookEvent.from_request(request)
                self.assertEqual(event.continue_().to_wire(), {'action': 'continue'})
                with self.assertRaises(ValueError):
                    event.replace_text('mutated')
                with self.assertRaises(ValueError):
                    event.reject_input('policy')

        invalid_cases = [
            ('agent.output', {'kind': 'compaction', 'data': {'phase': 'started'}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': '', 'phase': 'started'}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': 123, 'phase': 'started'}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': True, 'phase': 'started'}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': 'cmp-1'}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': ''}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'running'}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': None}}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'started'}, 'purpose': 'prompt'}),
            ('agent.input', {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'started'}, 'purpose': 'prompt'}),
            ('agent.output', {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'started', 'unsafe': 2**53}}),
        ]
        for event_name, doc in invalid_cases:
            request = fixture()
            request['event'] = event_name
            request['document'] = doc
            with self.subTest(event=event_name, doc=doc), self.assertRaises(ValueError):
                parse_request(request)
