import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from test_hooks import fixture, producers
from egregore.nexus.hooks import HookEvent, HookResult
from egregore.nexus.hooks.runner import _validate_result


class RunnerTests(unittest.TestCase):
    def test_existing_dual_plan_text_is_editable_in_runner(self):
        request = fixture()
        request['document'] = {'kind': 'plan', 'data': {'text': '', 'entries': []}}
        event = HookEvent.from_request(request)
        result = {'action': 'replace', 'document': {'kind': 'plan', 'data': {'text': 'processed', 'entries': []}}}
        self.assertEqual(_validate_result(event, HookResult(result)), result)

    def test_producer_replacements_preserve_presence_and_readonly_metadata(self):
        for case in producers()['valid']:
            request = fixture()
            request['document'] = case['document']
            event = HookEvent.from_request(request)
            for document in [case['document'], case.get('replacement', case['document'])]:
                result = {'action': 'replace', 'document': document}
                with self.subTest(name=case['name']):
                    self.assertEqual(_validate_result(event, HookResult(result)), result)
        for case in producers()['invalidReplacements']:
            request = fixture()
            request['document'] = case['original']
            event = HookEvent.from_request(request)
            with self.subTest(case=case), self.assertRaises(ValueError):
                _validate_result(event, HookResult({'action': 'replace', 'document': case['replacement']}))

    def test_installed_no_callback_preserves_producer_invocation_identity(self):
        requests = []
        for index, case in enumerate(producers()['valid']):
            request = fixture()
            request['requestId'] = f'producer_{index}'
            request['document'] = case['document']
            requests.append(request)
        process, replies = self.run_entry('', requests)
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertEqual(len(replies), len(requests))
        for request, reply in zip(requests, replies):
            self.assertEqual(reply, {**{key: request[key] for key in
                                      ('protocol', 'requestId', 'invocationId', 'generation')},
                                     'result': {'action': 'continue'}})

    def test_installed_producer_replacement_policy(self):
        shapes = producers()
        cases = [(case['document'], case.get('replacement', case['document']), True)
                 for case in shapes['valid']]
        cases += [(case['original'], case['replacement'], False)
                  for case in shapes['invalidReplacements']]
        requests = []
        for index, (original, _, _) in enumerate(cases):
            request = fixture()
            request['requestId'] = f'producer_{index}'
            request['document'] = original
            requests.append(request)
        source = f"""from egregore.nexus.hooks import output_hook, HookResult
documents = {[document for _, document, _ in cases]!r}
@output_hook
def output(event):
    index = int(event.request_id.removeprefix('producer_'))
    return HookResult({{'action': 'replace', 'document': documents[index]}})
"""
        process, replies = self.run_entry(source, requests)
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertEqual(len(replies), len(cases))
        for index, ((_, document, valid), reply) in enumerate(zip(cases, replies)):
            with self.subTest(index=index):
                self.assertEqual(reply['requestId'], requests[index]['requestId'])
                if valid:
                    self.assertEqual(reply['result'], {'action': 'replace', 'document': document})
                else:
                    self.assertNotIn('result', reply)
                    self.assertEqual(reply['error'], {'code': 'invalid_result'})

    def run_entry(self, source, requests=None, generation='program_sha256_fixture', raw_frames=None):
        with tempfile.TemporaryDirectory(prefix='nexus-hook-test-') as directory:
            entry = Path(directory) / 'entry.py'
            entry.write_text(source)
            result = subprocess.run([sys.executable, '-I', '-m', 'egregore.nexus.hooks.runner',
                                     '--script', str(entry), '--generation', generation],
                                    input=(b''.join(raw_frames) if raw_frames is not None else
                                           b''.join((json.dumps(request, ensure_ascii=False) + '\n').encode()
                                                    for request in (requests or [fixture()]))),
                                    capture_output=True, timeout=10)
            return result, [json.loads(line) for line in result.stdout.splitlines()]

    def test_installed_isolated_runner_loads_once_two_invocations_one_pid_sync_async(self):
        source = """from egregore.nexus.hooks import input_hook, output_hook
import os
count = 0
@output_hook
def output(event):
    global count
    count += 1
    return event.replace_text(f'{os.getpid()}:{count}:🦀')
@input_hook
async def input(event):
    return event.replace_text('')
"""
        second = fixture()
        second['requestId'] = 'attempt_2'
        third = fixture()
        third['event'] = 'agent.input'
        third['document']['purpose'] = 'bus_delivery'
        result, replies = self.run_entry(source, [fixture(), second, third])
        self.assertEqual(result.returncode, 0, result.stderr)
        texts = [reply['result']['document']['data']['text'] for reply in replies]
        self.assertEqual(texts[0].split(':')[0], texts[1].split(':')[0])
        self.assertEqual(texts[0].split(':')[1:], ['1', '🦀'])
        self.assertEqual(texts[1].split(':')[1:], ['2', '🦀'])
        self.assertEqual(texts[2], '')
        self.assertEqual(replies[1]['requestId'], 'attempt_2')

    def test_no_callback_is_identity_and_no_client_loop(self):
        result, replies = self.run_entry("from egregore.nexus.hooks import HookEvent\n")
        self.assertEqual(result.returncode, 0)
        self.assertEqual(replies[0]['result'], {'action': 'continue'})

    def test_python_and_native_stdout_are_not_protocol(self):
        source = """from egregore.nexus.hooks import output_hook
import os
print('private source text')
os.write(1, b'native diagnostic\\n')
@output_hook
def output(event):
    print('private input text')
    return event.continue_()
"""
        result, replies = self.run_entry(source)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(len(replies), 1)
        self.assertIn(b'native diagnostic', result.stderr)
        self.assertNotIn(b'private', result.stdout)

    def test_native_output_overcapacity_does_not_deadlock(self):
        source = """from egregore.nexus.hooks import output_hook
import os
@output_hook
def output(event):
    os.write(1, b'x' * (2 * 1024 * 1024))
    return event.continue_()
"""
        result, replies = self.run_entry(source)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(replies[0]['result'], {'action': 'continue'})

    def test_duplicate_registration_and_bad_entry_are_visible_startup_failures(self):
        for source in ["raise RuntimeError('secret source')", """from egregore.nexus.hooks import output_hook
@output_hook
def one(event): pass
@output_hook
def two(event): pass
"""]:
            result, replies = self.run_entry(source)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(replies, [])
            self.assertNotIn(b'secret', result.stderr)

    def test_bad_generation_and_schema_return_secret_free_errors(self):
        for change, code in [({'generation': 'wrong'}, 'identity_mismatch'),
                             ({'requestId': ''}, 'invalid_request'),
                             ({'authority': 'secret'}, 'invalid_request')]:
            request = fixture()
            request.update(change)
            result, replies = self.run_entry('', [request])
            self.assertEqual(result.returncode, 0)
            self.assertEqual(replies[0]['error'], {'code': code})
            self.assertNotIn('result', replies[0])

    def test_missing_unknown_and_unsafe_results_are_not_silent_continue(self):
        for result in ['None', "{'action': 'continue'}", "HookResult({'action': 'unknown'})",
                       "HookResult({'action': 'continue', 'secret': 'source'})"]:
            source = f"""from egregore.nexus.hooks import output_hook, HookResult
@output_hook
def output(event):
    return {result}
"""
            process, replies = self.run_entry(source)
            self.assertEqual(process.returncode, 0)
            self.assertEqual(replies[0]['error'], {'code': 'invalid_result'})

    def test_callback_exception_is_unavailable_not_exception_text(self):
        process, replies = self.run_entry("""from egregore.nexus.hooks import output_hook
@output_hook
def output(event):
    raise RuntimeError('secret source')
""")
        self.assertEqual(replies[0]['error'], {'code': 'unavailable'})
        self.assertNotIn(b'secret', process.stdout + process.stderr)

    def test_protected_metadata_type_cannot_change_boolean_to_number(self):
        request = fixture()
        request['document']['data']['protected'] = True
        process, replies = self.run_entry("""from egregore.nexus.hooks import output_hook, HookResult
@output_hook
def output(event):
    data = dict(event.document['data'])
    data['image'] = dict(data['image'])
    data['protected'] = 1
    return HookResult({'action': 'replace', 'document': {'kind': 'text', 'data': data}})
""", [request])
        self.assertNotIn('result', replies[0])
        self.assertEqual(replies[0]['error'], {'code': 'invalid_result'})

    def test_raw_negative_zero_integer_is_rejected_before_callback(self):
        request = fixture()
        request['document']['data']['protected'] = 0
        frame = (json.dumps(request) + '\n').encode().replace(b'"protected": 0', b'"protected": -0')
        process, replies = self.run_entry('', raw_frames=[frame])
        self.assertFalse(any('result' in reply for reply in replies))
        self.assertEqual(replies, [])
        self.assertNotEqual(process.returncode, 0)

    def test_valid_zero_and_negative_numbers_still_continue(self):
        for number in (0, 0.0, -1, -0.5):
            request = fixture()
            request['document']['data']['protected'] = number
            with self.subTest(number=number):
                process, replies = self.run_entry('', [request])
                self.assertEqual(process.returncode, 0, process.stderr)
                self.assertEqual(replies[0]['result'], {'action': 'continue'})
        request = fixture()
        request['document']['data']['protected'] = -0.0
        process, replies = self.run_entry('', [request])
        self.assertEqual(process.returncode, 0)
        self.assertEqual(replies[0]['error'], {'code': 'invalid_request'})

    def test_compaction_is_readonly_and_continues_in_runner(self):
        base = fixture()
        base['document'] = {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'started'}}
        event = HookEvent.from_request(base)
        unchanged = {'action': 'replace', 'document': {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': 'started'}}}
        self.assertEqual(_validate_result(event, HookResult(unchanged)), unchanged)
        for mutated in (
            {'operationId': 'cmp-2', 'phase': 'started'},
            {'operationId': 'cmp-1', 'phase': 'ended'},
            {'operationId': 'cmp-1', 'phase': 'started', 'extra': 'bad'},
        ):
            with self.subTest(mutated=mutated), self.assertRaises(ValueError):
                _validate_result(event, HookResult({'action': 'replace', 'document': {'kind': 'compaction', 'data': mutated}}))

        requests = []
        for idx, phase in enumerate(('started', 'ended', 'cleared')):
            req = fixture()
            req['requestId'] = f'cmp-{idx}'
            req['invocationId'] = f'inv-cmp-{idx}'
            req['document'] = {'kind': 'compaction', 'data': {'operationId': 'cmp-1', 'phase': phase}}
            requests.append(req)
        invalid = fixture()
        invalid['requestId'] = 'cmp-bad'
        invalid['document'] = {'kind': 'compaction', 'data': {'operationId': '', 'phase': 'started'}}
        requests.append(invalid)
        process, replies = self.run_entry('', requests)
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertEqual([reply.get('result') for reply in replies[:3]], [{'action': 'continue'}] * 3)
        self.assertEqual(replies[3]['error'], {'code': 'invalid_request'})
