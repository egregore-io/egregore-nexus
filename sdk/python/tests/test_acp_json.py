import importlib
import importlib.util
import json
from pathlib import Path
import unittest


class LosslessAcpJson(unittest.TestCase):
    def module(self):
        self.assertIsNotNone(importlib.util.find_spec('egregore_nexus.acp_json'), 'lossless ACP parser is missing')
        return importlib.import_module('egregore_nexus.acp_json')

    def test_raw_numbers_and_immutable_values(self):
        m = self.module()
        raw = ' {"jsonrpc":"2.0","id":1e0,"result":{"big":9007199254740993,"huge":1e400,"nil":null,"__proto__":{"ok":true}}} '
        frame = m.parse_acp(raw)
        self.assertEqual(frame.raw, raw)
        self.assertEqual(frame.id_key, 'n:1')
        self.assertEqual(frame.value['result']['big'].token, '9007199254740993')
        self.assertEqual(frame.value['result']['huge'].token, '1e400')
        self.assertIsNone(frame.value['result']['nil'])
        self.assertNotIn('absent', frame.value['result'])
        self.assertTrue(frame.value['result']['__proto__']['ok'])
        with self.assertRaises(TypeError): frame.value['id'] = None
        with self.assertRaises(Exception): frame.value['result']['big'].token = '2'
        self.assertEqual(m.encode_json(frame.value), raw.strip())

    def test_exact_int64_id_equivalence_and_boundaries(self):
        m = self.module()
        for token, key in [('1e0', '1'), ('10e-1', '1'), ('-0', '0'), ('0e99999999999999999999', '0'),
                           ('9223372036854775807', '9223372036854775807'), ('-9223372036854775808', '-9223372036854775808')]:
            frame = m.parse_acp('{"jsonrpc":"2.0","id":' + token + ',"result":null}')
            self.assertEqual(frame.id_key, 'n:' + key)
        for token in ['1.5', '9223372036854775808', '-9223372036854775809', '1e99999999999999999999', '1e-99999999999999999999', 'true', '{}']:
            with self.subTest(token=token), self.assertRaises(m.AcpProtocolError):
                m.parse_acp('{"jsonrpc":"2.0","id":' + token + ',"result":null}')

    def test_rejects_duplicates_syntax_mixed_envelopes_and_invalid_unicode(self):
        m = self.module()
        for raw in ['{"jsonrpc":"2.0","id":1,"result":{"a":1,"\\u0061":2}}',
                    '{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":-1,"message":"x"}}',
                    '{"jsonrpc":"2.0","id":1,"error":{"code":1.5,"message":"x"}}',
                    '{"jsonrpc":"2.0","id":1,"result":NaN}',
                    '{"jsonrpc":"2.0","id":1,"result":"\\ud800"}', '[]', '\ufeff{}']:
            with self.subTest(raw=raw), self.assertRaises(m.AcpProtocolError) as caught:
                m.parse_acp(raw)
            self.assertNotIn(raw, str(caught.exception))

    def test_depth_frame_size_and_roundtrip_encoder(self):
        m = self.module()
        prefix = '{"jsonrpc":"2.0","id":null,"result":'
        m.parse_acp(prefix + '[' * 127 + '0' + ']' * 127 + '}')
        with self.assertRaises(m.AcpProtocolError): m.parse_acp(prefix + '[' * 128 + '0' + ']' * 128 + '}')
        with self.assertRaises(m.AcpProtocolError): m.parse_acp(prefix + '"' + 'x' * (16 * 1024 * 1024) + '"}')
        for value in [float('nan'), 1.2, {'x': object()}]:
            with self.assertRaises((TypeError, ValueError)): m.encode_json(value)
        self.assertEqual(m.encode_json({'x': (m.JsonNumber('1e400'), None)}), '{"x":[1e400,null]}')

    def test_shared_frozen_duplex_fixture(self):
        m = self.module()
        fixture = json.loads((Path(__file__).parents[2] / 'fixtures/acp-duplex.v1.json').read_text())
        for item in fixture['valid']:
            frame = m.parse_acp(item['raw'])
            self.assertEqual(frame.raw, item['raw'])
            if 'idKey' in item: self.assertEqual(frame.id_key, item['idKey'])
        for raw in fixture['invalid']:
            with self.subTest(raw=raw), self.assertRaises(m.AcpProtocolError): m.parse_acp(raw)

    def test_long_zero_padded_exponents_do_not_use_unbounded_integer_conversion(self):
        m = self.module()
        token = '1e+' + '0' * 6000
        self.assertEqual(m.parse_acp('{"jsonrpc":"2.0","id":' + token + ',"result":{}}').id_key, 'n:1')


if __name__ == '__main__': unittest.main()
