from contextlib import redirect_stdout
import io
import unittest
from unittest.mock import patch

from nexus_harness_readiness.cli import main


class CliTests(unittest.TestCase):
    def test_help_is_side_effect_free(self):
        with patch('pathlib.Path.open', side_effect=AssertionError('must not read files')), \
                patch('asyncio.run', side_effect=AssertionError('must not start policy')), \
                redirect_stdout(io.StringIO()) as output:
            with self.assertRaises(SystemExit) as done:
                main(['--help'])
        self.assertEqual(done.exception.code, 0)
        self.assertIn('once', output.getvalue())

    def test_requires_explicit_state_and_config(self):
        with patch('asyncio.run', side_effect=AssertionError('must not activate')):
            with self.assertRaises(SystemExit) as done:
                main(['once'])
        self.assertEqual(done.exception.code, 2)
