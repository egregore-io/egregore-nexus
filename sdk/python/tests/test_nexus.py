import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from egregore.nexus import Client, Nexus, NexusConfigError, NexusError, nexus

SRC = str(Path(__file__).parents[1] / 'src')


class NexusEntryPointTests(unittest.IsolatedAsyncioTestCase):
    def test_default_is_a_lazy_nexus_that_reads_nothing_at_import(self):
        self.assertIsInstance(nexus, Nexus)
        self.assertEqual(repr(nexus), 'Nexus()')
        code = (
            "import sys\n"
            "from egregore.nexus import nexus, Nexus\n"
            "assert isinstance(nexus, Nexus)\n"
            "assert 'httpx' not in sys.modules and 'egregore.nexus.reader' not in sys.modules\n"
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith('NEXUS_')}
        env['PYTHONPATH'] = SRC
        subprocess.run([sys.executable, '-c', code], check=True, env=env, timeout=30)

    async def test_missing_configuration_fails_on_first_use_with_the_variable_name(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('NEXUS_GATEWAY_URL', None); os.environ.pop('NEXUS_REST_TOKEN', None)
            unconfigured = Nexus()
            with self.assertRaises(NexusConfigError) as missing_url:
                unconfigured.client
            self.assertIn('NEXUS_GATEWAY_URL', str(missing_url.exception))
            self.assertIsInstance(missing_url.exception, NexusError)
            with self.assertRaises(NexusConfigError) as missing_token:
                Nexus(url='http://127.0.0.1:4100').client
            self.assertIn('NEXUS_REST_TOKEN', str(missing_token.exception))

    async def test_explicit_values_win_and_environment_fills_only_what_is_omitted(self):
        with patch.dict(os.environ, {'NEXUS_GATEWAY_URL':'http://env.example:1', 'NEXUS_REST_TOKEN':'env-token'}):
            async with Nexus() as from_env:
                self.assertEqual(from_env.url, 'http://env.example:1')
                self.assertEqual((from_env.client._gateway, from_env.client._token), ('http://env.example:1', 'env-token'))
            async with Nexus(url='http://explicit.example:2', token='explicit-token') as explicit:
                client = explicit.client
                self.assertIsInstance(client, Client)
                self.assertIs(explicit.client, client, 'one shared client per Nexus')
                self.assertEqual((client._gateway, client._token), ('http://explicit.example:2', 'explicit-token'))

    async def test_token_never_appears_in_repr_and_close_is_idempotent(self):
        instance = Nexus(url='http://127.0.0.1:4100', token='secret-token')
        self.assertEqual(repr(instance), "Nexus(url='http://127.0.0.1:4100')")
        self.assertNotIn('secret-token', repr(instance) + str(instance))
        await instance.close()
        first = instance.client
        await instance.close(); await instance.close()
        self.assertIsNot(instance.client, first, 'usable again after close')
        await instance.close()

    def test_invalid_explicit_values_are_refused_at_construction(self):
        for kwargs in [{'url':''}, {'url':1}, {'token':''}, {'token':b'x'}]:
            with self.assertRaises(ValueError):
                Nexus(**kwargs)


class NamespacePackagingTests(unittest.TestCase):
    def test_distribution_ships_no_top_level_egregore_init(self):
        root = Path(__file__).parents[1]
        self.assertFalse((root / 'src' / 'egregore' / '__init__.py').exists(),
                         'egregore is a shared namespace; only egregore/nexus/ is ours')
        self.assertTrue((root / 'src' / 'egregore' / 'nexus' / '__init__.py').is_file())

    def test_coexists_with_a_framework_that_owns_egregore_init(self):
        import tempfile
        with tempfile.TemporaryDirectory() as other:
            package = Path(other) / 'egregore'
            package.mkdir()
            (package / '__init__.py').write_text(
                "__path__ = __import__('pkgutil').extend_path(__path__, __name__)\nFRAMEWORK = True\n")
            code = "import egregore, egregore.nexus\nassert egregore.FRAMEWORK and egregore.nexus.Nexus\n"
            for order in ([other, SRC], [SRC, other]):
                env = dict(os.environ, PYTHONPATH=os.pathsep.join(order))
                subprocess.run([sys.executable, '-c', code], check=True, env=env, timeout=30)


if __name__ == '__main__':
    unittest.main()
