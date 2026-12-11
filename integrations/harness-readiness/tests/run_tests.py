"""Isolated focused build-queue recipe; never starts Nexus or contacts a real Gateway."""
import pathlib
import sys
import subprocess
import tempfile
import unittest
import venv

if '--prepared' not in sys.argv:
    with tempfile.TemporaryDirectory(prefix='nexus-readiness-test-') as temporary:
        venv.EnvBuilder(with_pip=True).create(temporary)
        python = str(pathlib.Path(temporary) / 'bin/python')
        setup = subprocess.run([python, '-I', '-m', 'pip', 'install', '--disable-pip-version-check', 'httpx==0.28.1'])
        if setup.returncode:
            print('DEPENDENCY SETUP FAILED; TESTS UNRUN', file=sys.stderr)
            raise SystemExit(2)
        raise SystemExit(subprocess.run([python, '-I', '-B', __file__, '--prepared']).returncode)

root = pathlib.Path(__file__).resolve().parents[3]
sys.path[:0] = [str(root / 'sdk/python/src'), str(root / 'integrations/harness-readiness/src')]
suite = unittest.TestSuite([
    unittest.TestLoader().discover(str(root / 'integrations/harness-readiness/tests'), pattern='test_*.py'),
    unittest.TestLoader().discover(str(root / 'sdk/python/tests'), pattern='test_agents.py'),
])
raise SystemExit(not unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful())
