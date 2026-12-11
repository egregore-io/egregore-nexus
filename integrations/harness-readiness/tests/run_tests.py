"""Isolated focused build-queue recipe; never starts Nexus or contacts a real Gateway."""
import pathlib
import sys
import unittest

root = pathlib.Path(__file__).resolve().parents[3]
sys.path[:0] = [str(root / 'sdk/python/src'), str(root / 'integrations/harness-readiness/src')]
suite = unittest.TestSuite([
    unittest.defaultTestLoader.discover(str(root / 'integrations/harness-readiness/tests'), pattern='test_*.py'),
    unittest.defaultTestLoader.discover(str(root / 'sdk/python/tests'), pattern='test_agents.py'),
])
raise SystemExit(not unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful())
