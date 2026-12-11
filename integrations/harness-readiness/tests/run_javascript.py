"""Focused SDK agents gate; dependency installation is confined to the disposable job checkout."""
from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parents[3]
sdk = root / 'sdk/javascript'
setup = subprocess.run(['npm', 'ci', '--ignore-scripts', '--no-audit', '--no-fund'], cwd=sdk)
if setup.returncode:
    print('DEPENDENCY SETUP FAILED; TESTS UNRUN', file=sys.stderr)
    raise SystemExit(2)
raise SystemExit(subprocess.run(['node', '--test', 'test/agents.test.mjs'], cwd=sdk).returncode)
