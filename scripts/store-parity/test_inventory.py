"""Check that test-only SQL never contributes to the production inventory."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class InventoryTest(unittest.TestCase):
    def test_production_sql_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "gateway/src"
            (root / "drizzle").mkdir(parents=True)
            (root / "drizzle/schema.gen.ts").touch()
            for name in (
                "test/lensFixture.ts", "test/ownerFixture.ts", "tests/example.ts",
                "server/test/example.ts", "server/tests/example.ts",
                "server/projection/runtimeModelSocket.support.ts",
                "server/projection/runtimeModelIntegration.case.ts",
                "server/projection/contest.ts",
            ):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('db.execute("SELECT * FROM projection_gaps");\n'
                                'db.execute("DELETE FROM device_sessions");\n')
            output = subprocess.check_output(
                [sys.executable, "-B", str(Path(__file__).with_name("inventory.py")), tmp],
                text=True,
            )
            rows = {line.split("|")[1].strip(): line.split("|")
                    for line in output.splitlines() if line.startswith("| `")}
            self.assertEqual(rows["`projection_gaps`"][4].strip(), "`projection/contest.ts:1`")
            self.assertEqual(rows["`device_sessions`"][5].strip(), "`projection/contest.ts:2`")


if __name__ == "__main__":
    unittest.main()
