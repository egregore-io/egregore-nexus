import importlib.util
from pathlib import Path
import ast
import tomllib
import unittest


class PackageBoundary(unittest.TestCase):
    def test_generic_package_is_importable(self):
        self.assertIsNotNone(importlib.util.find_spec("egregore.nexus"))

    def test_package_metadata_and_imports_remain_portable(self):
        root = Path(__file__).parents[1]
        metadata = tomllib.loads((root / "pyproject.toml").read_text())
        self.assertEqual(metadata["project"]["name"], "egregore-nexus")
        self.assertEqual(metadata["project"]["requires-python"], ">=3.11")
        self.assertEqual(metadata["project"]["dependencies"], ["httpx>=0.28.1,<0.29"])
        self.assertEqual(metadata["project"]["optional-dependencies"]["acp"], ["websockets==17.2"])
        self.assertEqual(metadata["project"]["license"], "Apache-2.0")
        self.assertEqual(metadata["project"]["license-files"], ["LICENSE"])
        self.assertIn("Apache License", (root / "LICENSE").read_text())
        forbidden = {"sqlite3", "pact", "lens", "subprocess", "nexus_bus"}
        for source in (root / "src" / "egregore" / "nexus").glob("*.py"):
            tree = ast.parse(source.read_text())
            imports = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imports.update(alias.name.split(".")[0] for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.level == 0:
                    imports.add((node.module or "").split(".")[0])
            self.assertFalse(imports & forbidden, source)


if __name__ == "__main__":
    unittest.main()
