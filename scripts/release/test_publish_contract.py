import json
import tempfile
import unittest
from pathlib import Path
import runpy


PUBLISH = runpy.run_path(str(Path(__file__).resolve().parent / "publish-contract.py"))
SHA = "c" * 40


class PublishContractTest(unittest.TestCase):
    def test_artifact_is_keyed_by_exact_source_sha(self):
        with tempfile.TemporaryDirectory() as work:
            target = PUBLISH["publish"](Path(work), SHA)
            manifest = json.loads((target / "manifest.json").read_text())
            self.assertEqual(SHA, manifest["source_sha"])
            self.assertTrue((target / "openapi.yaml").is_file())
            self.assertTrue((target / "fixtures" / "weekly-analytics.json").is_file())
            self.assertTrue((Path(work) / f"nostrmash-openapi-{SHA}.tar.gz").is_file())
            self.assertIn("openapi.yaml", manifest["files"])
            self.assertEqual(64, len(manifest["files"]["openapi.yaml"]))

    def test_rejects_mutable_or_short_revision_names(self):
        with self.assertRaises(SystemExit):
            PUBLISH["source_sha"]("main")


if __name__ == "__main__":
    unittest.main()
