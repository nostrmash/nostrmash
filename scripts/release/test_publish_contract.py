import hashlib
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
            self.assertTrue((target / "fixtures" / "weekly-analytics-pending.json").is_file())
            archive = Path(work) / f"nostrmash-openapi-{SHA}.tar.gz"
            self.assertTrue(archive.is_file())
            self.assertIn("openapi.yaml", manifest["files"])
            self.assertEqual(64, len(manifest["files"]["openapi.yaml"]))
            self.assertEqual("openapi-contract", manifest["publication"]["kind"])
            self.assertTrue(manifest["publication"]["immutable"])
            sidecar = Path(work) / f"nostrmash-openapi-{SHA}.tar.gz.sha256"
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            self.assertEqual(f"{digest}  {archive.name}\n", sidecar.read_text())
            publication = json.loads((Path(work) / f"nostrmash-openapi-{SHA}.publication.json").read_text())
            self.assertEqual(SHA, publication["source_sha"])
            self.assertEqual(digest, publication["archive_sha256"])
            self.assertEqual(manifest["files"]["openapi.yaml"], publication["openapi_sha256"])

    def test_publication_is_deterministic(self):
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            PUBLISH["publish"](Path(first), SHA)
            PUBLISH["publish"](Path(second), SHA)
            left = (Path(first) / f"nostrmash-openapi-{SHA}.tar.gz").read_bytes()
            right = (Path(second) / f"nostrmash-openapi-{SHA}.tar.gz").read_bytes()
            self.assertEqual(left, right)

    def test_rejects_mutable_or_short_revision_names(self):
        with self.assertRaises(SystemExit):
            PUBLISH["source_sha"]("main")

    def test_rejects_source_sha_that_does_not_match_head(self):
        with self.assertRaises(SystemExit):
            PUBLISH["source_sha"](SHA)


if __name__ == "__main__":
    unittest.main()
