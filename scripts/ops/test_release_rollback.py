import argparse
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).parent
spec = importlib.util.spec_from_file_location("release_rollback", ROOT / "release-rollback.py")
rollback = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rollback)


def image_digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def image_archive(destination, app_tag=None, omit_layer=False, omit_index_child=False):
    configs = [b'{"architecture":"amd64","config":{"Env":["ROLE=api"]}}',
               b'{"architecture":"amd64","os":"linux"}']
    descriptions = []
    identities = []
    with tarfile.open(destination, "w:gz") as archive:
        def append(name, raw):
            member = tarfile.TarInfo(name)
            member.size = len(raw)
            archive.addfile(member, io.BytesIO(raw))

        for i, config in enumerate(configs):
            config_id = image_digest(config)
            config_name = "blobs/sha256/" + config_id[7:]
            append(config_name, config)
            layer = f"layer{i}.tar"
            if not (omit_layer and i == 1):
                append(layer, b"fixture layer bytes")
            desc = json.dumps({"config": {"digest": config_id}}).encode()
            descriptor_digest = image_digest(desc)
            append("blobs/sha256/" + descriptor_digest[7:], desc)
            if i == 0:
                identities.append(config_id)
            else:
                children = [{"digest": descriptor_digest}]
                if omit_index_child:
                    children.append({"digest": "sha256:" + "a" * 64})
                index = json.dumps({"manifests": children}).encode()
                index_digest = image_digest(index)
                append("blobs/sha256/" + index_digest[7:], index)
                identities.append(index_digest)
            descriptions.append({"Config": config_name, "Layers": [layer],
                                 "RepoTags": [app_tag] if i == 0 and app_tag else None})
        append("manifest.json", json.dumps(descriptions).encode())
    return identities


class ReleaseRollbackTest(unittest.TestCase):
    def test_exact_images_and_schema_survive_missing_local_references(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            compose_path = root / "source.json"
            roles = rollback.APP_ROLES + ("edge",)
            marker = "synthetic_telegram_credential_for_tests_only"
            compose_path.write_text(json.dumps({"services": {
                role: {"image": "fixture:mutable", "build": {"context": "."},
                       "environment": {"POLICY": "synthetic", "LITERAL": "$${fixture_missing}:$$second",
                                       "ALERTMANAGER_TELEGRAM_BOT_TOKEN": marker}} for role in roles
            }}))
            scratch = root / "fixture.tar.gz"
            app, edge = image_archive(scratch)
            args = argparse.Namespace(directory=root, source="a" * 40,
                                      schema="migrations/000175_fixture.sql", compose=compose_path,
                                      app=app, edge=edge, reserve=1, archive_limit=4096,
                                      pool_limit=3000000, funding=8192)
            with patch.object(rollback, "inspect_image", return_value=1024), patch.object(
                rollback, "save_images", side_effect=lambda target, *_: target.write_bytes(scratch.read_bytes())
            ):
                archived = rollback.capture(args)
                with self.assertRaisesRegex(ValueError, "already owns"):
                    rollback.capture(args)
                next_release = argparse.Namespace(**vars(args))
                next_release.source = "b" * 40
                next_release.pool_limit = 40000
                with self.assertRaisesRegex(ValueError, "pool lacks room"):
                    rollback.capture(next_release)
            folder = root / args.source
            self.assertEqual(0, (folder / "compose.json").stat().st_mode & 0o077)
            self.assertNotIn(marker, (folder / "compose.json").read_text())
            manifest, compose = rollback.verified(folder, args.source, args.schema)
            self.assertEqual(archived, manifest)
            legacy = rollback.restore_config(compose_path.read_bytes(), {"app": app, "edge": edge})
            self.assertNotIn(marker, json.dumps(legacy))
            for role in roles:
                service = compose["services"][role]
                self.assertEqual(edge if role == "edge" else app, service["image"])
                self.assertNotIn("build", service)
                self.assertEqual("never", service["pull_policy"])
                self.assertEqual("$${fixture_missing}:$$second", service["environment"]["LITERAL"])
            with self.assertRaisesRegex(ValueError, "migration head"):
                rollback.verified(folder, args.source, "migrations/000176_fixture.sql")
            with (folder / "images.tar.gz").open("ab") as archive:
                archive.write(b"corruption")
            with self.assertRaisesRegex(ValueError, "checksum"):
                rollback.verified(folder)

    def test_rejects_mutable_tags_and_missing_layers(self):
        with tempfile.TemporaryDirectory() as work:
            expected = Path(work) / "fixture.tar.gz"
            ids = image_archive(expected, app_tag="nostrmash:coolify")
            with self.assertRaisesRegex(ValueError, "mutable"):
                rollback.archive_images(expected, set(ids))
            ids = image_archive(expected, omit_layer=True)
            with self.assertRaisesRegex(ValueError, "layers"):
                rollback.archive_images(expected, set(ids))
            ids = image_archive(expected, omit_index_child=True)
            with self.assertRaisesRegex(ValueError, "missing an OCI index descriptor"):
                rollback.archive_images(expected, set(ids))

    def test_capture_budget_includes_the_cold_copy(self):
        with tempfile.TemporaryDirectory() as work, patch.object(rollback, "inspect_image", return_value=800):
            args = argparse.Namespace(directory=Path(work), source="a" * 40,
                                      schema="migrations/000175_fixture.sql", app="first", edge="second",
                                      reserve=1, archive_limit=100, funding=1699)
            with self.assertRaisesRegex(ValueError, "cold image-store"):
                rollback.capture(args)


    def test_inventory_preserves_current_previous_and_real_boundaries(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            sources = [letter * 40 for letter in "abcde"]
            schema = "migrations/000175_fixture.sql"
            for i, sha in enumerate(sources):
                folder = root / sha
                folder.mkdir(mode=0o700)
                archive = folder / "images.tar.gz"
                app, edge = image_archive(archive)
                services = {role: {"image": "mutable", "container_name": f"{role}-{i}",
                                   "build": {"context": ".", "labels": {"coolify.build-fingerprint": sha}},
                                   "environment": {"SOURCE_COMMIT": sha, "LIFECYCLE": str(i >= 3)},
                                   "labels": {"coolify.name": f"{role}-{i}", "stable": "route"}}
                            for role in (*rollback.APP_ROLES, "edge")}
                compose = json.dumps({"services": services}).encode()
                (folder / "compose.json").write_bytes(compose)
                (folder / "release.json").write_text(json.dumps({
                    "version": 1, "source": sha, "schema": schema, "images": {"app": app, "edge": edge},
                    "archive_bytes": archive.stat().st_size, "archive_sha256": rollback.file_hash(archive),
                    "compose_sha256": hashlib.sha256(compose).hexdigest(),
                }))
            staged = root / ".capture-interrupted"
            staged.mkdir(mode=0o700)
            (staged / "images.tar.gz").write_bytes(b"partial fixture")
            args = argparse.Namespace(directory=root, deployed=sources[4], previous=sources[3], schema=schema,
                                      protect=[sources[0]], pool_limit=15000, next_archive_limit=750)
            report = rollback.inventory(args)
            a, b, c, d, e = report["archives"]
            self.assertEqual(["explicitly-protected"], a["keep"])
            self.assertEqual([], b["keep"])
            self.assertEqual(["configuration-or-schema-boundary"], c["keep"])
            self.assertEqual(["previous-compatible", "configuration-or-schema-boundary"], d["keep"])
            self.assertEqual(["deployed"], e["keep"])
            self.assertEqual([sources[1]], report["retirement_candidates"])
            self.assertEqual(b["bytes"], report["bytes_eligible_for_operator_review"])
            self.assertGreater(report["staging"][0]["bytes"], 0)
            self.assertLess(report["remaining_after_reservation"], 0)
            self.assertEqual(5, len(list(root.glob("[a-e]*"))))
            args.protect = ["f" * 40]
            with self.assertRaisesRegex(ValueError, "required rollback archive is absent"):
                rollback.inventory(args)

    def test_retirement_reverifies_retained_hashes_and_resumes_exact_stage(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            baseline, approved, previous, current = [letter * 40 for letter in "abcd"]
            schema = "migrations/000175_fixture.sql"
            for sha in (baseline, approved, previous, current):
                folder = root / sha
                folder.mkdir(mode=0o700)
                archive = folder / "images.tar.gz"
                app, edge = image_archive(archive)
                services = {role: {"image": "fixture:mutable"} for role in (*rollback.APP_ROLES, "edge")}
                compose = json.dumps({"services": services}).encode()
                (folder / "compose.json").write_bytes(compose)
                (folder / "release.json").write_text(json.dumps({
                    "version": 1, "source": sha, "schema": schema, "images": {"app": app, "edge": edge},
                    "archive_bytes": archive.stat().st_size, "archive_sha256": rollback.file_hash(archive),
                    "compose_sha256": hashlib.sha256(compose).hexdigest(),
                }))
            hook = root / "verify"
            hook.touch()
            args = argparse.Namespace(directory=root, deployed=current, previous=previous, schema=schema,
                                      protect=[baseline], pool_limit=15000, next_archive_limit=750,
                                      approved=[approved], reserve=1, verify_live=hook, lease=root / "lease")
            with patch.object(rollback, "require_retirement_lease", return_value="fixture"), \
                    patch.object(rollback.subprocess, "run") as verify:
                args.approved = [current]
                with self.assertRaisesRegex(ValueError, "protected archive"):
                    rollback.retire(args)
                args.approved = [approved]
                retained_file = root / baseline / "images.tar.gz"
                valid = retained_file.read_bytes()
                retained_file.write_bytes(bytes(len(valid)))
                with self.assertRaisesRegex(ValueError, "retained image archive hash"):
                    rollback.retire(args)
                self.assertTrue((root / approved).exists())
                verify.assert_not_called()
                retained_file.write_bytes(valid)
                real_rename = rollback.os.rename

                def interrupt_after_stage(before, after):
                    real_rename(before, after)
                    raise OSError("fixture interrupted after staging")

                args.approved = None
                args.deployed, args.previous = previous, current
                with self.assertRaisesRegex(ValueError, "latest archive to be the deployed release"):
                    rollback.retire(args)
                args.deployed, args.previous = current, previous
                with patch.object(rollback.os, "rename", side_effect=interrupt_after_stage):
                    with self.assertRaisesRegex(OSError, "fixture interrupted"):
                        rollback.retire(args)
                self.assertTrue((root / (".stage-retire-" + approved)).exists())
                args.approved = [baseline]
                with self.assertRaisesRegex(ValueError, "operator reconciliation"):
                    rollback.retire(args)
                args.approved = None
                result = rollback.retire(args)
                self.assertGreater(result["retired_bytes"], 0)
                self.assertEqual([approved], result["context"]["approved"])
                self.assertEqual({baseline, previous, current}, {p.name for p in rollback.archive_directories(root)})
                self.assertFalse((root / ".retirement.json").exists())
                self.assertTrue((root / ".retirement-last.json").is_file())
                self.assertEqual(0, rollback.retire(args)["retired_bytes"])


if __name__ == "__main__":
    unittest.main()
