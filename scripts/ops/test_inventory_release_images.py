import importlib.util
import json
import pathlib
import unittest
from unittest.mock import patch


SCRIPT = pathlib.Path(__file__).with_name("inventory-release-images.py")
SPEC = importlib.util.spec_from_file_location("inventory_release_images", SCRIPT)
INVENTORY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(INVENTORY)


def image(image_id, *tags, layers=None, digests=None):
    return {"id": image_id, "tags": list(tags), "layers": layers, "digests": digests, "size": 20}


class InventoryTests(unittest.TestCase):
    def test_rollbacks_stopped_containers_and_aliases_remain_protected(self):
        records = INVENTORY.classify_images([
            image("rollback", "nostrmash:v2-rollback"),
            image("stopped", "nostrmash:v2-stopped"),
            image("alias", "nostrmash:v2-aliased", "service:owned-elsewhere"),
            image("digest", "nostrmash:v2-digest", digests=["other/repository@sha256:example"]),
            image("obsolete", "nostrmash:v2-obsolete", layers=["shared", "private"]),
            image("unrelated", "postgres:18", layers=["shared"]),
        ], {"stopped": ["stopped-container"]}, {"rollback"}, {
            "nostrmash:v2-rollback", "nostrmash:v2-stopped", "nostrmash:v2-aliased",
            "nostrmash:v2-digest", "nostrmash:v2-obsolete",
        })
        dispositions = {record["image_id"]: record["disposition"] for record in records}
        self.assertEqual(dispositions, {
            "rollback": "retained_by_release_policy",
            "stopped": "retained_by_container_reference",
            "alias": "retained_pending_reference_or_ownership_review",
            "digest": "retained_pending_reference_or_ownership_review",
            "obsolete": "eligible_for_individual_removal_review",
        })
        obsolete = next(record for record in records if record["image_id"] == "obsolete")
        self.assertEqual(obsolete["layers_shared_with_other_images"], 1)
        self.assertEqual(obsolete["layers_unique_to_this_image_snapshot"], 1)

    def test_requires_existing_retention_pins_and_programme_tag(self):
        with self.assertRaisesRegex(ValueError, "Required retained images are missing"):
            INVENTORY.classify_images([], {}, {"missing"}, set())
        with self.assertRaisesRegex(ValueError, "Reviewed tags are missing"):
            INVENTORY.classify_images([], {}, set(), {"nostrmash:v2-missing"})
        with self.assertRaisesRegex(ValueError, "explicit NostrMash"):
            INVENTORY.classify_images([image("unrelated", "postgres:18")], {}, set(), {"postgres:18"})

    def test_tag_changes_with_unchanged_image_ids_invalidate_snapshot(self):
        before = [image("app", "nostrmash:coolify"), image("old")]
        after = [image("app"), image("old", "nostrmash:coolify")]
        with patch.object(INVENTORY, "docker_snapshot", return_value=({"app", "old"}, set())), \
                patch.object(INVENTORY, "docker", side_effect=[
                    "\n".join(map(json.dumps, before)), "\n".join(map(json.dumps, after))]):
            with self.assertRaisesRegex(ValueError, "references changed"):
                INVENTORY.inspect_all()

    def test_digest_requires_explicit_same_repository_review(self):
        digest = "nostrmash@sha256:" + "a" * 64
        tag = "nostrmash:v2-retired"
        images = [image("retired", tag, digests=[digest])]
        implicit, = INVENTORY.classify_images(images, {}, set(), {tag})
        explicit, = INVENTORY.classify_images(images, {}, set(), {tag}, {digest})
        self.assertEqual(implicit["disposition"], "retained_pending_reference_or_ownership_review")
        self.assertEqual(explicit["disposition"], "eligible_for_individual_removal_review")


if __name__ == "__main__":
    unittest.main()
