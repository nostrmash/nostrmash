#!/usr/bin/env python3
"""Exercise strict comparison and bounded fallback for moving search indexes."""

from pathlib import Path
import json
import runpy
import tempfile
import unittest
from unittest.mock import patch


verify = runpy.run_path(str(Path(__file__).with_name("verify-meili-current-recovery.py")))
compare = verify["compare"]


class RecoveryComparisonTest(unittest.TestCase):
    def setUp(self):
        self.before = {"id": "x", "content": "same", "freshness": 1}
        self.recovered = {**self.before, "freshness": 2}
        self.serving = {**self.before, "freshness": 3}
        self.task = {"uid": 8, "status": "succeeded", "type": "documentAdditionOrUpdate"}
        self.index = {"settings": "same", "document_count": 1, "representative_search_ids": ["x"],
                      "documents": {"x": verify["digest"](self.before)}}
        self.baseline = {"indexes": {"documents": self.index}, "protected_tasks": {}}

    def watch(self, container, endpoint, **query):
        if endpoint == "/tasks/9" and container == "serving":
            return {"status": "succeeded", "type": "snapshotCreation"}
        if endpoint == "/tasks":
            if container == "serving":
                self.assertEqual(query["from"], 8)
                return {"results": [{**self.task, **self.serving_task_override}]}
            return {"results": [self.task]}
        if endpoint == "/indexes/documents/documents/x":
            return self.serving if container == "serving" else self.recovered
        self.fail(f"unexpected comparison request {endpoint}")

    def compare(self, use_serving=True):
        with patch.dict(compare.__globals__, {"watch": self.watch, "inventory": lambda _: {"documents": self.index}}):
            return compare("restored", self.baseline, "serving", 9) if use_serving else compare("restored", self.baseline)

    def test_all_standard_fields_must_match(self):
        self.serving_task_override = {}
        outcome = self.compare()
        self.assertEqual(outcome["snapshot_prefix_tasks_verified"], 1)
        self.assertEqual(outcome["live_document_comparisons"], {"documents": 1})
        self.assertEqual(outcome["exact_documents_verified"], 0)
        self.serving["content"] = "different"
        with self.assertRaisesRegex(ValueError, "must match"):
            self.compare()

    def test_live_comparison_requires_exact_snapshot_tail(self):
        self.serving_task_override = {"status": "failed"}
        with self.assertRaisesRegex(ValueError, "differs from the native snapshot cut"):
            self.compare()

    def test_default_comparison_remains_strict(self):
        with self.assertRaisesRegex(ValueError, "pre-capture reference"):
            self.compare(use_serving=False)
        self.recovered = self.before
        self.assertEqual(self.compare(use_serving=False)["exact_documents_verified"], 1)


class RecoveryEvidenceTest(unittest.TestCase):
    def test_rolls_forward_protected_inventory_without_replacing_prior_evidence(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            original, current = root / "original.json", root / "current.json"
            tasks = {uid: {"uid": uid, "status": "failed", "type": "documentAdditionOrUpdate"}
                     for uid in range(58)}
            original.write_text(json.dumps({"records": [verify["task_fields"](tasks[uid]) for uid in range(57)]}))
            fields = verify["EXPORT_FIELDS"]
            added = []
            for uid in (0, 57):
                evidence = verify["task_fields"](tasks[uid])
                added.append({**tasks[uid], **{name: evidence[key] for name, key in fields.items()}})
            report = {"version": "1.56.0", "high_uid": 60, "protected": added}
            current.write_text(json.dumps(report))
            task_digests = verify["task_digests"]
            with patch.dict(task_digests.__globals__, {"watch": lambda _, path: tasks[int(path.split("/")[-1])]}):
                self.assertEqual(len(task_digests("serving", original)), 57)
                self.assertEqual(len(task_digests("serving", original, current)), 58)
                added[0]["status"] = "canceled"
                current.write_text(json.dumps(report))
                with self.assertRaisesRegex(ValueError, "disagree"):
                    task_digests("serving", original, current)


if __name__ == "__main__":
    unittest.main()
