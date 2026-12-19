import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import runpy
import tempfile
import unittest


MODULE = runpy.run_path(str(Path(__file__).with_name("track-meili-recovery-snapshot.py")))


class SearchFixture:
    def __init__(self):
        self.posts = 0
        self.tasks = []
        self.uncertain = True

    def request(self, path, *, post=False, **filters):
        if path == "/snapshots" and post:
            self.posts += 1
            self.tasks.append({"uid": 11, "type": "snapshotCreation", "status": "processing"})
            if self.uncertain:
                raise TimeoutError("reply lost after submission")
            return {"taskUid": 11}
        if path == "/tasks/11":
            return self.tasks[0]
        if filters.get("types") == "snapshotCreation":
            return {"total": len(self.tasks), "results": self.tasks}
        return {"total": 11, "results": [{"uid": 10}]}


class SnapshotTest(unittest.TestCase):
    def test_ambiguous_request_is_observed_never_submitted_twice(self):
        with tempfile.TemporaryDirectory() as work:
            state = Path(work) / "receipt.json"
            search = SearchFixture()
            deadline = datetime.now(timezone.utc) + timedelta(hours=5)
            with self.assertRaises(TimeoutError):
                MODULE["submit_once"](search, state, deadline, lambda: None)
            self.assertEqual("dispatching", json.loads(state.read_text())["status"])
            with self.assertRaises(ValueError):
                MODULE["submit_once"](search, state, deadline, lambda: None)
            self.assertEqual(1, search.posts)
            receipt = MODULE["observe"](search, state)
            self.assertEqual(11, receipt["uid"])
            self.assertEqual("processing", receipt["status"])
            search.tasks[0]["status"] = "succeeded"
            self.assertEqual("succeeded", MODULE["observe"](search, state)["status"])

    def test_denial_creates_no_ambiguous_task_receipt(self):
        with tempfile.TemporaryDirectory() as work:
            state = Path(work) / "receipt.json"
            search = SearchFixture()

            def deny():
                raise ValueError("lease expired")

            with self.assertRaises(ValueError):
                MODULE["submit_once"](search, state, datetime.now(timezone.utc), deny)
            self.assertEqual(0, search.posts)
            self.assertFalse(state.exists())

    def test_unreconciled_task_stays_unknown(self):
        with tempfile.TemporaryDirectory() as work:
            state = Path(work) / "receipt.json"
            original = {"status": "dispatching", "baseline_uid": 10}
            state.write_text(json.dumps(original))
            search = SearchFixture()
            self.assertEqual(original, MODULE["observe"](search, state))
            search.tasks = [{"uid": 11}, {"uid": 12}]
            self.assertEqual(original, MODULE["observe"](search, state))


if __name__ == "__main__":
    unittest.main()
