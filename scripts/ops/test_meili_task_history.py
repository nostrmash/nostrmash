import datetime as dt
import fcntl
from pathlib import Path
import runpy
import tempfile
import unittest


ops = runpy.run_path(str(Path(__file__).with_name("meili-task-history.py")))
now = dt.datetime(2026, 12, 17, tzinfo=dt.timezone.utc)


class Tasks:
    def __init__(self):
        self.items = [{"uid": i, "status": "succeeded", "type": "documentAdditionOrUpdate",
                       "finishedAt": "2026-11-01T00:00:00Z"} for i in range(500)]
        self.deletes = []
        self.pending = False
        self.fail = False

    def __call__(self, path, *, query=None, method="GET"):
        if path == "/version":
            return {"pkgVersion": "1.56.0"}
        if path == "/tasks/505":
            return {"type": "taskDeletion", "status": "succeeded", "details": {"deletedTasks": 500}}
        if method == "DELETE":
            self.deletes.append(query)
            if self.fail:
                raise TimeoutError("lost submission response")
            self.items.clear()
            return {"taskUid": 505}
        if query.get("statuses") == "enqueued,processing":
            return {"total": int(self.pending)}
        return {"results": self.items, "total": len(self.items)}


class TaskHistoryTest(unittest.TestCase):
    def test_exact_pilot_and_guard(self):
        api = Tasks()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            selected = ops["plan"](api, now)
            api.pending = True
            with self.assertRaisesRegex(RuntimeError, "outstanding"):
                ops["execute"](api, selected, state, now, pilot=True)
            api.pending = False
            result = ops["execute"](api, selected, state, now, pilot=True)
            self.assertEqual(result["deleted"], 500)
            self.assertEqual(api.deletes[0]["statuses"], "succeeded")
            self.assertEqual(len(api.deletes[0]["uids"].split(",")), 500)

    def test_uncertain_submission_and_hourly_limit(self):
        api = Tasks()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            selected = ops["plan"](api, now)
            api.fail = True
            with self.assertRaises(TimeoutError):
                ops["execute"](api, selected, state, now, pilot=False)
            with self.assertRaisesRegex(RuntimeError, "ambiguous"):
                ops["execute"](api, selected, state, now, pilot=False)
            self.assertEqual(len(api.deletes), 1)
        entries = []
        for minute in [0, 5, 59]:
            entry = ops["reserve"](entries, now + dt.timedelta(minutes=minute), "test", False)
            entry["state"] = "verified"
        with self.assertRaisesRegex(RuntimeError, "hourly"):
            ops["reserve"](entries, now + dt.timedelta(minutes=59, seconds=59), "test", False)
        ops["reserve"](entries, now + dt.timedelta(hours=1), "test", False)
        self.assertEqual(len(entries), 3)

    def test_overlap_blocks_submission(self):
        api = Tasks()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            selected = ops["plan"](api, now)
            with state.with_suffix(".json.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(BlockingIOError):
                    ops["execute"](api, selected, state, now, pilot=True)
            self.assertEqual(api.deletes, [])

    def test_cutoff_protected_type_and_mutation_guard(self):
        api = Tasks()
        for change in ({"type": "snapshotCreation"}, {"status": "failed"},
                       {"finishedAt": "2026-12-03T00:00:00Z"}):
            original = api.items[0].copy()
            api.items[0].update(change)
            with self.assertRaisesRegex(RuntimeError, "verification"):
                ops["plan"](api, now)
            api.items[0] = original
        selection = ops["plan"](api, now)
        api.items.pop()
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, "eligibility changed"):
                ops["execute"](api, selection, Path(tmp) / "state.json", now, pilot=True)
        self.assertEqual(api.deletes, [])


if __name__ == "__main__":
    unittest.main()
