import importlib.util
from pathlib import Path
import unittest


_spec = importlib.util.spec_from_file_location("restore", Path(__file__).with_name("restore-meili-index-settings.py"))
restore = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(restore)


class SearchService:
    def __init__(self):
        self.window = restore.timestamp("2026-12-16T08:30:00Z")
        self.receipts = dict(zip(restore.INDEXES, (10, 11, 12)))
        self.tasks = {uid: {
            "uid": uid, "indexUid": index, "status": "succeeded", "type": "indexDeletion",
            "enqueuedAt": "2026-12-16T08:31:00Z", "finishedAt": "2026-12-16T08:32:00Z",
        } for index, uid in self.receipts.items()}
        self.snapshot = {index: {"primaryKey": "id", "settings": {"searchableAttributes": ["body"]}}
                         for index in restore.INDEXES}
        self.indexes = {}
        self.settings = {}
        self.writes = []

    def api(self, method, path, body=None):
        if method == "GET":
            if path == restore.ACTIVE_TASKS:
                return {"results": []}
            if path == "/indexes?limit=4":
                return {"total": len(self.indexes), "results": list(self.indexes.values())}
            if path == "/stats":
                return {"indexes": {index: {"numberOfDocuments": 0} for index in self.indexes}}
            if path.startswith("/tasks/"):
                return self.tasks[int(path.split("/")[2])]
            return self.settings[path.split("/")[2]]

        self.writes.append((method, path))
        assert method in ("POST", "PATCH")
        if method == "POST":
            assert path == "/indexes"
            index = body["uid"]
            self.indexes[index] = dict(body, createdAt="2026-12-16T08:33:00Z")
            self.settings[index] = {}
        else:
            index = path.split("/")[2]
            self.settings[index] = body
        task_id = max(self.tasks) + 1
        self.tasks[task_id] = {"indexUid": index, "status": "succeeded",
                               "type": "indexCreation" if method == "POST" else "settingsUpdate"}
        return {"taskUid": task_id}

    def run(self, **kwargs):
        restore.restore(self.api, self.snapshot, self.receipts, self.window, **kwargs)


class RestoreSettingsTest(unittest.TestCase):
    def test_check_only_and_retry_are_read_only(self):
        service = SearchService()
        service.run(check_only=True)
        self.assertEqual(service.writes, [])
        service.run()
        self.assertEqual(len(service.writes), 6)
        self.assertEqual(set(service.indexes), set(restore.INDEXES))
        service.run()
        self.assertEqual(len(service.writes), 6)

    def test_refuses_stale_or_wrong_receipts_before_writing(self):
        for field, value in (("enqueuedAt", "2026-12-16T08:29:00Z"), ("indexUid", "other"), ("status", "failed")):
            with self.subTest(field=field):
                service = SearchService()
                service.tasks[10][field] = value
                with self.assertRaisesRegex(ValueError, "no successful removal receipt"):
                    service.run()
                self.assertEqual(service.writes, [])

    def test_refuses_an_old_or_unrelated_index_before_writing(self):
        for index in ("documents", "other"):
            with self.subTest(index=index):
                service = SearchService()
                service.indexes[index] = {"uid": index, "createdAt": "2026-12-16T08:00:00Z", "primaryKey": "id"}
                with self.assertRaises(ValueError):
                    service.run()
                self.assertEqual(service.writes, [])
