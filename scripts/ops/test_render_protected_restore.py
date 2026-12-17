import io
import json
from pathlib import Path
import runpy
import unittest


script = runpy.run_path(str(Path(__file__).with_name("render-protected-restore.py")))


class ProtectedRestoreTest(unittest.TestCase):
    def test_explicit_cutover_keeps_target_and_data_fences(self):
        state = {name: [] for name in script["KEYS"]}
        document = {"version": 1, "schema": 173, "tables": state}
        for cutover in (False, True):
            with self.subTest(cutover=cutover):
                output = io.StringIO()
                script["render"](io.BytesIO(json.dumps(document).encode()), output, cutover_schema_173=cutover)
                sql = output.getvalue()
                self.assertIn("nm_recovery_rehearsal" if not cutover else "AND invalidated", sql)
                self.assertEqual("public.events LIMIT 1" in sql, cutover)
                self.assertIn("EXCEPT ALL", sql)
                self.assertTrue(sql.endswith("COMMIT;\n"))

    def test_refuses_unrecognized_tables_and_row_shapes(self):
        document = {"version": 1, "schema": 173, "tables": {name: [] for name in script["KEYS"]}}
        document["tables"]["trust_seeds"].append({"unexpected": "field"})
        with self.assertRaises(ValueError):
            script["render"](io.BytesIO(json.dumps(document).encode()), io.StringIO())
