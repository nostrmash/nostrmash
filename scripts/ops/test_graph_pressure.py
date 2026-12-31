import concurrent.futures
from datetime import datetime, timezone
import json
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch

mod = runpy.run_path(str(Path(__file__).with_name("graph-pressure.py")))


capacity = runpy.run_path(str(Path(__file__).with_name("observe-continuous-ingest.py")))["operating_capacity"]


class GraphPressureTest(unittest.TestCase):
    def setUp(self):
        self.cfg = dict(project="test", revision="a"*40, digest="b"*64, generation=1, max_tier=4,
                        prometheus="http://localhost:9090",
                        checks=[dict(name=k, max=v, min=0, query="q", age_query="age", max_age_seconds=90)
                                for k, v in mod["MAXIMUM"].items()])

    def test_require_existing_limits_and_complete_checks(self):
        mod["validate"](self.cfg)
        self.cfg["checks"][0]["max"] += 1
        with self.assertRaises(ValueError):
            mod["validate"](self.cfg)
        self.cfg["checks"].pop(0)
        with self.assertRaises(ValueError):
            mod["validate"](self.cfg)

    def test_pressure_preserves_lower_stage(self):
        stage = mod["stage"]
        room = dict(durable=290_000_000_000, postgres=288_000_000_000, search=2_000_000_000, physical=390_000_000_000)
        self.assertEqual(stage(4, room, ["graph_edges", "graph_lists", "graph_history"]), (4, False))
        self.assertEqual(stage(4, dict(room, postgres=31_000_000_000), []), (2, False))
        self.assertEqual(stage(0, dict(room, durable=15_000_000_000), []), (0, True))
        self.assertEqual(stage(4, room, ["physical-capacity"]), (1, True))
        for key in room:
            self.assertIsNone(stage(4, dict(room, **{key:0}), []))

    def test_late_probe_cannot_launch_after_hold(self):
        out = []
        groups = ["graph_edges", "graph_lists", "graph_history"]
        budget = dict(epoch="A", mount_id="1:1", postgres_system_id="42", postgres_container="test",
                      physical_reserve_bytes=100_000_000_000, other_reserved_bytes=5_000_000_000,
                      durable_ceiling_bytes=330_000_000_000, meili_drain_bytes=30_000_000,
                      families={k: dict(outstanding_and_peak_bytes=1, advisory_bytes=1000) for k in groups})
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"policy"
            path.write_text(json.dumps(self.cfg))
            g = mod["GraphOutput"](path, None, budget, capacity,
                                   lambda _, __, sample: out.append(sample), 1)
            self.addCleanup(g.pool.shutdown)
            sample = dict(wal_position=1, free=200_000_000_000, retained_wal=1, pg_bytes=50_000_000_000,
                          meili_bytes=1, tables={k: 16_830_000_000 for k in groups}, observed_at=datetime.now(timezone.utc))
            done = concurrent.futures.Future()
            done.set_result(True)
            with patch.object(g.pool, "submit", return_value=done), patch("time.monotonic", return_value=45):
                for i in range(0, 45, 4):
                    g.observe(dict(sample, monotonic=i), groups)
                self.assertEqual(sum(r["allow"] for r in out), 1)
                self.assertEqual(out[-1]["max_tier"], 4)
                self.assertFalse(out[-1]["retire_unspent"])
                g.observe(dict(sample, monotonic=45), [], eligible=False)
                self.assertFalse(out[-1]["allow"])
                self.assertEqual(g.quiet_since, 4)
                g.observe(dict(sample, monotonic=46), [])
                self.assertFalse(out[-1]["allow"])
                g.observe(None, [])
                self.assertFalse(out[-1]["allow"])
                for i in range(48, 85, 4):
                    g.observe(dict(sample, monotonic=i), groups)
                self.assertEqual(sum(r["allow"] for r in out), 1)

                path.write_text(json.dumps({**self.cfg, "retire_unspent": True}))
                g.observe(dict(sample, monotonic=88), [])
                self.assertEqual(out[-1], {"allow": False})
                self.assertIsNone(g.quiet_since)

    def test_api_degradation_is_distinct_from_unknown_or_unsafe(self):
        roles = [dict(role=role, health="healthy", source=self.cfg["revision"])
                 for role in ("api", "ingestor", "worker", "trust_worker", "edge", "meilisearch")]
        api = next(c for c in self.cfg["checks"] if c["name"] == "api_errors")
        api.update(query="api", age_query="api_age")
        sample = dict(api=.023, api_age=9, q=0, age=9)
        check = mod["external_checks"]
        with patch.dict(check.__globals__, REPORT=lambda _: roles), patch.dict(
                mod["PRESSURE"], query_value=lambda _, q: sample[q]), patch(
                "subprocess.run") as run:
            self.assertIs(check(self.cfg, "test"), False)
            run.assert_not_called()
            sample["api"] = .015
            self.assertIs(check(self.cfg, "test"), False)
            self.cfg["critical_recovery"] = True
            run.return_value.stdout = "f"
            self.assertIs(check(self.cfg, "test"), False)
            run.return_value.stdout = "t"
            self.assertEqual(check(self.cfg, "test"), "critical")
            sample["api"] = .021
            self.assertIs(check(self.cfg, "test"), False)
            sample["api_age"] = 76
            self.assertIsNone(check(self.cfg, "test"))
            sample.update(api_age=5, age=76)
            self.assertIsNone(check(self.cfg, "test"))
            sample["age"] = 9
            sample["api_age"] = 91
            self.assertIsNone(check(self.cfg, "test"))
            sample.update(api_age=5, api=.004)
            run.return_value.stdout = "f"
            self.assertIs(check(self.cfg, "test"), False)
            run.return_value.stdout = "t"
            self.assertIs(check(self.cfg, "test"), True)
            run.return_value.stdout = ""
            self.assertIsNone(check(self.cfg, "test"))
            roles.pop()
            self.assertIsNone(check(self.cfg, "test"))
