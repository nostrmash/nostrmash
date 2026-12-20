import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("host", Path(__file__).with_name("run-crawl-host.py"))
host = importlib.util.module_from_spec(spec)
spec.loader.exec_module(host)
AUTHOR = "a"*64
NONCE = "e"*32
DB = dict(active=False, wal=151, job=None, matched=False, checkpoint=False, custody=0, outstanding=0)
STATUS = dict(ready="b"*32, last=dict(process=NONCE, requests=1, retry_until=0, response_bytes=42,
                                    complete=True, signed_bytes=0, targets=0))


class HostTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.path = self.directory / "ledger.json"
        self.cfg = dict(permit=str(self.directory / "permit.json"), normal=True, reader_gid=None,
                        postgres="test", filesystem="test")
        self.state = host.initial(["cluster"])

    def pending(self, lane="first"):
        host.fund(self.state, lane, AUTHOR, 100)
        self.state["pending"].update(nonce=NONCE, start=100, expires=140, phase="dispatch")

    def test_interrupted_after_publication_never_renews_and_drains_exact_claim(self):
        runner = host.Runner(self.cfg, self.path, self.state)
        runner.checked = host.time.monotonic()
        runner.previous = (1, 200_000_000_000, 100, 0)
        with patch.object(host, "verify_release"), patch.object(host, "snapshot", return_value=DB), \
                patch.object(host, "select", return_value={"candidate": {"pubkey": AUTHOR}}), \
                patch.object(host, "read_status", return_value={"ready": NONCE}), \
                patch.object(host, "lease_ok", return_value=True), patch.object(runner, "pressure", return_value=True):
            runner.tick()
        permit = json.loads(runner.output.read_bytes())
        self.assertEqual(permit["lease"]["maximum"]["wal_bytes"], host.WAL)
        self.assertTrue(permit["single_use"])
        recovered = json.loads(self.path.read_bytes())
        second = host.Runner(self.cfg, self.path, recovered)
        with patch.object(host, "verify_release"), patch.object(host, "read_status", return_value=STATUS), patch.object(second, "pressure", return_value=True), \
                patch.object(host, "snapshot", side_effect=[dict(DB, active=True), DB]), \
                patch.object(second, "publish", side_effect=AssertionError("reissued")):
            second.tick()
            self.assertFalse(runner.output.exists())
            self.assertTrue(json.loads(self.path.read_bytes())["pending"])
            second.tick()
        final = json.loads(self.path.read_bytes())
        self.assertIsNone(final["pending"])
        self.assertEqual(final["totals"]["first"]["requests"], 1)
        self.assertEqual(final["totals"]["first"]["released_wal"], host.WAL-51)

    def test_interrupted_before_dispatch_and_lost_ack(self):
        host.fund(self.state, "refresh", AUTHOR, 100)
        self.assertTrue(host.settle(self.state, {}, DB, 110))
        self.assertIsNone(host.choose(self.state, 111, True, 0))
        self.state = host.initial([])
        self.pending()
        foreign = dict(ready="d"*32, last={"process": ""})
        self.assertFalse(host.settle(self.state, foreign, DB, 141))
        self.assertTrue(host.settle(self.state, foreign, DB, 142))
        self.assertEqual(self.state["totals"]["first"]["unknown"], 1)
        self.assertIsNone(host.choose(self.state, 143, True, 0))

    def test_exact_refresh_holds_only_a_committed_predecessor(self):
        self.pending("refresh")
        p = self.state["pending"]
        p.update(candidate="b"*64, previous="c"*64)
        self.assertEqual(host.permit(p)["lease"]["maximum"]["wal_bytes"], host.WAL+host.CUSTODY)
        db = dict(DB, matched=True, job="succeeded", checkpoint=True, custody=host.CUSTODY)
        self.assertTrue(host.settle(self.state, STATUS, db, 120))
        self.assertEqual(self.state["totals"]["refresh"]["custody_held"], host.CUSTODY)
        self.assertFalse(self.state["halt"])

    def test_fairness_capacity_commissioning_and_rolling_funding(self):
        lanes = []
        for i in range(11):
            now = 100+i*31
            lane = host.choose(self.state, now, False, 0)
            lanes.append(lane)
            host.fund(self.state, lane, AUTHOR, now)
            self.state["pending"]["outcome"] = "no_successor"
            host.settle(self.state, {}, DB, now+1)
        self.assertEqual(lanes[:3], list(host.LANES))
        self.assertEqual(lanes.count("refresh"), 3)
        self.assertIsNone(host.choose(self.state, 4000, False, 0))
        self.assertEqual(host.choose(self.state, 4000, True, 32), "first")
        self.state["window"] = [{"at": 4001, "cluster": host.WAL}]*16
        self.assertIsNone(host.choose(self.state, 4002, True, 0))
        self.assertIsNotNone(host.choose(self.state, 7602, True, 0))

    def test_one_unweighted_first_pick_in_four_across_restarts(self):
        for i in range(8):
            self.state["totals"]["first"]["funded"] = i
            restored = json.loads(json.dumps(self.state))
            with patch.object(host, "sql", return_value={"next": None}) as query:
                host.select(self.cfg, restored, "first")
                self.assertEqual(query.call_args.kwargs["prefer_small"], i % 4 != 3)
                self.assertEqual(query.call_args.kwargs["prefer_retry"], i % 4 == 2)

    def test_preflight_observations_do_not_imply_a_graph_write(self):
        for result in ("partial", "no_signed_source", "no_successor", "successor_outside_budget"):
            host.fund(self.state, "refresh", AUTHOR, 100)
            response = json.dumps(dict(outcome=result, requests=1, response_bytes=320, relay=host.RELAY))
            with patch.object(host.subprocess, "run") as query:
                query.return_value.stdout = response
                self.assertFalse(host.preflight(dict(preflight="test"), self.state, {}))
            self.assertTrue(host.settle(self.state, {}, DB, 101))
            self.assertEqual(self.state["totals"]["refresh"]["preflight_"+result], 1)
        self.assertNotIn("checkpoints", self.state["totals"]["refresh"])
        self.assertEqual(self.state["totals"]["refresh"]["preflight_bytes"], 1280)

    def test_rolling_limit_saturates_then_admits_one_position_after_restart(self):
        self.state["window"] = [{"at": i*31+1, "cluster": 512000} for i in range(60)]
        restored = json.loads(json.dumps(self.state))
        self.assertIsNone(host.choose(restored, 3600, True, 0))
        self.assertEqual(host.choose(restored, 3601, True, 0), "first")
        host.fund(restored, "first", AUTHOR, 3601)
        self.assertEqual(len(restored["window"]), 60)
        self.assertEqual(restored["window"][0]["at"], 32)

    def test_unknown_job_overspend_and_regression(self):
        for db in (dict(DB, wal=host.WAL+101), dict(DB, job="dead")):
            self.state = host.initial([])
            self.pending()
            self.assertTrue(host.settle(self.state, STATUS, db, 110))
            self.assertTrue(self.state["halt"])
        self.state = host.initial([])
        self.pending()
        with self.assertRaises(ValueError):
            host.settle(self.state, STATUS, dict(DB, wal=99), 110)
        self.assertIsNotNone(self.state["pending"])

    def test_wal_suspension_consecutive_quiet_samples_and_stale_controls(self):
        runner = host.Runner(self.cfg, self.path, self.state)
        runner.checked = host.time.monotonic()
        samples = [(i*2, 200_000_000_000, 70_000_000 if i else 0, 0) for i in range(18)]
        with patch.dict(host.observer, read_host_pressure=unittest.mock.Mock(side_effect=samples)), \
                patch.object(host, "lease_ok", return_value=True):
            for _ in range(16):
                self.assertFalse(runner.pressure())
            self.assertTrue(runner.pressure())
            runner.checked = -100
            self.assertFalse(runner.pressure())
