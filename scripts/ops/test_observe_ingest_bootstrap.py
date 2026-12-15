import runpy
from pathlib import Path
import unittest


usage = runpy.run_path(str(Path(__file__).with_name("observe-ingest-bootstrap.py")))["usage"]


class BootstrapObservationTest(unittest.TestCase):
    def test_instantaneous_and_total_wal_controls_are_separate(self):
        self.assertFalse(usage((1, 200, 1, 0, "1"), (3, 300, 1, 0, "1"), 100, 201, "1")["hold"])
        self.assertTrue(usage((1, 200, 1, 0, "1"), (3, 300, 1, 0, "1"), 100, 200, "1")["hold"])
        self.assertTrue(usage((1, 100, 1, 0, "1"), (2, 27_000_100, 1, 0, "1"), 100, 100_000_000, "1")["hold"])

    def test_restart_counts_prior_wal_against_the_approved_baseline(self):
        observed = usage((1, 250, 1, 0, "1"), (4, 275, 1, 0, "1"), 100, 150, "1")
        self.assertEqual(observed["cumulative_wal_bytes"], 175)
        self.assertTrue(observed["hold"])

    def test_retained_wal_visible_temp_and_stale_measurements(self):
        self.assertTrue(usage((1, 10, 1, 0, "1"), (2, 20, 8_000_000_000, 0, "1"), 10, 100, "1")["hold"])
        self.assertTrue(usage((1, 10, 1, 0, "1"), (2, 20, 1, 1 << 30, "1"), 10, 100, "1")["hold"])
        with self.assertRaises(ValueError):
            usage((1, 10, 1, 0, "1"), (17, 20, 1, 0, "1"), 10, 100, "1")
        with self.assertRaises(ValueError):
            usage((1, 100, 1, 0, "1"), (2, 90, 1, 0, "1"), 80, 100, "1")
        with self.assertRaises(ValueError):
            usage((1, 100, 1, 0, "1"), (2, 110, 1, 0, "2"), 80, 100, "1")
