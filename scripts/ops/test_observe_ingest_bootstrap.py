import runpy
from pathlib import Path
import unittest


usage = runpy.run_path(str(Path(__file__).with_name("observe-ingest-bootstrap.py")))["usage"]


class BootstrapObservationTest(unittest.TestCase):
    def test_instantaneous_and_total_wal_controls_are_separate(self):
        self.assertFalse(usage((1, 200, 1, 0), (3, 300, 1, 0), 0, 301)["hold"])
        self.assertTrue(usage((1, 200, 1, 0), (3, 300, 1, 0), 0, 300)["hold"])
        self.assertTrue(usage((1, 0, 1, 0), (2, 27_000_000, 1, 0), 0, 100_000_000)["hold"])

    def test_retained_wal_visible_temp_and_stale_measurements(self):
        self.assertTrue(usage((1, 0, 1, 0), (2, 10, 8_000_000_000, 0), 0, 100)["hold"])
        self.assertTrue(usage((1, 0, 1, 0), (2, 10, 1, 1 << 30), 0, 100)["hold"])
        with self.assertRaises(ValueError):
            usage((1, 0, 1, 0), (42, 10, 1, 0), 0, 100)
        with self.assertRaises(ValueError):
            usage((1, 100, 1, 0), (2, 90, 1, 0), 80, 100)
