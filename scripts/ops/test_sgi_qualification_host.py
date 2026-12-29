import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location('host', Path(__file__).with_name('sgi-qualification-host.py'))
host = importlib.util.module_from_spec(spec)
spec.loader.exec_module(host)


class HostTest(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(mode='publish', revision='a' * 40)
        self.cfg = dict(revision=self.args.revision, project='example', postgres='postgres',
                        filesystem='/data', prometheus='example', checks=[
                            dict(name='trust_active', max_age_seconds=90, max=0)])
        self.observer = Mock()
        self.observer.evaluate.return_value = []
        self.observer.read_host_pressure.side_effect = [(i, 200_000_000_000, i, 0) for i in range(5)]
        self.observer.host_failures.return_value = []
        self.runner = Mock(return_value=0)
        self.lease = Mock(return_value=True)
        self.helpers = [
            dict(verify_release=Mock(), lease_ok=self.lease,
                 readback={'docker': Mock(return_value='abcdef123456')}),
            dict(load_observer=lambda: self.observer, run_shadow=self.runner,
                 REQUIRED_PRESSURE_CHECKS={'trust_idle'})]

    def execute(self):
        with patch.object(host, 'more_dirty', return_value=False), patch.object(host, 'verify'), patch.object(host.time, 'sleep'), \
                patch.object(host.runpy, 'run_path', side_effect=self.helpers), \
                patch.object(host, 'CONFIG') as config:
            config.read_bytes.return_value = json.dumps(self.cfg).encode()
            return host.supervise(self.args)

    def test_exact_command_and_unmodified_threshold(self):
        self.assertEqual(self.execute(), 0)
        args = self.runner.call_args.args
        self.assertEqual(args[1]['checks'][0], dict(name='trust_idle', max_age_seconds=90, max=0))
        self.assertEqual(args[-1], ['docker', 'exec', '-i', 'abcdef123456',
                                    '/app/trust_worker', 'qualification-publish-once'])

    def test_no_launch_on_release_drift(self):
        self.args.revision = 'b' * 40
        self.assertRaises(host.Withheld, self.execute)
        self.runner.assert_not_called()

    def test_no_launch_on_pressure(self):
        self.observer.evaluate.return_value = ['trust_idle']
        self.assertRaises(host.Withheld, self.execute)
        self.runner.assert_not_called()

    def test_expired_lease_between_beats(self):
        self.lease.side_effect = [True, False]
        self.runner.side_effect = lambda obs, cfg, pg, fs, cmd: obs.read_host_pressure(pg, fs)
        self.assertRaisesRegex(host.Withheld, 'lease', self.execute)

    def test_no_command_in_check_mode(self):
        self.args.mode = 'check'
        self.assertEqual(self.execute(), 0)
        self.runner.assert_not_called()


class SlicesTest(unittest.TestCase):
    def test_idle_only_once(self):
        run = Mock(return_value=0)
        host.supervised_slices("publish", run, lambda: False, host.time.monotonic())
        self.assertEqual(run.call_count, 1)

    def test_no_shadow_repetition(self):
        run = Mock(return_value=0)
        host.supervised_slices("shadow", run, lambda: True, host.time.monotonic())
        self.assertEqual(run.call_count, 1)

    def test_no_retry_after_failure(self):
        run = Mock(side_effect=[0, 1])
        self.assertEqual(host.supervised_slices("publish", run, lambda: True, host.time.monotonic()), 1)
        self.assertEqual(run.call_count, 2)

    def test_backlog_ceiling(self):
        run = Mock(return_value=0)
        host.supervised_slices("publish", run, lambda: True, host.time.monotonic())
        self.assertEqual(run.call_count, 6)

    def test_elapsed_limit(self):
        run = Mock(return_value=0)
        host.supervised_slices("publish", run, lambda: True, host.time.monotonic() - 21)
        self.assertEqual(run.call_count, 1)
