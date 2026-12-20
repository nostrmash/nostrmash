import copy
from pathlib import Path
import runpy
import tempfile
import unittest

once = runpy.run_path(str(Path(__file__).with_name('settle-kind1-ticket.py')))['once']


class TestSingleUse(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.calls = 0
        self.row = dict(system='10',backup='b',payloads={'a':'d'},receipts=[1,2,3,4],fresh=True,
                        policy=True,expected=0,as_of='2027-04-01T00:00:00+00:00',frontier=0,settled=False,exact=True)
        self.page = dict(payload_sha256_by_id=self.row['payloads'],evidence_receipts=[1,2,3,4],
                         expected_frontier=0,as_of=self.row['as_of'],cutoff='2027-01-01T00:00:00.001Z')
        self.proof = dict(notes=1,signed_backup_sha256='b')

    def attempt(self,run,allow=True):
        return once(self.directory, 'fixture', dict(postgres_system_id='10'), self.proof, self.page,
                    lambda: copy.deepcopy(self.row),run,lambda: allow)

    def commit(self):
        self.calls += 1
        self.row.update(settled=True,frontier=1798761601,deleted=1,failed=False,wal=125022)

    def test_interruption_after_commit(self):
        def lost():
            self.commit()
            raise OSError
        with self.assertRaises(OSError):
            self.attempt(lost)
        self.assertEqual(self.attempt(self.commit, False)['deleted'],1)
        self.assertEqual(self.calls,1)

    def test_interruption_before_commit(self):
        def lost():
            raise OSError
        with self.assertRaises(OSError):
            self.attempt(lost)
        with self.assertRaises(ValueError):
            self.attempt(self.commit)
        self.assertEqual(self.calls,0)

    def test_refusal_spends_once(self):
        def refuse():
            self.commit()
            self.row.update(failed=True,deleted=0,frontier=0)
        for _ in range(2):
            with self.assertRaises(ValueError):
                self.attempt(refuse)
        self.assertEqual(self.calls,1)

    def test_no_authority_no_spend(self):
        for key in ('fresh','policy','exact'):
            self.row[key] = False
            with self.assertRaises(ValueError):
                self.attempt(self.commit)
            self.row[key] = True
        with self.assertRaises(ValueError):
            self.attempt(self.commit,False)
        self.assertEqual(self.calls,0)
        self.assertEqual(self.attempt(self.commit)['deleted'],1)
