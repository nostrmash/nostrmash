import runpy
import unittest
from pathlib import Path

SCRIPT = runpy.run_path(str(Path(__file__).with_name("replay-prospective-coverage.py")))


class CoverageTest(unittest.TestCase):
    def test_loss_includes_dependent_reply_and_signer_witness(self):
        def event(i, author, kind, **values):
            return dict(id=str(i), author=author, kind=kind, receipt_order=i, **values)

        trace = {"protected_authors": ["alice"], "events": [
            event(1, "bob", 1, ambient_root=True, search_candidate=True),
            event(2, "alice", 1, parents=["1"], target_only=True, targets=["1"]),
            event(3, "bob", 3, coordinate="", authored_at=2, ambient_state=True, follows=["alice"]),
            event(4, "bob", 3, coordinate="", authored_at=1, ambient_state=True, follows=["carol"]),
            event(5, "alice", 1, required=True, search_candidate=True),
        ]}
        results = SCRIPT["compare"](trace)
        self.assertEqual(results[0]["lost"]["content"], 0)
        self.assertEqual(results[5]["lost"]["content"], 2)
        self.assertEqual(results[5]["lost"]["witnesses"], 0)
        self.assertEqual(results[5]["protected_gaps"], 2)
        self.assertEqual(results[-1]["lost"]["witnesses"], 1)

    def test_exact_lookup_can_supply_a_previously_omitted_root(self):
        old = dict(id="old", author="bob", kind=1, existing=True, ambient_root=True)
        omitted = dict(id="root", author="bob", kind=1, ambient_root=True)
        explicit = dict(omitted, lookup=True)
        counts, result = SCRIPT["replay"]([old, omitted, explicit], set(), 0, False)
        self.assertEqual(result["content"], {"old", "root"})
        self.assertEqual(counts["optional_omissions"], 1)
        self.assertEqual(counts["insertions"], 1)

    def test_tied_contact_winner_uses_lower_id(self):
        events = [
            dict(id="b", author="bob", kind=3, coordinate="", authored_at=20, follows=["eve"]),
            dict(id="a", author="bob", kind=3, coordinate="", authored_at=20, follows=["alice"]),
        ]
        _, covered = SCRIPT["replay"](events, set(), 100, False)
        self.assertEqual(covered["witnesses"], {("bob", "alice", "a")})

    def test_shadow_needs_matched_observations_and_coverage(self):
        row = dict(slot=1, matched_days=14, missing_fraction=.015, attempts=15_000, control_attempts=15_000,
                   same_pin_and_failure_class=True, score_delta=2, same_time_on_air=True,
                   useful_exclusive=140, control_useful_exclusive=110, bytes_per_useful=98,
                   control_bytes_per_useful=110, protected_loss=False, worse_freshness=False)
        cases = [row, dict(row, protected_loss=True), dict(row, matched_days=2)]
        self.assertEqual([x["decision"] for x in SCRIPT["shadow_relay_assessment"](cases)],
                         ["candidate_requires_review", "keep", "insufficient_comparable_evidence"])


if __name__ == "__main__":
    unittest.main()
