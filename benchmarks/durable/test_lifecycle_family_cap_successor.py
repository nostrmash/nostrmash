import unittest
from pathlib import Path
from datetime import timedelta

from lifecycle_family_cap_successor import CAPS, END, FAMILIES, REFRESH, START, units, validate_review
from lifecycle_funding import ADVERSE_WEEK


class CapSuccessorTests(unittest.TestCase):
    def setUp(self):
        self.caps = dict.fromkeys(FAMILIES, 5_000_000_000)
        self.caps.update(CAPS)
        self.review = dict(observed_at=REFRESH.isoformat(), matched_horizons_hours=(2, 6, 12),
                           families={key: {'peak_stress_bytes': cap} for key, cap in self.caps.items()},
                           retained_adverse_week_bytes=ADVERSE_WEEK, meili_margin_bytes=1,
                           minimum_transition_margin_bytes=1, transition_margin_bytes=1)

    def test_refuses_any_underfunded_family(self):
        validate_review(self.review, self.caps, REFRESH)
        for key in self.caps:
            family = self.review['families'][key]
            family['peak_stress_bytes'] += 1
            with self.assertRaisesRegex(ValueError, key):
                validate_review(self.review, self.caps, REFRESH)
            family['peak_stress_bytes'] -= 1

    def test_refuses_early_provisional_or_unfunded_cut(self):
        for name, value in (('observed_at', START.isoformat()),
                            ('matched_horizons_hours', (2, 6)),
                            ('minimum_transition_margin_bytes', 0),
                            ('retained_adverse_week_bytes', ADVERSE_WEEK-1)):
            with self.subTest(field=name), self.assertRaises(ValueError):
                validate_review(dict(self.review, **{name: value}), self.caps, REFRESH)

    def test_expiry_timing_is_independent_and_persistent(self):
        rendered = dict(units(Path('/example/private/approved')))
        expected = 'nostrmash-v2-family-cap-successor'
        self.assertEqual(END-START, timedelta(days=7))
        self.assertIn('OnCalendar=2026-12-25 10:02:50 UTC', rendered[expected+'-activate.timer'])
        self.assertIn('OnCalendar=2027-01-01 10:02:50 UTC', rendered[expected+'-expire.timer'])
        self.assertIn('Persistent=true', rendered[expected+'-expire.timer'])
        self.assertIn('Restart=on-failure', rendered[expected+'-expire.service'])
        self.assertIn('After=nostrmash-v2-family-cap-revert.service', rendered[expected+'-activate.service'])


if __name__ == '__main__':
    unittest.main()
