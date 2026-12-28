"""Invariants of the comparison protocol and report."""

import itertools
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import Mock

from compare import ENGINES, schedule, summarize, wait_signal


class ComparisonTests(unittest.TestCase):
    def test_balanced_order_and_complete_matrix(self):
        cases = list(schedule(6))
        self.assertEqual(len(cases), 108)
        for jobs, mode in itertools.product((1, 5), ("full", "resume", "changed")):
            order = [e for _, j, m, e in cases if j == jobs and m == mode]
            self.assertEqual(Counter(order[::3]), {e: 2 for e in ENGINES})
            permutations = {tuple(order[i:i + 3]) for i in range(0, len(order), 3)}
            self.assertEqual(permutations, set(itertools.permutations(ENGINES)))

    def test_summary_separates_modes_and_jobs_and_preserves_zero(self):
        rows = [
            dict(jobs=j, mode=m, engine="Shardis", peak_rss_bytes=100, cpu_ms=t,
                 cpu_pct=t, goodput_mbps=100 if m == "full" else None, repeat_bytes=0,
                 stop_ms=None if m == "full" else t, release_checked_ms=t,
                 resume_first_ms=t, resume_all_ms=t, resume_complete_ms=t)
            for j, m, t in [(1, "full", 7), (1, "resume", 9), (5, "resume", 18), (1, "resume", 1)]
        ]
        full, one, five = summarize(rows)
        self.assertIsNone(full["stop_ms"])
        self.assertIsNone(one["goodput_mbps"])
        self.assertEqual((one["samples"], one["stop_ms"], one["repeat_bytes"]), (2, 5, 0))
        self.assertEqual(five["stop_ms"], 18)

    def test_missing_test_cannot_look_like_success(self):
        child = Mock()
        child.poll.return_value = 0
        with self.assertRaisesRegex(RuntimeError, "before ready"):
            wait_signal(child, Path(__file__).with_name("ready"), 1)


if __name__ == "__main__":
    unittest.main()
