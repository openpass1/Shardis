"""Test delayed A/B launches without running native code."""

import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import compare
import lt_start


class LaunchTests(unittest.TestCase):
    def test_each_delay_and_discovery_has_alternating_pairs(self):
        runs = list(lt_start.schedule(4))
        self.assertEqual(len(runs), 48)
        for delay in (0, 250, 650):
            for via_tracker in (False, True):
                orders = [control for _, ms, tracker, control in runs if ms == delay and tracker == via_tracker]
                self.assertEqual(orders, [True, False, False, True] * 2)
        with self.assertRaises(ValueError):
            list(lt_start.schedule(3))

    def test_tracker_is_the_only_way_to_find_the_seed(self):
        class Captured(Exception):
            pass

        def inspect(_, root, delay):
            self.assertEqual(delay, 650)
            case = json.loads((root / "case.json").read_text(encoding="utf-8"))
            self.assertEqual(case["port"], 0)
            self.assertGreater(case["start_probe"]["tracker_port"], 0)
            self.assertFalse(case["start_probe"]["resume_first"])
            raise Captured

        with patch("compare.client", inspect), self.assertRaises(Captured):
            compare.measure("unused", None, 1, "full", "Libtorrent", 1, 650, resume_first=False, tracker=True)

    def test_failure_identifies_tracker_case_without_retrying_or_masking_it(self):
        args = SimpleNamespace(binary="unused", work_dir=None, mib=1, repeats=2)
        ok = dict(libtorrent_version=lt_start.VERSION, fixture_sha256="same")
        timeout = RuntimeError("transfer timed out")
        with patch("lt_start.measure", side_effect=[ok] * 11 + [timeout]) as measure:
            with self.assertRaises(RuntimeError) as result:
                list(lt_start.capture(args))
        self.assertEqual(measure.call_count, 12)
        self.assertIs(result.exception, timeout)
        self.assertEqual(timeout.__notes__, [
            "lt_start trial=1 delay_ms=650 source=tracker order=peers-first"
        ])

    def test_invalid_combinations(self):
        for engine, mode, control in (("Shardis", "full", True), ("Libtorrent", "resume", False),
                                      ("Libtorrent", "full", None)):
            with self.assertRaises(ValueError):
                compare.measure("unused", None, 1, mode, engine, 1, resume_first=control, tracker=True)

    def test_mixed_versions_and_different_data_fail(self):
        args = SimpleNamespace(binary="unused", work_dir=None, mib=1, repeats=2)
        first = dict(libtorrent_version=lt_start.VERSION, fixture_sha256="same")
        for changed in (dict(libtorrent_version="2.0.16.0"), dict(fixture_sha256="different")):
            with patch("lt_start.measure", side_effect=[first, {**first, **changed}]), self.assertRaises(ValueError):
                list(lt_start.capture(args))

    def test_tracker_medians_are_separate_from_explicit_peers(self):
        rows = [dict(source=source, delay_ms=0, order="peers-first",
                     **dict.fromkeys(lt_start.FIELDS, value))
                for source, value in (("explicit", 8), ("tracker", 100), ("explicit", 4))]
        direct, tracker = lt_start.summarize(rows)
        self.assertIsNone(direct["announce_ms"])
        self.assertEqual(direct["first_request_ms"], 6)
        self.assertEqual(tracker["announce_ms"], 100)


if __name__ == "__main__":
    unittest.main()
