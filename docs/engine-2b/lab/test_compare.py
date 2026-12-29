"""Invariants of the comparison protocol and report."""

import csv
import io
import itertools
import json
import tempfile
import unittest
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from compare import ENGINES, LT_BASELINE, main, paired_clients, schedule, summarize, wait_signal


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
                 cpu_pct=t, goodput_mbps=100 if m == "full" else None, repeat_bytes=0, protocol_bytes=55,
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


class LibtorrentComparisonTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.manifest = self.root / "native/ports/libtorrent/vcpkg.json"
        self.manifest.parent.mkdir(parents=True)
        self.manifest.write_text('{"version":"2.1.3"}', encoding="utf-8")
        self.base, self.new, self.out = (self.root / p for p in ("old.exe", "new.exe", "results"))
        self.base.write_bytes(b"baseline")
        self.new.write_bytes(b"candidate")
        self.args = ["--output", str(self.out), "--lt-baseline", str(self.base),
                     "--lt-candidate", str(self.new)]
        self.enterContext(patch("compare.ROOT", self.root))
        self.enterContext(patch("compare.conditions", return_value={}))
        self.enterContext(redirect_stdout(io.StringIO()))

    def test_build_only_saves_each_executable_once(self):
        target = self.root / "saved.exe"
        with patch("compare.build", return_value=self.base):
            main(["--build-only", str(target)])
            self.assertEqual(target.read_bytes(), self.base.read_bytes())
            with self.assertRaises(FileExistsError):
                main(["--build-only", str(target)])

    def test_different_names_cannot_mask_the_same_binary(self):
        self.new.write_bytes(self.base.read_bytes())
        with self.assertRaisesRegex(ValueError, "identical"):
            paired_clients(self.base, self.new, self.manifest)

    def test_runtime_identity_and_fixtures_are_checked_before_publishing(self):
        with patch("compare.measure", return_value={"libtorrent_version": "2.1.3.0"}):
            with self.assertRaisesRegex(ValueError, "expected 2.0.16.0"):
                main(self.args)
        self.assertFalse((self.out / "medians.csv").exists())
        with patch("compare.measure", side_effect=[
            {"libtorrent_version": LT_BASELINE, "fixture_sha256": "a"},
            {"libtorrent_version": "2.1.3.0", "fixture_sha256": "b"},
        ]):
            with self.assertRaisesRegex(ValueError, "different fixture"):
                main(["--output", str(self.root / "changed"), *self.args[2:]])
        self.assertFalse((self.root / "changed/medians.csv").exists())

    def test_order_and_medians_across_both_clients(self):
        def fake_measure(binary, _, jobs, mode, engine, mib):
            self.assertEqual(engine, "Libtorrent")
            version, cpu = {self.base: (LT_BASELINE, 5), self.new: ("2.1.3.0", 2)}[binary]
            return dict(libtorrent_version=version, fixture_sha256=str(jobs), jobs=jobs, mode=mode,
                        goodput_mbps=mib if mode == "full" else None, peak_rss_bytes=10, cpu_ms=cpu,
                        cpu_pct=8, repeat_bytes=0, protocol_bytes=42, stop_ms=3, release_checked_ms=4,
                        resume_first_ms=5, resume_all_ms=6, resume_complete_ms=7)

        with patch("compare.measure", side_effect=fake_measure):
            main(self.args)
        with (self.out / "raw.csv").open(newline="", encoding="utf-8") as file:
            rows = list(csv.DictReader(file))
        self.assertEqual(len(rows), 48)
        versions = [LT_BASELINE, "2.1.3.0"]
        for jobs, mode in itertools.product(("1", "5"), ("full", "resume", "changed")):
            order = [r["libtorrent_version"] for r in rows if r["jobs"] == jobs and r["mode"] == mode]
            self.assertEqual(order, (versions + versions[::-1]) * 2)
        env = json.loads((self.out / "environment.json").read_text(encoding="utf-8"))
        self.assertEqual(list(env["libtorrent_executable_sha256"]), versions)
        with (self.out / "medians.csv").open(newline="", encoding="utf-8") as file:
            medians = list(csv.DictReader(file))
        self.assertEqual(len(medians), 12)
        for row in medians:
            self.assertEqual(row["samples"], "4")
            self.assertEqual(float(row["protocol_bytes"]), 42)
            self.assertEqual(float(row["cpu_ms"]), 5 if row["engine"].endswith(LT_BASELINE) else 2)


if __name__ == "__main__":
    unittest.main()
