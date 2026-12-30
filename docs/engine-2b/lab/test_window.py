"""Independent checks for the delayed loopback peer in window.py."""

import asyncio
import hashlib
import struct
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from window import BLOCK, MIB, Seed, frame, ramp, reply, wait_until
from window_compare import CLIENT, ROOT, baseline_client, compare_ramp, schedule


class CompareTests(unittest.TestCase):
    def test_ramp_requires_three_consecutive_intervals(self):
        # 1 MiB every 9 ms is about 932 Mbps. A 100 ms stall after 16 MiB
        # breaks that streak and a single quick interval must not qualify.
        marks = [i * 9_000_000 + (i > 16) * 100_000_000 for i in range(1, 49)]
        self.assertEqual(ramp(marks, 48, marks[-1], 1000),
                         dict(first_mib_ns=9_000_000, sustained_90_ns=marks[-1]))
        self.assertIsNone(ramp(marks[:40], 40, marks[-1], 1000)["sustained_90_ns"])
        self.assertIsNone(ramp(marks, 48, marks[-1], None)["sustained_90_ns"])
        for bad in (marks[1:], marks[::-1], [0, *marks[1:]]):
            with self.assertRaises(ValueError):
                ramp(bad, 48, marks[-1], 1000)

    def test_ramp_rejects_reused_executables(self):
        with tempfile.TemporaryDirectory() as folder:
            a = Path(folder) / "old"
            b = Path(folder) / "new"
            a.write_bytes(b"same")
            b.write_bytes(b"same")
            with self.assertRaisesRegex(ValueError, "identical executables"):
                compare_ramp(a, b, 1, None)

    def test_baseline_changes_only_the_missing_stats_field(self):
        source = (ROOT / CLIENT).read_text(encoding="utf-8")
        previous = baseline_client(source)
        changed = [(a, b) for a, b in zip(source.splitlines(), previous.splitlines(), strict=True)
                   if a != b]
        self.assertEqual(len(changed), 1)
        self.assertIn("stats.peak_requests", changed[0][0])
        self.assertIn("sample.peak.load(Relaxed)", changed[0][1])
        with self.assertRaises(ValueError):
            baseline_client(previous)

    def test_cases_include_both_link_rates_and_multi_peer_limits(self):
        cases = list(schedule(3))
        self.assertEqual(len(set(cases)), 23)
        for trial in (1, 2, 3):
            self.assertIn((trial, (256, 1, 100, None, 100)), cases)
            self.assertIn((trial, (256, 1, 200, None, 1000)), cases)
        self.assertIn((1, (128, 8, 200, 192, None)), cases)


class WindowPeerTests(unittest.IsolatedAsyncioTestCase):
    def requests(self):
        reader = asyncio.StreamReader()
        for start in [0, BLOCK, BLOCK * 2]:
            reader.feed_data(frame(struct.pack("!BIII", 6, 1, start, BLOCK)))
        reader.feed_eof()
        return reader

    async def test_parallel_delay_and_serial_link(self):
        for cap in (None, 100):
            source = Seed(0, 100, 8, None, cap)
            # Two arrivals together and another after a long idle period.
            with patch("window.perf_counter", side_effect=[1.0, 1.0, 5.0]):
                with self.assertRaises(asyncio.IncompleteReadError):
                    await source.read_requests(self.requests())
            self.assertEqual(source.peak, 3)
            tick = 0.00131072 if cap else 0
            for expected in [1.1 + tick, 1.1 + 2 * tick, 5.1 + tick]:
                self.assertAlmostEqual(source.pending.get_nowait()[0], expected)

    async def test_precise_deadline_is_rechecked_after_early_wake(self):
        for system in ("win32", "linux"):
            with (patch("window.sys") as platform, patch("window.sleep") as timer,
                  patch("window.perf_counter", side_effect=[1, 1.125, 1.25, 2]),
                  patch("window.asyncio.to_thread") as worker,
                  patch("window.asyncio.sleep") as pause):
                platform.platform = system
                await wait_until(1.25)
                await wait_until(1.5)  # Already due.
                if system == "win32":
                    pause.assert_not_awaited()
                    waits = [duration for (function, duration), _ in worker.await_args_list
                             if function is timer]
                else:
                    worker.assert_not_awaited()
                    waits = [duration for (duration,), _ in pause.await_args_list]
                self.assertEqual(waits, [0.25, 0.125])

    async def test_reqq_counts_pending_requests(self):
        source = Seed(0, 100, 8, 2, None)
        with self.assertRaisesRegex(ValueError, "queue limit"):
            await source.read_requests(self.requests())

    def test_wire_payload_matches_rust_fixture(self):
        sha = hashlib.sha1()
        for begin in range(0, MIB, BLOCK):
            data = reply(struct.pack("!II", 1, begin))
            self.assertEqual(data[:13], struct.pack("!IBII", BLOCK + 9, 7, 1, begin))
            sha.update(data[13:])
        self.assertEqual(sha.hexdigest(), "92d9be62a38d5d831aebdfa3df5c9f3eb1254739")
