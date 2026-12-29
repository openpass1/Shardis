"""Independent checks for the delayed loopback peer in window.py."""

import asyncio
import hashlib
import struct
import unittest
from unittest.mock import patch

from window import BLOCK, MIB, Seed, frame, reply
from window_compare import CLIENT, ROOT, baseline_client, schedule


class CompareTests(unittest.TestCase):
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
            with patch("window.monotonic", side_effect=[1.0, 1.0, 5.0]):
                with self.assertRaises(asyncio.IncompleteReadError):
                    await source.read_requests(self.requests())
            self.assertEqual(source.peak, 3)
            tick = 0.00131072 if cap else 0
            for expected in [1.1 + tick, 1.1 + 2 * tick, 5.1 + tick]:
                self.assertAlmostEqual(source.pending.get_nowait()[0], expected)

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
