"""Exercise comparison discovery over real loopback HTTP connections."""

import unittest
from contextlib import closing
from http.client import HTTPConnection
from time import perf_counter
from unittest.mock import patch
from urllib.parse import quote_from_bytes

from loopback_tracker import LoopbackTracker

HASH = b"\x00\xff+ %&=\x80" + b"x" * 12
JOBS = [HASH] + [bytes([i]) * 20 for i in range(4)]
PREFIX = b"d8:completei1e10:incompletei0e8:intervali1800e5:peers"
SEED = PREFIX + b"6:\x7f\x00\x00\x01\x1a\xe1e"  # 127.0.0.1:6881


def announce(digest=HASH):
    return "/announce?info_hash=" + quote_from_bytes(digest, safe="")


def get(tracker, target, **headers):
    with closing(HTTPConnection("127.0.0.1", tracker.port, timeout=5)) as client:
        client.request("GET", target, headers=headers)
        with client.getresponse() as response:
            return response.status, response.read()


class TrackerTests(unittest.TestCase):
    def test_binary_hash_and_fixed_compact_peer(self):
        with patch("socket.getfqdn", side_effect=AssertionError), LoopbackTracker() as tracker:
            self.assertEqual(tracker.url, f"http://127.0.0.1:{tracker.port}/announce")
            self.assertEqual(tracker.server_address, ("127.0.0.1", tracker.port))
            tracker.configure(6881, [HASH])
            begin = perf_counter()
            target = (announce() + "&peer_id=" + "a" * 20 + "&port=8080&uploaded=0"
                      "&downloaded=0&left=123&corrupt=0&key=deadbeef&event=started"
                      "&numwant=50&compact=1&no_peer_id=1&ip=192.0.2.1")
            self.assertEqual(get(tracker, target), (200, SEED))
            self.assertEqual(get(tracker, announce().replace("%20", "+")), (200, SEED))
            with self.assertRaises(RuntimeError):
                tracker.phases(0, 1)
            done = perf_counter()
        self.assertEqual(tracker.fileno(), -1)
        phases = tracker.phases(begin, done)
        self.assertEqual(phases["announce_count"], 2)
        self.assertEqual(phases["announce_ms"], phases["all_announce_ms"])

    def test_rejects_unknown_ambiguous_and_foreign_requests(self):
        with LoopbackTracker() as tracker:
            self.assertEqual(get(tracker, announce()), (400, b""))
            tracker.configure(6881, [HASH])
            for target in (
                "/announce", "/scrape?info_hash=bad", announce(b"x" * 20),
                announce() + "&%69nfo_hash=other", announce().replace("%25", "%"),
                announce() + "&event=started&event=stopped", announce() + "&event=unknown",
            ):
                self.assertEqual(get(tracker, target), (400, b""))
            self.assertEqual(get(tracker, announce(), Host="example.invalid"), (400, b""))
        with self.assertRaisesRegex(ValueError, "missing"):
            tracker.phases(0, perf_counter())

    def test_failure_preserves_replied_and_rejected_counts_without_urls(self):
        with self.assertRaises(TimeoutError) as result:
            with LoopbackTracker() as tracker:
                tracker.configure(6881, [HASH])
                self.assertEqual(get(tracker, announce()), (200, SEED))
                self.assertEqual(get(tracker, "/announce?token=secret")[0], 400)
                self.assertEqual(get(tracker, announce() + "&event=stopped")[0], 200)
                raise TimeoutError
        self.assertEqual(result.exception.__notes__, [
            "tracker discoveries=1 peer_replies=1 rejected=1 disconnects=0"
        ])

    def test_invalid_and_repeated_configuration(self):
        with LoopbackTracker() as tracker:
            for port in (0, 65536, True, tracker.port):
                with self.assertRaises(ValueError):
                    tracker.configure(port, [HASH])
            for hashes in ([], [b"short"], [HASH] * 5, JOBS[:2]):
                with self.assertRaises(ValueError):
                    tracker.configure(6881, hashes)
            tracker.configure(6881, [HASH])
            with self.assertRaises(RuntimeError):
                tracker.configure(6882, [HASH])

    def test_first_discovery_per_job_includes_retries_only_in_count(self):
        times = [2, 4, 5, 6, 8, 9, 11]
        clock = patch("loopback_tracker.perf_counter", side_effect=times)
        with clock, LoopbackTracker() as tracker:
            tracker.configure(6881, iter(JOBS))
            for digest in [*JOBS, HASH, HASH]:
                self.assertEqual(get(tracker, announce(digest)), (200, SEED))
        self.assertEqual(tracker.phases(1, 10), dict(
            announce_ms=1000, all_announce_ms=7000, announce_count=6,
        ))
        with self.assertRaisesRegex(ValueError, "before go"):
            tracker.phases(3, 10)
        with self.assertRaisesRegex(ValueError, "missing"):
            tracker.phases(1, 7)

    def test_final_events_are_not_discovery(self):
        with LoopbackTracker() as tracker:
            tracker.configure(6881, [HASH])
            for event in ("completed", "stopped", "paused"):
                target = announce() + "&event=" + event
                self.assertEqual(get(tracker, target), (200, PREFIX + b"0:e"))
        with self.assertRaisesRegex(ValueError, "missing"):
            tracker.phases(0, perf_counter())


if __name__ == "__main__":
    unittest.main()
