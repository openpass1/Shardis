"""Loopback tests for the shared comparison seed, using only the standard library."""

import hashlib
import socket
import struct
import tempfile
import unittest
from contextlib import ExitStack, contextmanager, suppress
from pathlib import Path
from unittest.mock import MagicMock, patch

from fixture_peer import FixturePeer

BLOCK = 16_384
PIECE = 262_144
MIB = 4 * PIECE
HAVE_ZERO = struct.pack(">IBI", 5, 4, 0)
# Two handshakes, bitfield, keep-alive, interested and unchoke.
OPEN_BYTES = 2 * 68 + 6 + 4 + 5 + 5
BLOCK_HEADERS = 17 + 13  # REQUEST and PIECE


def request(index, begin, length):
    return struct.pack(">IBIII", 13, 6, index, begin, length)


class FixtureTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.files = self.root / "files"
        self.files.mkdir()

    @contextmanager
    def connect(self, peer, job, mask, announcement=b""):
        torrent = (self.root / f"case-{job}.torrent").read_bytes()
        self.assertTrue(torrent.startswith(b"d4:info"))
        info_hash = hashlib.sha1(torrent[7:-1]).digest()
        hello = b"\x13BitTorrent protocol" + bytes(8) + info_hash
        with socket.create_connection(("127.0.0.1", peer.port), timeout=5) as sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with sock.makefile("rb") as stream:
                sock.sendall(hello + b"t" * 20)
                self.assertEqual(stream.read(68)[:48], hello)
                self.assertEqual(stream.read(6), struct.pack(">IBB", 2, 5, mask))
                sock.sendall(announcement + bytes(4) + b"\0\0\0\1\2")
                self.assertEqual(stream.read(5), b"\0\0\0\1\1")
                yield sock, stream

    def fetch(self, client, index, begin=0, size=PIECE):
        sock, stream = client
        blocks = [
            (pos, min(BLOCK, begin + size - pos))
            for pos in range(begin, begin + size, BLOCK)
        ]
        sock.sendall(b"".join(request(index, pos, n) for pos, n in blocks))
        data = bytearray()
        for pos, n in blocks:
            self.assertEqual(stream.read(13), struct.pack(">IBII", 9 + n, 7, index, pos))
            data.extend(stream.read(n))
        self.assertEqual(len(data), size)
        return data

    def test_client_failure_preserves_aggregate_progress_only(self):
        error = TimeoutError("client stalled")
        with self.assertRaises(TimeoutError) as result:
            with FixturePeer(self.root, 1, 1, "full") as peer:
                with self.connect(peer, 0, 0xF0) as client:
                    self.fetch(client, 0, size=BLOCK)
                raise error
        self.assertIs(result.exception, error)
        self.assertEqual(error.__notes__, [
            "fixture connections=1 handshakes=1 requesting=1 sending=1 "
            "sent_bytes=16384 worker_errors=0 types=none"
        ])

    def test_five_torrents_share_a_listener(self):
        with FixturePeer(self.root, 5, 1, "full") as peer, ExitStack() as stack:
            self.assertEqual(peer.server_address, ("127.0.0.1", peer.port))
            clients = [stack.enter_context(self.connect(peer, i, 0xF0)) for i in range(5)]
            for i, client in enumerate(clients):
                data = b"".join(self.fetch(client, j) for j in range(4))
                hashes = b"".join(
                    hashlib.sha1(data[pos : pos + PIECE]).digest()
                    for pos in range(0, MIB, PIECE)
                )
                prefix = (
                    f"d4:infod6:lengthi1048576e4:name10:case-{i}.bin"
                    "12:piece lengthi262144e6:pieces80:"
                )
                self.assertEqual(
                    (self.root / f"case-{i}.torrent").read_bytes(),
                    prefix.encode() + hashes + b"ee",
                )
                (self.files / f"case-{i}.bin").write_bytes(data)
        self.assertEqual(
            peer.verify(self.files),
            {
                "payload_bytes": 5 * MIB,
                "repeat_bytes": 0,
                "protocol_bytes": 5 * (OPEN_BYTES + MIB // BLOCK * BLOCK_HEADERS),
                "fixture_sha256": "09d112c9266c75ca744879e0aaee5be910d83fe0b92c42427713e7adad4af6fb",
            },
        )
        clocks = peer.phases(0, 0)
        self.assertGreater(clocks["hello_ms"], 0)
        self.assertLessEqual(clocks["hello_ms"], clocks["first_request_ms"])
        self.assertLessEqual(clocks["first_request_ms"], clocks["all_request_ms"])
        self.assertGreater(clocks["send_span_ms"], 0)
        self.assertEqual(clocks["have_frames"], 0)
        (self.files / "case-2.bin").write_bytes(bytes(MIB))
        with self.assertRaisesRegex(ValueError, "case-2.bin differs"):
            peer.verify(self.files)

    def test_phase_clocks_include_parallel_jobs_once_and_ignore_idle_sockets(self):
        with FixturePeer(self.root, 5, 1, "full") as peer:
            with self.assertRaisesRegex(RuntimeError, "close the seed"):
                peer.phases(0, 5)
        names = [c.name for c in peer._cases.values()]
        # A second connection for job 0 starts after all jobs are receiving.
        peer._traces = [
            MagicMock(job=name, hello_at=1, request_at=2 + i / 2, sent_at=5, haves=1)
            for i, name in enumerate(names)
        ]
        peer._traces.append(MagicMock(job=names[0], hello_at=6, request_at=7, sent_at=8, haves=2))
        peer._traces.append(MagicMock(job="", sent_at=None, haves=0))
        self.assertEqual(peer.phases(0, 9), dict(hello_ms=1000, first_request_ms=2000,
                         all_request_ms=4000, send_span_ms=6000, tail_ms=1000, have_frames=7))
        peer._traces.pop(1)
        with self.assertRaisesRegex(ValueError, "missing full transfer clocks"):
            peer.phases(0, 9)

    def test_overlapping_requests_across_stop_and_resume(self):
        for mode in ("resume", "changed"):
            with self.subTest(mode=mode):
                (self.root / "resume").unlink(missing_ok=True)
                with FixturePeer(self.root, 1, 1, mode) as peer:
                    with self.connect(peer, 0, 0xC0) as first:
                        data = self.fetch(first, 0) + self.fetch(first, 1)
                    extra = 70 + 200 + 200
                    if mode == "changed":
                        data[0] ^= 1
                    (self.root / "resume").touch()
                    other = struct.pack(">IBB", 2, 5, 0x40)  # piece 1 is intact
                    with self.connect(peer, 0, 0xF0, other) as second:
                        if mode == "changed":
                            half = PIECE // 2
                            data[half:PIECE] = self.fetch(second, 0, half, half)
                            with self.connect(peer, 0, 0xF0) as third:
                                data[:half] = self.fetch(third, 0, 0, half)
                            # The other connection delivered byte zero.
                            second[0].sendall(HAVE_ZERO)
                            extra += PIECE
                        self.assertEqual(
                            self.fetch(second, 1, 137, 70), data[PIECE + 137 : PIECE + 207]
                        )
                        # Both ranges overlap each other and the eventual full piece.
                        self.fetch(second, 2, 200, 200)
                        self.fetch(second, 2, 100, 200)
                        data += self.fetch(second, 2) + self.fetch(second, 3)
                    (self.files / "case-0.bin").write_bytes(data)
                self.assertTrue(all(v is None for v in peer.phases(0, 0).values()))
                protocol = 2 * OPEN_BYTES + len(other) + (MIB // BLOCK + 3) * BLOCK_HEADERS
                if mode == "changed":
                    protocol += OPEN_BYTES + len(HAVE_ZERO) + PIECE // BLOCK * BLOCK_HEADERS
                self.assertEqual(
                    peer.verify(self.files),
                    {
                        "payload_bytes": MIB + extra,
                        "repeat_bytes": extra,
                        "protocol_bytes": protocol,
                        "fixture_sha256": hashlib.sha256(data).hexdigest(),
                    },
                )

    def test_changed_requires_the_whole_first_piece_per_file_after_resume(self):
        with FixturePeer(self.root, 5, 1, "changed") as peer:
            data = []
            for i in range(5):
                with self.connect(peer, i, 0xC0) as first:
                    data.append(self.fetch(first, 0) + self.fetch(first, 1))
                    if i == 4:
                        self.fetch(first, 0)  # a full repeat before Stop
            (self.root / "resume").touch()
            for i in range(5):
                with self.connect(peer, i, 0xF0) as second:
                    if i < 4:
                        self.fetch(second, 0)
                    else:
                        # Even two pieces' worth of repeated bytes after Stop
                        # cannot compensate for half of piece zero missing.
                        self.fetch(second, 1)
                        for _ in range(2):
                            self.fetch(second, 0, 0, PIECE // 2)
                    data[i] += self.fetch(second, 2) + self.fetch(second, 3)
                (self.files / f"case-{i}.bin").write_bytes(data[i])
        with self.assertRaisesRegex(
            ValueError, "case-4.bin missing repair after resume at byte 131072"
        ):
            peer.verify(self.files)

    def test_changed_rejects_early_have_and_bitfield_despite_later_repair(self):
        for announcement in (HAVE_ZERO, struct.pack(">IBB", 2, 5, 0x80)):
            with self.subTest(announcement=announcement):
                (self.root / "resume").unlink(missing_ok=True)
                with FixturePeer(self.root, 1, 1, "changed") as peer:
                    with self.connect(peer, 0, 0xC0) as first:
                        self.fetch(first, 0)
                        self.fetch(first, 1)
                    (self.root / "resume").touch()
                    with self.connect(peer, 0, 0xF0, announcement) as second:
                        data = b"".join(self.fetch(second, j) for j in range(4))
                    (self.files / "case-0.bin").write_bytes(data)
                with self.assertRaisesRegex(ValueError, "advertised piece 0 before repair"):
                    peer.verify(self.files)

    def test_resume_cannot_expand_an_existing_connection(self):
        with FixturePeer(self.root, 1, 1, "resume") as peer:
            with self.connect(peer, 0, 0xC0) as (sock, stream):
                (self.root / "resume").touch()
                sock.sendall(request(2, 0, BLOCK))
                with suppress(ConnectionError):
                    self.assertEqual(stream.read(1), b"")
        with self.assertRaisesRegex(RuntimeError, "unavailable range"):
            peer.verify(self.files)

    def test_request_must_stay_inside_one_piece(self):
        with FixturePeer(self.root, 1, 1, "full") as peer:
            with self.connect(peer, 0, 0xF0) as (sock, stream):
                sock.sendall(request(0, PIECE - 1, 2))
                with suppress(ConnectionError):
                    self.assertEqual(stream.read(1), b"")
        with self.assertRaisesRegex(RuntimeError, "unavailable range"):
            peer.verify(self.files)

    def test_repeated_ranges_cannot_hide_a_hole(self):
        with FixturePeer(self.root, 1, 1, "full") as peer:
            with self.connect(peer, 0, 0xF0) as client:
                for index in (3, 0, 2, 0):
                    self.fetch(client, index)
        with self.assertRaisesRegex(ValueError, "missing payload at byte 262144"):
            peer.verify(self.files)

    def test_live_timeout_is_an_error_even_if_the_server_later_closes(self):
        with FixturePeer(self.root, 1, 1, "full") as peer:
            with patch.object(peer, "_exchange", side_effect=TimeoutError("live read")):
                peer._serve(MagicMock(), None, peer)
        with self.assertRaisesRegex(RuntimeError, "live read"):
            peer.verify(self.files)

    def test_winsock_timeout_only_ends_an_interrupted_read(self):
        stream = MagicMock()
        stream.read.side_effect = TimeoutError("partial receive")
        with FixturePeer(self.root, 1, 1, "full") as peer:
            with patch("fixture_peer.sys.platform", "win32"):
                with self.assertRaises(TimeoutError):
                    peer._read(stream, 13)
        with patch("fixture_peer.sys.platform", "win32"):
            with self.assertRaises(EOFError):
                peer._read(stream, 13)
            with patch.object(peer, "_exchange", side_effect=TimeoutError("send")):
                peer._serve(MagicMock(), None, peer)
        with self.assertRaisesRegex(RuntimeError, "send"):
            peer.verify(self.files)

    def test_shutdown_unblocks_idle_session(self):
        with ExitStack() as stack:
            with FixturePeer(self.root, 1, 1, "full") as peer:
                sock, _ = stack.enter_context(self.connect(peer, 0, 0xF0))
                sock.sendall(request(0, 0, BLOCK)[:6])
            with self.assertRaisesRegex(ValueError, "missing payload"):
                peer.verify(self.files)


if __name__ == "__main__":
    unittest.main()
