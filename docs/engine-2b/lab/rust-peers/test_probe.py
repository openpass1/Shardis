import hashlib
import struct
import unittest
from unittest.mock import Mock, patch

import probe
import wire


class LabTests(unittest.TestCase):
    def test_exact_handshake_can_cross_tcp_reads(self):
        conn = Mock()
        fixture = wire.Fixture(3)
        response = wire.hello(fixture, True)
        conn.recv.side_effect = [response[:7], response[7:63], response[63:]]
        with patch.object(wire.time, "sleep") as pause:
            self.assertTrue(wire.handshake(fixture, conn, False, 16, 100))
        pause.assert_called_once_with(0.1)
        self.assertIn(b"4:reqqi16e", conn.sendall.call_args_list[0].args[0])
        self.assertEqual(conn.sendall.call_args_list[1].args[0], wire.frame(1))

    def test_extensions_require_peer_support(self):
        conn = Mock()
        fixture = wire.Fixture(12)
        conn.recv.return_value = wire.hello(fixture, False)
        self.assertFalse(wire.handshake(fixture, conn, True, 16))
        self.assertNotIn(b"reqq", conn.sendall.call_args.args[0])

    def test_truncated_hello_fails(self):
        conn = Mock()
        conn.recv.side_effect = [b"abc", b""]
        with self.assertRaises(EOFError):
            wire.read_exact(conn, 68)

    def test_keepalive_and_split_requests(self):
        msg = wire.frame(6, struct.pack(">III", 0, 0, wire.BLOCK))
        data = bytearray(bytes(4) + msg + msg[:9])
        self.assertEqual(list(wire.extract(data)), [msg[4:]])
        data.extend(msg[9:])
        self.assertEqual(list(wire.extract(data)), [msg[4:]])
        self.assertFalse(data)

    def test_bounds_and_tail(self):
        fixture = wire.Fixture(wire.PIECE + 123)
        def block(index, begin, length):
            return wire.request(fixture, bytes([6]) + struct.pack(">III", index, begin, length))
        self.assertEqual(block(1, 0, 123), (1, 0, 123))
        for args in [(1, 0, 124), (0, wire.PIECE - 1, 2), (0, 0, wire.BLOCK + 1), (0, 0, 0)]:
            with self.assertRaises(ValueError):
                block(*args)

    def test_v1_torrent_and_binary_v2_fields(self):
        fixture = wire.Fixture(999)
        info = probe.unpack(fixture.torrent)[b"info"]
        self.assertEqual(hashlib.sha1(probe.encode(info)).digest(), fixture.digest)
        self.assertEqual(info[b"pieces"], hashlib.sha1(fixture.payload).digest())
        tree = {b"file tree": {b"a": {b"": {b"pieces root": bytes(range(32))}}}}
        self.assertEqual(probe.unpack(probe.encode(tree)), tree)

    def test_only_exact_known_generator_mismatches_are_recognized(self):
        tail = b"x" * 20
        empty = hashlib.sha1(b"").digest()
        self.assertEqual(probe.legacy_issue(tail, tail + empty, probe.PIECE, 1),
                         "extra_empty_piece")
        self.assertEqual(probe.legacy_issue(tail * 2, tail, probe.PIECE + 1, 0),
                         "missing_tail")
        self.assertIsNone(probe.legacy_issue(tail, tail * 2, probe.PIECE, 1))
        self.assertIsNone(probe.legacy_issue(tail, b"", 3, 3))

    def test_every_possible_last_file_is_empty_in_one_case(self):
        cases = [args for kind, args in probe.cases("rqbit") if kind == "metadata" and len(args) == 3]
        self.assertEqual({args.index(0) for args in cases}, {0, 1, 2})
