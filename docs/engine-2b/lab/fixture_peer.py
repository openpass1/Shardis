"""A shared, IPv4 loopback-only BEP 3 seed for the engine comparison."""

import hashlib
import socket
import struct
import sys
import threading
import time
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from socketserver import ThreadingTCPServer

PIECE = 256 * 1024
BLOCK = 16 * 1024
PROTOCOL = b"\x13BitTorrent protocol"
PEER_ID = b"-SB0043-LOCALFIXTURE"


@dataclass
class _Protocol:
    # One per connection, so counting complete BEP 3 frames needs no extra
    # lock on each block. This excludes TCP/IP and the payload of PIECE.
    size: int = 0
    job: str = ""
    hello_at: float = 0.0
    request_at: float | None = None
    sent_at: float | None = None
    haves: int = 0


@dataclass
class _Case:
    name: str
    data: bytes
    ranges: list[tuple[int, int, bool]] = field(default_factory=list)
    repair_started: bool = False
    early_have: bool = False

    def info(self) -> bytes:
        pieces = b"".join(
            hashlib.sha1(self.data[i : i + PIECE]).digest()
            for i in range(0, len(self.data), PIECE)
        )
        header = (
            f"d6:lengthi{len(self.data)}e4:name{len(self.name)}:{self.name}"
            f"12:piece lengthi{PIECE}e6:pieces{len(pieces)}:"
        )
        return header.encode("ascii") + pieces + b"e"

    def verify(self, folder: Path, changed: bool) -> tuple[int, int]:
        if self.early_have:
            raise ValueError(f"{self.name} advertised piece 0 before repair after resume")
        # Merge all successful sends, including out-of-order, nested and
        # partially overlapping requests across different connections.
        payload = repeated = covered = repaired = 0
        for start, end, partial in sorted(self.ranges):
            if start > covered:
                break
            payload += end - start
            repeated += min(covered, end) - start
            covered = max(covered, end)
            # Only new connections can prove that this file's changed
            # first piece was fetched again. Do not advance across a gap.
            if not partial and start <= repaired < PIECE:
                repaired = max(repaired, end)
        if covered != len(self.data):
            raise ValueError(f"{self.name} missing payload at byte {covered}")
        if changed and repaired != PIECE:
            raise ValueError(f"{self.name} missing repair after resume at byte {repaired}")
        with (folder / self.name).open("rb") as file:
            for offset in range(0, len(self.data), PIECE):
                if file.read(PIECE) != self.data[offset : offset + PIECE]:
                    raise ValueError(f"{self.name} differs in piece {offset // PIECE}")
            if file.read(1):
                raise ValueError(f"{self.name} has extra bytes")
        return payload, repeated


class FixturePeer(ThreadingTCPServer):
    """Create torrents before timing the client. Verify after leaving the context."""

    def __init__(self, root: Path, jobs: int, mib: int, mode: str):
        if mode not in ("full", "resume", "changed"):
            raise ValueError("unknown fixture mode")
        if jobs not in (1, 5) or not 1 <= mib <= 128 or jobs * mib > 256:
            raise ValueError("invalid fixture size")
        self._partial = mode != "full"
        self._changed = mode == "changed"
        self._resume = root / "resume"
        self._cases = {}
        self._lock = threading.Lock()
        self._errors = []
        self._protocol_bytes = 0
        self._traces = []
        self._sockets = []
        self._closing = threading.Event()
        self._closed = False
        digest = hashlib.sha256()
        for i in range(jobs):
            name = f"case-{i}.bin"
            data = hashlib.shake_256(name.encode("ascii")).digest(mib * 1024 * 1024)
            digest.update(data)
            case = _Case(name, data)
            info = case.info()
            (root / f"case-{i}.torrent").write_bytes(b"d4:info" + info + b"e")
            self._cases[hashlib.sha1(info).digest()] = case
        self._sha256 = digest.hexdigest()
        super().__init__(("127.0.0.1", 0), self._serve)
        self.port = self.server_address[1]

    @property
    def info_hashes(self):
        return tuple(self._cases)

    def __enter__(self):
        self._listener = threading.Thread(target=self.serve_forever, args=(0.05,))
        self._listener.start()
        return self

    def get_request(self):
        sock, address = super().get_request()
        self._sockets.append(sock)
        return sock, address

    def __exit__(self, *exc):
        self.shutdown()
        self._listener.join()
        self._closing.set()
        # A stopped client can leave a partial frame or a live idle socket.
        for sock in self._sockets:
            with suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
        self.server_close()  # joins all request threads
        self._closed = True
        if len(exc) > 1 and exc[1] is not None:
            # A failed client skips verify() and phases(). Report only
            # counts from the joined workers and never raw exception text.
            traces = self._traces
            sent = sum(end - start for job in self._cases.values()
                       for start, end, _ in job.ranges)
            errors = ",".join(sorted({type(err).__name__ for err in self._errors})) or "none"
            exc[1].add_note(
                f"fixture connections={len(self._sockets)} "
                f"handshakes={sum(bool(t.job) for t in traces)} "
                f"requesting={sum(t.request_at is not None for t in traces)} "
                f"sending={sum(t.sent_at is not None for t in traces)} "
                f"sent_bytes={sent} worker_errors={len(self._errors)} types={errors}"
            )

    @staticmethod
    def _serve(sock, _address, server):
        protocol = _Protocol()
        try:
            partial = server._partial and not server._resume.exists()
            # Winsock shutdown can leave an already posted blocking recv
            # pending until the TCP timeout, even on a local connection.
            if sys.platform == "win32":
                sock.settimeout(10)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with sock.makefile("rb") as stream:
                server._exchange(sock, stream, partial, protocol)
        except (EOFError, ConnectionError):
            pass  # Stop and completion may close a connection at any frame.
        except Exception as error:
            with server._lock:
                server._errors.append(error)
        finally:
            with server._lock:
                server._protocol_bytes += protocol.size
                server._traces.append(protocol)

    def _read(self, stream, size: int) -> bytes:
        try:
            data = stream.read(size)
        except OSError as error:
            # Only an interrupted receive on Winsock during shutdown is
            # equivalent to EOF. Never mask a send timeout or a live failure.
            if sys.platform == "win32" and self._closing.is_set() and (
                isinstance(error, TimeoutError) or getattr(error, "winerror", None) == 10058
            ):
                raise EOFError from error
            raise
        if len(data) != size:
            raise EOFError
        return data

    def _exchange(self, sock, stream, partial: bool, protocol: _Protocol):
        hello = self._read(stream, 68)
        protocol.size += len(hello)
        info_hash = hello[28:48]
        case = self._cases.get(info_hash)
        if not hello.startswith(PROTOCOL) or case is None:
            raise ValueError("unknown torrent or invalid handshake")
        protocol.job = case.name
        protocol.hello_at = time.perf_counter()
        pieces = len(case.data) // PIECE
        available = pieces // 2 if partial else pieces
        size = (pieces + 7) // 8
        bits = ((1 << available) - 1) << (8 * size - available)
        bitfield = struct.pack(">IB", size + 1, 5) + bits.to_bytes(size, "big")
        reply = PROTOCOL + bytes(8) + info_hash + PEER_ID + bitfield
        sock.sendall(reply)
        protocol.size += len(reply)
        # REQUEST is served synchronously, so CANCEL always arrives late.
        ignored = {(0, 1), (1, 1), (3, 1), (4, 5), (5, size + 1), (8, 13)}
        repairing = self._changed and not partial
        unchoked = False
        while True:
            (length,) = struct.unpack(">I", self._read(stream, 4))
            if length == 0:
                protocol.size += 4
                continue
            if length > max(13, size + 1):
                raise ValueError("oversized message")
            frame = self._read(stream, length)
            protocol.size += 4 + length
            if frame == b"\x02":
                if not unchoked:
                    sock.sendall(b"\0\0\0\1\1")
                    protocol.size += 5
                    unchoked = True
                continue
            if (frame[0], length) in ignored:
                if frame[0] == 4:
                    protocol.haves += 1
                if repairing and (
                    frame == b"\x04\0\0\0\0" or (frame[0] == 5 and frame[1] & 0x80)
                ):
                    with self._lock:
                        if not case.repair_started:
                            case.early_have = True
                continue
            if frame[0] != 6 or length != 13 or not unchoked:
                raise ValueError("unexpected BEP 3 message")
            index, begin, count = struct.unpack_from(">III", frame, 1)
            if index >= available or not 0 < count <= BLOCK or begin + count > PIECE:
                raise ValueError(
                    f"unavailable range in {case.name} ({index}, {begin}, {count})"
                )
            if protocol.request_at is None:
                protocol.request_at = time.perf_counter()
            start = index * PIECE + begin
            end = start + count
            header = struct.pack(">IBII", 9 + count, 7, index, begin)
            if repairing and start == 0:
                # Another connection may report HAVE before sendall returns.
                # Only completed sends below count towards verified coverage.
                with self._lock:
                    case.repair_started = True
            sock.sendall(header + case.data[start:end])
            protocol.sent_at = time.perf_counter()
            protocol.size += len(header)
            with self._lock:
                case.ranges.append((start, end, partial))

    def phases(self, begin: float, done: float) -> dict:
        """Observe full transfers on the driver's clock after joining all workers."""
        if not self._closed:
            raise RuntimeError("close the seed before reading clocks")
        # A stopped transfer crosses two connections and an intentional pause.
        # Never pass off their combined duration as active transfer time.
        if self._partial:
            return dict(hello_ms=None, first_request_ms=None, all_request_ms=None,
                        send_span_ms=None, tail_ms=None, have_frames=None)
        active = [p for p in self._traces if p.sent_at is not None]
        first = {}
        for p in active:
            first[p.job] = min(first.get(p.job, p.request_at), p.request_at)
        if set(first) != {case.name for case in self._cases.values()}:
            raise ValueError("missing full transfer clocks")
        earliest = min(first.values())
        last = max(p.sent_at for p in active)
        # sendall completion means acceptance by the sender's TCP stack.
        # Keep a signed tail if the sender thread was descheduled on return.
        return dict(
            hello_ms=(min(p.hello_at for p in active) - begin) * 1000,
            first_request_ms=(earliest - begin) * 1000,
            all_request_ms=(max(first.values()) - begin) * 1000,
            send_span_ms=(last - earliest) * 1000,
            tail_ms=(done - last) * 1000,
            have_frames=sum(p.haves for p in self._traces),
        )

    def verify(self, folder: Path) -> dict:
        if not self._closed:
            raise RuntimeError("close the seed before verifying")
        if self._errors:
            raise RuntimeError(f"seed worker failed ({self._errors[0]})") from self._errors[0]
        payload = repeated = 0
        for case in self._cases.values():
            sent, extra = case.verify(folder, self._changed)
            payload += sent
            repeated += extra
        return {
            "payload_bytes": payload,
            "repeat_bytes": repeated,
            "protocol_bytes": self._protocol_bytes,
            "fixture_sha256": self._sha256,
        }
