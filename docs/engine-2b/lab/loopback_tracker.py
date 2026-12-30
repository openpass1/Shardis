"""Local HTTP tracker for comparison runs. Never learn peers from clients."""

import math
import re
import threading
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer
from time import perf_counter
from urllib.parse import parse_qsl


def _parse_announce(target):
    path, _, query = target.partition("?")
    if (path != "/announce" or not query.isascii() or "#" in query
            or re.search(r"%(?![0-9a-fA-F]{2})", query)):
        raise ValueError("invalid announce")
    # Form decoding with Latin-1 preserves each binary octet, including
    # non-UTF-8 info hashes. A literal plus arrives as %2B.
    fields = parse_qsl(query, keep_blank_values=True, strict_parsing=True,
                       encoding="latin-1", max_num_fields=64)
    hashes = [v.encode("latin-1") for k, v in fields if k == "info_hash"]
    events = [v for k, v in fields if k == "event"]
    if len(hashes) != 1 or len(events) > 1:
        raise ValueError("missing or ambiguous announce fields")
    return hashes[0], events[0] if events else None


class _Handler(BaseHTTPRequestHandler):
    timeout = 3

    def log_message(self, *args):
        pass  # Never log the query, even on invalid requests.

    def do_GET(self):
        received = perf_counter()
        host = f"127.0.0.1:{self.server.port}"
        try:
            if self.client_address[0] != "127.0.0.1" or self.headers.get_all("Host") != [host]:
                raise ValueError("unexpected address")
            digest, event = _parse_announce(self.path)
            peers = self.server.announce(digest, event, received)
        except ValueError:
            with self.server._lock:
                self.server._rejected += 1
            status, body = 400, b""
        else:
            status = 200
            body = (b"d8:completei1e10:incompletei0e8:intervali1800e5:peers"
                    + str(len(peers)).encode("ascii") + b":" + peers + b"e")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/x-bittorrent")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except ConnectionError:
            # A client may exit during its final announce.
            with self.server._lock:
                self.server._disconnects += 1
        else:
            if status == 200 and peers:
                with self.server._lock:
                    self.server._sent += 1


class LoopbackTracker(ThreadingTCPServer):
    """Return one fixed compact IPv4 endpoint for the current seed's hashes."""

    request_queue_size = 16

    def __init__(self):
        # HTTPServer would also call getfqdn() when binding.
        super().__init__(("127.0.0.1", 0), _Handler)
        self.port = self.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}/announce"
        self._lock = threading.Lock()
        self._hashes = set()
        self._requests = []
        self._rejected = self._sent = self._disconnects = 0
        self._closed = False

    def __enter__(self):
        self._listener = threading.Thread(target=self.serve_forever, args=(0.05,))
        self._listener.start()
        return self

    def __exit__(self, *exc):
        self.shutdown()
        self._listener.join()
        self.server_close()  # joins request threads before reading clocks
        self._closed = True
        if len(exc) > 1 and exc[1] is not None:
            exc[1].add_note(
                f"tracker discoveries={len(self._requests)} peer_replies={self._sent} "
                f"rejected={self._rejected} disconnects={self._disconnects}"
            )

    def configure(self, seed_port: int, info_hashes):
        hashes = tuple(info_hashes)
        if (type(seed_port) is not int or not 1 <= seed_port <= 65535
                or seed_port == self.port or len(hashes) not in (1, 5)
                or any(not isinstance(h, bytes) or len(h) != 20 for h in hashes)
                or len(set(hashes)) != len(hashes)):
            raise ValueError("invalid comparison seed")
        with self._lock:
            if self._closed or self._hashes:
                raise RuntimeError("tracker cannot be reconfigured")
            self._seed = b"\x7f\x00\x00\x01" + seed_port.to_bytes(2, "big")
            self._hashes = set(hashes)

    def announce(self, digest, event, received):
        with self._lock:
            if digest not in self._hashes:
                raise ValueError("unknown fixture")
            if event in ("completed", "stopped", "paused"):
                return b""
            if event not in (None, "started"):
                raise ValueError("unknown event")
            self._requests.append((digest, received))
            return self._seed

    def phases(self, begin: float, done: float) -> dict:
        """First discovery per job and total discovery requests before done."""
        if not self._closed:
            raise RuntimeError("close the tracker before reading clocks")
        if not (math.isfinite(begin) and math.isfinite(done) and begin <= done):
            raise ValueError("invalid measurement interval")
        first = {}
        count = 0
        for digest, received in self._requests:
            if received < begin:
                raise ValueError("announce before go")
            if received <= done:
                first[digest] = min(first.get(digest, received), received)
                count += 1
        if not first or first.keys() != self._hashes:
            raise ValueError("missing tracker discovery")
        return dict(announce_ms=(min(first.values()) - begin) * 1000,
                    all_announce_ms=(max(first.values()) - begin) * 1000,
                    announce_count=count)
