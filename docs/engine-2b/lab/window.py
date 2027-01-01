"""Run one release window_lab client per sample on Linux or Windows, Python 3.11+.

The parent supplies deterministic blocks over loopback. A fixed per-request
delay models propagation. An optional output rate models a finite-speed link
per seed. RSS and CPU cover the Rust downloader only. Rates are decimal Mbit/s.

The client rejects runs with duplicate requests: their peak cannot be compared
exactly with alpha.31. On multiple peers, 250 ms or more of turnaround may
legitimately trigger such endgame requests. The transfer deadline is 180 s.
"""
import argparse
import asyncio
import json
import socket
import struct
import sys
from pathlib import Path
from time import perf_counter, sleep

from process_usage import sample

BLOCK = 16 * 1024
MIB = 1024 * 1024
FILL = bytes([0x5A]) * (BLOCK - 8)


def frame(message):
    return struct.pack("!I", len(message)) + message


def reply(tag):
    return frame(b"\x07" + tag + tag + FILL)


async def wait_until(due):
    # On Windows Python 3.12 the default asyncio clock can advance in
    # ~16 ms ticks. Use a high-resolution deadline and a waitable timer
    # on a worker, keeping the event loop free to read further requests.
    while (remaining := due - perf_counter()) > 0:
        if sys.platform == "win32":
            await asyncio.to_thread(sleep, remaining)
        else:
            await asyncio.sleep(remaining)


class Seed:
    def __init__(self, number, delay_ms, mib, reqq, seed_mbps):
        self.number = number
        self.delay = delay_ms / 1000
        self.mib = mib
        self.reqq = reqq
        self.serialize = 8 * BLOCK / (1e6 * seed_mbps) if seed_mbps else 0
        self.free_at = 0
        self.pending = asyncio.Queue()
        self.active = self.peak = self.sent = 0

    async def read_requests(self, reader):
        while True:
            prefix = await reader.readexactly(4)
            size, = struct.unpack("!I", prefix)
            if size > 8192:
                raise ValueError("unexpected frame size")
            msg = await reader.readexactly(size)
            if not msg or msg[0] in (2, 3, 4, 20):
                continue
            if len(msg) != 13 or msg[0] not in (6, 8):
                raise ValueError("expected REQUEST or CANCEL")
            index, start, length = struct.unpack("!III", msg[1:])
            if index >= self.mib or start % BLOCK or start >= MIB or length != BLOCK:
                raise ValueError("invalid block range")
            if msg[0] == 6:
                # Model a v1 sender whose replies are already in transit
                # by the time a possible endgame cancel reaches it.
                self.active += 1
                if self.active > (self.reqq or 4096):
                    raise ValueError("client exceeded the peer queue limit")
                self.peak = max(self.peak, self.active)
                # Keep the serialization clock independent of sleep jitter.
                # No unused bandwidth accumulates before the next request.
                due = perf_counter() + self.delay
                self.free_at = max(due, self.free_at) + self.serialize
                self.pending.put_nowait((self.free_at, msg[1:9]))

    async def replies(self, writer):
        while True:
            due, tag = await self.pending.get()
            await wait_until(due)
            writer.write(reply(tag))
            self.active -= 1
            self.sent += 1
            await writer.drain()

    async def serve(self, listener):
        sock, _ = await asyncio.wait_for(asyncio.get_running_loop().sock_accept(listener), 20)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        reader, writer = await asyncio.open_connection(sock=sock)
        try:
            hello = await reader.readexactly(68)
            if (hello[:20] != b"\x13BitTorrent protocol" or hello[28:48] != b"1" * 20
                    or not hello[25] & 0x10):
                raise ValueError("invalid extended handshake")
            # The fixture supports BEP 10 only. Echoing the client's Fast
            # bit would also negotiate HAVE_NONE and ALLOWED_FAST.
            prefix = hello[:20] + b"\0\0\0\0\0\x10\0\0" + hello[28:48]
            writer.write(prefix + bytes([self.number + 1]) * 20)
            if self.reqq:
                writer.write(frame(b"\x14\x00d4:reqqi" + str(self.reqq).encode() + b"ee"))
            writer.write(frame(b"\x05" + b"\xff" * (self.mib // 8)) + frame(b"\x01"))
            async with asyncio.TaskGroup() as group:
                sender = group.create_task(self.replies(writer))
                try:
                    await self.read_requests(reader)
                except (asyncio.IncompleteReadError, ConnectionResetError):
                    pass
                finally:
                    sender.cancel()
        finally:
            writer.close()
            await writer.wait_closed()


def ramp(milestones, mib, total_ns, target_mbps):
    """First accepted MiB and first sustained 90% interval, measured from go."""
    if (len(milestones) != mib or not 0 < milestones[0] <= milestones[-1] <= total_ns
            or any(t > u for t, u in zip(milestones, milestones[1:]))):
        raise ValueError("invalid payload milestones")
    sustained = None
    if target_mbps:
        # Three consecutive non-overlapping 8 MiB samples. Report the end
        # of the third interval, not a single fast burst or the start time.
        previous, count = 0, 0
        for ns in milestones[7::8]:
            if (ns - previous) * target_mbps * 9 <= 8000 * 8 * MIB * 10:
                count += 1
                if count == 3:
                    sustained = ns
                    break
            else:
                count = 0
            previous = ns
    return dict(first_mib_ns=milestones[0], sustained_90_ns=sustained)


async def run_client(binary, ports, mib, *, stalled=0, target_mbps=None):
    pipe = asyncio.subprocess.PIPE
    options = ["--stalled", str(stalled)] if stalled else []
    client = await asyncio.create_subprocess_exec(
        binary, *options, str(mib), *map(str, ports), stdin=pipe, stdout=pipe
    )
    try:
        if (await client.stdout.readline()).strip() != b"ready":
            raise ValueError("client is not ready")
        before = sample(client.pid)
        client.stdin.write(b"go\n")
        fields = (await client.stdout.readline()).split()
        if len(fields) not in (6, 7):
            raise ValueError("client returned no result")
        after = sample(client.pid)
        client.stdin.write(b"ack\n")
        client.stdin.close()
        if await client.wait():
            raise ValueError("client failed")
    finally:
        if client.returncode is None:
            client.kill()
            await client.wait()
    total_ns, steady_ns, peak, extra, repeated, disk = map(int, fields[:6])
    onset = (ramp(list(map(int, fields[6].split(b","))), mib, total_ns, target_mbps)
             if len(fields) == 7 else {})
    # The 50% to 87.5% interval excludes ramp-up and the tail. It measures
    # accepted bytes. The entire result must also pass disk verification.
    return dict(**onset, total_ns=total_ns, steady_ns=steady_ns,
                total_mbps=round(8000 * mib * MIB / total_ns, 2),
                steady_mbps=round(3000 * mib * MIB / steady_ns, 2),
                client_peak=peak, extra_requests=extra, repeat_bytes=repeated,
                peak_disk_jobs=disk, initial_rss_bytes=before.rss_bytes,
                peak_rss_bytes=max(after.peak_rss_bytes, before.peak_rss_bytes),
                cpu_ms=round((after.cpu_seconds - before.cpu_seconds) * 1000, 2))


async def measure(binary, mib, peers, delay_ms, reqq, seed_mbps):
    seeds = [Seed(i, delay_ms, mib, reqq, seed_mbps) for i in range(peers)]
    sockets = []
    try:
        async with asyncio.timeout(220), asyncio.TaskGroup() as group:
            for seed in seeds:
                listener = socket.socket()
                sockets.append(listener)
                listener.setblocking(False)
                listener.bind(("127.0.0.1", 0))
                listener.listen(1)
                group.create_task(seed.serve(listener))
            ports = [s.getsockname()[1] for s in sockets]
            stats = await run_client(binary, ports, mib, target_mbps=seed_mbps if peers == 1 else None)
    finally:
        for listener in sockets:
            listener.close()
    if sum(s.sent for s in seeds) * BLOCK != mib * MIB or stats["repeat_bytes"]:
        raise ValueError("incomplete or repeated payload")
    if not 0 < stats["client_peak"] <= min(2048, peers * (reqq or 2048)):
        raise ValueError("request window exceeded the group or per-peer limit")
    return dict(mib=mib, peers=peers, delay_ms=delay_ms, reqq=reqq, seed_mbps=seed_mbps,
                seed_peaks=[s.peak for s in seeds], seed_blocks=[s.sent for s in seeds],
                **stats)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--mib", type=int, choices=[8, 128, 256], default=128)
    parser.add_argument("--peers", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--delay-ms", type=int, nargs="+", default=[0, 50, 100, 200])
    parser.add_argument("--reqq", type=int)
    parser.add_argument("--seed-mbps", type=int, choices=[50, 100, 500, 1000])
    args = parser.parse_args()
    if any(not 0 <= delay <= 300 for delay in args.delay_ms):
        parser.error("delay must be between 0 and 300 ms")
    if args.reqq is not None and not 1 <= args.reqq <= 2048:
        parser.error("reqq must be between 1 and 2048")
    for ms in args.delay_ms:
        row = asyncio.run(measure(args.binary.resolve(strict=True), args.mib,
                                  args.peers, ms, args.reqq, args.seed_mbps))
        print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
