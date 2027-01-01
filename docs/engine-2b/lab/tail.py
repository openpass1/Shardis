"""Withhold the last N requests from a TCP source, then enable a backup.

Run with Python 3.11+ and the release window_lab example on an idle host.
Both seeds are loopback-only. A missing request fails the setup separately
from a lost block, invalid data, or unexpected repeat.
"""

import argparse
import asyncio
import json
import socket
import struct
import time
from pathlib import Path

from window import BLOCK, MIB, frame, reply, run_client

COUNT = 8 * MIB // BLOCK
HANDSHAKE = frame(b"\x14\x00d4:reqqi128ee")
BITFIELD = frame(b"\x05\xff")
UNCHOKE = frame(b"\x01")


async def one(binary, n):
    requested = set()
    withheld = {}
    retried = {}
    backup_ready = asyncio.Event()
    available = []
    servers = []
    tasks = []

    async def keepalive(w):
        while True:
            await asyncio.sleep(2)
            w.write(frame(b""))
            await w.drain()

    async def seed(idx, listener):
        sock, _ = await asyncio.get_running_loop().sock_accept(listener)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        reader, writer = await asyncio.open_connection(sock=sock)
        ping = None
        try:
            hello = await reader.readexactly(68)
            assert hello[:20] == b"\x13BitTorrent protocol" and hello[28:48] == b"1" * 20
            assert hello[25] & 16
            # The fixture supports BEP 10 only. Echoing the client's Fast
            # bit would also negotiate HAVE_NONE and ALLOWED_FAST.
            prefix = hello[:20] + b"\0\0\0\0\0\x10\0\0" + hello[28:48]
            writer.write(prefix + bytes([idx + 1]) * 20 + HANDSHAKE + BITFIELD)
            if idx == 1:
                try:
                    await asyncio.wait_for(backup_ready.wait(), timeout=6)
                except TimeoutError as error:
                    raise RuntimeError(
                        f"Could only stage {len(withheld)}/{n} requests. "
                        "Retry on an idle host."
                    ) from error
                available.append(time.perf_counter())
            writer.write(UNCHOKE)
            ping = asyncio.create_task(keepalive(writer))
            while True:
                (size,) = struct.unpack("!I", await reader.readexactly(4))
                assert size <= 8192
                msg = await reader.readexactly(size)
                if not msg or msg[0] in (2, 3, 4, 8, 20):
                    continue
                assert len(msg) == 13 and msg[0] == 6, msg[:20]
                tag = msg[1:9]
                piece, offset, length = struct.unpack("!III", msg[1:])
                assert piece < 8 and offset % BLOCK == 0 and offset < MIB and length == BLOCK
                if idx == 0:
                    assert tag not in requested
                    requested.add(tag)
                    if len(requested) > COUNT - n:
                        withheld[tag] = time.perf_counter()
                        if len(withheld) == n:
                            backup_ready.set()
                        continue
                    # Enough pacing for the source window to grow.
                    if len(requested) % 32 == 0:
                        await asyncio.sleep(0.001)
                else:
                    assert tag in withheld and tag not in retried
                    retried[tag] = time.perf_counter()
                writer.write(reply(tag))
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            if ping:
                ping.cancel()
                await asyncio.gather(ping, return_exceptions=True)
            writer.close()

    async with asyncio.timeout(42), asyncio.TaskGroup() as group:
        try:
            for i in [0, 1]:
                listener = socket.socket()
                servers.append(listener)
                listener.setblocking(False)
                listener.bind(("127.0.0.1", 0))
                listener.listen(1)
                tasks.append(group.create_task(seed(i, listener)))
            stats = await run_client(binary, [s.getsockname()[1] for s in servers], 8, stalled=n)
        finally:
            for listener in servers:
                listener.close()
            for t in tasks:
                t.cancel()
    if len(requested) != COUNT or len(withheld) != n or retried.keys() != withheld.keys():
        raise ValueError("the backup did not receive exactly the missing ranges")
    if stats["extra_requests"] != n or stats["repeat_bytes"] != 0:
        raise ValueError("unexpected duplicate request or payload")
    first = min(retried.values())
    result = dict(
        stalled=n,
        first_retry_after_first_stall_ms=round(1000 * (first - min(withheld.values())), 2),
        first_retry_after_unchoke_ms=round(1000 * (first - available[0]), 2),
        requested=len(requested),
        retried=len(retried),
        verified_bytes=COUNT * BLOCK,
        **stats,
    )
    print(json.dumps(result), flush=True)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("blocks", type=int, nargs="*", default=[16, 17, 64, 128])
    args = parser.parse_args()
    if not __debug__ or not all(1 <= n <= 128 for n in args.blocks):
        parser.error("keep Python assertions enabled and choose 1 to 128 blocks")
    binary = args.binary.resolve(strict=True)
    for n in args.blocks:
        await one(binary, n)


if __name__ == "__main__":
    asyncio.run(main())
