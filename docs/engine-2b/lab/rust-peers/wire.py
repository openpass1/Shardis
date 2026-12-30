"""Observe the actual REQUEST stream. Run only inside the Linux loopback lab."""
import contextlib
import hashlib
import os
import random
import select
import socket
import struct
import subprocess
import sys
import time
from collections import deque
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fixture_peer import BLOCK, PEER_ID, PIECE, PROTOCOL, _Case  # noqa: E402

HOST = "127.0.0.1"
CLOCK = time.perf_counter
SIZE = 16 * 1024 * 1024 + 123
PAYLOAD = random.Random(57).randbytes(SIZE)
INFO = _Case("payload.bin", PAYLOAD).info()
HASH = hashlib.sha1(INFO).digest()
TORRENT = b"d4:info" + INFO + b"e"


def frame(kind, data=b""):
    return struct.pack(">IB", 1 + len(data), kind) + data


def hello(extensions):
    return PROTOCOL + bytes(5) + bytes([16 if extensions else 0, 0, 0]) + HASH + PEER_ID


def handshake(conn, outgoing, reqq):
    conn.settimeout(8)
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    if outgoing:
        conn.sendall(hello(reqq is not None))
    other = conn.recv(68, socket.MSG_WAITALL)
    if len(other) != 68 or not other.startswith(PROTOCOL) or other[28:48] != HASH:
        raise ValueError(f"invalid handshake ({len(other)} bytes)")
    negotiated = reqq is not None and bool(other[25] & 16)
    count = (SIZE + PIECE - 1) // PIECE
    width = (count + 7) // 8
    field = ((1 << count) - 1) << (8 * width - count)
    reply = b"" if outgoing else hello(reqq is not None)
    reply += frame(5, field.to_bytes(width, "big"))
    if negotiated:
        reply += frame(20, b"\0d1:mde4:reqqi" + str(reqq).encode() + b"ee")
    conn.sendall(reply + frame(1))
    return negotiated


def extract(buf):
    while len(buf) >= 4:
        size = struct.unpack_from(">I", buf)[0]
        if size > 1 << 20:
            raise ValueError("oversized message")
        if len(buf) < 4 + size:
            return
        msg = bytes(buf[4 : 4 + size])
        del buf[: 4 + size]
        if msg:
            yield msg


def request(msg):
    index, begin, length = struct.unpack(">III", msg[1:])
    start = index * PIECE + begin
    if not (0 < length <= BLOCK and begin + length <= PIECE and start + length <= SIZE):
        raise ValueError("invalid block")
    return index, begin, length


def transfer(conn, delay_ms, start, proc):
    # Replies have independent deadlines. Sleeping once per block would
    # artificially serialize the entire pipeline.
    buf, pending = bytearray(), deque()
    first = last = None
    peak = initial = haves = cancels = requests = sent = 0
    remaining = set(range(0, SIZE, BLOCK))
    while remaining:
        now = CLOCK()
        if now - start > 35 or proc.poll() is not None:
            raise TimeoutError(f"{requests} requests, {len(remaining)} missing")
        while pending and pending[0][0] <= CLOCK():
            _, (index, begin, length) = pending.popleft()
            offset = index * PIECE + begin
            if offset % BLOCK or length != min(BLOCK, SIZE - offset):
                raise ValueError("unexpected block geometry for this fixture")
            conn.sendall(frame(7, struct.pack(">II", index, begin) + PAYLOAD[offset : offset + length]))
            last = CLOCK()
            sent += length
            remaining.discard(offset)
            if not remaining:
                break
        if not remaining:
            break
        wait = max(0, min(0.25, pending[0][0] - CLOCK())) if pending else 0.25
        if not select.select([conn], [], [], wait)[0]:
            continue
        chunk = conn.recv(65536)
        if not chunk:
            raise EOFError(f"{len(remaining)} blocks missing")
        buf.extend(chunk)
        for msg in extract(buf):
            if msg[0] == 6:
                now = CLOCK()
                first = first or now
                requests += 1
                pending.append((now + delay_ms / 1000, request(msg)))
                peak = max(peak, len(pending))
                if last is None:
                    initial += 1
            elif msg[0] == 8:
                cancels += 1
                block = request(msg)
                pending = deque(item for item in pending if item[1] != block)
            elif msg[0] == 4:
                haves += 1
    return dict(first_ms=round(1000 * (first - start), 2),
                transfer_ms=round(1000 * (last - first), 2),
                initial=initial, peak_pending=peak, requests=requests,
                repeated_bytes=sent - SIZE, cancels=cancels, have_before_last=haves)


def connect(port, proc):
    deadline = CLOCK() + 10
    while CLOCK() < deadline and proc.poll() is None:
        try:
            return socket.create_connection((HOST, port), timeout=1)
        except ConnectionRefusedError:
            time.sleep(0.02)
    raise RuntimeError(f"incoming TCP unavailable, exit={proc.poll()}")


def run(client, binary, root, delay_ms, reqq):
    output = root / "files"
    output.mkdir()
    source = root / "sample.torrent"
    source.write_bytes(TORRENT)
    incoming = client in ("mtorrent", "superseedr")
    env = dict(os.environ, HOME=str(root), XDG_CONFIG_HOME=str(root / "config"),
               XDG_DATA_HOME=str(root / "data"), XDG_CACHE_HOME=str(root / "cache"),
               XDG_STATE_HOME=str(root / "state"), SUPERSEEDR_PEER_TRANSPORT="tcp",
               SUPERSEEDR_ATTACH_SOCKET=str(root / "control.sock"))
    with socket.socket() as listener:
        listener.bind((HOST, 0))
        port = listener.getsockname()[1]
        if incoming:
            listener.close()
        else:
            listener.listen()
            listener.settimeout(12)
        if client == "mtorrent":
            (root / "config").mkdir()
            args = ["--interface", "lo", "--no-upnp", "--no-dht", "--config-dir", root / "config",
                    "--output", output, "--port", str(port), source]
        elif client == "superseedr":
            env["SUPERSEEDR_CLIENT_PORT"] = str(port)
            args = configure_superseedr(root, port, source, output)
        else:
            args = [source, output, f"{HOST}:{port}"]
        usage = root / "usage.txt"
        cmd = ["/usr/bin/time", "-f", "%M %U %S", "-o", usage, binary, *args]
        start = CLOCK()
        with (root / "client.log").open("w") as log, subprocess.Popen(
            cmd, env=env, cwd=root, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        ) as proc:
            try:
                if client == "superseedr":
                    time.sleep(1.5)  # Its listener can come up before the torrent manager.
                conn = connect(port, proc) if incoming else listener.accept()[0]
                with conn:
                    negotiated = handshake(conn, incoming, reqq)
                    result = transfer(conn, delay_ms, start, proc)
                    if client == "superseedr":
                        stop_superseedr(binary, root, output, env)
                    if proc.wait(timeout=12) != 0:
                        raise RuntimeError(f"client exit {proc.returncode}")
                elapsed = CLOCK() - start
            finally:
                if proc.poll() is None:
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(proc.pid, 9)
                    proc.wait()
        matches = [p for p in output.rglob("payload.bin") if p.is_file()]
        if len(matches) != 1 or matches[0].read_bytes() != PAYLOAD:
            raise ValueError("missing or different output")
        peak, user, system = usage.read_text().split()
        return dict(**result, elapsed_ms=round(elapsed * 1000, 2), peak_kib=int(peak),
                    cpu_s=round(float(user) + float(system), 3), advertised=negotiated,
                    verified_bytes=SIZE)


def configure_superseedr(root, port, source, output):
    folder = root / "config" / "superseedr"
    folder.mkdir(parents=True)
    (folder / "settings.toml").write_text(f"""
client_id = "-SS1000-LEECHCLIENT1"
client_port = {port}
bootstrap_nodes = []
default_download_folder = "{output}"
output_status_interval = 1

[[torrents]]
torrent_or_magnet = "{source}"
name = "payload.bin"
validation_status = false
download_path = "{output}"
container_name = ""
torrent_control_state = "Running"

[torrents.file_priorities]
0 = "Normal"
""")
    return ["--xdg-dirs", "--headless"]


def stop_superseedr(binary, root, output, env):
    deadline = CLOCK() + 8
    while CLOCK() < deadline:
        files = list(output.rglob("payload.bin"))
        if any(f.is_file() and f.read_bytes() == PAYLOAD for f in files):
            break
        time.sleep(0.1)
    subprocess.run([binary, "--xdg-dirs", "stop-client"], cwd=root, env=env,
                   stdout=subprocess.DEVNULL, check=True, timeout=8)
