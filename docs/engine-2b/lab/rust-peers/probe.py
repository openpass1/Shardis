"""Run one pinned build per job. Only synthetic files and an isolated network."""
import hashlib
import json
import random
import socket
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path

import wire

PIECE = 32 * 1024


def unpack(raw):
    """Minimal bencode reader for locally generated v1 fixtures."""
    def read(pos):
        tag = raw[pos : pos + 1]
        if tag in (b"d", b"l"):
            values = []
            pos += 1
            while raw[pos : pos + 1] != b"e":
                item, pos = read(pos)
                values.append(item)
            if tag == b"d":
                values = dict(zip(values[::2], values[1::2], strict=True))
            return values, pos + 1
        if tag == b"i":
            end = raw.index(b"e", pos)
            return int(raw[pos + 1 : end]), end + 1
        start = raw.index(b":", pos) + 1
        end = start + int(raw[pos : start - 1])
        return raw[start:end], end

    obj, end = read(0)
    if end != len(raw):
        raise ValueError("unexpected data at end of torrent")
    return obj


def metadata(client, binary, root, sizes):
    data = {f"{i}.bin": random.Random(i).randbytes(n) for i, n in enumerate(sizes)}
    source = root / "input"
    source.mkdir()
    for name, payload in data.items():
        (source / name).write_bytes(payload)
    if len(sizes) == 1:
        source /= "0.bin"
    result = root / "created.torrent"
    if client == "imdl":
        args = ["torrent", "create", "--piece-length", "32KiB", "--input", source,
                "--output", result, "--announce", "http://127.0.0.1:8081/announce"]
    else:
        args = ["create", source, result]
    subprocess.run([binary, *args], cwd=root, check=True, timeout=15)
    info = unpack(result.read_bytes())[b"info"]
    if info[b"piece length"] != PIECE:
        raise ValueError("piece length changed")
    if len(sizes) == 1:
        manifest = [(info[b"name"].decode(), info[b"length"])]
    else:
        manifest = [(b"/".join(f[b"path"]).decode(), f[b"length"]) for f in info[b"files"]]
    if sorted(manifest) != [(n, len(v)) for n, v in data.items()]:
        raise ValueError(f"file list mismatch: {manifest}")
    joined = b"".join(data[name] for name, _ in manifest)
    expected = b"".join(hashlib.sha1(joined[i : i + PIECE]).digest()
                        for i in range(0, len(joined), PIECE))
    got = info[b"pieces"]
    return dict(order=[n for n, _ in manifest], expected=len(expected) // 20,
                actual=len(got) // 20, matches=got == expected)


def cases(client):
    if client in ("rqbit", "bt", "imdl"):
        for n in (1, 2):
            for delta in (-1, 0, 1):
                yield "metadata", (n * PIECE + delta,)
        yield "metadata", (1000, PIECE - 1000)
        yield "metadata", (1000, PIECE, 0)
        yield "metadata", (0, PIECE, 1000)
    if client != "imdl":
        for rep in range(3):
            profiles = [(0, None), (50, None), (50, 16)]
            for delay, reqq in profiles[rep:] + profiles[:rep]:
                yield "wire", (rep + 1, delay, reqq)


def main(client, binary, report):
    if [name for _, name in socket.if_nameindex()] != ["lo"]:
        raise SystemExit("isolated loopback interface required")
    failed = False
    broken = set()
    with report.open("x") as out:
        for kind, args in cases(client):
            if (kind, args[1:]) in broken:
                continue
            row = dict(client=client, kind=kind, case=args)
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                try:
                    if kind == "wire":
                        row.update(wire.run(client, binary, root, *args[1:]))
                    else:
                        row.update(metadata(client, binary, root, args))
                except Exception as exc:
                    failed = True
                    row["error"] = str(exc)
                    traceback.print_exc()
                    if kind == "wire":
                        broken.add((kind, args[1:]))
                    log = root / "client.log"
                    if log.exists():
                        print(log.read_text(errors="replace")[-1200:])
            line = json.dumps(row, sort_keys=True)
            print("OBSERVATION", line, flush=True)
            print(line, file=out, flush=True)
    if failed:
        raise SystemExit("incomplete run, see recorded observations")


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]).resolve(), Path(sys.argv[3]))
