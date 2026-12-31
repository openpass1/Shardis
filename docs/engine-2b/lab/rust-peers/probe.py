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


def legacy_issue(expected, got, total, last_length):
    if last_length and total % PIECE == 0 and got == expected + hashlib.sha1(b"").digest():
        return "extra_empty_piece"
    if not last_length and total % PIECE and got == expected[:-20]:
        return "missing_tail"
    return None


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
    issue = legacy_issue(expected, got, len(joined), manifest[-1][1])
    return dict(order=[n for n, _ in manifest], expected=len(expected) // 20,
                actual=len(got) // 20, matches=got == expected, issue=issue)


def encode(obj):
    if isinstance(obj, bytes):
        return str(len(obj)).encode() + b":" + obj
    if isinstance(obj, int):
        return f"i{obj}e".encode()
    return b"d" + b"".join(encode(k) + encode(obj[k]) for k in sorted(obj)) + b"e"


def geometry(client, binary, root, fmt, mib):
    # A single short leaf has no piece layers. Exercise the size in the header
    # without creating multi-gigabyte inputs or passing executables between jobs.
    src = root / "tiny.bin"
    data = random.Random(58).randbytes(8192)
    src.write_bytes(data)
    path = root / "sample.torrent"
    name = src.name.encode()
    size = mib << 20
    attrs = {b"length": len(data), b"pieces root": hashlib.sha256(data).digest()}
    info = {b"file tree": {name: {b"": attrs}}, b"meta version": 2,
            b"name": name, b"piece length": size}
    if fmt == "hybrid":
        info.update({b"length": len(data), b"pieces": hashlib.sha1(data).digest()})
    if client == "bt":
        subprocess.run([binary, "create", src, path, str(size), fmt],
                       cwd=root, check=True, timeout=15)
        result = unpack(path.read_bytes())
        if result[b"info"] != info or result.get(b"piece layers") != {}:
            raise ValueError(f"unexpected {fmt} metadata: {result[b'info'].keys()}")
        status = "generated"
    else:
        path.write_bytes(encode({b"info": info, b"piece layers": {}}))
        status = subprocess.check_output([binary, "inspect", path, src],
                                         cwd=root, text=True, timeout=10).strip()
        if status != "accepted" and not (mib == 8 and status == "invalid v2 piece length"):
            raise ValueError(f"unexpected {fmt} parse status {status}")
    return dict(status=status, canonical_info_sha256=hashlib.sha256(encode(info)).hexdigest())


def site_probe(binary, root):
    """Model a website issuing a personal announce URL or adding a source tag."""
    data = random.Random(59).randbytes(33333)
    src = root / "tiny.bin"
    src.write_bytes(data)
    torrents = []
    for i, (site, label) in enumerate([("Lab1", "A"), ("Lab1", "B"), ("Lab2", "B")]):
        target = root / f"case{i}.torrent"
        subprocess.run([binary, "create", src, target, str(PIECE), "v1", site, label],
                       cwd=root, check=True, timeout=15)
        torrent = unpack(target.read_bytes())
        info = torrent[b"info"]
        if info[b"private"] != 1 or info[b"source"] != site.encode() or src.read_bytes() != data:
            raise ValueError("unexpected private metadata or source change")
        torrents.append(torrent)
    a, b, c = torrents
    if a[b"announce"] == b[b"announce"] or a[b"info"] != b[b"info"]:
        raise ValueError("personal tracker URL test failed")
    if b[b"announce"] != c[b"announce"] or b[b"info"] == c[b"info"]:
        raise ValueError("source tag test failed")
    hashes = [hashlib.sha1(encode(t[b"info"])).digest() for t in torrents]
    return dict(same_hash_with_new_url=hashes[0] == hashes[1],
                different_hash_with_new_source=hashes[1] != hashes[2])


def cases(client):
    if client == "bt":
        yield "site", ()
    if client == "shardis":
        yield "cache", (1, 4)
        yield "cache", (4, 1)
        yield "cache", (4, 4)
    if client in ("shardis", "bt"):
        for fmt in ("v2", "hybrid"):
            for mib in (4, 8):
                yield "geometry", (fmt, mib)
    if client in ("rqbit", "bt", "imdl"):
        for n in (1, 2):
            for delta in (-1, 0, 1):
                yield "metadata", (n * PIECE + delta,)
        yield "metadata", (1000, PIECE - 1000)
        yield "metadata", (1000, PIECE, 0)
        yield "metadata", (0, PIECE, 1000)
        yield "metadata", (1000, 0, PIECE)
    if client != "imdl":
        for rep in range(3):
            profiles = [(0, None, 0), (50, None, 0), (50, 16, 0), (50, 16, 100)]
            for delay, reqq, lead in profiles[rep:] + profiles[:rep]:
                yield "wire", (rep + 1, delay, reqq, lead, wire.SHORT)
            yield "wire", (rep + 1, 50, None, 0, wire.LONG)
        if client == "vortex":
            for limit in (15, 16):
                yield "wire", (1, 50, limit, 100, 4 << 20)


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
                    elif kind == "site":
                        row.update(site_probe(binary, root))
                    elif kind == "cache":
                        row.update(wire.cache_probe(binary, root, *args))
                    elif kind == "geometry":
                        row.update(geometry(client, binary, root, *args))
                    else:
                        row.update(metadata(client, binary, root, args))
                        if not row["matches"]:
                            # The pinned 9.1 generator is a control for two known bugs.
                            if client != "rqbit" or row["issue"] is None:
                                raise ValueError("unexpected generator mismatch")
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
