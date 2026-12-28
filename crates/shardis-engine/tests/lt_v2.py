"""BEP 52 fixture created and checked independently on loopback."""

import sys
import warnings
from pathlib import Path

import libtorrent as lt
from lt_peer import start, wait


def main(port):
    folder = Path("seed")
    target = Path("target")
    target.mkdir()
    (folder / "set" / "sub").mkdir(parents=True)
    storage = lt.file_storage()
    files = {}
    for index, (name, size) in enumerate([
        ("first.bin", 32769),
        ("second.bin", 154831),
        ("sub/empty", 0),
        ("sub/tail.bin", 17),
    ]):
        path = "set/" + name
        storage.add_file(path, size)
        data = bytes((offset + 29 * index) % 251 + 1 for offset in range(size))
        files[path] = data
        (folder / path).write_bytes(data)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        builder = lt.create_torrent(storage, 65536, lt.create_torrent.v2_only)
    lt.set_piece_hashes(builder, str(folder.absolute()))
    torrent = lt.bencode(builder.generate())
    hashes = lt.torrent_info(torrent).info_hashes()
    if hashes.has_v1() or not hashes.has_v2():
        raise RuntimeError("expected a v2-only torrent")
    source, seed = start(folder, torrent)
    wait(seed, lambda: seed.status().is_seeding and source.listen_port() > 0)
    ready = source.listen_port().to_bytes(2, "big") + bytes.fromhex(str(hashes.v2)) + torrent
    Path("ready.tmp").write_bytes(ready)
    Path("ready.tmp").rename("ready.bin")
    wait(seed, Path("downloaded").exists)
    source.pause()
    sink, receiver = start(target, torrent)
    wait(receiver, lambda: receiver.status().state == lt.torrent_status.downloading)
    receiver.connect_peer(("127.0.0.1", port))
    wait(receiver, lambda: receiver.status().is_seeding)
    sink.pop_alerts()
    receiver.flush_cache()
    wait(receiver, lambda: any(isinstance(a, lt.cache_flushed_alert) for a in sink.pop_alerts()))
    for path, expected in files.items():
        if expected and (target / path).read_bytes() != expected:
            raise RuntimeError("v2 file mismatch")
    print(f"libtorrent {lt.__version__}, pure v2, {sum(map(len, files.values()))} data bytes", flush=True)
    sink.pause()


if __name__ == "__main__":
    main(int(sys.argv[1]))
