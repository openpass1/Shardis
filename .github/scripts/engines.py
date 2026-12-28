"""Check the Windows release label, or prepare a reviewed engine update.

Uses Python 3.11+. With no arguments this only reads the tree. Never downloads
or executes a replacement on a user's machine. vcpkg verifies the provided
SHA512 when it builds the pinned source archive on Windows.
"""

import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = Path("native/ports/libtorrent/vcpkg.json")
PORT = MANIFEST.with_name("portfile.cmake")
BUILD = Path("crates/shardis-libtorrent/build.rs")
LOCK = Path("Cargo.lock")
NOTICES = Path("THIRD_PARTY.txt")
README = Path("README.md")


def version(value):
    if len(value) > 10 or not re.fullmatch(r"(?:0|[1-9]\d{0,2})(?:\.(?:0|[1-9]\d{0,2})){2}", value, re.ASCII):
        raise ValueError(f"Expected a stable three-part version, got {value!r}")
    return tuple(map(int, value.split(".")))


def rqbit(lock, root=ROOT):
    packages = tomllib.loads(lock)["package"]

    def unique(name):
        matches = [p for p in packages if p["name"] == name]
        if len(matches) != 1:
            raise ValueError(f"Expected exactly one {name} in Cargo.lock")
        return matches[0]

    tracker = unique("librqbit-tracker-comms")
    lib = unique("librqbit")
    app = unique("shardis")
    workspace = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    patch = workspace["patch"]["crates-io"].get(tracker["name"])
    local = "vendor/librqbit-tracker-comms"
    vendor = tomllib.loads((root / local / "Cargo.toml").read_text(encoding="utf-8"))["package"]
    if (patch != {"path": local} or "source" in tracker
            or vendor["name"] != tracker["name"] or vendor["version"] != tracker["version"]
            or tracker["name"] not in lib["dependencies"]
            or tracker["name"] not in app["dependencies"]):
        raise ValueError("Port and review the local tracker patch before upgrading")
    if ("librqbit" not in app["dependencies"]
            or lib.get("source") != "registry+https://github.com/rust-lang/crates.io-index"
            or not re.fullmatch("[0-9a-f]{64}", lib.get("checksum", ""))):
        raise ValueError("Expected the locked registry dependency of shardis")
    return lib["version"]


def resolve(root, target):
    # Cargo may rewrite the lock even if the new graph is unsuitable. Resolve
    # outside the checkout so an incompatible tracker cannot replace the patch.
    with tempfile.TemporaryDirectory() as tmp:
        for folder in ("crates", "vendor"):
            shutil.copytree(root / folder, Path(tmp) / folder)
        for file in ("Cargo.toml", LOCK):
            shutil.copyfile(root / file, Path(tmp) / file)
        subprocess.run(["cargo", "update", "-p", "librqbit", "--precise", target],
                       cwd=tmp, check=True)
        return (Path(tmp) / LOCK).read_text(encoding="utf-8")


def prepare(root, rq=None, lt=None, sha512=None):
    original = {p: (root / p).read_text(encoding="utf-8")
                for p in (LOCK, MANIFEST, PORT, BUILD, NOTICES, README)}
    files = original.copy()

    def replace(path, before, after):
        contents, count = re.subn(re.escape(before) + r"(?![0-9])", lambda _: after, files[path])
        if count != 1:
            raise ValueError(f"Check {path} for {before!r}")
        files[path] = contents

    old_rq = rqbit(files[LOCK], root)
    old_lt = json.loads(files[MANIFEST])["version"]
    match = re.search(r'REPO arvidn/libtorrent\s+REF "v\$\{VERSION\}"\s+SHA512 ([0-9a-f]{128})\s*\)', files[PORT])
    if not match:
        raise ValueError("Check the pinned source and SHA512 for libtorrent")
    if version(old_lt)[:2] != (2, 0) or version(old_rq)[0] != 9:
        raise ValueError("Review the adapter before changing engine series")
    if (lt is None) != (sha512 is None):
        raise ValueError("Supply both --libtorrent and --sha512")
    if lt is not None:
        if version(lt)[:2] != (2, 0) or version(lt) <= version(old_lt):
            raise ValueError("Expected a newer libtorrent 2.0.x")
        if not re.fullmatch("[0-9a-fA-F]{128}", sha512):
            raise ValueError("Expected a 128-digit SHA512")
        if sha512.lower() == match[1]:
            raise ValueError("Check the new libtorrent source digest")
        replace(PORT, match[1], sha512.lower())
    if rq is not None:
        if version(rq)[0] != 9 or version(rq) <= version(old_rq):
            raise ValueError("Expected a newer compatible librqbit 9.x")
        files[LOCK] = resolve(root, rq)
        if rqbit(files[LOCK], root) != rq:
            raise ValueError("Cargo did not resolve the requested librqbit")
    rq, lt = rq or old_rq, lt or old_lt
    replace(MANIFEST, f'"version": "{old_lt}"', f'"version": "{lt}"')
    replace(BUILD, f'{old_lt}.0', f'{lt}.0')
    replace(NOTICES, f"libtorrent-rasterbar {old_lt}", f"libtorrent-rasterbar {lt}")
    replace(NOTICES, f"librqbit {old_rq} ·", f"librqbit {rq} ·")
    for repo, old, new in (("ikatson/rqbit", old_rq, rq), ("arvidn/libtorrent", old_lt, lt)):
        replace(README, f"github.com/{repo}) {old}", f"github.com/{repo}) {new}")
    for path, content in files.items():
        if original[path] != content:
            (root / path).write_text(content, encoding="utf-8", newline="\n")
    return f"librqbit {rq}, libtorrent {lt}"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--librqbit", help="new compatible 9.x.y version on crates.io")
    parser.add_argument("--libtorrent", help="new 2.0.x version on arvidn/libtorrent")
    parser.add_argument("--sha512", help="reviewed vcpkg source digest for that tag")
    args = parser.parse_args()
    print(prepare(ROOT, args.librqbit, args.libtorrent, args.sha512))
