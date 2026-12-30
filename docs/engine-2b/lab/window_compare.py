"""Build the same window fixture for 82a4163 and this checkout, then write JSONL.

Needs Python 3.12+, git history including 82a4163, and the project's Rust
toolchain. The working tree and Git index stay untouched. Like a manual cargo
build, this uses the current target directory for incremental build artifacts.
"""
import argparse
import asyncio
import filecmp
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

from window import measure

ROOT = Path(__file__).resolve().parents[3]
BASE = "82a416315b603ea39be5105a9bfc4ee24169bd72"
CLIENT = Path("crates/shardis-engine/examples/window_lab.rs")
BINARY = "window_lab.exe" if sys.platform == "win32" else "window_lab"


def baseline_client(source):
    # Older SwarmStats has no peak_requests. The fixture accepts only exact
    # one-to-one counts, so the independent monitor gives the same peak.
    statement = "let peak = stats.peak_requests;"
    if source.count(statement) != 1:
        raise ValueError("unexpected client instrumentation")
    return source.replace(statement, "let peak = sample.peak.load(Relaxed);")


def baseline(folder):
    archive = folder / "base.tar"
    subprocess.run(["git", "archive", "--format=tar", "--output", archive, BASE],
                   cwd=ROOT, check=True)
    tree = folder / "base"
    tree.mkdir()
    with tarfile.open(archive) as project:
        project.extractall(tree, filter="data")
    (tree / CLIENT).write_text(
        baseline_client((ROOT / CLIENT).read_text(encoding="utf-8")), encoding="utf-8"
    )
    return tree


def build(project, dest):
    target = ROOT / "target"
    subprocess.run(["cargo", "build", "--locked", "--release", "-p", "shardis-engine",
                    "--example", "window_lab", "--target-dir", target],
                   cwd=project, check=True)
    shutil.copy2(target / "release" / "examples" / BINARY, dest)


def schedule(repeats):
    for trial in range(1, repeats + 1):
        for delay in (0, 50, 100, 200):
            yield trial, (256, 1, delay, None, None)
        for delay in (100, 200):
            yield trial, (256, 1, delay, None, 1000)
        yield trial, (256, 1, 100, None, 100)
    for delay in (100, 200):
        yield 1, (128, 8, delay, 192, None)


def compare_ramp(control, candidate, repeats, output):
    # Alternate the order on the same host. Include a short transfer,
    # a constrained source, a small negotiated queue and long-RTT transfers.
    variants = [("base", control.resolve(strict=True)), ("new", candidate.resolve(strict=True))]
    if filecmp.cmp(control, candidate, shallow=False):
        raise ValueError("identical executables, use separate Cargo target directories")
    for trial in range(1, repeats + 1):
        for mib, delay, reqq, cap in ((8, 50, None, 1000), (256, 100, None, 1000),
                                      (256, 200, None, 1000), (8, 200, 64, 1000),
                                      (128, 100, None, 100)):
            for label, binary in variants:
                row = asyncio.run(measure(binary, mib, 1, delay, reqq, cap))
                if not row.get("first_mib_ns"):
                    raise ValueError("use the current window_lab.rs on both revisions")
                print(json.dumps(dict(variant=label, trial=trial, **row)), file=output, flush=True)
            variants.reverse()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ramp", nargs=2, type=Path, metavar=("CONTROL", "CANDIDATE"),
                        help="compare two release binaries with the same milestone instrumentation")
    parser.add_argument("--repeats", type=int, choices=range(1, 11), default=3)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    with args.out.open("x", encoding="utf-8") as output, tempfile.TemporaryDirectory() as temp:
        if args.ramp:
            compare_ramp(*args.ramp, args.repeats, output)
            return
        folder = Path(temp)
        for label, project in (("base", baseline(folder)), ("new", ROOT)):
            binary = folder / BINARY
            build(project, binary)
            for trial, case in schedule(args.repeats):
                row = asyncio.run(measure(binary, *case))
                print(json.dumps(dict(variant=label, trial=trial, **row)), file=output, flush=True)


if __name__ == "__main__":
    main()
