"""Measure the three real queue adapters, one isolated release process per row."""

import argparse
import csv
import json
import os
import platform
import re
import statistics
import subprocess
import tempfile
import time
import tomllib
from collections import defaultdict
from pathlib import Path

from fixture_peer import PIECE, FixturePeer
from process_usage import sample

ROOT = Path(__file__).resolve().parents[3]
ENGINES = ("Shardis", "Rqbit", "Libtorrent")
TEST = "engine::tests::comparison::measure_engine"
MIB = 1024 * 1024


def build():
    cmd = [
        "cargo", "test", "--locked", "--release", "-p", "shardis", "--lib",
        "--features", "engine-lab", "--no-run", "--message-format=json-render-diagnostics",
    ]
    messages = subprocess.check_output(cmd, cwd=ROOT, text=True, encoding="utf-8")
    executables = [
        item["executable"] for item in map(json.loads, messages.splitlines())
        if item.get("executable") and item["target"]["name"] == "shardis"
        and item["target"]["kind"] == ["lib"] and item["profile"]["test"]
    ]
    if len(executables) != 1:
        raise RuntimeError("expected a single Cargo lib test executable")
    return executables[0]


def conditions(args):
    def command(*cmd):
        return subprocess.check_output(cmd, cwd=ROOT, text=True).strip()

    prefix = Path(os.environ.get("LT_PREFIX", "/usr"))
    header = (prefix / "include/libtorrent/version.hpp").read_text(encoding="utf-8")
    version = re.search(r'#define LIBTORRENT_VERSION "([^"]+)"', header)[1]
    lock = tomllib.loads((ROOT / "Cargo.lock").read_text(encoding="utf-8"))
    packages = {p["name"]: p["version"] for p in lock["package"]}
    quota = Path("/sys/fs/cgroup/cpu.max")
    return {
        "commit": command("git", "rev-parse", "HEAD"),
        "dirty": bool(command("git", "status", "--porcelain", "--untracked-files=normal")),
        "os": f"{platform.system()} {platform.release()} {platform.machine()}",
        "logical_cpus": os.cpu_count(),
        "cpu_max": quota.read_text().strip() if quota.is_file() else None,
        "python": platform.python_version(),
        "rust": command("rustc", "--version"),
        "profile": "release",
        "shardis": packages["shardis"],
        "librqbit": packages["librqbit"],
        "libtorrent_headers": version,
        "jobs": [1, 5],
        "mib_per_job": args.mib,
        "piece_bytes": PIECE,
        "repeats": args.repeats,
        "network": "IPv4 TCP loopback, one seed, no shaping or discovery",
        "cache": "fresh files and process, OS cache uncontrolled",
        "storage": args.storage,
        "cpu_clock": "process kernel + user time; percent of one logical CPU",
        "rss": "process lifetime high-water mark up to completion, including test harness",
    }


def schedule(repeats):
    # Three rotations balance each engine's position. The next three
    # reverse each order so six trials also balance ordered pairs.
    for trial in range(repeats):
        index = trial % 3
        engines = ENGINES[index:] + ENGINES[:index]
        if trial // 3 % 2:
            engines = engines[::-1]
        for jobs in (1, 5):
            for mode in ("full", "resume", "changed"):
                for engine in engines:
                    yield trial + 1, jobs, mode, engine


def wait_signal(process, marker, seconds):
    deadline = time.monotonic() + seconds
    while not marker.exists():
        if process.poll() is not None:
            raise RuntimeError(f"client exited before {marker.name} (code {process.returncode})")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"client did not signal {marker.name}")
        time.sleep(0.005)


def client(executable, root):
    cmd = [executable, "--exact", TEST, "--ignored", "--nocapture"]
    with subprocess.Popen(cmd, env={**os.environ, "SHARDIS_LAB_CASE": str(root)}) as proc:
        try:
            wait_signal(proc, root / "ready", 45)
            before = sample(proc.pid)
            begin = time.perf_counter()
            (root / "go").touch(exist_ok=False)
            wait_signal(proc, root / "done", 135)
            wall = time.perf_counter() - begin
            after = sample(proc.pid)
            (root / "ack").touch(exist_ok=False)
            if proc.wait(timeout=30):
                raise RuntimeError(f"client failed at shutdown (code {proc.returncode})")
        finally:
            if proc.poll() is None:
                proc.kill()
    cpu = after.cpu_seconds - before.cpu_seconds
    if cpu < 0 or wall <= 0:
        raise RuntimeError("invalid process sample")
    return {
        **json.loads((root / "times.json").read_text(encoding="utf-8")),
        "wall_ms": wall * 1000,
        "cpu_ms": cpu * 1000,
        "cpu_pct": 100 * cpu / wall,
        "initial_rss_bytes": before.rss_bytes,
        "peak_rss_bytes": max(before.peak_rss_bytes, after.peak_rss_bytes),
    }


def measure(executable, work_dir, jobs, mode, engine, mib):
    with tempfile.TemporaryDirectory(dir=work_dir, prefix="shardis-bench-") as temp:
        root = Path(temp).resolve()
        with FixturePeer(root, jobs, mib, mode) as seed:
            case = dict(jobs=jobs, mib=mib, mode=mode, engine=engine, port=seed.port)
            (root / "case.json").write_text(json.dumps(case), encoding="utf-8")
            usage = client(executable, root)
        traffic = seed.verify(root / "files")
    useful = jobs * mib * MIB
    if traffic["payload_bytes"] != useful + traffic["repeat_bytes"]:
        raise ValueError("inconsistent wire byte counts")
    if mode == "changed" and traffic["repeat_bytes"] < jobs * PIECE:
        raise ValueError("changed pieces were not downloaded again")
    return {
        "jobs": jobs, "mode": mode, "engine": engine, "useful_bytes": useful,
        "goodput_mbps": useful * 8 / (1000 * usage["download_ms"]) if mode == "full" else None,
        **traffic, **usage,
    }


def summarize(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["jobs"], row["mode"], row["engine"]].append(row)
    for (jobs, mode, engine), trials in groups.items():
        out = dict(jobs=jobs, mode=mode, engine=engine, samples=len(trials))
        for field in ("goodput_mbps", "peak_rss_bytes", "cpu_ms", "cpu_pct", "repeat_bytes",
                      "stop_ms", "release_checked_ms", "resume_first_ms", "resume_all_ms", "resume_complete_ms"):
            out[field] = None if trials[0][field] is None else round(
                statistics.median(t[field] for t in trials), 3
            )
        yield out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for results")
    parser.add_argument("--mib", type=int, default=32, choices=range(1, 52), metavar="1..51")
    parser.add_argument("--repeats", type=int, default=3, choices=range(1, 101), metavar="1..100")
    parser.add_argument("--work-dir", type=Path, help="existing directory on the volume to test")
    parser.add_argument("--storage", default="unknown", help="label only; no device detection")
    args = parser.parse_args()
    executable = build()
    info = conditions(args)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "environment.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
    rows = []
    fixtures = {}
    with (args.output / "raw.csv").open("x", newline="", encoding="utf-8") as raw:
        for index, (trial, jobs, mode, engine) in enumerate(schedule(args.repeats), 1):
            print(f"Case {index}, trial {trial}, {jobs} job(s), {mode}, {engine}", flush=True)
            metrics = measure(executable, args.work_dir, jobs, mode, engine, args.mib)
            fingerprint = metrics["fixture_sha256"]
            if fixtures.setdefault(jobs, fingerprint) != fingerprint:
                raise ValueError("different fixture within the same job count")
            row = {"case": index, "trial": trial, **metrics}
            if not rows:
                writer = csv.DictWriter(raw, fieldnames=list(row), lineterminator="\n")
                writer.writeheader()
            rows.append(row)
            writer.writerow(row)
            raw.flush()
    medians = list(summarize(rows))
    with (args.output / "medians.csv").open("x", newline="", encoding="utf-8") as summary:
        writer = csv.DictWriter(summary, fieldnames=list(medians[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(medians)
    print((args.output / "medians.csv").read_text(encoding="utf-8"), flush=True)


if __name__ == "__main__":
    main()
