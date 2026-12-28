"""Compare plain and joined writes using a prebuilt release storage_lab."""

import argparse
import csv
import hashlib
import json
import platform
import re
import statistics
import subprocess
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
MIB = 1024 * 1024
PIECE = 256 * 1024
TAIL = 12_345
JOBS = (1, 5)
DELAYS = (0, 1000)
MODES = ("plain", "joined")
MODELS = {
    "hdd": dict(mib_per_s=150, overhead_ms=0.1, seek_ms=8),
    "ssd": dict(mib_per_s=500, overhead_ms=0.05, seek_ms=0),
}


def schedule(repeats):
    for trial in range(1, repeats + 1):
        for jobs in JOBS:
            for delay in DELAYS:
                for mode in MODES if trial % 2 else MODES[::-1]:
                    yield trial, jobs, delay, mode


def write_model_ms(row, mib_per_s, overhead_ms, seek_ms):
    transfer = 1000 * row["write_bytes"] / (MIB * mib_per_s)
    return round(transfer + row["writes"] * overhead_ms + row["nonseq_writes"] * seek_ms, 6)


def parse_result(stdout, jobs, delay, mode, mib):
    # Rust prints a single ASCII line on both Windows and Linux.
    lines = stdout.decode("ascii").splitlines()
    if len(lines) != 1 or not lines[0].startswith("writes "):
        raise ValueError("expected exactly one writes line from storage_lab")
    row = {}
    for item in lines[0].split()[1:]:
        name, sep, value = item.partition("=")
        if not sep or name in row or (name != "mode" and not value.isdecimal()):
            raise ValueError(f"invalid or duplicate field {name!r}")
        row[name] = value if name == "mode" else int(value)

    total = jobs * (mib * MIB + TAIL)
    pieces = jobs * (mib * MIB // PIECE + 1)
    blocks = jobs * (mib * 64 + 1)
    expected = dict(mode=mode, jobs=jobs, mib=mib, delay_us=delay, piece_bytes=PIECE,
                    total_bytes=total, reads=pieces, eof_reads=pieces, read_bytes=total,
                    write_bytes=total, peer_bytes=total, extra_bytes=0)
    if row.keys() != expected.keys() | {"wall_us", "writes", "nonseq_writes"}:
        raise ValueError("missing or unexpected storage_lab fields")
    for field, value in expected.items():
        if row[field] != value:
            raise ValueError(f"{field} expected {value}, got {row[field]}")
    minimum = blocks if mode == "plain" else pieces
    if not minimum <= row["writes"] <= blocks or row["nonseq_writes"] > row["writes"]:
        raise ValueError("inconsistent write counts")
    # Requested sleeps can be rounded by the host timer.
    if not row["wall_us"]:
        raise ValueError("inconsistent elapsed time")
    for name, params in MODELS.items():
        row[f"model_{name}_write_ms"] = write_model_ms(row, **params)
    return row


def summarize(rows, repeats):
    groups = defaultdict(list)
    for (trial, jobs, delay, mode), row in zip(schedule(repeats), rows, strict=True):
        if (row["trial"], row["jobs"], row["delay_us"], row["mode"]) != (trial, jobs, delay, mode):
            raise ValueError("missing, reordered or duplicate case")
        groups[jobs, delay, mode].append(row)
    summary = []
    for (jobs, delay, mode), samples in groups.items():
        out = dict(jobs=jobs, delay_us=delay, mode=mode, samples=len(samples))
        for key in samples[0]:
            if key not in out and key not in ("case", "trial"):
                out[key] = round(statistics.median(row[key] for row in samples), 6)
        summary.append(out)
    return summary


def revision():
    try:
        value = subprocess.check_output(
            ["git", "rev-parse", "--verify", "HEAD"], cwd=ROOT, timeout=5,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None
    if re.fullmatch(rb"[0-9a-f]{40}|[0-9a-f]{64}", value):
        return value.decode("ascii")
    return None


def fingerprint(binary):
    with binary.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def environment(args):
    return {
        "commit": revision(),
        "binary_sha256": fingerprint(args.binary),
        "os": f"{platform.system()} {platform.release()} {platform.machine()}",
        "python": platform.python_version(),
        "storage": args.storage,
        "cache": "Fresh process and files per case. OS file cache uncontrolled.",
        "network": "TCP loopback",
        "receiver": "FileIo over a private regular file, one buffer pool per transfer.",
        "joined": "Adaptive. Write cost score 0..5, +1 if >=250 us, -1 otherwise. Join at >=2.",
        "jobs": JOBS, "mib_per_job": args.mib, "tail_bytes_per_job": TAIL,
        "piece_bytes": PIECE, "repeats": args.repeats, "delay_us_per_write": DELAYS,
        "order": "plain then joined on odd trials, reversed on even trials",
        "wall_us": "Measured elapsed time including sync_all and any per-write delay.",
        "write_model": {
            "scope": "Synthetic serialized writes only. Excludes reads, network, sync, injected "
                     "delay, OS scheduling and interaction between files.",
            "nonseq_writes": "Offset differs from previous write end in this file, initially zero.",
            "formula_ms": "1000 * write_bytes / (1048576 * mib_per_s) + writes * overhead_ms "
                          "+ nonseq_writes * seek_ms",
            "profiles": MODELS,
        },
    }


def run(args):
    if args.output.exists() or args.output.is_symlink():
        raise FileExistsError("--output must be a new directory")
    if not args.dir.is_dir():
        raise ValueError("--dir must be an existing directory")
    if not args.storage.strip() or not re.fullmatch(r"[\w .()+-]{1,80}", args.storage):
        raise ValueError("--storage must be a short label without paths")
    info = environment(args)
    rows = []
    for case, (trial, jobs, delay, mode) in enumerate(schedule(args.repeats), 1):
        print(f"Case {case}, trial {trial}, jobs={jobs}, delay_us={delay}, {mode}", flush=True)
        cmd = [
            str(args.binary.resolve()), "--dir", str(args.dir.resolve()), "--jobs", str(jobs),
            "--mib", str(args.mib), "--writes", mode, "--delay-us", str(delay),
        ]
        stdout = subprocess.check_output(cmd, timeout=360)
        row = parse_result(stdout, jobs, delay, mode, args.mib)
        rows.append(dict(case=case, trial=trial, **row))
    summary = summarize(rows, args.repeats)
    if fingerprint(args.binary) != info["binary_sha256"]:
        raise ValueError("storage_lab binary changed during measurement")

    # Publish only a complete, validated matrix. mkdir also catches a race
    # with a second run using the same output name.
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "environment.json").open("x", encoding="utf-8") as file:
        json.dump(info, file, indent=2, ensure_ascii=False)
        file.write("\n")
    for filename, records in (("raw.csv", rows), ("medians.csv", summary)):
        with (args.output / filename).open("x", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=list(records[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(records)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="release storage_lab(.exe)")
    parser.add_argument("--dir", type=Path, required=True, help="existing directory on test volume")
    parser.add_argument("--output", type=Path, required=True, help="new directory for results")
    parser.add_argument("--storage", default="unknown", help="short volume label, no paths")
    parser.add_argument("--mib", type=int, default=32, choices=(8, 32))
    parser.add_argument("--repeats", type=int, default=4, choices=range(1, 101), metavar="1..100")
    args = parser.parse_args()
    try:
        run(args)
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
