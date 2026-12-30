"""Compare both start orders inside one libtorrent 2.1.3 release build."""

import argparse
import csv
import hashlib
import json
import statistics
from collections import defaultdict
from pathlib import Path

from compare import conditions, measure

OFFSETS = (0, 250, 650)
VERSION = "2.1.3.0"
FIELDS = ("idle_ms", "announce_ms", "hello_ms", "first_request_ms", "send_span_ms",
          "tail_ms", "download_ms", "repeat_bytes", "peak_rss_bytes", "cpu_ms")


def schedule(repeats):
    if repeats < 2 or repeats % 2:
        raise ValueError("use an even number of trials")
    for trial in range(repeats):
        start = trial % len(OFFSETS)
        for delay in OFFSETS[start:] + OFFSETS[:start]:
            for tracker in (False, True):
                control_first = trial % 2 == 0
                for resume_first in (control_first, not control_first):
                    yield trial + 1, delay, tracker, resume_first


def capture(args):
    fingerprint = None
    for trial, delay, tracker, resume_first in schedule(args.repeats):
        try:
            metrics = measure(args.binary, args.work_dir, 1, "full", "Libtorrent", args.mib, idle_ms=delay,
                              resume_first=resume_first, tracker=tracker)
        except Exception as error:
            source = "tracker" if tracker else "explicit"
            order = "resume-first" if resume_first else "peers-first"
            error.add_note(f"lt_start trial={trial} delay_ms={delay} source={source} order={order}")
            raise
        if metrics["libtorrent_version"] != VERSION:
            raise ValueError(f"expected libtorrent {VERSION}")
        if fingerprint is None:
            fingerprint = metrics["fixture_sha256"]
        if metrics["fixture_sha256"] != fingerprint:
            raise ValueError("different fixture in start comparison")
        yield dict(trial=trial, source="tracker" if tracker else "explicit", delay_ms=delay,
                   order="resume-first" if resume_first else "peers-first", **metrics)


def summarize(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["source"], row["delay_ms"], row["order"]].append(row)
    for (source, delay, order), trials in groups.items():
        out = dict(source=source, delay_ms=delay, order=order, samples=len(trials))
        for field in FIELDS:
            if field == "announce_ms" and source == "explicit":
                out[field] = None
            else:
                out[field] = round(statistics.median(r[field] for r in trials), 3)
        yield out


def write_csv(path, rows):
    with path.open("x", newline="", encoding="utf-8") as file:
        for i, row in enumerate(rows):
            if not i:
                writer = csv.DictWriter(file, fieldnames=list(row), lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            file.flush()
            yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--work-dir", type=Path)
    parser.add_argument("--storage", default="unknown")
    parser.add_argument("--mib", type=int, default=32, choices=range(1, 129), metavar="1..128")
    parser.add_argument("--repeats", type=int, default=4, choices=range(2, 101, 2), metavar="2,4,...,100")
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    with args.binary.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    info = conditions(args)
    info.update(jobs=[1], libtorrent=VERSION, binary_sha256=digest, offsets_ms=OFFSETS,
                order="resume-first / peers-first in odd trials, reversed in even trials",
                network="IPv4 TCP loopback, one seed via explicit endpoint or local HTTP tracker")
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "environment.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
    rows = list(write_csv(args.output / "raw.csv", capture(args)))
    medians = args.output / "medians.csv"
    list(write_csv(medians, summarize(rows)))
    print(medians.read_text(encoding="utf-8"), flush=True)


if __name__ == "__main__":
    main()
