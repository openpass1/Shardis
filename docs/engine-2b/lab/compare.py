"""Measure three queue adapters or a libtorrent pair, one release process per row."""

import argparse
import csv
import hashlib
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import tempfile
import time
import tomllib
from collections import defaultdict
from contextlib import nullcontext
from pathlib import Path

from fixture_peer import PIECE, FixturePeer
from loopback_tracker import LoopbackTracker
from process_usage import sample

ROOT = Path(__file__).resolve().parents[3]
ENGINES = ("Shardis", "Rqbit", "Libtorrent")
LT_BASELINE = "2.0.16.0"
TEST = "engine::tests::comparison::measure_engine"
MIB = 1024 * 1024
FINISH_PHASES = (
    "initial_finish_ready_us", "initial_finish_submit_us", "initial_finish_dispatch_us",
    "initial_finish_recheck_us", "initial_finish_pickup_us", "initial_finish_report_us",
)
PHASES = (
    *FINISH_PHASES,
    "initial_start_ms", "initial_polls", "initial_tick_ms", "initial_queue_us", "initial_finish_us",
    "initial_finish_worker_us", "initial_peak_requests", "hello_ms", "first_request_ms", "all_request_ms", "send_span_ms",
    "tail_ms", "have_frames", "wall_ms",
    "initial_usn_attempts", "initial_usn_valid", "initial_usn_us", "initial_usn_max_us",
    "initial_sync_us", "usn_share_pct", "other_finish_us",
)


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


def paired_clients(baseline, candidate, manifest):
    version = json.loads(manifest.read_text(encoding="utf-8"))["version"] + ".0"
    if version == LT_BASELINE:
        raise ValueError("the candidate manifest still names the baseline")
    clients = {LT_BASELINE: baseline.resolve(strict=True), version: candidate.resolve(strict=True)}
    return clients, executable_hashes(clients)


def executable_hashes(clients):
    digests = {}
    for label, path in clients.items():
        with path.open("rb") as binary:
            digests[label] = hashlib.file_digest(binary, "sha256").hexdigest()
    if len(set(digests.values())) != 2:
        raise ValueError("baseline and candidate binaries are identical")
    return digests


def conditions(args):
    def command(*cmd):
        return subprocess.check_output(cmd, cwd=ROOT, text=True).strip()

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


def schedule(repeats, engines=ENGINES):
    # Three rotations balance each engine's position. The next three
    # reverse each order so six trials also balance ordered pairs. For
    # two binaries plain rotation already gives A/B, B/A, A/B, B/A.
    for trial in range(repeats):
        index = trial % len(engines)
        order = engines[index:] + engines[:index]
        if len(engines) == 3 and trial // 3 % 2:
            order = order[::-1]
        for jobs in (1, 5):
            for mode in ("full", "resume", "changed"):
                for engine in order:
                    yield trial + 1, jobs, mode, engine


def wait_signal(process, marker, seconds):
    deadline = time.monotonic() + seconds
    while not marker.exists():
        if process.poll() is not None:
            raise RuntimeError(f"client exited before {marker.name} (code {process.returncode})")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"client did not signal {marker.name}")
        time.sleep(0.005)


def client(executable, root, idle_ms):
    cmd = [executable, "--exact", TEST, "--ignored", "--nocapture"]
    env = {k: v for k, v in os.environ.items() if not k.lower().endswith("_proxy")}
    env.update(SHARDIS_LAB_CASE=str(root), NO_PROXY="*", no_proxy="*")
    with subprocess.Popen(cmd, env=env) as proc:
        try:
            wait_signal(proc, root / "ready", 45)
            ready = time.perf_counter()
            if idle_ms:
                time.sleep(idle_ms / 1000)
            before = sample(proc.pid)
            begin = time.perf_counter()
            (root / "go").touch(exist_ok=False)
            wait_signal(proc, root / "done", 135)
            done = time.perf_counter()
            wall = done - begin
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
        "idle_ms": (begin - ready) * 1000,
        "wall_ms": wall * 1000,
        "cpu_ms": cpu * 1000,
        "cpu_pct": 100 * cpu / wall,
        "initial_rss_bytes": before.rss_bytes,
        "peak_rss_bytes": max(before.peak_rss_bytes, after.peak_rss_bytes),
    }, begin, done


def finish_breakdown(usage):
    """Split each sample before aggregating. Calls with no valid USN are not timed."""
    if usage.get("initial_usn_attempts") is None:
        return dict(usn_share_pct=None, other_finish_us=None)
    # Old captures ran the whole operation on the queue thread. With
    # asynchronous completion the counters belong to the sum of worker spans.
    total = usage.get("initial_finish_worker_us", usage["initial_finish_us"])
    usn = usage["initial_usn_us"]
    if not (0 <= usage["initial_usn_valid"] <= usage["initial_usn_attempts"]
            and 0 <= usage["initial_usn_max_us"] <= usn <= total
            and 0 <= usage["initial_sync_us"] <= total - usn):
        raise ValueError("inconsistent Windows file completion timers")
    return dict(usn_share_pct=100 * usn / total if total else 0,
                other_finish_us=total - usn - usage["initial_sync_us"])


def measure(executable, work_dir, jobs, mode, engine, mib, idle_ms=0, *, resume_first=None, tracker=False,
            wake=False):
    if tracker and resume_first is None:
        raise ValueError("tracker requires a start probe")
    if resume_first is not None and (engine != "Libtorrent" or mode != "full" or type(resume_first) is not bool):
        raise ValueError("start probe requires a full libtorrent transfer")
    with tempfile.TemporaryDirectory(dir=work_dir, prefix="shardis-bench-") as temp:
        root = Path(temp).resolve()
        with (LoopbackTracker() if tracker else nullcontext()) as discovery, FixturePeer(root, jobs, mib, mode) as seed:
            if tracker:
                discovery.configure(seed.port, seed.info_hashes)
            case = dict(jobs=jobs, mib=mib, mode=mode, engine=engine, port=0 if tracker else seed.port)
            if wake:
                case["wake"] = True
            if resume_first is not None:
                case["start_probe"] = dict(resume_first=resume_first, tracker_port=discovery.port if tracker else 0)
            (root / "case.json").write_text(json.dumps(case), encoding="utf-8")
            usage, begin, done = client(executable, root, idle_ms)
        traffic = seed.verify(root / "files")
        clocks = seed.phases(begin, done)
        if resume_first is not None:
            clocks.update(discovery.phases(begin, done) if tracker else
                          dict(announce_ms=None, all_announce_ms=None, announce_count=0))
            if tracker and clocks["announce_ms"] > clocks["hello_ms"]:
                raise ValueError("peer reached before local discovery")
        if mode == "full":
            span = clocks["first_request_ms"] + clocks["send_span_ms"] + clocks["tail_ms"]
            if (not 0 <= clocks["hello_ms"] <= clocks["first_request_ms"] <= clocks["all_request_ms"]
                    or abs(span - usage["wall_ms"]) > 0.001):
                raise ValueError("inconsistent peer phase clocks")
    useful = jobs * mib * MIB
    if traffic["payload_bytes"] != useful + traffic["repeat_bytes"]:
        raise ValueError("inconsistent wire byte counts")
    if mode == "changed" and traffic["repeat_bytes"] < jobs * PIECE:
        raise ValueError("changed pieces were not downloaded again")
    return {
        "jobs": jobs, "mode": mode, "engine": engine, "useful_bytes": useful,
        "goodput_mbps": useful * 8 / (1000 * usage["download_ms"]) if mode == "full" else None,
        **traffic, **usage, **clocks, **finish_breakdown(usage),
    }


def summarize(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["jobs"], row["mode"], row["engine"]].append(row)
    for (jobs, mode, engine), trials in groups.items():
        out = dict(jobs=jobs, mode=mode, engine=engine, samples=len(trials))
        for field in ("goodput_mbps", "peak_rss_bytes", "cpu_ms", "cpu_pct", "repeat_bytes", "protocol_bytes",
                      "stop_ms", "release_checked_ms", "resume_first_ms", "resume_all_ms", "resume_complete_ms"):
            out[field] = None if trials[0][field] is None else round(
                statistics.median(t[field] for t in trials), 3
            )
        for field in PHASES:
            values = [t.get(field) for t in trials]
            if any(v is not None for v in values) and None in values:
                raise ValueError(f"incomplete {field} in measurement group")
            out[field] = None if values[0] is None else round(statistics.median(values), 3)
        yield out


def probe_start(output, clients, work_dir, mib, expected):
    """Shift the start of a single job relative to session creation, outside the timer."""
    offsets = (0, 250, 650)
    trials = []
    # Rotate engine order and offsets independently of the ordinary measurements.
    with (output / "start-probe.csv").open("x", newline="", encoding="utf-8") as file:
        for i in range(3):
            for delay in offsets[i:] + offsets[:i]:
                for label in ENGINES[i:] + ENGINES[:i]:
                    data = measure(clients[label], work_dir, 1, "full", label, mib, idle_ms=delay)
                    if data["fixture_sha256"] != expected:
                        raise ValueError("different fixture in start probe")
                    row = {"trial": i + 1, "delay_ms": delay, **data}
                    if not trials:
                        writer = csv.DictWriter(file, fieldnames=list(row), lineterminator="\n")
                        writer.writeheader()
                    trials.append(row)
                    writer.writerow(row)
                    file.flush()
    print("engine,delay_ms,idle_ms,hello_ms,first_request_ms,send_span_ms,tail_ms,download_ms")
    for label in ENGINES:
        for delay in offsets:
            group = [r for r in trials if r["engine"] == label and r["delay_ms"] == delay]
            fields = ("idle_ms", "hello_ms", "first_request_ms", "send_span_ms", "tail_ms", "download_ms")
            values = [round(statistics.median(r[k] for r in group), 3) for k in fields]
            print(label, delay, *values, sep=",", flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--output", type=Path, help="new directory for results")
    action.add_argument("--build-only", type=Path, help="save a release test executable and exit")
    parser.add_argument("--lt-baseline", type=Path, help="release test executable linked to libtorrent 2.0.16")
    parser.add_argument("--lt-candidate", type=Path, help="release test executable linked to the Windows port")
    parser.add_argument("--desktop-pair", nargs=2, type=Path, metavar=("BEFORE", "AFTER"),
                        help="compare two releases with a fixed adapter")
    parser.add_argument("--adapter", choices=ENGINES)
    parser.add_argument("--finish-probe", type=Path, metavar="EXE",
                        help="alternate polling and notification wakeups on one Shardis release client")
    parser.add_argument("--mib", type=int, default=32, choices=range(1, 52), metavar="1..51")
    parser.add_argument("--repeats", type=int, choices=range(1, 101), metavar="1..100")
    parser.add_argument("--work-dir", type=Path, help="existing directory on the volume to test")
    parser.add_argument("--storage", default="unknown", help="label only; no device detection")
    parser.add_argument("--start-probe", action="store_true", help="also measure delayed starts of one job")
    args = parser.parse_args(argv)
    lt_pair = args.lt_baseline is not None
    if lt_pair != (args.lt_candidate is not None) or (lt_pair and args.build_only):
        parser.error("use --lt-baseline and --lt-candidate together with --output")
    if args.finish_probe:
        if args.desktop_pair or args.adapter or lt_pair or args.build_only:
            parser.error("use --finish-probe with --output and no other adapter or build options")
        args.adapter = "Shardis"
        args.desktop_pair = (args.finish_probe, args.finish_probe)
    desktop = args.desktop_pair is not None
    if desktop != (args.adapter is not None) or (desktop and (lt_pair or args.build_only)):
        parser.error("use --desktop-pair and --adapter together with --output only")
    paired = lt_pair or desktop
    if args.start_probe and (paired or args.build_only):
        parser.error("--start-probe requires a three-engine comparison")
    if args.build_only:
        executable = Path(build())
        with executable.open("rb") as src, args.build_only.open("xb") as dst:
            shutil.copyfileobj(src, dst)
        shutil.copymode(executable, args.build_only)
        return
    args.repeats = args.repeats or (4 if paired else 3)
    if paired and args.repeats % 2:
        parser.error("use an even --repeats count to balance A/B and B/A")
    info = conditions(args)
    info["start_probe"] = args.start_probe
    if paired:
        info["order"] = "alternating A/B and B/A, baseline first in odd trials"
    if desktop:
        clients = dict(zip(("before", "after"), args.desktop_pair, strict=True))
        clients = {key: path.resolve(strict=True) for key, path in clients.items()}
        info["adapter"] = args.adapter
        if args.finish_probe:
            info["order"] = "alternating poll/wake and wake/poll, 5 ms fallback, full transfers only"
            with args.finish_probe.open("rb") as binary:
                info["finish_executable_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
        else:
            info["desktop_executable_sha256"] = executable_hashes(clients)
    elif lt_pair:
        clients, digests = paired_clients(
            args.lt_baseline, args.lt_candidate, ROOT / "native/ports/libtorrent/vcpkg.json"
        )
        info["libtorrent_executable_sha256"] = digests
    else:
        executable = build()
        clients = dict.fromkeys(ENGINES, executable)
        prefix = Path(os.environ.get("LT_PREFIX", "/usr"))
        header = (prefix / "include/libtorrent/version.hpp").read_text(encoding="utf-8")
        info["libtorrent_headers"] = re.search(r'#define LIBTORRENT_VERSION "([^"]+)"', header)[1]
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "environment.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
    rows = []
    fixtures = {}
    with (args.output / "raw.csv").open("x", newline="", encoding="utf-8") as raw:
        cases = schedule(args.repeats, tuple(clients))
        if args.finish_probe:
            cases = (row for row in cases if row[2] == "full")
        for index, (trial, jobs, mode, label) in enumerate(cases, 1):
            print(f"Case {index}, trial {trial}, {jobs} job(s), {mode}, {label}", flush=True)
            engine = args.adapter or ("Libtorrent" if lt_pair else label)
            if args.finish_probe:
                wake = label == "after"
                metrics = measure(clients[label], args.work_dir, jobs, mode, engine, args.mib, wake=wake)
                label = "wake" if wake else "poll"
            else:
                metrics = measure(clients[label], args.work_dir, jobs, mode, engine, args.mib)
            if desktop:
                if rows and metrics["libtorrent_version"] != rows[0]["libtorrent_version"]:
                    raise ValueError("use the same native dependency in both desktop builds")
                metrics["engine"] = f"{engine} {label}"
                for name in ("initial_finish_worker_us", *FINISH_PHASES):
                    metrics.setdefault(name, None)
            elif lt_pair:
                actual = metrics.get("libtorrent_version")
                if actual != label:
                    raise ValueError(f"libtorrent reported {actual!r}, expected {label}")
                metrics["engine"] = f"Libtorrent {actual}"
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
    if args.start_probe:
        probe_start(args.output, clients, args.work_dir, args.mib, fixtures[1])


if __name__ == "__main__":
    main()
