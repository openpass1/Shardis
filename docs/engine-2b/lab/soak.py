"""Monitor one long-running Shardis integrity test in an isolated profile."""

import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import compare
import process_usage
from storage_io import fingerprint, revision

TEST = "engine::shardis::concurrent::soak::long_running_integrity"
HEADER = "cycle,elapsed_ms,repairs,verified_uploads,restarts,corrupt_rejections"
PERIOD = 2
GRACE = 120


class ProtocolError(RuntimeError):
    """Only controller-generated messages without host paths enter the report."""


if sys.platform == "win32":
    import ctypes as ct
    from ctypes.wintypes import BOOL, DWORD, HANDLE

    _kernel = ct.WinDLL("kernel32", use_last_error=True)
    _kernel.OpenProcess.argtypes = [DWORD, BOOL, DWORD]
    _kernel.OpenProcess.restype = HANDLE
    _kernel.GetProcessHandleCount.argtypes = [HANDLE, ct.POINTER(DWORD)]
    _kernel.GetProcessHandleCount.restype = BOOL
    _kernel.CloseHandle.argtypes = [HANDLE]
    _kernel.CloseHandle.restype = BOOL


def handle_count(pid):
    if sys.platform == "linux":
        with os.scandir(f"/proc/{pid}/fd") as files:
            return sum(1 for _ in files)
    if sys.platform != "win32":
        raise RuntimeError("unsupported platform")
    handle = _kernel.OpenProcess(0x0400, False, pid)  # PROCESS_QUERY_INFORMATION
    if not handle:
        raise ct.WinError(ct.get_last_error())
    try:
        count = DWORD()
        if not _kernel.GetProcessHandleCount(handle, ct.byref(count)):
            raise ct.WinError(ct.get_last_error())
        return count.value
    finally:
        if not _kernel.CloseHandle(handle):
            raise ct.WinError(ct.get_last_error())


class Report:
    def __init__(self, progress, samples, seconds):
        self.progress = progress
        self.progress.write(HEADER + "\n")
        self.progress.flush()
        self.offset = 0
        self.samples = samples
        self.writer = csv.writer(samples, lineterminator="\n")
        self.writer.writerow(("elapsed_ms", "cycle", "cpu_seconds", "peak_rss_bytes",
                              "rss_bytes", "handles"))
        self.samples.flush()
        self.summary = dict(
            status="running", requested_seconds=seconds, exit_code=None, samples=0,
            cycles=0, elapsed_ms=0, repairs=0, verified_uploads=0, restarts=0, corrupt_rejections=0,
            counters={
                "elapsed_ms": "Rust elapsed time after the last completed cycle.",
                "repairs": "One repair per cycle.",
                "verified_uploads": "Five verified uploads per cycle, excluding restart probes.",
                "restarts": "One clean queue restart every ten cycles in the same process.",
                "corrupt_rejections": "Two corrupt source replies rejected per job, five extra jobs per restart.",
                "cpu_seconds": "Cumulative kernel + user CPU of all threads since process start.",
                "rss_bytes": "Resident working set. Samples keep raw OS readings. The summary "
                             "takes the maximum reported peak or current RSS up to ack.",
                "handles": "Open Linux file descriptors or Windows process handles.",
                "samples": "Controller elapsed_ms since launch, cycle is last completed Rust cycle.",
            },
        )

    def poll_progress(self, path, done):
        if not path.exists():
            if self.offset or done:
                raise ProtocolError("missing progress.csv")
            return
        with path.open("rb") as source:
            if os.fstat(source.fileno()).st_size < self.offset:
                raise ProtocolError("progress.csv was truncated")
            source.seek(self.offset)
            while line := source.readline(257):
                if len(line) > 256:
                    raise ProtocolError("oversized progress row")
                if not line.endswith(b"\n"):
                    if done:
                        raise ProtocolError("incomplete final progress row")
                    break  # Re-read from the last complete line on the next poll.
                data = line[:-1].removesuffix(b"\r")
                if not self.offset:
                    if data != HEADER.encode("ascii"):
                        raise ProtocolError("wrong progress header")
                else:
                    self.record_cycle(data)
                self.offset = source.tell()

    def record_cycle(self, data):
        fields = data.split(b",")
        if len(fields) != 6 or not all(field.isdigit() for field in fields):
            raise ProtocolError("invalid progress row")
        n, elapsed, repairs, uploads, restarts, rejected = map(int, fields)
        s = self.summary
        if n != s["cycles"] + 1 or not 0 < elapsed - s["elapsed_ms"] <= GRACE * 1000:
            raise ProtocolError("missing cycle or invalid cycle duration")
        if (repairs, uploads, restarts, rejected) != (n, 5 * n, n // 10, 10 * (n // 10)):
            raise ProtocolError(f"inconsistent integrity counters at cycle {n}")
        s.update(cycles=n, elapsed_ms=elapsed, repairs=repairs, verified_uploads=uploads,
                 restarts=restarts, corrupt_rejections=rejected)
        self.progress.write(data.decode("ascii") + "\n")
        self.progress.flush()

    def sample(self, pid, elapsed_ms):
        usage = process_usage.sample(pid)
        handles = handle_count(pid)
        s = self.summary
        if usage.cpu_seconds < s.get("cpu_seconds", 0) or not handles:
            raise ProtocolError("invalid process counters")
        self.writer.writerow((elapsed_ms, s["cycles"], usage.cpu_seconds, usage.peak_rss_bytes,
                              usage.rss_bytes, handles))
        self.samples.flush()
        s.setdefault("initial_rss_bytes", usage.rss_bytes)
        s.setdefault("initial_handles", handles)
        s.update(samples=s["samples"] + 1, cpu_seconds=usage.cpu_seconds,
                 final_rss_bytes=usage.rss_bytes, final_handles=handles,
                 peak_rss_bytes=max(s.get("peak_rss_bytes", 0), usage.peak_rss_bytes,
                                    usage.rss_bytes),
                 max_handles=max(s.get("max_handles", 0), handles))


def monitor(proc, home, report, started):
    s = report.summary
    seconds = s["requested_seconds"]
    last_progress = started
    next_sample = started + 0.25
    while True:
        # Observe done before the final read so a concurrent append cannot
        # be mistaken for an incomplete last cycle.
        done = (home / "done").is_file()
        previous = s["cycles"]
        report.poll_progress(home / "progress.csv", done)
        now = time.perf_counter()
        elapsed = now - started
        if proc.poll() is not None:
            raise ProtocolError(f"test exited before ack (code {proc.returncode})")
        if elapsed > seconds + GRACE or now - last_progress > GRACE:
            raise ProtocolError("test timed out or no completed cycle for 120 seconds")
        if s["elapsed_ms"] > int(elapsed * 1000) + 1:
            raise ProtocolError("Rust elapsed time exceeds process lifetime")
        if s["cycles"] != previous:
            last_progress = now
        if done or now >= next_sample:
            report.sample(proc.pid, int(elapsed * 1000))
            next_sample = now + PERIOD
        if done:
            if s["cycles"] < 10 or s["elapsed_ms"] < seconds * 1000 or elapsed < seconds:
                raise ProtocolError("test finished before the minimum duration or restart")
            (home / "ack").touch(exist_ok=False)
            try:
                code = proc.wait(timeout=15)
            except subprocess.TimeoutExpired as error:
                raise ProtocolError("test did not exit after ack") from error
            if code:
                raise ProtocolError(f"test failed after ack (code {code})")
            return
        time.sleep(0.25)


def write_json(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def run(args):
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    with (out / "progress.csv").open("x", encoding="ascii", newline="") as progress, \
            (out / "samples.csv").open("x", encoding="ascii", newline="") as samples:
        report = Report(progress, samples, args.seconds)
        summary = report.summary
        write_json(out / "summary.json", summary)
        try:
            binary = Path(args.binary or compare.build()).resolve()
            write_json(out / "environment.json", {
                "os": f"{platform.system()} {platform.release()} {platform.machine()}",
                "python": platform.python_version(), "logical_cpus": os.cpu_count(),
                "commit": revision(), "binary_sha256": fingerprint(binary),
                "build": "prebuilt" if args.binary else "release with engine-lab",
                "test": TEST, "seconds": args.seconds, "sample_period_s": PERIOD,
                "cycle_timeout_s": GRACE, "network": "loopback", "profile": "temporary",
            })
            cmd = [str(binary), "--exact", TEST, "--ignored", "--nocapture", "--test-threads=1"]
            with tempfile.TemporaryDirectory(prefix="shardis-soak-") as tmp:
                home = Path(tmp).resolve()
                env = {**os.environ, "SHARDIS_SOAK_HOME": str(home),
                       "SHARDIS_SOAK_SECONDS": str(args.seconds)}
                # Use the high-resolution monotonic clock on Windows too.
                started = time.perf_counter()
                with subprocess.Popen(cmd, env=env) as proc:
                    try:
                        monitor(proc, home, report, started)
                    finally:
                        if proc.poll() is None:
                            proc.kill()
                        summary["exit_code"] = proc.wait()
            summary["status"] = "passed"
        except BaseException as error:
            # OS and build errors can embed private paths in their messages.
            summary.update(status="failed", error=str(error) if isinstance(error, ProtocolError)
                           else type(error).__name__)
            raise
        finally:
            write_json(out / "summary.json", summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=600, metavar="60..86400")
    parser.add_argument("--output", type=Path, required=True, help="new report directory")
    parser.add_argument("--binary", type=Path, help="prebuilt engine-lab lib test executable")
    args = parser.parse_args()
    if not 60 <= args.seconds <= 86400:
        parser.error("--seconds must be between 60 and 86400")
    summary = run(args)
    print(f"Passed {summary['cycles']} cycles, {summary['restarts']} restarts")


if __name__ == "__main__":
    main()
