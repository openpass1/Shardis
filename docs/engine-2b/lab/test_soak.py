"""Exercise the soak protocol using virtual time and one brief handle-count probe."""

import csv
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import soak
from process_usage import ProcessUsage


def cycle(n, elapsed=None):
    elapsed = n * 6000 if elapsed is None else elapsed
    return f"{n},{elapsed},{n},{n * 5},{n // 10},{(n // 10) * 10}\r\n".encode("ascii")


class ProtocolTests(unittest.TestCase):
    def test_partial_writes_are_consumed_once_and_truncation_is_detected(self):
        source = Path(self.enterContext(tempfile.TemporaryDirectory())) / "progress.csv"
        progress = io.StringIO()
        report = soak.Report(progress, io.StringIO(), 60)
        report.poll_progress(source, False)
        with self.assertRaisesRegex(soak.ProtocolError, "missing"):
            report.poll_progress(source, True)
        header = (soak.HEADER + "\r\n").encode("ascii")
        for data in (header[:5], header[5:] + cycle(1)[:-1]):
            with source.open("ab") as file:
                file.write(data)
            report.poll_progress(source, False)
            self.assertEqual(report.summary["cycles"], 0)
        with source.open("ab") as file:
            file.write(b"\n" + cycle(2) + cycle(3)[:3])
        report.poll_progress(source, False)
        report.poll_progress(source, False)
        self.assertEqual(report.summary["cycles"], 2)
        self.assertEqual(len(progress.getvalue().splitlines()), 3)
        with self.assertRaisesRegex(soak.ProtocolError, "incomplete"):
            report.poll_progress(source, True)
        source.write_bytes(header)
        with self.assertRaisesRegex(soak.ProtocolError, "truncated"):
            report.poll_progress(source, False)

    def test_rejects_missing_repeated_late_or_inconsistent_cycles(self):
        report = soak.Report(io.StringIO(), io.StringIO(), 60)
        for n in range(1, 10):
            report.record_cycle(cycle(n).strip())
        for row in [
            cycle(9), cycle(11), cycle(10, 54000), cycle(10, 53999), cycle(10, 174001),
            b"10,60000,10,50,1", b"10,60000,10,50,1,wrong",
            b"10,60000,9,50,1,10", b"10,60000,10,49,1,10",
            b"10,60000,10,50,0,10", b"10,60000,10,50,1,9",
        ]:
            with self.subTest(row=row), self.assertRaises(soak.ProtocolError):
                report.record_cycle(row.strip())
        self.assertEqual(report.summary["cycles"], 9)

    def test_real_child_reports_additional_open_handles(self):
        script = """
import os
print("ready", flush=True)
input()
files = [open(os.devnull, "rb") for _ in range(16)]
print("open", flush=True)
input()
for file in files:
    file.close()
"""
        with subprocess.Popen([sys.executable, "-B", "-c", script], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, text=True) as proc:
            try:
                self.assertEqual(proc.stdout.readline().strip(), "ready")
                baseline = soak.handle_count(proc.pid)
                self.assertGreater(baseline, 0)
                print(file=proc.stdin, flush=True)
                self.assertEqual(proc.stdout.readline().strip(), "open")
                self.assertGreaterEqual(soak.handle_count(proc.pid), baseline + 16)
                print(file=proc.stdin, flush=True)
                self.assertEqual(proc.wait(timeout=10), 0)
            finally:
                if proc.poll() is None:
                    proc.kill()

    def test_approximate_os_peak_can_drop_between_samples(self):
        samples = io.StringIO()
        report = soak.Report(io.StringIO(), samples, 60)
        readings = [ProcessUsage(1, 1024, 1000), ProcessUsage(2, 950, 900)]
        with patch.object(soak.process_usage, "sample", side_effect=readings), \
                patch.object(soak, "handle_count", return_value=5):
            report.sample(1, 1000)
            report.sample(1, 3000)
        self.assertEqual(report.summary["peak_rss_bytes"], 1024)
        self.assertEqual(report.summary["final_rss_bytes"], 900)
        self.assertEqual(list(csv.DictReader(samples.getvalue().splitlines()))[-1]["peak_rss_bytes"], "950")


class MonitorTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.args = SimpleNamespace(seconds=60, binary=root / "private test.exe", output=root / "out")
        self.args.binary.write_bytes(b"fixture")
        self.now = 0
        self.returncode = None
        self.exit_after_ack = 0
        self.finish_at = 60
        self.calls = []
        self.pid = 12
        self.enterContext(patch.object(soak, "revision", return_value=None))
        self.enterContext(patch.object(soak.subprocess, "Popen", side_effect=self.launch))
        self.enterContext(patch.object(soak.process_usage, "sample", side_effect=self.sample))
        self.enterContext(patch.object(soak, "handle_count", return_value=19))
        self.enterContext(patch.object(soak, "time", SimpleNamespace(
            perf_counter=lambda: self.now, sleep=self.advance,
        )))

    def launch(self, cmd, env):
        self.assertFalse(hasattr(self, "home"), "only one test process allowed")
        self.assertEqual(cmd[1:], ["--exact", soak.TEST, "--ignored", "--nocapture", "--test-threads=1"])
        self.assertEqual(env["SHARDIS_SOAK_SECONDS"], "60")
        self.home = Path(env["SHARDIS_SOAK_HOME"])
        self.assertEqual(list(self.home.iterdir()), [])
        (self.home / "progress.csv").write_bytes((soak.HEADER + "\n").encode())
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def poll(self):
        return self.returncode

    def kill(self):
        self.returncode = -1

    def wait(self, timeout=None):
        if self.returncode is None:
            self.assertTrue((self.home / "ack").exists())
            self.assertTrue(self.calls[-1][1], "must sample at done before ack")
            self.returncode = self.exit_after_ack
        return self.returncode

    def advance(self, seconds):
        self.now += seconds
        if self.finish_at is None:
            return
        if not self.now % 6:
            with (self.home / "progress.csv").open("ab") as file:
                file.write(cycle(int(self.now // 6)))
        if self.now == self.finish_at:
            (self.home / "done").touch()

    def sample(self, pid):
        self.assertEqual(pid, self.pid)
        self.assertFalse((self.home / "ack").exists())
        self.calls.append((self.now, (self.home / "done").is_file()))
        return ProcessUsage(self.now / 2, 1024, 800)

    def report(self, name):
        return (self.args.output / name).read_text(encoding="utf-8")

    def test_full_protocol_and_report_with_final_live_sample(self):
        result = soak.run(self.args)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["exit_code"], 0)
        self.assertEqual(result["cycles"], 10)
        self.assertEqual(result["restarts"], 1)
        self.assertEqual(result["corrupt_rejections"], 10)
        self.assertEqual(result["cpu_seconds"], 30)
        self.assertEqual(result["max_handles"], 19)
        self.assertFalse(self.home.exists())
        self.assertEqual(len(self.report("progress.csv").splitlines()), 11)
        rows = list(csv.DictReader(self.report("samples.csv").splitlines()))
        self.assertEqual(len(rows), 31)
        self.assertEqual(rows[-1]["elapsed_ms"], "60000")
        self.assertEqual(rows[-1]["cycle"], "10")
        self.assertNotIn("private test", self.report("environment.json"))
        with self.assertRaises(FileExistsError):
            soak.run(self.args)

    def test_no_matching_test_is_not_success(self):
        self.returncode = 0
        with patch.object(soak.compare, "build", return_value=self.args.binary) as build:
            self.args.binary = None
            with self.assertRaisesRegex(soak.ProtocolError, "before ack"):
                soak.run(self.args)
            build.assert_called_once_with()
        self.assertEqual(json.loads(self.report("summary.json"))["status"], "failed")

    def test_stalled_process_is_terminated_and_partial_samples_remain(self):
        self.finish_at = None
        with self.assertRaisesRegex(soak.ProtocolError, "timed out"):
            soak.run(self.args)
        self.assertLess(self.now, 121)
        summary = json.loads(self.report("summary.json"))
        self.assertEqual(summary["exit_code"], -1)
        self.assertGreater(summary["samples"], 0)
        self.assertEqual(summary["cycles"], 0)

    def test_done_cannot_hide_a_short_run(self):
        self.finish_at = 54
        with self.assertRaisesRegex(soak.ProtocolError, "minimum duration"):
            soak.run(self.args)
        self.assertEqual(json.loads(self.report("summary.json"))["cycles"], 9)

    def test_nonzero_exit_after_done_fails_even_with_a_complete_report(self):
        self.exit_after_ack = 101
        with self.assertRaisesRegex(soak.ProtocolError, "after ack"):
            soak.run(self.args)
        result = json.loads(self.report("summary.json"))
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["cycles"], 10)
        self.assertEqual(result["exit_code"], 101)


if __name__ == "__main__":
    unittest.main()
