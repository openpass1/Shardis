"""Exercise the platform counters with a child paused at known checkpoints."""

import subprocess
import sys
import unittest

from process_usage import sample


CHILD = """
import mmap
import time

def checkpoint():
    print(time.process_time(), flush=True)
    input()

checkpoint()
with mmap.mmap(-1, 24 * 1024 * 1024) as pages:
    for offset in range(0, len(pages), mmap.PAGESIZE):
        pages[offset] = 1
    until = time.process_time() + 0.15
    while time.process_time() < until:
        pass
    checkpoint()
checkpoint()
"""


class ProcessUsageTests(unittest.TestCase):
    def test_cpu_and_working_set(self):
        with subprocess.Popen(
            [sys.executable, "-B", "-c", CHILD],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as child:
            try:
                snapshots = []
                for _ in range(3):
                    cpu = float(child.stdout.readline())
                    usage = sample(child.pid)
                    self.assertAlmostEqual(usage.cpu_seconds, cpu, delta=0.05)
                    self.assertGreater(usage.rss_bytes, 0)
                    self.assertGreaterEqual(usage.peak_rss_bytes, usage.rss_bytes)
                    snapshots.append(usage)
                    print(file=child.stdin, flush=True)
                self.assertEqual(child.wait(timeout=10), 0)
            finally:
                if child.poll() is None:
                    child.kill()

            before, allocated, released = snapshots
            self.assertGreater(allocated.cpu_seconds - before.cpu_seconds, 0.1)
            # Allow for differences in page accounting and the interpreter's heap.
            margin = 12 * 1024 * 1024
            self.assertGreater(allocated.rss_bytes, before.rss_bytes + margin)
            self.assertGreater(allocated.rss_bytes, released.rss_bytes + margin)
            # Linux VmHWM can differ by a few pages after an unmap.
            self.assertGreater(released.peak_rss_bytes, released.rss_bytes + margin)
            with self.assertRaisesRegex(RuntimeError, f"PID {child.pid}"):
                sample(child.pid)

    def test_invalid_pid_cannot_wrap_to_a_real_process(self):
        for pid in (0, -1, 2**32 + 1):
            with self.assertRaises(ValueError):
                sample(pid)


if __name__ == "__main__":
    unittest.main()
