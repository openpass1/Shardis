"""Storage lab protocol, bounded cases and report integrity without a real benchmark."""

import csv
import hashlib
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import storage_io as lab


def line(jobs=1, delay=0, mode="plain", mib=8, wall=10000, **changes):
    total = jobs * (mib * 1048576 + 12345)
    count = jobs * (mib * 4 + 1)
    fields = dict(
        mode=mode, jobs=jobs, mib=mib, delay_us=delay, piece_bytes=262144,
        total_bytes=total, wall_us=wall, reads=count, eof_reads=count, read_bytes=total,
        writes=jobs * (mib * 64 + 1) if mode == "plain" else count, write_bytes=total,
        nonseq_writes=0, peer_bytes=total, extra_bytes=0,
    )
    fields.update(changes)
    return ("writes " + " ".join(f"{k}={v}" for k, v in fields.items()) + "\r\n").encode()


def child(command, timeout):
    args = dict(zip(command[1::2], command[2::2], strict=True))
    return line(int(args["--jobs"]), int(args["--delay-us"]), args["--writes"], int(args["--mib"]))


class StorageTests(unittest.TestCase):
    def test_synthetic_write_cost_excludes_reads_and_artificial_delay(self):
        row = dict(write_bytes=1048576, writes=64, nonseq_writes=2, delay_us=1000, read_bytes=20)
        self.assertAlmostEqual(lab.write_model_ms(row, **lab.MODELS["hdd"]), 29.066667)
        self.assertAlmostEqual(lab.write_model_ms(row, **lab.MODELS["ssd"]), 5.2)
        row.update(nonseq_writes=0, delay_us=0, read_bytes=0)
        self.assertAlmostEqual(lab.write_model_ms(row, **lab.MODELS["hdd"]), 13.066667)

    def test_rejects_bad_protocol_and_inconsistent_totals(self):
        valid = line()
        self.assertEqual(lab.parse_result(valid, 1, 0, "plain", 8)["writes"], 513)
        bad = [
            b"", valid + valid, valid + b"\n", valid.replace(b" writes=513", b""),
            valid.replace(b"wall_us=", b"wall_us=1 wall_us="), line(unexpected=4),
            line(5), line(delay=1000), line(mode="joined"), line(mib=32), line(piece_bytes=1),
            line(total_bytes=1), line(wall=0), line(wall="nan"), line(nonseq_writes=-1),
            line(writes=512), line(nonseq_writes=514), line(reads=32), line(eof_reads=34),
            line(read_bytes=3), line(write_bytes=4), line(peer_bytes=5), line(extra_bytes=1),
        ]
        for result in bad:
            with self.subTest(result=result), self.assertRaises(ValueError):
                lab.parse_result(result, 1, 0, "plain", 8)
        for writes in (32, 514):
            with self.assertRaises(ValueError):
                lab.parse_result(line(mode="joined", writes=writes), 1, 0, "joined", 8)

    def test_alternation_and_complete_paired_medians(self):
        rows = []
        for trial, jobs, delay, mode in lab.schedule(4):
            stdout = line(jobs, delay, mode, wall=(1, 7, 5, 800)[trial - 1])
            rows.append(dict(trial=trial, **lab.parse_result(stdout, jobs, delay, mode, 8)))
        self.assertEqual(len(rows), 32)
        for jobs in (1, 5):
            for delay in (0, 1000):
                order = [r["mode"] for r in rows if r["jobs"] == jobs and r["delay_us"] == delay]
                self.assertEqual(order, ["plain", "joined", "joined", "plain"] * 2)
        summary = lab.summarize(rows, 4)
        self.assertEqual(len(summary), 8)
        for row in summary:
            self.assertEqual((row["samples"], row["wall_us"]), (4, 6))
        for incomplete in (rows[:-1], [rows[1], *rows[1:]], rows + rows[:1]):
            with self.assertRaises(ValueError):
                lab.summarize(incomplete, 4)

    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(tmp) / "Приватная папка"
        root.mkdir()
        self.args = SimpleNamespace(
            binary=root / "storage_lab.exe", dir=root, output=root / "report",
            repeats=2, mib=32, storage="test-volume",
        )
        self.args.binary.write_bytes(b"fixture")
        self.enterContext(redirect_stdout(StringIO()))
        self.enterContext(patch.object(lab, "revision", return_value=None))
        self.child = self.enterContext(patch.object(lab.subprocess, "check_output", side_effect=child))

    def test_windows_arguments_private_report_and_exclusive_output(self):
        args = self.args
        lab.run(args)
        self.assertEqual(self.child.call_count, 16)
        cmd = self.child.call_args.args[0]
        self.assertEqual(cmd[:3], [str(args.binary.resolve()), "--dir", str(args.dir.resolve())])
        text = (args.output / "environment.json").read_text(encoding="utf-8")
        self.assertNotIn(args.dir.name, text)
        env = json.loads(text)
        self.assertEqual(env["binary_sha256"], hashlib.sha256(b"fixture").hexdigest())
        self.assertEqual(env["write_model"]["profiles"], lab.MODELS)
        self.assertEqual(env["storage"], args.storage)
        for name, count in (("raw.csv", 16), ("medians.csv", 8)):
            with (args.output / name).open(newline="", encoding="utf-8") as file:
                rows = list(csv.DictReader(file))
            self.assertEqual(len(rows), count)
            self.assertIn("model_hdd_write_ms", rows[0])
            self.assertIn("model_ssd_write_ms", rows[0])
        with self.assertRaises(FileExistsError):
            lab.run(args)
        self.assertEqual(self.child.call_count, 16)

    def test_failures_do_not_publish_partial_results(self):
        self.child.side_effect = [line(mib=32), b"failure\n"]
        with self.assertRaises(ValueError):
            lab.run(self.args)
        self.assertFalse(self.args.output.exists())
        self.child.side_effect = child
        with patch.object(lab, "fingerprint", side_effect=["before", "after"]):
            with self.assertRaisesRegex(ValueError, "binary changed"):
                lab.run(self.args)
        self.assertFalse(self.args.output.exists())
        self.args.storage = r"C:\personal"
        with self.assertRaisesRegex(ValueError, "--storage"):
            lab.run(self.args)
        self.assertFalse(self.args.output.exists())


if __name__ == "__main__":
    unittest.main()
