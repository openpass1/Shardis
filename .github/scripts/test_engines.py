from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

import engines


class EngineUpdates(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for f in (Path("Cargo.toml"), Path("vendor/librqbit-tracker-comms/Cargo.toml"),
                  engines.LOCK, engines.MANIFEST, engines.PORT, engines.BUILD,
                  engines.NOTICES, engines.README):
            (self.root / f).parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(engines.ROOT / f, self.root / f)
        self.before = self.files()

    def files(self):
        return {p.relative_to(self.root): p.read_text(encoding="utf-8")
                for p in self.root.rglob("*") if p.is_file()}

    def test_release_label_and_native_upgrade(self):
        old = engines.prepare(self.root)
        self.assertRegex(old, r"^librqbit 9\.\d+\.\d+, libtorrent 2\.1\.\d+$")
        self.assertEqual(self.files(), self.before)
        next_lt = "2.1.999"
        new = engines.prepare(self.root, lt=next_lt, sha512="a" * 128)
        self.assertTrue(new.endswith(f"libtorrent {next_lt}"))
        self.assertEqual(new, engines.prepare(self.root))
        after = self.files()
        self.assertIn(f"{next_lt}.0", after[engines.BUILD])
        self.assertIn("SHA512 " + "a" * 128, after[engines.PORT])
        self.assertEqual(self.before[engines.PORT].split("REPO arvidn/try_signal")[1],
                         after[engines.PORT].split("REPO arvidn/try_signal")[1])
        self.assertEqual(self.before[engines.LOCK], after[engines.LOCK])

    def test_incompatible_versions_or_hash_leave_tree_unchanged(self):
        for lt, sha in [("2.0.16", "c" * 128), ("2.2.0", "d" * 128), ("2.1.0", "b" * 128),
                        ("2.1.999", "xyz"), ("2.1.999", None), (None, "0" * 128)]:
            with self.assertRaises(ValueError):
                engines.prepare(self.root, lt=lt, sha512=sha)
        for rq in ("9.0.1", "10.0.0", "9.2.0-rc", "9.1.0\nbad"):
            with self.assertRaises(ValueError):
                engines.prepare(self.root, rq=rq)
        self.assertEqual(self.files(), self.before)

    def test_release_check_rejects_unpinned_sources(self):
        for file, value in [(engines.PORT, 'v${VERSION}'),
                            (Path("Cargo.toml"), 'path = "vendor/librqbit-tracker-comms"')]:
            (self.root / file).write_text(self.before[file].replace(value, 'path = "other"'),
                                          encoding="utf-8")
            with self.assertRaises(ValueError):
                engines.prepare(self.root)
            (self.root / file).write_text(self.before[file], encoding="utf-8")

    def test_check_full_version_and_registry(self):
        source = "registry+https://github.com/rust-lang/crates.io-index"
        with self.assertRaisesRegex(ValueError, "registry"):
            engines.rqbit(self.before[engines.LOCK].replace(source, "registry+other"), self.root)
        rq = engines.rqbit(self.before[engines.LOCK], self.root)
        title = f"github.com/ikatson/rqbit) {rq}"
        (self.root / engines.README).write_text(
            self.before[engines.README].replace(title, title + "5"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "README"):
            engines.prepare(self.root)

    @patch("engines.resolve")
    def test_require_tracker_patch_before_applying_resolved_lock(self, resolve):
        lock = self.before[engines.LOCK]
        current = engines.rqbit(lock, self.root)
        candidate = lock.replace(f'name = "librqbit"\nversion = "{current}"',
                                 'name = "librqbit"\nversion = "9.99.0"')
        name = 'name = "librqbit-tracker-comms"'
        resolve.return_value = candidate.replace(name, name + '\nsource = "registry"')
        with self.assertRaisesRegex(ValueError, "tracker patch"):
            engines.prepare(self.root, rq="9.99.0", lt="2.1.999", sha512="a" * 128)
        self.assertEqual(self.files(), self.before)
        resolve.return_value = candidate
        self.assertIn("librqbit 9.99.0,", engines.prepare(self.root, rq="9.99.0"))
        self.assertEqual(self.files()[engines.LOCK], candidate)
        self.assertIn("librqbit 9.99.0", self.files()[engines.NOTICES])
