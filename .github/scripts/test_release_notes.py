from pathlib import Path
import tempfile
import unittest

import release_notes as notes


BODY = """## English

### Added
- New option.

### Improved
- Faster search.
- Clearer labels.

### Fixed
- Fixed an error.

## Русский

### Добавлено
- Новый параметр.

### Улучшено
- Поиск работает быстрее.
- Подписи стали понятнее.

### Исправлено
- Устранена ошибка.
"""


class ReleaseNotes(unittest.TestCase):
    def test_all_version_files_in_the_repository(self):
        notes.check_all()

    def test_extract_only_the_requested_release_verbatim(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "README.md").write_bytes(b"Instructions")
            (directory / "2.0.0.md").write_bytes(BODY.encode())
            preview = BODY.replace("New option.", "Preview.").encode()
            (directory / "2.0.0-rc.3.md").write_bytes(preview)
            notes.check_all(directory)
            self.assertEqual(notes.extract("2.0.0-rc.3", directory), preview)
            self.assertEqual(notes.extract("2.0.0", directory), BODY.encode())
            (directory / "1.9.9.md").write_bytes(b"Wrong format\n")
            with self.assertRaisesRegex(ValueError, "1.9.9.md"):
                notes.check_all(directory)
            with self.assertRaisesRegex(ValueError, "1.0.0.md"):
                notes.extract("1.0.0", directory)

    def test_version_without_tag_prefix_or_build_metadata(self):
        for version in ("v1.0.0", "1.0", "1.0.0+build", "../1.0.0", "01.2.3", "1.0.0-rc.01"):
            with self.subTest(version=version), self.assertRaisesRegex(ValueError, "version"):
                notes.extract(version)

    def test_omit_empty_groups_and_count_characters_without_the_marker(self):
        notes.validate("## English\n\n### Fixed\n- Fixed.\n\n## Русский\n\n### Исправлено\n- Готово.\n")
        notes.validate("## English\n\n### Removed\n- Old option.\n\n## Русский\n\n### Удалено\n- Параметр.\n")
        notes.validate(BODY.replace("Новый параметр.", "Я" * 140))
        with self.assertRaisesRegex(ValueError, "140"):
            notes.validate(BODY.replace("Новый параметр.", "Я" * 141))

    def test_reject_incomplete_or_misaligned_translations(self):
        for body in (
            BODY.split("\n## Русский")[0],
            BODY.replace("## English", "## Русский"),
            BODY.replace("### Добавлено", "### Added"),
            BODY.replace("- Faster search.\n", ""),
            BODY.replace("### Исправлено\n- Устранена ошибка.\n", ""),
            BODY.replace("- Новый параметр.", ""),
            BODY.replace("### Fixed", "### Added"),
            BODY.replace("### Added", "### Removed"),
            BODY.replace("### Fixed", "### Other"),
            BODY.replace("### Fixed\n- Fixed an error.", "### Fixed"),
        ):
            with self.subTest(body=body), self.assertRaises(ValueError):
                notes.validate(body)

    def test_reject_extra_material_and_noncanonical_spacing(self):
        for body in (
            "# 1.0.0\n\n" + BODY,
            BODY + "\nMore information\n",
            BODY + "\n",
            BODY.rstrip(),
            BODY.replace("\n\n###", "\n###"),
            BODY.replace("### Added\n", "### Added\n\n"),
            BODY.replace("## Русский\n\n", "## Русский\n\n\n"),
            BODY.replace("- New option.", "-  New option."),
            BODY.replace("- New option.", "- New option. "),
            BODY.replace("- New option.", "- New\n  option."),
            BODY.replace("New option.", "[Download](setup.exe)"),
            BODY.replace("New option.", "https://example.org"),
        ):
            with self.subTest(body=body), self.assertRaises(ValueError):
                notes.validate(body)


if __name__ == "__main__":
    unittest.main()
