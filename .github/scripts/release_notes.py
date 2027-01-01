"""Check all release notes, or extract the exact UTF-8 body for one Cargo version."""

import argparse
from pathlib import Path
import re
import sys

RELEASES = Path(__file__).resolve().parents[2] / "docs" / "releases"
ENGLISH = ("Added", "Improved", "Fixed", "Removed")
RUSSIAN = ("Добавлено", "Улучшено", "Исправлено", "Удалено")
LINK = re.compile(r"\b[a-z][a-z0-9+.-]*://|mailto:|www\.|\]\s*(?:\(|\[)|<a\b", re.IGNORECASE)


def counts(section, groups):
    result = [0] * len(groups)
    previous = -1
    for block in section.split("\n\n"):
        heading, *items = block.split("\n")
        group = heading.removeprefix("### ")
        if not heading.startswith("### ") or group not in groups:
            raise ValueError(f"expected a group from {groups}, got {heading!r}")
        index = groups.index(group)
        if index <= previous:
            raise ValueError(f"duplicate or out-of-order group {group}")
        previous = index
        if not items:
            raise ValueError(f"omit the empty group {group}")
        for number, line in enumerate(items, 1):
            item = line.removeprefix("- ")
            if (not line.startswith("- ") or not item or item != item.strip()
                    or "\t" in item or len(item.splitlines()) != 1):
                raise ValueError(f"{group} item {number} must be a single '- ' bullet")
            if len(item) > 140:
                raise ValueError(f"{group} item {number} has {len(item)} characters, maximum 140")
            if LINK.search(item):
                raise ValueError(f"remove the link in {group} item {number}")
        result[index] = len(items)
    return result


def validate(text):
    start = "## English\n\n"
    if not text.startswith(start):
        raise ValueError("start with '## English' and one blank line")
    if not text.endswith("\n") or text.endswith("\n\n"):
        raise ValueError("end with exactly one newline after the last item")
    english, marker, russian = text[len(start):-1].partition("\n\n## Русский\n\n")
    if not marker:
        raise ValueError("put '## Русский' between two blank lines")
    left = counts(english, ENGLISH)
    right = counts(russian, RUSSIAN)
    for en, ru, a, b in zip(ENGLISH, RUSSIAN, left, right, strict=True):
        if a != b:
            raise ValueError(f"{en} has {a} items but {ru} has {b}")


def extract(version, directory=RELEASES):
    # Match the tag workflow's Cargo versions, including prereleases, without build metadata.
    core, dash, suffix = version.partition("-")
    if not re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}", core):
        raise ValueError(f"invalid release version {version!r}")
    if dash:
        for part in suffix.split("."):
            leading_zero = part.isdigit() and len(part) > 1 and part.startswith("0")
            if leading_zero or not re.fullmatch(r"[a-zA-Z0-9-]+", part):
                raise ValueError(f"invalid prerelease version {version!r}")
    path = directory / f"{version}.md"
    try:
        body = path.read_bytes()
        validate(body.decode("utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError(f"{path}: {error}") from error
    return body


def check_all(directory=RELEASES):
    files = sorted(path for path in directory.glob("*.md") if path.name != "README.md")
    if not files:
        raise ValueError(f"no release notes in {directory}")
    for path in files:
        extract(path.stem, directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", nargs="?", help="Cargo version without v. Omit to check all files.")
    parser.add_argument("--output", type=Path, help="Write the selected body directly to a file.")
    args = parser.parse_args()
    try:
        if args.version is None:
            if args.output:
                parser.error("--output requires a version")
            check_all()
        else:
            body = extract(args.version)
            if args.output:
                args.output.write_bytes(body)
            else:
                sys.stdout.buffer.write(body)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
