"""Collect the license texts of the programs in a release: one file for each
program, with the texts of its own sources and of the libraries linked into it."""

import json
import re
import sys
import tarfile
from pathlib import Path, PurePosixPath

NAME = re.compile(r"(licen[cs]e|copying|copyright|notice|third.?party|patents)", re.I)
DIRECTORY = re.compile(r"licen[cs]es", re.I)
CODE = {".c", ".go", ".h", ".js", ".json", ".pl", ".py", ".rs", ".sh", ".yaml", ".yml"}


def is_license(path):
    path = PurePosixPath(path)
    if path.suffix.lower() in CODE:
        return False
    if NAME.match(path.name):
        return True
    return any(DIRECTORY.fullmatch(name) for name in path.parts)


def unpacked(source):
    for path in sorted(source.rglob("*")):
        if path.is_file():
            yield str(path.relative_to(source)), path.read_bytes


def packed(source):
    with tarfile.open(source, "r|*") as archive:
        for entry in archive:
            if entry.isfile():
                name = entry.name.partition("/")[2]
                yield name, archive.extractfile(entry).read


def heading(source):
    """The comment at the top of a source that is one text file."""
    lines = []
    for line in source.read_text().splitlines():
        if not line.startswith("#"):
            break
        lines.append(line.lstrip("# "))
    return "\n".join(lines).encode()


def texts(source):
    if source.is_dir():
        files = unpacked(source)
    elif tarfile.is_tarfile(source):
        files = packed(source)
    else:
        return [(source.name.partition("-")[2], heading(source))]
    return [(name, read()) for name, read in files if is_license(name)]


def collect(parts):
    """Every distinct text once, under the names of the files that hold it."""
    files = {}
    for part in parts:
        found = [
            (name, text.decode(errors="replace").strip())
            for name, text in texts(Path(part["source"]))
        ]
        if not any(text for _, text in found):
            raise SystemExit(f"{part['name']} has no license file")
        for name, text in found:
            files.setdefault(text, []).append(f"{part['name']}: {name}")
    files.pop("", None)
    return "\n\n".join(
        "\n".join([*names, "=" * 79, "", text, ""]) for text, names in files.items()
    )


def main():
    programs = json.loads(Path(sys.argv[1]).read_text())
    output = Path(sys.argv[2])
    output.mkdir()
    for program, parts in programs.items():
        (output / f"{program}.txt").write_text(collect(parts))


if __name__ == "__main__":
    main()
