#!/usr/bin/env python3
"""Check local Markdown destinations and heading fragments in project documents."""

import argparse
import re
from pathlib import Path
from urllib.parse import unquote, urlsplit

REPO = Path(__file__).resolve().parent.parent
# Inline links, angle-bracket inline links (`](<...>)`), and reference definitions.
LINK = re.compile(r"\]\(<([^>\n]+)>\)|\]\(([^\s)<]+)\)|^\[[^\]\n]+\]:\s*([^\s]+)", re.M)


def headings(path):
    counts, anchors = {}, set()
    for heading in re.findall(r"^#+ (.+)$", path.read_text(), re.M):
        slug = re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
        count = counts.get(slug, 0)
        anchors.add(f"{slug}-{count}" if count else slug)
        counts[slug] = count + 1
    return anchors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--include-artifacts", action="store_true")
    args = parser.parse_args()
    files = [*REPO.glob("*.md")]
    files.extend((REPO / "capsid-oci-spec").glob("*.md"))
    files.extend((REPO / "docs").glob("*.md"))
    for name in ("capsid-network/rules",):
        files.extend((REPO / name).rglob("*.md"))
    errors = []
    for source in sorted(set(files)):
        # Code examples describe commands rather than navigable documentation.
        text = re.sub(
            r"^```[^\n]*\n.*?^```\s*$", "", source.read_text(), flags=re.M | re.S
        )
        for match in LINK.finditer(text):
            target = match[1] or match[2] or match[3]
            parts = urlsplit(target)
            if parts.scheme or parts.netloc or parts.path.startswith("/"):
                continue
            path = (
                (source.parent / unquote(parts.path)).resolve()
                if parts.path
                else source
            )
            if not args.include_artifacts and ".artifacts" in path.parts:
                continue
            if not path.exists():
                errors.append(f"{source.relative_to(REPO)}: missing {target}")
            elif (
                parts.fragment
                and path.suffix == ".md"
                and unquote(parts.fragment) not in headings(path)
            ):
                errors.append(f"{source.relative_to(REPO)}: missing heading {target}")
    for error in errors:
        print(error)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
