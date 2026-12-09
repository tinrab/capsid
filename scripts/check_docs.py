#!/usr/bin/env python3
"""Check local Markdown destinations and heading fragments in project documents."""

import os
import re
from pathlib import Path
from urllib.parse import unquote, urlsplit

REPO = Path(__file__).resolve().parent.parent
# Directories that hold build output, private notes, or third-party specifications.
SKIPPED = {
    ".artifacts",
    ".direnv",
    ".git",
    ".ruff_cache",
    ".venv",
    "fixtures",
    "target",
    "wip",
    "capsid-oci-spec/tests/spec",
}
# Inline links, angle-bracket inline links (`](<...>)`), and reference definitions.
LINK = re.compile(r"\]\(<([^>\n]+)>\)|\]\(([^\s)<]+)\)|^\[[^\]\n]+\]:\s*([^\s]+)", re.M)
# The `href` of a component such as `<Card>` in the documentation site's pages.
HREF = re.compile(r"\bhref=\"([^\"]+)\"")
SITE = REPO / "www/docs/content/docs"
SITE_ROUTE = "/docs"


def documents():
    for directory, children, names in os.walk(REPO):
        relative = Path(directory).relative_to(REPO)
        children[:] = [
            child
            for child in children
            if (relative / child).as_posix() not in SKIPPED and child != "node_modules"
        ]
        for name in names:
            if name.endswith((".md", ".mdx")):
                yield Path(directory) / name


def prose(path):
    """Return the text without code examples, which hold commands rather than links."""
    return re.sub(r"^```[^\n]*\n.*?^```\s*$", "", path.read_text(), flags=re.M | re.S)


def site_pages():
    """Map each route of the documentation site to its page."""
    pages = {}
    for path in SITE.rglob("*.mdx"):
        parts = path.relative_to(SITE).with_suffix("").parts
        # A folder in parentheses groups pages without a segment in their route.
        parts = [part for part in parts if not part.startswith("(")]
        if parts[-1] == "index":
            parts.pop()
        pages["/".join([SITE_ROUTE, *parts])] = path
    return pages


def headings(path):
    counts, anchors = {}, set()
    for heading in re.findall(r"^#+ (.+)$", prose(path), re.M):
        slug = re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
        count = counts.get(slug, 0)
        anchors.add(f"{slug}-{count}" if count else slug)
        counts[slug] = count + 1
    return anchors


def main():
    errors = []
    pages = site_pages()
    for source in sorted(documents()):
        text = prose(source)
        targets = [match[1] or match[2] or match[3] for match in LINK.finditer(text)]
        if source.suffix == ".mdx":
            targets += HREF.findall(text)
        for target in targets:
            parts = urlsplit(target)
            if (
                source.suffix == ".mdx"
                and not parts.netloc
                and parts.path.startswith("/")
            ):
                page = pages.get(parts.path.rstrip("/"))
                if page is None:
                    errors.append(f"{source.relative_to(REPO)}: missing page {target}")
                elif parts.fragment and unquote(parts.fragment) not in headings(page):
                    errors.append(
                        f"{source.relative_to(REPO)}: missing heading {target}"
                    )
                continue
            if parts.scheme or parts.netloc or parts.path.startswith("/"):
                continue
            path = (
                (source.parent / unquote(parts.path)).resolve()
                if parts.path
                else source
            )
            if ".artifacts" in path.parts:
                continue
            if not path.exists():
                errors.append(f"{source.relative_to(REPO)}: missing {target}")
            elif (
                parts.fragment
                and path.suffix in {".md", ".mdx"}
                and unquote(parts.fragment) not in headings(path)
            ):
                errors.append(f"{source.relative_to(REPO)}: missing heading {target}")
    for error in errors:
        print(error)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
