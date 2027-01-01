#!/usr/bin/env python3
"""Check the links and anchors of the project's Markdown files, and what a script can
check of `assets/DOCS_STYLE_GUIDE.md` in the pages of the documentation site.

With paths, only problems in those files and folders are printed.
"""

import argparse
import os
import re
import urllib.request
from pathlib import Path
from urllib.parse import unquote, urlsplit

import docs_rules
from repository import REPO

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
    "crates/capsid-oci-spec/tests/spec",
}
# Inline links, angle-bracket inline links (`](<...>)`), and reference definitions.
LINK = re.compile(r"\]\(<([^>\n]+)>\)|\]\(([^\s)<]+)\)|^\[[^\]\n]+\]:\s*([^\s]+)", re.M)
# The `href` of a component such as `<Card>` in the documentation site's pages.
HREF = re.compile(r"\bhref=\"([^\"]+)\"")
# A file that a page shows, with a path from the site's package.
INCLUDE = re.compile(r"<include cwd[^>]*>\s*([^<\s]+)\s*</include>")
PACKAGE = REPO / "www/docs"
SITE = PACKAGE / "content/docs"
SITE_ROUTE = "/docs"
# The tabs whose index lists the pages of the sidebar.
INDEXED = ("architecture", "guides", "reference")
EXTERNAL_TIMEOUT = 20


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


def link_errors(source, pages):
    text = prose(source)
    targets = [match[1] or match[2] or match[3] for match in LINK.finditer(text)]
    if source.suffix == ".mdx":
        targets += HREF.findall(text)
        for included in INCLUDE.findall(text):
            if not (PACKAGE / included).is_file():
                yield f"missing {included}"
    for target in targets:
        parts = urlsplit(target)
        if source.suffix == ".mdx" and not parts.netloc and parts.path.startswith("/"):
            page = pages.get(parts.path.rstrip("/"))
            if page is None:
                yield f"missing page {target}"
            elif parts.fragment and unquote(parts.fragment) not in headings(page):
                yield f"missing heading {target}"
            continue
        if parts.scheme or parts.netloc or parts.path.startswith("/"):
            continue
        path = (source.parent / unquote(parts.path)).resolve() if parts.path else source
        if ".artifacts" in path.parts:
            continue
        if not path.exists():
            yield f"missing {target}"
        elif (
            parts.fragment
            and path.suffix in {".md", ".mdx"}
            and unquote(parts.fragment) not in headings(path)
        ):
            yield f"missing heading {target}"


def title(path):
    found = re.search(r"^title: *(.+)$", path.read_text(), re.M)
    return found[1].strip("'\"") if found else None


def site_errors(pages):
    """Yield the file and the message of each broken rule of the style guide."""
    for path in sorted(pages.values()):
        name = path.relative_to(SITE).as_posix()
        for line, message in docs_rules.page_errors(path, name):
            yield path, f"{line}: {message}"
    titles = {route: title(path) for route, path in pages.items()}
    for tab in INDEXED:
        folder = SITE / tab
        for message in docs_rules.index_errors(folder, f"{SITE_ROUTE}/{tab}", titles):
            yield folder / "index.mdx", message
    for meta in sorted(SITE.rglob("meta.json")):
        if meta.parent != SITE:
            for message in docs_rules.unlisted(meta.parent):
                yield meta, message


def external_errors(sources):
    """Fetch every external link of the site's pages, which needs a network."""
    found = {}
    for source in sources:
        for match in LINK.finditer(prose(source)):
            target = match[1] or match[2] or match[3]
            if urlsplit(target).scheme == "https":
                found.setdefault(target, source)
    for target, source in sorted(found.items()):
        request = urllib.request.Request(target, headers={"User-Agent": "Mozilla/5.0"})
        try:
            urllib.request.urlopen(request, timeout=EXTERNAL_TIMEOUT).close()
        except OSError as error:
            yield source, f"{target}: {error}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", type=Path, help="files or folders")
    parser.add_argument(
        "--external", action="store_true", help="also fetch external links"
    )
    args = parser.parse_args()
    pages = site_pages()
    errors = [
        (source, message)
        for source in sorted(documents())
        for message in link_errors(source, pages)
    ]
    errors += site_errors(pages)
    if args.external:
        errors += external_errors(sorted(pages.values()))
    chosen = [path.resolve() for path in args.paths]
    errors = [
        (source, message)
        for source, message in errors
        if not chosen
        or any(path == source or path in source.parents for path in chosen)
    ]
    for source, message in errors:
        print(f"{source.relative_to(REPO)}: {message}")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
