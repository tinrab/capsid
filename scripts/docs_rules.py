"""The rules of `assets/DOCS_STYLE_GUIDE.md` that a script can check in one page
of the documentation site, or in the index of one of its tabs."""

import json
import re

MAX_DESCRIPTION = 160
LANGUAGES = {
    "dockerfile",
    "go",
    "http",
    "html",
    "ini",
    "js",
    "json",
    "jsonc",
    "mermaid",
    "nix",
    "python",
    "rust",
    "sh",
    "sql",
    "toml",
    "ts",
    "tsx",
    "txt",
    "yaml",
}
FENCE = re.compile(r"^( *)(```+)([^\n]*)\n.*?^\1\2 *$", re.M | re.S)
FRONTMATTER = re.compile(r"\A---\n(.*?)\n---\n", re.S)
SECTION_NAMES = {
    "details": "say what is under it",
    "good to know": "say what is under it",
    "notes": "say what is under it",
    "remove it": "Clean up",
    "see also": "Next",
    "what's next": "Next",
    "where to go next": "Next",
}
# Phrases that the guide replaces, each with what to write instead.
PHRASES = {
    r"(goes|go|went|going|gone|carries|carry|carried|carrying) on(?! (the|a|an|this|that|its|your|one|each|port)\b)": "continue, resume, keep running",
    r"(goes|go|went) away": "be removed, stop, expire",
    r"(comes|come|came|is|are) up": "start, be ready, be running",
    r"(lets|let) go of": "release",
    r"by itself|by themselves|on its own|on their own": "automatically, alone",
    r"just|simply|really|easily": "leave it out",
    r"of course|note that|needless to say": "leave it out",
    r"let's(?! encrypt)|as we'll see|we'll|the trick is|under the hood|out of the box": "say the fact",
    r"this (page|section|guide) (describes|explains|shows|lists)": "start with what the reader gets",
    r"the leading controller": "the leader",
    r"laptops?": "your machine",
    r"hostnames?": "host name",
    r"file ?systems?(?<!filesystem)(?<!filesystems)": "filesystem",
    r"micro ?vms?": "VM",
    r"takes the (role|action)": "needs the role",
}
PHRASE = {
    re.compile(rf"\b(?:{pattern})(?!\w)", re.I): instead
    for pattern, instead in PHRASES.items()
}
DASH = re.compile(r"\S (—|–) \S")
# `{/* docs-allow: microVM -- the word people search for */}` on the line before.
ALLOW = re.compile(r"^\s*\{/\* docs-allow: (.+?) -- .+ \*/\}\s*$")
# Pages for people who know the word "microVM" and don't know Capsid.
FIRST_PAGES = {"(start)/index.mdx", "guides/run-docker-image-in-microvm.mdx"}
SEPARATOR = re.compile(r"^---(.+)---$")
ITEM = re.compile(r"^- \[([^\]]+)\]\((/docs/[^)#]+)\)", re.M)


def blanked(match):
    return "\n" * match[0].count("\n")


def page_errors(path, name):
    """Yield the line and the message of each broken rule in one page."""
    text = path.read_text()
    front = FRONTMATTER.match(text)
    if front is None:
        yield 1, "no frontmatter"
        return
    fields = dict(re.findall(r"^(\w+): *(.*)$", front[1], re.M))
    description = fields.get("description", "").strip("'\"")
    if not description:
        yield 1, "no description"
    elif len(description) > MAX_DESCRIPTION:
        yield (
            3,
            f"the description has {len(description)} of {MAX_DESCRIPTION} characters",
        )
    elif not description.endswith("."):
        yield 3, "the description is not a sentence"

    for fence in FENCE.finditer(text):
        language = fence[3].split(" ")[0]
        if language not in LANGUAGES:
            line = text.count("\n", 0, fence.start()) + 1
            yield line, f"the code block has the language {language!r}"

    body = FENCE.sub(blanked, FRONTMATTER.sub(blanked, text))
    lines = body.split("\n")
    first = next((line for line in lines if line.strip()), "")
    if first.startswith(("#", "|", "<", "- ", "{")):
        yield lines.index(first) + 1, "the page does not start with a sentence"

    allowed = set()
    for number, line in enumerate(lines, 1):
        if allow := ALLOW.match(line):
            allowed = {phrase.strip().lower() for phrase in allow[1].split(",")}
            continue
        heading = re.match(r"^#+ (.+)$", line)
        if heading and heading[1].lower() in SECTION_NAMES:
            instead = SECTION_NAMES[heading[1].lower()]
            yield number, f"the heading {heading[1]!r}: {instead}"
        # An index repeats the titles of its pages.
        shown = ITEM.sub("- ", line) if name.endswith("index.mdx") else line
        # Code spans and link targets hold names rather than prose.
        prose = re.sub(r"\]\([^)]*\)", "]", re.sub(r"`[^`]*`", "`", shown))
        if DASH.search(prose):
            yield number, "a dash between words: use a colon, a comma, or a period"
        for pattern, instead in PHRASE.items():
            for match in pattern.finditer(prose):
                phrase = match[0].lower()
                if phrase in allowed or (
                    name in FIRST_PAGES and phrase.startswith("microvm")
                ):
                    continue
                yield number, f"{match[0]!r}: {instead}"
        if line.strip():
            allowed = set()


def sections(pages):
    """Split the `pages` of a `meta.json` at its `---Section---` entries."""
    found = {}
    current = None
    for page in pages:
        if separator := SEPARATOR.match(page):
            current = separator[1]
        elif page != "index":
            found.setdefault(current, []).append(page)
    return found


def index_errors(folder, route, titles):
    """Yield what differs between a tab's index and its sidebar.

    `titles` maps each route of the site to the title of its page."""
    listed = sections(json.loads((folder / "meta.json").read_text())["pages"])
    text = (folder / "index.mdx").read_text()
    for section, pages in listed.items():
        expected = [f"{route}/{page}" for page in pages]
        heading = f"## {section}\n"
        if section is None:
            found = ITEM.findall(text)[: len(expected)]
        elif heading not in text:
            yield f"no section {section!r}, which the sidebar has"
            continue
        else:
            found = ITEM.findall(
                re.split(r"^#+ ", text.split(heading, 1)[1], flags=re.M)[0]
            )
        if [target for _, target in found] != expected:
            yield f"the list under {section!r} differs from the sidebar"
        for title, target in found:
            if titles.get(target) not in (None, title):
                yield f"{title!r} links to the page {titles[target]!r}"


def unlisted(folder):
    """Yield the pages of a folder that its `meta.json` leaves out, and the reverse."""
    listed = {
        page
        for pages in sections(
            json.loads((folder / "meta.json").read_text())["pages"]
        ).values()
        for page in pages
        if not page.startswith("...")
    }
    present = {path.stem for path in folder.glob("*.mdx")} - {"index"}
    present |= {path.parent.name for path in folder.glob("*/index.mdx")}
    present = {name for name in present if not name.startswith("(")}
    for name in sorted(present - listed):
        if f"...{name}" not in (folder / "meta.json").read_text():
            yield f"{name} is not in the sidebar"
    for name in sorted(listed - present):
        yield f"the sidebar has {name}, which has no page"
