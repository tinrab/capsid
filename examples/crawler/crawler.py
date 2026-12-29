"""An agent that reads websites with a swarm of browsers and writes one report.

`research` is the agent. It calls `visit` for the front page of each site, then
for the pages that these link to. Every visit loads one page in headless
Chromium in a sandbox of its own, which is gone afterwards.

    just build-crawler-image crawler.tar
    capsid image import --name crawler crawler.tar
    python3 crawler.py https://example.com https://www.python.org

With `deploy` in place of the sites, the app stays on the cluster:

    capsid function call crawler-research '["https://example.com"]'
"""

import os
import subprocess
import sys
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

import capsidpy

app = capsidpy.App("crawler", image="crawler")


def address(url):
    """One spelling for each page: no fragment, and a slash for the front page."""
    parts = urlsplit(url)
    return parts._replace(path=parts.path or "/", fragment="").geturl()


class Page(HTMLParser):
    """The title and the links of a page."""

    def __init__(self, url, dom):
        super().__init__()
        self.url, self.title, self.links = url, "", []
        self.in_title = False
        self.feed(dom)

    def handle_starttag(self, tag, attributes):
        self.in_title = tag == "title" and not self.title
        href = dict(attributes).get("href")
        if tag == "a" and href:
            link = address(urljoin(self.url, href))
            if link not in self.links and link != address(self.url):
                self.links.append(link)

    def handle_endtag(self, tag):
        self.in_title = False

    def handle_data(self, data):
        if self.in_title:
            self.title += data


def render(url):
    """The page as it is after its scripts ran."""
    # A container reaches websites only through Capsid's egress proxy.
    proxy = os.environ.get("HTTPS_PROXY")
    command = [
        "chromium-browser",
        "--headless",
        "--no-sandbox",
        "--disable-gpu",
        "--disable-dev-shm-usage",
        "--user-data-dir=/tmp/chromium",
        *([f"--proxy-server={proxy}"] if proxy else []),
        "--dump-dom",
        url,
    ]
    # Chromium's first start can print an empty page while it sets up its profile.
    for _ in range(2):
        result = subprocess.run(command, capture_output=True, text=True, timeout=50)
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout
    raise RuntimeError(f"Chromium printed no page: {result.stderr.strip()[-500:]}")


@app.function(
    egress="public", memory_mib=1024, timeout=120, retries=2, max_sandboxes=16
)
def visit(url):
    dom = render(url)
    page = Page(url, dom)
    site = urlsplit(url).netloc
    return {
        "url": url,
        "title": " ".join(page.title.split()),
        "bytes": len(dom.encode()),
        "links": [link for link in page.links if urlsplit(link).netloc == site],
    }


def visit_all(urls):
    pages = visit.map(urls, return_exceptions=True)
    return [
        {"url": url, "error": str(page), "links": []}
        if isinstance(page, Exception)
        else page
        for url, page in zip(urls, pages, strict=True)
    ]


# The agent itself can't reach the internet. It can only call `visit`.
@app.function(memory_mib=256, timeout=1800, retries=1)
def research(sites, pages=5):
    """Visit each site and up to `pages` pages it links to, and write a report."""
    fronts = visit_all(sites)
    print(f"{len(fronts)} front pages", flush=True)
    inner = iter(visit_all([url for page in fronts for url in page["links"][:pages]]))
    lines = []
    for front in fronts:
        lines += ["", f"## {front.get('title') or front['url']}", "", describe(front)]
        lines += [describe(next(inner)) for _ in front["links"][:pages]]
    visited = sum(1 + len(front["links"][:pages]) for front in fronts)
    return "\n".join([f"# {visited} pages of {len(sites)} sites", *lines])


def describe(page):
    if "error" in page:
        return f"- <{page['url']}> failed: {page['error']}"
    return f"- <{page['url']}> {page['title']} ({page['bytes']} bytes)"


if __name__ == "__main__":
    if sys.argv[1:] == ["deploy"]:
        app.deploy()
    elif sys.argv[1:]:
        with app.run():
            print(research.remote(sys.argv[1:]))
    else:
        raise SystemExit("usage: crawler.py deploy | SITE...")
