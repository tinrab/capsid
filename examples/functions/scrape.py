"""Fetch URLs in parallel sandboxes with a package that the image lacks.

The first run installs httpx into a template, which needs public egress;
later runs start from that template. Run it from a checkout:

    PYTHONPATH=sdk/python python3 examples/functions/scrape.py https://example.com
"""

import sys

import capsid

app = capsid.App("scrape", packages=["httpx==0.28.1"])


@app.function(memory_mib=512, egress="public", timeout=120, retries=2)
def fetch(url):
    import httpx

    return httpx.get(url, follow_redirects=True).status_code


if __name__ == "__main__":
    urls = sys.argv[1:] or ["https://example.com"]
    with app.run():
        for url, status in zip(urls, fetch.map(urls, concurrency=8)):
            print(status, url)
