"""A browser-agent swarm on the guest protocol.

The coordinator starts crawler workers as its children, publishes one task per
URL to `tasks`, and gathers one report per URL from `reports`. Each worker
claims tasks through `claims`, loads the page in headless Chromium, and reports
its title and size. Ledger order decides which worker wins a task, so each URL
is loaded once by a winning worker.

    python crawler.py coordinate IMAGE WORKERS URL...
    python crawler.py crawl
"""

import json
import os
import re
import subprocess
import sys
import time
import uuid

import cell
from cell import Ledger

NAMESPACE = uuid.UUID("0f6c8b1e-7f0a-4a52-9b8e-3b4f7d1c2a90")
TITLE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def render(url, timeout):
    page = subprocess.run(
        [
            "chromium-browser",
            "--headless",
            "--no-sandbox",
            "--disable-gpu",
            "--disable-dev-shm-usage",
            "--user-data-dir=/tmp/chromium",
            "--dump-dom",
            url,
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if page.returncode:
        raise RuntimeError(
            page.stderr.strip()[-500:] or f"chromium exited {page.returncode}"
        )
    return page.stdout


def load(url, timeout=60):
    """Render `url` in headless Chromium and summarize the resulting page."""
    started = time.monotonic()
    # A browser's first start can return an empty page while it sets up its profile.
    dom = render(url, timeout) or render(url, timeout)
    if not dom:
        raise RuntimeError("chromium returned an empty page")
    title = TITLE.search(dom)
    return {
        "title": " ".join(title.group(1).split()) if title else None,
        "bytes": len(dom.encode()),
        "seconds": round(time.monotonic() - started, 2),
    }


def crawl(name):
    tasks, claims, reports = Ledger("tasks"), Ledger("claims"), Ledger("reports")
    winners, start, claim_start = {}, 1, 1
    while True:
        page = tasks.read(start, wait_millis=10_000)
        for entry in page["entries"]:
            task = entry["index"]
            claims.append({"task": task, "worker": name})
            while task not in winners:
                claimed = claims.read(claim_start, wait_millis=1_000)
                for claim in claimed["entries"]:
                    winners.setdefault(claim["data"]["task"], claim["data"]["worker"])
                claim_start = claimed["next"]
            if winners[task] != name:
                continue
            url = entry["data"]["url"]
            try:
                report = {"ok": True, **load(url)}
            except Exception as error:
                report = {"ok": False, "error": str(error)[:500]}
            try:
                reports.append(
                    {"task": task, "url": url, "worker": name, **report},
                    request_id=uuid.uuid5(NAMESPACE, f"report-{task}"),
                )
            except cell.CellError as error:
                # A restarted worker redoes the tasks it won; the first report stands.
                if error.code != "conflict":
                    raise
        start = page["next"]


def coordinate(image, count, urls):
    me = cell.identity()
    tasks, reports = Ledger("tasks"), Ledger("reports")
    started = time.monotonic()
    workers = cell.spawn(
        "crawlers",
        image=image,
        kind="service",
        replicas=count,
        command=["python", "/app/crawler.py", "crawl"],
        egress="public",
        # A crawler whose VM dies restarts as the same replica and finishes
        # the tasks it won; `on-failure` would not retry an unknown outcome.
        restart="unless-stopped",
        resources={"cpu": 1, "memory": "1GiB", "writable": "256MiB"},
        ledgers={"tasks": "read", "claims": "append", "reports": "append"},
        request_id=uuid.uuid5(NAMESPACE, f"crawlers-{me['instance']}"),
    )
    indexes = {}
    for url in urls:
        index = tasks.append({"url": url}, request_id=uuid.uuid5(NAMESPACE, url))
        indexes[index] = url
    done, start = {}, 1
    while len(done) < len(indexes):
        page = reports.read(start, wait_millis=10_000)
        for entry in page["entries"]:
            if entry["data"]["task"] in indexes:
                done[entry["data"]["task"]] = entry["data"]
        start = page["next"]
    summary = {
        "urls": len(urls),
        "ok": sum(report["ok"] for report in done.values()),
        "workers": sorted({report["worker"] for report in done.values()}),
        "seconds": round(time.monotonic() - started, 2),
    }
    print(json.dumps(summary), flush=True)
    workers.remove()
    return summary


def main():
    if sys.argv[1:2] == ["coordinate"]:
        coordinate(sys.argv[2], int(sys.argv[3]), sys.argv[4:])
    elif sys.argv[1:2] == ["crawl"]:
        crawl(os.environ.get("CELL_REPLICA", "crawler"))
    else:
        raise SystemExit("usage: crawler.py coordinate IMAGE WORKERS URL... | crawl")


if __name__ == "__main__":
    main()
