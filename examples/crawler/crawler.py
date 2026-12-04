"""A browser-agent swarm on the guest protocol.

The coordinator starts crawler workers as its children, publishes one task per
URL to `tasks`, and gathers one report per URL from `reports`. Each worker
claims tasks through `claims`, loads the page in headless Chromium, and reports
its title and size. Ledger order decides which worker wins a task, so each URL
is loaded once by a winning worker.

    python crawler.py coordinate IMAGE WORKERS URL...
    python crawler.py coordinate-tree IMAGE LEADS WORKERS URL...
    python crawler.py crawl

With `coordinate-tree`, the coordinator starts team leads, and each lead starts
its own crawlers from a budget carved out of the coordinator's. Removing the
leads removes their crawlers too.
"""

import json
import os
import re
import subprocess
import sys
import time
import uuid

import capsid
from capsid import Ledger

NAMESPACE = uuid.UUID("0f6c8b1e-7f0a-4a52-9b8e-3b4f7d1c2a90")
TITLE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def render(url, timeout):
    # A container sandbox reaches websites only through Capsid's egress proxy.
    proxy = os.environ.get("HTTPS_PROXY")
    page = subprocess.run(
        [
            "chromium-browser",
            "--headless",
            "--no-sandbox",
            "--disable-gpu",
            "--disable-dev-shm-usage",
            "--user-data-dir=/tmp/chromium",
            *([f"--proxy-server={proxy}"] if proxy else []),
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
    started = time.time()
    tasks, claims, reports = Ledger("tasks"), Ledger("claims"), Ledger("reports")
    winners, start, claim_start = {}, 1, 1
    while True:
        page = tasks.read(start, wait_ms=10_000)
        for entry in page["entries"]:
            task = entry["index"]
            claims.append({"task": task, "worker": name})
            while task not in winners:
                claimed = claims.read(claim_start, wait_ms=1_000)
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
                    {
                        "task": task,
                        "url": url,
                        "worker": name,
                        "worker_started": started,
                        "reported": time.time(),
                        **report,
                    },
                    request_id=uuid.uuid5(NAMESPACE, f"report-{task}"),
                )
            except capsid.CapsidError as error:
                # A restarted worker redoes the tasks it won; the first report stands.
                if error.code != "conflict":
                    raise
        start = page["next"]


LEDGERS = {"tasks": "read", "claims": "append", "reports": "append"}
CRAWLER = {"vcpus": 1, "memory_mib": 1024, "writable_mib": 256}


def start_crawlers(image, count):
    """Start `count` crawlers as this sandbox's children, once across retries."""
    me = capsid.identity()
    return capsid.spawn(
        "crawlers",
        image=image,
        kind="service",
        replicas=count,
        argv=["python", "/app/crawler.py", "crawl"],
        egress="public",
        # A crawler whose VM dies restarts as the same replica and finishes
        # the tasks it won; `on_failure` would not retry an unknown outcome.
        restart="unless_stopped",
        resources=CRAWLER,
        ledgers=LEDGERS,
        request_id=uuid.uuid5(NAMESPACE, f"crawlers-{me['instance']}"),
    )


def lead(image, count):
    """A team lead: start this replica's crawlers and keep them until removed."""
    start_crawlers(image, count)
    while True:
        time.sleep(3600)


def start_leads(image, leads, count):
    me = capsid.identity()
    return capsid.spawn(
        "leads",
        image=image,
        kind="service",
        replicas=leads,
        argv=["python", "/app/crawler.py", "lead", image, str(count)],
        egress="public",
        restart="unless_stopped",
        resources={"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
        ledgers=LEDGERS,
        children={
            "max": 1,
            "vcpus": count,
            "memory_mib": count * 1024,
            "images": [image],
        },
        request_id=uuid.uuid5(NAMESPACE, f"leads-{me['instance']}"),
    )


def report_failures(child, current, reported):
    """Print each replica's failure or restart once, with the ended attempt's output.

    `current` maps each replica to its attempt last seen; `reported` holds the
    attempts already printed.
    """
    for entry in child.inspect().get("replicas", []):
        instance = entry.get("instance")
        if instance is None:
            continue
        ordinal, attempt = entry["replica"]["ordinal"], instance["attempt"]
        observed = instance.get("observed", {})
        previous = current.get(ordinal, attempt)
        current[ordinal] = attempt
        if previous != attempt:
            ended, event = previous, "restarted"
        elif observed.get("kind") in ("failed", "unknown", "stopped"):
            ended, event = attempt, observed["kind"]
        else:
            continue
        if ended in reported:
            continue
        reported.add(ended)
        try:
            output = child.logs(replica=ordinal, attempt=ended)["text"][-1000:]
        except capsid.CapsidError as error:
            output = f"(output unavailable: {error.message})"
        print(
            json.dumps(
                {
                    "replica": ordinal,
                    event: ended,
                    "observed": observed,
                    "output": output,
                }
            ),
            file=sys.stderr,
            flush=True,
        )


def coordinate(image, count, urls, leads=0):
    tasks, reports = Ledger("tasks"), Ledger("reports")
    started = time.monotonic()
    spawned = time.time()
    if leads:
        workers = start_leads(image, leads, count)
    else:
        workers = start_crawlers(image, count)
    indexes = {}
    for url in urls:
        index = tasks.append({"url": url}, request_id=uuid.uuid5(NAMESPACE, url))
        indexes[index] = url
    done, start, current, reported = {}, 1, {}, set()
    while len(done) < len(indexes):
        report_failures(workers, current, reported)
        page = reports.read(start, wait_ms=10_000)
        for entry in page["entries"]:
            if entry["data"]["task"] in indexes:
                done[entry["data"]["task"]] = entry["data"]
        start = page["next"]
    summary = {
        "urls": len(urls),
        "ok": sum(report["ok"] for report in done.values()),
        "workers": sorted({report["worker"] for report in done.values()}),
        "seconds": round(time.monotonic() - started, 2),
        "spawned": spawned,
    }
    print(json.dumps(summary), flush=True)
    workers.remove()
    return summary


def main():
    if sys.argv[1:2] == ["coordinate"]:
        coordinate(sys.argv[2], int(sys.argv[3]), sys.argv[4:])
    elif sys.argv[1:2] == ["coordinate-tree"]:
        image, leads, count = sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
        coordinate(image, count, sys.argv[5:], leads=leads)
    elif sys.argv[1:2] == ["lead"]:
        lead(sys.argv[2], int(sys.argv[3]))
    elif sys.argv[1:2] == ["crawl"]:
        crawl(os.environ.get("CAPSID_REPLICA", "crawler"))
    else:
        raise SystemExit(
            "usage: crawler.py coordinate IMAGE WORKERS URL... | "
            "coordinate-tree IMAGE LEADS WORKERS URL... | lead IMAGE WORKERS | crawl"
        )


if __name__ == "__main__":
    main()
