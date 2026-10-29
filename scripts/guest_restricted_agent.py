"""Guest workload using ordinary Python proxy and incremental streaming support."""

import json
import os
import sys
import time
import urllib.request
from pathlib import Path


def main():
    state = Path("/state")
    state.mkdir(exist_ok=True)
    with urllib.request.urlopen("http://page.fixture.test/", timeout=5) as response:
        page = response.read(4096)
    (state / "result").write_bytes(page)
    print("FETCHED", flush=True)
    request = urllib.request.Request(
        os.environ["CELL_BROKER_URL"] + "/api/v1/stream",
        data=b"fixture",
        headers={
            "Authorization": "caller",
            "X-API-Key": "caller",
            "Cookie": "session=caller",
            "X-Original-URL": "http://metadata.invalid/",
        },
    )
    with urllib.request.urlopen(request, timeout=8) as response:
        assert response.status == 200
        assert response.headers.get("Authorization") is None
        assert response.headers.get("Set-Cookie") is None
        with (state / "stream").open("wb", buffering=0) as output:
            while line := response.readline(4096):
                output.write(line)
    print("STREAMED", flush=True)
    (state / "report.json").write_text(
        json.dumps(
            {
                "python": sys.version,
                "proxy_configured": bool(urllib.request.getproxies().get("http")),
                "page": page.decode(),
                "stream": (state / "stream").read_text(),
            }
        )
    )
    Path("/ready").touch()
    time.sleep(120)


if __name__ == "__main__":
    main()
