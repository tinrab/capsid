"""A parent that watches a running child: it follows the child's output and
runs a command in it, through its local Cell socket.

    python supervise.py IMAGE
"""

import json
import sys
import time
import uuid

import cell

TICKER = "import time\nfor tick in range(100000):\n    print('tick', tick, flush=True)\n    time.sleep(0.2)\n"


def main():
    image = sys.argv[1]
    me = cell.identity()
    child = cell.spawn(
        "ticker",
        image=image,
        kind="service",
        command=["python", "-u", "-c", TICKER],
        resources={"cpu": 1, "memory": "256MiB", "writable": "64MiB"},
        request_id=uuid.uuid5(uuid.NAMESPACE_URL, f"ticker-{me['instance']}"),
    )
    # The replica's output grows while it runs; follow it until a few ticks.
    output, offset, deadline = "", 0, time.monotonic() + 180
    while "tick 3\n" not in output:
        if time.monotonic() > deadline:
            raise TimeoutError(f"no output from the running child: {output!r}")
        try:
            page = child.logs(offset=offset, wait_millis=5_000)
        except cell.CellError as error:
            # The replica may not have started yet.
            if error.code not in ("not_found", "conflict"):
                raise
            time.sleep(1)
            continue
        output += page["text"]
        offset = page["next_offset"]
    request = uuid.uuid4()
    argv = ["sh", "-c", "echo hello from $CELL_REPLICA; echo oops >&2; exit 3"]
    result = child.exec(argv, request_id=request)
    retried = child.exec(argv, request_id=request)
    status = child.command(result["request"], result["attempt"])
    print(
        json.dumps(
            {
                "followed": output.count("tick"),
                "exec": result,
                "retried": retried,
                "status": status,
            }
        ),
        flush=True,
    )
    child.remove()


if __name__ == "__main__":
    main()
