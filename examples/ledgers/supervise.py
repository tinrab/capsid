"""A parent that watches a running child: it follows the child's output and
runs a command in it, through its local Capsid socket.

    python supervise.py IMAGE
"""

import json
import sys
import time
import uuid

import capsidpy

TICKER = "import time\nfor tick in range(100000):\n    print('tick', tick, flush=True)\n    time.sleep(0.2)\n"


def main():
    image = sys.argv[1]
    me = capsidpy.identity()
    child = capsidpy.spawn(
        "ticker",
        image=image,
        kind="service",
        argv=["python", "-u", "-c", TICKER],
        resources={"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
        request_id=uuid.uuid5(uuid.NAMESPACE_URL, f"ticker-{me['instance']}"),
    )
    # The replica's output grows while it runs; follow it until a few ticks.
    output, offset, deadline = "", 0, time.monotonic() + 180
    while "tick 3\n" not in output:
        if time.monotonic() > deadline:
            raise TimeoutError(f"no output from the running child: {output!r}")
        try:
            page = child.logs(offset=offset, wait=5)
        except capsidpy.CapsidError as error:
            # The replica may not have started yet.
            if error.category not in ("not_found", "conflict"):
                raise
            time.sleep(1)
            continue
        output += page["text"]
        offset = page["next"]
    request = uuid.uuid4()
    argv = ["sh", "-c", "echo hello from $CAPSID_REPLICA; echo oops >&2; exit 3"]
    result = child.exec(argv, request_id=request)
    retried = child.exec(argv, request_id=request)
    status = child.command(result["request_id"], result["attempt"])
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
