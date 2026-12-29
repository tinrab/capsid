"""What `capsid blender exec` runs in the sandbox, with Blender's own Python:
`client.py ID TIMEOUT_MS VIEWS FILE` hands the code of a file to Blender and
prints its answer. It ends code that takes too long, or its own on SIGTERM."""

import fcntl
import json
import os
import signal
import socket
import sys
import time
from pathlib import Path

STATE = Path("/var/lib/capsid-blender")

# How long a Blender may take to open its scene.
START_SECONDS = 60

# How long after its time the code may take to notice, until Blender is killed.
STUCK_SECONDS = 15

# How long the pictures and the copy of the scene may take after the code.
AFTER_SECONDS = 300

# Shorter, since whoever cancels a command kills it 10 seconds later.
CANCELLED_SECONDS = 5


class Unanswered(Exception):
    pass


def connected():
    deadline = time.monotonic() + START_SECONDS
    while True:
        connection = socket.socket(socket.AF_UNIX)
        try:
            connection.connect(str(STATE / "socket"))
            return connection
        except (FileNotFoundError, ConnectionRefusedError):
            connection.close()
            if time.monotonic() > deadline:
                raise Unanswered(
                    "Blender doesn't start; `capsid logs` says why"
                ) from None
            time.sleep(0.2)


def signal_blender(number):
    os.kill(int((STATE / "pid").read_text()), number)


def ask(request):
    connection = connected()
    deadline = time.monotonic() + request["timeout"] + STUCK_SECONDS
    reason = "the code took too long and didn't stop"
    answer, killed = b"", False

    def cancel(_number, _frame):
        nonlocal deadline, reason
        # What follows the code ends soon.
        if not answer:
            reason = "the code was cancelled and didn't stop"
            deadline = time.monotonic() + CANCELLED_SECONDS
            signal_blender(signal.SIGUSR1)

    signal.signal(signal.SIGTERM, cancel)
    connection.sendall(json.dumps(request).encode())
    connection.shutdown(socket.SHUT_WR)
    connection.settimeout(0.5)
    while True:
        try:
            piece = connection.recv(65536)
        except TimeoutError:
            if time.monotonic() > deadline and not killed:
                killed = True
                signal_blender(signal.SIGKILL)
            continue
        except ConnectionResetError:
            piece = b""
        if not piece:
            break
        if not answer:
            reason = "the pictures or the copy of the scene took too long"
            deadline = time.monotonic() + AFTER_SECONDS
        answer += piece
    if answer.strip():
        return json.loads(answer)
    ended = (
        f"{reason}, so Blender was killed"
        if killed
        else "Blender crashed or ran out of memory"
    )
    raise Unanswered(
        f"{ended}; it starts again with the scene as it was before this code, and without variables"
    )


def main():
    request, timeout, views, file = sys.argv[1:]
    code = Path(file).read_text()
    Path(file).unlink()
    # Held until this ends, with the request that a second one has to wait for.
    lock = (STATE / "lock").open("a+")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.seek(0)
        return {"running": lock.read()}
    lock.truncate(0)
    lock.write(request)
    lock.flush()
    try:
        return ask(
            {
                "id": request,
                "code": code,
                "timeout": int(timeout) / 1000,
                "look": [view for view in views.split(",") if view],
            }
        )
    except Unanswered as error:
        return {"error": str(error)}


print(json.dumps(main()))
