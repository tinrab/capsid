"""A Capsid cluster in one process, for testing code that uses the guest API.

`Simulator` starts `capsid sim`: the controller and the workers are Capsid's
own, and only the sandboxes are missing. Each replica of its one service is a
socket that answers the guest API as in a sandbox, so a test can stand in for
several replicas at once:

    with capsidpy.testing.Simulator(ledgers=["kv"], replicas=2) as sim:
        a = capsidpy.Ledger("kv", client=sim.guest(0))
        b = capsidpy.Ledger("kv", client=sim.guest(1))

`cli` is the operator, who reaches the cluster like any other:

    sim.cli.json("ledger", "claim", "kv")  # takes the claim away
    sim.cli.json("scale", "app", "--replicas", 1)  # `stopping`, then the end
    sim.cli.json("fault", "pause", "workload/app/0", "--for", "5s")

It needs the `capsid` binary, on the path or in `CAPSID`, which runs on Linux.
"""

import contextlib
import json
import os
import subprocess
import tempfile
import time
from collections.abc import Iterable, Sequence
from typing import Any

from capsidpy.errors import TimedOut
from capsidpy.guest import Client
from capsidpy.host import Cli, cli_failure

# How long a killed replica's next attempt may take to answer.
RESTART_TIMEOUT = 30.0
RETRY_INTERVAL = 0.02


class Simulator:
    """A cluster with one service, `name`, whose replicas append to `ledgers`, and
    read and write `buckets`.

    With `program`, each replica runs it as a process of this machine, which
    listens at `port`; `ports` has the address of each here. In place of the
    directory `volume`, each finds a volume of its own. A replica that is to stop
    has `handover` seconds to answer `stopping`. The cluster ends with `close()`,
    and with this process.
    """

    def __init__(
        self,
        ledgers: Iterable[str] = (),
        buckets: Iterable[str] = (),
        replicas: int = 1,
        name: str = "app",
        workers: int = 3,
        handover: float = 10.0,
        binary: str | None = None,
        program: Sequence[str | os.PathLike[str]] = (),
        port: int | None = None,
        volume: str | os.PathLike[str] | None = None,
    ) -> None:
        self.name = name
        command = [Cli(binary).binary, "--json", "sim", "--watch-stdin"]
        command += ["--name", name, "--replicas", str(replicas)]
        command += ["--workers", str(workers)]
        command += ["--handover-ms", str(round(handover * 1000))]
        for ledger in ledgers:
            command += ["--ledger", ledger]
        for bucket in buckets:
            command += ["--bucket", bucket]
        if port is not None:
            command += ["--port", str(port)]
        if volume is not None:
            command += ["--volume", os.fspath(volume)]
        if program:
            command += ["--", *map(os.fspath, program)]
        self._errors = tempfile.TemporaryFile()  # noqa: SIM115, `close` ends it
        self._process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._errors,
            # An interrupt is for the test, which still ends the cluster.
            start_new_session=True,
        )
        ready = self._process.stdout.readline()
        if not ready:
            status = self._process.wait()
            self._errors.seek(0)
            raise cli_failure(self._errors.read().decode(errors="replace"), status)
        answers = json.loads(ready)
        self._replicas: list[str] = answers["replicas"]
        self.ports: list[str] = answers.get("ports", [])
        self.cli = Cli(binary, socket=answers["api"])

    def guest(self, replica: int = 0) -> Client:
        """The guest API of the replica's sandbox as it runs now. After the
        sandbox ends, the client's requests fail, as those of its program do."""
        return Client(self._socket(replica))

    def kill(self, replica: int = 0) -> None:
        """End the replica's sandbox without a word, as a crash does, and
        return once its next attempt answers."""
        before = self._socket(replica)
        self.cli.json("fault", "kill", f"workload/{self.name}/{replica}")
        deadline = time.monotonic() + RESTART_TIMEOUT
        while self._socket(replica) == before:
            if time.monotonic() >= deadline:
                raise TimedOut(f"replica {replica} didn't start again")
            time.sleep(RETRY_INTERVAL)

    def _socket(self, replica: int) -> str:
        # The replica's socket leads to its attempt's, and to none between two.
        deadline = time.monotonic() + RESTART_TIMEOUT
        while True:
            with contextlib.suppress(FileNotFoundError):
                return os.path.realpath(self._replicas[replica], strict=True)
            if time.monotonic() >= deadline:
                raise TimedOut(f"replica {replica} doesn't run")
            time.sleep(RETRY_INTERVAL)

    def close(self) -> None:
        self._process.stdin.close()
        self._process.wait()
        self._process.stdout.close()
        self._errors.close()

    def __enter__(self) -> "Simulator":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
