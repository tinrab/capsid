"""Remote-host identity and owned SSH-process discovery."""

import os
from pathlib import Path


def identity():
    return {
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "machine_id": Path("/etc/machine-id").read_text().strip(),
    }


def distinct(client, server):
    return all(
        client.get(key) and server.get(key) and client[key] != server[key]
        for key in ("boot_id", "machine_id")
    )


def own_ssh(config, controls):
    candidates = []
    for path in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            argv = path.read_bytes().split(b"\0")
            if Path(os.fsdecode(argv[0])).name != "ssh" and not argv[0].startswith(
                b"ssh:"
            ):
                continue
            owned = os.fsencode(config) in argv
            if owned and b"-S" in argv:
                controls.add(argv[argv.index(b"-S") + 1])
            fields = (path.parent / "stat").read_text().rsplit(") ", 1)[1].split()
            if fields[0] != "Z":
                candidates.append(
                    (
                        argv,
                        owned,
                        {"pid": int(path.parent.name), "start_ticks": int(fields[19])},
                    )
                )
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            pass
    return [
        record
        for argv, owned, record in candidates
        if owned or any(control in b" ".join(argv) for control in controls)
    ]
