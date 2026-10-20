"""Global memory pressure restricted to the owned disposable worker VM."""

import json
import os
import subprocess
import sys
from pathlib import Path

PROGRAM = r"""
import json, os, sys, time
from pathlib import Path
root = Path(sys.argv[1])
state = root / "memory-state.json"

def memory():
    values = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    return {name: int(values[name].split()[0]) * 1024 for name in ["MemTotal", "MemAvailable"]}

def oom():
    return int(dict(line.split() for line in Path("/proc/vmstat").read_text().splitlines())["oom_kill"])

process = {"pid": os.getpid(), "start_ticks": int(Path("/proc/self/stat").read_text().rsplit(") ", 1)[1].split()[19]), "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
Path("/proc/self/oom_score_adj").write_text("1000")
assert Path("/proc/self/oom_score_adj").read_text().strip() == "1000"
record = {"process": process, "before": memory(), "oom_before": oom(), "oom_score_adj": 1000}

def publish(phase, allocated):
    record.update(phase=phase, allocated_bytes=allocated, memory=memory())
    temporary = state.with_suffix(".tmp")
    temporary.write_text(json.dumps(record))
    temporary.chmod(0o600)
    os.replace(temporary, state)

chunks = []
allocated = 0
publish("allocating", allocated)
while memory()["MemAvailable"] > 512 * 1024**2:
    block = bytearray(32 * 1024**2)
    block[::4096] = b"x" * (len(block) // 4096)
    chunks.append(block)
    allocated += len(block)
    assert allocated < 6 * 1024**3
    time.sleep(0.05)
publish("pressured", allocated)
deadline = time.monotonic() + 120
while not (root / "memory-trigger").exists():
    if (root / "memory-release").exists():
        sys.exit(0)
    if time.monotonic() >= deadline:
        raise RuntimeError("pressure hold expired without an owned trigger")
    time.sleep(0.05)
publish("triggered", allocated)
while allocated < 6 * 1024**3:
    block = bytearray(32 * 1024**2)
    block[::4096] = b"x" * (len(block) // 4096)
    chunks.append(block)
    allocated += len(block)
    time.sleep(0.05)
raise RuntimeError("allocation bound reached without the expected kernel OOM")
"""


def operate(mode, root, token):
    unit = "cell-memory-pressure-" + token + ".service"

    def control(*args, check=True):
        return subprocess.run(
            ["systemctl", "--user", *args],
            capture_output=True,
            text=True,
            timeout=20,
            check=check,
        )

    if mode == "memory_start":
        assert os.uname().nodename == "cell-qualification-node"
        detected = subprocess.run(
            ["systemd-detect-virt", "--vm"], capture_output=True, text=True, check=True
        )
        assert detected.stdout.strip() in {"kvm", "qemu"}
        total = (
            int(
                dict(
                    line.split(":", 1)
                    for line in Path("/proc/meminfo").read_text().splitlines()
                )["MemTotal"].split()[0]
            )
            * 1024
        )
        assert 3 * 1024**3 <= total <= 5 * 1024**3
        assert len(Path("/proc/swaps").read_text().splitlines()) == 1
        program = root / "memory-pressure.py"
        assert not program.exists(), "memory pressure already started"
        program.write_text(PROGRAM)
        subprocess.run(
            [
                "systemd-run",
                "--user",
                "--unit",
                unit,
                "--service-type=exec",
                "--property=KillMode=control-group",
                "--property=OOMPolicy=stop",
                f"--property=StandardOutput=append:{root / 'memory-pressure.log'}",
                f"--property=StandardError=append:{root / 'memory-pressure.log'}",
                sys.executable,
                str(program),
                str(root),
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=20,
        )
        return {"unit": unit, "memory_total_bytes": total}
    if mode == "memory_trigger":
        (root / "memory-trigger").write_text(token)
        return {"triggered": True}
    if mode == "memory_cleanup":
        control("stop", unit, check=False)
        control("reset-failed", unit, check=False)
        control("daemon-reload", check=False)
        return {"stopped": True}
    assert mode == "memory_status"
    path = root / "memory-state.json"
    record = json.loads(path.read_text()) if path.exists() else None
    values = dict(
        line.split("=", 1)
        for line in control(
            "show",
            unit,
            "--property=MainPID,ExecMainCode,ExecMainStatus,Result",
            check=False,
        ).stdout.splitlines()
        if "=" in line
    )
    return {
        "state": record,
        "service": values,
        "oom_kill": int(
            dict(
                line.split() for line in Path("/proc/vmstat").read_text().splitlines()
            )["oom_kill"]
        ),
    }
