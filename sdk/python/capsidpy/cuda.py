"""Move what a process has on its GPU into normal memory, and back.

`python3 -m capsidpy.cuda save PID` and `... restore PID`, with the driver's own
interface. A sandbox can only be saved while nothing of it is on a GPU. The
driver does this for another process only, so the runner starts this one.
"""

import ctypes
import sys

LIBRARY = "libcuda.so.1"
STEPS = {
    "save": ("cuCheckpointProcessLock", "cuCheckpointProcessCheckpoint"),
    "restore": ("cuCheckpointProcessRestore", "cuCheckpointProcessUnlock"),
}


def main():
    direction, pid = sys.argv[1:]
    driver = ctypes.CDLL(LIBRARY)
    for number, name in enumerate(STEPS[direction]):
        status = getattr(driver, name)(int(pid), None)
        if status != 0:
            if direction == "save" and number == 1:
                driver.cuCheckpointProcessUnlock(int(pid), None)
            return f"{name} failed with the CUDA error {status}"
    return None


if __name__ == "__main__":
    sys.exit(main())
