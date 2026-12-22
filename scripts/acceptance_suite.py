"""The frame every acceptance suite runs in: the host check, its directories, its
report, its cleanup, and its exit code."""

import contextlib
import os
import shutil
import sys
import traceback
from pathlib import Path

import scratch
from acceptance_report import Report
from host_prerequisites import prerequisites
from repository import REPO as REPO

# A suite exits 77 when the host cannot run it; the runner reports it as BLOCKED.
BLOCKED = 77

GIB = 1024**3


def remove(root):
    """Remove a suite's state, opening the directories this user owns that a
    killed sandbox left without permissions, such as an overlay's work
    directory."""
    try:
        shutil.rmtree(root)
    except PermissionError:
        for directory, names, _ in os.walk(root):
            for name in names:
                child = os.path.join(directory, name)
                if not os.path.islink(child):
                    os.chmod(child, 0o700)
        shutil.rmtree(root)


class Blocked(Exception):
    """The host lacks something the suite needs, found after the suite started."""


@contextlib.contextmanager
def suite(
    args,
    *,
    requires=prerequisites,
    scratch_dir="/var/tmp",
    free_disk_gib=0,
    **fields,
):
    """Run one suite and end the process with its exit code.

    `requires()` names what the host is missing, or returns None; the suite
    then exits 77 before it creates anything. `requires=None` skips the check.
    `free_disk_gib` is what the scratch directory's disk must have free.

    Yields the `Report`, with the new report directory as `report.directory` and
    a private scratch directory under `scratch_dir` as `report.root`. An exception in the body fails
    the report, and `Blocked` exits 77. Then the callbacks given to
    `report.defer` run in reverse order; one that raises fails the report and
    the rest still run. The scratch directory is removed only after a pass, and
    the saved report decides the exit code.
    """
    if requires is not None and (reason := requires()):
        print(f"BLOCKED: {reason}", file=sys.stderr)
        raise SystemExit(BLOCKED)
    directory = args.report_dir.resolve()
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    # Linux allows the path of a guest's socket 107 bytes, and a jail's
    # directories take most of them.
    root = Path(scratch.mkdtemp(prefix="c", default_dir=scratch_dir))
    report = Report(
        directory,
        root,
        capsid=getattr(args, "capsid", None),
        assets=getattr(args, "assets", None),
        state_root=str(root),
        **fields,
    )
    blocked = None
    try:
        free = shutil.disk_usage(root).free // GIB
        if free < free_disk_gib:
            raise Blocked(f"{root} has {free} GiB free and needs {free_disk_gib}")
        yield report
    except Blocked as error:
        blocked = str(error)
        report["blocked"] = blocked
        report.fail()
    except Exception:
        report["error"] = traceback.format_exc()
        report.fail()
        print(report["error"], file=sys.stderr, flush=True)
    finally:
        errors = report.close()
        if errors:
            report["cleanup_error"] = "\n".join(errors)
            report.fail()
            print(report["cleanup_error"], file=sys.stderr, flush=True)
        elif report.passed or blocked is not None:
            # A guest or container may leave files this user cannot remove;
            # the checks passed, so the leftover state is only reported.
            try:
                remove(root)
                report["state_removed"] = True
            except OSError as error:
                report["state_removed"] = False
                print(f"cannot remove {root}: {error}", file=sys.stderr)
        report.save()
    if blocked is not None:
        print(f"BLOCKED: {blocked}", file=sys.stderr)
        raise SystemExit(BLOCKED)
    if not report.passed:
        print(f"FAILED: see {report.path}", file=sys.stderr)
    raise SystemExit(0 if report.passed else 1)
