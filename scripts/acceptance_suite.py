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
from host_prerequisites import jailed, prerequisites

REPO = Path(__file__).resolve().parent.parent

# A suite exits 77 when the host cannot run it; the runner reports it as BLOCKED.
BLOCKED = 77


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
    prefix="capsid-",
    *,
    requires=prerequisites,
    scratch_dir="/var/tmp",
    **fields,
):
    """Run one suite and end the process with its exit code.

    `requires()` names what the host is missing, or returns None; the suite
    then exits 77 before it creates anything. `requires=None` skips the check.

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
    if jailed():
        # The jail's directories make the paths of a guest's sockets longer, and
        # Linux allows them 107 bytes.
        prefix = "c"
    root = Path(scratch.mkdtemp(prefix=prefix, default_dir=scratch_dir))
    capsid = getattr(args, "capsid", None)
    report = Report(directory, capsid=capsid, state_root=str(root), **fields)
    report.root = root
    blocked = None
    try:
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
        if report.passed and not errors:
            # A guest or container may leave files this user cannot remove;
            # the checks passed, so the leftover state is only reported.
            try:
                remove(root)
                report["state_removed"] = True
            except OSError as error:
                report["state_removed"] = False
                print(f"cannot remove {root}: {error}", file=sys.stderr)
        if errors:
            recorded = [report["cleanup_error"]] if "cleanup_error" in report else []
            report["cleanup_error"] = "\n".join([*recorded, *errors])
            report.fail()
            print(report["cleanup_error"], file=sys.stderr, flush=True)
        report.save()
    if blocked is not None:
        print(f"BLOCKED: {blocked}", file=sys.stderr)
        raise SystemExit(BLOCKED)
    if not report.passed:
        print(f"FAILED: see {report.path}", file=sys.stderr)
    raise SystemExit(0 if report.passed else 1)
