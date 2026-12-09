"""The report.json every acceptance suite writes into its report directory."""

import json
import sys
import traceback
from pathlib import Path

from guest_images import digest

SCHEMA_VERSION = 1


class Report(dict):
    """One suite run's report: its checks, input digests, and result.

    `result` starts as "failed" and becomes "pass", or "diagnostic_pass" for an
    unjailed run, only when the suite says so. Extra fields are plain dict items.
    """

    def __init__(self, directory, *, capsid=None, **fields):
        super().__init__(
            schema_version=SCHEMA_VERSION,
            result="failed",
            checks=[],
            driver_sha256=digest(Path(sys.modules["__main__"].__file__)),
        )
        if capsid is not None:
            self["binary_sha256"] = digest(capsid)
        self.update(fields)
        self.directory = Path(directory)
        self.path = self.directory / "report.json"
        self.root = None
        self.deferred = []

    @property
    def checks(self):
        return self["checks"]

    @property
    def passed(self):
        return self["result"].endswith("pass")

    def check(self, name, condition=True, *, save=False):
        """Record the check `name`, which fails the suite unless `condition` holds."""
        if not condition:
            raise AssertionError(name)
        self["checks"].append(name)
        if save:
            self.save()
        print(f"PASS: {name}", flush=True)

    def succeed(self, diagnostic=False):
        self["result"] = "diagnostic_pass" if diagnostic else "pass"

    def fail(self):
        self["result"] = "failed"

    def defer(self, callback, *args, **kwargs):
        """Run `callback` when the suite ends, before callbacks deferred earlier."""
        self.deferred.append((callback, args, kwargs))
        return callback

    def close(self):
        """Run the deferred callbacks and return the tracebacks of those that raised."""
        errors = []
        while self.deferred:
            callback, args, kwargs = self.deferred.pop()
            try:
                callback(*args, **kwargs)
            except Exception:
                errors.append(traceback.format_exc())
        return errors

    def save(self):
        self.path.write_text(json.dumps(self, indent=2) + "\n")
