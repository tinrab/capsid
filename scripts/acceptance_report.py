"""The report.json every acceptance suite writes into its report directory."""

import json
import sys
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
        self.path = Path(directory) / "report.json"

    @property
    def checks(self):
        return self["checks"]

    @property
    def passed(self):
        return self["result"].endswith("pass")

    def checked(self, label, *, save=False):
        self["checks"].append(label)
        if save:
            self.save()
        print(f"PASS: {label}", flush=True)

    def succeed(self, diagnostic=False):
        self["result"] = "diagnostic_pass" if diagnostic else "pass"

    def fail(self):
        self["result"] = "failed"

    def save(self):
        self.path.write_text(json.dumps(self, indent=2) + "\n")
