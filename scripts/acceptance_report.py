"""The report.json every acceptance suite writes into its report directory."""

import json
import sys
import traceback
from pathlib import Path

from guest_images import digest
from repository import source_digest

SCHEMA_VERSION = 1

# How long a command that only describes a failure may take.
DIAGNOSE_TIMEOUT = 60


class Report(dict):
    """One suite run's report: its checks, input digests, and result.

    `result` starts as "failed" and becomes "pass" only when the suite says so.
    Extra fields are plain dict items.
    """

    def __init__(self, directory, root, *, capsid=None, assets=None, **fields):
        super().__init__(
            schema_version=SCHEMA_VERSION,
            result="failed",
            checks=[],
            driver_sha256=digest(Path(sys.modules["__main__"].__file__)),
            source_sha256=source_digest(),
        )
        if capsid is not None:
            self["binary_sha256"] = digest(capsid)
        if assets is not None:
            self["guest_assets_sha256"] = digest(assets)
        self.update(fields)
        self.directory = Path(directory)
        self.path = self.directory / "report.json"
        self.root = root
        self.deferred = []

    @property
    def checks(self):
        return self["checks"]

    @property
    def passed(self):
        return self["result"] == "pass"

    def state(self, name="s"):
        """A new private directory in the scratch directory, for a daemon's state."""
        path = self.root / name
        path.mkdir(mode=0o700)
        return path

    def check(self, name, condition=True, *, save=False):
        """Record the check `name`, a sentence, which fails the suite unless
        `condition` holds."""
        if not condition:
            raise AssertionError(name)
        self["checks"].append(name)
        if save:
            self.save()
        print(f"PASS: {name}", flush=True)

    def succeed(self):
        self["result"] = "pass"

    def fail(self):
        self["result"] = "failed"

    def defer(self, callback, *args, **kwargs):
        """Run `callback` when the suite ends, before callbacks deferred earlier."""
        self.deferred.append((callback, args, kwargs))
        return callback

    def diagnose(self, session, commands):
        """When the suite fails, record what the CLI answers to each of
        `commands`, a dict from a key of the report to the arguments of a command,
        while the daemon of `session` still runs."""

        def answer(argv):
            try:
                result = session.execute(
                    "--json", *argv, expected=None, timeout=DIAGNOSE_TIMEOUT
                )
                return json.loads(result.stdout) if result.stdout else result.stderr
            except Exception as error:
                return repr(error)

        @self.defer
        def record():
            if not self.passed and session.running:
                self.update({key: answer(argv) for key, argv in commands.items()})

    def keep_logs(self, session):
        """When the suite fails, keep the record and the logs of every instance."""

        @self.defer
        def save():
            if not self.passed and session.running:
                session.save_instances()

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
