"""Correlate group reservations with actual application VMM process identities."""

import json
import sqlite3
import threading
import time
import traceback
from collections import Counter
from pathlib import Path

from acceptance_process import identity, process, stat


class GroupObserver:
    def __init__(self, controller, workers):
        self.controller, self.workers = controller, workers
        self.stopped = threading.Event()
        self.error = None
        self.seen = {}
        self.management = {}
        self.events = []
        self.peak_vms = Counter()
        self.peak_slots = Counter()
        self.attempt_groups = {}
        self.attempt_instances = {}
        self.reservations = {}
        self.ready = {}
        self.samples = 0
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _sample(self, connection):
        actual = []
        for entry in Path("/proc").glob("[0-9]*"):
            try:
                if (entry / "comm").read_text().strip() != "firecracker":
                    continue
                # A VMM's own arguments name paths in its root; the task that
                # supervises it names the worker's state directory.
                parent = Path("/proc", stat(entry.name)[1])
                arguments = (parent / "cmdline").read_text().split("\0")
                if not {"--state-dir", "--attempt"} <= set(arguments):
                    continue
                state = arguments[arguments.index("--state-dir") + 1]
                attempt = arguments[arguments.index("--attempt") + 1]
                for worker in self.workers:
                    if state == str(worker.root):
                        record = identity(int(entry.name))
                        actual.append((attempt, record, worker.root))
            except (FileNotFoundError, ProcessLookupError):
                continue
        # Creation commits before fork. Refresh after enumerating processes so a
        # newly accepted VM cannot be mistaken for an unowned process.
        observed_at = time.monotonic()
        for instance, attempt, group, state in connection.execute(
            "SELECT json_extract(record,'$.id'),json_extract(record,'$.attempt'),json_extract(record,'$.job_group'),json_extract(record,'$.observed.kind') FROM instances"
        ):
            self.attempt_groups[attempt] = group
            self.attempt_instances[attempt] = instance
            if state == "running":
                self.ready.setdefault(attempt, observed_at)
        for workload, group, run, order in connection.execute(
            "SELECT workload,group_id,slot_run,slot_order FROM job_group_members WHERE slot_run IS NOT NULL"
        ):
            self.reservations.setdefault(
                f"{workload}/{order}",
                {
                    "workload": workload,
                    "group": group,
                    "run": run,
                    "order": order,
                    "first_observed": observed_at,
                },
            )
        groups = {}
        for (record,) in connection.execute("SELECT record FROM job_groups"):
            group = json.loads(record)
            groups[group["id"]] = group["spec"]["concurrency"]
        slots = dict(
            connection.execute(
                "SELECT group_id,COUNT(*) FROM job_group_members WHERE slot_run IS NOT NULL GROUP BY group_id"
            )
        )
        counts = Counter()
        live = []
        for attempt, record, worker in actual:
            if not process(record):
                continue
            if attempt not in self.attempt_groups:
                path = worker / "management" / attempt / "job.json"
                try:
                    job = json.loads(path.read_bytes())
                except FileNotFoundError:
                    if not process(record):
                        continue
                    raise AssertionError(
                        f"live VMM has neither an application record nor a management grant: {attempt}"
                    ) from None
                # capsid-model/src/versions.rs: STATE_RECORD
                assert job["schema_version"] == 3, job["schema_version"]
                assert job["config"]["purpose"]["kind"] == "files", job["config"]
                assert job["config"]["attempt"] == attempt
                assert (
                    job["instance"]
                    == job["config"]["instance"]
                    == self.attempt_instances.get(job["source_attempt"])
                )
                self.management[attempt] = {
                    **record,
                    "worker": worker.name,
                    "instance": job["instance"],
                    "source_attempt": job["source_attempt"],
                }
                continue
            assert attempt in self.attempt_groups, (
                f"application VMM has no accepted instance: {attempt}"
            )
            group = self.attempt_groups[attempt]
            if group is None:
                continue
            counts[group] += 1
            live.append(attempt)
            self.seen.setdefault(
                attempt,
                {
                    **record,
                    "group": group,
                    "worker": worker.name,
                    "first_observed": observed_at,
                },
            )
        for group, limit in groups.items():
            assert counts[group] <= limit, (
                "actual VMM limit exceeded",
                group,
                counts[group],
                limit,
            )
            assert slots.get(group, 0) <= limit, (
                "durable slot limit exceeded",
                group,
                slots[group],
                limit,
            )
            self.peak_vms[group] = max(self.peak_vms[group], counts[group])
            self.peak_slots[group] = max(self.peak_slots[group], slots.get(group, 0))
        event = {"live_attempts": sorted(live), "slots": slots}
        if not self.events or any(self.events[-1][key] != event[key] for key in event):
            assert len(self.events) < 4096, (
                "group observation history exceeded its bound"
            )
            self.events.append({"monotonic": time.monotonic(), **event})
        self.samples += 1

    def _run(self):
        try:
            with sqlite3.connect(
                f"file:{self.controller / 'controller.db'}?mode=ro", uri=True
            ) as connection:
                while not self.stopped.is_set():
                    self._sample(connection)
                    self.stopped.wait(0.05)
        except Exception:
            self.error = traceback.format_exc()

    def check(self):
        if self.error:
            raise RuntimeError(self.error)

    def stop(self):
        self.stopped.set()
        self.thread.join(timeout=10)
        assert not self.thread.is_alive(), "group observer did not stop"
        return {
            "error": self.error,
            "samples": self.samples,
            "actual_vmm_identities": self.seen,
            "management_vmm_identities": self.management,
            "reservation_observations": self.reservations,
            "application_running_observations": self.ready,
            "sample_interval_seconds": 0.05,
            "peak_application_vms": dict(self.peak_vms),
            "peak_slots": dict(self.peak_slots),
            "events": self.events,
        }
