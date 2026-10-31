"""Production-path fault and filesystem cases within the existing three-VM lab."""

import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from acceptance_process import process, resources

PROC_COMMAND = (
    "for p in /proc/[0-9]*/cmdline; do "
    "if args=$(/bin/busybox tr '\\000' ' ' < \"$p\"); then "
    'printf \'%s %s\\n\' "$p" "$args"; fi; done'
)


class WorkspaceFaults:
    def __init__(self, session, root, report, checked):
        self.session, self.root, self.report, self.checked = (
            session,
            root,
            report,
            checked,
        )
        self.flags = root / "faults"
        self.flags.mkdir(exist_ok=True, mode=0o700)
        self.armed = []

    def execute(self, name, *argv, expected=0):
        return self.session.command("exec", name, "--", *argv, expected=expected)

    def shell(self, name, command, *, expected=0):
        return self.execute(name, "/bin/sh", "-c", command, expected=expected)

    def workspace(self, target):
        return json.loads(self.session.command("workspace", "inspect", target))[
            "workspace"
        ]

    def attachment(self, value):
        return json.loads(self.session.command("workspace", "attachment", value["id"]))

    def mounted(self, value, *, fresh=None):
        return self.session.wait(
            lambda: (
                current
                if (current := self.attachment(value))["execution"]["mount"]["kind"]
                == "mounted"
                and (fresh is None or current["execution"]["id"] != fresh)
                else None
            ),
            timeout=40,
        )

    def arm(self, name, *, hold=False):
        flag = self.flags / name
        flag.with_suffix(".reached").unlink(missing_ok=True)
        flag.touch(mode=0o600)
        if hold:
            flag.with_suffix(".hold").touch(mode=0o600)
        self.armed.append(flag)
        return flag

    def reached(self, flag):
        record = self.session.wait(
            lambda: json.loads(flag.with_suffix(".reached").read_text()), timeout=12
        )
        self.report.setdefault("lost_reply_checkpoints", []).append(
            {"name": flag.name, **record}
        )
        return record

    def release(self, flag):
        flag.unlink(missing_ok=True)
        flag.with_suffix(".hold").unlink(missing_ok=True)

    def attach(
        self, workspace, instance, target, *, write=False, request=None, wait=True
    ):
        value = json.loads(
            self.session.command(
                "workspace",
                "attach",
                workspace,
                "--instance",
                instance,
                "--attempt",
                self.session.inspect(instance)["attempt"],
                "--target",
                target,
                *(["--write"] if write else []),
                *(["--request-id", request] if request else []),
            )
        )
        return self.mounted(value) if wait else value

    def detach(self, value, *, revoke=False):
        self.session.command(
            "workspace", "detach", value["id"], *(["--revoke"] if revoke else [])
        )
        return self.session.wait(
            lambda: (
                current
                if (current := self.attachment(value))["execution"]["mount"]["kind"]
                == "detached"
                and current["execution"]["grant"]["kind"] == "revoked"
                else None
            ),
            timeout=30,
        )

    def remove(self, value):
        self.session.command("workspace", "rm", value["id"])
        self.session.wait(
            lambda: self.workspace(value["id"])["state"]["kind"] == "removed",
            timeout=30,
        )

    def rpc_recovery(self, reader, writer):
        create_flag = self.arm("workspace_create_reply")
        request = str(uuid.uuid4())
        create = (
            "workspace",
            "create",
            "fault-io",
            "--storage",
            "storage",
            "--size-mib",
            1,
            "--inodes",
            32,
            "--request-id",
            request,
        )
        value = json.loads(self.session.command(*create))
        assert self.reached(create_flag)["binding"] == value["id"]
        assert self.workspace(value["id"])["state"]["kind"] == "creating"
        self.shell("storage", f"test -d /storage/workspaces/{value['id']}/data")
        assert json.loads(self.session.command(*create))["id"] == value["id"]
        self.session.command(
            "workspace",
            "create",
            "conflicting-fault",
            "--storage",
            "storage",
            "--request-id",
            request,
            expected=1,
        )
        self.release(create_flag)
        self.session.wait(
            lambda: self.workspace(value["id"])["state"]["kind"] == "ready", timeout=20
        )

        grant_flag = self.arm("workspace_grant_reply")
        nonce = str(uuid.uuid4())
        attached = self.attach(
            "fault-io", "parent", "/workspaces/fault", request=nonce, wait=False
        )
        grant = self.reached(grant_flag)["binding"]
        assert self.attachment(attached)["execution"]["grant"]["kind"] == "granting"
        assert (
            self.attach(
                "fault-io", "parent", "/workspaces/fault", request=nonce, wait=False
            )["id"]
            == attached["id"]
        )
        mount_flag = self.arm(f"workspace_mount_reply-{grant}", hold=True)
        self.release(grant_flag)
        assert self.reached(mount_flag)["binding"] == grant
        assert self.attachment(attached)["execution"]["mount"]["kind"] == "mounting"
        self.session.wait(
            lambda: (
                self.shell(
                    "parent",
                    '/bin/busybox awk \'$2 == "/workspaces/fault" && $3 == "fuse.sshfs" { print $2 }\' /proc/mounts',
                ).strip()
                == "/workspaces/fault"
            )
        )
        attempts = {
            name: self.session.inspect(name)["attempt"]
            for name in ("parent", "child", "storage")
        }
        identities = [
            json.loads((self.root / "attempts" / attempt / "status.json").read_text())[
                "vmm"
            ]["process"]
            for attempt in attempts.values()
        ]
        self.session.crash_daemon()
        assert all(process(identity) for identity in identities)
        self.release(mount_flag)
        self.session.start()
        reader = self.mounted(reader, fresh=reader["execution"]["id"])
        writer = self.mounted(writer, fresh=writer["execution"]["id"])
        attached = self.mounted(attached, fresh=grant)
        assert all(
            self.session.inspect(name)["attempt"] == attempt
            for name, attempt in attempts.items()
        )
        self.execute(
            "parent",
            "/bin/workspace-probe",
            "assert-data-denied",
            attached["id"],
            grant,
        )
        assert self.execute("parent", "cat", "/workspaces/alpha/result") == "first"
        self.checked(
            "lost create and grant replies replay original identities; controller crash during a dispatched mount preserves all three VMs and rejects stale authority"
        )

        grant = attached["execution"]["id"]
        unmount_flag = self.arm(f"workspace_unmount_reply-{grant}")
        revoke_flag = self.arm(f"workspace_revoke_reply-{grant}")
        nonce = str(uuid.uuid4())
        command = ("workspace", "detach", attached["id"], "--request-id", nonce)
        self.session.command(*command)
        assert self.reached(unmount_flag)["binding"] == grant
        assert self.attachment(attached)["execution"]["grant"]["kind"] == "active"
        self.session.command(*command)
        self.session.command(*command, "--revoke", expected=1)
        self.release(unmount_flag)
        assert self.reached(revoke_flag)["binding"] == grant
        assert self.attachment(attached)["execution"]["grant"]["kind"] == "revoking"
        self.release(revoke_flag)
        self.session.wait(
            lambda: (
                self.attachment(attached)["execution"]["grant"]["kind"] == "revoked"
            ),
            timeout=20,
        )
        self.checked(
            "lost unmount and revoke responses retain pending ownership until acknowledged replay and conflicting receipt reuse is rejected"
        )

        delete_flag = self.arm("workspace_delete_reply")
        removal = str(uuid.uuid4())
        remove = ("workspace", "rm", value["id"], "--request-id", removal)
        self.session.command(*remove)
        assert self.reached(delete_flag)["binding"] == value["id"]
        assert self.workspace(value["id"])["state"]["kind"] == "deleting"
        self.shell("storage", f"test ! -e /storage/workspaces/{value['id']}")
        self.session.command(*remove)
        self.release(delete_flag)
        self.session.wait(
            lambda: self.workspace(value["id"])["state"]["kind"] == "removed",
            timeout=20,
        )
        assert json.loads(self.session.command(*create))["id"] == value["id"]
        replacement = json.loads(
            self.session.command(
                "workspace",
                "create",
                "fault-io",
                "--storage",
                "storage",
                "--size-mib",
                1,
                "--inodes",
                32,
            )
        )
        assert replacement["id"] != value["id"] and replacement["uid"] > value["uid"]
        assert json.loads(self.session.command(*create))["id"] == value["id"]
        self.session.wait(
            lambda: self.workspace(replacement["id"])["state"]["kind"] == "ready",
            timeout=20,
        )
        self.remove(replacement)
        self.checked(
            "lost deletion response cannot release or reuse identity early; old creation replay cannot resurrect data or retarget a reused name"
        )
        return reader, writer

    def publication(self):
        payloads = ["a" * 4096, "b" * 4096]
        self.execute(
            "child",
            "/bin/workspace-probe",
            "publish",
            "/workspaces/alpha/atomic",
            payloads[0],
        )

        def publish_generations():
            for generation in range(32):
                self.execute(
                    "child",
                    "/bin/workspace-probe",
                    "publish",
                    "/workspaces/alpha/atomic",
                    payloads[generation % 2],
                )

        reopens = 0
        observed = set()
        with ThreadPoolExecutor(max_workers=1) as executor:
            writes = executor.submit(publish_generations)
            deadline = time.monotonic() + 30
            while not writes.done():
                assert time.monotonic() < deadline, (
                    "concurrent publication exceeded deadline"
                )
                content = self.execute("parent", "cat", "/workspaces/alpha/atomic")
                assert content in payloads, "reader saw a partial or mixed generation"
                observed.add(content)
                reopens += 1
            writes.result()
        assert reopens >= 2 and len(observed) == 2, (
            "reader did not observe both generations during concurrent publication"
        )
        self.report["atomic_publication"] = {
            "writes": 32,
            "concurrent_reader_reopens": reopens,
            "complete_generations_observed": len(observed),
        }
        delays = []
        for generation in range(8):
            payload = f"{generation}:" + "x" * 512
            self.execute(
                "child",
                "/bin/workspace-probe",
                "publish",
                "/workspaces/alpha/atomic",
                payload,
            )
            started = time.monotonic()
            self.session.wait(
                lambda: (
                    self.execute("parent", "cat", "/workspaces/alpha/atomic") == payload
                )
            )
            delays.append(time.monotonic() - started)
            for part in ("a", "b"):
                self.execute(
                    "child",
                    "/bin/workspace-probe",
                    "publish",
                    f"/workspaces/alpha/part-{generation}-{part}",
                    f"{generation}-{part}",
                )
            self.execute(
                "child",
                "/bin/workspace-probe",
                "publish",
                "/workspaces/alpha/manifest",
                str(generation),
            )
            observed = self.execute("parent", "cat", "/workspaces/alpha/manifest")
            assert observed == str(generation)
            for part in ("a", "b"):
                assert (
                    self.execute(
                        "parent", "cat", f"/workspaces/alpha/part-{observed}-{part}"
                    )
                    == f"{observed}-{part}"
                )
        self.report["publication_visibility_seconds"] = {
            "samples": delays,
            "maximum": max(delays),
            "scope": "writer fsync/rename followed by reader reopen; includes CLI and guest RPC",
        }
        self.shell("child", "echo private > /state/child-private")
        self.shell("parent", "test ! -e /state/child-private")
        self.checked(
            "flushed atomic file replacement and manifest-last multi-file publication are visible on reader reopen while private child files remain inaccessible"
        )

    def helper_crash(self, reader, writer):
        attempts = {
            name: self.session.inspect(name)["attempt"]
            for name in ("parent", "child", "storage")
        }
        for _ in range(3):
            grant = writer["execution"]["id"]
            # Hold the server's fencing response so guest cleanup cannot hide
            # the failed mount before we observe it. The RPC deadline still applies.
            flag = self.arm(f"workspace_revoke_reply-{grant}", hold=True)
            listing = self.shell("child", PROC_COMMAND)
            self.report.setdefault("helper_process_listings", []).append(listing)
            pids = [
                int(row.split()[0].split("/")[2])
                for row in listing.splitlines()
                if f"workspace-client {grant} " in row
            ]
            assert len(pids) == 1, f"expected one helper for {grant}: {listing}"
            pid = pids[0]
            assert pid > 1
            self.shell("child", f"/bin/busybox kill -KILL {pid}")
            assert self.reached(flag)["binding"] == grant
            assert self.attachment(writer)["execution"]["grant"]["kind"] == "revoking"
            self.execute(
                "child",
                "/bin/workspace-probe",
                "assert-disconnected",
                "/workspaces/alpha/result",
            )
            self.execute(
                "child",
                "/bin/workspace-probe",
                "publish",
                "/workspaces/alpha/underlay-denied",
                "forbidden",
                expected=1,
            )
            self.release(flag)
            writer = self.mounted(writer, fresh=grant)
            assert self.execute("parent", "cat", "/workspaces/alpha/result") == "first"
        assert all(
            self.session.inspect(name)["attempt"] == attempt
            for name, attempt in attempts.items()
        )
        self.checked(
            "independent mount-helper SIGKILL leaves failed FUSE I/O and a non-writable target until fenced cleanup; three recoveries preserve VM attempts and files"
        )
        return reader, writer

    def data_loss(self, reader, writer):
        attempts = {
            name: self.session.inspect(name)["attempt"]
            for name in ("parent", "child", "storage")
        }
        grant = writer["execution"]["id"]
        owned = json.loads(
            self.execute(
                "storage",
                "/bin/workspace-probe",
                "journal-session",
                "/storage/.cell/journal.json",
                grant,
            )
        )
        pid, ticks = int(owned["pid"]), int(owned["start_ticks"])
        assert pid > 1 and ticks > 0
        ready, release = f"/state/open-ready-{grant}", f"/state/open-release-{grant}"
        flag = self.arm(f"workspace_revoke_reply-{grant}", hold=True)
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(
                self.execute,
                "child",
                "/bin/workspace-probe",
                "assert-open-disconnected",
                "/workspaces/alpha/result",
                ready,
                release,
            )
            try:
                self.session.wait(
                    lambda: (
                        self.shell("child", f"if test -f {ready}; then cat {ready}; fi")
                        == "ready"
                    ),
                    timeout=10,
                )
                self.shell(
                    "storage",
                    f"test \"$(/bin/busybox awk '{{print $22}}' /proc/{pid}/stat)\" = {ticks} && /bin/busybox kill -KILL {pid}",
                )
                assert self.reached(flag)["binding"] == grant
                assert (
                    self.attachment(writer)["execution"]["grant"]["kind"] == "revoking"
                )
                assert self.workspace("shared")["state"]["kind"] == "ready"
                assert (
                    self.execute("parent", "cat", "/workspaces/alpha/result") == "first"
                )
                self.session.command(
                    "workspace",
                    "attach",
                    "shared",
                    "--instance",
                    "parent",
                    "--attempt",
                    attempts["parent"],
                    "--target",
                    "/workspaces/blocked-data-writer",
                    "--write",
                    expected=1,
                )
                self.execute(
                    "child",
                    "/bin/workspace-probe",
                    "assert-disconnected",
                    "/workspaces/alpha/result",
                )
                self.execute(
                    "child",
                    "/bin/workspace-probe",
                    "publish",
                    "/workspaces/alpha/data-loss-denied",
                    "forbidden",
                    expected=1,
                )
            finally:
                self.execute("child", "touch", release)
            pending.result(timeout=5)
        self.release(flag)
        writer = self.mounted(writer, fresh=grant)
        assert self.mounted(reader)["execution"]["id"] == reader["execution"]["id"]
        assert all(
            self.session.inspect(name)["attempt"] == attempt
            for name, attempt in attempts.items()
        )
        self.report["data_only_loss"] = {
            "grant": grant,
            "storage_session": owned,
            "storage_attempt": attempts["storage"],
            "scope": "SIGKILL of one identity-checked SFTP session; service control and the other data session remain live; an already-open file returns failed I/O",
        }
        self.checked(
            "data-session loss preserves independent storage control and the reader; open and reopened writer handles fail until fencing and cleanup without a writable underlay"
        )
        return reader, writer

    def quota(self):
        value = json.loads(
            self.session.command(
                "workspace",
                "create",
                "quota-io",
                "--storage",
                "storage",
                "--size-mib",
                1,
                "--inodes",
                16,
            )
        )
        self.session.wait(
            lambda: self.workspace(value["id"])["state"]["kind"] == "ready", timeout=20
        )
        writer = self.attach("quota-io", "child", "/workspaces/quota", write=True)
        reader = self.attach("quota-io", "parent", "/workspaces/quota")
        existing = json.loads(self.session.command("workspace", "ls"))
        reserved = sum(
            item["quota"]["bytes"] + 4 * 1024**2
            for item in existing
            if item["state"]["kind"] != "removed"
        )
        slots = (128 * 1024**2 * 7 // 10 - reserved) // (5 * 1024**2)
        assert 1 <= slots <= 20, slots
        metadata = []
        for index in range(slots):
            item = json.loads(
                self.session.command(
                    "workspace",
                    "create",
                    f"metadata-{index}",
                    "--storage",
                    "storage",
                    "--size-mib",
                    1,
                    "--inodes",
                    16,
                )
            )
            self.session.wait(
                lambda: self.workspace(item["id"])["state"]["kind"] == "ready",
                timeout=20,
            )
            metadata.append(item)
        request = str(uuid.uuid4())
        overflow = (
            "workspace",
            "create",
            "metadata-overflow",
            "--storage",
            "storage",
            "--size-mib",
            1,
            "--inodes",
            16,
            "--request-id",
            request,
        )
        rejected = self.session.execute(*overflow, expected=1)
        assert "quota capacity is exhausted" in rejected.stderr, rejected.stderr
        self.shell(
            "child",
            "/bin/busybox dd if=/dev/zero of=/workspaces/quota/blob bs=4096 count=512 conv=fsync",
            expected=1,
        )
        usage = self.shell(
            "storage", f"/bin/busybox du -k /storage/workspaces/{value['id']}/data"
        ).split()[0]
        assert 900 <= int(usage) <= 1024, usage
        assert self.execute("parent", "cat", "/workspaces/alpha/result") == "first"
        self.shell("child", "/bin/busybox rm /workspaces/quota/blob")
        self.shell(
            "child",
            "i=0; while test $i -lt 64; do : > /workspaces/quota/inode-$i || exit 1; i=$((i+1)); done",
            expected=1,
        )
        count = int(
            self.shell(
                "storage",
                f"/bin/busybox find /storage/workspaces/{value['id']}/data -type f | /bin/busybox wc -l",
            ).strip()
        )
        assert 1 <= count <= 15, count
        self.detach(writer, revoke=True)
        self.detach(reader)
        self.remove(value)
        for item in metadata:
            self.remove(item)
        recovered = json.loads(self.session.command(*overflow))
        self.session.wait(
            lambda: self.workspace(recovered["id"])["state"]["kind"] == "ready",
            timeout=20,
        )
        self.remove(recovered)
        self.report["metadata_admission"] = {
            "additional_workspaces": slots,
            "workspace_metadata_reservation_mib": 4,
            "scope": "128-MiB volume reservation admission; retained-record limits are separate",
            "rejected_request_succeeds_after_cleanup": request,
        }
        self.checked(
            "byte, inode and metadata-reservation admission limits preserve another workspace and allow revoke, deletion and new admission after cleanup"
        )

    def reuse_snapshot(self):
        guest = {}
        for name in ("parent", "child"):
            listing = self.shell(name, PROC_COMMAND)
            values = self.shell(
                name,
                "/bin/busybox ls /proc/1/fd | /bin/busybox wc -l; /bin/busybox awk '/^VmRSS:/ {print $2}' /proc/1/status",
            ).split()
            guest[name] = {
                "agent_descriptors": int(values[0]),
                "agent_rss_kib": int(values[1]),
                "workspace_helpers": listing.count(
                    "/sbin/cell-agent workspace-client "
                ),
                "sshfs_clients": listing.count("/sbin/workspace-sshfs "),
            }
        journal = json.loads(
            self.execute(
                "storage",
                "/bin/workspace-probe",
                "journal-counts",
                "/storage/.cell/journal.json",
            )
        )
        return {
            "controller": resources(self.session.daemon.pid),
            "guests": guest,
            **journal,
            "logical_attachments": len(
                json.loads(self.session.command("workspace", "inspect", "shared"))[
                    "attachments"
                ]
            ),
            "storage_references": len(
                json.loads(self.session.command("volume", "inspect", "data"))[
                    "workspaces"
                ]
            ),
        }

    def cycles(self):
        before = self.reuse_snapshot()
        assert before["server_sessions"] >= 2 and before["active_grants"] >= 2, before
        for _ in range(20):
            reader = self.attach("shared", "parent", "/workspaces/cycle")
            assert self.execute("parent", "cat", "/workspaces/cycle/result") == "first"
            self.detach(reader)
            self.session.command("workspace", "attachment", reader["id"])
        after = self.reuse_snapshot()
        self.report["resource_reuse"] = {
            "cycles": 20,
            "before": before,
            "after": after,
            "transient_descriptor_allowance": 2,
        }
        assert after["server_sessions"] == before["server_sessions"], self.report[
            "resource_reuse"
        ]
        assert after["active_grants"] == before["active_grants"], self.report[
            "resource_reuse"
        ]
        assert after["retained_grants"] == before["retained_grants"] + 20
        assert after["logical_attachments"] == before["logical_attachments"] + 20
        assert after["storage_references"] == before["storage_references"]
        assert (
            after["controller"]["descriptors"]
            <= before["controller"]["descriptors"] + 2
        )
        assert (
            after["controller"]["rss_kib"]
            <= before["controller"]["rss_kib"] + 64 * 1024
        )
        for name in before["guests"]:
            assert (
                after["guests"][name]["workspace_helpers"]
                == before["guests"][name]["workspace_helpers"]
            )
            assert (
                after["guests"][name]["sshfs_clients"]
                == before["guests"][name]["sshfs_clients"]
            )
            assert (
                after["guests"][name]["agent_descriptors"]
                <= before["guests"][name]["agent_descriptors"] + 2
            )
        self.checked(
            "twenty attach/read/detach cycles reuse a target with stable live sessions, active grants and bounded descriptors and memory; terminal receipts are accounted separately"
        )

    def service_restart(self, reader, writer):
        attempt = self.session.inspect("storage")["attempt"]
        old = self.execute("storage", "cat", "/state/workspace-service.pid").strip()
        assert int(old) > 1
        self.shell("storage", f"/bin/busybox kill -KILL {int(old)}")
        self.session.wait(
            lambda: (
                self.execute("storage", "cat", "/state/workspace-service.pid").strip()
                != old
            ),
            timeout=15,
        )
        reader = self.mounted(reader, fresh=reader["execution"]["id"])
        writer = self.mounted(writer, fresh=writer["execution"]["id"])
        assert self.session.inspect("storage")["attempt"] == attempt
        assert self.execute("parent", "cat", "/workspaces/alpha/result") == "first"
        self.checked(
            "storage service process restart within the same VM fences old grants, restores mounts and retains files"
        )
        return reader, writer

    def control_load(self, reader, writer):
        evidence = {"deadline_seconds": 30, "timings": {}}
        self.report["control_during_io"] = evidence
        target = "/workspaces/alpha/control-load"

        def start_producer():
            phase = uuid.uuid4().hex
            self.shell(
                "child",
                "(/bin/sh -c 'i=1; while test $i -le 1200; do "
                f"if test -f /state/traffic-stop-{phase}; then "
                f"echo stopped > /state/traffic-status-{phase}; exit 0; fi; "
                f"/bin/workspace-probe publish {target} $i || "
                f"{{ echo fenced > /state/traffic-status-{phase}; exit 77; }}; "
                f"echo $i > /state/traffic-count-{phase}; "
                "i=$((i + 1)); /bin/busybox sleep 0.1; done; "
                f"echo expired > /state/traffic-status-{phase}') "
                f"</dev/null >/state/traffic-log-{phase} 2>&1 &",
            )
            self.session.wait(lambda: count(phase) > 0, timeout=10)
            return phase

        def count(phase):
            value = self.shell(
                "child",
                f"if test -f /state/traffic-count-{phase}; then cat /state/traffic-count-{phase}; fi",
            ).strip()
            return int(value) if value else 0

        def status(phase):
            return self.shell(
                "child",
                f"if test -f /state/traffic-status-{phase}; then cat /state/traffic-status-{phase}; fi",
            ).strip()

        def timed(name, action):
            started = time.monotonic()
            value = action()
            seconds = time.monotonic() - started
            evidence["timings"][name] = seconds
            assert seconds <= evidence["deadline_seconds"], (name, seconds)
            return value

        first = start_producer()
        ended, reads = Event(), []

        def read_generations():
            deadline = time.monotonic() + 30
            while not ended.is_set():
                assert time.monotonic() < deadline, (
                    "continuous reader exceeded deadline"
                )
                reads.append(int(self.execute("parent", "cat", target)))

        with ThreadPoolExecutor(max_workers=1) as executor:
            reader_task = executor.submit(read_generations)
            try:
                self.session.wait(lambda: len(set(reads)) >= 2, timeout=10)
                for name in ("parent", "child", "storage"):
                    timed(f"inspect_{name}", lambda: self.session.inspect(name))
            finally:
                ended.set()
                reader_task.result(timeout=10)
        before = count(first)
        timed("detach", lambda: self.detach(reader))
        after = self.session.wait(
            lambda: value if (value := count(first)) > before else None, timeout=10
        )
        evidence["detach_write_generations"] = [before, after]
        timed("revoke", lambda: self.detach(writer, revoke=True))
        assert self.session.wait(lambda: status(first), timeout=10) == "fenced"
        self.execute(
            "child", "/bin/workspace-probe", "publish", target, "forbidden", expected=1
        )
        writer = self.attach("shared", "child", "/workspaces/alpha", write=True)
        reader = self.attach("shared", "parent", "/workspaces/alpha")

        second = start_producer()
        before = count(second)
        old_parent = self.session.inspect("parent")
        owned = json.loads(
            (
                self.root / "attempts" / old_parent["attempt"] / "status.json"
            ).read_bytes()
        )["runtime"]["process"]
        self.execute("parent", "cat", target)

        def stop_parent():
            self.session.command("stop", "parent", timeout=30)
            self.session.wait(lambda: not process(owned), timeout=15)

        timed("stop", stop_parent)
        after = self.session.wait(
            lambda: value if (value := count(second)) > before else None, timeout=10
        )
        evidence["stop_write_generations"] = [before, after]
        old_grant = reader["execution"]["id"]
        self.session.command("start", "parent")
        reader = self.mounted(reader, fresh=old_grant)
        new_parent = self.session.inspect("parent")
        assert new_parent["attempt"] != old_parent["attempt"]
        assert int(self.execute("parent", "cat", target)) > before
        self.execute("child", "touch", f"/state/traffic-stop-{second}")
        assert self.session.wait(lambda: status(second), timeout=10) == "stopped"
        evidence["reader_reopens"] = len(reads)
        evidence["read_generations"] = sorted(set(reads))
        evidence["parent_attempts"] = [old_parent["attempt"], new_parent["attempt"]]
        assert self.execute("parent", "cat", "/workspaces/alpha/result") == "first"
        self.checked(
            "inspect, detach, revoke and termination-confirmed stop complete within measured deadlines while filesystem traffic continues"
        )
        return reader, writer

    def run(self, reader, writer):
        try:
            reader, writer = self.helper_crash(reader, writer)
            reader, writer = self.data_loss(reader, writer)
            reader, writer = self.rpc_recovery(reader, writer)
            self.publication()
            self.quota()
            self.cycles()
            reader, writer = self.control_load(reader, writer)
            return self.service_restart(reader, writer)
        finally:
            for flag in self.armed:
                self.release(flag)
