"""Useful OCI analysis jobs and bounded remote retry admission in three VMs."""

import hashlib
import json
import shlex
import time
from pathlib import Path

from acceptance_process import process
from guest_images import digest

REPO = Path(__file__).resolve().parent.parent


def outbound_jobs(
    session, storage, node, prepared, worker_root, instances, report, checked
):
    evidence = {"publications": [], "cleanup_errors": []}
    report["workspace_jobs"] = evidence
    sources = {
        name: (REPO / name).read_text()
        for name in (
            "guest/hello",
            "examples/alpha/job.toml",
            "examples/alpha/web.toml",
        )
    }
    source_bytes = "".join(sources.values()).encode()
    expected = {
        "input_sha256": hashlib.sha256(source_bytes).hexdigest(),
        "files": len(sources),
        "lines": source_bytes.count(b"\n"),
        "bytes": len(source_bytes),
        "outcome": "success",
    }
    evidence["inputs"] = {name: digest(REPO / name) for name in sources}
    evidence["expected_analysis"] = expected
    reader_name = "analysis-parent"
    instances.append(reader_name)
    session.command(
        "run",
        "-d",
        "--name",
        reader_name,
        "--prepared",
        prepared,
        "--memory-mib",
        256,
        "--writable-mib",
        64,
        timeout=300,
    )
    parent = session.inspect(reader_name)
    parent_owner = json.loads(
        (session.root / "attempts" / parent["attempt"] / "status.json").read_bytes()
    )["vmm"]["process"]

    def execute(instance, *argv):
        return session.command("exec", instance, "--", *argv)

    def attachment(value):
        return json.loads(session.command("workspace", "attachment", value["id"]))

    workspaces, readers = [], []
    for index in range(2):
        workspace = json.loads(
            session.command(
                "workspace",
                "create",
                f"analysis-{index}",
                "--storage",
                storage["id"],
                "--size-mib",
                1,
                "--inodes",
                64,
            )
        )
        session.wait(
            lambda: (
                json.loads(
                    session.command(
                        "workspace",
                        "inspect",
                        workspace["id"],
                    )
                )["workspace"]["state"]["kind"]
                == "ready"
            ),
            timeout=30,
        )
        value = json.loads(
            session.command(
                "workspace",
                "attach",
                workspace["id"],
                "--instance",
                parent["id"],
                "--attempt",
                parent["attempt"],
                "--target",
                f"/workspaces/analysis-{index}",
            )
        )
        session.wait(
            lambda: attachment(value)["execution"]["mount"]["kind"] == "mounted",
            timeout=40,
        )
        workspaces.append(workspace)
        readers.append(value)

    # Import the existing thin OCI application. The source fixture is passed as
    # bounded command data; no host filesystem parser touches an application disk.
    session.command(
        "image",
        "import",
        prepared.parent / "application.oci.tar",
        "--name",
        "analysis-image",
        timeout=300,
    )
    group = json.loads(
        session.command(
            "job-group",
            "create",
            "analysis-jobs",
            "--concurrency",
            1,
            "--json",
        )
    )["group"]["id"]
    evidence["group"] = group

    def inspect_group():
        return json.loads(session.command("job-group", "inspect", group))

    def member(name):
        return next(
            value for value in inspect_group()["members"] if value["name"] == name
        )

    def script(name):
        command = [
            "set -eu",
            "out=/workspaces/job",
            "/bin/workspace-probe publish $out/job-result first-execution",
            "mkdir -p /state/source",
        ]
        inputs = []
        for index, text in enumerate(sources.values()):
            path = f"/state/source/input-{index}"
            inputs.append(path)
            command.append(f"printf '%s' {shlex.quote(text)} > {path}")
        paths = " ".join(inputs)
        command.extend(
            [
                "run=1; if test -f /state/analysis-run; then run=$(( $(cat /state/analysis-run) + 1 )); fi",
                "echo $run > /state/analysis-run",
                f"echo private-{name} > /state/analysis-private",
                f"checksum=$(/bin/busybox cat {paths} | /bin/busybox sha256sum | /bin/busybox cut -d ' ' -f 1)",
                f"lines=$(/bin/busybox cat {paths} | /bin/busybox wc -l)",
                f"bytes=$(/bin/busybox cat {paths} | /bin/busybox wc -c)",
                f"prefix={name}-$run",
                'result=$(printf \'{"input_sha256":"%s","files":3,"lines":%s,"bytes":%s,"outcome":"success","generation":%s}\' "$checksum" "$lines" "$bytes" "$run")',
                '/bin/workspace-probe publish "$out/$prefix.json" "$result"',
                'log="ANALYSIS_READY $prefix"',
                '/bin/workspace-probe publish "$out/$prefix.log" "$log"',
                'echo "$log"',
                'manifest=$(printf \'{"result":"%s.json","log":"%s.log","generation":%s}\' "$prefix" "$prefix" "$run")',
                f'/bin/workspace-probe publish "$out/manifest-{name}" "$manifest"',
                # The application waits for validation, not an arbitrary startup sleep.
                'i=0; while ! test -f "$out/$prefix.ack"; do i=$((i + 1)); test $i -le 120 || exit 75; /bin/busybox sleep 1; done',
                'test "$(cat "$out/$prefix.ack")" = "$run"',
                'echo "ANALYSIS_ACK $prefix"',
            ]
        )
        return "\n".join(command)

    def running(name):
        current = member(name)
        assert current["run"]["state"]["kind"] != "finished", current
        if not current["instance"]:
            return None
        instance = session.inspect(current["instance"])
        assert instance["observed"]["kind"] != "failed", instance
        return current if instance["observed"]["kind"] == "running" else None

    def validate(name, index, generation):
        current = session.wait(lambda: running(name), timeout=180)
        assert current["worker"] == node, current
        owner = json.loads(
            (worker_root / "attempts" / current["attempt"] / "status.json").read_bytes()
        )["vmm"]["process"]
        prefix = f"{name}-{generation}"
        target = f"/workspaces/analysis-{index}"

        def publication():
            raw = execute(
                parent["id"],
                "/bin/sh",
                "-c",
                f"if test -f {target}/manifest-{name}; then cat {target}/manifest-{name}; fi",
            )
            if not raw:
                return None
            value = json.loads(raw)
            return value if value["generation"] == generation else None

        manifest = session.wait(publication, timeout=20)
        assert manifest == {
            "result": f"{prefix}.json",
            "log": f"{prefix}.log",
            "generation": generation,
        }
        result = execute(parent["id"], "cat", f"{target}/{prefix}.json")
        assert json.loads(result) == {**expected, "generation": generation}, result
        # The parent also checks the complete publication in its own guest.
        execute(
            parent["id"],
            "/bin/sh",
            "-c",
            f'set -e; test "$(cat {target}/{prefix}.json)" = {shlex.quote(result)}; test ! -e {target}/analysis-private',
        )
        log = execute(parent["id"], "cat", f"{target}/{prefix}.log")
        assert log == f"ANALYSIS_READY {prefix}"
        assert log in session.command("logs", current["instance"])
        assert (
            execute(current["instance"], "cat", "/state/analysis-private").strip()
            == f"private-{name}"
        )
        assert (
            process(owner)
            and session.inspect(current["instance"])["observed"]["kind"] == "running"
        )
        evidence["publications"].append(
            {
                "member": name,
                "attempt": current["attempt"],
                "generation": generation,
                "manifest": manifest,
                "result": json.loads(result),
                "read_while_child_alive": True,
            }
        )
        execute(
            current["instance"],
            "/bin/workspace-probe",
            "publish",
            f"/workspaces/job/{prefix}.ack",
            str(generation),
        )
        finished = session.wait(
            lambda: (
                value
                if (value := member(name))["run"]["state"]["kind"] == "finished"
                else None
            ),
            timeout=40,
        )
        assert finished["run"]["state"]["result"]["outcome"] == {
            "kind": "code",
            "value": 0,
        }, finished
        assert finished["run"]["attempts"] == 1, finished
        session.wait(lambda: not process(owner), timeout=15)
        return finished

    def remove_member(name):
        session.command("workload", "rm", name)
        session.wait(lambda: member(name)["removed"], timeout=40)

    def fenced(instance):
        return all(
            value["execution"]["grant"]["kind"] == "revoked"
            for workspace in workspaces
            for value in json.loads(
                session.command("workspace", "inspect", workspace["id"])
            )["attachments"]
            if value["instance"] == instance and value["execution"] is not None
        )

    try:
        names = [f"source-analysis-{index}" for index in range(3)]
        for index, name in enumerate(names):
            path = session.report_dir / f"{name}.toml"
            path.write_text(
                f'name={json.dumps(name)}\nkind="job"\nimage="analysis-image"\negress="none"\nentrypoint="/bin/sh"\ncommand={json.dumps(["-c", script(name)])}\n'
                f'[[workspaces]]\nworkspace="{workspaces[index % 2]["id"]}"\ntarget="/workspaces/job"\naccess="read_write"\n'
                '[resources]\ncpu=1\nmemory="256MiB"\nwritable="64MiB"\n'
                '[placement]\nmode="cluster"\n[job]\nretry="never"\nmax_attempts=1\ntimeout_ms=180000\n'
            )
            session.command("job-group", "submit", group, path)
        session.wait(lambda: running(names[0]), timeout=180)
        queued = inspect_group()
        assert queued["occupied"] == 1 and queued["queued"] == 2, queued
        assert all(
            value["instance"] is None and value["run"]["attempts"] == 0
            for value in queued["members"][1:]
        ), queued
        evidence["initial_queue"] = queued
        checked("three_ordinary_oci_analysis_jobs_queue_behind_one_remote_child_slot")

        first = validate(names[0], 0, 1)
        remove_member(names[0])
        session.wait(lambda: fenced(first["instance"]), timeout=30)
        assert json.loads(
            execute(parent["id"], "cat", f"/workspaces/analysis-0/{names[0]}-1.json")
        ) == {**expected, "generation": 1}
        second = validate(names[1], 1, 1)
        remove_member(names[1])
        session.wait(lambda: fenced(second["instance"]), timeout=30)
        third = validate(names[2], 0, 1)
        session.wait(lambda: fenced(third["instance"]), timeout=30)
        checked(
            "parent_validates_json_and_logs_while_children_run_and_retains_outputs_after_removal_and_replacement"
        )

        blocker_name = "analysis-capacity-holder"
        instances.append(blocker_name)
        session.command(
            "run",
            "-d",
            "--name",
            blocker_name,
            "--node",
            node,
            "--prepared",
            prepared,
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            timeout=300,
        )
        blocker = session.inspect(blocker_name)
        blocker_owner = json.loads(
            (worker_root / "attempts" / blocker["attempt"] / "status.json").read_bytes()
        )["vmm"]["process"]
        session.command("workload", "retry", names[2], "--detach", "--json")
        waiting = session.wait(
            lambda: (
                current
                if (current := member(names[2]))["admitted"]
                and current["run"]["state"]["kind"] == "retrying"
                and current["run"]["state"]["blocked"]
                else None
            ),
            timeout=30,
        )
        assert (
            waiting["run"]["attempts"] == 0 and waiting["attempt"] == third["attempt"]
        ), waiting
        assert "capacity" in waiting["run"]["state"]["blocked"].lower(), waiting
        started = time.monotonic()
        samples = []
        while time.monotonic() - started < 2:
            value = member(names[2])
            assert (
                value["admitted"]
                and value["run"]["attempts"] == 0
                and value["attempt"] == third["attempt"]
            ), value
            assert process(blocker_owner)
            samples.append({"seconds": time.monotonic() - started, "run": value["run"]})
            time.sleep(0.1)
        evidence["capacity_wait"] = {
            "blocker_attempt": blocker["attempt"],
            "samples": samples,
        }
        session.command("stop", blocker_name)
        session.wait(lambda: not process(blocker_owner), timeout=15)
        session.command("rm", blocker_name)
        instances.remove(blocker_name)
        retried = validate(names[2], 0, 2)
        assert retried["attempt"] != third["attempt"]
        remove_member(names[2])
        session.wait(lambda: fenced(retried["instance"]), timeout=30)
        checked(
            "admitted_dormant_retry_waits_for_actual_worker_cpu_capacity_without_consuming_attempts"
        )
    finally:
        try:
            session.command("job-group", "cancel", group)
            session.command("job-group", "rm", group)
            session.wait(
                lambda: inspect_group()["group"]["state"] == "removed", timeout=45
            )
        except Exception as error:
            evidence["cleanup_errors"].append(str(error))
            raise

    for index, reader in enumerate(readers):
        # The first child's retained result survives all later jobs and retries.
        name = names[index]
        assert json.loads(
            execute(parent["id"], "cat", f"/workspaces/analysis-{index}/{name}-1.json")
        ) == {**expected, "generation": 1}
        session.command("workspace", "detach", reader["id"])
        session.wait(
            lambda: (
                attachment(reader)["execution"]["mount"]["kind"] == "detached"
                and attachment(reader)["execution"]["grant"]["kind"] == "revoked"
            ),
            timeout=30,
        )
    session.command("stop", reader_name)
    session.wait(lambda: not process(parent_owner), timeout=15)
    session.command("rm", reader_name)
    instances.remove(reader_name)
    for workspace in workspaces:
        session.command("workspace", "rm", workspace["id"])
        session.wait(
            lambda: (
                json.loads(session.command("workspace", "inspect", workspace["id"]))[
                    "workspace"
                ]["state"]["kind"]
                == "removed"
            ),
            timeout=30,
        )
    checked(
        "bounded_job_group_cleanup_releases_vm_resources_and_preserves_results_until_explicit_workspace_deletion"
    )
