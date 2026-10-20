#!/usr/bin/env python3
"""Exercise native installation and interrupted upgrades through the real user service manager."""

import argparse
import http.client
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from cli_session import UnixHTTP
from release_bundle import digest, unpack, verify
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent
BOUNDARIES = (
    "archive_staged",
    "release_published",
    "intent_committed",
    "links_committed",
    "unit_enabled",
    "controller_ready",
)


def run_boundaries(args):
    """Every crash starts from a fresh preceding release, never a downgrade."""
    args.report_dir.mkdir(parents=True, mode=0o700, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    report = {
        "schema_version": 1,
        "result": "failed",
        "checks": [],
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
        "scope": "user",
        "observed_processes": [],
        "state_root": None,
        "case_reports": [],
    }
    identities = {}
    try:
        for index, boundary in enumerate(BOUNDARIES):
            directory = args.report_dir / boundary
            command = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--archive",
                str(args.archive),
                "--older",
                str(args.older),
                "--upgrade-boundary",
                boundary,
                "--report-dir",
                str(directory),
            ]
            if index:
                command.append("--boundary-only")
            elif args.reference:
                command.extend(["--reference", args.reference])
            with (args.report_dir / f"{boundary}.log").open("wb") as log:
                result = subprocess.run(
                    command, stdout=log, stderr=subprocess.STDOUT, check=False
                )
            case = json.loads((directory / "report.json").read_bytes())
            report["case_reports"].append(str(directory / "report.json"))
            for record in case["observed_processes"]:
                identities[record["pid"], record["start_ticks"]] = record
            if result.returncode or case["result"] != "diagnostic_pass":
                report["state_root"] = case["state_root"]
                raise RuntimeError(
                    f"forward upgrade case failed: {boundary}; inspect {directory}"
                )
            if case["driver_sha256"] != report["driver_sha256"]:
                raise ValueError("installation driver changed during qualification")
            for field in (
                "archive_sha256",
                "older_archive_sha256",
                "installer_sha256",
                "cell_sha256",
            ):
                if field in report and report[field] != case[field]:
                    raise ValueError(f"installation cases disagree: {field}")
                report[field] = case[field]
            report["checks"].extend(f"{boundary}/{label}" for label in case["checks"])
            print(
                f"PASS: forward upgrade {boundary}, {len(case['checks'])} checks",
                flush=True,
            )
        report["result"] = "diagnostic_pass"
    except Exception:  # noqa: BLE001 - retain failed child evidence
        report["error"] = traceback.format_exc()
    finally:
        report["observed_processes"] = list(identities.values())
        if any(process(record) for record in identities.values()):
            report["result"] = "failed"
            report["cleanup_error"] = "recorded installation process is still live"
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
    return 0 if report["result"] == "diagnostic_pass" else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--older", type=Path, required=True)
    parser.add_argument(
        "--reference",
        help="also acquire and run a pinned public Alpine image through the installed service",
    )
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument(
        "--upgrade-boundary", choices=BOUNDARIES, help=argparse.SUPPRESS
    )
    parser.add_argument("--boundary-only", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.upgrade_boundary is None:
        return run_boundaries(args)
    args.report_dir.mkdir(parents=True, mode=0o700, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    work = Path(scratch.mkdtemp(prefix="cell-in-", default_dir="/var/tmp"))
    state, prefix = work / "s", work / "node % install"
    bootstrap = work / "bootstrap"
    unpack(args.archive, bootstrap)
    installer = bootstrap / "libexec/install.py"
    unit = "cell-install-" + uuid.uuid4().hex[:16] + ".service"
    endpoint = state / "api.sock"
    identities, checks, children = {}, [], []
    held, clean = None, False
    archives = [args.older.resolve(), args.archive.resolve()]
    hashes = [digest(path) for path in archives]
    common = [
        sys.executable,
        str(installer),
        "--user",
        "--runtime",
        "--diagnostic-unjailed",
        "--prefix",
        str(prefix),
        "--state-dir",
        str(state),
        "--socket",
        str(endpoint),
        "--unit",
        unit,
    ]
    environment = dict(
        os.environ, CELL_EGRESS="none", CELL_CONFIG_DIR=str(work / "client-config")
    )
    report = {
        "result": "failed",
        "checks": checks,
        "driver_sha256": digest(Path(__file__)),
        "installer_sha256": digest(installer),
        "archive_sha256": hashes[1],
        "older_archive_sha256": hashes[0],
        "unit": unit,
        "scope": "user",
        "actual_separate_machine": False,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

    def control(*argv, check=True):
        return subprocess.run(
            ["systemctl", "--user", *argv],
            check=check,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def controller():
        return int(
            control(
                "show", "--property=MainPID", "--value", unit, check=False
            ).stdout.strip()
            or "0"
        )

    def executable(pid):
        return Path(
            os.fsdecode(Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0", 1)[0])
        )

    def remember():
        for category in ("attempts", "preparations", "publishers"):
            for path in (state / category).glob("*/status.json"):
                try:
                    value = json.loads(path.read_bytes())
                except FileNotFoundError:
                    continue
                records = (
                    [value["process"]] if "process" in value else [value["supervisor"]]
                )
                if value.get("vmm", {}).get("kind") == "running":
                    records.append(value["vmm"]["process"])
                for record in records:
                    identities[(record["pid"], record["start_ticks"])] = record
        pid = controller()
        if pid:
            try:
                ticks = int(
                    Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
                )
                identities[(pid, ticks)] = {"pid": pid, "start_ticks": ticks}
            except FileNotFoundError:
                pass

    def execute(command, expected=0, timeout=120):
        child = subprocess.Popen(
            list(map(str, command)),
            cwd=work,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=environment,
        )
        children.append(child)
        deadline = time.monotonic() + timeout
        while True:
            try:
                stdout, stderr = child.communicate(timeout=0.1)
                break
            except subprocess.TimeoutExpired:
                if (prefix / "installation.json").exists():
                    remember()
                if time.monotonic() >= deadline:
                    child.kill()
                    child.communicate()
                    raise
        if child.returncode != expected:
            raise AssertionError(
                f"{command} exited {child.returncode}:\n{stdout}\n{stderr}"
            )
        return stdout

    def install(index, *extra, expected=0):
        return execute(
            [*common, "--archive", archives[index], "--sha256", hashes[index], *extra],
            expected=expected,
        )

    def cli(*argv):
        return execute([prefix / "bin/cell", "--socket", endpoint, *argv])

    def inspect():
        remember()
        return json.loads(cli("workload", "inspect", "web"))

    def wait(predicate, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(0.05)
        raise TimeoutError("expected installation state was not observed")

    def healthy():
        connection = UnixHTTP(str(endpoint))
        try:
            connection.request("GET", "/v1/health")
            return connection.getresponse().status == 200
        except OSError:
            return False
        finally:
            connection.close()

    def finish():
        cli("workload", "rm", "web")
        remember()
        control("stop", unit)
        wait(lambda: all(not process(record) for record in identities.values()))
        checked(
            "all_recorded_controllers_publishers_builders_supervisors_and_vms_are_terminated"
        )
        report["cell_sha256"] = digest(prefix / "releases" / hashes[1] / "bin/cell")

    try:
        preview = install(0, "--print-unit")
        assert (
            "KillMode=process" in preview
            and "AF_INET" in preview
            and "--diagnostic-unjailed" in preview
        )
        assert not prefix.exists()
        initial = json.loads(install(0))
        assert initial["activated"] and initial["release"] == hashes[0]
        assert (prefix / "current").resolve() == prefix / "releases" / hashes[0]
        assert not (prefix / "releases" / hashes[0] / "libexec/install.py").is_symlink()
        checked(
            "packaged_standalone_installer_activates_real_user_service_with_quoted_paths_and_explicit_diagnostics"
        )
        pid = controller()
        again = json.loads(install(0))
        assert again["controller_pid"] == pid
        cli("image", "import", REPO / "fixtures/oci/hello.oci.tar", "--name", "app")
        port = unused_port()
        definition = work / "web.toml"
        definition.write_text(
            f'name="web"\nkind="service"\nimage="app"\nentrypoint="/bin/sh"\ncommand=["-c",{json.dumps(SERVER)}]\n'
            f'publish=["{port}:8080"]\negress="none"\nrestart="never"\n[environment]\nVALUE="installed"\n'
            '[resources]\ncpu=1\nmemory="128MiB"\nwritable="32MiB"\n[readiness]\nkind="http"\nport=8080\npath="/data"\ninterval_ms=100\ntimeout_ms=100\n'
        )
        first = json.loads(cli("deploy", definition, "--json"))
        wait(lambda: fetch(port) == b"installed\n")
        instance = first["instance"]["id"]
        original_attempt = first["instance"]["attempt"]
        publisher = first["publication"]["process"]
        cli("exec", instance, "--", "/bin/sh", "-c", "echo retained > /tmp/marker")
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        connection.request("GET", "/cgi-bin/stream")
        response = connection.getresponse()
        held = (response, connection)
        assert response.read(5) == b"tick\n"
        snapshot = json.loads(
            (state / "attempts" / original_attempt / "status.json").read_bytes()
        )
        assert (
            executable(snapshot["supervisor"]["pid"])
            == prefix / "releases" / hashes[0] / "bin/cell"
        )
        checked(
            "same_archive_reinstall_preserves_controller_and_real_service_owns_release_pinned_supervisor_and_publisher"
        )

        faults = work / "faults"
        faults.mkdir(mode=0o700)
        boundary = args.upgrade_boundary
        target = 1
        flag = faults / boundary
        flag.touch()
        child = subprocess.Popen(
            [
                *map(str, common),
                "--archive",
                str(archives[target]),
                "--sha256",
                hashes[target],
                "--fault-dir",
                str(faults),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=environment,
        )
        children.append(child)
        wait(lambda: (faults / (boundary + ".reached")).exists())
        remember()
        assert response.read(5) == b"tick\n" and fetch(port) == b"installed\n"
        child.kill()
        child.communicate(timeout=5)
        flag.unlink()
        selected = json.loads(install(target))
        assert selected["release"] == hashes[target]
        current = inspect()
        assert (
            current["instance"]["attempt"] == original_attempt
            and current["publication"]["process"] == publisher
        )
        assert response.read(5) == b"tick\n" and process(snapshot["vmm"]["process"])
        assert {path.name for path in (prefix / "releases").iterdir()} == set(hashes)
        assert not list(prefix.glob(".cell-stage-*"))
        checked(
            f"interrupted_install_at_{boundary}_converges_and_keeps_original_vm_stream_and_release_dependencies"
        )
        if args.boundary_only:
            finish()
            clean = True
            return 0
        install(1)
        receipt = (prefix / "installation.json").read_bytes()
        link_target = os.readlink(prefix / "current")
        unit_before = (prefix / "units" / unit).read_bytes()
        current_pid = controller()
        older_formats = json.loads(
            (prefix / "releases" / hashes[0] / "release.json").read_bytes()
        ).get("state_versions")
        current_formats = json.loads(
            (prefix / "releases" / hashes[1] / "release.json").read_bytes()
        )["state_versions"]
        if older_formats is None or any(
            older_formats[component] < current_formats[component]
            for component in ("controller", "worker")
        ):
            refused = subprocess.run(
                [
                    *map(str, common),
                    "--archive",
                    str(archives[0]),
                    "--sha256",
                    hashes[0],
                ],
                env=environment,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert refused.returncode == 1 and (
                "does not declare supported state formats" in refused.stderr
                or (
                    any(
                        f"node {component} state version " in refused.stderr
                        for component in ("controller", "worker")
                    )
                    and "is incompatible with selected release version "
                    in refused.stderr
                )
            ), refused
            assert (prefix / "installation.json").read_bytes() == receipt
            assert os.readlink(prefix / "current") == link_target
            assert (prefix / "units" / unit).read_bytes() == unit_before
            assert controller() == current_pid and response.read(5) == b"tick\n"
            checked(
                "incompatible_downgrade_is_rejected_before_selection_unit_or_live_controller_changes"
            )
        remember()
        assert executable(controller()) == prefix / "releases" / hashes[1] / "bin/cell"
        assert process(snapshot["vmm"]["process"])
        assert (
            executable(snapshot["supervisor"]["pid"])
            == prefix / "releases" / hashes[0] / "bin/cell"
        )
        control("stop", unit)
        assert fetch(port) == b"installed\n" and response.read(5) == b"tick\n"
        cli("up", "--user", "--unit", unit)
        assert inspect()["instance"]["attempt"] == original_attempt
        checked(
            "new_cli_up_restarts_user_controller_without_stopping_old_release_vm_or_publisher"
        )

        current_pid = controller()
        current_link = os.readlink(prefix / "current")
        bad = execute(
            [*common, "--archive", archives[1], "--sha256", "0" * 64], expected=1
        )
        assert (
            not bad
            and controller() == current_pid
            and os.readlink(prefix / "current") == current_link
        )
        unit_path = prefix / "units" / unit
        original_unit = unit_path.read_bytes()
        unit_path.write_bytes(original_unit + b"# changed outside installer\n")
        try:
            install(1, expected=1)
            assert (
                controller() == current_pid
                and os.readlink(prefix / "current") == current_link
            )
        finally:
            unit_path.write_bytes(original_unit)
        foreign = work / "foreign"
        execute(
            [
                *common,
                "--archive",
                archives[1],
                "--sha256",
                hashes[1],
                "--prefix",
                foreign,
            ],
            expected=1,
        )
        assert not (foreign / "current").exists() and controller() == current_pid
        checked(
            "wrong_archive_modified_unit_and_foreign_installation_fail_without_changing_active_selection_or_controller"
        )

        active = []
        for _ in range(2):
            child = subprocess.Popen(
                [
                    *map(str, common),
                    "--archive",
                    str(archives[1]),
                    "--sha256",
                    hashes[1],
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=environment,
            )
            children.append(child)
            active.append(child)
        for child in active:
            out, err = child.communicate(timeout=30)
            assert child.returncode == 0, (out, err)
            assert json.loads(out)["controller_pid"] == current_pid
        checked(
            "concurrent_equivalent_installers_share_selection_without_restarting_controller"
        )
        original_installer = common[1]
        common[1] = str(prefix / "current/libexec/install.py")
        try:
            assert json.loads(install(1))["controller_pid"] == current_pid
        finally:
            common[1] = original_installer
        verify(prefix / "releases" / hashes[1])
        assert not (prefix / "releases" / hashes[1] / "libexec/__pycache__").exists()
        checked(
            "installed_helper_reentry_preserves_release_file_set_and_controller_identity"
        )
        if args.reference:
            assert (
                cli(
                    "run",
                    "--rm",
                    "--name",
                    "registry",
                    "--memory-mib",
                    128,
                    "--writable-mib",
                    32,
                    "--entrypoint",
                    "/bin/sh",
                    args.reference,
                    "--",
                    "-c",
                    "printf 'installed-tls-ok\\n'",
                )
                == "installed-tls-ok\n"
            )
            report["https_reference"] = args.reference
            checked(
                "installed_service_acquires_public_image_over_tls_and_runs_it_with_its_packaged_runtime"
            )
        for client in held:
            client.close()
        held = None
        cli("stop", instance)
        cli("start", instance)
        current = wait(
            lambda: (
                value
                if (value := inspect())["instance"]["observed"]["kind"] == "running"
                else None
            )
        )
        assert current["instance"]["attempt"] != original_attempt
        assert cli("exec", instance, "--", "/bin/cat", "/tmp/marker") == "retained\n"
        latest = json.loads(
            (
                state / "attempts" / current["instance"]["attempt"] / "status.json"
            ).read_bytes()
        )
        assert (
            executable(latest["supervisor"]["pid"])
            == prefix / "releases" / hashes[1] / "bin/cell"
        )
        assert not process(snapshot["vmm"]["process"])
        checked(
            "retained_start_uses_new_release_supervisor_and_preserves_instance_disk_after_original_vm_termination"
        )
        finish()
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        if held:
            for client in held:
                client.close()
        for child in children:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=5)
        try:
            if not clean and (prefix / "bin/cell").exists():
                # Detached VMs survive a stopped controller. Restart the owned
                # service to finish workload removal before unlinking its unit.
                control("reset-failed", unit, check=False)
                control("start", unit)
                wait(healthy)
                for workload in json.loads(cli("workload", "ls", "--json")):
                    cli("workload", "rm", workload["id"])
        except Exception:  # noqa: BLE001 - retain teardown failure evidence
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        finally:
            control("stop", unit, check=False)
            control("disable", "--runtime", unit, check=False)
            control("daemon-reload", check=False)
            control("reset-failed", unit, check=False)
        if any(process(record) for record in identities.values()):
            clean = False
        report["observed_processes"] = list(identities.values())
        report["state_root"] = None if clean else str(work)
        report["result"] = "diagnostic_pass" if clean else "failed"
        (args.report_dir / "report.json").write_text(
            json.dumps(report, indent=2) + "\n"
        )
        if clean:
            shutil.rmtree(work)
        else:
            print(f"RETAINED: {work}", file=sys.stderr)
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
