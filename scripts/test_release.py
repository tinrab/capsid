#!/usr/bin/env python3
"""Run a packaged node with the checkout and /nix hidden in private mount namespaces."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tarfile
import time
import traceback
from pathlib import Path

import scratch
from acceptance_http import fetch_ready as fetch
from acceptance_http import unused_port
from acceptance_process import process
from build_release import static_elf
from cli_session import CliSession
from guest_images import digest
from release_bundle import unpack, verify
from test_updates import SERVER

REPO = Path(__file__).resolve().parent.parent
HIDE = """set -eu
cd /
bb=$1
checkout=$2
shift 2
"$bb" mount -t tmpfs -o size=1m tmpfs /nix
"$bb" mount -t tmpfs -o size=1m tmpfs "$checkout"
test ! -e /nix/store
test ! -e "$checkout/Cargo.toml"
exec "$bb" sh "$@"
"""


class PackageSession(CliSession):
    """Use the ordinary CLI driver through the package's launcher and namespaces."""

    def __init__(self, bundle, busybox, root, report_dir, observe):
        self.cell = bundle / "bin/cell"
        self.root, self.report_dir = root, report_dir
        self.socket_path = root / "api.sock"
        self.daemon, self.daemon_logs = None, []
        self.observe = observe
        self.prefix = [
            str(Path(shutil.which("unshare")).resolve()),
            "--user",
            "--map-root-user",
            "--mount",
            "--propagation",
            "private",
            str(busybox),
            "sh",
            "-c",
            HIDE,
            "cell-release-test",
            str(busybox),
            str(REPO),
            str(bundle / "bin/cell-node"),
        ]
        self.environment = dict(
            os.environ,
            PATH=str(bundle / "bin"),
            CELL_EGRESS="none",
            CELL_CONFIG_DIR=str(root / "client-config"),
        )
        # A fresh destination does not inherit the build shell's CA path.
        self.environment.pop("SSL_CERT_FILE", None)

    def execute(self, *argv, expected=0):
        process = subprocess.Popen(
            [*self.prefix, "--socket", str(self.socket_path), *map(str, argv)],
            env=self.environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        deadline = time.monotonic() + 120
        while True:
            try:
                stdout, stderr = process.communicate(timeout=0.1)
                break
            except subprocess.TimeoutExpired:
                self.observe()
                if time.monotonic() >= deadline:
                    process.kill()
                    process.communicate()
                    raise
        self.observe()
        if process.returncode != expected:
            raise AssertionError(
                f"packaged cell {argv} exited {process.returncode}:\n{stdout}\n{stderr}"
            )
        return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)

    def start(self):
        log = self.report_dir / f"daemon-{len(self.daemon_logs)}.log"
        self.daemon_logs.append(log)
        with log.open("wb") as output:
            self.daemon = subprocess.Popen(
                [
                    *self.prefix,
                    "--socket",
                    str(self.socket_path),
                    "daemon",
                    "--state-dir",
                    str(self.root),
                    "--diagnostic-unjailed",
                ],
                env=self.environment,
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        self.wait(self.health)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument(
        "--reference",
        help="also acquire and execute a pinned public Alpine image over HTTPS",
    )
    parser.add_argument("--oci", type=Path, default=REPO / "fixtures/oci/hello.oci.tar")
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    args.report_dir.mkdir(parents=True, mode=0o700, exist_ok=False)
    shutil.copyfile(__file__, args.report_dir / "driver.py")
    work = Path(scratch.mkdtemp(prefix="cell-pkg-", default_dir="/var/tmp"))
    state = work / "state"
    state.mkdir(mode=0o700)
    bundle = work / "node"
    checks, identities = [], {}
    session, clean = None, False
    report = {
        "result": "failed",
        "checks": checks,
        "archive_sha256": digest(args.archive),
        "driver_sha256": digest(Path(__file__)),
        "actual_separate_machine": False,
    }

    def checked(label):
        checks.append(label)
        print(f"PASS: {label}", flush=True)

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

    try:
        manifest = unpack(args.archive, bundle)
        report["release_manifest"] = manifest
        report["cell_sha256"] = digest(bundle / "bin/cell")
        checked("package_files_modes_and_static_executables_match_release_manifest")
        configuration = bundle / "share/cell/mke2fs.conf"
        original = configuration.read_bytes()
        configuration.write_bytes(original + b"\nchanged\n")
        try:
            verify(bundle)
        except ValueError as error:
            assert "identity mismatch" in str(error)
        else:
            raise AssertionError("changed package file was accepted")
        configuration.write_bytes(original)
        extra = bundle / "unlisted"
        extra.touch()
        try:
            verify(bundle)
        except ValueError as error:
            assert "differ from manifest" in str(error)
        else:
            raise AssertionError("unlisted package file was accepted")
        extra.unlink()
        checked("verification_rejects_changed_and_unlisted_files")

        malicious = work / "link.tar.gz"
        with tarfile.open(malicious, "w:gz") as archive:
            entry = tarfile.TarInfo("bin/link")
            entry.type, entry.linkname = tarfile.SYMTYPE, "/etc/passwd"
            archive.addfile(entry)
        try:
            unpack(malicious, work / "bad-release")
        except ValueError:
            assert not (work / "bad-release").exists()
        else:
            raise AssertionError("archive link was accepted")
        checked("archive_links_fail_without_retaining_partial_extraction")

        busybox = work / "busybox"
        shutil.copyfile(os.environ["CELL_GUEST_BUSYBOX"], busybox)
        busybox.chmod(0o755)
        static_elf(busybox)
        source = work / "hello.oci.tar"
        shutil.copyfile(args.oci, source)
        session = PackageSession(bundle, busybox, state, args.report_dir, remember)
        assert session.command("--version").strip() == manifest["version"]
        session.start()
        assert json.loads(session.command("image", "ls", "--json")) == []
        assert session.command("image", "import", source, "--name", "app") == "app\n"
        checked(
            "static_client_daemon_and_builder_import_oci_with_no_checkout_or_nix_store"
        )
        port = unused_port()
        session.command(
            "run",
            "-d",
            "--name",
            "web",
            "--memory-mib",
            128,
            "--writable-mib",
            32,
            "--entrypoint",
            "/bin/sh",
            "--env",
            "VALUE=packaged",
            "-p",
            f"{port}:8080",
            "--readiness-http",
            "8080:/data",
            "app",
            "--",
            "-c",
            SERVER,
        )
        session.wait(lambda: fetch(port) == b"packaged\n", timeout=30)
        first = session.inspect("web")
        assert (
            session.command(
                "exec", "web", "--", "/bin/sh", "-c", "echo retained > /tmp/marker"
            )
            == ""
        )
        upload = work / "upload"
        upload.write_bytes(b"copied from client\n")
        session.command("cp", upload, "web:/tmp/upload")
        assert (
            session.command("exec", "web", "--", "/bin/cat", "/tmp/upload")
            == "copied from client\n"
        )
        assert "release=packaged" in session.command("logs", "web")
        checked("packaged_http_publication_exec_logs_and_client_file_copy_work")
        session.crash_daemon()
        assert fetch(port) == b"packaged\n"
        session.start()
        assert session.inspect("web")["attempt"] == first["attempt"]
        assert fetch(port) == b"packaged\n"
        checked(
            "controller_recovery_adopts_same_vm_across_independent_mount_namespaces"
        )
        session.command("stop", "web")
        session.command("start", "web")
        assert session.inspect("web")["attempt"] != first["attempt"]
        assert (
            session.command("exec", "web", "--", "/bin/cat", "/tmp/marker")
            == "retained\n"
        )
        assert (
            session.command("exec", "web", "--", "/bin/cat", "/tmp/upload")
            == "copied from client\n"
        )
        session.wait(lambda: fetch(port) == b"packaged\n")
        checked("packaged_stop_start_preserves_private_files_and_uses_new_vm_attempt")
        if args.reference:
            result = session.command(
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
                "printf 'registry-tls-ok\\n'",
            )
            assert result == "registry-tls-ok\n"
            report["https_reference"] = args.reference
            checked(
                "packaged_registry_tls_acquisition_and_public_image_execution_work_without_host_nix_certificates"
            )
        session.command("stop", "web")
        session.command("rm", "web")
        session.command("image", "prune", "--all", "--json")
        assert json.loads(session.command("ps", "--json")) == []
        session.wait(lambda: all(not process(record) for record in identities.values()))
        checked("all_observed_vms_builders_and_supervisors_terminate_after_cleanup")
        report["nix_store_hidden"] = report["checkout_hidden"] = True
        clean = True
    except Exception:
        report["error"] = traceback.format_exc()
        raise
    finally:
        try:
            if session is not None:
                if session.daemon is None or session.daemon.poll() is not None:
                    session.start()
                for instance in json.loads(session.command("ps", "--json")):
                    session.command("stop", instance["id"])
                    session.command("rm", instance["id"])
        except Exception:
            clean = False
            report["cleanup_error"] = traceback.format_exc()
        finally:
            if session is not None:
                session.stop_daemon()
        if any(process(record) for record in identities.values()):
            clean = False
        report["result"] = "diagnostic_pass" if clean else "failed"
        report["observed_processes"] = list(identities.values())
        report["state_root"] = None if clean else str(work)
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
