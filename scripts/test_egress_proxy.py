#!/usr/bin/env python3
"""Exercise the HTTP/CONNECT core in isolated host namespaces, without a VM."""

import argparse
import json
import select
import signal
import subprocess
import sys
import time
from pathlib import Path

import scratch
from acceptance_arguments import EGRESS_PROXY
from acceptance_report import Report
from guest_images import digest
from proxy_fixture import command, control, end, fixture, line, wait_for


def inside(output):
    output.mkdir(parents=True, exist_ok=False)
    report = Report(
        output,
        scope="host_namespace_proxy_core",
        guest_firewall_qualified=False,
        vms_started=0,
    )
    try:
        exercise(output, report)
    finally:
        report.save()
    print(json.dumps(report))
    return 0 if report.passed else 1


def exercise(report_dir, report):
    proxy = fixture_process = stalled = None
    with scratch.TemporaryDirectory(
        prefix="capsid-proxy-", default_dir="/tmp"
    ) as temporary:
        root = Path(temporary)
        root.chmod(0o700)
        certificate, key = root / "fixture.pem", root / "fixture.key"
        command(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=page.fixture.test",
                "-addext",
                "subjectAltName=DNS:page.fixture.test",
                "-keyout",
                str(key),
                "-out",
                str(certificate),
            ]
        )
        fixture_config = root / "fixture.json"
        fixture_config.write_text(
            json.dumps(
                {"root": str(root), "certificate": str(certificate), "key": str(key)}
            )
        )
        with (
            (report_dir / "fixture.log").open("wb") as fixture_log,
            (report_dir / "proxy.log").open("wb") as proxy_log,
        ):
            try:
                command(["ip", "link", "set", "lo", "up"])
                command(["ip", "addr", "add", "1.2.4.1/32", "dev", "lo"])
                fixture_process = subprocess.Popen(
                    [
                        "unshare",
                        "--net",
                        sys.executable,
                        __file__,
                        "--fixture",
                        str(fixture_config),
                    ],
                    stdin=subprocess.PIPE,
                    stdout=fixture_log,
                    stderr=fixture_log,
                )
                wait_for(lambda: (root / "namespace-ready").exists())
                command(
                    [
                        "ip",
                        "link",
                        "add",
                        "fixture0",
                        "type",
                        "veth",
                        "peer",
                        "name",
                        "fixture1",
                    ]
                )
                command(
                    ["ip", "link", "set", "fixture1", "netns", str(fixture_process.pid)]
                )
                command(["ip", "addr", "add", "10.44.0.1/30", "dev", "fixture0"])
                command(["ip", "link", "set", "fixture0", "up"])
                prefix = ["nsenter", f"--net=/proc/{fixture_process.pid}/ns/net", "--"]
                for arguments in [
                    ["ip", "link", "set", "lo", "up"],
                    ["ip", "addr", "add", "10.44.0.2/30", "dev", "fixture1"],
                    ["ip", "link", "set", "fixture1", "up"],
                    ["ip", "addr", "add", "1.2.3.4/32", "dev", "lo"],
                    ["ip", "addr", "add", "1.2.3.53/32", "dev", "lo"],
                ]:
                    command(prefix + arguments)
                command(["ip", "route", "add", "1.2.3.0/24", "via", "10.44.0.2"])
                (root / "configured").touch()
                wait_for(lambda: (root / "serving").exists())
                config = root / "proxy.json"
                config.write_text(
                    json.dumps(
                        {
                            "root": str(root / "state"),
                            "listen": "127.0.0.1:3128",
                            "dns_upstream": "1.2.3.53",
                            "protected": ["127.0.0.1", "10.44.0.1", "1.2.4.1"],
                            "limits": {
                                "concurrent": 2,
                                "requests": 64,
                                "bytes": 262144,
                                "lifetime_seconds": 60,
                                "idle_seconds": 3,
                            },
                        }
                    )
                )
                binary = EGRESS_PROXY
                proxy = subprocess.Popen(
                    [binary, config],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=proxy_log,
                )
                ready = line(proxy)
                assert ready["event"] == "ready"

                def curl(url, extra=()):
                    return subprocess.run(
                        [
                            "curl",
                            "--silent",
                            "--show-error",
                            "--fail",
                            "--max-time",
                            "6",
                            "--noproxy",
                            "",
                            "--proxy",
                            "http://127.0.0.1:3128",
                            "--cacert",
                            str(certificate),
                            *extra,
                            url,
                        ],
                        capture_output=True,
                        timeout=8,
                    )

                for scheme in ["http", "https"]:
                    result = curl(f"{scheme}://page.fixture.test/")
                    assert result.returncode == 0, result.stderr.decode()
                    assert result.stdout == b"allowed-page\n"
                    report.check(scheme + "_forwarding")
                for url, extra, status in [
                    ("http://denied.fixture.test/", (), b"403"),
                    (
                        "http://page.fixture.test/",
                        ("-H", "Host: other.fixture.test"),
                        b"400",
                    ),
                    ("http://169.254.169.254/", (), b"400"),
                    ("http://mixed.fixture.test/", (), b"403"),
                    ("http://node.fixture.test/", (), b"403"),
                ]:
                    result = curl(url, extra)
                    assert result.returncode != 0 and status in result.stderr, (
                        result.stderr.decode()
                    )
                report.check("denied_authority_ip_and_mixed_dns")
                assert curl("http://rebind.fixture.test/").returncode == 0
                rebound = curl("http://rebind.fixture.test/")
                assert rebound.returncode != 0 and b"403" in rebound.stderr, (
                    rebound.stderr.decode()
                )
                report.check("dns_rebinding_denied")
                wait_for(
                    lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                )
                previous = {
                    value["id"] for value in control(proxy, "operations")["operations"]
                }
                assert curl("http://page.fixture.test/truncated").returncode != 0
                wait_for(
                    lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                )
                truncated = [
                    value
                    for value in control(proxy, "operations")["operations"]
                    if value["id"] not in previous
                ]
                assert len(truncated) == 1
                assert truncated[0]["state"] == {
                    "kind": "closed",
                    "outcome": "uncertain",
                }
                report.check("truncated_content_length_retains_uncertainty")
                losses = []

                def mutations():
                    count = root / "mutation-count"
                    return int(count.read_text()) if count.exists() else 0

                for stage, outcome in [
                    ("reserve", "cancelled"),
                    ("dispatch", "uncertain"),
                    ("credit", "uncertain"),
                    ("close", "completed"),
                ]:
                    wait_for(
                        lambda: (
                            control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                        )
                    )
                    before = control(proxy, "inspect")["grant"]
                    count = mutations()
                    assert control(proxy, "lose-" + stage)["event"] == "armed"
                    result = curl(
                        "http://page.fixture.test/mutation",
                        ("--data-binary", "fixture"),
                    )
                    if stage == "close":
                        assert result.returncode == 0 and result.stdout == b"applied\n"
                    else:
                        assert result.returncode != 0
                    wait_for(
                        lambda: (
                            control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                        )
                    )
                    lost = control(proxy, "loss")
                    assert lost["stage"] == stage
                    after = control(proxy, "inspect")["grant"]
                    assert after["id"] == before["id"]
                    assert after["usage"]["requests"] == before["usage"]["requests"] + 1
                    assert after["usage"]["bytes"] >= before["usage"]["bytes"]
                    assert mutations() == count + (stage == "close")
                    reopened = control(proxy, "reopen")["grant"]
                    assert reopened["usage"] == after["usage"]
                    operations = control(proxy, "operations")["operations"]
                    operation = next(
                        value
                        for value in operations
                        if value["id"] == lost["reservation"]["id"]
                    )
                    assert operation["state"] == {"kind": "closed", "outcome": outcome}
                    for key in (
                        "id",
                        "grant",
                        "deadline_ms",
                        "target",
                    ):
                        assert operation[key] == lost["reservation"][key]
                    assert operation["bytes"] >= lost["reservation"]["bytes"]
                    # Read-only traffic may wait for the lost cleanup ACK to be
                    # reconciled. The following explicit mutation is sent once.
                    wait_for(lambda: curl("http://page.fixture.test/").returncode == 0)
                    assert mutations() == count + (stage == "close")
                    result = curl(
                        "http://page.fixture.test/mutation",
                        ("--data-binary", "fixture"),
                    )
                    assert result.returncode == 0 and result.stdout == b"applied\n"
                    assert mutations() == count + (stage == "close") + 1
                    losses.append(
                        {
                            "stage": stage,
                            "before": before,
                            "lost": lost,
                            "after_cleanup": after,
                            "reopened": reopened,
                            "retained_operation": operation,
                            "mutations_after_explicit_request": mutations(),
                        }
                    )
                    (report_dir / "loss-recovery.json").write_text(
                        json.dumps(losses, indent=2) + "\n"
                    )
                    report.check("lost_" + stage + "_reply_reconciled_without_replay")
                stalled = subprocess.Popen(
                    [
                        "curl",
                        "--silent",
                        "--show-error",
                        "--no-buffer",
                        "--noproxy",
                        "",
                        "--proxy",
                        "http://127.0.0.1:3128",
                        "http://page.fixture.test/stall",
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                assert select.select([stalled.stdout], [], [], 3)[0]
                assert stalled.stdout.readline() == b"data: start\n"
                started = time.monotonic()
                assert control(proxy, "revoke")["event"] == "revoked"
                stalled.wait(timeout=2)
                assert stalled.returncode != 0
                assert time.monotonic() - started < 2
                wait_for(
                    lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0
                )
                report.check("revocation_closes_active_stream_and_releases_handlers")
                stopped = control(proxy, "stop")
                assert (
                    stopped["event"] == "stopped"
                    and stopped["grant"]["usage"]["active"] == 0
                )
                end(proxy)
                end(fixture_process)
                assert proxy.returncode == fixture_process.returncode == 0
                # The kernel removes a network namespace, and the veth pair
                # in it, some time after its last process exits.
                wait_for(
                    lambda: (
                        subprocess.run(
                            ["ip", "link", "show", "fixture0"],
                            capture_output=True,
                            timeout=5,
                        ).returncode
                        != 0
                    )
                )
                report["all_processes_ended"] = True
                report["fixture_interfaces_reclaimed"] = True
                report["binary_sha256"] = digest(binary)
                report.succeed()
            finally:
                end(stalled)
                end(proxy)
                end(fixture_process)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--inside", action="store_true")
    parser.add_argument("--fixture", type=Path)
    args = parser.parse_args()
    if args.fixture:
        fixture(args.fixture)
    elif args.inside:
        return inside(args.report_dir.resolve())
    else:
        if args.report_dir is None:
            parser.error("--report-dir is required")
        subprocess.run(
            [
                "unshare",
                "--user",
                "--map-root-user",
                "--mount",
                "--net",
                "--pid",
                "--fork",
                "--mount-proc",
                "--kill-child=SIGKILL",
                sys.executable,
                __file__,
                "--inside",
                "--report-dir",
                str(args.report_dir.resolve()),
            ],
            check=True,
            timeout=120,
        )
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_args: sys.exit(1))
    raise SystemExit(main())
