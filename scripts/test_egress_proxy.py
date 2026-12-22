#!/usr/bin/env python3
"""Exercise the HTTP/CONNECT core in isolated host namespaces, without a VM."""

import json
import select
import subprocess
import time

from acceptance_arguments import EGRESS_PROXY, suite_parser
from acceptance_network import reenter_namespace
from acceptance_suite import suite
from guest_images import digest
from proxy_fixture import (
    UPSTREAM_DNS,
    Upstream,
    command,
    control,
    end,
    line,
    wait_for,
)


def main():
    args = suite_parser(__doc__, proxy=EGRESS_PROXY).parse_args()
    reenter_namespace()
    with suite(args, requires=None, proxy_sha256=digest(args.proxy)) as report:
        upstream = Upstream(report)
        root = report.root
        # The node's own address, which `node.fixture.test` names.
        command(["ip", "addr", "add", "1.2.4.1/32", "dev", "lo"])
        config = root / "proxy.json"
        config.write_text(
            json.dumps(
                {
                    "root": str(root / "state"),
                    "listen": "127.0.0.1:3128",
                    "dns_upstream": UPSTREAM_DNS,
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
        with (report.directory / "proxy.log").open("wb") as log:
            proxy = subprocess.Popen(
                [args.proxy, config],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log,
            )
        report.defer(end, proxy)
        assert line(proxy)["event"] == "ready"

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
                    upstream.authority,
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
            report.check(f"the proxy forwards {scheme.upper()} to an allowed host")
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
        report.check(
            "other hosts, changed Host headers, and private or mixed addresses are denied"
        )
        assert curl("http://rebind.fixture.test/").returncode == 0
        rebound = curl("http://rebind.fixture.test/")
        assert rebound.returncode != 0 and b"403" in rebound.stderr, (
            rebound.stderr.decode()
        )
        report.check("a name that turns to a private address is denied")
        wait_for(lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0)
        previous = {value["id"] for value in control(proxy, "operations")["operations"]}
        assert curl("http://page.fixture.test/truncated").returncode != 0
        wait_for(lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0)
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
        report.check("a response cut short is recorded as uncertain")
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
            wait_for(lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0)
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
            wait_for(lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0)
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
                "expires_at",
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
            (report.directory / "loss-recovery.json").write_text(
                json.dumps(losses, indent=2) + "\n"
            )
            report.check(
                f"a lost {stage} reply is reconciled without sending a request twice"
            )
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
        report.defer(end, stalled)
        assert select.select([stalled.stdout], [], [], 3)[0]
        assert stalled.stdout.readline() == b"data: start\n"
        started = time.monotonic()
        assert control(proxy, "revoke")["event"] == "revoked"
        stalled.wait(timeout=2)
        assert stalled.returncode != 0
        assert time.monotonic() - started < 2
        wait_for(lambda: control(proxy, "inspect")["grant"]["usage"]["active"] == 0)
        report.check("revoking the grant closes an active stream")
        stopped = control(proxy, "stop")
        assert stopped["event"] == "stopped", stopped
        end(proxy)
        report.check(
            "the proxy ends without an open operation when it is told to",
            stopped["grant"]["usage"]["active"] == 0 and proxy.returncode == 0,
        )
        report.succeed()


if __name__ == "__main__":
    main()
