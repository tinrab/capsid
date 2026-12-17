#!/usr/bin/env python3
"""What agents and their programs rely on, against a real sandbox.

A failure prints one JSON line on stderr under `--json` and exits with its
category's code, a bad command line included, and the API answers with the
same body. `capsid fs` stats, lists, reads, writes, makes, removes, and renames
files in a running sandbox, refuses paths that leave it, and names the
category of each refusal.
"""

import json

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import EXIT_CODES, CliSession


def failure(result):
    """The failure line a `--json` command ended stderr with."""
    return json.loads(result.stderr.strip().splitlines()[-1])


def main():
    parser = suite_parser(__doc__, "capsid", "assets", "layout", "diagnostic-unjailed")
    args = parser.parse_args()
    with suite(args, "capsid-ac-") as report:
        root = report.root
        state = root / "s"
        state.mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            state,
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        session.start()
        session.command("image", "import", args.layout, "--name", "base", timeout=300)

        missing = session.execute(
            "--json", "inspect", "nowhere", expected=EXIT_CODES["not_found"]
        )
        body = failure(missing)
        assert body["failure"] == "not_found" and "nowhere" in body["reason"], body
        assert missing.stdout == "", missing.stdout
        plain = session.execute("inspect", "nowhere", expected=EXIT_CODES["not_found"])
        assert plain.stderr.startswith("capsid: "), plain.stderr
        report.check("a_failure_is_a_json_line_on_stderr_and_exits_with_its_category")

        refused = session.execute(
            "--json", "inspect", "--no-such-flag", expected=EXIT_CODES["invalid_input"]
        )
        assert failure(refused)["failure"] == "invalid_input", refused.stderr
        report.check("a_bad_command_line_fails_the_same_way")

        reply = session.request(
            "POST",
            "/v1/instances/nowhere/fs",
            {"operation": {"op": "stat", "path": "/"}},
            expected=404,
        )
        assert set(reply) == {"failure", "reason"}, reply
        assert reply["failure"] == "not_found", reply
        report.check("the_api_answers_with_the_same_failure_body")

        session.command(
            *("run", "-d", "--name", "box", "--memory-mib", "128"),
            *("--writable-mib", "64", "--user", "0:0", "--entrypoint", "/bin/sh"),
            *("base", "--", "-c", "exec sleep 3600"),
            timeout=300,
        )
        session.wait(
            lambda: session.json("inspect", "box")["observed"]["kind"] == "running",
            120,
        )

        def fs(*argv, expected=0, input=None):
            return session.execute("fs", *argv, expected=expected, input=input)

        text = "".join(f"line {number}\n" for number in range(200_000))
        assert len(text) > 2 * 1024 * 1024
        fs("mkdir", "-p", "box", "/work/notes")
        fs("mkdir", "-p", "box", "/work/notes")
        fs("write", "box", "/work/notes/big.txt", input=text)
        assert fs("cat", "box", "/work/notes/big.txt").stdout == text
        part = fs("cat", "box", "/work/notes/big.txt", "--offset", 5, "--length", 6)
        assert part.stdout == "0\nline", part.stdout
        fs("write", "box", "/work/notes/big.txt", "--append", input="end\n")
        stat = session.json("fs", "stat", "box", "/work/notes/big.txt")
        assert stat["kind"] == "file" and stat["size"] == len(text) + 4, stat
        fs("write", "box", "/work/notes/small.txt", input="short")
        fs("mv", "box", "/work/notes/small.txt", "/work/kept.txt")
        listed = session.json("fs", "ls", "box", "/work")
        assert [entry["name"] for entry in listed] == ["kept.txt", "notes"], listed
        exec_cat = session.command("exec", "box", "--", "cat", "/work/kept.txt")
        assert exec_cat == "short", exec_cat
        report.check("fs_writes_reads_lists_and_renames_files_in_a_running_sandbox")

        def category(*argv):
            result = session.execute("--json", "fs", *argv, expected=None)
            body = failure(result)
            assert result.returncode == EXIT_CODES[body["failure"]], (result, body)
            return body["failure"]

        assert category("cat", "box", "/work/absent") == "not_found"
        assert category("rm", "box", "/work/notes") == "conflict"
        assert category("mkdir", "box", "/work") == "conflict"
        assert category("cat", "box", "/work/../etc/hostname") == "invalid_input"
        assert category("rm", "-r", "box", "/") == "invalid_input"
        fs("rm", "box", "-f", "/work/absent")
        fs("rm", "box", "-r", "/work/notes")
        assert category("stat", "box", "/work/notes") == "not_found"
        report.check("fs_refusals_name_their_category")

        session.command(
            "exec", "box", "--", "/bin/busybox", "ln", "-s", "../../../..", "/work/up"
        )
        link = session.json("fs", "stat", "box", "/work/up")
        assert link["kind"] == "symlink", link
        assert fs("cat", "box", "/work/up/work/kept.txt").stdout == "short"
        fs("rm", "-r", "box", "/work/up")
        assert fs("cat", "box", "/work/kept.txt").stdout == "short"
        report.check("fs_resolves_symlinks_inside_the_sandbox")

        session.command("stop", "box", timeout=120)
        assert category("stat", "box", "/") == "conflict"
        report.check("fs_on_a_stopped_sandbox_is_a_conflict")
        session.command("rm", "box", timeout=120)
        report.succeed()


if __name__ == "__main__":
    main()
