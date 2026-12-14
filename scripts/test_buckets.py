#!/usr/bin/env python3
"""Buckets of objects through the CLI, from gVisor sandboxes, and across controllers.

The suite starts one daemon, creates a bucket, and puts objects from a file
and from standard input. It checks that a put of the same bytes sends nothing
again, reads objects whole and by range, copies one, and refuses conditional
writes and deletes whose condition fails. It lists keys with a prefix and a
delimiter across pages, and checks the quota, the profile's ceiling on one
object, and the bucket count. Sandboxes then write through the Python SDK and
read through a read-only binding, and boto3 runs inside a sandbox against the
S3 form of the guest API: a multipart upload, ranged reads, listing, a copy,
a conditional put, and `DeleteObjects`. A bucket that a retained sandbox binds
is not removed, and a project purge removes its buckets.

With `--cluster`, three controllers form one group. An object put through the
leader reads back through a follower, then through a new leader after the old
one stops. An object put while one controller is down reaches it once it is
back.

Requires `runsc` for the sandboxes.
"""

import hashlib
import json
import os
import shutil
import subprocess

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_suite import REPO, suite
from cli_session import CliSession
from cluster_fixture import free_endpoint
from host_prerequisites import runsc

MIB = 1024 * 1024

S3_CLIENTS = REPO / "fixtures/s3-clients"

# A sandbox reaches the guest API here; the S3 form is at its root.
ENDPOINT = "http://127.0.0.1:7377"

WRITER = """
import json, capsid
reports = capsid.Bucket("reports")
written = reports.put("sandbox/note.txt", b"from a sandbox", content_type="text/plain",
                      metadata={"writer": "sdk"})
print(json.dumps({"etag": written.etag, "buckets": capsid.buckets()}))
"""

READER = """
import json, capsid
reports = capsid.Bucket("reports")
data = reports.get("sandbox/note.txt").decode()
try:
    reports.put("sandbox/other.txt", b"x")
    refused = None
except capsid.CapsidError as error:
    refused = error.category
print(json.dumps({"data": data, "refused": refused}))
"""

BOTO3 = """
import json, boto3
from botocore.config import Config
from botocore.exceptions import ClientError
s3 = boto3.client("s3", endpoint_url="ENDPOINT", region_name="us-east-1",
                  aws_access_key_id="any", aws_secret_access_key="any",
                  config=Config(s3={"addressing_style": "path"}))
data = bytes(range(256)) * (20 * 4096)
open("/tmp/big", "wb").write(data)
s3.upload_file("/tmp/big", "reports", "s3/big.bin")
s3.download_file("reports", "s3/big.bin", "/tmp/back")
assert open("/tmp/back", "rb").read() == data
part = s3.get_object(Bucket="reports", Key="s3/big.bin", Range="bytes=1000-1999")["Body"].read()
assert part == data[1000:2000], len(part)
s3.put_object(Bucket="reports", Key="s3/a b?c", Body=b"small", Metadata={"run": "7"},
              ContentType="text/plain")
head = s3.head_object(Bucket="reports", Key="s3/a b?c")
assert head["Metadata"] == {"run": "7"} and head["ContentType"] == "text/plain", head
listing = s3.list_objects_v2(Bucket="reports", Prefix="s3/", Delimiter="/")
keys = sorted(item["Key"] for item in listing["Contents"])
assert keys == ["s3/a b?c", "s3/big.bin"], keys
top = s3.list_objects_v2(Bucket="reports", Delimiter="/")
prefixes = sorted(item["Prefix"] for item in top.get("CommonPrefixes", []))
s3.copy_object(Bucket="reports", Key="s3/copy", CopySource={"Bucket": "reports", "Key": "s3/a b?c"})
try:
    s3.put_object(Bucket="reports", Key="s3/copy", Body=b"again", IfNoneMatch="*")
    conditional = None
except ClientError as error:
    conditional = error.response["Error"]["Code"]
deleted = s3.delete_objects(Bucket="reports",
                            Delete={"Objects": [{"Key": "s3/copy"}, {"Key": "s3/a b?c"}]})
try:
    s3.head_object(Bucket="reports", Key="s3/copy")
    gone = False
except ClientError as error:
    gone = error.response["Error"]["Code"] in ("404", "NoSuchKey")
names = [bucket["Name"] for bucket in s3.list_buckets()["Buckets"]]
print(json.dumps({"prefixes": prefixes, "conditional": conditional, "gone": gone,
                  "deleted": len(deleted.get("Deleted", [])), "buckets": names,
                  "etag": head["ETag"]}))
""".replace("ENDPOINT", ENDPOINT)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def raw(session, *argv, input=None, expected=0):
    """A command whose input or output is bytes rather than text."""
    result = subprocess.run(
        [str(session.capsid), "--socket", str(session.socket_path), *map(str, argv)],
        input=input,
        capture_output=True,
        timeout=300,
        check=False,
        env=session.environment,
    )
    if expected is not None and result.returncode != expected:
        raise AssertionError(
            f"capsid {' '.join(map(str, argv))} exited {result.returncode}: {result.stderr!r}"
        )
    return result


def fails(session, *argv, input=None):
    result = session.execute(*argv, expected=None, timeout=300, input=input)
    assert result.returncode != 0, f"capsid {' '.join(map(str, argv))} succeeded"
    return result.stderr


def blob(session, project, data):
    return session.root / "buckets" / project / "blobs" / digest(data)


def objects_and_cli(report, session, root):
    """The CLI's part: objects, conditions, listings, and limits."""
    created = session.json("bucket", "create", "reports")
    project = created["project"]
    report.check(
        "a bucket is created and listed",
        [bucket["name"] for bucket in session.json("bucket", "ls")] == ["reports"],
    )

    small = os.urandom(MIB)
    (root / "small").write_bytes(small)
    put = session.json(
        "bucket", "put", "reports", "data/small", root / "small",
        "--content-type", "application/x-test", "--meta", "run=7",
    )  # fmt: skip
    report.check(
        "a put from a file names the object by its SHA-256",
        put["digest"] == f"sha256:{digest(small)}" and put["bytes"] == MIB,
    )
    stored = blob(session, project, small)
    inode = stored.stat().st_ino
    again = session.json("bucket", "put", "reports", "data/again", root / "small")
    report.check(
        "a put of bytes the controller holds sends nothing again",
        again["digest"] == put["digest"] and stored.stat().st_ino == inode,
    )

    big = os.urandom(20 * MIB)
    written = raw(
        session, "--json", "bucket", "put", "reports", "data/big", "-", input=big
    )
    report.check(
        "a put from standard input takes 20 MiB in pieces",
        json.loads(written.stdout)["digest"] == f"sha256:{digest(big)}",
    )

    session.command(
        "bucket", "get", "reports", "data/big", root / "big.out", timeout=120
    )
    whole = raw(session, "bucket", "get", "reports", "data/small", "-").stdout
    ranged = raw(
        session, "bucket", "get", "reports", "data/big", "-", "--range", "bytes=100-199"
    ).stdout
    suffix = raw(
        session, "bucket", "get", "reports", "data/big", "-", "--range", "bytes=-10"
    ).stdout
    report.check(
        "an object reads back whole, into a file, and by range",
        (root / "big.out").read_bytes() == big
        and whole == small
        and ranged == big[100:200]
        and suffix == big[-10:],
    )

    head = session.json("bucket", "head", "reports", "data/small")
    report.check(
        "head shows the content type and metadata",
        head["content_type"] == "application/x-test"
        and head["metadata"] == {"run": "7"},
    )

    copied = session.json("bucket", "cp", "reports", "data/small", "data/copy")
    report.check("a copy names the same blob", copied["digest"] == put["digest"])

    etag = f'"{digest(small)}"'
    exists = fails(
        session, "bucket", "put", "reports", "data/small", root / "small", "--if-absent"
    )
    replaced = session.json(
        "bucket", "put", "reports", "data/small", "-", "--if-match", etag,
        input="replaced",
    )  # fmt: skip
    stale = fails(
        session, "bucket", "put", "reports", "data/small", root / "small",
        "--if-match", etag,
    )  # fmt: skip
    report.check(
        "conditional puts hold their conditions",
        "exists already" in exists
        and replaced["bytes"] == len("replaced")
        and "If-Match" in stale,
    )
    refused = fails(
        session,
        "bucket",
        "delete",
        "reports",
        "data/copy",
        "--if-match",
        etag[:-2] + '0"',
    )
    session.command("bucket", "delete", "reports", "data/copy", "--if-match", etag)
    missing = fails(session, "bucket", "head", "reports", "data/copy")
    report.check(
        "a delete holds its condition, and a deleted object is gone",
        "If-Match" in refused and "not found" in missing.lower(),
    )

    for key in ("logs/1", "logs/2", "logs/3", "logs/sub/a", "logs/sub/b", "top"):
        session.command("bucket", "put", "reports", key, "-", input=key)
    grouped = session.json(
        "bucket", "objects", "reports", "--prefix", "logs/", "--delimiter", "/"
    )
    first = session.json(
        "bucket", "objects", "reports", "--prefix", "logs/", "--limit", "2"
    )
    report.check(
        "a listing groups keys by a delimiter and stops at its limit",
        [item["key"] for item in grouped["objects"]] == ["logs/1", "logs/2", "logs/3"]
        and grouped.get("prefixes") == ["logs/sub/"]
        and [item["key"] for item in first["objects"]] == ["logs/1", "logs/2"]
        and first.get("next") is not None,
    )

    session.command(
        "profile", "set", "small-plan", "--buckets", "1", "--bucket-size", "2MiB",
        "--ceiling", "object_mib=1",
    )  # fmt: skip
    session.command("project", "create", "beta", "--profile", "small-plan")
    beta = ("--project", "beta")
    session.command(*beta, "bucket", "create", "limited")
    count = fails(session, *beta, "bucket", "create", "second")
    (root / "two").write_bytes(os.urandom(2 * MIB))
    ceiling = fails(session, *beta, "bucket", "put", "limited", "two", root / "two")
    session.command(
        *beta, "bucket", "put", "limited", "one", "-", input="x" * (MIB - 1)
    )
    session.command(
        *beta, "bucket", "put", "limited", "other", "-", input="y" * (MIB - 1)
    )
    quota = fails(
        session, *beta, "bucket", "put", "limited", "third", "-", input="z" * (MIB - 1)
    )
    report.check(
        "the bucket count, the object ceiling, and the stored size are bounded",
        bool(count and quota) and "object_mib" in ceiling,
    )
    return project


def sandboxes(report, session, root, args):
    """Sandboxes write and read through the SDK and through boto3."""
    session.command(
        "image", "import", "--runtime", "gvisor", args.python_layout.resolve(),
        "--name", "python", timeout=600,
    )  # fmt: skip
    packages = root / "packages"
    shutil.copytree(S3_CLIENTS, packages, symlinks=True)
    shutil.copytree(REPO / "sdk/python/capsid", packages / "capsid")
    session.command("dataset", "create", "packages")
    session.command("dataset", "put", "packages", packages, timeout=300)

    def python(script, *binding, expected=0):
        return session.execute(
            "run", "--rm", "--runtime", "gvisor", "--memory-mib", "512",
            "--writable-mib", "256", "--dataset", "packages=/packages",
            "--env", "PYTHONPATH=/packages", *binding, "python", "--",
            "python3", "-c", script, expected=expected, timeout=300,
        )  # fmt: skip

    written = json.loads(python(WRITER, "--bucket", "reports").stdout)
    read = json.loads(python(READER, "--bucket", "reports:read").stdout)
    head = session.json("bucket", "head", "reports", "sandbox/note.txt")
    report.check(
        "a sandbox writes through the SDK and another reads through a read binding",
        written["buckets"] == ["reports"]
        and read == {"data": "from a sandbox", "refused": "permission_denied"}
        and head["metadata"] == {"writer": "sdk"},
    )

    tools = json.loads(python(BOTO3, "--bucket", "reports").stdout)
    big = raw(session, "bucket", "get", "reports", "s3/big.bin", "-").stdout
    report.check(
        "boto3 uploads in parts, reads ranges, lists, copies, and deletes",
        big == bytes(range(256)) * (20 * 4096)
        and tools["prefixes"] == ["data/", "logs/", "s3/", "sandbox/"]
        and tools["conditional"] == "PreconditionFailed"
        and tools["gone"]
        and tools["deleted"] == 2
        and tools["buckets"] == ["reports"],
    )

    session.command("bucket", "create", "held")
    session.command(
        "run", "-d", "--name", "holder", "--runtime", "gvisor", "--memory-mib", "256",
        "--bucket", "held", "python", "--", "sleep", "600",
    )  # fmt: skip
    bound = fails(session, "bucket", "rm", "held")
    session.command("stop", "holder", timeout=120)
    session.command("rm", "holder", timeout=120)
    session.command("bucket", "rm", "held")
    report.check(
        "a bucket that a retained sandbox binds is not removed",
        "binds" in bound or "bound" in bound,
    )


def single(args):
    with suite(args, "capsid-bk-", requires=runsc) as report:
        root = report.root
        (root / "state").mkdir(mode=0o700)
        session = CliSession(
            args.capsid.resolve(),
            root / "state",
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
        )
        report.defer(session.stop_daemon)
        session.start()
        objects_and_cli(report, session, root)
        sandboxes(report, session, root, args)

        session.command("project", "rm", "beta", "--purge", "--wait", timeout=120)
        report.check(
            "a project purge removes its buckets",
            all(bucket["name"] != "limited" for bucket in session.json("bucket", "ls")),
        )
        report.succeed(diagnostic=args.diagnostic_unjailed)


def cluster(args):
    with suite(args, "capsid-bkc-", requires=None) as report:
        root = report.root
        seal = root / "seal.key"
        subprocess.run(
            [args.capsid, "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=10,
        )
        controllers = []
        for index in range(3):
            state = root / f"c{index}"
            state.mkdir(mode=0o700)
            logs = args.report_dir / f"c{index}"
            logs.mkdir(mode=0o700)
            controller = CliSession(
                args.capsid,
                state,
                logs,
                args.diagnostic_unjailed,
                args.assets,
                daemon_args=(("--seal-file", seal) if index == 0 else ()),
                worker=False,
            )
            controller.address = free_endpoint()
            controller.api = free_endpoint()
            controllers.append(controller)
            report.defer(controller.stop_daemon)
        first = controllers[0]
        first.start()
        first.command(
            "cluster", "init", "--endpoint", first.address, "--api-listen", first.api
        )
        for controller in controllers[1:]:
            enrollment = root / f"{controller.root.name}.json"
            first.command(
                "cluster", "token", "--role", "controller", "--output", enrollment
            )
            joined = subprocess.run(
                [
                    controller.capsid, "node", "join-controller",
                    "--state-dir", controller.root,
                    "--enrollment-file", enrollment,
                    "--address", controller.address,
                    "--api-listen", controller.api,
                ],
                capture_output=True,
                text=True,
                timeout=30,
                env=controller.environment,
            )  # fmt: skip
            if joined.returncode != 0:
                raise RuntimeError(f"join-controller failed: {joined.stderr}")
            controller.start()

        def running(controller):
            return controller.daemon is not None and controller.daemon.poll() is None

        def leader():
            def find():
                for controller in controllers:
                    if not running(controller):
                        continue
                    status = controller.execute(
                        "--json", "cluster", "controllers", expected=None
                    )
                    if (
                        status.returncode == 0
                        and json.loads(status.stdout)["role"] == "leader"
                    ):
                        return controller
                return None

            return first.wait(find, 120, description="a leader", daemon=False)

        first.wait(
            lambda: len(first.json("cluster", "controllers")["voters"]) == 3, 120
        )
        current = leader()
        current.command("bucket", "create", "shared")
        project = current.json("bucket", "inspect", "shared")["bucket"]["project"]
        data = os.urandom(3 * MIB)
        raw(current, "bucket", "put", "shared", "one", "-", input=data)
        holders = [c for c in controllers if blob(c, project, data).is_file()]
        report.check(
            "a write returns once a majority holds its bytes", len(holders) >= 2
        )

        follower = next(c for c in controllers if c is not current)
        read = raw(follower, "bucket", "get", "shared", "one", "-").stdout
        report.check("a follower reads an object put through the leader", read == data)

        current.stop_daemon()
        successor = leader()
        read = raw(successor, "bucket", "get", "shared", "one", "-").stdout
        report.check(
            "a new leader reads the object after the old one stops", read == data
        )

        later = os.urandom(MIB)
        raw(successor, "bucket", "put", "shared", "later", "-", input=later)
        current.start()
        current.wait(lambda: blob(current, project, later).is_file(), 60)
        read = raw(current, "bucket", "get", "shared", "later", "-").stdout
        report.check(
            "a controller that was down gets the objects written meanwhile",
            read == later,
        )
        report.succeed(diagnostic=args.diagnostic_unjailed)


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "diagnostic-unjailed", python_layout=PYTHON_LAYOUT
    )
    parser.add_argument("--cluster", action="store_true")
    args = parser.parse_args()
    if args.cluster:
        cluster(args)
    else:
        single(args)


if __name__ == "__main__":
    main()
