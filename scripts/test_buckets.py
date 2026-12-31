#!/usr/bin/env python3
"""Buckets of objects through the CLI, from gVisor sandboxes, and across controllers.

The suite starts one daemon, creates a bucket, and puts objects from a file
and from standard input. It checks that a put of the same bytes sends nothing
again, reads objects whole and by range, and copies one. It lists keys with a
prefix and a delimiter across pages. Sandboxes then write through the Python
SDK and read through a read-only binding, and boto3 runs inside a sandbox
against the S3 form of the guest API: a multipart upload, ranged reads,
listing, a copy, a conditional put, and `DeleteObjects`. A project purge
removes its buckets.

With `--cluster`, three controllers form one group, each with its own worker,
and four more workers join. An object put through the leader lands on three
of the seven workers, and reads back through a follower. A worker that holds
objects drains and is killed, and all of them still read. A boto3 multipart
upload in a sandbox starts before the leader stops and completes after, and the
object reads back through the new leader. When the workers that hold an object
are lost, the object still reads, and others get copies.

Requires `runsc` for the sandboxes.
"""

import hashlib
import json
import os
import shutil

from acceptance_arguments import PYTHON_LAYOUT, S3_CLIENTS, suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from cluster_fixture import Cluster, Controllers
from host_prerequisites import runsc
from repository import REPO

MIB = 1024 * 1024

# A sandbox reaches the guest API here; the S3 form is at its root.
ENDPOINT = "http://127.0.0.1:7377"

WRITER = """
import json, capsidpy
reports = capsidpy.Bucket("reports")
written = reports.put("sandbox/note.txt", b"from a sandbox", content_type="text/plain",
                      metadata={"writer": "sdk"})
reports.put("sandbox/old.txt", b"old")
removal = reports.remove_many(["sandbox/old.txt", "sandbox/never.txt"])
print(json.dumps({"etag": written.etag, "buckets": capsidpy.buckets(),
                  "removed": removal.removed}))
"""

READER = """
import json, capsidpy
reports = capsidpy.Bucket("reports")
data = reports.get("sandbox/note.txt").decode()
try:
    reports.put("sandbox/other.txt", b"x")
    refused = None
except capsidpy.CapsidError as error:
    refused = error.category
print(json.dumps({"data": data, "refused": refused}))
"""

CLIENT = """
import json, sys, boto3
from botocore.config import Config
from botocore.exceptions import ClientError
s3 = boto3.client("s3", endpoint_url="ENDPOINT", region_name="us-east-1",
                  aws_access_key_id="any", aws_secret_access_key="any",
                  config=Config(s3={"addressing_style": "path"}))
""".replace("ENDPOINT", ENDPOINT)

BOTO3 = (
    CLIENT
    + """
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
"""
)

# A multipart upload in two steps, so the leader can change between them.
MULTIPART = bytes(range(256)) * (6 * 4096)

MULTIPART_START = (
    CLIENT
    + """
data = bytes(range(256)) * (6 * 4096)
upload = s3.create_multipart_upload(Bucket="shared", Key="multi")["UploadId"]
part = s3.upload_part(Bucket="shared", Key="multi", UploadId=upload, PartNumber=1,
                      Body=data[:5 * 1024 * 1024])
print(json.dumps({"upload": upload, "etag": part["ETag"]}))
"""
)

MULTIPART_FINISH = (
    CLIENT
    + """
data = bytes(range(256)) * (6 * 4096)
upload, first = sys.argv[1], sys.argv[2]
part = s3.upload_part(Bucket="shared", Key="multi", UploadId=upload, PartNumber=2,
                      Body=data[5 * 1024 * 1024:])
s3.complete_multipart_upload(Bucket="shared", Key="multi", UploadId=upload,
    MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": first},
                               {"PartNumber": 2, "ETag": part["ETag"]}]})
print(json.dumps({"done": True}))
"""
)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def raw(session, *argv, input=None, expected=0):
    """A command whose input or output is bytes rather than text."""
    return session.execute(*argv, input=input, expected=expected, text=False)


def blob(node, project, data):
    """Where `node`, a session or a worker, keeps the blob of `data`."""
    return node.root / "buckets" / project / "blobs" / digest(data)


def objects_and_cli(report, session, root):
    """The CLI's part: objects and listings."""
    created = session.json("bucket", "create", "reports")
    project = created["project"]
    report.check(
        "a bucket is created and listed",
        [bucket["name"] for bucket in session.json("bucket", "ls")] == ["reports"],
    )

    small = os.urandom(MIB)
    (root / "small").write_bytes(small)
    # The first put waits for the host's worker, which holds the bytes.
    put = session.wait(
        lambda: session.json(
            "bucket",
            "object",
            "put",
            "reports",
            "data/small",
            root / "small",
            "--content-type",
            "application/x-test",
            "--meta",
            "run=7",
        ),  # fmt: skip
        60,
        0.5,
        description="a worker that holds the bytes of objects",
        ignored=(AssertionError,),
    )
    report.check(
        "a put from a file names the object by its SHA-256",
        put["digest"] == f"sha256:{digest(small)}" and put["bytes"] == MIB,
    )
    stored = blob(session, project, small)
    inode = stored.stat().st_ino
    again = session.json(
        "bucket", "object", "put", "reports", "data/again", root / "small"
    )
    report.check(
        "a put of bytes a worker holds sends nothing again",
        again["digest"] == put["digest"] and stored.stat().st_ino == inode,
    )

    big = os.urandom(20 * MIB)
    written = raw(
        session,
        "--json",
        "bucket",
        "object",
        "put",
        "reports",
        "data/big",
        "-",
        input=big,
    )
    report.check(
        "a put from standard input takes 20 MiB in pieces",
        json.loads(written.stdout)["digest"] == f"sha256:{digest(big)}",
    )

    session.command("bucket", "object", "get", "reports", "data/big", root / "big.out")
    whole = raw(session, "bucket", "object", "get", "reports", "data/small", "-").stdout
    ranged = raw(
        session,
        "bucket",
        "object",
        "get",
        "reports",
        "data/big",
        "-",
        "--range",
        "bytes=100-199",
    ).stdout
    suffix = raw(
        session,
        "bucket",
        "object",
        "get",
        "reports",
        "data/big",
        "-",
        "--range",
        "bytes=-10",
    ).stdout
    report.check(
        "an object reads back whole, into a file, and by range",
        (root / "big.out").read_bytes() == big
        and whole == small
        and ranged == big[100:200]
        and suffix == big[-10:],
    )

    head = session.json("bucket", "object", "inspect", "reports", "data/small")
    report.check(
        "head shows the content type and metadata",
        head["content_type"] == "application/x-test"
        and head["metadata"] == {"run": "7"},
    )

    copied = session.json(
        "bucket", "object", "cp", "reports", "data/small", "data/copy"
    )
    report.check("a copy names the same blob", copied["digest"] == put["digest"])

    for key in ("logs/1", "logs/2", "logs/3", "logs/sub/a", "logs/sub/b", "top"):
        session.command("bucket", "object", "put", "reports", key, "-", input=key)
    grouped = session.json(
        "bucket", "object", "ls", "reports", "--prefix", "logs/", "--delimiter", "/"
    )
    first = session.json(
        "bucket", "object", "ls", "reports", "--prefix", "logs/", "--limit", "2"
    )
    report.check(
        "a listing groups keys by a delimiter and stops at its limit",
        [item["key"] for item in grouped["objects"]] == ["logs/1", "logs/2", "logs/3"]
        and grouped.get("prefixes") == ["logs/sub/"]
        and [item["key"] for item in first["objects"]] == ["logs/1", "logs/2"]
        and first.get("next") is not None,
    )

    session.command("project", "create", "beta")
    beta = ("--project", "beta")
    session.command(*beta, "bucket", "create", "limited")
    return project


def python_and_packages(session, root, args):
    """The gVisor Python image, and the dataset of boto3 and the SDK."""
    session.import_image(args.python_layout, "python")
    packages = root / "packages"
    shutil.copytree(S3_CLIENTS, packages, symlinks=True)
    shutil.copytree(REPO / "sdk/python/capsidpy", packages / "capsidpy")
    session.command("dataset", "create", "packages")
    session.command("dataset", "put", "packages", packages)


def sandboxes(report, session, root, args):
    """Sandboxes write and read through the SDK and through boto3."""
    python_and_packages(session, root, args)

    def python(script, *binding, expected=0):
        return session.execute(
            "run", "--rm", "--runtime", "gvisor", "--memory-mib", "512",
            "--writable-mib", "256", "--dataset", "packages=/packages",
            "--env", "PYTHONPATH=/packages", *binding, "python", "--",
            "python3", "-c", script, expected=expected,
        )  # fmt: skip

    written = json.loads(python(WRITER, "--bucket", "reports").stdout)
    read = json.loads(python(READER, "--bucket", "reports:read").stdout)
    head = session.json("bucket", "object", "inspect", "reports", "sandbox/note.txt")
    report.check(
        "a sandbox writes through the SDK and another reads through a read binding",
        written["buckets"] == ["reports"]
        and written["removed"] == 1
        and read == {"data": "from a sandbox", "refused": "permission_denied"}
        and head["metadata"] == {"writer": "sdk"},
    )

    tools = json.loads(python(BOTO3, "--bucket", "reports").stdout)
    big = raw(session, "bucket", "object", "get", "reports", "s3/big.bin", "-").stdout
    report.check(
        "boto3 uploads in parts, reads ranges, lists, copies, and deletes",
        big == bytes(range(256)) * (20 * 4096)
        and tools["prefixes"] == ["data/", "logs/", "s3/", "sandbox/"]
        and tools["conditional"] == "PreconditionFailed"
        and tools["gone"]
        and tools["deleted"] == 2
        and tools["buckets"] == ["reports"],
    )


def single(args):
    with suite(args, requires=runsc) as report:
        root = report.root
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(session.stop_daemon)
        session.start()
        objects_and_cli(report, session, root)
        sandboxes(report, session, root, args)

        session.command("project", "rm", "beta", "--purge", "--yes")
        report.check(
            "a project purge removes its buckets",
            all(bucket["name"] != "limited" for bucket in session.json("bucket", "ls")),
        )
        report.succeed()


def drained_holder(report, session, cluster, project):
    """Drains the first worker once it holds an object, and kills it."""
    leaving = cluster.workers[0]
    objects = {}

    def lands():
        name = f"moved-{len(objects)}"
        objects[name] = os.urandom(1024)
        raw(
            session, "bucket", "object", "put", "shared", name, "-",
            input=objects[name],
        )  # fmt: skip
        return blob(leaving, project, objects[name]).is_file()

    session.wait(lands, 60, description="an object that the worker holds")
    session.command("cluster", "drain", leaving.node, "--timeout", "120s")
    cluster.kill(0)
    read = {
        name: raw(session, "bucket", "object", "get", "shared", name, "-").stdout
        for name in objects
    }
    bucket = session.json("bucket", "inspect", "shared")
    report.check(
        "a drained worker leaves without an object that only it could read",
        read == objects and bucket["unreadable"] == 0,
    )


def cluster(args):
    with suite(args, requires=runsc) as report:
        # Each controller keeps its own worker, without an ingress, through
        # which its API reaches the workers that hold blobs.
        controllers = Controllers(report, args.capsid, args.assets, seal=True)
        first = controllers.up()
        cluster = Cluster(report, first, 4, cpus=None)
        # The last worker runs the sandbox of the multipart upload.
        cluster.up([{}, {}, {}, {"labels": ["pool=s3"]}])

        current = controllers.leader()
        current.command("bucket", "create", "shared")
        project = current.json("bucket", "inspect", "shared")["bucket"]["project"]
        data = os.urandom(3 * MIB)

        def written():
            result = raw(
                current, "bucket", "object", "put", "shared", "one", "-",
                input=data, expected=None,
            )  # fmt: skip
            return result.returncode == 0

        # The leader gets its routes to workers that just joined a moment later.
        current.wait(written, 30, description="a write once the workers have routes")
        # The controllers' own workers hold blobs too: other hosts reach them
        # through their controller's address.
        nodes = [*controllers, *cluster.workers]

        def holding(alive):
            return [n for n in nodes if alive(n) and blob(n, project, data).is_file()]

        def three():
            found = holding(lambda _: True)
            return found if len(found) == 3 else None

        holders = current.wait(
            three,
            30,
            description="three workers that hold the object",
        )
        report.check("a write lands on three workers", len(holders) == 3)

        follower = controllers.followers()[0]
        read = raw(follower, "bucket", "object", "get", "shared", "one", "-").stdout
        report.check("a follower reads an object put through the leader", read == data)
        drained_holder(report, current, cluster, project)
        holders = holding(lambda node: node.running)

        python_and_packages(current, report.root, args)
        current.command(
            "run", "-d", "--name", "uploader", "--runtime", "gvisor",
            "--label", "pool=s3", "--memory-mib", "512", "--writable-mib", "256",
            "--dataset", "packages=/packages", "--env", "PYTHONPATH=/packages",
            "--bucket", "shared", "python", "--", "sleep", "3600", timeout=600,
        )  # fmt: skip

        def uploader(session, script, *argv):
            output = session.command(
                "exec", "uploader", "--", "python3", "-c", script, *argv
            )
            return json.loads(output.strip().splitlines()[-1])

        started = uploader(current, MULTIPART_START)
        current.stop_daemon()
        successor = controllers.leader()
        finished = uploader(
            successor, MULTIPART_FINISH, started["upload"], started["etag"]
        )
        read = raw(successor, "bucket", "object", "get", "shared", "multi", "-").stdout
        report.check(
            "a multipart upload started before a leader change completes after it",
            finished == {"done": True} and read == MULTIPART,
        )
        # The old leader's worker stopped with it. Of the holders that still run,
        # one has to live, since nothing else has the object yet.
        running = [holder for holder in holders if holder.running]
        killed = [w for w in cluster.workers if w in running]
        if len(killed) == len(running):
            killed.pop()
        for worker in killed:
            cluster.kill(cluster.workers.index(worker))
        report.check("a holder is lost", bool(killed) or current in holders)
        read = raw(successor, "bucket", "object", "get", "shared", "one", "-").stdout
        report.check(
            "an object reads after the workers that hold it are lost", read == data
        )

        successor.wait(
            lambda: len(holding(lambda node: node.running)) >= 3,
            300,
            description="three running workers that hold the object",
        )
        report.check("workers that didn't hold the object get copies of it")
        report.succeed()


def main():
    args = suite_parser(
        __doc__, "capsid", "assets", "cluster", python_layout=PYTHON_LAYOUT
    ).parse_args()
    if args.cluster:
        cluster(args)
    else:
        single(args)


if __name__ == "__main__":
    main()
