#!/usr/bin/env python3
"""Drive a real daemon from the TypeScript SDK in `sdk/typescript/sdk`.

A Node program imports the SDK's source and, against a disposable daemon,
creates a sandbox, runs commands with separate output, an exit status, and
standard input, writes and reads its files, drives a shell over an
interactive session, forks it, calls a function that the Python SDK
deployed, applies an object of a kind that a script reconciles and waits for
its status, and removes the sandbox. It prints what it saw as JSON.
"""

import json
import subprocess

from acceptance_arguments import suite_parser
from acceptance_suite import suite
from cli_session import CliSession
from host_prerequisites import prerequisites, tools
from node_observer import NodeObserver
from repository import REPO
from sdk_project import SdkProject

SDK = REPO / "sdk/typescript/sdk/src/index.ts"

APP = """
import os

import capsidpy

# The sandbox that runs a call imports this file too, without the suite's
# environment.
app = capsidpy.App("ts", cli=capsidpy.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))


@app.function(image=os.environ.get("TEST_IMAGE", ""), memory_mib=256, writable_mib=256)
def add(left, right):
    return left + right


if __name__ == "__main__":
    app.deploy()
"""

RECONCILER = """export default {
  async reconcile(object, env, ctx) {
    ctx.status({ doubled: object.spec.count * 2 });
  },
};
"""

KIND = """name = "tscounter"
script = "tscounter"

[schema]
type = "object"
required = ["count"]
properties.count = { type = "integer" }
"""

DRIVER = """
import { Client } from '__SDK__';

const client = await Client.connect({ socket: process.env.TEST_CAPSID_SOCKET });
const seen = {};
const text = (bytes) => Buffer.from(bytes).toString();

const box = await client.createSandbox(process.env.TEST_IMAGE, { name: 'ts-box', workdir: '/root' });
const ran = await box.exec(['sh', '-c', 'echo out; echo err >&2; exit 3']);
seen.exec = [ran.exitCode, text(ran.stdout), text(ran.stderr)];
seen.stdin = text((await box.exec(['cat'], { input: 'piped' })).stdout);

await box.fs.write('/root/note.txt', 'from typescript');
seen.cat = text((await box.exec(['cat', '/root/note.txt'])).stdout);
await box.exec(['sh', '-c', 'echo from the shell > /root/shell.txt']);
seen.read = text(await box.fs.read('/root/shell.txt'));
seen.listed = (await Array.fromAsync(box.fs.list('/root'))).map((entry) => entry.name).sort();

const shell = await box.shell(['sh']);
shell.write('echo interactive\\nexit 5\\n');
shell.end();
const events = shell.events();
let output = '';
let next;
while (!(next = await events.next()).done) {
  output += text(next.value.bytes);
}
seen.shell = [output, next.value];

const [fork] = await box.fork(['ts-fork']);
seen.fork = text(await fork.fs.read('/root/note.txt'));
await fork.remove();

const first = await box.commit('ts-tools');
await box.fs.write('/root/note.txt', 'changed');
const second = await box.commit('ts-tools');
const copy = await client.images.tag(first, 'ts-copy');
const old = await client.createSandbox(copy, { name: 'ts-old' });
seen.committed = text(await old.fs.read('/root/note.txt'));
await old.remove();
const back = await client.images.rollback('ts-tools');
const { versions } = await client.images.history('ts-tools');
seen.versions = [first, second, copy, back, versions.map(({ number }) => number)];
await client.images.remove('ts-tools');
await client.images.remove('ts-copy');
seen.images = (await client.images.list())
  .map(({ name }) => name)
  .filter((name) => name.startsWith('ts-'));

seen.add = await client.function('ts-add').call([2, 3]);

const counters = client.objects('tscounter');
await counters.apply('one', { count: 21 });
const deadline = Date.now() + 120_000;
while (Date.now() < deadline) {
  const object = await counters.get('one');
  if (object.status) {
    seen.status = object.status;
    break;
  }
  await new Promise((resolve) => setTimeout(resolve, 500));
}
await counters.remove('one');

await box.remove();
seen.left = (await Array.fromAsync(client.sandboxes()))
  .map((instance) => instance.spec.name)
  .filter((name) => name.startsWith('ts-box') || name.startsWith('ts-fork'));
console.log(JSON.stringify(seen));
"""


def main():
    args = suite_parser(__doc__, "capsid", "assets", "image").parse_args()
    with suite(
        args, requires=lambda: tools("node") or prerequisites(), image=args.image
    ) as report:
        session = CliSession(args.capsid, report.state(), report.directory, args.assets)
        report.defer(NodeObserver(session).close)
        report.defer(session.stop_daemon)
        report.defer(session.remove_everything)
        session.start()
        session.command("pull", args.image, timeout=900)
        driver = DRIVER.replace("__SDK__", str(SDK))
        project = SdkProject(
            report, session, args.image, {"app.py": APP, "driver.mjs": driver}
        )
        project.run("app.py")

        reconciler = report.root / "tscounter"
        reconciler.mkdir()
        (reconciler / "script.toml").write_text('name = "tscounter"\n')
        (reconciler / "index.js").write_text(RECONCILER)
        session.command("script", "deploy", reconciler, "--timeout", "300s")
        kind = report.root / "tscounter.toml"
        kind.write_text(KIND)
        session.command("kind", "deploy", kind)

        ran = subprocess.run(
            ["node", "driver.mjs"],
            cwd=project.root,
            env=project.environment,
            capture_output=True,
            text=True,
            timeout=1200,
            check=False,
        )
        (report.directory / "driver.log").write_text(ran.stdout + ran.stderr)
        assert ran.returncode == 0, ran.stderr[-4000:]
        seen = json.loads(ran.stdout.strip().splitlines()[-1])
        report["seen"] = seen

        report.check(
            "a command's output, error output, and exit status come apart",
            seen["exec"] == [3, "out\n", "err\n"],
        )
        report.check("standard input reaches a command", seen["stdin"] == "piped")
        report.check(
            "files written from TypeScript reach commands, and back",
            seen["cat"] == "from typescript"
            and seen["read"] == "from the shell\n"
            and {"note.txt", "shell.txt"} <= set(seen["listed"]),
        )
        report.check(
            "a shell runs over an interactive session",
            seen["shell"]
            == [
                "interactive\n",
                {"outcome": {"kind": "code", "value": 5}, "timedOut": False},
            ],
        )
        report.check(
            "a fork has the sandbox's files", seen["fork"] == "from typescript"
        )
        report.check(
            "a commit is a version of an image that a sandbox starts from",
            seen["committed"] == "from typescript",
        )
        report.check(
            "a name goes back to its earlier version and keeps both",
            seen["versions"]
            == ["ts-tools@1", "ts-tools@2", "ts-copy@1", "ts-tools@1", [2, 1]]
            and seen["images"] == [],
        )
        report.check(
            "a function deployed from Python answers a call with JSON",
            seen["add"] == 5,
        )
        report.check(
            "an object applied from TypeScript gets its reconciler's status",
            seen.get("status") == {"doubled": 42},
        )
        report.check("the sandbox and its fork are removed", seen["left"] == [])
        report.succeed()


if __name__ == "__main__":
    main()
