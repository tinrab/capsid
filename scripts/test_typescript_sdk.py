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
import os
import shutil
import subprocess
import sys

from acceptance_arguments import suite_parser
from acceptance_suite import REPO, suite
from cli_session import CliSession
from host_prerequisites import prerequisites

sys.path.insert(0, str(REPO / "sdk/python"))

from capsid.options import DEFAULT_IMAGE  # noqa: E402

SDK = REPO / "sdk/typescript/sdk/src/index.ts"

APP = """
import os

import capsid

# The sandbox that runs a call imports this file too, without the suite's
# environment.
app = capsid.App("ts", cli=capsid.Cli(socket=os.environ.get("TEST_CAPSID_SOCKET")))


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


def requires():
    if shutil.which("node") is None:
        return "node is not on the path"
    return prerequisites()


def main():
    parser = suite_parser(__doc__, "capsid", "assets")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    args = parser.parse_args()
    with suite(args, "cts", requires=requires, image=args.image) as report:
        root, output = report.root, report.directory
        session = CliSession(args.capsid.resolve(), root, output, args.assets.resolve())
        report.defer(session.stop_daemon)
        session.start()
        session.command("pull", args.image, timeout=900)
        environment = {
            **os.environ,
            "CAPSID": str(session.capsid),
            "PYTHONPATH": str(REPO / "sdk/python"),
            "TEST_CAPSID_SOCKET": str(session.socket_path),
            "TEST_IMAGE": args.image,
        }

        # The SDK bundles the directory of the app's file.
        app = root / "app" / "app.py"
        app.parent.mkdir()
        app.write_text(APP)
        subprocess.run([sys.executable, app], env=environment, check=True, timeout=600)

        reconciler = root / "tscounter"
        reconciler.mkdir()
        (reconciler / "script.toml").write_text('name = "tscounter"\n')
        (reconciler / "index.js").write_text(RECONCILER)
        session.command(
            "script", "deploy", reconciler, "--timeout", "300s", timeout=360
        )
        kind = root / "tscounter.toml"
        kind.write_text(KIND)
        session.command("kind", "deploy", kind)

        driver = root / "driver.mjs"
        driver.write_text(DRIVER.replace("__SDK__", str(SDK)))
        ran = subprocess.run(
            ["node", driver],
            env=environment,
            capture_output=True,
            text=True,
            timeout=1200,
            check=False,
        )
        (output / "driver.log").write_text(ran.stdout + ran.stderr)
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
            seen["shell"] == ["interactive\n", {"kind": "code", "value": 5}],
        )
        report.check(
            "a fork has the sandbox's files", seen["fork"] == "from typescript"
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
