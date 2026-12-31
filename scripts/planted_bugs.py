"""Versions of `examples/databases/kv.ts` with one mistake each.

Every mistake is one that databases have had. It replaces text that occurs a
known number of times in the store or in the SDK's replica, so a change to
either that the mistake doesn't fit anymore stops the suite.
"""

import dataclasses
import shutil
from pathlib import Path

from repository import REPO

STORE = "kv.ts"
LEDGER = "ledger.js"
REPLICA = "replica.js"

EXAMPLE = REPO / "examples/databases" / STORE
SDK = REPO / "sdk/typescript/sdk"


@dataclasses.dataclass(frozen=True)
class Bug:
    """One mistake, and the only text that differs."""

    name: str
    file: str
    right: str
    wrong: str
    times: int = 1


BUGS = [
    Bug(
        "the-holder-reads-its-memory",
        STORE,
        "await (index === null ?",
        "if (!replica.holding || index !== null) await (index === null ?",
    ),
    Bug(
        "every-replica-reads-its-memory",
        STORE,
        "await (index === null ? replica.barrier() : replica.waitFor(Number(index)));",
        "",
    ),
    Bug(
        "answers-before-the-append",
        STORE,
        "({ index } = await writer.append(JSON.stringify(change)));",
        "index = memory.index + 1;\n"
        "      void writer.append(JSON.stringify(change)).catch(() => {});",
    ),
    Bug(
        "a-retry-is-a-new-request",
        LEDGER,
        "return await this.transport.call(method, this.route(suffix), request);",
        "Object.assign(request.headers, requestHeaders({}));\n"
        "return await this.transport.call(method, this.route(suffix), request);",
    ),
    Bug(
        "says-nothing-was-done",
        STORE,
        "({ index } = await writer.append(JSON.stringify(change)));",
        "const late = new Promise<never>((_, reject) => {\n"
        "        setTimeout(() => reject(new Busy('the ledger is slow')), 300);\n"
        "      });\n"
        "      ({ index } = await Promise.race([writer.append(JSON.stringify(change)), late]));",
    ),
    Bug(
        "applies-the-end-of-a-snapshot-again",
        STORE,
        "this.index = snapshot.index;",
        "this.index = Math.max(snapshot.index - 20, 0);",
    ),
    Bug(
        "a-snapshot-claims-more-than-it-has",
        REPLICA,
        "[await this.state.applied(), await this.state.snapshot()]",
        "[(await this.state.applied()) + 1, await this.state.snapshot()]",
    ),
    Bug(
        "decides-during-another-append",
        STORE,
        "function store(change: Change, headers: http.IncomingHttpHeaders): Promise<Answer> {\n"
        "  return replica.writing(async (writer) => {\n"
        "    let index = change.request && memory.requests.get(change.request);\n"
        "    if (!index) {\n"
        "      const version = etag(memory.items.get(change.key)?.version);\n",
        "function store(change: Change, headers: http.IncomingHttpHeaders): Promise<Answer> {\n"
        "  const version = etag(memory.items.get(change.key)?.version);\n"
        "  return replica.writing(async (writer) => {\n"
        "    let index = change.request && memory.requests.get(change.request);\n"
        "    if (!index) {\n",
    ),
    Bug(
        "decides-before-it-applied-everything",
        REPLICA,
        "            for (;;) {\n                const page = await this.ledger.read({",
        "            const { next } = await this.ledger.tail();\n"
        "            return await work(new ReplicaWriter(this, next));\n"
        "            for (;;) {\n"
        "                const page = await this.ledger.read({",
    ),
    Bug(
        "ignores-the-snapshot-behind-a-trim",
        REPLICA,
        "await this.state.restore(await this.ledger.snapshot(page.trimmed.index));",
        "this.state.index = page.trimmed.index;",
        times=2,
    ),
    Bug(
        "forwards-a-write-again",
        STORE,
        "return await forward(request, sent);",
        "for (;;) {\n"
        "      try {\n"
        "        return await forward(request, sent);\n"
        "      } catch {\n"
        "        await new Promise((resolve) => setTimeout(resolve, 200));\n"
        "      }\n"
        "    }",
    ),
]


def write(directory: Path, bug: Bug | None = None) -> Path:
    """Writes the store with the SDK beside it, and with `bug`; returns the program."""
    sdk = directory / "node_modules/@capsidjs/sdk"
    shutil.copytree(SDK / "dist", sdk / "dist")
    shutil.copy(SDK / "package.json", sdk)
    program = directory / STORE
    shutil.copy(EXAMPLE, program)
    if bug is not None:
        path = program if bug.file == STORE else sdk / "dist/guest" / bug.file
        text = path.read_text()
        found = text.count(bug.right)
        if found != bug.times:
            raise ValueError(
                f"{bug.name}: {bug.file} has its text {found} times, not {bug.times}"
            )
        path.write_text(text.replace(bug.right, bug.wrong))
    return program
