"""Versions of `examples/databases/kv.ts` with one mistake each.

Every mistake is one that databases have had. It replaces text that occurs once
in the store or in the SDK's replica, so a change to either that the mistake
doesn't fit anymore stops the suite.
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
    """One mistake: the texts of a file that differ, each with what it becomes."""

    name: str
    file: str
    edits: dict[str, str]


BUGS = [
    Bug(
        "the-holder-reads-its-memory",
        STORE,
        {
            "await shard.barrier({ timeout: READ_TIMEOUT });": (
                "if (!shard.holding) await shard.barrier({ timeout: READ_TIMEOUT });"
            )
        },
    ),
    Bug(
        "every-replica-reads-its-memory",
        STORE,
        {"await shard.barrier({ timeout: READ_TIMEOUT });": ""},
    ),
    Bug(
        "answers-before-the-append",
        STORE,
        {
            "const { index } = await writer.append(JSON.stringify(change));": (
                "const index = shard.state.index + 1;\n"
                "      void writer.append(JSON.stringify(change)).catch(() => {});"
            )
        },
    ),
    Bug(
        "a-retry-is-a-new-request",
        LEDGER,
        {
            "return await this.transport.call(method, this.route(suffix), request);": (
                "Object.assign(request.headers, requestHeaders({}));\n"
                "return await this.transport.call(method, this.route(suffix), request);"
            )
        },
    ),
    Bug(
        "says-nothing-was-done",
        STORE,
        {
            "const { index } = await writer.append(JSON.stringify(change));": (
                "const late = new Promise<never>((_, reject) => {\n"
                "        void setTimeout(300).then(() => reject(new Busy('the ledger is slow')));\n"
                "      });\n"
                "      const { index } = await Promise.race([\n"
                "        writer.append(JSON.stringify(change)),\n"
                "        late,\n"
                "      ]);"
            )
        },
    ),
    Bug(
        "applies-the-end-of-a-snapshot-again",
        STORE,
        {
            "this.index = snapshot.index;": (
                "this.index = Math.max(snapshot.index - 20, 0);"
            )
        },
    ),
    Bug(
        "a-snapshot-claims-more-than-it-has",
        REPLICA,
        {
            "[await this.state.applied(), await this.state.snapshot()]": (
                "[(await this.state.applied()) + 1, await this.state.snapshot()]"
            )
        },
    ),
    Bug(
        "decides-during-another-append",
        STORE,
        {
            "return routed(request, key, (shard, sent) =>\n    shard.writing(": (
                "return routed(request, key,"
                " (shard, sent, early = etag(shard.state.items.get(key)?.version)) =>\n"
                "    shard.writing("
            ),
            "const before = etag(items.get(key)?.version);": "const before = early;",
        },
    ),
    Bug(
        "decides-before-it-applied-everything",
        REPLICA,
        {
            "        for (;;) {\n"
            "            const start = (await this.state.applied()) + 1;\n"
            "            const page = await this.ledger.read({ from: start });": (
                "        for (;;) {\n"
                "            break;\n"
                "            const start = (await this.state.applied()) + 1;\n"
                "            const page = await this.ledger.read({ from: start });"
            ),
            "new ReplicaWriter(this, (await this.state.applied()) + 1)": (
                "new ReplicaWriter(this, (await this.ledger.tail()).next)"
            ),
        },
    ),
    Bug(
        "ignores-the-snapshot-behind-a-trim",
        REPLICA,
        {
            "await this.state.restore(await this.ledger.snapshot(page.trimmed.index));": (
                "this.state.index = page.trimmed.index;"
            )
        },
    ),
    Bug(
        "forwards-a-write-again",
        STORE,
        {
            "return forward(request, sent, holder.data);": (
                "for (;;) {\n"
                "    const answer = await forward(request, sent, holder.data);\n"
                "    if (answer.status !== 504) return answer;\n"
                "    await setTimeout(200);\n"
                "  }"
            )
        },
    ),
    Bug(
        "reads-a-shard-that-ended",
        STORE,
        {
            "if (shard.ended !== undefined) {\n    throw new Busy('the shard was split');\n  }": "",
            "let found = listed.find(({ writable }) => writable)?.shard;": (
                "let found = (listed.find(({ shard }) => replica.shard(shard)?.ready)\n"
                "    ?? listed.find(({ writable }) => writable))?.shard;"
            ),
            "const ended = replica.shard(found)?.ended;": "const ended = undefined;",
        },
    ),
    Bug(
        "copies-a-shard-before-its-end",
        REPLICA,
        {
            "await shard.end(numbers);": (
                "this.listed = new Map([...this.listed, ...created.map((each) => [each.shard, each])]);\n"
                "            await Promise.all(numbers.map((number) => this.open(number)));\n"
                "            await shard.end(numbers);"
            ),
            "await source.finish();": "if (!source.holding) await source.finish();",
        },
    ),
    Bug(
        "both-halves-have-the-key-at-the-border",
        STORE,
        {"{ from, to: middle },": "{ from, to: `${middle}\\0` },"},
    ),
    Bug(
        "a-range-stops-at-the-border-of-a-shard",
        STORE,
        {"(beyond ? range.to : null)": "null"},
    ),
    Bug(
        "leaves-the-idempotency-keys-behind",
        STORE,
        {
            "this.fill([...parent.items], [...parent.requests]);": (
                "this.fill([...parent.items], []);"
            )
        },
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
        for right, wrong in bug.edits.items():
            if text.count(right) != 1:
                raise ValueError(f"{bug.name}: {bug.file} doesn't have {right} once")
            text = text.replace(right, wrong)
        path.write_text(text)
    return program
