"""An agent tree on brokered model calls.

A planner asks a model to plan the work, publishes one task per question to
`tasks`, and starts answerers as its children. Each answerer asks the model
about its share of the tasks and appends its reply to `answers`. Every model
call goes through the sandbox's `model` broker route with the official
Anthropic SDK, and the broker adds the API key on the host; no sandbox ever
holds it. The planner then follows an answerer's live output and runs a
command in it. `MODEL` selects the model.

    python agents.py plan IMAGE ANSWERERS QUESTION...
    python agents.py answer ANSWERERS
"""

import json
import os
import sys
import time
import uuid

import anthropic

import capsid
from capsid import Ledger

NAMESPACE = uuid.UUID("5d0f3c1e-6a43-4c0e-9b7e-0b8f3f2a6c51")
MODEL = os.environ.get("MODEL", "claude-haiku-5-5")


_model = None


def model():
    """An ordinary Anthropic client whose requests go through the `model` broker.

    The broker adds the real API key on the host; the key given here is a
    placeholder the broker drops.
    """
    global _model
    if _model is None:
        _model = anthropic.Anthropic(
            base_url=capsid.broker("model"), api_key="brokered"
        )
    return _model


def ask(prompt):
    """Stream one model reply: its text and seconds to first token and to the end."""
    client = model()
    started, first, text = time.monotonic(), None, ""
    with client.messages.stream(
        model=MODEL,
        max_tokens=256,
        messages=[{"role": "user", "content": prompt}],
    ) as stream:
        for delta in stream.text_stream:
            if first is None:
                first = time.monotonic() - started
            text += delta
    return text, round(first or 0, 3), round(time.monotonic() - started, 3)


def answer(count):
    me = capsid.identity()
    ordinal, name = me["ordinal"], me["replica"]
    tasks, answers = Ledger("tasks"), Ledger("answers")
    start = 1
    while True:
        page = tasks.read(start, wait=10)
        for entry in page.entries:
            if entry.index % count != ordinal:
                continue
            reply, first, total = ask(entry.json()["question"])
            try:
                answers.append(
                    json.dumps(
                        {
                            "task": entry.index,
                            "worker": name,
                            "reply": reply,
                            "first_token": first,
                            "seconds": total,
                        }
                    ),
                    request_id=uuid.uuid5(NAMESPACE, f"answer-{entry.index}"),
                )
            except capsid.CapsidError as error:
                # A restarted answerer redoes its tasks; the first answer stands.
                if error.category != "conflict":
                    raise
            with open("/tmp/answered", "a") as answered:
                answered.write(f"{entry.index}\n")
            print("answered", entry.index, flush=True)
        start = page.next


def plan(image, count, questions):
    me = capsid.identity()
    started = time.monotonic()
    outline, first, _ = ask("plan: " + " | ".join(questions))
    tasks, answers = Ledger("tasks"), Ledger("answers")
    indexes = {
        tasks.append(
            json.dumps({"question": question}),
            request_id=uuid.uuid5(NAMESPACE, question),
        ).start
        for question in questions
    }
    answerers = capsid.spawn(
        "answerers",
        image=image,
        kind="service",
        replicas=count,
        argv=["python", "/app/agents.py", "answer", str(count)],
        # The same pinned policy: public access plus the same broker routes.
        egress=me["egress"],
        # An answerer whose VM dies restarts as the same replica, locally or
        # on its worker, and redoes its share; finished answers stand.
        restart="unless_stopped",
        resources={"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
        ledgers={"tasks": "read", "answers": "append"},
        request_id=uuid.uuid5(NAMESPACE, f"answerers-{me['instance']}"),
    )
    done, start = {}, 1
    while len(done) < len(indexes):
        page = answers.read(start, wait=10)
        for entry in page.entries:
            if entry.json()["task"] in indexes:
                done[entry.json()["task"]] = entry.json()
        start = page.next
    followed = answerers.logs(replica=0, wait=5)["text"]
    probe = answerers.exec(["cat", "/tmp/answered"], replica=0)
    print(
        json.dumps(
            {
                "outline": outline,
                "first_token": first,
                "answers": sorted(done.values(), key=lambda item: item["task"]),
                "followed": followed,
                "probe": probe,
                "brokers": capsid.brokers(),
                "seconds": round(time.monotonic() - started, 2),
                "environment": sorted(os.environ),
            }
        ),
        flush=True,
    )
    answerers.remove()


def main():
    if sys.argv[1:2] == ["plan"]:
        plan(sys.argv[2], int(sys.argv[3]), sys.argv[4:])
    elif sys.argv[1:2] == ["answer"]:
        answer(int(sys.argv[2]))
    else:
        raise SystemExit(
            "usage: agents.py plan IMAGE ANSWERERS QUESTION... | answer ANSWERERS"
        )


if __name__ == "__main__":
    main()
