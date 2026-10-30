"""An agent tree on brokered model calls.

A planner asks a model to plan the work, publishes one task per question to
`tasks`, and starts answerers as its children. Each answerer asks the model
about its share of the tasks and appends its reply to `answers`. Every model
call goes through the sandbox's `model` broker route, which adds the API key on
the host; no sandbox ever holds it. The planner then follows an answerer's live
output and runs a command in it.

    python agents.py plan IMAGE ANSWERERS QUESTION...
    python agents.py answer ANSWERERS
"""

import json
import os
import sys
import time
import urllib.request
import uuid

import cell
from cell import Ledger

NAMESPACE = uuid.UUID("5d0f3c1e-6a43-4c0e-9b7e-0b8f3f2a6c51")


def ask(prompt):
    """Stream one model reply: its text and seconds to first token and to the end."""
    request = urllib.request.Request(
        cell.broker("model") + "/v1/messages",
        data=json.dumps(
            {
                "model": "fixture",
                "stream": True,
                "messages": [{"role": "user", "content": prompt}],
            }
        ).encode(),
        headers={"content-type": "application/json"},
        method="POST",
    )
    started, first, text = time.monotonic(), None, ""
    with urllib.request.urlopen(request, timeout=60) as response:
        for line in response:
            if not line.startswith(b"data: "):
                continue
            payload = line[len(b"data: ") :].strip()
            if payload == b"[DONE]":
                break
            if first is None:
                first = time.monotonic() - started
            text += json.loads(payload)["delta"]
    return text, round(first or 0, 3), round(time.monotonic() - started, 3)


def answer(count):
    me = cell.identity()
    ordinal, name = me["ordinal"], me["replica"]
    tasks, answers = Ledger("tasks"), Ledger("answers")
    start = 1
    while True:
        page = tasks.read(start, wait_millis=10_000)
        for entry in page["entries"]:
            if entry["index"] % count != ordinal:
                continue
            reply, first, total = ask(entry["data"]["question"])
            answers.append(
                {
                    "task": entry["index"],
                    "worker": name,
                    "reply": reply,
                    "first_token": first,
                    "seconds": total,
                },
                request_id=uuid.uuid5(NAMESPACE, f"answer-{entry['index']}"),
            )
            with open("/tmp/answered", "a") as answered:
                answered.write(f"{entry['index']}\n")
            print("answered", entry["index"], flush=True)
        start = page["next"]


def plan(image, count, questions):
    me = cell.identity()
    started = time.monotonic()
    outline, first, _ = ask("plan: " + " | ".join(questions))
    tasks, answers = Ledger("tasks"), Ledger("answers")
    indexes = {
        tasks.append({"question": question}, request_id=uuid.uuid5(NAMESPACE, question))
        for question in questions
    }
    answerers = cell.spawn(
        "answerers",
        image=image,
        kind="service",
        replicas=count,
        command=["python", "/app/agents.py", "answer", str(count)],
        # The same pinned policy: public access plus the same broker routes.
        egress=me["egress"],
        resources={"cpu": 1, "memory": "256MiB", "writable": "64MiB"},
        ledgers={"tasks": "read", "answers": "append"},
        request_id=uuid.uuid5(NAMESPACE, f"answerers-{me['instance']}"),
    )
    done, start = {}, 1
    while len(done) < len(indexes):
        page = answers.read(start, wait_millis=10_000)
        for entry in page["entries"]:
            if entry["data"]["task"] in indexes:
                done[entry["data"]["task"]] = entry["data"]
        start = page["next"]
    followed = answerers.logs(replica=0, wait_millis=5_000)["text"]
    probe = answerers.exec(["cat", "/tmp/answered"], replica=0)
    print(
        json.dumps(
            {
                "outline": outline,
                "first_token": first,
                "answers": sorted(done.values(), key=lambda item: item["task"]),
                "followed": followed,
                "probe": probe,
                "brokers": cell.brokers(),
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
