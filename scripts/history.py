#!/usr/bin/env python3
"""Check that a history of reads and writes of keys is linearizable.

Each key is a register, checked on its own: a history is linearizable when
every operation can be put at one instant between its start and its end, in
an order where each read returns the value of the write before it. The search
is Wing and Gong's, with Lowe's memoization of the operations already placed
and the state they left, as Porcupine does it.

A write whose outcome is unknown, such as one that timed out, may have taken
effect at any time after it started, or never: its end is open. A read that
failed says nothing and is left out.

    python scripts/history.py HISTORY.jsonl

reads one operation per line, `{"key", "kind": "read"|"write", "value",
"start", "end"}`, with `"end": null` for an unknown outcome, and exits 1 when
a key's history is not linearizable.
"""

import json
import math
import sys
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Operation:
    key: str
    kind: str
    # What a write wrote, or what a read returned; None for a missing key.
    value: Any
    start: float
    # None when the outcome is unknown.
    end: float | None


@dataclass
class _Entry:
    time: float
    call: bool
    operation: int
    match: "_Entry | None" = None
    previous: "_Entry | None" = None
    next: "_Entry | None" = None


def _entries(operations: list[Operation]) -> _Entry:
    """The calls and returns in time order, as a doubly linked list after a
    sentinel; at the same time a call comes first, so the two overlap."""
    events = []
    for number, operation in enumerate(operations):
        call = _Entry(operation.start, True, number)
        end = math.inf if operation.end is None else operation.end
        back = _Entry(end, False, number)
        call.match = back
        events += [call, back]
    events.sort(key=lambda entry: (entry.time, not entry.call))
    head = _Entry(-math.inf, False, -1)
    previous = head
    for entry in events:
        previous.next, entry.previous = entry, previous
        previous = entry
    return head


def _lift(entry: _Entry) -> None:
    for item in (entry, entry.match):
        item.previous.next = item.next
        if item.next is not None:
            item.next.previous = item.previous


def _unlift(entry: _Entry) -> None:
    for item in (entry.match, entry):
        item.previous.next = item
        if item.next is not None:
            item.next.previous = item


def _step(state: Any, operation: Operation) -> tuple[bool, Any]:
    if operation.kind == "write":
        return True, operation.value
    return operation.value == state, state


def linearizable(operations: Iterable[Operation], initial: Any = None) -> bool:
    """Whether the operations on one register are linearizable from `initial`."""
    operations = list(operations)
    head = _entries(operations)
    seen: set[tuple[int, Any]] = set()
    stack: list[tuple[_Entry, Any]] = []
    placed, state = 0, initial
    entry = head.next
    while head.next is not None:
        if entry.call:
            fits, after = _step(state, operations[entry.operation])
            mark = placed | (1 << entry.operation)
            if fits and (mark, after) not in seen:
                seen.add((mark, after))
                stack.append((entry, state))
                placed, state = mark, after
                _lift(entry)
                entry = head.next
                continue
            entry = entry.next
        else:
            # An operation returned before any order could place it.
            if not stack:
                return False
            entry, state = stack.pop()
            placed &= ~(1 << entry.operation)
            _unlift(entry)
            entry = entry.next
    return True


def check(operations: Iterable[Operation]) -> dict[str, bool]:
    """Whether each key's history is linearizable."""
    keys: dict[str, list[Operation]] = defaultdict(list)
    for operation in operations:
        keys[operation.key].append(operation)
    return {key: linearizable(history) for key, history in keys.items()}


def load(lines: Iterable[str]) -> list[Operation]:
    return [Operation(**json.loads(line)) for line in lines if line.strip()]


def main() -> int:
    with open(sys.argv[1]) as file:
        results = check(load(file))
    broken = sorted(key for key, ok in results.items() if not ok)
    for key in broken:
        print(f"not linearizable: {key}")
    print(f"{len(results) - len(broken)} of {len(results)} keys are linearizable")
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
