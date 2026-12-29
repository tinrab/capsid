"""How many messages each person sent to a chat room, kept after the room
deletes them.

    python digest.py lobby

The function `summarize` runs in a sandbox. It reads the room's messages from
the JavaScript object of the class `rooms`, and adds those it hasn't counted
to the room's key of the Python durable class `chat-digest`, whose counts stay
in its own SQLite database.
"""

import json
import sys

import capsidpy

SMALL = {"memory_mib": 256, "writable_mib": 512}

# `durables` lets the app's sandboxes call the script's class too.
app = capsidpy.App("chat", durables=["rooms"])


@app.durable(**SMALL, storage_mib=16, idle=30)
class Digest:
    def add(self, messages):
        """Count the messages after the last one counted, and return the counts."""
        digest = self.storage.get("digest", {"seen": 0, "counts": {}})
        for message in messages:
            if message["id"] > digest["seen"]:
                name = message["name"]
                digest["counts"][name] = digest["counts"].get(name, 0) + 1
                digest["seen"] = message["id"]
        self.storage.put("digest", digest)
        return digest["counts"]


@app.function(**SMALL)
def summarize(room):
    messages = capsidpy.Durable("rooms", room).history.remote()
    return Digest.get(room).add.remote(messages)


if __name__ == "__main__":
    app.deploy()
    print(json.dumps(summarize.remote(sys.argv[1]), sort_keys=True))
