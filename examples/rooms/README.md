# Chat rooms

Chat rooms built from durables: one JavaScript object per room, one per API key for its rate limit, and a Python durable that counts what each person said in a room.

| File          | What it is                                                                                                 |
| ------------- | ---------------------------------------------------------------------------------------------------------- |
| `chat/`       | The script `chat`, which exports the classes `Room` and `RateLimit`                                        |
| `rooms.toml`  | The durable class `rooms`, backed by `Room`: WebSockets, messages in SQLite, and an alarm that clears them |
| `limits.toml` | The durable class `limits`, backed by `RateLimit`: a token bucket per API key                              |
| `digest.py`   | A Python app with the durable class `chat-digest` and the function `chat-summarize`                        |

A room keeps its messages for `KEEP_SECONDS`, 120 in `chat/script.toml`, and an API key can send `MESSAGES_PER_MINUTE`, 10.
Both are short so that you can watch them work; raise them for real use.

## Run it

Create the classes first, then deploy the script that binds them, and put an edge route to the rooms:

```sh
capsid durable class create examples/rooms/rooms.toml
capsid durable class create examples/rooms/limits.toml
capsid script deploy examples/rooms/chat
capsid route put chat --durable rooms
capsid key create ana --route chat
```

The route takes the room from the first segment of the path, and `key create` prints the key's `secret`, which goes in `KEY` below.
The addresses assume an edge, which `sudo capsid install --edge 127.0.0.1:8000` turns on.
Join a room with any WebSocket client, such as `websocat`, and type messages:

```sh
websocat "ws://chat.localhost:8000/lobby?name=ana" -H "Authorization: Bearer $KEY"
```

Send a message and read the history over HTTP:

```sh
curl -H "Authorization: Bearer $KEY" "http://chat.localhost:8000/lobby/messages?name=ana" -d hi
curl -H "Authorization: Bearer $KEY" http://chat.localhost:8000/lobby/history
```

Count the messages of a room with the Python app, which pulls its image the first time:

```sh
python examples/rooms/digest.py lobby
```

Run it again after the room's alarm cleared the messages, and the counts are still there.

`just test-examples rooms --report-dir DIRECTORY` runs all of this against a fresh daemon.
The guide [Build a chat room with durable scripts](../../www/docs/content/docs/guides/build-a-chat-room-with-durable-scripts.mdx) walks through it.
