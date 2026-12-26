"""A client of `capsid mcp`, as an agent's program would be one."""

import base64
import json
import os
import selectors
import subprocess
import time


class Mcp:
    """A client of `capsid mcp` over its standard input and output."""

    def __init__(self, session, log, *options):
        self.process = session.spawn(
            *("mcp", *options),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=log,
        )
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)
        self.buffer = b""
        self.last_id = 0

    def initialize(self):
        result = self.request(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "acceptance", "version": "0"},
            },
        )
        self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return result

    def send(self, message):
        self.process.stdin.write(json.dumps(message).encode() + b"\n")
        self.process.stdin.flush()

    def line(self, deadline):
        while b"\n" not in self.buffer:
            if not self.selector.select(max(deadline - time.monotonic(), 0)):
                raise TimeoutError("capsid mcp did not answer")
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise EOFError("capsid mcp exited")
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        return json.loads(line)

    def request(self, method, params, timeout=300):
        self.last_id += 1
        self.send(
            {"jsonrpc": "2.0", "id": self.last_id, "method": method, "params": params}
        )
        deadline = time.monotonic() + timeout
        while True:
            message = self.line(deadline)
            if message.get("id") == self.last_id:
                assert "error" not in message, message
                return message["result"]

    def content(self, tool, arguments):
        """What a tool answers: its value, whether it failed, and its pictures."""
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        text, *images = result["content"]
        assert all(image["mimeType"] == "image/png" for image in images), images
        pictures = [base64.b64decode(image["data"]) for image in images]
        return json.loads(text["text"]), result.get("isError", False), pictures

    def call(self, tool, /, **arguments):
        """A tool's answer, and whether it is a failure."""
        value, failed, pictures = self.content(tool, arguments)
        assert not pictures, tool
        return value, failed

    def answer(self, tool, /, **arguments):
        value, failed = self.call(tool, **arguments)
        assert not failed, (tool, value)
        return value

    def picture(self, tool, /, **arguments):
        """The answer of a tool that returns a picture beside it."""
        value, failed, pictures = self.content(tool, arguments)
        assert not failed, (tool, value)
        [picture] = pictures
        return value, picture

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=30)
