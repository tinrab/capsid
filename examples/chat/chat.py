"""Ask a model that only has a GPU while someone asks.

The host needs an edge, such as with `sudo capsid install --edge 127.0.0.1:8000`.
Get the model and the server, and deploy it:

    hf download HuggingFaceTB/SmolLM2-360M-Instruct-GGUF --local-dir model
    capsid dataset create smollm2
    capsid dataset put smollm2 model
    capsid pull --runtime gvisor ghcr.io/ggml-org/llama.cpp:server-cuda
    capsid deploy -d chat.toml

Give it an address and a key:

    capsid route put chat --service chat --port 8080 --wait-timeout 5m
    capsid key create chat --route chat

Then ask:

    CHAT_KEY=csk_... python3 chat.py "What is a microVM?"

Any client for OpenAI's API works the same way, with the key as its API key.
"""

import json
import os
import sys
import urllib.request

ADDRESS = os.environ.get("CHAT_URL", "http://chat.localhost:8000")


def ask(question, address=ADDRESS, host=None):
    """The answer, in the pieces that the model writes."""
    body = {
        "model": "smollm2",
        "messages": [{"role": "user", "content": question}],
        "max_tokens": 200,
        "stream": True,
    }
    headers = {
        "authorization": f"Bearer {os.environ['CHAT_KEY']}",
        "content-type": "application/json",
    }
    if host:
        headers["host"] = host
    request = urllib.request.Request(
        f"{address}/v1/chat/completions", json.dumps(body).encode(), headers
    )
    with urllib.request.urlopen(request, timeout=300) as response:
        for line in response:
            event = line.decode().strip().removeprefix("data: ")
            if event == "[DONE]":
                return
            if event:
                choices = json.loads(event)["choices"]
                if choices and (text := choices[0]["delta"].get("content")):
                    yield text


if __name__ == "__main__":
    for piece in ask(" ".join(sys.argv[1:]), host=os.environ.get("CHAT_HOST")):
        print(piece, end="", flush=True)
    print()
