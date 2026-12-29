"""Give the browser of this sandbox a task, and post what came out.

browser-use drives the Chromium beside it. A JSON Schema of an object says which
fields the answer has; without one it is text. The model is called through the
sandbox's `model` broker route, so its key never comes in here.

    python agent.py TASK [SCHEMA]
"""

import asyncio
import json
import os
import sys

from browser_use import Agent, Browser
from pydantic_ai import StructuredDict
from pydantic_ai.models.anthropic import AnthropicModel
from pydantic_ai.providers.anthropic import AnthropicProvider

import capsidpy

MODEL = os.environ.get("MODEL", "claude-opus-5-6")
MAX_STEPS = 40


def model():
    # The broker puts the real key in place of this one.
    provider = AnthropicProvider(api_key="brokered", base_url=capsidpy.broker("model"))
    return AnthropicModel(MODEL, provider=provider)


async def browse(task, schema):
    agent = Agent(
        task,
        llm=model(),
        browser=Browser(cdp_url="http://127.0.0.1:9222"),
        output_model_schema=StructuredDict(schema) if schema else None,
        judge=False,
    )
    history = await agent.run(max_steps=MAX_STEPS)
    if not history.is_done():
        raise SystemExit(f"the agent gave no answer: {history.error or history.status}")
    print(f"{history.steps} steps in {history.duration_s:.0f} s", flush=True)
    return history.output


def main():
    task, *schema = sys.argv[1:]
    answer = asyncio.run(browse(task, json.loads(schema[0]) if schema else None))
    capsidpy.result(json.dumps(answer).encode())


if __name__ == "__main__":
    main()
