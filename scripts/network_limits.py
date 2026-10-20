"""Read the compiled network budget for acceptance fixtures and policy proofs."""

import json
from pathlib import Path

PATH = Path(__file__).resolve().parent.parent / "network/limits.json"


def budget():
    return json.loads(PATH.read_text())


def policy(template):
    for key, value in budget().items():
        template = template.replace(f"@CELL_{key.upper()}@", str(value))
    return template
