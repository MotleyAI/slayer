"""The JSON flavour's listed surface and help topics, pinned.

``python -m tests._json_flavour_golden`` rewrites ``tests/fixtures/json_flavour_surface.json``; it was recorded
before the SQL flavour got its own query tool and help set.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from tests._mcp_flavours import catalog, surface

GOLDEN = Path(__file__).parent / "fixtures" / "json_flavour_surface.json"
#: (toolset, read-only storage)
COMBOS = (("all", False), ("all", True), ("query", False), ("query", True))


def combo_key(toolset: str, read_only: bool) -> str:
    return f"{toolset}-{'read_only' if read_only else 'writable'}"


def snapshot() -> dict[str, Any]:
    """Each combination's instructions, description and per-tool description and schema; the topics in order."""
    combos = {}
    for toolset, read_only in COMBOS:
        served = surface("json", toolset, read_only)
        combos[combo_key(toolset, read_only)] = {
            "instructions": served.instructions,
            "description": served.description,
            "tools": {name: {"description": tool.description, "input_schema": tool.input_schema}
                      for name, tool in sorted(served.tools.items())},
        }
    topics = [{"id": t.id, "description": t.description, "body": t.body} for t in catalog("json").topics]
    return {"combos": combos, "topics": topics}


def load() -> dict[str, Any]:
    return json.loads(GOLDEN.read_text(encoding="utf-8"))


if __name__ == "__main__":
    GOLDEN.write_text(json.dumps(snapshot(), indent=1, sort_keys=True) + "\n", encoding="utf-8")
