"""The read-only SLayer MCP server every agent and the grader reach SLayer through."""

from __future__ import annotations

import sys
from collections.abc import Collection

SERVER_NAME = "slayer"
_SEPARATORS = ("__", ".", "/", ":")


def server_command(storage: str) -> list[str]:
    """``slayer mcp`` over ``storage`` with read-only storage, in this interpreter."""
    return [sys.executable, "-m", "slayer", "mcp", "--read-only-storage", "--storage", storage]


def is_slayer_tool(name: str, *, tools: Collection[str]) -> bool:
    """Whether an agent's tool name is one of the SLayer server's ``tools``, as Claude Code or ACP agents name it."""
    prefixes = [f"mcp__{SERVER_NAME}__", *(f"{SERVER_NAME}{s}" for s in _SEPARATORS)]
    return any(name.startswith(p) and name[len(p):] in tools for p in prefixes)
