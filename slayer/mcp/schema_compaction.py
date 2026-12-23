"""Schema noise removal for the MCP tool list."""

from __future__ import annotations

from typing import Any

_NULL = {"type": "null"}
#: Keywords whose value maps names to schemas.
_SCHEMA_MAPS = frozenset({"properties", "$defs", "patternProperties"})
#: Keywords whose value is data, never a schema.
_DATA = frozenset({"default", "enum", "const", "examples", "required", "discriminator"})


def compact_schema(schema: Any) -> Any:
    """``schema`` without ``title`` keywords, ``additionalProperties: true`` and null defaults (with their null
    branches); ``schema`` itself is not mutated."""
    if isinstance(schema, list):
        return [compact_schema(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    out: dict[str, Any] = {}
    for key, value in schema.items():
        if key == "title" or (key == "additionalProperties" and value is True):
            continue
        if key in _DATA:
            out[key] = value
        elif key in _SCHEMA_MAPS and isinstance(value, dict):
            out[key] = {name: compact_schema(sub) for name, sub in value.items()}
        else:
            out[key] = compact_schema(value)
    if "default" in out and out["default"] is None:
        return _without_null(out)
    return out


def _without_null(node: dict[str, Any]) -> dict[str, Any]:
    """``node`` without its null default and null branch; a lone branch replaces the union unless keys clash."""
    rest = {k: v for k, v in node.items() if k != "default"}
    if "anyOf" not in rest:
        return rest
    branches = [b for b in rest.pop("anyOf") if b != _NULL]
    if not branches:
        return rest
    if len(branches) == 1 and isinstance(branches[0], dict) and not set(branches[0]) & set(rest):
        return {**branches[0], **rest}
    return {"anyOf": branches, **rest}
