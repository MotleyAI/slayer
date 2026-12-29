"""Schema noise removal for the MCP tool list."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

_NULL = {"type": "null"}
#: Keywords whose value maps names to schemas.
_DEFS = "$defs"
_SCHEMA_MAPS = frozenset({"properties", _DEFS, "patternProperties"})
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


def advertised_schema(schema: dict[str, Any], *, properties: frozenset[str]) -> dict[str, Any]:
    """``schema`` listing only ``properties``, without the ``$defs`` no kept property reaches."""
    out = {**schema, "properties": {k: v for k, v in schema.get("properties", {}).items() if k in properties}}
    if "required" in out:
        out["required"] = [r for r in out["required"] if r in properties]
    defs = out.pop(_DEFS, None)
    if not defs:
        return out
    reached: set[str] = set()
    pending = _refs(out)
    while pending:
        name = pending.pop()
        if name in reached or name not in defs:
            continue
        reached.add(name)
        pending |= _refs(defs[name])
    if reached:
        out[_DEFS] = {k: v for k, v in defs.items() if k in reached}
    return out


def described_schema(schema: dict[str, Any], *, descriptions: Mapping[str, str | None],
                     required: frozenset[str] = frozenset()) -> dict[str, Any]:
    """``schema`` with its listed properties' descriptions replaced (``None`` drops one) and ``required`` added."""
    properties = {}
    for name, prop in schema.get("properties", {}).items():
        if name not in descriptions:
            properties[name] = prop
            continue
        text = descriptions[name]
        properties[name] = ({k: v for k, v in prop.items() if k != "description"} if text is None
                            else {**prop, "description": text})
    out = {**schema, "properties": properties}
    wanted = [*out.get("required", []), *sorted(required - set(out.get("required", [])))]
    if wanted:
        out["required"] = wanted
    return out


def _refs(node: Any) -> set[str]:
    """The ``#/$defs/<name>`` names ``node`` references."""
    if isinstance(node, list):
        return {r for item in node for r in _refs(item)}
    if not isinstance(node, dict):
        return set()
    found = {node["$ref"].removeprefix(f"#/{_DEFS}/")} if isinstance(node.get("$ref"), str) else set()
    return found | {r for key, value in node.items() if key not in _DATA for r in _refs(value)}
