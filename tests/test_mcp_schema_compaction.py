"""The one generic compaction every listed MCP input schema goes through, on hand-written schemas."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from slayer.mcp.schema_compaction import compact_schema

NULL = {"type": "null"}


def test_title_keywords_dropped_at_every_node() -> None:
    schema = {
        "title": "Args",
        "type": "object",
        "properties": {"n": {"title": "N", "type": "integer"}},
        "$defs": {"Item": {"title": "Item", "type": "object", "properties": {"k": {"title": "K", "type": "string"}}}},
    }
    assert compact_schema(schema) == {
        "type": "object",
        "properties": {"n": {"type": "integer"}},
        "$defs": {"Item": {"type": "object", "properties": {"k": {"type": "string"}}}},
    }


@pytest.mark.parametrize("keyword", ["title", "default", "description", "type", "anyOf", "additionalProperties"])
def test_a_property_named_like_a_keyword_is_kept(keyword: str) -> None:
    schema = {"type": "object", "properties": {keyword: {"title": "X", "type": "string"}}}
    assert compact_schema(schema) == {"type": "object", "properties": {keyword: {"type": "string"}}}


def test_a_definition_named_title_is_kept() -> None:
    schema = {"$defs": {"title": {"title": "Title", "type": "string"}}, "$ref": "#/$defs/title"}
    assert compact_schema(schema) == {"$defs": {"title": {"type": "string"}}, "$ref": "#/$defs/title"}


def test_a_null_default_union_collapses_to_its_branch() -> None:
    node = {"anyOf": [{"type": "integer"}, NULL], "default": None, "description": "Cap.", "title": "Cap"}
    assert compact_schema(node) == {"type": "integer", "description": "Cap."}


def test_a_null_default_ref_union_collapses_to_the_ref() -> None:
    node = {"anyOf": [{"$ref": "#/$defs/R"}, NULL], "default": None, "description": "R."}
    assert compact_schema(node) == {"$ref": "#/$defs/R", "description": "R."}


def test_a_multi_branch_union_keeps_its_non_null_branches() -> None:
    node = {"anyOf": [{"type": "string"}, {"type": "integer"}, NULL], "default": None, "description": "D."}
    assert compact_schema(node) == {"anyOf": [{"type": "string"}, {"type": "integer"}], "description": "D."}


def test_a_null_default_without_a_union_loses_the_default() -> None:
    assert compact_schema({"description": "Any value.", "default": None}) == {"description": "Any value."}


def test_a_null_branch_without_a_null_default_is_kept() -> None:
    node = {"anyOf": [{"type": "string"}, NULL], "description": "null clears it."}
    assert compact_schema(node) == node


def test_a_nested_null_branch_under_a_collapsed_node_is_kept() -> None:
    node = {
        "anyOf": [{"type": "array", "items": {"anyOf": [{"type": "string"}, NULL]}}, NULL],
        "default": None,
        "description": "Bounds.",
    }
    assert compact_schema(node) == {
        "type": "array", "items": {"anyOf": [{"type": "string"}, NULL]}, "description": "Bounds.",
    }


def test_a_key_clash_keeps_the_one_branch_union() -> None:
    node = {"anyOf": [{"type": "string", "description": "Inner."}, NULL], "default": None, "description": "Outer."}
    assert compact_schema(node) == {"anyOf": [{"type": "string", "description": "Inner."}], "description": "Outer."}


def test_a_non_null_default_is_kept_as_written() -> None:
    node = {"type": "object", "default": {"title": "kept", "default": None}, "title": "T"}
    assert compact_schema(node) == {"type": "object", "default": {"title": "kept", "default": None}}


@pytest.mark.parametrize("keyword", ["enum", "const", "examples"])
def test_data_keywords_are_not_walked(keyword: str) -> None:
    value: Any = [{"title": "kept", "default": None}] if keyword != "const" else {"title": "kept"}
    assert compact_schema({keyword: value}) == {keyword: value}


def test_open_additional_properties_dropped_and_closed_kept() -> None:
    schema = {
        "type": "object",
        "properties": {
            "open": {"type": "object", "additionalProperties": True},
            "typed": {"type": "object", "additionalProperties": {"title": "V", "type": "string"}},
        },
        "additionalProperties": False,
    }
    assert compact_schema(schema) == {
        "type": "object",
        "properties": {
            "open": {"type": "object"},
            "typed": {"type": "object", "additionalProperties": {"type": "string"}},
        },
        "additionalProperties": False,
    }


def test_the_input_is_not_mutated() -> None:
    schema = {
        "title": "Args",
        "properties": {"a": {"anyOf": [{"type": "integer"}, NULL], "default": None, "title": "A"}},
        "additionalProperties": True,
    }
    before = copy.deepcopy(schema)
    compact_schema(schema)
    assert schema == before


def test_compaction_is_idempotent() -> None:
    schema = {
        "title": "Args",
        "properties": {
            "a": {"anyOf": [{"type": "string", "description": "In."}, NULL], "default": None, "description": "Out."},
            "b": {"anyOf": [{"type": "integer"}, NULL], "default": None, "title": "B"},
        },
    }
    once = compact_schema(schema)
    assert compact_schema(once) == once
