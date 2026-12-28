"""Reading the answer object an agent ends with, and JSON objects embedded in model text."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from pydantic import BaseModel


class ParsedAnswer(BaseModel):
    """The agent's answer; ``found`` is whether the message held the answer object."""

    found: bool
    answer: str
    query: dict[str, Any] | None


def last_object(text: str, *, accept: Callable[[dict[str, Any]], bool]) -> dict[str, Any] | None:
    """The last JSON object in ``text`` that ``accept`` takes; objects inside an accepted one are not read."""
    decoder = json.JSONDecoder()
    found: dict[str, Any] | None = None
    start = text.find("{")
    while start != -1:
        try:
            value, end = decoder.raw_decode(text, start)
        except ValueError:
            value, end = None, start + 1
        if isinstance(value, dict) and accept(value):
            found = value
        else:
            end = start + 1
        start = text.find("{", end)
    return found


def _is_answer(value: dict[str, Any]) -> bool:
    return isinstance(value.get("answer"), str) and "query" in value and (
        value["query"] is None or isinstance(value["query"], dict))


def parse_answer(message: str) -> ParsedAnswer:
    """The last ``{"answer": str, "query": object | null}`` in ``message``, else the whole message with no query."""
    obj = last_object(message, accept=_is_answer)
    if obj is None:
        return ParsedAnswer(found=False, answer=message, query=None)
    return ParsedAnswer(found=True, answer=obj["answer"], query=obj["query"])
