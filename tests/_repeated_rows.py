"""Finders for the ``repeated_rows`` warning and its refusal, on a response or a surface's reply."""

from __future__ import annotations

import json
import re
from typing import Any

REPEATED_ROWS = "repeated_rows"
#: The typed refusal ``to_many_handling: "error"`` raises in place of the warning.
REPEATED_ROWS_ERROR = "RepeatedRowsError"
SELF_JOIN_ON = "e.mgr = m.empno"


def _kind(warning: Any) -> str:
    return warning.get("kind", "") if isinstance(warning, dict) else getattr(warning, "kind", "")


def warning_text(warning: Any) -> str:
    """Every value a warning carries, and its message."""
    if isinstance(warning, dict):
        return json.dumps(warning)
    return f"{warning.model_dump_json()} {warning.human_message()}"


def repeated(warnings: Any) -> list[Any]:
    """The ``repeated_rows`` warnings among ``warnings``."""
    return [w for w in warnings or () if _kind(w) == REPEATED_ROWS]


def _strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [s for v in value.values() for s in _strings(v)]
    if isinstance(value, (list, tuple)):
        return [s for v in value for s in _strings(v)]
    return []


def assert_names(warning: Any, *, alias: str | None = None, texts: tuple[str, ...] = ()) -> None:
    """``warning`` holds ``alias`` as a value of its own and contains each of ``texts``."""
    text = warning_text(warning)
    for wanted in texts:
        assert wanted in text, f"{wanted!r} not in {text}"
    if alias is not None:
        payload = warning if isinstance(warning, dict) else warning.model_dump(mode="json")
        assert alias in _strings(payload) or re.search(rf"\balias '?{re.escape(alias)}'?\b", text), text


def assert_one(warnings: Any, *, alias: str | None = None, texts: tuple[str, ...] = ()) -> Any:
    """Exactly one ``repeated_rows`` warning, naming ``alias`` and ``texts``; returns it."""
    found = repeated(warnings)
    assert len(found) == 1, [warning_text(w) for w in warnings or ()]
    assert_names(found[0], alias=alias, texts=texts)
    return found[0]


def assert_none(warnings: Any) -> None:
    assert not repeated(warnings), [warning_text(w) for w in warnings or ()]
