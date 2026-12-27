"""LookML ``${…}`` references, each in one of four namespaces: the view's table, a field of the same view, a field of
another view, and another view's table (``${view.SQL_TABLE_NAME}``)."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Literal

from pydantic import BaseModel, ConfigDict

_REF = re.compile(r"\$\{([^{}]*)\}")
RefKind = Literal["table", "field", "sql_table_name"]


class Ref(BaseModel):
    """One ``${…}`` as written: its qualifying view, if any, and the name it reads."""

    model_config = ConfigDict(frozen=True)

    text: str
    view: str | None
    name: str

    @property
    def kind(self) -> RefKind:
        if self.view is None and self.name == "TABLE":
            return "table"
        if self.view is not None and self.name == "SQL_TABLE_NAME":
            return "sql_table_name"
        return "field"

    def other_view(self, own: str) -> str | None:
        """The view a field reference reads, when it is not ``own``."""
        return self.view if self.kind == "field" and self.view is not None and self.view != own else None


def _ref(match: re.Match[str]) -> Ref:
    body = match.group(1).strip()
    view, _, name = body.rpartition(".")
    return Ref(text=match.group(0), view=view or None, name=name)


def find_refs(text: str | None) -> list[Ref]:
    """Each ``${…}`` in ``text``, in order."""
    return [_ref(m) for m in _REF.finditer(text or "")]


def replace_refs(text: str, replace: Callable[[Ref], str]) -> str:
    """``text`` with each ``${…}`` replaced by ``replace`` of it."""
    return _REF.sub(lambda m: replace(_ref(m)), text)


REF_MASK = _REF
