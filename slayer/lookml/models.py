"""A LookML project as Looker resolves it: models, views and explores fully merged, nothing of SLayer in it."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

NoticeSeverity = Literal["unconverted", "dropped", "info"]

#: Keys of a view holding its fields, each a list of named entries.
FIELD_KEYS = ("dimensions", "dimension_groups", "measures", "filter_fields", "parameters")


class Notice(BaseModel):
    """Something the resolver could not read as Looker would, for the import report."""

    severity: NoticeSeverity
    category: str
    message: str
    model: str | None = None
    view: str | None = None
    explore: str | None = None
    file: str | None = None
    fragment: str | None = None


class LookmlObject(BaseModel):
    """A view or explore: its name, its LookML merged across refinements and ``extends``, and its file."""

    name: str
    data: dict[str, Any] = Field(default_factory=dict)
    file: str

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def named(self, key: str) -> list[dict[str, Any]]:
        """The named entries under ``key`` (``dimensions``, ``joins``, …)."""
        return [e for e in self.data.get(key) or [] if isinstance(e, dict) and "name" in e]


class LookmlView(LookmlObject):
    """A view."""

    def fields(self) -> list[tuple[str, dict[str, Any]]]:
        """Each ``(kind key, entry)`` of its dimensions, groups, measures, filter fields and parameters."""
        return [(key, entry) for key in FIELD_KEYS for entry in self.named(key)]


class LookmlExplore(LookmlObject):
    """An explore."""


class LookmlModel(BaseModel):
    """A model: its connection, settings, and the views and explores its include closure holds."""

    name: str
    file: str
    connection: str | None = None
    settings: dict[str, Any] = Field(default_factory=dict)
    views: list[LookmlView] = Field(default_factory=list)
    explores: list[LookmlExplore] = Field(default_factory=list)

    def view(self, name: str) -> LookmlView | None:
        return next((v for v in self.views if v.name == name), None)

    def explore(self, name: str) -> LookmlExplore | None:
        return next((e for e in self.explores if e.name == name), None)


class LookmlProject(BaseModel):
    """A resolved project: its models (a skipped one left out) and what could not be read."""

    root: str
    models: list[LookmlModel] = Field(default_factory=list)
    notices: list[Notice] = Field(default_factory=list)
    lookml_files: int = 0
