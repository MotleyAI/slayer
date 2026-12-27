"""The LookML import report: the shared conversion report, each entry naming its model, view or explore, field and
LookML fragment."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from slayer.ingest_report import ConversionReport, ConversionWarning, Severity
from slayer.lookml.models import Notice


class LookmlReportEntry(ConversionWarning):
    """One construct that did not import as written."""

    model: str | None = None
    view: str | None = None
    explore: str | None = None
    field: str | None = None
    file: str | None = None
    fragment: str | None = None


class LookmlImportReport(ConversionReport):
    warnings: list[LookmlReportEntry] = Field(default_factory=list)  # pyright: ignore[reportIncompatibleVariableOverride]

    def add(self, severity: Severity, category: str, message: str, **where: Any) -> None:
        """An entry, unless the same one is already there."""
        entry = LookmlReportEntry(severity=severity, category=category, message=message,
                                  dataset_name=where.pop("dataset_name", None), **where)
        if entry not in self.warnings:
            self.warnings.append(entry)

    def add_notice(self, notice: Notice) -> None:
        self.add(notice.severity, notice.category, notice.message, model=notice.model, view=notice.view,
                 explore=notice.explore, file=notice.file, fragment=notice.fragment)


def fragment(entry: dict[str, Any] | None, *, kind: str) -> str | None:
    """A LookML entry (``{name, …}``) written back as short LookML for the report."""
    if not entry:
        return None
    body = " ".join(f"{k}: {_shown(v)}" for k, v in entry.items() if k != "name")
    text = f"{kind}: {entry.get('name', '')} {{ {body} }}"
    return text if len(text) <= 400 else text[:397] + "..."


def _shown(value: Any) -> str:
    if isinstance(value, dict):
        return "{ " + " ".join(f"{k}: {_shown(v)}" for k, v in value.items()) + " }"
    if isinstance(value, list):
        return "[" + ", ".join(_shown(v) for v in value) + "]"
    text = str(value)
    return f"{text} ;;" if any(c in text for c in " ${}()") else text
