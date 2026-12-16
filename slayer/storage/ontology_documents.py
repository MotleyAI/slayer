"""Stored ontology and mapping documents: what an explicit change would break, and database-driven changes."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from slayer.core.document_text import parse_document_text
from slayer.core.errors import BrokenDependent, UnreadableDocumentError
from slayer.ontology.documents import ontology_reasons, upgraded_ontology
from slayer.ontology.ontology import old_shape_reason
from slayer.ontology.scope import check_mapping
from slayer.core.datasource_scope import DatasourceScope

ONTOLOGY_NAME = "ontology name"
MAPPING_NAME = "mapping name"

class StoredOntology(BaseModel):
    """A stored ontology that loads."""

    name: str
    data: dict[str, Any]


class StoredMapping(BaseModel):
    """A stored mapping that resolves."""

    name: str
    data_source: str
    text: str


def stored_data(text: str | None) -> Any:
    """A stored document's text as data; ``None`` when absent or unreadable."""
    if text is None:
        return None
    try:
        return parse_document_text(text)
    except UnreadableDocumentError:
        return None


def is_old_shape(text: str | None) -> bool:
    """Whether a stored ontology's text is in the shape before Ossie 0.3.0, as 2.1–2.3 stored it."""
    return old_shape_reason(stored_data(text)) is not None


def loaded_ontology(text: str) -> tuple[dict[str, Any] | None, str | None]:
    """A stored ontology's data (an old-shape one upgraded, then checked), else why it cannot be loaded."""
    data = stored_data(text)
    if not isinstance(data, dict):
        return None, "the stored text is not a readable ontology document"
    if old_shape_reason(data) is None:
        return data, None
    data = upgraded_ontology(data)
    reasons = ontology_reasons(data)
    return (None, "; ".join(reasons)) if reasons else (data, None)


def broken_mappings(mappings: list[tuple[str, dict[str, Any]]], *, before: DatasourceScope,
                    after: DatasourceScope) -> list[BrokenDependent]:
    """The ``(name, data)`` mappings of one datasource that resolve worse in ``after`` than in ``before``."""
    out: list[BrokenDependent] = []
    for name, data in mappings:
        held = {str(p) for p in check_mapping(data, scope=before).problems}
        new = [p for p in check_mapping(data, scope=after).problems if str(p) not in held]
        if new:
            out.append(BrokenDependent(data_source=before.data_source, name=name, problems=[str(p) for p in new],
                                     entries=[p.entry for p in new]))
    return out


