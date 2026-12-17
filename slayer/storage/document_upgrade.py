"""A stored semantic-model document in the current form: the earlier expression key ``dialects`` spelled
``nonportable_dialects``, and each released (version 1–3) relationship entry lifted into the core ``cardinality``
or, for a relationship Ossie cannot express, moved into its declaring dataset's ``SLAYER`` entry.

Every load reads a document through this upgrade in memory; ``slayer storage upgrade`` persists it."""

from __future__ import annotations

import copy
from typing import Any

from slayer.core import slayer_extension as ext
from slayer.core import vocabulary
from slayer.core.document_text import edit_text, parse_document_text
from slayer.core.enums import to_ossie_cardinality
from slayer.core.errors import UnreadableDocumentError
from slayer.core.models import DatasetMetric
from slayer.core.semantic_model import METRIC_METADATA
from slayer.core.warnings import DeprecatedInputWarning
from slayer.core.ossie_expression import OSIExpression
from slayer.sql.ossie_dialects import expression_digest, source_digest
from slayer.storage.document_mapping import relationship_entity, set_slayer, slayer_data

__all__ = ["expression_key_conflicts", "fresh_document_text", "fresh_expression", "upgraded_document",
           "uses_earlier_expression_key"]

_OLD, _NEW = "dialects", "nonportable_dialects"
_MEMBERS = ("fields", "metrics")


def _items(node: Any, key: str) -> list[dict[str, Any]]:
    items = node.get(key) if isinstance(node, dict) else None
    return [i for i in items if isinstance(i, dict)] if isinstance(items, list) else []


def _expression_owners(doc: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    """``(label, entity)`` of every core entity holding an expression."""
    out = [(f"metric {m.get('name')!r}", m) for m in _items(doc, "metrics")]
    for dataset in _items(doc, "datasets"):
        for key in _MEMBERS:
            out += [(f"dataset {dataset.get('name')!r}, {key[:-1]} {m.get('name')!r}", m) for m in _items(dataset, key)]
    return out


def expression_key_conflicts(doc: Any) -> list[str]:
    """Why ``doc`` is invalid for spelling an expression's dialect entries both ways; empty when it does not."""
    return [f"{label}: both `{_NEW}` and its deprecated spelling `{_OLD}` are given; keep only `{_NEW}`"
            for label, entity in _expression_owners(doc) if isinstance(doc, dict)
            and isinstance(expression := entity.get("expression"), dict) and _OLD in expression and _NEW in expression]


def uses_earlier_expression_key(doc: Any) -> bool:
    """Whether an expression of ``doc``, its ``SLAYER`` entries' included, spells its dialect entries ``dialects``."""
    if not isinstance(doc, dict):
        return False
    entities = [doc, *_items(doc, "datasets"), *(e for _, e in _expression_owners(doc))]
    return any(isinstance(expression := entity.get("expression"), dict) and _OLD in expression
               for _, entity in _expression_owners(doc)) or any(
        (data := slayer_data(entity)) is not None and ext.renamed_expression_keys(data) is not data
        for entity in entities)


def fresh_expression(expression: Any, spellings: vocabulary.Spellings) -> Any:
    """A fresh expression argument with the earlier ``dialects`` key converted (recorded in ``spellings``); both keys
    at once are refused."""
    return vocabulary.expression_object(expression, spellings)


def fresh_document_text(text: str) -> tuple[str, list[DeprecatedInputWarning]]:
    """Fresh document ``text`` with the earlier ``dialects`` key converted, its other parts as written, and one
    deprecation for the whole document; both keys on one expression are refused."""
    try:
        data = parse_document_text(text)
    except UnreadableDocumentError:
        return text, []  # refused, with its reasons, by the validity check
    spellings = vocabulary.Spellings(stored=False)
    changed = False
    for _, entity in _expression_owners(data) if isinstance(data, dict) else []:
        converted = fresh_expression(entity.get("expression"), spellings)
        if converted is not entity.get("expression"):
            entity["expression"], changed = converted, True
    return (edit_text(text, lambda _doc: data) if changed else text), list(spellings.report())


def _renamed(expression: dict[str, Any]) -> dict[str, Any]:
    return {(_NEW if k == _OLD else k): v for k, v in expression.items()}


def _core_expressions(doc: dict[str, Any]) -> None:
    for _, entity in _expression_owners(doc):
        expression = entity.get("expression")
        if isinstance(expression, dict) and _OLD in expression and _NEW not in expression:
            entity["expression"] = _renamed(expression)


def _entity_digest(kind: str, entity: dict[str, Any], *, reader: str) -> Any:
    if kind == "dataset":
        return source_digest(entity["source"], reader=reader)
    if kind == "semantic_model":
        return entity.get("name")
    return expression_digest(OSIExpression.model_validate(entity.get("expression") or {}))


def _entry(kind: str, entity: dict[str, Any], *, reader: str) -> None:
    """``entity``'s ``SLAYER`` entry with the earlier expression key renamed: re-encoded while it matches, else
    renamed as written (it stays stale)."""
    data = slayer_data(entity)
    if data is None or ext.renamed_expression_keys(data) is data:
        return
    try:
        payload = ext.decode(data)
        matched = ext.matches(payload, ossie=_entity_digest(kind, entity, reader=reader)) and not payload.legacy_sql
    except (ValueError, KeyError):
        payload, matched = None, False
    if payload is not None and matched:
        if isinstance(payload, ext.MetricPayload):
            _lift_metric_metadata(entity, payload.metric)
        set_slayer(entity, ext.encode(payload, ossie=_entity_digest(kind, entity, reader=reader)))
    else:
        set_slayer(entity, {"vendor_name": ext.VENDOR, "data": ext.renamed_expression_keys(data)})


def _lift_metric_metadata(entity: dict[str, Any], metric: DatasetMetric) -> None:
    """Move a payload's metric label and extended metadata (an earlier writer kept them there) into core ``entity``
    where core holds none, since re-encoding leaves them out of the payload."""
    if metric.label and not entity.get("display_name"):
        entity["display_name"] = metric.label
    held = dict(entity.get("extended_metadata") or {})
    held.update({k: v for k in METRIC_METADATA if k not in held and (v := getattr(metric, k)) not in (None, False, [])})
    if held:
        entity["extended_metadata"] = held


def _entries(doc: dict[str, Any], *, reader: str) -> None:
    _entry("semantic_model", doc, reader=reader)
    for dataset in _items(doc, "datasets"):
        if isinstance(dataset.get("source"), str):
            _entry("dataset", dataset, reader=reader)
        for key in _MEMBERS:
            for member in _items(dataset, key):
                _entry(key[:-1], member, reader=reader)


def _released_declaration(rel: dict[str, Any], *, datasets: dict[str, dict[str, Any]]) -> ext.RelationshipDeclaration | None:
    """The sole declaration of ``rel``'s matching version 1–3 entry, when both its datasets are in the document."""
    data = slayer_data(rel)
    try:
        payload = ext.decode(data) if data is not None else None
        if not isinstance(payload, ext.RelationshipPayload) or payload.written_version >= ext.PAYLOAD_VERSION:
            return None
        matched = ext.relationship_matches(payload, relationship=rel)
    except (ValueError, KeyError, TypeError):
        return None
    declaration = ext.sole_declaration(payload, matched=matched)
    if declaration is None or declaration.dataset not in datasets or declaration.relationship.to not in datasets:
        return None
    return declaration


def _relocated(dataset: dict[str, Any], declaration: ext.RelationshipDeclaration, *, reader: str) -> bool:
    """``declaration``'s relationship added to ``dataset``'s ``SLAYER`` entry; ``False`` when that entry is unusable."""
    data = slayer_data(dataset)
    digest = source_digest(dataset["source"], reader=reader)
    try:
        payload = ext.decode(data) if data is not None else ext.DatasetPayload(entity=dataset["name"],
                                                                               source=ext.SourceStructure())
    except ValueError:
        return False
    if not isinstance(payload, ext.DatasetPayload) or payload.legacy_sql or (
            data is not None and not ext.matches(payload, ossie=digest)):
        return False
    payload.relationships.append(declaration.relationship)
    set_slayer(dataset, ext.encode(payload, ossie=digest))
    return True


def _upgraded_relationship(rel: Any, *, datasets: dict[str, dict[str, Any]], reader: str) -> list[Any] | None:
    """What replaces ``rel`` in the core list (empty once relocated); ``None`` when it is current."""
    declaration = _released_declaration(rel, datasets=datasets) if isinstance(rel, dict) else None
    if declaration is None:
        return None
    declared = declaration.relationship
    if to_ossie_cardinality(declared.cardinality) is None:
        return [] if _relocated(datasets[declaration.dataset], declaration, reader=reader) else None
    return [relationship_entity(owner=declaration.dataset, relationship=declared, rel_name=rel["name"], held=rel)]


def _relationships(doc: dict[str, Any], *, reader: str) -> None:
    rels = doc.get("relationships")
    if not isinstance(rels, list):
        return
    datasets = {d["name"]: d for d in _items(doc, "datasets") if isinstance(d.get("name"), str)
                and isinstance(d.get("source"), str)}
    replaced = [_upgraded_relationship(rel, datasets=datasets, reader=reader) for rel in rels]
    if all(r is None for r in replaced):
        return
    kept = [item for rel, r in zip(rels, replaced) for item in ([rel] if r is None else r)]
    if kept:
        doc["relationships"] = kept
    else:
        doc.pop("relationships")


def upgraded_document(data: Any, *, reader: str) -> Any:
    """``data`` in the current form (``reader``: the datasource's sqlglot dialect); ``data`` itself when nothing
    changes. An expression spelling its dialect entries both ways is left for the validity check to refuse."""
    if not isinstance(data, dict):
        return data
    out = copy.deepcopy(data)
    _core_expressions(out)
    _entries(out, reader=reader)
    _relationships(out, reader=reader)
    return data if out == data else out
