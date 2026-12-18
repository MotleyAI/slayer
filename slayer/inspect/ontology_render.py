"""Rendering of stored ontology and mapping documents for ``inspect``."""

from __future__ import annotations

import json
from typing import Any

from slayer.core.document_text import parse_document_text
from slayer.core.errors import UnreadableDocumentError
from slayer.inspect.dataset_render import _truncate_description
from slayer.ontology.documents import ref_name
from slayer.ontology.ontology import CONCEPT_NAME, CONCEPTS, Ontology
from slayer.ontology.rules import member_rules, read_requires_rules, read_rules
from slayer.ontology.use import ConceptRef, DatasetAnnotations, FieldAnnotation, RelationshipAnnotation


def _data(text: str) -> dict[str, Any]:
    try:
        data = parse_document_text(text)
    except UnreadableDocumentError:
        return {}
    return data if isinstance(data, dict) else {}


def _names(items: Any, key: str) -> list[str]:
    return [str(i.get(key)) for i in items if isinstance(i, dict)] if isinstance(items, list) else []


def ontology_document_view(*, kind: str, name: str, data_source: str | None, text: str,
                           problems: list[str] | None, compact: bool, fmt: str,
                           fields: dict[str, list[str]] | None = None) -> str:
    """``inspect``'s view of an ontology (``data_source`` ``None``; why it cannot be loaded, its concept graph,
    ``fields`` the canonical ids annotated with each concept) or a mapping, in ``fmt``."""
    data = _data(text)
    mapping = kind == "ontology_mapping"
    names = _names(data.get("concept_mappings"), "concept") if mapping else _names(data.get(CONCEPTS), CONCEPT_NAME)
    payload: dict[str, Any] = {"name": name, "entity_type": kind, "description": data.get("description"),
                               "concept_mappings" if mapping else "concepts": names}
    if mapping:
        payload.update(data_source=data_source, ontology=ref_name(data, "ontology_ref"),
                       semantic_model=ref_name(data, "semantic_model_ref"),
                       resolves=not problems, problems=problems or [])
    else:
        payload.update(loads=not problems, problems=problems or [], **_graph_payload(Ontology.of(data),
                                                                                    fields=fields or {}))
    if not compact:
        payload["text"] = text
    if fmt == "json":
        return json.dumps(payload)
    return _markdown(payload, names=names, problems=problems or [], text=None if compact else text)


def _markdown(payload: dict[str, Any], *, names: list[str], problems: list[str], text: str | None) -> str:
    mapping = payload["entity_type"] == "ontology_mapping"
    title = (f"# Mapping `{payload['name']}` (datasource `{payload['data_source']}`)" if mapping
             else f"# Ontology `{payload['name']}`")
    lines = [title, *([str(payload["description"])] if payload["description"] else []), ""]
    if mapping:
        lines += _mapping_lines(payload, names=names, problems=problems)
    else:
        lines += [*(["Cannot be loaded:", *(f"- {p}" for p in problems)] if problems else []), *_graph_lines(payload)]
    if text is not None:
        lines += ["", "```yaml", text.rstrip("\n"), "```"]
    return "\n".join(lines)


def _graph_payload(ontology: Ontology, *, fields: dict[str, list[str]]) -> dict[str, Any]:
    """An ontology's document-level ``requires`` readings and its concept graph."""
    return {"requires": requires_readings(ontology).get("", []),
            "concept_graph": concept_graph(ontology, fields=fields)}


def _listed(names: list[str]) -> str:
    return ", ".join(f"`{n}`" for n in names) or "_(none)_"


def _mapping_lines(payload: dict[str, Any], *, names: list[str], problems: list[str]) -> list[str]:
    return [f"Ontology: `{payload['ontology']}`; semantic model: `{payload['semantic_model']}`",
            "Concept mappings: " + _listed(names), "Unresolved:" if problems else "Resolves.",
            *(f"- {p}" for p in problems)]


def _reading(r: Any) -> dict[str, Any]:
    return {"entry": r.entry, "evaluated": r.evaluated, "reason": r.reason.value if r.reason else None}


def requires_readings(ontology: Ontology) -> dict[str, list[dict[str, Any]]]:
    """Each ``requires`` entry's ontology-only reading, by member label (``""``: the document's)."""
    out: dict[str, list[dict[str, Any]]] = {}
    for r in read_requires_rules(ontology):
        out.setdefault(r.member, []).append(_reading(r))
    return out


def concept_graph(ontology: Ontology, *, fields: dict[str, list[str]]) -> list[dict[str, Any]]:
    """Each concept of ``ontology`` as declared, its relationships, each ``derived_by`` and ``requires`` entry's
    reading and the ``fields`` annotated with it."""
    readings = member_rules(read_rules(ontology))
    requires = requires_readings(ontology)

    def derived(member: str) -> list[dict[str, Any]]:
        return [_reading(r) for r in readings.get(member, [])]

    return [{CONCEPT_NAME: concept, "type": kind, "extends": ontology.supertypes.get(concept, []),
             "description": ontology.descriptions.get(concept), "identify_by": ontology.identifiers.get(concept, []),
             "requires": requires.get(concept, []), "derived_by": derived(concept),
             "relationships": [{"name": r.name, "roles": r.roles, "multiplicity": r.multiplicity,
                                "verbalizes": r.verbalizes, "requires": requires.get(r.label, []),
                                "derived_by": derived(r.label)}
                               for r in ontology.relationships.get(concept, {}).values()],
             "fields": sorted(fields.get(concept, []))}
            for concept, kind in ontology.kinds.items()]


def _graph_lines(payload: dict[str, Any]) -> list[str]:
    lines = [f"Requires {_readings(payload['requires'], 'checked')}"] if payload["requires"] else []
    lines.append("Concepts:")
    for entry in payload["concept_graph"]:
        lines.append(_concept_line(entry))
        lines += [_relationship_line(entry[CONCEPT_NAME], r) for r in entry["relationships"]]
    return lines


def _concept_line(entry: dict[str, Any]) -> str:
    parts = [f"- `{entry[CONCEPT_NAME]}` ({entry['type']})"
             + (f" extends {_listed(entry['extends'])}" if entry["extends"] else "")
             + (f": {entry['description']}" if entry["description"] else "")]
    parts += [f"{label} {_listed(entry[key])}" for key, label in (
        ("identify_by", "identified by"), ("fields", "fields")) if entry[key]]
    parts += [f"requires {_readings(entry['requires'], 'checked')}"] if entry["requires"] else []
    parts += [f"derived by {_readings(entry['derived_by'], 'evaluated')}"] if entry["derived_by"] else []
    return "; ".join(parts)


def _readings(readings: list[dict[str, Any]], done: str) -> str:
    return ", ".join(f"`{r['entry']}`" + ("" if r["evaluated"] else f" (not {done}: {r['reason']})")
                     for r in readings)


def _relationship_line(concept: str, r: dict[str, Any]) -> str:
    roles = ", ".join(r["roles"])
    shown = [f"  - `{concept}.{r['name']}`" + (f" ({roles})" if roles else "")
             + (f" {r['multiplicity']}" if r["multiplicity"] else "")]
    shown += [f"`{v}`" for v in r["verbalizes"]]
    shown += [f"requires {_readings(r['requires'], 'checked')}"] if r["requires"] else []
    shown += [f"derived by {_readings(r['derived_by'], 'evaluated')}"] if r["derived_by"] else []
    return ": ".join(shown[:2]) + "".join(f"; {p}" for p in shown[2:])


def _refs(refs: list[ConceptRef]) -> str:
    return ", ".join(f"`{r.concept}` (`{r.ontology}`, mapping `{r.mapping}`)" for r in refs)


def capped_descriptions(held: DatasetAnnotations, max_chars: int | None) -> DatasetAnnotations:
    """``held`` with each field annotation's concept description cut to ``max_chars`` (``None``: whole)."""
    if max_chars is None:
        return held
    return held.model_copy(update={"fields": {
        key: [a.model_copy(update={"description": _truncate_description(a.description, max_chars)}) for a in found]
        for key, found in held.fields.items()}})


def dataset_concepts_payload(held: DatasetAnnotations) -> dict[str, Any]:
    """A dataset's own and also-populated concepts, for inspect json."""
    return {"own_concepts": [r.model_dump() for r in held.own],
            "also_populated": [r.model_dump() for r in held.also]}


def dataset_concept_lines(held: DatasetAnnotations) -> list[str]:
    """A dataset's own and also-populated concepts, for inspect markdown."""
    return [*([f"Concepts: {_refs(held.own)}"] if held.own else []),
            *([f"Also populates: {_refs(held.also)}"] if held.also else [])]


def field_concept_lines(annotations: list[FieldAnnotation]) -> list[str]:
    """A field's concept annotations, for inspect markdown."""
    lines: list[str] = []
    for a in annotations:
        where = f" of `{a.entity}`" if a.entity and a.role != "value" else ""
        via = f" in `{a.relationship}`" if a.relationship else ""
        lines.append(f"- `{a.concept}` ({' → '.join(a.chain)}): {a.role}{where}{via}; ontology `{a.ontology}`, "
                     f"mapping `{a.mapping}`")
        lines += [f"  {line}" for line in (a.description, a.verbalization) if line]
        lines += [f"  Expression: `{a.expression}`"] if a.expression else []
        lines += [f"  Domain: {'; '.join(a.domains)}"] if a.domains else []
        lines += [f"  Not checked: {'; '.join(a.not_checked)}"] if a.not_checked else []
    return ["Concepts:", *lines] if lines else []


def relationship_concept_lines(name: str, annotations: list[RelationshipAnnotation]) -> list[str]:
    """The ontology relationships a dataset relationship lines up with, for inspect markdown."""
    return [f"- `{name}`: `{a.relationship}`" + (f" ({a.multiplicity})" if a.multiplicity else "")
            + (f" — {a.verbalization}" if a.verbalization else "") + f"; mapping `{a.mapping}`" for a in annotations]
