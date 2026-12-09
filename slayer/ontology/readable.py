"""An ontology as data under a datasource's mappings: what populates each concept and links each relationship
(``ontologies/concept-queries`` › An ontology reads as data through its mappings)."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict

from slayer.core.models import SlayerDataset
from slayer.ontology.names import identifier_key
from slayer.ontology.ontology import Ontology
from slayer.ontology.rules import RuleReading, member_rules, read_rules
from slayer.ontology.use import Link, ObjectMap, StoredUse, walked


class Readable(BaseModel):
    """One ontology read through every resolving mapping of a datasource that targets it, as the caller sees them."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    ontology: Ontology
    mappings: list[str]
    objects: list[ObjectMap] = []
    links: list[Link] = []
    datasets: dict[str, SlayerDataset] = {}
    rules: dict[str, list[RuleReading]] = {}

    def objects_of(self, concept: str) -> list[ObjectMap]:
        """The object mappings of ``concept`` and of its subtypes, each once."""
        found: dict[tuple[str, ...], ObjectMap] = {}
        for mapped in self.objects:
            if self.ontology.subtype_of(mapped.concept, concept):
                found.setdefault(mapped.expressions, mapped)
        return list(found.values())

    def links_of(self, label: str) -> list[Link]:
        """The link mappings of relationship ``label``, each distinct one once."""
        found: dict[tuple[tuple[str, ...], ...], Link] = {}
        for link in self.links:
            if link.relationship.label == label:
                found.setdefault((link.subject.expressions, *(r.expressions for r in link.roles)), link)
        return list(found.values())

    def dataset(self, name: str) -> SlayerDataset | None:
        return self.datasets.get(identifier_key(name))


def readable(use: StoredUse, ontology_name: str) -> Readable | None:
    """``ontology_name`` (as Ossie compares identifiers) read through ``use``'s mappings targeting it; ``None`` when no
    mapping of ``use`` resolves and targets it."""
    key = identifier_key(ontology_name)
    mapped = [m for m in walked(use) if identifier_key(m.ontology.name) == key]
    if not mapped:
        return None
    ontology = mapped[0].ontology
    out = Readable(ontology=ontology, mappings=[m.name for m in mapped],
                   rules=member_rules(read_rules(ontology)))
    for m in mapped:
        out.objects += [o.object for o in m.occurrences if o.kind == "object" and o.object.entity]
        out.links += m.links
        out.datasets.update({identifier_key(d.name): d for d in m.datasets})
    return out


def stored_ontology(use: StoredUse, name: str) -> Ontology | None:
    """The stored ontology ``name`` names, as Ossie compares identifiers."""
    key = identifier_key(name)
    found = next((data for n, data in use.ontologies.items() if identifier_key(n) == key), None)
    return Ontology.of(found) if found is not None else None
