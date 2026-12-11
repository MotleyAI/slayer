"""What a path segment names on the concept or link reached so far (``ontologies/concept-queries`` › References read
concepts and their members)."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel

from slayer.core.errors import ConceptQueryError, ConceptQueryReason
from slayer.ontology.names import identifier_key, names_match
from slayer.ontology.ontology import Ontology, Relationship

TO_ONE = ("ManyToOne", "OneToOne")

MemberKind = Literal["value", "entity", "unary", "link", "reverse", "role_value", "role_entity"]


class Place(BaseModel):
    """Where a path stands: a concept's objects, or the links of a relationship of arity three or more."""

    concept: str
    link: Relationship | None = None

    @property
    def label(self) -> str:
        return self.link.label if self.link is not None else self.concept


class Member(BaseModel):
    """A segment read on ``Place``: ``target`` is the concept reached (or the value concept read); ``role`` the further
    role a link member reads (0-based)."""

    kind: MemberKind
    relationship: Relationship
    target: str | None = None
    role: int | None = None
    identifying: bool = False

    @property
    def functional(self) -> bool:
        """At most one value or object per object walked from."""
        if self.kind in ("unary", "role_value", "role_entity") or self.identifying:
            return True
        if self.kind == "reverse":
            return self.relationship.multiplicity == "OneToOne"
        return self.relationship.multiplicity in TO_ONE

    @property
    def reaches(self) -> Place | None:
        """The place the segment leads to; ``None`` when it reads a value."""
        if self.kind in ("entity", "role_entity") and self.target is not None:
            return Place(concept=self.target)
        if self.kind == "reverse" and self.target is not None:
            return Place(concept=self.target)
        if self.kind == "link":
            return Place(concept=self.relationship.concept, link=self.relationship)
        return None


def concept_named(ontology: Ontology, name: str, *, quoted: bool = False) -> str | None:
    """The entity concept ``name`` names, as Ossie compares identifiers."""
    return next((c for c in ontology.kinds if ontology.is_entity(c) and names_match(c, name, quoted=quoted)), None)


def relationship_named(ontology: Ontology, concept: str, name: str, *, quoted: bool = False) -> Relationship | None:
    """Relationship ``name`` of ``concept``, the nearest declaration through ``extends`` first."""
    for current in ontology.ancestors(concept):
        found = next((r for n, r in ontology.relationships.get(current, {}).items()
                      if names_match(n, name, quoted=quoted)), None)
        if found is not None:
            return found
    return None


def identifying(ontology: Ontology, concept: str, relationship: Relationship) -> bool:
    return any(identifier_key(n) == identifier_key(relationship.name) for n in ontology.identify_by(concept))


def member(ontology: Ontology, place: Place, name: str, *, quoted: bool = False) -> Member | None:
    """What ``name`` reads on ``place``; ``None`` when nothing of that name is there."""
    if place.link is not None:
        return _role(ontology, place.link, name, quoted=quoted)
    found = relationship_named(ontology, place.concept, name, quoted=quoted)
    if found is not None:
        return _relationship_member(ontology, place.concept, found)
    other = concept_named(ontology, name, quoted=quoted)
    return _reverse(ontology, place.concept, other) if other is not None else None


def _relationship_member(ontology: Ontology, concept: str, relationship: Relationship) -> Member:
    ident = identifying(ontology, concept, relationship)
    if relationship.arity == 1:
        return Member(kind="unary", relationship=relationship)
    if relationship.arity > 2:
        return Member(kind="link", relationship=relationship)
    target = relationship.last_role
    kind: MemberKind = "entity" if target is not None and ontology.is_entity(target) else "value"
    return Member(kind=kind, relationship=relationship, target=target, identifying=ident)


def _role(ontology: Ontology, link: Relationship, name: str, *, quoted: bool) -> Member | None:
    for i, effective in enumerate(link.effective_names[1:]):
        if names_match(effective, name, quoted=quoted):
            target = link.roles[i]
            kind: MemberKind = "role_entity" if ontology.is_entity(target) else "role_value"
            return Member(kind=kind, relationship=link, target=target, role=i)
    return None


def _reverse(ontology: Ontology, concept: str, other: str) -> Member | None:
    """The one binary relationship of ``other`` whose last role ``concept``'s objects play, walked backwards."""
    found = reverse_candidates(ontology, concept, other)
    return Member(kind="reverse", relationship=found[0], target=other) if len(found) == 1 else None


def reverse_candidates(ontology: Ontology, concept: str, other: str) -> list[Relationship]:
    """Every binary relationship of ``other`` whose last role ``concept``'s objects play."""
    names = {identifier_key(n): n for c in reversed(ontology.ancestors(other)) for n in ontology.relationships.get(c, {})}
    nearest = (relationship_named(ontology, other, n) for n in names.values())
    return [r for r in nearest if r is not None and r.arity == 2 and r.last_role is not None
            and ontology.subtype_of(concept, r.last_role)]


def value_kind(ontology: Ontology, concept: str | None) -> str | None:
    """``numeric``, ``string``, ``boolean`` or ``temporal``: the kind of value a value concept holds."""
    built_in = ontology.built_in(concept) if concept is not None else None
    return {"Integer": "numeric", "Decimal": "numeric", "Float": "numeric", "String": "string",
            "Boolean": "boolean", "Date": "temporal", "DateTime": "temporal"}.get(built_in or "")


def identifier_paths(ontology: Ontology, concept: str, *, through: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
    """The member paths of ``concept``'s identifier leaves, in ``identify_by`` order (an entity part expanded); an
    identifier reached through itself is refused (``recursive``)."""
    if concept in through:
        raise ConceptQueryError(reason=ConceptQueryReason.RECURSIVE, subject=through[0],
                                detail=f"identified through itself: {' -> '.join((*through, concept))}")
    out: list[tuple[str, ...]] = []
    for name in ontology.identify_by(concept):
        found = relationship_named(ontology, concept, name)
        if found is None or found.last_role is None:
            continue
        if ontology.is_entity(found.last_role) and found.last_role != concept:
            out += [(found.name, *rest) for rest in identifier_paths(ontology, found.last_role,
                                                                     through=(*through, concept))]
        else:
            out.append((found.name,))
    return out
