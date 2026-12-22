"""A concept query rewritten into an ordinary query: stages of objects and links, query-local relationships between
them, and references respelled onto them (``ontologies/concept-queries`` › A concept query is rewritten into an
ordinary query)."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from typing import Any

from pydantic import BaseModel

from slayer.core.errors import ConceptQueryError, ConceptQueryReason
from slayer.core.names import spelled_name
from slayer.core.query import SetQuery, SlayerQuery
from slayer.core.written import Written, WrittenSpellings
from slayer.core.syntax import (
    Cmp, DottedRef, Literal as LiteralNode, canonical_metric_text, mapped_value, respell_path_heads, respell_references,
)
from slayer.ontology.members import TO_ONE, Member, Place, concept_named, identifier_paths, identifying, member
from slayer.ontology.names import identifier_key, names_match
from slayer.ontology.ontology import Ontology, Relationship
from slayer.ontology.readable import Readable, readable, stored_names
from slayer.ontology.rules import CompiledRule
from slayer.ontology.use import Link, ObjectMap, StoredUse

_R = ConceptQueryReason
_SPINE = "time_spine"
Entry = SlayerQuery | SetQuery


class Node(BaseModel):
    """A relation the rewritten query reads: a generated stage or a dataset read directly, and its key columns."""

    name: str
    keys: list[str]


class _Edge(BaseModel):
    name: str
    source: str
    target: str
    from_columns: list[str]
    to_columns: list[str]
    #: ``None``: a relationship with no multiplicity, read as to-many under ``to_many_handling``.
    cardinality: str | None


class _Step(BaseModel):
    """One segment walked: its ``hops``, then the ``node`` and ``place`` it reaches, or the ``column`` it reads
    (``unary``: a link's presence)."""

    hops: list[str] = []
    node: Node | None = None
    place: Place | None = None
    column: str | None = None
    unary: bool = False


class _Spelled(BaseModel):
    """``WrittenSpellings`` as an entry's rewrite builds them."""

    relations: dict[str, str] = {}
    hops: dict[tuple[str, ...], str] = {}
    columns: dict[tuple[str, tuple[str, ...], str], tuple[str, tuple[str, ...], str]] = {}
    expressions: dict[str, tuple[str, ...]] = {}

    def frozen(self) -> WrittenSpellings:
        return WrittenSpellings(relations=self.relations, hops=self.hops, columns=self.columns,
                                expressions=self.expressions)


def _written_name(found: Member) -> str:
    """How a member is written in a canonical route: its relationship's or role's declared name, a concept walked
    back to by its name."""
    if found.kind in ("role_value", "role_entity"):
        return found.relationship.effective_names[(found.role or 0) + 1]
    if found.kind == "reverse":
        return found.target or found.relationship.concept
    return found.relationship.name


class _Walk(BaseModel):
    """A path being walked: its head relation and concept, the hops taken, and the members they read."""

    head: str
    concept: str
    tokens: list[str] = []
    route: list[str] = []


class _Names:
    """Generated names, clear of every dataset, concept, list entry and relationship name."""

    def __init__(self, taken: Iterable[str]) -> None:
        self.taken = {n.casefold() for n in taken}

    def fresh(self, base: str) -> str:
        stem = re.sub(r"\W+", "_", base).strip("_").lower() or "x"
        name, n = stem, 1
        while name.casefold() in self.taken:
            n += 1
            name = f"{stem}_{n}"
        self.taken.add(name.casefold())
        return name


def _columns(ontology: Ontology, relationship: Relationship) -> list[str]:
    """A link's columns: the subject's keys ``k*``, then per further role an entity's ``r<i>_*`` or a value's ``v<i>``."""
    out = [f"k{j}" for j in range(len(identifier_paths(ontology, relationship.concept)))]
    for i, role in enumerate(relationship.roles, start=1):
        width = len(identifier_paths(ontology, role)) if ontology.is_entity(role) else 0
        out += [f"r{i}_{j}" for j in range(width)] if width else [f"v{i}"]
    return out


class _Rewriter:
    """One ontology's concept queries rewritten over one datasource's mappings; generated stages shared."""

    def __init__(self, view: Readable, *, names: _Names) -> None:
        self.view = view
        self.ontology = view.ontology
        self.names = names
        #: The other list entries the entry being rewritten may read, each by the name it executes as.
        self.scope: dict[str, str] = {}
        #: The datasets the generated relations read.
        self.datasets: set[str] = set()
        self.stages: list[Entry] = []
        self.concepts: dict[str, Node] = {}
        self.links: dict[str, Node] = {}
        self.edges: dict[tuple[Any, ...], _Edge] = {}
        self.building: set[str] = set()
        #: The concepts the entry being rewritten reads.
        self.read: set[str] = set()
        #: The relations the path being walked has visited.
        self.visited: set[str] = set()
        self.copies: dict[tuple[str, int], Node] = {}
        #: The concept each dataset read directly holds the objects of.
        self.direct_owners: dict[str, str] = {}
        #: Each dataset read directly: the NULL tests of its owner's identifier fields without non-null evidence.
        self.row_filters: dict[str, list[str]] = {}
        #: The mapped stages, which test their own values present and never take ``row_filters``.
        self.unfiltered: set[str] = set()
        #: The spellings the entry being rewritten records, and the written form of the last reference walked.
        self.spelled = _Spelled()
        self.written: Any = None

    # -- errors --------------------------------------------------------------------------------------------------
    def refuse(self, reason: ConceptQueryReason, subject: str, detail: str | None = None,
               candidates: Sequence[str] = ()) -> ConceptQueryError:
        return ConceptQueryError(reason=reason, subject=subject, detail=detail, candidates=candidates)

    def entities(self) -> list[str]:
        return sorted(c for c in self.ontology.kinds if self.ontology.is_entity(c))

    # -- stages ----------------------------------------------------------------------------------------------------
    def stage(self, base: str, query: dict[str, Any]) -> str:
        name = self.names.fresh(base)
        self.stages.append(SlayerQuery.model_validate({"name": name, **query}))
        return name

    def unioned(self, base: str, sources: list[str], columns: list[str]) -> Node:
        """One node over ``sources`` (stages of ``columns``): the source itself, else their union wrapped in a stage."""
        if len(sources) == 1:
            return Node(name=sources[0], keys=columns)
        union = self.names.fresh(f"u_{base}")
        self.stages.append(SetQuery.model_validate({"name": union, "operation": "union", "inputs": sources}))
        wrapper = self.stage(base, {"population": union,
                                    "dimensions": [{"field": f"{union}.{c}", "alias": c} for c in columns]})
        return Node(name=wrapper, keys=columns)

    def mapped_stage(self, base: str, *, parts: list[tuple[str, ObjectMap]], subject: str) -> str:
        """A stage of the distinct tuples of ``parts`` (each an alias prefix and its mapped object), every value
        present and under its predicates."""
        datasets = {d for _, mapped in parts for d in mapped.datasets}
        if len(datasets) != 1 or any(len(leaf.datasets) != 1 for _, m in parts for leaf in m.leaves):
            raise self.refuse(_R.SEVERAL_DATASETS, subject)
        dimensions: list[dict[str, str]] = []
        conditions: list[str] = []
        for prefix, mapped in parts:
            for j, leaf in enumerate(mapped.leaves):
                value = mapped_value(leaf.expression)
                dimensions.append({"field": value.value, "alias": prefix if prefix.startswith("v") else f"{prefix}{j}"})
                conditions += [c for c in value.conditions() if c not in conditions]
        self.datasets |= datasets
        name = self.stage(base, {"population": next(iter(datasets)), "dimensions": dimensions, "filters": conditions})
        self.unfiltered.add(name)
        return name

    # -- concepts --------------------------------------------------------------------------------------------------
    def concept(self, concept: str) -> Node:
        """The node of ``concept``'s objects."""
        if concept in self.concepts:
            return self.concepts[concept]
        if concept in self.building:
            raise self.refuse(_R.RECURSIVE, concept)
        self.building.add(concept)
        try:
            node = self.derived_concept(concept) if self.ontology.derived_by.get(concept) else \
                self.mapped_concept(concept)
        finally:
            self.building.discard(concept)
        self.concepts[concept] = node
        return node

    def mapped_concept(self, concept: str) -> Node:
        sources = self.view.objects_of(concept)
        if not sources:
            raise self.refuse(_R.NOT_MAPPED, concept)
        width = len(identifier_paths(self.ontology, concept))
        if any(len(s.leaves) != width for s in sources):
            raise self.refuse(_R.IDENTIFIER_MISMATCH, concept)
        keys = [f"k{j}" for j in range(width)]
        if len(sources) == 1 and (direct := self.direct(sources[0])) is not None and \
                self.direct_owners.setdefault(direct[0].name, concept) == concept:
            node, null_tests = direct
            self.datasets.add(node.name)
            tests = self.row_filters.setdefault(node.name, [])
            tests.extend(t for t in null_tests if t not in tests)
            return node
        stages = [self.mapped_stage(f"c_{concept}", parts=[("k", s)], subject=concept) for s in sources]
        return self.unioned(f"c_{concept}", stages, keys)

    def direct(self, mapped: ObjectMap) -> tuple[Node, list[str]] | None:
        """``mapped``'s dataset itself, when its declared key proves the plain identifier fields unique; and the NULL
        tests its rows are read under, one per identifier field lacking non-null evidence."""
        plain = mapped.plain_fields()
        dataset = self.view.dataset(plain[0]) if plain is not None else None
        if plain is None or dataset is None or any(not leaf.plain for leaf in mapped.leaves):
            return None
        if not any(set(key) == set(plain[1]) for key in dataset.key_sets):
            return None
        tests = [f"{spelled_name(f)} IS NOT NULL" for f in plain[1] if not dataset.has_non_null_evidence(f)]
        return Node(name=dataset.name, keys=plain[1]), tests

    def derived_concept(self, concept: str) -> Node:
        readings = self.view.rules.get(concept, [])
        self.evaluated(concept, readings)
        width = len(identifier_paths(self.ontology, concept))
        keys = [f"k{j}" for j in range(width)]
        stages = [self.rule_stage(f"c_{concept}", r.rule, columns=keys) for r in readings if r.rule is not None]
        return self.unioned(f"c_{concept}", stages, keys)

    def evaluated(self, label: str, readings: list[Any]) -> None:
        failing = next((r for r in readings if not r.evaluated), None)
        if failing is not None:
            raise self.refuse(failing.reason, label, failing.detail)

    # -- links -----------------------------------------------------------------------------------------------------
    def link(self, relationship: Relationship) -> Node:
        """The node of ``relationship``'s links."""
        label = relationship.label
        if label in self.links:
            return self.links[label]
        if label in self.building:
            raise self.refuse(_R.RECURSIVE, label)
        self.building.add(label)
        try:
            node = self.built_link(relationship)
        finally:
            self.building.discard(label)
        self.links[label] = node
        return node

    def built_link(self, relationship: Relationship) -> Node:
        label = relationship.label
        columns = _columns(self.ontology, relationship)
        readings = self.view.rules.get(label, [])
        self.evaluated(label, readings)
        stages = [self.rule_stage(f"l_{label}", r.rule, columns=columns) for r in readings if r.rule is not None]
        width = len(identifier_paths(self.ontology, relationship.concept))
        for link in self.view.links_of(label):
            if len(link.subject.leaves) != width:
                raise self.refuse(_R.IDENTIFIER_MISMATCH, label)
            stages.append(self.mapped_stage(f"l_{label}", parts=self.link_parts(link), subject=label))
        if not stages:
            raise self.refuse(_R.NOT_MAPPED, label)
        return self.unioned(f"l_{label}", stages, columns)

    def link_parts(self, link: Link) -> list[tuple[str, ObjectMap]]:
        parts: list[tuple[str, ObjectMap]] = [("k", link.subject)]
        for i, role in enumerate(link.roles, start=1):
            parts.append((f"r{i}_", role) if role.entity else (f"v{i}", role))
        return parts

    def rule_stage(self, base: str, rule: CompiledRule, *, columns: list[str]) -> str:
        """A stage of ``rule``'s derived tuples, its columns named ``columns``."""
        texts = [canonical_metric_text(d) for d in rule.dimensions]
        query: dict[str, Any] = {
            "ontology": self.ontology.name, "population": rule.population,
            "dimensions": [{"field": t, "alias": c} for t, c in zip(texts, columns)],
            "filters": [canonical_metric_text(c) for c in rule.condition]}
        if rule.metric is not None:
            query["metrics"] = [{"metric": canonical_metric_text(rule.metric), "alias": columns[-1]}]
        name = self.names.fresh(base)
        self.stages.append(self.entry(SlayerQuery.model_validate({"name": name, **query}), scope={}))
        return name

    # -- edges -----------------------------------------------------------------------------------------------------
    def reach(self, node: Node) -> Node:
        """``node`` as the path being walked reaches it: a copy when the path has visited it already."""
        if node.name not in self.visited:
            self.visited.add(node.name)
            return node
        n = 1
        while (node.name, n) in self.copies and self.copies[(node.name, n)].name in self.visited:
            n += 1
        if (node.name, n) not in self.copies:
            name = self.stage(f"{node.name}_again", {
                "population": node.name, "dimensions": [{"field": f"{node.name}.{k}", "alias": k} for k in node.keys]})
            self.copies[(node.name, n)] = Node(name=name, keys=node.keys)
        copy = self.copies[(node.name, n)]
        self.visited.add(copy.name)
        return copy

    def edge(self, source: Node, target: Node, *, from_columns: list[str], to_columns: list[str],
             cardinality: str | None) -> _Edge:
        key = (source.name, target.name, tuple(from_columns), tuple(to_columns))
        if key not in self.edges:
            self.edges[key] = _Edge(name=self.names.fresh("e"), source=source.name, target=target.name,
                                    from_columns=from_columns, to_columns=to_columns, cardinality=cardinality)
        return self.edges[key]

    # -- references ------------------------------------------------------------------------------------------------
    def reference(self, node: Any, walked: list[_Edge]) -> Any:
        """``node`` (a reference of a concept query) respelled onto the generated relations; ``None`` to keep it."""
        if not isinstance(node, DottedRef):
            return None
        head = node.parts[0]
        if (stage := self.entry_named(head, quoted=node.quoted_at(0))) is not None:
            if stage == head:
                return None
            self.spelled.relations[stage] = head
            return node.model_copy(update={"parts": (stage, *node.parts[1:])})
        if identifier_key(head, quoted=node.quoted_at(0)) == identifier_key(_SPINE):
            return None
        concept = concept_named(self.ontology, head, quoted=node.quoted_at(0))
        if concept is None:
            raise self.refuse(_R.UNKNOWN_CONCEPT, head, candidates=self.entities())
        return self.path(concept, [(p, node.quoted_at(i)) for i, p in enumerate(node.parts)][1:], walked=walked)

    def entry_named(self, name: str, *, quoted: bool) -> str | None:
        """The name the list entry ``name`` names executes as."""
        return next((new for n, new in self.scope.items() if names_match(n, name, quoted=quoted)), None)

    def path(self, concept: str, segments: list[tuple[str, bool]], *, walked: list[_Edge]) -> Any:
        node = self.concept(concept)
        place = Place(concept=concept)
        self.read.add(concept)
        outer, self.visited = self.visited, {node.name}
        try:
            return self.walked_path(node, place, segments, walked=walked)
        finally:
            self.visited = outer

    def walked_path(self, node: Node, place: Place, segments: list[tuple[str, bool]], *,
                    walked: list[_Edge]) -> Any:
        walk = _Walk(head=node.name, concept=place.concept)
        self.spelled.relations[walk.head] = walk.concept
        for i, (segment, quoted) in enumerate(segments):
            last = i == len(segments) - 1
            if segment == "*" and last and place.link is None:
                return self.star(walk)
            found = member(self.ontology, place, segment, quoted=quoted)
            if found is None:
                raise self.refuse(_R.UNKNOWN_MEMBER, f"{place.label}.{segment}", candidates=self.members(place))
            step = self.step(node, place, found, walked=walked)
            walk.tokens += step.hops
            if step.node is not None and step.place is not None:
                node, place = step.node, step.place
                self.reached(walk, step, _written_name(found))
                continue
            if not last:
                raise self.refuse(_R.UNKNOWN_MEMBER, f"{found.relationship.label}.{segments[i + 1][0]}")
            return self.column(walk, step, _written_name(found))
        raise self.entity_value(place)

    def star(self, walk: _Walk) -> DottedRef:
        self.spelled.columns[(walk.head, tuple(walk.tokens), "*")] = (walk.concept, tuple(walk.route), "*")
        self.written = DottedRef(parts=(walk.concept, *walk.route, "*"))
        return DottedRef(parts=(walk.head, *walk.tokens, "*"))

    def reached(self, walk: _Walk, step: _Step, name: str) -> None:
        """``walk`` on through ``step``, which reached objects or links by member ``name``."""
        assert step.node is not None and step.place is not None
        walk.route.append(name)
        self.spelled.hops[tuple(step.hops)] = name
        self.spelled.relations[step.node.name] = step.place.concept if step.place.link is None else name
        if step.place.link is None:
            self.read.add(step.place.concept)

    def column(self, walk: _Walk, step: _Step, name: str) -> Any:
        """The column ``step`` reads at the end of ``walk``, member ``name``; a unary member's presence test."""
        ref = DottedRef(parts=(walk.head, *walk.tokens, step.column or ""))
        self.written = DottedRef(parts=(walk.concept, *walk.route, name))
        if step.unary:
            tree = Cmp(op="is not", left=ref, right=LiteralNode(value=None))
            self.spelled.expressions[canonical_metric_text(tree)] = (walk.concept, *walk.route, name)
            return tree
        self.spelled.columns[(walk.head, tuple(walk.tokens), step.column or "")] = (walk.concept, tuple(walk.route), name)
        return ref

    def entity_value(self, place: Place) -> ConceptQueryError:
        if place.link is not None:
            return self.refuse(_R.ENTITY_VALUE, place.label, "a link read where a value is read")
        names = ", ".join(self.ontology.identify_by(place.concept))
        return self.refuse(_R.ENTITY_VALUE, place.concept, f"read one of its identifying relationships ({names})")

    def members(self, place: Place) -> list[str]:
        if place.link is not None:
            return list(place.link.effective_names[1:])
        return sorted(set().union(*(self.ontology.relationships.get(c, {}) for c in self.ontology.ancestors(place.concept))))

    def step(self, node: Node, place: Place, found: Member, *, walked: list[_Edge]) -> _Step:
        """One segment of a path from ``node``, at ``place``."""
        relationship = found.relationship
        if found.kind in ("role_value", "role_entity"):
            return self.role_step(node, found, walked=walked)
        if found.identifying and place.link is None:
            return self.identifying_step(node, place, found, walked=walked)
        if found.kind == "reverse":
            return self.reverse_step(node, found, walked=walked)
        link = self.reach(self.link(relationship))
        cardinality = "many_to_one" if found.functional else None
        into = self.edge(node, link, from_columns=node.keys, to_columns=[c for c in link.keys if c.startswith("k")],
                         cardinality=cardinality)
        walked.append(into)
        if found.kind == "unary":
            return _Step(hops=[into.name], column="k0", unary=True)
        if found.kind == "value":
            return _Step(hops=[into.name], column="v1")
        if found.kind == "link":
            return _Step(hops=[into.name], node=link, place=Place(concept=relationship.concept, link=relationship))
        target = self.reach(self.concept(found.target or ""))
        out = self.edge(link, target, from_columns=[c for c in link.keys if c.startswith("r1_")],
                        to_columns=target.keys, cardinality="many_to_one")
        walked.append(out)
        return _Step(hops=[into.name, out.name], node=target, place=Place(concept=found.target or ""))

    def role_step(self, node: Node, found: Member, *, walked: list[_Edge]) -> _Step:
        """A further role of a link: its value's column, else a hop to its entity's objects."""
        role = (found.role or 0) + 1
        if found.kind == "role_value":
            return _Step(column=f"v{role}")
        target = self.reach(self.concept(found.target or ""))
        columns = [c for c in _columns(self.ontology, found.relationship) if c.startswith(f"r{role}_")]
        edge = self.edge(node, target, from_columns=columns, to_columns=target.keys, cardinality="many_to_one")
        walked.append(edge)
        return _Step(hops=[edge.name], node=target, place=Place(concept=found.target or ""))

    def identifying_step(self, node: Node, place: Place, found: Member, *, walked: list[_Edge]) -> _Step:
        paths = identifier_paths(self.ontology, place.concept)
        name = identifier_key(found.relationship.name)
        offsets = [j for j, p in enumerate(paths) if identifier_key(p[0]) == name]
        if found.kind == "value":
            return _Step(column=node.keys[offsets[0]])
        target = self.reach(self.concept(found.target or ""))
        edge = self.edge(node, target, from_columns=[node.keys[j] for j in offsets], to_columns=target.keys,
                         cardinality="many_to_one")
        walked.append(edge)
        return _Step(hops=[edge.name], node=target, place=Place(concept=found.target or ""))

    def reverse_step(self, node: Node, found: Member, *, walked: list[_Edge]) -> _Step:
        """A hop back along ``found``'s relationship, from its last role's objects to its subject's."""
        relationship = found.relationship
        other = self.reach(self.concept(found.target or ""))
        if identifier_key(relationship.name) in {identifier_key(n) for n in self.ontology.identify_by(found.target or "")}:
            paths = identifier_paths(self.ontology, found.target or "")
            offsets = [j for j, p in enumerate(paths) if identifier_key(p[0]) == identifier_key(relationship.name)]
            edge = self.edge(other, node, from_columns=[other.keys[j] for j in offsets], to_columns=node.keys,
                             cardinality="many_to_one")
            walked.append(edge)
            return _Step(hops=[edge.name], node=other, place=Place(concept=found.target or ""))
        link = self.reach(self.link(relationship))
        into = self.edge(other, link, from_columns=other.keys, to_columns=[c for c in link.keys if c.startswith("k")],
                         cardinality="many_to_one" if relationship.multiplicity in TO_ONE else None)
        out = self.edge(link, node, from_columns=[c for c in link.keys if c.startswith("r1_")], to_columns=node.keys,
                        cardinality="many_to_one")
        walked += [into, out]
        return _Step(hops=[out.name, into.name], node=other, place=Place(concept=found.target or ""))

    # -- entries ---------------------------------------------------------------------------------------------------
    def text(self, text: str, walked: list[_Edge], *, lenient: bool = False,
             written: dict[str, Any] | None = None) -> str:
        """``text`` with its concept references respelled (into ``written``, each one's canonical written form)."""
        def respell(node: Any) -> Any:
            self.written = None
            try:
                found = self.reference(node, walked)
            except ConceptQueryError as problem:
                if lenient and problem.reason is _R.UNKNOWN_MEMBER and len(node.parts) == 2:
                    return None
                raise
            if written is not None and found is not None and self.written is not None:
                written[canonical_metric_text(node)] = self.written
            return found
        return respell_references(text, respell=respell)

    def population(self, value: Any) -> Any:
        if isinstance(value, dict):
            raise self.refuse(_R.OUTSIDE_SUBSET, value["dataset"], "a joined population is not read in a concept query")
        if (stage := self.entry_named(value, quoted=False)) is not None:
            return stage
        if value.casefold() == _SPINE:
            return value
        concept = concept_named(self.ontology, value)
        if concept is None:
            raise self.refuse(_R.UNKNOWN_CONCEPT, value, candidates=self.entities())
        self.read.add(concept)
        return self.concept(concept).name

    def related(self, walked: list[_Edge]) -> None:
        """The relationships between the concepts an entry reads, as a query over datasets named like the concepts
        has them; one that cannot be read is left out."""
        for concept in sorted(self.read):
            place = Place(concept=concept)
            for name in sorted({n for c in self.ontology.ancestors(concept)
                                for n in self.ontology.relationships.get(c, {})}):
                found = member(self.ontology, place, name)
                if found is None or found.kind != "entity" or found.target == concept or not any(
                        self.ontology.subtype_of(other, found.target or "") for other in self.read if other != concept):
                    continue
                source = self.concept(concept)
                self.visited = {source.name}
                try:
                    self.step(source, place, found, walked=walked)
                except ConceptQueryError:
                    continue

    def entry(self, query: SlayerQuery, *, scope: dict[str, str], name: str | None = None) -> SlayerQuery:
        """``query``, a concept query, as an ordinary one named ``name``, reading the list entries ``scope`` maps
        to the names they execute as."""
        walked: list[_Edge] = []
        outer = self.read, self.edges, self.visited, self.spelled, self.scope
        self.read, self.edges, self.visited, self.spelled, self.scope = set(), {}, set(), _Spelled(), scope
        try:
            return self.rewritten_entry(query, walked, name=name or query.name)
        finally:
            self.read, self.edges, self.visited, self.spelled, self.scope = outer

    def rewritten_entry(self, query: SlayerQuery, walked: list[_Edge], *, name: str | None) -> SlayerQuery:
        data = query.model_dump(mode="json", exclude_none=True, exclude={"ontology"})
        if name is not None:
            data["name"] = name
        if "population" in data:
            data["population"] = self.population(data["population"])
        written: dict[str, list[str | None]] = {}
        for key, field in (("dimensions", "field"), ("time_dimensions", "field"), ("metrics", "metric")):
            items = [self.item(item, field, walked) for item in data.get(key) or []]
            written[key] = [w for _, w in items]
            data[key] = [i for i, _ in items] or None
        self.clauses(data, walked)
        own = [self.extension(e) for e in data.get("extensions") or []]
        self.related(walked)
        data["extensions"] = _extensions(own, walked) or None
        out = SlayerQuery.model_validate({k: v for k, v in data.items() if v is not None})
        _attach_written(out, written, spellings=self.spelled.frozen())
        return out

    def clauses(self, data: dict[str, Any], walked: list[_Edge]) -> None:
        """``data``'s filter, order and main time dimension respelled; an order name no concept path reads is kept
        for the engine to resolve."""
        if data.get("filters") is not None:
            filters = data["filters"] if isinstance(data["filters"], list) else [data["filters"]]
            data["filters"] = [self.text(f, walked) for f in filters]
        if data.get("order"):
            data["order"] = [{k: v for k, v in o.items() if k != "raw_expression"} | {
                "field": self.text(o["field"], walked, lenient=True)} for o in data["order"]]
        if data.get("main_time_dimension"):
            data["main_time_dimension"] = self.text(data["main_time_dimension"], walked)

    def item(self, item: Any, field: str, walked: list[_Edge]) -> tuple[Any, str | None]:
        """``item`` respelled, and its text as written with its routes spelled canonically."""
        text = item if isinstance(item, str) else item[field]
        written: dict[str, Any] = {}
        executed = self.text(text, walked, written=written)
        canonical = respell_references(text, respell=lambda n: written.get(canonical_metric_text(n)))
        return (executed if isinstance(item, str) else {**item, field: executed}), canonical

    def extension(self, extension: dict[str, Any]) -> dict[str, Any]:
        """A query-local extension naming concepts, onto their nodes (a concept's columns: its identifying members)."""
        out = dict(extension)
        out["dataset"], from_keys = self.extended(extension["dataset"])
        relationships = []
        for relationship in extension.get("relationships") or []:
            to, to_keys = self.extended(relationship["to"])
            relationships.append({**relationship, "to": to,
                                  "from_columns": [from_keys(c) for c in relationship["from_columns"]],
                                  "to_columns": [to_keys(c) for c in relationship["to_columns"]]})
        if relationships:
            out["relationships"] = relationships
        return out

    def extended(self, name: str) -> tuple[str, Any]:
        """``name``'s relation and how one of its columns is named there."""
        if (stage := self.entry_named(name, quoted=False)) is not None:
            return stage, lambda column: column
        concept = concept_named(self.ontology, name)
        if concept is None:
            raise self.refuse(_R.UNKNOWN_CONCEPT, name, candidates=self.entities())
        node = self.concept(concept)
        self.read.add(concept)
        paths = identifier_paths(self.ontology, concept)

        def column(written: str) -> str:
            found = [j for j, p in enumerate(paths) if len(p) == 1 and identifier_key(p[0]) == identifier_key(written)]
            if not found:
                raise self.refuse(_R.UNKNOWN_MEMBER, f"{concept}.{written}", "a relationship joins on identifiers",
                                  candidates=[p[0] for p in paths])
            return node.keys[found[0]]
        return node.name, column


def _attach_written(query: SlayerQuery, written: dict[str, list[str | None]], *, spellings: WrittenSpellings) -> None:
    """Each unaliased item of ``query`` marked with its text as written and its query's spellings."""
    for key, texts in written.items():
        for entry, text in zip(getattr(query, key) or [], texts):
            if text is not None:
                entry._written = Written(text=text, spellings=spellings)


def _extensions(own: list[dict[str, Any]], walked: list[_Edge]) -> list[dict[str, Any]]:
    """``own`` extensions and the edges an entry walks, at most one extension per relation."""
    out: dict[str, dict[str, Any]] = {}
    for extension in own:
        out.setdefault(extension["dataset"], {"dataset": extension["dataset"]})
        merged = out[extension["dataset"]]
        for key in ("metrics", "relationships"):
            if extension.get(key):
                merged[key] = [*merged.get(key, []), *extension[key]]
    for edge in dict.fromkeys(e.name for e in walked):
        found = next(e for e in walked if e.name == edge)
        merged = out.setdefault(found.source, {"dataset": found.source})
        relationship = {"name": found.name, "to": found.target, "from_columns": found.from_columns,
                        "to_columns": found.to_columns}
        if found.cardinality is not None:
            relationship["cardinality"] = found.cardinality
        merged["relationships"] = [*merged.get("relationships", []), relationship]
    return list(out.values())


def _taken(use: StoredUse, entries: Sequence[Entry]) -> set[str]:
    names = {e.name for e in entries if e.name}
    datasets: set[str] = {d.name for d in use.datasets}
    relationships = {r.name for d in use.datasets for r in d.relationships if r.name}
    concepts = {c for data in use.ontologies.values() for c in Ontology.of(data).kinds}
    return names | datasets | relationships | concepts | {_SPINE}


def rewrite_concept_queries(entries: Sequence[Entry], *, use: StoredUse) -> list[Entry]:
    """A query list's entries with each concept query rewritten over ``use``'s mappings, generated stages first; an
    entry without ``ontology`` is returned as it was."""
    if not any(isinstance(e, SlayerQuery) and e.ontology for e in entries):
        return list(entries)
    out, read = _rewritten(entries, use=use, renamed=set())
    clashing = {e.name for e in entries if e.name and e.name.casefold() in read}
    return _rewritten(entries, use=use, renamed=clashing)[0] if clashing else out


def _rewritten(entries: Sequence[Entry], *, use: StoredUse, renamed: set[str]) -> tuple[list[Entry], set[str]]:
    """``entries`` rewritten, each one named in ``renamed`` under a fresh name; and the datasets read, casefolded."""
    names = _Names(_taken(use, entries))
    executed = {e.name: names.fresh(e.name) if e.name in renamed else e.name for e in entries if e.name}
    rewriters: dict[str, _Rewriter] = {}
    out: list[tuple[Entry, _Rewriter | None]] = []
    for i, entry in enumerate(entries):
        if not isinstance(entry, SlayerQuery) or not entry.ontology:
            out.append((_renamed(entry, executed) if renamed else entry, None))
            continue
        key = identifier_key(entry.ontology)
        if key not in rewriters:
            rewriters[key] = _rewriter(use, entry.ontology, names=names)
        scope = {e.name: executed[e.name] for j, e in enumerate(entries) if e.name and j != i}
        out.append((rewriters[key].entry(entry, scope=scope, name=executed.get(entry.name or "")), rewriters[key]))
    generated = [(s, r) for r in rewriters.values() for s in r.stages]
    return ([_row_filtered(e, rewriter=r) for e, r in [*generated, *out]],
            {d.casefold() for r in rewriters.values() for d in r.datasets})


def _row_filtered(entry: Entry, *, rewriter: _Rewriter | None) -> Entry:
    """A rewritten query reading each dataset ``rewriter`` reads directly under its row filters."""
    if rewriter is None or not rewriter.row_filters or not isinstance(entry, SlayerQuery) or \
            entry.name in rewriter.unfiltered:
        return entry
    return entry.with_row_filters(rewriter.row_filters)


_ITEMS = (("dimensions", "field"), ("time_dimensions", "field"), ("metrics", "metric"))


class _Renamer:
    """Respells the list entries ``executed`` maps (as written → as executed) wherever an entry writes them."""

    def __init__(self, executed: dict[str, str]) -> None:
        self.executed = {k: v for k, v in executed.items() if k != v}
        self.folded = {k.casefold(): v for k, v in self.executed.items()}

    def name(self, value: Any) -> Any:
        return self.folded.get(value.casefold(), value) if isinstance(value, str) else value

    def text(self, value: str) -> str:
        return respell_path_heads(value, respell=lambda head: self.folded.get(head.casefold()),
                                  respell_quoted=self.executed.get)

    def query_data(self, data: dict[str, Any]) -> dict[str, Any]:
        text = self.text
        data["population"] = self.name(data.get("population"))
        for key, field in _ITEMS:
            data[key] = [text(i) if isinstance(i, str) else {**i, field: text(i[field])} for i in data.get(key) or []]
        if data.get("filters") is not None:
            data["filters"] = [text(f) for f in (data["filters"] if isinstance(data["filters"], list) else [data["filters"]])]
        data["order"] = [{k: v for k, v in o.items() if k != "raw_expression"} | {"field": text(o["field"])}
                         for o in data.get("order") or []]
        if data.get("main_time_dimension"):
            data["main_time_dimension"] = text(data["main_time_dimension"])
        data["extensions"] = [{**e, "dataset": self.name(e["dataset"]), "relationships": [
            {**r, "to": self.name(r["to"])} for r in e.get("relationships") or []]} for e in data.get("extensions") or []]
        return data


def _renamed(entry: Entry, executed: dict[str, str]) -> Entry:
    """``entry``, an ordinary entry, with each list entry it names under the name it executes as; an unaliased item
    it respells keeps its text as written."""
    renamer = _Renamer(executed)
    data = entry.model_dump(mode="json", exclude_none=True)
    data["name"] = renamer.name(data.get("name"))
    if isinstance(entry, SetQuery):
        data["inputs"] = [renamer.name(i) for i in data["inputs"]]
        return SetQuery.model_validate({k: v for k, v in data.items() if v is not None})
    out = SlayerQuery.model_validate({k: v for k, v in renamer.query_data(data).items() if v not in (None, [])})
    spellings = WrittenSpellings(relations={v: k for k, v in renamer.executed.items()})
    for key, field in _ITEMS:
        for old, new in zip(getattr(entry, key) or [], getattr(out, key) or []):
            if new.alias is None and getattr(old, field) != getattr(new, field):
                new._written = Written(text=getattr(old, field), spellings=spellings)
    return out


def _rewriter(use: StoredUse, name: str, *, names: _Names) -> _Rewriter:
    found = stored_names(use.ontologies, name)
    if len(found) != 1:
        raise ConceptQueryError(reason=_R.AMBIGUOUS_ONTOLOGY if found else _R.UNKNOWN_ONTOLOGY, subject=name,
                                candidates=sorted(found or use.ontologies))
    view = readable(use, name)
    if view is None:
        raise ConceptQueryError(reason=_R.NO_MAPPING, subject=name,
                                detail=f"no mapping of datasource {use.data_source!r} reads it")
    return _Rewriter(view, names=names)


def concept_queries_in(entries: Iterable[Any]) -> bool:
    """Whether any of ``entries`` is a concept query."""
    return any(isinstance(e, SlayerQuery) and e.ontology for e in entries)



#: The reasons a mapping leaves a member unreadable.
MAPPING_REASONS = (_R.NOT_MAPPED, _R.SEVERAL_DATASETS, _R.IDENTIFIER_MISMATCH)


def unreadable(view: Readable) -> list[tuple[str, ConceptQueryError]]:
    """The members ``view``'s mappings populate or its rules derive that a concept query cannot read, each with why;
    a member neither mapped nor derived is left out, as is one with a rule that is not evaluated."""
    rewriter = _Rewriter(view, names=_Names(()))
    ontology = view.ontology
    out: list[tuple[str, ConceptQueryError]] = []
    for concept in (c for c in ontology.kinds if ontology.is_entity(c)):
        _check(view, concept, mapped=bool(view.objects_of(concept)), read=lambda c=concept: rewriter.concept(c), out=out)
        for relationship in ontology.relationships.get(concept, {}).values():
            if not identifying(ontology, concept, relationship):
                _check(view, relationship.label, mapped=bool(view.links_of(relationship.label)),
                       read=lambda r=relationship: rewriter.link(r), out=out)
    return out


def _check(view: Readable, label: str, *, mapped: bool, read: Any, out: list[tuple[str, ConceptQueryError]]) -> None:
    """Member ``label`` read, its mapping-level failure added to ``out``."""
    readings = view.rules.get(label, [])
    if not (mapped or readings) or any(not r.evaluated for r in readings):
        return
    try:
        read()
    except ConceptQueryError as problem:
        if problem.reason in MAPPING_REASONS and (readings or problem.reason is not _R.NOT_MAPPED):
            out.append((label, problem))
