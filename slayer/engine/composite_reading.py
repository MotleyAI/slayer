"""A composite dataset read as an ordinary query-backed dataset of the same name over private copies of its members,
each holding the rows the composite's rows reach (``queries/composite-datasets`` › A read through a composite is an
ordinary query, › A member read through a composite holds the rows its rows reach; semantics Axiom 17)."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from pydantic import BaseModel, Field, InstanceOf

from slayer.core.composite import (
    Resolution, ResolvedMember, copy_name, declared_names, expression_text, nullable_key, resolve, row_key, target_key,
)
from slayer.core.enums import CAST_TYPES, DataType, RelationshipCardinality
from slayer.core.minting import mint
from slayer.core.models import CompositeMember, DatasetField, DatasetMetric, DatasetRelationship, RelationshipBinding, SlayerDataset
from slayer.core.names import qualified_reference, spelled_name
from slayer.core.query import SlayerQuery
from slayer.core.syntax import DottedRef, Ref, respell_references
from slayer.core.tuple_union import Names, TupleUnion, projection
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.sql_expr import build_cast_type

_ONE_TO_ONE = RelationshipCardinality.ONE_TO_ONE
_MANY_TO_ONE = RelationshipCardinality.MANY_TO_ONE
_ONE_TO_MANY = RelationshipCardinality.ONE_TO_MANY


def written_casts(dialect: SqlDialect) -> dict[DataType, str]:
    """Each type's cast that ``dialect`` can write: a zoned timestamp has none on a database that keeps no zone."""
    out: dict[DataType, str] = {}
    for datatype, text in CAST_TYPES.items():
        try:
            build_cast_type(text, dialect=dialect)
        except ValueError:
            continue
        out[datatype] = text
    return out


def written_list_casts(dialect: SqlDialect) -> frozenset[DataType]:
    """Each element type whose list ``dialect`` can cast a NULL to."""
    out: set[DataType] = set()
    for datatype, text in CAST_TYPES.items():
        try:
            build_cast_type(f"{text}[]", dialect=dialect)
        except ValueError:
            continue
        out.add(datatype)
    return frozenset(out)


def _null(datatype: DataType | None, *, casts: Mapping[DataType, str], lists: frozenset[DataType] = frozenset(),
          element: DataType | None = None) -> str:
    """A NULL of ``datatype`` (a list of ``element``); a bare NULL where the dialect casts to no such list."""
    if datatype is DataType.ARRAY:
        return f"CAST(NULL AS {casts[element]}[])" if element is not None and element in lists and element in casts \
            else "NULL"
    return f"CAST(NULL AS {casts.get(datatype, 'VARCHAR') if datatype is not None else 'VARCHAR'})"


def _computed(text: str, datatype: DataType | None, *, casts: Mapping[DataType, str]) -> str:
    """``text`` as a computed column of its type: a stage reading it inherits no edge of the dataset it reads; a type
    no cast of the dialect reaches stays as it is."""
    if datatype is None or datatype not in casts:
        return text
    return f"CAST({text} AS {casts[datatype]})"


def _plain_column(dataset: SlayerDataset | None, name: str) -> bool:
    field = dataset.get_field(name) if dataset is not None else None
    return field is not None and field.is_base


def _declared(dataset: SlayerDataset, name: str) -> str:
    """The declared spelling of the field ``name`` reaches; ``name`` if none."""
    field = dataset.get_field(name)
    return field.name if field is not None else name


def _type_of(dataset: SlayerDataset | None, name: str) -> DataType | None:
    field = dataset.get_field(name) if dataset is not None else None
    return field.datatype if field is not None else None


def _parts(node: Any) -> tuple[str, ...] | None:
    """A reference node's segments; ``None`` for any other node."""
    if isinstance(node, DottedRef):
        return node.parts
    if isinstance(node, Ref):
        return (node.name,)
    return None


def references(text: str) -> list[Any]:
    """Each reference node of ``text``; none when it does not parse."""
    nodes: list[Any] = []

    def collect(node: Any) -> Any:
        nodes.append(node)
        return None
    try:
        respell_references(text, respell=collect)
    except ValueError:
        return []
    return nodes


def under(text: str, *head: str) -> str:
    """``text`` with every reference read from ``head``: ``x`` as ``head.x``."""
    def respell(node: Any) -> Any:
        if isinstance(node, Ref):
            return DottedRef(parts=(*head, node.name))
        if isinstance(node, DottedRef):
            return DottedRef(parts=(*head, *node.parts))
        return None
    return respell_references(text, respell=respell)


class _Copy(BaseModel):
    """What a member's private copy adds to the member dataset."""

    name: str
    axis: Any = False
    fields: dict[str, str] = Field(default_factory=dict)
    relationships: list[InstanceOf[DatasetRelationship]] = Field(default_factory=list)
    filters: list[str] = Field(default_factory=list)


class _Reduction:
    def __init__(self, resolution: Resolution, *, peers: Mapping[str, SlayerDataset], name: str | None = None,
                 casts: Mapping[DataType, str] = CAST_TYPES, lists: frozenset[DataType] = frozenset(CAST_TYPES)) -> None:
        self.resolution = resolution
        self.peers = peers
        #: Each type's cast, and each element type of a list cast, as the datasource's dialect writes them.
        self.casts = casts
        self.lists = lists
        self.dataset = resolution.dataset
        #: The composite's own name, as its expressions read it.
        self.name = resolution.dataset.name
        #: The reading's name: the composite's, or a private copy's of it.
        self.out = name or self.name
        self.definition = resolution.definition
        self.built = TupleUnion(names=Names([*peers, self.name, self.out]))
        self.relationships: list[DatasetRelationship] = []
        self.copies: dict[str, _Copy] = {}
        #: Each column of the reading's rows, with its type.
        self.types: dict[str, DataType | None] = {}
        self.columns: list[str] = []
        #: Each member the final stage's filters or a base's row stage read, by the name of its plain copy.
        self.plain: dict[str, str] = {}
        #: A base composite's members, each with the datasets its row-stage route reaches, itself last.
        self.lineage: dict[str, tuple[str, ...]] = {}
        #: Every name the reading's generated columns and edges must differ from, those minted so far included.
        self.taken = declared_names(resolution) | set(peers)
        self.minted: dict[tuple[str, ...], str] = {}
        #: Each member's edge from the reading, as a function of the edge's name and target.
        self.edges: dict[str, Callable[[str, str], DatasetRelationship]] = {}
        #: Each member whose copy holds only the rows the composite's rows reach.
        self.restricted: set[str] = set()
        #: Each member the reading's own fields read: its edge to the member's unrestricted rows.
        self.reads: dict[str, str] = {}
        #: Each unrestricted copy the own fields read, by member.
        self.unrestricted: dict[str, _Copy] = {}
        #: A base composite's base fields its row-only fields read, each as its row-stage column.
        self.base_fields: dict[str, str] = {}
        #: The reading's declared fields: its own and flattened fields, and one per filter.
        self.declared: list[DatasetField] = []
        self.filters: list[str] = []

    def internal(self, *parts: str) -> str:
        """The reading's generated name for ``parts``: minted once, clear of every name it can meet."""
        if parts not in self.minted:
            self.minted[parts] = mint("_".join(parts), taken=self.taken)
            self.taken.add(self.minted[parts])
        return self.minted[parts]

    def private_name(self, alias: str, *, kind: str = "") -> str:
        """A new private copy's name, reserved so no later copy takes it."""
        name = copy_name(composite=self.out, alias=alias, taken=self.taken, kind=kind)
        self.taken.add(name)
        return name

    def plain_name(self, alias: str) -> str:
        """Member ``alias``'s plain copy: its dataset unrestricted, a composite read through its own reading."""
        if alias not in self.plain:
            self.plain[alias] = self.private_name(alias, kind="plain")
        return self.plain[alias]

    def computed(self, text: str, datatype: DataType | None) -> str:
        return _computed(text, datatype, casts=self.casts)

    def null(self, datatype: DataType | None, *, element: DataType | None = None) -> str:
        return _null(datatype, casts=self.casts, lists=self.lists, element=element)

    def element(self, name: str) -> DataType | None:
        """The element type of the composite's list name ``name``."""
        field = self.resolution.field(name)
        return field.element_type if field is not None else None

    def typed(self, column: str, datatype: DataType | None) -> DataType | None:
        self.types[column] = datatype
        return datatype

    def edge_name(self, alias: str, purpose: str) -> str:
        return self.internal(purpose, alias)

    def copy(self, member: ResolvedMember) -> _Copy:
        """``member``'s private copy."""
        if member.alias not in self.copies:
            self.copies[member.alias] = _Copy(name=self.private_name(member.alias))
        return self.copies[member.alias]

    def member(self, alias: str) -> ResolvedMember:
        found = self.resolution.member(alias)
        assert found is not None and found.dataset is not None
        return found

    def member_edge(self, member: ResolvedMember, *, from_columns: list[str], to_columns: list[str],
                    cardinality: RelationshipCardinality | None, trusted: bool = False) -> None:
        """The reading's edge to ``member``'s copy, named by its alias."""
        self.edge(member, build=lambda name, to: DatasetRelationship(
            name=name, to=to, from_columns=from_columns, to_columns=to_columns, cardinality=cardinality,
            trusted=trusted))

    def edge(self, member: ResolvedMember, *, build: Callable[[str, str], DatasetRelationship]) -> None:
        self.edges[member.alias] = build
        self.relationships.append(build(member.alias, self.copy(member).name))

    def reach(self, member: ResolvedMember, *, to_columns: list[str]) -> None:
        """``member``'s copy restricted to the rows the composite's rows reach, over the reading's edge to it."""
        self.restricted.add(member.alias)
        self.copy(member).filters.append(f"{spelled_name(member.alias)}.{spelled_name(to_columns[0])} IS NOT NULL")

    # -- key --------------------------------------------------------------------------------------------------
    def key_fields(self, entry: CompositeMember, member: ResolvedMember) -> list[str]:
        """The member's field holding each key part: its binding, else a field the copy adds for it."""
        out: list[str] = []
        assert member.dataset is not None
        for part in self.definition.key or []:
            value = expression_text(entry.on[part]) or ""
            if member.dataset.get_field(value) is not None:
                out.append(value)
                continue
            name = self.internal("key", part)
            self.copy(member).fields[name] = value
            out.append(name)
        return out

    def key(self) -> None:
        parts = list(self.definition.key or [])
        entries = {e.name: e for e in self.definition.members}
        complete = next((e for e in self.definition.members if e.complete), None)
        for alias, entry in entries.items():
            member = self.member(alias)
            fields = self.key_fields(entry, member)
            # A copy filter reads only plain columns: a computed or derived key field is restricted by reach.
            if complete is not None and alias != complete.name or self.dataset.filters or any(
                    f in self.copy(member).fields or not _plain_column(member.dataset, f) for f in fields):
                self.reach(member, to_columns=parts)
            else:
                self.copy(member).filters += [f"{spelled_name(f)} IS NOT NULL" for f in fields]
            self.member_edge(member, from_columns=parts, to_columns=fields,
                             cardinality=_MANY_TO_ONE if member.to_one else _ONE_TO_MANY)
        sources: list[str] = []
        for alias in [complete.name] if complete is not None else list(entries):
            member = self.member(alias)
            assert member.dataset is not None
            head = member.dataset.name
            values = [under(expression_text(entries[alias].on[p]) or "", head) for p in parts]
            sources.append(self.built.stage(f"{self.out}__k_{alias}", {
                "population": head,
                "dimensions": [{"field": self.computed(v, self.typed(p, self.key_part_type(p))), "alias": p}
                               for v, p in zip(values, parts)],
                "filters": [f"{v} IS NOT NULL" for v in values]}))
        self.wrapped(sources, columns=parts, all_rows=False)

    def key_part_type(self, part: str) -> DataType | None:
        field = self.resolution.field(part)
        return field.datatype if field is not None else None

    # -- shared -----------------------------------------------------------------------------------------------
    def shared(self) -> None:
        shared = list(self.definition.shared or [])
        identities = {m.alias: list(m.dataset.primary_key) if m.dataset is not None else []
                      for m in self.resolution.members}
        widths = {s.name: self.shared_columns(s.name) for s in shared}
        columns = [self.internal("row", m, str(i)) for m, key in identities.items() for i in range(len(key))]
        columns += [c for s in shared for c in widths[s.name]]
        sources = [self.shared_stage(entry, identities=identities, widths=widths)
                   for entry in self.definition.members]
        for relationship in shared:
            if relationship.to is not None:
                self.relationships.append(DatasetRelationship(
                    name=relationship.name, to=relationship.to, from_columns=widths[relationship.name],
                    to_columns=self.target_key(relationship.to), cardinality=_MANY_TO_ONE))
        self.wrapped(sources, columns=columns, all_rows=True)

    def shared_stage(self, entry: CompositeMember, *, identities: Mapping[str, list[str]],
                     widths: Mapping[str, list[str]]) -> str:
        """One member's raw-row stage of a ``shared`` composite, and the reading's edge to its copy."""
        member = self.member(entry.name)
        assert member.dataset is not None
        time = self.definition.time
        if time is not None:
            bound = entry.on.get(time.name)
            texts = bound if isinstance(bound, list) else [bound]
            self.copy(member).axis = texts[0] if len(texts) == 1 and isinstance(texts[0], str) else None
        head = member.dataset.name
        dimensions = self.row_identities(member, identities=identities, head=head)
        for relationship in self.definition.shared or []:
            for column, value in zip(widths[relationship.name], self.bound(entry, member, relationship.name)):
                kind = self.typed(column, self.shared_type(relationship.name))
                field = (self.null(kind, element=self.element(relationship.name)) if value is None
                         else self.computed(under(value, head), kind))
                dimensions.append({"field": field, "alias": column})
        name = self.built.stage(f"{self.out}__s_{member.alias}", {"population": head, "dimensions": dimensions})
        key = identities[member.alias]
        rows = [self.internal("row", member.alias, str(i)) for i in range(len(key))]
        if self.dataset.filters:
            self.reach(member, to_columns=rows)
        self.member_edge(member, from_columns=rows, to_columns=key, cardinality=_ONE_TO_ONE)
        return name

    def row_identities(self, member: ResolvedMember, *, identities: Mapping[str, list[str]],
                       head: str) -> list[dict[str, str]]:
        """Each member's row-identity columns: ``member``'s own values, NULL for every other member."""
        out: list[dict[str, str]] = []
        for alias, key in identities.items():
            for i, part in enumerate(key):
                column = self.internal("row", alias, str(i))
                kind = self.typed(column, self.key_type(alias, part))
                own = alias == member.alias
                out.append({"field": self.computed(qualified_reference(head, part), kind) if own else self.null(kind),
                            "alias": column})
        return out

    def target_key(self, name: str) -> list[str]:
        target = self.peers.get(name)
        return target_key(target) if target is not None else []

    def shared_columns(self, name: str) -> list[str]:
        relationship = next(s for s in self.definition.shared or [] if s.name == name)
        width = len(self.target_key(relationship.to)) if relationship.to is not None else 1
        return [name] if width <= 1 else [self.internal("shared", name, str(i)) for i in range(width)]

    def shared_type(self, name: str) -> DataType | None:
        field = self.resolution.field(name)
        return field.datatype if field is not None else None

    def bound(self, entry: CompositeMember, member: ResolvedMember, name: str) -> list[str | None]:
        width = len(self.shared_columns(name))
        binding = entry.on.get(name)
        if binding is None:
            return [None] * width
        if isinstance(binding, RelationshipBinding):
            assert member.dataset is not None
            edge = next(r for r in member.dataset.relationships if (r.name or r.to) == binding.relationship)
            relationship = next(s for s in self.definition.shared or [] if s.name == name)
            order = {to: src for src, to in edge.column_pairs}
            return [order.get(k) for k in self.target_key(relationship.to or "")] or [
                src for src, _ in edge.column_pairs]
        return list(binding) if isinstance(binding, list) else [binding]

    def key_type(self, alias: str, part: str) -> DataType | None:
        member = self.resolution.member(alias)
        field = member.dataset.get_field(part) if member is not None and member.dataset is not None else None
        return field.datatype if field is not None else None

    # -- base -------------------------------------------------------------------------------------------------
    def base(self) -> None:
        base = self.resolution.members[0]
        assert base.dataset is not None
        # The row stage reads a composite base through its own reading.
        head = self.plain_name(base.alias) if base.dataset.composite is not None else base.dataset.name
        key = row_key(base.dataset)
        # A grouping grain's NULL is one value: the copy is matched null-safely and reached by a column never NULL.
        grain = bool(set(key) & nullable_key(base.dataset, peers=self.peers))
        dimensions = [{"field": self.computed(qualified_reference(head, k), self.typed(
            self.internal("row", str(i)), _type_of(base.dataset, k))), "alias": self.internal("row", str(i))}
            for i, k in enumerate(key)]
        columns = [d["alias"] for d in dimensions]
        reached = list(columns)
        if grain:
            marker = self.internal("reached")
            dimensions.append({"field": self.computed("1", self.typed(marker, DataType.INTEGER)), "alias": marker})
            columns.append(marker)
            reached = [marker]
        if self.dataset.filters or any(isinstance(m.entry, CompositeMember) and (m.entry.type or "left") == "inner"
                                       for m in self.resolution.members[1:]):
            self.reach(base, to_columns=reached)
        for flat in self.resolution.base_columns:
            target = flat.target or ""
            kind = self.typed(flat.name, _type_of(base.dataset, target))
            dimensions.append({"field": self.computed(qualified_reference(head, target), kind), "alias": flat.name})
            columns.append(flat.name)
        for field in self.base_reads(base):
            column = self.base_fields[field] = self.internal("base", field)
            kind = self.typed(column, _type_of(base.dataset, field))
            dimensions.append({"field": self.computed(qualified_reference(head, field), kind), "alias": column})
            columns.append(column)
        routes: dict[str, tuple[str, ...]] = {base.alias: ()}
        self.lineage = {base.alias: (head,)}
        extensions: dict[str, list[dict[str, Any]]] = {}
        filters: list[str] = []
        for member in self.resolution.members[1:]:
            joined, inner = self.joined(member, head=head, routes=routes, extensions=extensions)
            dimensions += joined
            columns += [d["alias"] for d in joined]
            filters += inner
        if grain:
            rows = columns[:len(key)]
            self.edge(base, build=lambda name, to: DatasetRelationship(
                name=name, to=to, from_columns=[], to_columns=[], cardinality=_ONE_TO_ONE, trusted=True,
                condition=" and ".join(f"{spelled_name(c)} IS NOT DISTINCT FROM {spelled_name(name)}.{spelled_name(k)}"
                                       for c, k in zip(rows, key))))
        else:
            self.member_edge(base, from_columns=columns[:len(key)], to_columns=key, cardinality=_ONE_TO_ONE)
        query: dict[str, Any] = {"population": head, "dimensions": dimensions}
        if filters:
            query["filters"] = filters
        if extensions:
            query["extensions"] = [{"dataset": d, "relationships": r} for d, r in extensions.items()]
        self.wrapped([self.built.stage(f"{self.out}__rows", query)], columns=columns, all_rows=True)

    def base_reads(self, base: ResolvedMember) -> list[str]:
        """The base's fields the composite's row-only fields read."""
        out: dict[str, None] = {}
        for name in self.resolution.row_fields:
            for node in references(self.own_text(name)):
                parts = self.own_parts(node)
                if parts is not None and len(parts) == 2 and parts[0] == base.alias:
                    out[parts[1]] = None
        return list(out)

    def joined(self, member: ResolvedMember, *, head: str, routes: dict[str, tuple[str, ...]],
               extensions: dict[str, list[dict[str, Any]]]) -> tuple[list[dict[str, str]], list[str]]:
        """A joined member of a ``base`` composite: its join columns on the row stage, and its ``inner`` filter."""
        entry = member.entry
        assert isinstance(entry, CompositeMember)
        parent = member.parent or self.resolution.members[0].alias
        edge = self.stage_edge(member, entry, parent=self.member(parent), extensions=extensions)
        routes[member.alias] = (*routes[parent], edge)
        dimensions: list[dict[str, str]] = []
        for i, left in enumerate(entry.on):
            column = self.internal("on", member.alias, str(i))
            kind = self.typed(column, _type_of(self.member(parent).dataset, left))
            dimensions.append({"field": self.computed(qualified_reference(head, *routes[parent], left), kind),
                               "alias": column})
        join = [d["alias"] for d in dimensions]
        assert member.dataset is not None
        right = [_declared(member.dataset, str(v)) for v in entry.on.values()]
        self.reach(member, to_columns=join)
        self.member_edge(member, from_columns=join, to_columns=right,
                         cardinality=entry.cardinality or (_MANY_TO_ONE if member.to_one else None),
                         trusted=bool(entry.trusted))
        if (entry.type or "left") != "inner":
            return dimensions, []
        return dimensions, [f"{qualified_reference(head, *routes[member.alias], right[0])} IS NOT NULL"]

    def stage_edge(self, member: ResolvedMember, entry: CompositeMember, *, parent: ResolvedMember,
                   extensions: dict[str, list[dict[str, Any]]]) -> str:
        """The edge the row stage takes from ``parent``'s dataset to ``member``'s: a stored one on the same keys, else
        one the stage declares; a dataset its route already reached is reached as its plain copy."""
        assert parent.dataset is not None and member.dataset is not None
        pairs = [(_declared(parent.dataset, left), _declared(member.dataset, str(right)))
                 for left, right in entry.on.items()]
        lineage = self.lineage[parent.alias]
        target = member.dataset.name
        if target in lineage or member.dataset.composite is not None:
            target = self.plain_name(member.alias)
        self.lineage[member.alias] = (*lineage, target)
        stored = next((r for r in parent.dataset.relationships
                       if r.to == target and r.column_pairs == pairs and r.condition is None), None)
        if stored is not None:
            return stored.name or stored.to
        edge = self.edge_name(member.alias, "stage")
        extensions.setdefault(lineage[-1], []).append({
            "name": edge, "to": target, "from_columns": [a for a, _ in pairs],
            "to_columns": [b for _, b in pairs],
            **({"cardinality": entry.cardinality.value} if entry.cardinality is not None else {})})
        return edge

    # -- relation ---------------------------------------------------------------------------------------------
    def relation(self) -> None:
        relation = self.definition.relation
        dimensions: list[dict[str, str]] = []
        for member in self.resolution.members:
            dataset = member.dataset
            if dataset is None:
                continue
            key = list(dataset.primary_key) or [dataset.fields[0].name]
            rows = [self.internal("row", member.alias, str(i)) for i in range(len(key))]
            dimensions += [{"field": qualified_reference(member.alias, k), "alias": r} for r, k in zip(rows, key)]
            if self.dataset.filters and dataset.primary_key:
                # The filters decide the rows: each member is read as the rows they leave reach.
                self.reach(member, to_columns=rows)
                self.member_edge(member, from_columns=rows, to_columns=key, cardinality=_MANY_TO_ONE)
        query: dict[str, Any] = {"population": relation.model_dump(mode="json", exclude_none=True),
                                 "dimensions": dimensions, "distinct_dimension_values": False}
        self.built.stages.append(SlayerQuery.model_validate(query))

    # -- the final stage ------------------------------------------------------------------------------------------
    def wrapped(self, sources: list[str], *, columns: list[str], all_rows: bool) -> None:
        """The final stage over ``sources``: their union."""
        head = self.built.union(self.out, sources, all_rows=all_rows)
        self.columns = list(columns)
        query: dict[str, Any] = {"population": head, "dimensions": projection(head, columns)}
        if all_rows:
            query["distinct_dimension_values"] = False
        self.built.stage(f"{self.out}__rows_read", query)

    # -- the composite's own text -------------------------------------------------------------------------------
    def own_text(self, name: str) -> str:
        """Own or flattened field ``name`` as an expression over the composite's names and members."""
        found = self.resolution.name(name)
        if found is not None and found.kind == "flat_field":
            return qualified_reference(found.member or "", found.target or "")
        field = next(f for f in self.dataset.fields if f.name == name)
        return expression_text(field.expression) or name

    def own_parts(self, node: Any) -> tuple[str, ...] | None:
        """A reference node's segments as the composite reads them: its own name dropped where it is no member."""
        parts = _parts(node)
        if parts is not None and len(parts) > 1 and parts[0] == self.name and self.resolution.member(parts[0]) is None:
            return parts[1:]
        return parts

    def read_edge(self, alias: str) -> str:
        """The reading's edge its own fields read member ``alias`` over: its unrestricted rows, under a name no
        dataset of the reading has."""
        if alias not in self.edges or (alias not in self.restricted and alias != self.out):
            return alias
        if alias not in self.reads:
            self.reads[alias] = self.internal("read", alias)
            copy = self.copies[alias]
            target = copy.name
            if alias in self.restricted:
                plain = self.unrestricted[alias] = _Copy(name=self.private_name(alias, kind="read"), axis=copy.axis,
                                                         fields=dict(copy.fields))
                target = plain.name
            self.relationships.append(self.edges[alias](self.reads[alias], target))
        return self.reads[alias]

    def translated(self, text: str, *, metric: bool = False, row: bool = False) -> str:
        """``text`` of the composite (an own field, a filter; ``metric``: a metric) in the reading's namespace: a row
        column a bare name, another own field ``<reading>.<field>``, a member alias the reading's edge for it. A
        metric reads every name from the reading, a member as the rows its rows reach. ``row``: a field that is a
        column of the rows, which reads another such field as that field's own text."""
        def respell(node: Any) -> Any:
            parts = self.own_parts(node)
            if parts is None:
                return None
            if metric:
                return DottedRef(parts=(self.out, *parts))
            if row and len(parts) == 1 and parts[0] in self.resolution.row_fields and parts[0] not in self.columns:
                return self.translated(self.own_text(parts[0]), row=True)
            return self.row_reference(parts)
        return respell_references(text, respell=respell)

    def row_reference(self, parts: tuple[str, ...]) -> Any:
        """A reference of an own field or a filter in the reading's namespace; ``None`` to keep it."""
        head = parts[0]
        if len(parts) == 1:
            if head in self.columns:
                return Ref(name=head)
            return DottedRef(parts=(self.out, head)) if self.resolution.name(head) is not None else None
        base = self.resolution.members[0].alias if self.definition.row_definition == "base" else None
        if len(parts) == 2 and head == base and parts[1] in self.base_fields:
            return Ref(name=self.base_fields[parts[1]])
        if self.resolution.member(head) is not None:
            edge = self.read_edge(head)
            # a member aliased like the reading is read from the reading, as a metric reads it
            return DottedRef(parts=(self.out, edge, *parts[1:]) if edge == self.out else (edge, *parts[1:]))
        return DottedRef(parts=parts)

    def declare(self) -> None:
        """The reading's declared fields: each own and flattened field that is no column of its row stage, then one
        hidden field per filter of the composite, which the reading's dataset filter reads."""
        for name in self.resolution.names:
            if name.kind not in ("field", "flat_field") or name.name in self.columns:
                continue
            field = self.resolution.field(name.name)
            assert field is not None
            self.declared.append(field.model_copy(update={"expression": self.translated(
                self.own_text(name.name), row=name.name in self.resolution.row_fields)}))
        for index, predicate in enumerate(self.dataset.filters):
            name = self.internal("filter", str(index))
            self.declared.append(DatasetField(name="_f", datatype=DataType.BOOLEAN, hidden=True).model_copy(
                update={"name": name, "expression": self.translated(predicate)}))
            self.filters.append(f"{spelled_name(self.out)}.{spelled_name(name)}")

    def own_metric(self, metric: DatasetMetric) -> DatasetMetric:
        """``metric`` as the reading holds it: every reference read from the reading, so a member aliased like the
        composite is read as that member."""
        text = expression_text(metric.expression)
        return metric if text is None else metric.model_copy(update={"expression": self.translated(text, metric=True)})

    # -- the whole --------------------------------------------------------------------------------------------
    def originals(self, member: ResolvedMember, *, name: str) -> list[SlayerDataset]:
        """``member``'s dataset under the private ``name``, then what it reads privately: a composite member is its
        own reading under that name, then that reading's private copies."""
        assert member.dataset is not None
        if member.dataset.composite is None:
            return [member.dataset.model_copy(update={"name": name}).as_private_reading()]
        stored = self.peers[member.dataset.name]
        return _Reduction(resolve(stored, peers=self.peers), peers=self.peers, name=name,
                          casts=self.casts, lists=self.lists).run()

    def keyed(self, dataset: SlayerDataset, copy: _Copy) -> dict[str, Any]:
        """``copy``'s added key fields on ``dataset``: expression fields of a table, else columns of a stage appended
        to a query-backed dataset's, as only its stages' columns are its fields."""
        added = [DatasetField(name="_k").model_copy(update={"name": n}) for n in copy.fields]
        if not dataset.source_queries:
            return {"fields": [*dataset.fields, *(f.model_copy(update={"expression": copy.fields[f.name]})
                                                  for f in added)]}
        *stages, last = dataset.source_queries
        taken = {*self.taken, copy.name, *(q.name for q in dataset.source_queries if q.name)}
        head = last.name or mint("keyed_rows", taken=taken)
        # Every field reading the column of its name: each output column, and each derived field with only a filter.
        read = [f for f in dataset.fields if f.expression is None and f.sql is None]
        dimensions = [{"field": qualified_reference(head, f.name), "alias": f.name} for f in read]
        dimensions += [{"field": under(e, head), "alias": n} for n, e in copy.fields.items()]
        keyed = SlayerQuery.model_validate({"name": mint("keyed", taken={*taken, head}), "population": head,
                                            "dimensions": dimensions, "distinct_dimension_values": False})
        return {"source_queries": [*stages, last.model_copy(update={"name": head}), keyed],
                "fields": [*dataset.output_columns, *added, *dataset.declared_fields]}

    def copied(self) -> list[SlayerDataset]:
        out: list[SlayerDataset] = []
        for alias, copy in [*self.copies.items(), *self.unrestricted.items()]:
            dataset, *inner = self.originals(self.member(alias), name=copy.name)
            out += inner
            update: dict[str, Any] = {
                "relationships": [*dataset.relationships, *copy.relationships],
                "filters": [*dataset.filters, *copy.filters]}
            if copy.axis is not False:
                update["default_time_dimension"] = copy.axis
            if copy.fields:
                update |= self.keyed(dataset, copy)
            out.append(dataset.model_copy(update=update))
        for alias, name in self.plain.items():
            plain, *inner = self.originals(self.member(alias), name=name)
            out += [*inner, plain]
        return out

    def run(self) -> list[SlayerDataset]:
        kind = self.definition.row_definition
        {"key": self.key, "shared": self.shared, "base": self.base, "relation": self.relation}[kind]()
        self.declare()
        reading = SlayerDataset.model_validate({
            "name": self.out, "data_source": self.dataset.data_source, "description": self.dataset.description,
            "source_queries": self.built.stages, "hidden": self.dataset.hidden, "access_tags": list(self.dataset.access_tags),
            "query_variables": dict(self.dataset.query_variables),
            "default_time_dimension": self.definition.time.name if self.definition.time is not None else None,
            "relationships": [*self.relationships, *self.dataset.relationships],
            "metrics": [self.own_metric(m) for m in self.resolution.metrics if m.name],
            "aggregations": list(self.dataset.aggregations), "filters": self.filters,
            "fields": [*(DatasetField(name="_c", datatype=self.types.get(c), element_type=(
                self.element(c) or DataType.OPAQUE) if self.types.get(c) is DataType.ARRAY else None).model_copy(
                    update={"name": c}) for c in self.columns), *self.declared],
        })
        return [reading if self.out == self.name else reading.as_private_reading(), *self.copied()]


def reduced(resolution: Resolution, *, peers: Mapping[str, SlayerDataset], casts: Mapping[DataType, str] = CAST_TYPES,
            lists: frozenset[DataType] = frozenset(CAST_TYPES)) -> list[SlayerDataset]:
    """``resolution``'s composite as a query-backed dataset of its name, then the private member copies it reads;
    ``casts`` and ``lists``: the casts its dialect can write."""
    return _Reduction(resolution, peers=peers, casts=casts, lists=lists).run()

