"""A composite dataset resolved against its datasource: its members and what they expose, its names and their types,
and every problem a save refuses (``models/composite-datasets``)."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, InstanceOf

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.field_expression import ExpressionObject
from slayer.core.minting import mint
from slayer.core.models import (
    CompositeBase, CompositeDefinition, CompositeMember, DatasetField, DatasetMetric, DatasetRelationship,
    RelationshipBinding, SharedRelationship, SlayerDataset,
)
from slayer.core.query import SlayerQuery
from slayer.core.syntax import AggCall, DottedRef, Ref, parse_expr, reference_reading, walk_parsed

def copy_name(*, composite: str, alias: str, taken: Iterable[str], kind: str = "") -> str:
    """Member ``alias``'s private reading of ``composite``, minted clear of ``taken`` (the datasource's dataset
    names); the composite's length keeps every base its own."""
    return mint(base=f"member_{kind}{len(composite)}_{composite}__{alias}", taken=taken)


def is_copy(dataset: SlayerDataset | None) -> bool:
    """Whether ``dataset`` is a member's private reading: reached only by a path spelled through its composite."""
    return dataset is not None and dataset.private_reading


#: How a name of the composite is defined.
NameKind = Literal["key", "shared", "field", "metric", "flat_field", "flat_metric", "member", "relationship"]
_TO_ONE = (RelationshipCardinality.MANY_TO_ONE, RelationshipCardinality.ONE_TO_ONE)
_JOIN_TYPES = ("left", "inner")


class ResolvedMember(BaseModel):
    """A member as the composite reads it: its dataset, what it exposes, and how its rows relate to the composite's
    (``to_one``: ``None`` when unproven)."""

    model_config = ConfigDict(frozen=True)

    alias: str
    dataset: InstanceOf[SlayerDataset] | None
    entry: InstanceOf[CompositeMember] | InstanceOf[CompositeBase]
    fields: list[str]
    metrics: list[str]
    to_one: bool | None
    base: bool = False
    parent: str | None = None

    @property
    def dataset_name(self) -> str:
        return self.dataset.name if self.dataset is not None else (getattr(self.entry, "dataset", None) or self.alias)


class CompositeName(BaseModel):
    """One name of the composite: its kind, and for a flattened one the member and the member's name."""

    model_config = ConfigDict(frozen=True)

    name: str
    kind: NameKind
    member: str | None = None
    target: str | None = None


class Resolution(BaseModel):
    """A composite resolved: members (a base first), names, fields and metrics with their types, keys, and problems."""

    model_config = ConfigDict(frozen=True)

    dataset: InstanceOf[SlayerDataset]
    members: list[ResolvedMember]
    names: list[CompositeName]
    fields: list[InstanceOf[DatasetField]]
    metrics: list[InstanceOf[DatasetMetric]]
    primary_key: list[str]
    problems: list[str]
    warnings: list[str]
    #: Its own fields reading nothing but columns of its rows and, in a ``base`` composite, fields of its base.
    row_fields: list[str] = []

    @property
    def definition(self) -> CompositeDefinition:
        assert self.dataset.composite is not None
        return self.dataset.composite

    @property
    def kind(self) -> str:
        return self.definition.row_definition

    def member(self, alias: str) -> ResolvedMember | None:
        return next((m for m in self.members if m.alias == alias), None)

    def name(self, name: str) -> CompositeName | None:
        return next((n for n in self.names if n.name == name), None)

    @property
    def columns(self) -> list[str]:
        """The names its rows carry: key parts, shared relationships, a ``base`` composite's flattened base fields,
        and each own field reading only its rows."""
        base = self.members[0].alias if self.kind == "base" and self.members else None
        return [*_row_columns(self.names, base=base), *self.row_fields]

    @property
    def base_columns(self) -> list[CompositeName]:
        """A ``base`` composite's flattened fields of its base."""
        base = self.members[0].alias if self.kind == "base" and self.members else None
        return [n for n in self.names if _base_column(n, base=base)]

    def reachable(self) -> list[str]:
        """Every name a path may take at the composite."""
        return [n.name for n in self.names] + ["*"]

    def field(self, name: str) -> DatasetField | None:
        return next((f for f in self.fields if f.name == name), None)


def is_composite(dataset: SlayerDataset | None) -> bool:
    return dataset is not None and dataset.composite is not None


def _base_column(name: CompositeName, *, base: str | None) -> bool:
    return base is not None and name.kind == "flat_field" and name.member == base


def _row_columns(names: Sequence[CompositeName], *, base: str | None) -> list[str]:
    """The names a composite's rows carry, of its ``names`` (``base``: a ``base`` composite's base alias)."""
    return [n.name for n in names if n.kind in ("key", "shared") or _base_column(n, base=base)]


def _exposed(entries: Sequence[str] | None, available: Sequence[str], *, kind: str, alias: str,
             problems: list[str]) -> list[str]:
    """``available`` narrowed by an exposure list: names, ``'*'`` for all, ``'!name'`` to leave one out."""
    chosen: list[str] = []
    for entry in ["*"] if entries is None else entries:
        name = entry[1:] if entry.startswith("!") else entry
        if name != "*" and name not in available:
            problems.append(f"member '{alias}' exposes no {kind} '{name}' (it has: {', '.join(available) or 'none'})")
            continue
        if entry == "*":
            chosen += [n for n in available if n not in chosen]
        elif entry.startswith("!"):
            chosen = [n for n in chosen if n != name] if name != "*" else []
        elif name not in chosen:
            chosen.append(name)
    return chosen


def _dialect_specific(expression: Any) -> bool:
    return isinstance(expression, ExpressionObject) and bool(expression.nonportable_dialects)


def expression_text(expression: ExpressionObject | str | list[str] | RelationshipBinding | None) -> str | None:
    """A definition's portable text."""
    if isinstance(expression, ExpressionObject):
        return expression.sql
    return expression if isinstance(expression, str) else None


def _paths(text: str) -> Iterator[tuple[str, ...]]:
    for node in walk_parsed(parse_expr(text)):
        if isinstance(node, Ref):
            yield (node.name,)
        elif isinstance(node, DottedRef):
            yield node.parts


def aggregates(text: str) -> bool:
    return any(isinstance(n, AggCall) for n in walk_parsed(parse_expr(text)))


class _Resolver:
    def __init__(self, dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset], stack: tuple[str, ...],
                 cache: dict[tuple[str, tuple[str, ...]], Resolution]) -> None:
        assert dataset.composite is not None
        self.dataset = dataset
        self.definition = dataset.composite
        self.peers = peers
        self.stack = (*stack, dataset.name)
        self.cache = cache
        self.problems: list[str] = []
        self.warnings: list[str] = []
        self.members: list[ResolvedMember] = []
        self.names: list[CompositeName] = []
        self.types: dict[str, DataType | None] = {}

    # -- members -----------------------------------------------------------------------------------------------
    def peer(self, name: str, *, what: str) -> SlayerDataset | None:
        found = self.peers.get(name)
        if found is None:
            self.problems.append(f"{what} names no dataset '{name}' of datasource '{self.dataset.data_source}'")
            return None
        if found.name in self.stack:
            cycle = " → ".join([*self.stack[self.stack.index(found.name):], found.name])
            self.problems.append(f"composites contain each other: {cycle}")
            return None
        return found

    def inner(self, dataset: SlayerDataset) -> Resolution:
        """Composite ``dataset`` resolved once per resolution and stack, a member's flattened copy as its stored
        original."""
        stored = self.peers.get(dataset.name, dataset)
        key = (stored.name, self.stack)
        if key not in self.cache:
            self.cache[key] = resolve(stored, peers=self.peers, stack=self.stack, cache=self.cache)
        return self.cache[key]

    def as_member(self, dataset: SlayerDataset | None) -> SlayerDataset | None:
        """``dataset`` as a member is read: a composite as the table of its own names."""
        if dataset is None or dataset.composite is None:
            return dataset
        inner = self.inner(dataset)
        return dataset.model_copy(update={"fields": inner.fields, "metrics": inner.metrics,
                                          "primary_key": inner.primary_key})

    def exposure(self, dataset: SlayerDataset | None) -> tuple[list[str], list[str]]:
        """The fields and metrics ``dataset`` offers a composite: a composite's resolved names."""
        if dataset is None:
            return [], []
        if dataset.composite is not None:
            inner = self.inner(dataset)
            self.problems += [f"member '{dataset.name}': {p}" for p in inner.problems if "contain each other" in p]
            return [f.name for f in inner.fields], [m.name for m in inner.metrics]
        return [f.name for f in dataset.fields], [m.name for m in dataset.metrics if m.name]

    def own_edges(self, dataset: SlayerDataset | None) -> dict[str, str]:
        """The names a member's private copy reaches onward by: its dataset's relationships, and a composite's members;
        each to the dataset's name."""
        if dataset is None:
            return {}
        out = {r.name or r.to: dataset.name for r in dataset.relationships}
        if dataset.composite is not None:
            out |= {m.alias: dataset.name for m in self.inner(dataset).members}
        return out

    def add_member(self, entry: CompositeMember | CompositeBase, *, dataset: SlayerDataset | None, alias: str,
                   to_one: bool | None, base: bool = False, parent: str | None = None) -> None:
        offered = self.exposure(dataset)
        shadowed = self.own_edges(dataset)
        if alias in shadowed:
            self.problems.append(f"member '{alias}' is named like an edge of its dataset '{shadowed[alias]}'; "
                                 f"give it another alias")
        fields = _exposed(entry.fields, offered[0], kind="field", alias=alias, problems=self.problems)
        metrics = _exposed(entry.metrics, offered[1], kind="metric", alias=alias, problems=self.problems)
        self.members.append(ResolvedMember(alias=alias, dataset=dataset, entry=entry, fields=fields, metrics=metrics,
                                           to_one=to_one, base=base, parent=parent))

    def resolve_members(self) -> None:
        kind = self.definition.row_definition
        aliases: list[str] = [self.add_base()] if kind == "base" else []
        operands = self.relation_operands() if kind == "relation" else {}
        for entry in self.definition.members:
            if entry.name in aliases:
                self.problems.append(f"two members share the alias '{entry.name}'")
                continue
            aliases.append(entry.name)
            if kind == "relation":
                self.add_operand_member(entry, operands=operands)
            else:
                self.add_named_member(entry)
        for alias, dataset in operands.items():
            if alias not in aliases:
                self.add_member(CompositeMember(alias=alias), dataset=dataset, alias=alias, to_one=True)

    def add_base(self) -> str:
        """Adds the base member; returns its alias."""
        base = self.definition.base_member
        assert base is not None
        found = self.as_member(self.peer(base.dataset, what="the base"))
        alias = base.alias or base.dataset
        self.add_member(base, dataset=found, alias=alias, to_one=True, base=True)
        return alias

    def add_operand_member(self, entry: CompositeMember, *, operands: dict[str, SlayerDataset | None]) -> None:
        if entry.name not in operands:
            self.problems.append(f"member '{entry.name}' names no alias of the relation "
                                 f"({', '.join(operands) or 'none'})")
            return
        self.add_member(entry, dataset=operands[entry.name], alias=entry.name, to_one=True)

    def add_named_member(self, entry: CompositeMember) -> None:
        if entry.dataset is None:
            self.problems.append(f"member '{entry.name}' names no dataset")
            return
        found = self.as_member(self.peer(entry.dataset, what=f"member '{entry.name}'"))
        self.add_member(entry, dataset=found, alias=entry.name, to_one=self.member_to_one(entry, found))

    def relation_operands(self) -> dict[str, SlayerDataset | None]:
        relation = self.definition.relation
        out: dict[str, SlayerDataset | None] = {}
        steps = [(relation.dataset, relation.alias)] + [(j.dataset, j.alias) for j in relation.joins if j.dataset]
        for dataset, alias in steps:
            out[alias or dataset] = self.peer(dataset, what=f"the relation's alias '{alias or dataset}'")
        return out

    def member_to_one(self, entry: CompositeMember, dataset: SlayerDataset | None) -> bool | None:
        kind = self.definition.row_definition
        if kind == "shared":
            return True
        if kind == "key":
            bound = {v for v in entry.on.values() if isinstance(v, str)}
            return dataset is not None and any(set(k) <= bound for k in dataset.key_sets)
        if entry.cardinality is not None:
            return entry.cardinality in _TO_ONE
        bound = {v for v in entry.on.values() if isinstance(v, str)}
        if dataset is not None and any(set(k) <= bound for k in dataset.key_sets):
            return True
        return None

    # -- row definitions -----------------------------------------------------------------------------------------
    def check_key(self) -> None:
        parts = self.definition.key or []
        if not parts:
            self.problems.append("a key composite lists no key part")
        complete = [m.name for m in self.definition.members if m.complete]
        if len(complete) > 1:
            self.problems.append(f"more than one member is complete: {', '.join(repr(c) for c in complete)}")
        for entry in self.definition.members:
            self.check_key_member(entry, parts=parts)
        for part in parts:
            self.types[part] = self.bound_type(part)
            self.names.append(CompositeName(name=part, kind="key"))

    def check_key_member(self, entry: CompositeMember, *, parts: list[str]) -> None:
        for part in parts:
            if part not in entry.on:
                self.problems.append(f"member '{entry.name}' binds no key part '{part}'")
        member = self.member(entry.name)
        if member is None or member.dataset is None:
            return
        # A composite member's copy is its reading: its key is computed over the columns of its rows.
        columns = self.inner(member.dataset).columns if member.dataset.composite is not None else None
        for part, binding in entry.on.items():
            if part not in parts:
                self.problems.append(f"member '{entry.name}' binds '{part}', which is no key part")
            elif isinstance(binding, list):
                self.problems.append(f"member '{entry.name}' binds key part '{part}' to a list; bind it to one "
                                     "field or expression")
            else:
                self.binding_reads(entry.name, member.dataset, part=part, binding=binding, columns=columns)

    def check_shared(self) -> None:
        shared = self.definition.shared or []
        timed = [s.name for s in shared if s.time]
        if len(timed) > 1:
            self.problems.append(f"shared relationships {', '.join(repr(t) for t in timed)} are all time")
        for relationship in shared:
            target = self.shared_target(relationship)
            for entry in self.definition.members:
                if relationship.name in entry.on:
                    self.check_binding(entry, relationship, target)
            self.types[relationship.name] = self.shared_type(relationship, target)
            self.names.append(CompositeName(name=relationship.name, kind="shared", target=relationship.to))
        names = {s.name for s in shared}
        for entry in self.definition.members:
            for bound in entry.on:
                if bound not in names:
                    self.problems.append(f"member '{entry.name}' binds '{bound}', which is no shared relationship")

    def shared_target(self, relationship: SharedRelationship) -> SlayerDataset | None:
        """The dataset a shared relationship's ``to`` names, if any."""
        if relationship.to is None:
            return None
        target = self.peers.get(relationship.to)
        if target is None:
            self.problems.append(f"shared relationship '{relationship.name}': 'to' names no dataset "
                                 f"'{relationship.to}'")
        elif relationship.time:
            self.problems.append(f"shared relationship '{relationship.name}' is time and so a value, "
                                 f"not a relationship to '{relationship.to}'")
        return target

    def check_binding(self, entry: CompositeMember, relationship: SharedRelationship,
                      target: SlayerDataset | None) -> None:
        member = self.member(entry.name)
        dataset = member.dataset if member is not None else None
        if dataset is None:
            return
        binding = entry.on[relationship.name]
        if isinstance(binding, RelationshipBinding):
            self.check_edge_binding(alias=entry.name, dataset=dataset, relationship=relationship, binding=binding)
            return
        texts = binding if isinstance(binding, list) else [binding]
        for text in texts:
            self.binding_reads(entry.name, dataset, part=relationship.name, binding=text)
        if relationship.time:
            self.check_time_binding(alias=entry.name, dataset=dataset, relationship=relationship, texts=texts)
        elif target is not None:
            self.check_key_binding(alias=entry.name, dataset=dataset, relationship=relationship, target=target,
                                   texts=texts)

    def check_edge_binding(self, *, alias: str, dataset: SlayerDataset, relationship: SharedRelationship,
                           binding: RelationshipBinding) -> None:
        edge = next((r for r in dataset.relationships if (r.name or r.to) == binding.relationship), None)
        if edge is None or (relationship.to is not None and edge.to != relationship.to):
            self.problems.append(f"member '{alias}' binds '{relationship.name}' by relationship "
                                 f"'{binding.relationship}', which is no relationship of '{dataset.name}' to "
                                 f"'{relationship.to}'")

    def check_time_binding(self, *, alias: str, dataset: SlayerDataset, relationship: SharedRelationship,
                           texts: list[Any]) -> None:
        field = dataset.get_field(texts[0]) if len(texts) == 1 else None
        if field is None or not field.axis_candidate:
            bound = texts[0] if len(texts) == 1 else texts
            self.problems.append(f"member '{alias}' binds time '{relationship.name}' to '{bound}', "
                                 "which is no time field")

    def check_key_binding(self, *, alias: str, dataset: SlayerDataset, relationship: SharedRelationship,
                          target: SlayerDataset, texts: list[Any]) -> None:
        key = target_key(target)
        if len(texts) != len(key):
            self.problems.append(f"member '{alias}' binds '{relationship.name}' to {len(texts)} expression(s); "
                                 f"'{target.name}' has a primary key of {len(key)}: {key}")
            return
        for text, part in zip(texts, key):
            got = self.binding_type(dataset, text)
            want = self.field_type(target, part) if target.composite is None else self.composite_type(target, part)
            if got is not None and want is not None and _type_family(got) != _type_family(want):
                self.problems.append(f"member '{alias}' binds '{relationship.name}' to '{text}' ({got.value}); "
                                     f"'{target.name}.{part}' is {want.value}")

    def binding_reads(self, alias: str, dataset: SlayerDataset, *, part: str, binding: Any,
                      columns: list[str] | None = None) -> None:
        """``binding`` reads only fields of ``dataset``, and only ``columns`` when given."""
        if isinstance(binding, RelationshipBinding):
            self.problems.append(f"member '{alias}' binds key part '{part}' by relationship; bind it to a field")
            return
        for text in binding if isinstance(binding, list) else [binding]:
            try:
                paths = list(_paths(text))
            except Exception as exc:  # noqa: BLE001 — reported as the binding's problem
                self.problems.append(f"member '{alias}' binding '{part}' does not parse: {exc}")
                continue
            for path in paths:
                if len(path) == 1 and dataset.get_field(path[0]) is None:
                    self.problems.append(f"member '{alias}' binding '{part}' reads '{path[0]}', which is no field "
                                         f"of '{dataset.name}'")
                elif columns is not None and (len(path) != 1 or path[0] not in columns):
                    self.problems.append(f"member '{alias}' binding '{part}' reads '{'.'.join(path)}', which is no "
                                         f"column of composite '{dataset.name}''s rows ({', '.join(columns)})")

    def check_base(self) -> None:
        aliases = [m.alias for m in self.members]
        base = self.members[0] if self.members else None
        if base is not None and base.dataset is not None and not row_key(base.dataset):
            self.problems.append(f"base '{base.alias}' has no key no two of its rows share: a primary key, a grouping "
                                 "grain, or a unique key whose fields cannot be NULL")
        for entry in self.definition.members:
            self.check_base_member(entry, aliases=aliases)
        if self.check_tree():
            self.chain_cardinality()

    def check_base_member(self, entry: CompositeMember, *, aliases: list[str]) -> None:
        member = self.member(entry.name)
        parent_alias = entry.from_ or aliases[0]
        parent = self.member(parent_alias)
        if parent_alias not in aliases or parent_alias == entry.name:
            self.problems.append(f"member '{entry.name}': 'from' names no member '{parent_alias}'")
            return
        if (entry.type or "left") not in _JOIN_TYPES:
            self.problems.append(f"member '{entry.name}': join type '{entry.type}' is neither left nor inner")
        if not entry.on:
            self.problems.append(f"member '{entry.name}' joins on no field")
        for left, right in entry.on.items():
            self.check_join_pair(entry.name, parent=parent, parent_alias=parent_alias, member=member, left=left,
                                 right=right)
        if member is not None:
            self.members[self.members.index(member)] = member.model_copy(update={"parent": parent_alias})

    def check_join_pair(self, alias: str, *, parent: ResolvedMember | None, parent_alias: str,
                        member: ResolvedMember | None, left: str, right: Any) -> None:
        if not isinstance(right, str):
            self.problems.append(f"member '{alias}' joins '{left}' to no field")
            return
        for side, name, label in ((parent, left, parent_alias), (member, right, alias)):
            if side is not None and side.dataset is not None:
                self.check_on_side(alias=alias, dataset=side.dataset, name=name, label=label)

    def check_on_side(self, *, alias: str, dataset: SlayerDataset, name: str, label: str) -> None:
        """A join side names a field it has; a composite only a column of its rows."""
        field = dataset.get_field(name)
        if field is None:
            self.problems.append(f"member '{alias}' joins on '{name}', which '{label}' does not have")
        elif dataset.composite is not None and field.name not in (columns := self.inner(dataset).columns):
            self.problems.append(f"member '{alias}' joins on '{name}', which is no column of composite "
                                 f"'{label}''s rows ({', '.join(columns) or 'none'})")

    def check_tree(self) -> bool:
        """Whether the members' joins form a tree; each cycle is a problem."""
        parents = {m.alias: m.parent for m in self.members if not m.base}
        tree = True
        for alias in parents:
            seen, at = {alias}, parents.get(alias)
            while at is not None and at in parents:
                if at in seen:
                    self.problems.append(f"members '{alias}' and '{at}' join from each other")
                    tree = False
                    break
                seen.add(at)
                at = parents.get(at)
        return tree

    def chain_cardinality(self) -> None:
        """Each joined member to-one only when every join from the base to it is, whatever order they are listed in."""
        local = {m.alias: m for m in self.members}
        for i, member in enumerate(self.members):
            to_one, at = member.to_one, member.parent
            while at is not None and at in local and not local[at].base:
                to_one = _chained(to_one, local[at].to_one)
                at = local[at].parent
            self.members[i] = member.model_copy(update={"to_one": to_one})

    # -- names ---------------------------------------------------------------------------------------------------
    def add_flattened(self) -> None:
        for member in self.members:
            prefix = member.entry.prefix if isinstance(member.entry, CompositeMember) else _base_prefix(member.entry)
            if prefix is None:
                continue
            for name in member.fields:
                self.names.append(CompositeName(name=f"{prefix}{name}", kind="flat_field", member=member.alias,
                                                target=name))
                self.types[f"{prefix}{name}"] = self.member_type(member, name)
            for name in member.metrics:
                self.names.append(CompositeName(name=f"{prefix}{name}", kind="flat_metric", member=member.alias,
                                                target=name))
        for member in self.members:
            self.names.append(CompositeName(name=member.alias, kind="member"))
        for relationship in self.dataset.relationships:
            self.names.append(CompositeName(name=relationship.name or relationship.to, kind="relationship",
                                            target=relationship.to))

    def add_own(self) -> None:
        for field in self.dataset.fields:
            self.names.append(CompositeName(name=field.name, kind="field"))
        for metric in self.dataset.metrics:
            if metric.name:
                self.names.append(CompositeName(name=metric.name, kind="metric"))

    def check_collisions(self) -> None:
        givers: dict[str, list[str]] = {}
        for name in self.names:
            givers.setdefault(name.name, []).append(name.member or name.kind)
        for name, by in givers.items():
            if len(by) > 1:
                self.problems.append(f"name '{name}' is given more than once, by {', '.join(by)}")

    # -- expressions ---------------------------------------------------------------------------------------------
    def check_own(self) -> None:
        for field in self.dataset.fields:
            self.check_definition(field.expression if field.expression is not None else field.running_sql(None),
                                  label=f"field '{field.name}'", field=field)
        for metric in self.dataset.metrics:
            self.check_definition(metric.expression, label=f"metric '{metric.name}'", metric=True)
        for predicate in self.dataset.filters:
            self.check_filter(predicate)

    def check_definition(self, expression: Any, *, label: str, field: DatasetField | None = None,
                         metric: bool = False) -> None:
        if _dialect_specific(expression):
            self.problems.append(f"{label} carries a definition for one database's dialect; a composite's "
                                 "definitions are portable")
            return
        text = expression_text(expression)
        if text is None:
            return
        try:
            paths = list(_paths(text))
        except Exception as exc:  # noqa: BLE001 — reported as the definition's problem
            self.problems.append(f"{label} does not parse: {exc}")
            return
        read = [self.reached(path, label=label, metric=metric) for path in paths]
        if field is not None:
            self.check_home(field, [r for r in read if r is not None])
            if _declares_type(field):
                self.types[field.name] = field.datatype
            elif len(paths) == 1 and (reading := reference_reading(text)) is not None and reading.parts == paths[0]:
                self.types[field.name] = self.path_type(paths[0])

    def reached(self, path: tuple[str, ...], *, label: str, metric: bool = False) -> ResolvedMember | None:
        """The member ``path`` reads (``None``: a name of the composite itself); a path it does not reach is a
        problem."""
        parts = list(path)
        if parts[0] == self.dataset.name and len(parts) > 1 and self.member(parts[0]) is None:
            parts = parts[1:]
        head = parts[0]
        if len(parts) == 1:
            if self.name(head) is None and head != "*":
                self.problems.append(f"{label} reads '{head}', which the composite does not reach")
            return None
        member = self.member(head)
        if member is not None:
            self.check_member_path(member, parts=parts, label=label, metric=metric)
            return member
        name = self.name(head)
        if name is not None and name.kind == "shared" and name.target is not None:
            self.check_target_path(name.target, parts=parts, label=label)
            return None
        if name is not None and name.kind == "relationship":
            return None
        self.problems.append(f"{label} reads '{head}', which the composite does not reach")
        return None

    def check_member_path(self, member: ResolvedMember, *, parts: list[str], label: str, metric: bool) -> None:
        head, leaf = parts[0], parts[1]
        if len(parts) > 2:
            self.problems.append(f"{label} reads '{'.'.join(parts)}': '{leaf}' is past member '{head}', which "
                                 "the composite does not reach")
        elif leaf != "*" and leaf not in member.fields + (member.metrics if metric else []):
            self.problems.append(f"{label} reads '{head}.{leaf}', which member '{head}' does not expose")

    def check_target_path(self, target_name: str, *, parts: list[str], label: str) -> None:
        target = self.peers.get(target_name)
        if target is not None and len(parts) == 2 and parts[1] != "*" and target.get_field(parts[1]) is None:
            self.problems.append(f"{label} reads '{'.'.join(parts)}', which '{target_name}' does not have")

    def check_home(self, field: DatasetField, read: list[ResolvedMember]) -> None:
        many = list(dict.fromkeys(m.alias for m in read if m.to_one is not True))
        if len(many) > 1:
            self.problems.append(f"field '{field.name}' has no home dataset: it reads {', '.join(many)}, each "
                                 "not to-one from the composite")
            return
        for member in read:
            if member.to_one is False:
                self.problems.append(f"field '{field.name}' reads member '{member.alias}', which is to-many from "
                                     "the composite")
            elif member.to_one is None:
                self.warnings.append(
                    f"Derived field {field.name!r} on dataset {self.dataset.name!r} has a reference crossing an "
                    f"unproven relationship hop to {member.alias!r} (cardinality not declared to-one and no covering "
                    "unique key): aggregating it as a field of the composite fails at query time. Declare the "
                    "member's cardinality, or aggregate the member's field instead.")

    def check_filter(self, predicate: str) -> None:
        label = f"filter '{predicate}'"
        try:
            paths = list(_paths(predicate))
        except Exception as exc:  # noqa: BLE001 — reported as the filter's problem
            self.problems.append(f"{label} does not parse: {exc}")
            return
        kind = self.definition.row_definition
        for path in paths:
            member = self.reached(path, label=label)
            if member is None:
                if kind == "shared":
                    self.check_filter_field(path, label=label)
                continue
            if kind == "shared" or (kind == "key" and member.to_one is not True):
                self.problems.append(f"{label} reads member '{member.alias}', which not every row of the composite "
                                     "has")

    def check_filter_field(self, path: tuple[str, ...], *, label: str) -> None:
        """A shared composite's filter reads no own field that reads a member."""
        name = self.name(path[-1] if len(path) == 1 else "")
        if name is None or name.kind != "field":
            return
        field = next((f for f in self.dataset.fields if f.name == name.name), None)
        text = expression_text(field.expression) if field is not None else None
        if text is not None and any(self.member(p[0]) for p in _paths(text) if len(p) > 1):
            self.problems.append(f"{label} reads field '{name.name}', which not every row has")

    def check_bindings_portable(self) -> None:
        for entry in self.definition.members:
            for name, binding in entry.on.items():
                if _dialect_specific(binding):
                    self.problems.append(f"member '{entry.name}' binding '{name}' is dialect-specific")

    # -- types and keys ------------------------------------------------------------------------------------------
    def bound_type(self, part: str) -> DataType | None:
        for entry in self.definition.members:
            member = self.member(entry.name)
            binding = entry.on.get(part)
            if member is not None and member.dataset is not None and isinstance(binding, str):
                found = self.binding_type(member.dataset, binding)
                if found is not None:
                    return found
        return None

    def shared_type(self, relationship: SharedRelationship, target: SlayerDataset | None) -> DataType | None:
        key = target_key(target) if target is not None else []
        if target is not None and len(key) == 1:
            return self.field_type(target, key[0]) if target.composite is None else self.composite_type(target, key[0])
        return self.bound_type(relationship.name)

    def binding_type(self, dataset: SlayerDataset, text: str) -> DataType | None:
        field = dataset.get_field(text)
        return field.datatype if field is not None else None

    @staticmethod
    def field_type(dataset: SlayerDataset, name: str) -> DataType | None:
        field = dataset.get_field(name)
        return field.datatype if field is not None else None

    def composite_type(self, dataset: SlayerDataset, name: str) -> DataType | None:
        found = self.inner(dataset).field(name)
        return found.datatype if found is not None else None

    def member_type(self, member: ResolvedMember, name: str) -> DataType | None:
        if member.dataset is None:
            return None
        if member.dataset.composite is not None:
            found = self.inner(member.dataset).field(name)
            return found.datatype if found is not None else None
        return self.field_type(member.dataset, name)

    def path_type(self, path: tuple[str, ...]) -> DataType | None:
        if len(path) == 1:
            return self.types.get(path[0])
        member = self.member(path[0])
        if member is not None:
            return self.member_type(member, path[1])
        name = self.name(path[0])
        if name is not None and name.target is not None and (target := self.peers.get(name.target)) is not None:
            return self.field_type(target, path[1])
        return None

    def primary_key(self) -> list[str]:
        kind = self.definition.row_definition
        declared = list(self.dataset.primary_key)
        if kind == "key":
            if declared and declared != list(self.definition.key or []):
                self.problems.append(f"primary key {declared} is not the key parts {self.definition.key}")
            return list(self.definition.key or [])
        for key in [declared, *self.dataset.unique_keys]:
            if key and not self.determines(key):
                self.problems.append(f"key {key} is not determined by the composite's rows")
        return declared

    def determines(self, key: list[str]) -> bool:
        """Whether ``key`` names, for a ``base`` composite, a key of its base read as its own fields."""
        if self.definition.row_definition != "base":
            return False
        base = self.members[0]
        if base.dataset is None:
            return True
        read: list[str] = []
        for name in key:
            column = self.base_column(name, base=base)
            if column is None:
                return False
            read.append(column)
        return any(set(k) <= set(read) for k in base.dataset.key_sets)

    def base_column(self, name: str, *, base: ResolvedMember) -> str | None:
        """The base field the composite's name ``name`` reads as is, if it reads one."""
        found = self.name(name)
        if found is None:
            return None
        if found.kind == "flat_field" and found.member == base.alias:
            return found.target or name
        field = next((f for f in self.dataset.fields if f.name == name), None)
        text = expression_text(field.expression) if field is not None else None
        parts = text.strip().split(".") if text else []
        if len(parts) != 2 or parts[0] != base.alias:
            return None
        return parts[1]

    # -- relationships --------------------------------------------------------------------------------------------
    def row_fields(self) -> list[str]:
        """Each own field reading nothing but columns of the rows and, in a ``base`` composite, fields of its base: a
        column of the rows itself."""
        base = self.members[0] if self.definition.row_definition == "base" and self.members else None
        columns = set(_row_columns(self.names, base=base.alias if base is not None else None))
        pending = {f.name: expression_text(f.expression) for f in self.dataset.fields
                   if f.name not in columns and f.filter is None and not _dialect_specific(f.expression)}
        found: list[str] = []
        grew = True
        while grew:
            grew = False
            for name, text in list(pending.items()):
                if text is not None and self.reads_rows_only(text, columns=columns, base=base):
                    found.append(name)
                    columns.add(name)
                    del pending[name]
                    grew = True
        order = [f.name for f in self.dataset.fields]
        return sorted(found, key=order.index)

    def reads_rows_only(self, text: str, *, columns: set[str], base: ResolvedMember | None) -> bool:
        try:
            paths = list(_paths(text))
        except Exception:  # noqa: BLE001 — reported by ``check_definition``
            return False
        for path in paths:
            parts = path[1:] if path[0] == self.dataset.name and len(path) > 1 and self.member(path[0]) is None \
                else path
            if len(parts) == 1 and parts[0] in columns:
                continue
            if base is not None and len(parts) == 2 and parts[0] == base.alias and parts[1] in base.fields:
                continue
            return False
        return bool(paths)

    def check_relationships(self, *, row_fields: list[str]) -> None:
        """Each relationship declared on the composite targets a dataset, on its fields, from columns of its rows."""
        base = self.members[0].alias if self.definition.row_definition == "base" and self.members else None
        columns = [*_row_columns(self.names, base=base), *row_fields]
        for relationship in self.dataset.relationships:
            self.check_relationship(relationship, columns=columns)

    def check_relationship(self, relationship: DatasetRelationship, *, columns: list[str]) -> None:
        label = f"relationship '{relationship.name or relationship.to}'"
        for source in [s for s, _ in relationship.column_pairs if s not in columns]:
            self.problems.append(
                f"{label} keys on '{source}', which is no column of the composite's rows; key it on a key part, a "
                f"shared relationship, a field of a base composite's base or a field reading only those (the rows carry: "
                f"{', '.join(columns) or 'none'})")
        offered = self.target_columns(relationship.to, own=columns, label=label)
        for key in [k for _, k in relationship.column_pairs if offered is not None and k not in offered]:
            self.problems.append(f"{label} keys on '{key}', which '{relationship.to}' does not have "
                                 f"(it has: {', '.join(offered or []) or 'none'})")

    def target_columns(self, name: str, *, own: list[str], label: str) -> list[str] | None:
        """What a relationship may key on at dataset ``name``: a composite's row columns, else its fields; ``None``
        when that is not known here (no such dataset, reported, or a composite resolving this one)."""
        if name == self.dataset.name:
            return own
        target = self.peers.get(name)
        if target is None:
            self.problems.append(f"{label} names no dataset '{name}' of datasource '{self.dataset.data_source}'")
            return None
        if not is_composite(target):
            return [f.name for f in target.fields]
        if target.name in self.stack:
            return None
        return self.inner(target).columns

    # -- the whole -----------------------------------------------------------------------------------------------
    def run(self) -> Resolution:
        self.resolve_members()
        kind = self.definition.row_definition
        if kind == "key":
            self.check_key()
        elif kind == "shared":
            self.check_shared()
        elif kind == "base":
            self.check_base()
        self.check_bindings_portable()
        self.add_flattened()
        self.add_own()
        self.check_collisions()
        self.check_own()
        row_fields = self.row_fields()
        self.check_relationships(row_fields=row_fields)
        self.check_unheld_keys()
        primary = self.primary_key()
        return Resolution(dataset=self.dataset, members=self.members, names=self.names, fields=self.fields(),
                          metrics=self.metrics(), primary_key=primary, problems=list(dict.fromkeys(self.problems)),
                          warnings=list(dict.fromkeys(self.warnings)), row_fields=row_fields)

    def check_unheld_keys(self) -> None:
        """Ingestion sets enforced keys, and the reading reads no range keys: a composite declares none."""
        for key in ("enforced_keys", "enforced_not_null", "range_keys"):
            if getattr(self.dataset, key):
                self.problems.append(f"a composite takes no '{key}'")

    def member(self, alias: str) -> ResolvedMember | None:
        return next((m for m in self.members if m.alias == alias), None)

    def name(self, name: str) -> CompositeName | None:
        return next((n for n in self.names if n.name == name), None)

    def fields(self) -> list[DatasetField]:
        own = {f.name: f for f in self.dataset.fields}
        out: list[DatasetField] = []
        for name in self.names:
            if name.kind in ("key", "shared"):
                out.append(_typed(DatasetField(name="_c"), name=name.name, datatype=self.types.get(name.name),
                                  description=_shared_description(self.definition, name.name)))
            elif name.kind == "flat_field":
                member = self.member(name.member or "")
                source = _member_field(member, name.target or "", inner=self.inner)
                out.append(_typed(source or DatasetField(name="_c"), name=name.name,
                                  datatype=self.types.get(name.name)))
            elif name.kind == "field":
                field = own[name.name]
                out.append(field if _declares_type(field) else field.model_copy(
                    update={"datatype": self.types.get(name.name)}))
        return out

    def metrics(self) -> list[DatasetMetric]:
        out: list[DatasetMetric] = []
        for name in self.names:
            if name.kind == "metric":
                out.append(next(m for m in self.dataset.metrics if m.name == name.name))
            elif name.kind == "flat_metric":
                member = self.member(name.member or "")
                source = _member_metric(member, name.target or "", inner=self.inner)
                update: dict[str, Any] = {"name": name.name, "expression": f"AGG({name.member}.{name.target})"}
                out.append(source.model_copy(update=update) if source is not None else DatasetMetric(
                    name=name.name, expression=update["expression"]))
        return out


def _declares_type(field: DatasetField) -> bool:
    """Whether ``field`` states a datatype; the default, which storage does not keep, states none, and the field
    takes the type its definition evaluates to."""
    return field.datatype not in (None, DatasetField.model_fields["datatype"].default)


def _type_family(datatype: DataType) -> str:
    if datatype in (DataType.INTEGER, DataType.DECIMAL, DataType.FLOAT):
        return "number"
    return datatype.value


def _chained(own: bool | None, parent: bool | None) -> bool | None:
    if own is False or parent is False:
        return False
    if own is None or parent is None:
        return None
    return True


def _base_prefix(entry: Any) -> str | None:
    flatten = getattr(entry, "flatten", False)
    if isinstance(flatten, bool):
        return "" if flatten else None
    return flatten.prefix


def _shared_description(definition: CompositeDefinition, name: str) -> str | None:
    found = next((s for s in definition.shared or [] if s.name == name), None)
    return found.description if found is not None else None


def _typed(field: DatasetField, *, name: str, datatype: DataType | None, description: str | None = None) -> DatasetField:
    update: dict[str, Any] = {"name": name, "expression": None, "sql": None}
    if datatype is not None:
        update["datatype"] = datatype
    if description is not None:
        update["description"] = description
    return field.model_copy(update=update)


def _member_field(member: ResolvedMember | None, name: str, *,
                  inner: Callable[[SlayerDataset], Resolution]) -> DatasetField | None:
    if member is None or member.dataset is None:
        return None
    if member.dataset.composite is not None:
        return inner(member.dataset).field(name)
    return member.dataset.get_field(name)


def _member_metric(member: ResolvedMember | None, name: str, *,
                   inner: Callable[[SlayerDataset], Resolution]) -> DatasetMetric | None:
    if member is None or member.dataset is None:
        return None
    if member.dataset.composite is not None:
        return next((m for m in inner(member.dataset).metrics if m.name == name), None)
    return member.dataset.get_metric(name)


def resolve(dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset], stack: tuple[str, ...] = (),
            cache: dict[tuple[str, tuple[str, ...]], Resolution] | None = None) -> Resolution:
    """``dataset``, a composite, resolved against ``peers`` (its datasource's datasets, by name); ``cache`` holds the
    composite members resolved so far, by name and stack."""
    return _Resolver(dataset, peers=peers, stack=stack, cache={} if cache is None else cache).run()


def row_key(dataset: SlayerDataset) -> list[str]:
    """The fields telling ``dataset``'s rows apart: its primary key, else its grouping grain, else its first key no two
    rows share; else none."""
    if dataset.primary_key:
        return list(dataset.primary_key)
    return grain_key(dataset) or list(next(iter(dataset.cell_keys), []))


def grain_key(dataset: SlayerDataset) -> list[str]:
    """A query-backed dataset's key derived from its last stage, NULL one value: its grouping, when it is the single
    key; else, when that stage does not group, the first key it derives; none otherwise."""
    last = dataset.source_queries[-1] if dataset.source_queries else None
    if not isinstance(last, SlayerQuery):
        return []
    if last.distinct_dimension_values is False:
        return list(dataset.unique_keys[0]) if dataset.unique_keys and not dataset.primary_key else []
    if not (last.dimensions or last.time_dimensions):
        return []
    keys = dataset.key_sets
    return list(keys[0]) if len(keys) == 1 else []


def nullable_key(dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset],
                 seen: tuple[str, ...] = ()) -> set[str]:
    """The fields of ``dataset``'s row key that may hold NULL as one value: a grouped dataset's grain; a ``base``
    composite's key fields flattening such a field of its base; none otherwise."""
    if dataset.composite is None:
        return set(grain_key(dataset))
    if dataset.composite.row_definition != "base" or dataset.name in seen:
        return set()
    resolution = resolve(peers.get(dataset.name, dataset), peers=peers)
    base = resolution.members[0] if resolution.members else None
    if base is None or base.dataset is None:
        return set()
    inner = nullable_key(peers.get(base.dataset.name, base.dataset), peers=peers, seen=(*seen, dataset.name))
    targets = {n.name: n.target for n in resolution.base_columns}
    return {k for k in row_key(dataset) if targets.get(k) in inner}


def target_key(dataset: SlayerDataset) -> list[str]:
    """The key a relationship onto ``dataset`` names: a key composite's key parts, else its primary key."""
    if dataset.composite is not None and dataset.composite.key:
        return list(dataset.composite.key)
    return list(dataset.primary_key)


def datasets_read(dataset: SlayerDataset) -> list[str]:
    """The datasets a composite names: those its rows read, and its shared targets."""
    definition = dataset.composite
    if definition is None:
        return []
    return list(dict.fromkeys([*row_inputs(dataset), *(s.to for s in definition.shared or [] if s.to)]))


def row_inputs(dataset: SlayerDataset) -> list[str]:
    """The datasets a composite's rows read: its members, its base and its relation's operands; a shared target is
    only an edge onward."""
    definition = dataset.composite
    if definition is None:
        return []
    out: list[str] = []
    base = definition.base_member
    if base is not None:
        out.append(base.dataset)
    if definition.relation is not None:
        relation = definition.relation
        out += [relation.dataset, *(j.dataset for j in relation.joins if j.dataset)]
    out += [m.dataset for m in definition.members if m.dataset]
    return list(dict.fromkeys(out))


def members_first(datasets: Sequence[SlayerDataset]) -> list[SlayerDataset]:
    """``datasets`` in order, each composite after the datasets of the batch it reads: a batch is judged on the state
    it leaves."""
    pending = list(datasets)
    unplaced = {(d.data_source, d.name) for d in pending}
    out: list[SlayerDataset] = []
    while pending:
        ready = next((d for d in pending if not {(d.data_source, n) for n in datasets_read(d) if n != d.name} & unplaced),
                     pending[0])
        pending.remove(ready)
        unplaced.discard((ready.data_source, ready.name))
        out.append(ready)
    return out


def as_table(dataset: SlayerDataset, *, peers: Mapping[str, SlayerDataset]) -> SlayerDataset:
    """A composite as a table lists it: :func:`table_of` its resolution."""
    return table_of(resolve(dataset, peers=peers))


def table_of(resolution: Resolution) -> SlayerDataset:
    """A resolved composite as a table lists it: its own names as fields and metrics, its keys, the relationships
    declared on it alone."""
    return resolution.dataset.model_copy(update={"fields": resolution.fields, "metrics": resolution.metrics,
                                                 "primary_key": resolution.primary_key})


def table_paths(resolution: Resolution) -> list[str]:
    """The path heads a composite read as a table reaches past its own names: its members, and its shared
    relationships that lead to a dataset."""
    return [*(m.alias for m in resolution.members),
            *(s.name for s in resolution.definition.shared or [] if s.to is not None)]


def member_fields(resolution: Resolution) -> list[str]:
    """Each field a composite's members expose, as ``<member>.<field>``."""
    return [f"{m.alias}.{f}" for m in resolution.members for f in m.fields]


def as_tables(datasets: Sequence[SlayerDataset]) -> list[SlayerDataset]:
    """``datasets``, each composite :func:`as_table`."""
    peers = {d.name: d for d in datasets}
    return [as_table(d, peers=peers) if d.composite is not None else d for d in datasets]


def _boundary(*, resolution: Resolution, member: ResolvedMember, key: str, taken: Iterable[str]) -> SlayerDataset:
    """``member`` as its composite exposes it: only its exposed names, and no edge onward; reached by ``key``, named
    clear of ``taken``."""
    assert member.dataset is not None
    source = member.dataset
    fields = [f.model_copy(update={"expression": None, "sql": None, "filter": None})
              for f in source.fields if f.name in member.fields]
    return SlayerDataset.model_validate({
        "name": copy_name(composite=resolution.dataset.name, alias=member.alias, taken=taken), "source": source.name,
        "data_source": resolution.dataset.data_source, "hidden": True,
        "primary_key": [key] if member.to_one else [], "fields": [_named_field(key), *fields],
        "metrics": [m for m in source.metrics if m.name in member.metrics]}).as_private_reading()


def _named_field(name: str) -> DatasetField:
    return DatasetField(name="_k").model_copy(update={"name": name})


def declared_names(resolution: Resolution) -> set[str]:
    """Every name a read through ``resolution``'s composite can meet: its names, and its members' fields, metrics and
    relationships."""
    out = {n.name for n in resolution.names} | {r.name or r.to for r in resolution.dataset.relationships}
    for member in resolution.members:
        out.add(member.alias)
        if member.dataset is not None:
            out |= {f.name for f in member.dataset.fields} | {m.name for m in member.dataset.metrics if m.name}
            out |= {r.name or r.to for r in member.dataset.relationships}
    return out


def as_routed_tables(datasets: Sequence[SlayerDataset]) -> list[SlayerDataset]:
    """``datasets`` for route finding: each composite :func:`as_table`, with an edge to each member's boundary table,
    so a path reaches what a member exposes and nothing past it."""
    peers = {d.name: d for d in datasets}
    taken = set(peers)
    out: list[SlayerDataset] = []
    for dataset in datasets:
        if dataset.composite is None:
            out.append(dataset)
            continue
        resolution = resolve(dataset, peers=peers)
        table = table_of(resolution)
        members = [m for m in resolution.members if m.dataset is not None]
        key = mint(base="boundary", taken=declared_names(resolution))
        boundaries: list[SlayerDataset] = []
        for m in members:
            boundaries.append(_boundary(resolution=resolution, member=m, key=key, taken=taken))
            taken.add(boundaries[-1].name)
        edges = [DatasetRelationship(
            name=m.alias, to=b.name, from_columns=[key], to_columns=[key],
            cardinality=RelationshipCardinality.MANY_TO_ONE if m.to_one else RelationshipCardinality.ONE_TO_MANY)
            for m, b in zip(members, boundaries)]
        out += [table.model_copy(update={"fields": [*table.fields, _named_field(key)] if edges else table.fields,
                                         "relationships": [*table.relationships, *edges]}), *boundaries]
    return out
