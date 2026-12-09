"""``derived_by`` rules read: each entry a row rule, an aggregate rule, a derived-concept rule, or a typed reason it is
not evaluated (``ontologies/concept-queries``). Pure: no mapping, no data."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.errors import ConceptQueryReason
from slayer.core.keys import SCALAR_SPECS, SCALAR_SPELLING_REGISTRY
from slayer.core.syntax import (
    AggCall, Arith, BoolOp, Cmp, DottedRef, FormulaAggregate, FormulaCall, FormulaExists, FormulaFact, FormulaWhere,
    Literal as LiteralNode, Ref, ScalarCall, TupleLit, UnaryOp, read_formula, walk_parsed,
)
from slayer.ontology.members import Member, Place, concept_named, identifier_paths, member, value_kind
from slayer.ontology.names import identifier_key
from slayer.ontology.ontology import Ontology, Relationship

RuleForm = Literal["row", "aggregate", "concept"]
_R = ConceptQueryReason
_COMPARISONS = frozenset({"==", "!=", "<", "<=", ">", ">="})


class CompiledRule(BaseModel):
    """An evaluated rule as a stage over ``population``'s objects: its ``dimensions`` (the derived tuple's columns, in
    role order) and an aggregate rule's ``metric`` (its last column), under ``condition``; trees read concepts."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    population: str
    dimensions: list[Any]
    metric: Any = None
    condition: list[Any] = []


class RuleReading(BaseModel):
    """One ``derived_by`` entry read: ``form`` when evaluated, else ``reason`` (with ``detail`` naming its subject)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    concept: str
    relationship: str | None = None
    entry: str
    form: RuleForm | None = None
    reason: ConceptQueryReason | None = None
    detail: str | None = None
    rule: CompiledRule | None = Field(default=None, exclude=True)
    #: The labels of every member the entry reads.
    reads: list[str] = Field(default=[], exclude=True)

    @property
    def member(self) -> str:
        """``Concept.relationship``, or the concept for a concept's own rule."""
        return f"{self.concept}.{self.relationship}" if self.relationship else self.concept

    @property
    def evaluated(self) -> bool:
        return self.reason is None


class _Unread(Exception):
    def __init__(self, reason: ConceptQueryReason, detail: str | None = None) -> None:
        super().__init__(reason.value)
        self.reason = reason
        self.detail = detail


class _Var(BaseModel):
    """A variable of a rule: its concept, and the role it plays (``None``: the anchor or a supertype)."""

    concept: str
    role: int | None = None


def member_label(ontology: Ontology, found: Member) -> str:
    return found.relationship.label


def derived(ontology: Ontology, label: str) -> bool:
    """Whether member ``label`` (``Concept.relationship`` or a concept) is derived by rules."""
    concept, _, name = label.partition(".")
    if not name:
        return bool(ontology.derived_by.get(concept))
    found = ontology.relationships.get(concept, {}).get(name)
    return found is not None and bool(found.derived_by)


def _conjuncts(tree: Any) -> list[Any]:
    if isinstance(tree, BoolOp) and tree.op == "and":
        return [c for o in tree.operands for c in _conjuncts(o)]
    return [tree]


def _null_test(tree: Any) -> Cmp:
    return Cmp(op="is not", left=tree, right=LiteralNode(value=None))


def _known_function(name: str, argc: int) -> bool:
    spec = SCALAR_SPECS.get(name.lower())
    if spec is not None:
        return spec.ossie_admits(argc)
    spelling = SCALAR_SPELLING_REGISTRY.get(name.lower())
    return spelling is not None and argc in spelling.ossie_arg_counts


class _Entry:
    """One entry classified: ``head`` names the variable its paths start from."""

    def __init__(self, ontology: Ontology, variables: dict[str, _Var], *, head: str) -> None:
        self.ontology = ontology
        self.variables = variables
        self.head = head
        self.bound: dict[str, Any] = {}
        self.kinds: dict[str, str | None] = {}

    def var(self, name: str, *, quoted: bool = False) -> _Var | None:
        return self.variables.get(identifier_key(name, quoted=quoted))

    def foreign(self, name: str) -> _Unread:
        """Why a path head that is no variable of the rule is refused."""
        if concept_named(self.ontology, name) is not None or self.ontology.declares(name):
            return _Unread(_R.OUTSIDE_SUBSET, f"a path from {name!r}, which is not the rule's variable")
        return _Unread(_R.DATASET_FIELD, name)

    def path(self, parts: list[tuple[str, bool]], *, existence: bool) -> tuple[DottedRef, Member | None, Place | None]:
        """A path from the head variable, walked; ``existence``: read only as an existence test."""
        name, quoted = parts[0]
        found = self.var(name, quoted=quoted)
        if found is None:
            raise self.foreign(name)
        if identifier_key(name, quoted=quoted) != self.head:
            raise _Unread(_R.OUTSIDE_SUBSET, f"a path from {name!r}, which is not the variable the rule reads from")
        place: Place | None = Place(concept=found.concept)
        last: Member | None = None
        for i, (segment, segment_quoted) in enumerate(parts[1:], start=1):
            if place is None:
                raise _Unread(_R.UNKNOWN_NAME, segment)
            last = member(self.ontology, place, segment, quoted=segment_quoted)
            if last is None:
                raise _Unread(_R.UNKNOWN_NAME, segment)
            if not last.functional and not (existence and i == len(parts) - 1):
                raise _Unread(_R.NOT_FUNCTIONAL, last.relationship.label)
            place = last.reaches
        return DottedRef(parts=(found.concept, *(p for p, _ in parts[1:]))), last, place

    def leaves(self, tree: DottedRef, concept: str) -> list[Any]:
        return [DottedRef(parts=(*tree.parts, *rest)) for rest in identifier_paths(self.ontology, concept)]

    # -- values ------------------------------------------------------------------------------------------------
    def value(self, node: Any) -> tuple[Any, str | None]:
        """A formula expression as a Mode B tree over concept references, and the kind of value it holds."""
        if isinstance(node, LiteralNode):
            return node, _literal_kind(node.value)
        if isinstance(node, Arith):
            return Arith(op=node.op, left=self.value(node.left)[0], right=self.value(node.right)[0]), "numeric"
        if isinstance(node, UnaryOp) and node.op == "-":
            return UnaryOp(op="-", operand=self.value(node.operand)[0]), "numeric"
        if isinstance(node, Ref):
            return self.named(node)
        if isinstance(node, DottedRef):
            return self.read(node)
        if isinstance(node, FormulaCall):
            return self.call(node), None
        if isinstance(node, (Cmp, BoolOp, UnaryOp, FormulaExists)):
            return self.condition(node), "boolean"
        if isinstance(node, (FormulaAggregate, FormulaWhere)):
            raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate inside a larger expression")
        raise _Unread(_R.OUTSIDE_SUBSET, type(node).__name__)

    def named(self, node: Ref) -> tuple[Any, str | None]:
        key = identifier_key(node.name, quoted=node.quoted)
        if key in self.bound:
            return self.bound[key], self.kinds.get(key)
        found = self.variables.get(key)
        if found is not None:
            raise _Unread(_R.OUTSIDE_SUBSET, f"{node.name!r} read as a value where it is not bound")
        raise _Unread(_R.UNKNOWN_NAME, node.name)

    def read(self, node: DottedRef) -> tuple[Any, str | None]:
        tree, last, place = self.path([(p, node.quoted_at(i)) for i, p in enumerate(node.parts)], existence=False)
        if last is None or place is not None:
            raise _Unread(_R.OUTSIDE_SUBSET, f"{'.'.join(node.parts)} reads an entity where a value is read")
        if last.kind == "unary":
            return tree, "boolean"
        return tree, value_kind(self.ontology, last.target)

    def call(self, node: FormulaCall) -> Any:
        if concept_named(self.ontology, node.name) is not None:
            raise _Unread(_R.OUTSIDE_SUBSET, f"the concept {node.name!r} applied to expressions")
        if not _known_function(node.name, len(node.args)):
            raise _Unread(_R.UNKNOWN_NAME, node.name)
        return ScalarCall(name=node.name.lower(), args=tuple(self.value(a)[0] for a in node.args))

    # -- conditions --------------------------------------------------------------------------------------------
    def condition(self, node: Any) -> Any:
        """A formula condition as a Mode B boolean tree over concept references."""
        if isinstance(node, BoolOp):
            return BoolOp(op=node.op, operands=tuple(self.condition(o) for o in node.operands))
        if isinstance(node, UnaryOp) and node.op == "not":
            return UnaryOp(op="not", operand=self.condition(node.operand))
        if isinstance(node, Cmp):
            return self.comparison(node)
        if isinstance(node, FormulaExists):
            return self.exists(node.formula)
        if isinstance(node, DottedRef):
            return self.exists(node)
        if isinstance(node, FormulaFact):
            return self.fact(node)
        if isinstance(node, LiteralNode) and isinstance(node.value, bool):
            return node
        if isinstance(node, Ref):
            tree, kind = self.named(node)
            if kind != "boolean":
                raise _Unread(_R.TYPE_MISMATCH, node.name)
            return tree
        if isinstance(node, (FormulaAggregate, FormulaWhere)):
            raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate inside a condition")
        raise _Unread(_R.OUTSIDE_SUBSET, type(node).__name__)

    def comparison(self, node: Cmp) -> Any:
        if node.op in ("in", "not in") and isinstance(node.right, TupleLit):
            return Cmp(op=node.op, left=self.value(node.left)[0], right=node.right)
        if node.op not in _COMPARISONS:
            raise _Unread(_R.OUTSIDE_SUBSET, node.op)
        left, left_kind = self.value(node.left)
        right, right_kind = self.value(node.right)
        if left_kind is not None and right_kind is not None and left_kind != right_kind:
            raise _Unread(_R.TYPE_MISMATCH, f"{left_kind} compared with {right_kind}")
        return Cmp(op=node.op, left=left, right=right)

    def exists(self, node: Any) -> Any:
        if not isinstance(node, DottedRef):
            if isinstance(node, FormulaFact):
                return self.fact(node)
            raise _Unread(_R.OUTSIDE_SUBSET, "EXISTS over a formula that is not a path")
        tree, last, place = self.path([(p, node.quoted_at(i)) for i, p in enumerate(node.parts)], existence=True)
        if last is None:
            raise _Unread(_R.OUTSIDE_SUBSET, f"{node.parts[0]!r} read as a condition")
        if last.kind == "unary":
            return tree
        if place is not None and place.link is None:
            return _null_test(self.leaves(tree, place.concept)[0])
        if place is not None:
            raise _Unread(_R.OUTSIDE_SUBSET, "an existence test of a relationship of arity three or more")
        return _null_test(tree)

    def fact(self, node: FormulaFact) -> Any:
        """A fact as a condition: its argument equal to the value its path reads."""
        steps = node.steps
        if any(s.args is not None for s in steps[:-1]) or len(steps[-1].args or ()) != 1:
            raise _Unread(_R.OUTSIDE_SUBSET, "a fact that is not a binary relationship's")
        tree, last, place = self.fact_path(node)
        argument, kind = self.value((steps[-1].args or ())[0])
        if place is not None:
            raise _Unread(_R.OUTSIDE_SUBSET, "a fact comparing an entity")
        target_kind = value_kind(self.ontology, last.target if last else None)
        if kind is not None and target_kind is not None and kind != target_kind:
            raise _Unread(_R.TYPE_MISMATCH, steps[-1].name)
        return Cmp(op="==", left=tree, right=argument)

    def fact_path(self, node: FormulaFact) -> tuple[DottedRef, Member | None, Place | None]:
        """The path a fact's relationship reads (its arguments checked against its roles)."""
        parts = [(s.name, s.quoted) for s in node.steps]
        tree, last, place = self.path(parts, existence=False)
        if last is not None and last.kind not in ("value", "entity"):
            raise _Unread(_R.TYPE_MISMATCH, node.steps[-1].name)
        self.check_arguments(node, last)
        return tree, last, place

    def check_arguments(self, node: FormulaFact, last: Member | None) -> None:
        argument = (node.steps[-1].args or (None,))[0]
        if last is None or last.target is None or not isinstance(argument, Ref):
            return
        found = self.var(argument.name, quoted=argument.quoted)
        if found is not None and not self.ontology.related(found.concept, last.target):
            raise _Unread(_R.TYPE_MISMATCH, node.steps[-1].name)


def _literal_kind(value: Any) -> str | None:
    if isinstance(value, bool):
        return "boolean"
    if value is None:
        return None
    return "string" if isinstance(value, str) else "numeric"


def _boolean(node: Any) -> bool:
    return isinstance(node, (Cmp, BoolOp, FormulaExists, FormulaFact)) or (
        isinstance(node, UnaryOp) and node.op == "not") or (isinstance(node, LiteralNode)
                                                            and isinstance(node.value, bool))


# --------------------------------------------------------------------------- #
# Relationship rules
# --------------------------------------------------------------------------- #
def _role_variables(relationship: Relationship) -> dict[str, _Var]:
    names = relationship.effective_names
    concepts = [relationship.concept, *relationship.roles]
    return {identifier_key(n): _Var(concept=c, role=i) for i, (n, c) in enumerate(zip(names, concepts))}


def _role_of(node: Any, variables: dict[str, _Var]) -> int | None:
    if isinstance(node, Ref):
        found = variables.get(identifier_key(node.name, quoted=node.quoted))
        return found.role if found is not None else None
    return None


def _aggregate_of(tree: Any, *, last: int, variables: dict[str, _Var]) -> FormulaAggregate | None:
    if isinstance(tree, FormulaAggregate):
        return tree
    if isinstance(tree, Cmp) and tree.op == "==":
        for side, other in ((tree.left, tree.right), (tree.right, tree.left)):
            if isinstance(other, FormulaAggregate) and _role_of(side, variables) == last:
                return other
    return None


def _relationship_rule(ontology: Ontology, relationship: Relationship, tree: Any) -> tuple[RuleForm, CompiledRule]:
    variables = _role_variables(relationship)
    last = relationship.arity - 1
    aggregate = _aggregate_of(tree, last=last, variables=variables) if last else None
    if aggregate is not None:
        return "aggregate", _aggregate_rule(ontology, relationship, aggregate, variables=variables)
    if any(isinstance(n, FormulaAggregate) for n in walk_parsed(tree)):
        raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate inside a larger expression")
    return "row", _row_rule(ontology, relationship, tree, variables=variables)


def _row_rule(ontology: Ontology, relationship: Relationship, tree: Any, *, variables: dict[str, _Var]) -> CompiledRule:
    subject = identifier_key(relationship.effective_names[0])
    entry = _Entry(ontology, variables, head=subject)
    roles: dict[int, Any] = {}
    places: dict[int, Place] = {}
    pending: list[Any] = []
    conjuncts = _conjuncts(tree)
    last = relationship.arity - 1
    if last and not _boolean(tree) and not isinstance(tree, (Ref, DottedRef)) or last and isinstance(tree, DottedRef) \
            and _reads_value(entry, tree):
        conjuncts = [Cmp(op="==", left=Ref(name=relationship.effective_names[last]), right=tree)]
    for conjunct in conjuncts:
        bound = _binding(entry, conjunct, variables=variables, relationship=relationship)
        if bound is None:
            pending.append(conjunct)
            continue
        role, value, place = bound
        if role is None:
            continue
        roles[role] = value
        if place is not None:
            places[role] = place
    condition = [entry.condition(c) for c in pending]
    missing = [relationship.effective_names[i] for i in range(1, relationship.arity) if i not in roles]
    if missing:
        raise _Unread(_R.OUTSIDE_SUBSET, f"the role {missing[0]!r} is not bound")
    dimensions = entry.leaves(DottedRef(parts=(relationship.concept,)), relationship.concept)
    for i in range(1, relationship.arity):
        if i in places:
            leaves = entry.leaves(roles[i], places[i].concept)
            dimensions += leaves
            condition += [_null_test(leaf) for leaf in leaves]
        else:
            dimensions.append(roles[i])
            condition.append(_null_test(roles[i]))
    return CompiledRule(population=relationship.concept, dimensions=dimensions, condition=condition)


def _reads_value(entry: _Entry, tree: DottedRef) -> bool:
    try:
        _, last, place = entry.path([(p, tree.quoted_at(i)) for i, p in enumerate(tree.parts)], existence=True)
    except _Unread:
        return False
    return last is not None and place is None and last.kind != "unary"


def _binding(entry: _Entry, conjunct: Any, *, variables: dict[str, _Var],
             relationship: Relationship) -> tuple[int | None, Any, Place | None] | None:
    """``(role, tree, place reached)`` when ``conjunct`` binds a further role (``role`` ``None``: a local variable);
    ``None`` when it is a condition."""
    if isinstance(conjunct, FormulaFact):
        argument = (conjunct.steps[-1].args or (None,))[0]
        role = _role_of(argument, variables)
        if role and identifier_key(argument.name) not in entry.bound and len(conjunct.steps[-1].args or ()) == 1:
            tree, last, place = entry.fact_path(conjunct)
            return _bind(entry, role, tree, relationship=relationship, last=last, place=place, name=argument.name)
        return None
    if not (isinstance(conjunct, Cmp) and conjunct.op == "=="):
        return None
    for side, other in ((conjunct.left, conjunct.right), (conjunct.right, conjunct.left)):
        role = _role_of(side, variables)
        if role and identifier_key(side.name) not in entry.bound:
            if isinstance(other, DottedRef):
                tree, last, place = entry.path([(p, other.quoted_at(i)) for i, p in enumerate(other.parts)],
                                               existence=False)
                return _bind(entry, role, tree, relationship=relationship, last=last, place=place, name=side.name)
            value, kind = entry.value(other)
            _check_kind(entry, relationship.roles[role - 1], kind, name=side.name)
            entry.bound[identifier_key(side.name)] = value
            entry.kinds[identifier_key(side.name)] = kind
            return role, value, None
    for side, other in ((conjunct.left, conjunct.right), (conjunct.right, conjunct.left)):
        if isinstance(side, Ref) and _free(entry, side):
            value, kind = entry.value(other)
            entry.bound[identifier_key(side.name, quoted=side.quoted)] = value
            entry.kinds[identifier_key(side.name, quoted=side.quoted)] = kind
            return None, value, None
    return None


def _free(entry: _Entry, node: Ref) -> bool:
    """A name a rule may bind as a local variable: no variable, concept or bound name."""
    key = identifier_key(node.name, quoted=node.quoted)
    return key not in entry.variables and key not in entry.bound and not entry.ontology.declares(node.name) \
        and concept_named(entry.ontology, node.name) is None


def _check_kind(entry: _Entry, concept: str, kind: str | None, *, name: str) -> None:
    wanted = value_kind(entry.ontology, concept) if entry.ontology.is_value(concept) else None
    if entry.ontology.is_entity(concept):
        raise _Unread(_R.TYPE_MISMATCH, f"the entity role {name!r} bound to a value")
    if wanted is not None and kind is not None and wanted != kind:
        raise _Unread(_R.TYPE_MISMATCH, name)


def _bind(entry: _Entry, role: int, tree: DottedRef, *, relationship: Relationship, last: Member | None,
          place: Place | None, name: str) -> tuple[int, Any, Place | None]:
    concept = relationship.roles[role - 1]
    if place is not None:
        if place.link is not None or not entry.ontology.related(place.concept, concept):
            raise _Unread(_R.TYPE_MISMATCH, name)
    else:
        kind = "boolean" if last is not None and last.kind == "unary" else value_kind(
            entry.ontology, last.target if last else None)
        _check_kind(entry, concept, kind, name=name)
    entry.bound[identifier_key(name)] = tree
    return role, tree, place


def _aggregate_rule(ontology: Ontology, relationship: Relationship, aggregate: FormulaAggregate, *,
                    variables: dict[str, _Var]) -> CompiledRule:
    last = relationship.arity - 1
    grouped = [_role_of(g, variables) for g in aggregate.group_by]
    if sorted(r for r in grouped if r is not None) != list(range(last)) or len(grouped) != last:
        raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate not grouped by exactly the other roles")
    if len(aggregate.values) != 1:
        raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate of several values")
    anchor = _anchor(ontology, aggregate, variables=variables)
    scope = {**{k: v for k, v in variables.items() if v.role is not None and v.role != last},
             identifier_key(anchor): _Var(concept=anchor)}
    entry = _Entry(ontology, scope, head=identifier_key(anchor))
    bindings: dict[int, tuple[DottedRef, Place]] = {}
    condition: list[Any] = []
    for conjunct in _conjuncts(aggregate.where) if aggregate.where is not None else []:
        bound = _group_binding(entry, conjunct, variables=variables, last=last)
        if bound is None:
            condition.append(entry.condition(conjunct))
            continue
        role, tree, place = bound
        if role in bindings:
            raise _Unread(_R.OUTSIDE_SUBSET, "a grouped role bound twice")
        if not ontology.related(place.concept, ([relationship.concept, *relationship.roles])[role]):
            raise _Unread(_R.TYPE_MISMATCH, relationship.effective_names[role])
        bindings[role] = (tree, place)
    if sorted(bindings) != list(range(last)):
        raise _Unread(_R.OUTSIDE_SUBSET, "a grouped role the aggregate does not bind")
    value = aggregate.values[0]
    method = aggregate.method.lower()
    if isinstance(value, Ref) and identifier_key(value.name, quoted=value.quoted) == identifier_key(anchor):
        if method != "count":
            raise _Unread(_R.OUTSIDE_SUBSET, f"{aggregate.method} of objects")
        source: Any = DottedRef(parts=(anchor, "*"))
    else:
        source, kind = entry.value(value)
        if method in ("sum", "avg") and kind not in (None, "numeric"):
            raise _Unread(_R.TYPE_MISMATCH, f"{aggregate.method} of a {kind} value")
    dimensions: list[Any] = []
    for role in range(last):
        tree, place = bindings[role]
        leaves = entry.leaves(tree, place.concept)
        dimensions += leaves
        condition += [_null_test(leaf) for leaf in leaves]
    return CompiledRule(population=anchor, dimensions=dimensions, metric=AggCall(source=source, agg=method),
                        condition=condition)


def _anchor(ontology: Ontology, aggregate: FormulaAggregate, *, variables: dict[str, _Var]) -> str:
    """The one further variable every path of the aggregate starts from, as a concept."""
    heads: set[str] = set()
    names: dict[str, str] = {}
    for node in walk_parsed((aggregate.values, aggregate.where)):
        head = None
        if isinstance(node, DottedRef):
            head, quoted = node.parts[0], node.quoted_at(0)
        elif isinstance(node, FormulaFact):
            head, quoted = node.steps[0].name, node.steps[0].quoted
        elif isinstance(node, Ref) and identifier_key(node.name, quoted=node.quoted) not in variables:
            head, quoted = node.name, node.quoted
        if head is not None and identifier_key(head, quoted=quoted) not in variables:
            heads.add(identifier_key(head, quoted=quoted))
            names[identifier_key(head, quoted=quoted)] = head
    if len(heads) != 1:
        raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate not over one further variable")
    name = names[next(iter(heads))]
    concept = concept_named(ontology, name)
    if concept is None:
        if ontology.declares(name):
            raise _Unread(_R.OUTSIDE_SUBSET, f"an aggregate over the value type {name!r}")
        raise _Unread(_R.DATASET_FIELD, name)
    return concept


def _group_binding(entry: _Entry, conjunct: Any, *, variables: dict[str, _Var],
                   last: int) -> tuple[int, DottedRef, Place] | None:
    if isinstance(conjunct, FormulaFact):
        argument = (conjunct.steps[-1].args or (None,))[0]
        role = _role_of(argument, variables)
        if role is None or role == last or len(conjunct.steps[-1].args or ()) != 1:
            return None
        tree, _, place = entry.path([(s.name, s.quoted) for s in conjunct.steps], existence=False)
        return (role, tree, place) if place is not None and place.link is None else None
    if isinstance(conjunct, Cmp) and conjunct.op == "==":
        for side, other in ((conjunct.left, conjunct.right), (conjunct.right, conjunct.left)):
            role = _role_of(side, variables)
            if role is not None and role != last and isinstance(other, DottedRef):
                tree, _, place = entry.path([(p, other.quoted_at(i)) for i, p in enumerate(other.parts)],
                                            existence=False)
                if place is None or place.link is not None:
                    raise _Unread(_R.TYPE_MISMATCH, side.name)
                return role, tree, place
    return None


# --------------------------------------------------------------------------- #
# Concept rules
# --------------------------------------------------------------------------- #
def _concept_rule(ontology: Ontology, concept: str, tree: Any) -> CompiledRule:
    supertypes = [s for s in ontology.ancestors(concept) if s != concept and ontology.is_entity(s)]
    heads = {identifier_key(h) for h in _heads(tree)}
    chosen = [s for s in supertypes if identifier_key(s) in heads]
    if len(chosen) != 1:
        raise _Unread(_R.OUTSIDE_SUBSET, "a condition not on one supertype of the concept")
    supertype = chosen[0]
    if not _boolean(tree) and not isinstance(tree, DottedRef):
        raise _Unread(_R.OUTSIDE_SUBSET, "a concept rule that is not a condition")
    entry = _Entry(ontology, {identifier_key(supertype): _Var(concept=supertype)}, head=identifier_key(supertype))
    condition = [entry.condition(c) for c in _conjuncts(tree)]
    return CompiledRule(population=supertype, condition=condition,
                        dimensions=entry.leaves(DottedRef(parts=(supertype,)), supertype))


def _heads(tree: Any) -> Iterator[str]:
    for node in walk_parsed(tree):
        if isinstance(node, DottedRef):
            yield node.parts[0]
        elif isinstance(node, FormulaFact):
            yield node.steps[0].name


# --------------------------------------------------------------------------- #
# Reading every entry
# --------------------------------------------------------------------------- #
def _reads(ontology: Ontology, tree: Any, *, variables: dict[str, _Var]) -> list[str]:
    """Every member a parsed entry reads, as far as its paths walk (heads typed by role, concept or supertype)."""
    out: dict[str, None] = {}
    for node in walk_parsed(tree):
        if isinstance(node, DottedRef):
            parts = [(p, node.quoted_at(i)) for i, p in enumerate(node.parts)]
        elif isinstance(node, FormulaFact):
            parts = [(s.name, s.quoted) for s in node.steps]
        else:
            continue
        head = variables.get(identifier_key(parts[0][0], quoted=parts[0][1]))
        concept = head.concept if head is not None else concept_named(ontology, parts[0][0], quoted=parts[0][1])
        place: Place | None = Place(concept=concept) if concept is not None else None
        for segment, quoted in parts[1:]:
            found = member(ontology, place, segment, quoted=quoted) if place is not None else None
            if found is None:
                break
            out.setdefault(found.relationship.label)
            place = found.reaches
            if place is not None and place.link is None:
                out.setdefault(place.concept)
    return list(out)


def _local(ontology: Ontology, *, concept: str, relationship: Relationship | None,
           entry: str) -> RuleReading:
    reading = RuleReading(concept=concept, relationship=relationship.name if relationship else None, entry=entry)
    try:
        tree = read_formula(entry)
    except ValueError as problem:
        return reading.model_copy(update={"reason": _R.UNPARSEABLE, "detail": str(problem)})
    variables = _role_variables(relationship) if relationship is not None else {
        identifier_key(s): _Var(concept=s) for s in ontology.ancestors(concept) if s != concept}
    reads = _reads(ontology, tree, variables=variables)
    if relationship is None:
        reads = [*(s for s in ontology.ancestors(concept) if s != concept and derived(ontology, s)), *reads]
    try:
        form, rule = ("concept", _concept_rule(ontology, concept, tree)) if relationship is None else \
            _relationship_rule(ontology, relationship, tree)
    except _Unread as problem:
        return reading.model_copy(update={"reason": problem.reason, "detail": problem.detail, "reads": reads})
    return reading.model_copy(update={"form": form, "rule": rule, "reads": reads})


def _entries(ontology: Ontology) -> Iterator[tuple[str, Relationship | None, str]]:
    for concept in ontology.kinds:
        for entry in ontology.derived_by.get(concept, []):
            yield concept, None, entry
        for relationship in ontology.relationships.get(concept, {}).values():
            for entry in relationship.derived_by:
                yield concept, relationship, entry


def _recursive(ontology: Ontology, readings: list[RuleReading]) -> set[str]:
    """The derived members on a dependency cycle."""
    edges: dict[str, set[str]] = {}
    for r in readings:
        edges.setdefault(r.member, set()).update(m for m in r.reads if derived(ontology, m))
    out: set[str] = set()
    for start in edges:
        seen: set[str] = set()
        pending = list(edges[start])
        while pending:
            current = pending.pop()
            if current == start:
                out.add(start)
                break
            if current not in seen:
                seen.add(current)
                pending.extend(edges.get(current, ()))
    return out


def read_rules(ontology: Ontology) -> list[RuleReading]:
    """One reading per ``derived_by`` entry of ``ontology``, in document order."""
    readings = [_local(ontology, concept=c, relationship=r, entry=e) for c, r, e in _entries(ontology)]
    cyclic = _recursive(ontology, readings)
    readings = [r.model_copy(update={"form": None, "rule": None, "reason": _R.RECURSIVE, "detail": r.member})
                if r.member in cyclic and r.reason is not _R.UNPARSEABLE else r for r in readings]
    settled = (_R.UNPARSEABLE, _R.RECURSIVE, _R.UNEVALUATED_DEPENDENCY)
    changed = True
    while changed:
        changed = False
        failing = {r.member for r in readings if not r.evaluated}
        for i, r in enumerate(readings):
            dependency = next((m for m in r.reads if m in failing and m != r.member), None)
            if r.reason not in settled and dependency is not None:
                readings[i] = r.model_copy(update={"form": None, "rule": None, "reason": _R.UNEVALUATED_DEPENDENCY,
                                                   "detail": dependency})
                changed = True
    return readings


def member_rules(readings: list[RuleReading]) -> dict[str, list[RuleReading]]:
    """``readings`` by member label."""
    out: dict[str, list[RuleReading]] = {}
    for r in readings:
        out.setdefault(r.member, []).append(r)
    return out
