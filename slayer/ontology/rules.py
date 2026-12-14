"""``derived_by`` rules read: each entry a row rule, an aggregate rule, a derived-concept rule, or a typed reason it is
not evaluated (``ontologies/concept-queries``). Pure: no mapping, no data."""

from __future__ import annotations

from collections.abc import Iterator
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from slayer.core.errors import ConceptQueryError, ConceptQueryReason
from slayer.core.keys import SCALAR_SPECS, SCALAR_SPELLING_REGISTRY
from slayer.core.syntax import (
    AggCall, Arith, BoolOp, Cmp, DottedRef, FormulaAggregate, FormulaCall, FormulaExists, FormulaFact, FormulaWhere,
    Literal as LiteralNode, Ref, ScalarCall, TupleLit, UnaryOp, read_formula, walk_parsed,
)
from slayer.ontology.members import (
    Member, Place, concept_named, identifier_paths, member, relationship_named, value_kind,
)
from slayer.ontology.names import named, names_match
from slayer.ontology.ontology import Ontology, Relationship

RuleForm = Literal["row", "aggregate", "concept"]
_R = ConceptQueryReason
_COMPARISONS = frozenset({"==", "!=", "<", "<=", ">", ">="})
_NOT_A_CONDITION = "a rule that is not a condition"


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


def _all(trees: list[Any]) -> Any:
    return trees[0] if len(trees) == 1 else BoolOp(op="and", operands=tuple(trees))


def _guarded(atom: Any, *operands: Any) -> Any:
    """``atom`` two-valued: false wherever an operand has no value."""
    if any(_no_value(o) for o in operands):
        return LiteralNode(value=False)
    guards: list[Any] = []
    for operand in operands:
        guard = _null_test(operand)
        if not _constant(operand) and not _condition(operand) and guard not in guards:
            guards.append(guard)
    return _all([*guards, atom])


def _no_value(tree: Any) -> bool:
    """A ``NULL`` literal, negated or not."""
    if isinstance(tree, UnaryOp) and tree.op == "-":
        return _no_value(tree.operand)
    return isinstance(tree, LiteralNode) and tree.value is None


def _constant(tree: Any) -> bool:
    if isinstance(tree, UnaryOp) and tree.op == "-":
        return _constant(tree.operand)
    return isinstance(tree, (LiteralNode, TupleLit))


def _condition(tree: Any) -> bool:
    """A compiled tree that is already a two-valued condition."""
    return isinstance(tree, (Cmp, BoolOp)) or (isinstance(tree, UnaryOp) and tree.op == "not")


def _at(read: tuple[DottedRef, Place]) -> tuple[DottedRef, str]:
    return read[0], read[1].concept


def _known_function(name: str, argc: int) -> bool:
    spec = SCALAR_SPECS.get(name.lower())
    if spec is not None:
        return spec.ossie_admits(argc)
    spelling = SCALAR_SPELLING_REGISTRY.get(name.lower())
    return spelling is not None and argc in spelling.ossie_arg_counts


class _Entry:
    """One entry classified: ``head`` names the variable its paths start from. Variables and bound names are keyed by
    their declared spelling; references resolve to them by ``names_match``."""

    def __init__(self, ontology: Ontology, variables: dict[str, _Var], *, head: str) -> None:
        self.ontology = ontology
        self.variables = variables
        self.head = head
        self.bound: dict[str, Any] = {}
        self.kinds: dict[str, str | None] = {}
        #: The objects each name bound to an entity path reaches.
        self.places: dict[str, Place] = {}

    def var(self, name: str, *, quoted: bool = False) -> _Var | None:
        declared = named(self.variables, name, quoted=quoted)
        return self.variables[declared] if declared is not None else None

    def bind(self, declared: str, tree: Any, *, place: Place | None = None, kind: str | None = None) -> None:
        self.bound[declared] = tree
        self.kinds[declared] = kind
        if place is not None and place.link is None:
            self.places[declared] = place

    def foreign(self, name: str) -> _Unread:
        """Why a path head that is no variable of the rule is refused."""
        if concept_named(self.ontology, name) is not None or self.ontology.declares(name):
            return _Unread(_R.OUTSIDE_SUBSET, f"a path from {name!r}, which is not the rule's variable")
        return _Unread(_R.DATASET_FIELD, name)

    def path(self, parts: list[tuple[str, bool]], *, existence: bool) -> tuple[DottedRef, Member | None, Place | None]:
        """A path from the head variable or a name bound to an entity path, walked; ``existence``: read only as an
        existence test."""
        name, quoted = parts[0]
        start: tuple[str, ...]
        if (bound := named(self.places, name, quoted=quoted)) is not None:
            start, place = tuple(self.bound[bound].parts), self.places[bound]
        else:
            declared = named(self.variables, name, quoted=quoted)
            if declared is None:
                raise self.foreign(name)
            if declared != self.head:
                raise _Unread(_R.OUTSIDE_SUBSET, f"a path from {name!r}, which is not the variable the rule reads from")
            found = self.variables[declared]
            start, place = (found.concept,), Place(concept=found.concept)
        tree, last, reached = self.walk(place, parts[1:], existence=existence)
        return DottedRef(parts=(*start, *tree)), last, reached

    def walk(self, start: Place, parts: list[tuple[str, bool]], *,
             existence: bool) -> tuple[tuple[str, ...], Member | None, Place | None]:
        """The segments ``parts`` walked from ``start``: the names walked, the last member and the place reached."""
        place: Place | None = start
        last: Member | None = None
        for i, (segment, segment_quoted) in enumerate(parts, start=1):
            if place is None:
                raise _Unread(_R.UNKNOWN_NAME, segment)
            last = member(self.ontology, place, segment, quoted=segment_quoted)
            if last is None:
                raise _Unread(_R.UNKNOWN_NAME, segment)
            if not last.functional and not (existence and i == len(parts)):
                raise _Unread(_R.NOT_FUNCTIONAL, last.relationship.label)
            place = last.reaches
        return tuple(p for p, _ in parts), last, place

    def entity(self, node: Any) -> tuple[DottedRef, Place] | None:
        """``node``'s path and the objects it reaches, when it reads an entity: the head variable, a name bound to an
        entity path, or a path reaching objects."""
        if isinstance(node, Ref):
            if (bound := named(self.places, node.name, quoted=node.quoted)) is not None:
                return self.bound[bound], self.places[bound]
            declared = named(self.variables, node.name, quoted=node.quoted)
            if declared is not None and declared == self.head \
                    and named(self.bound, node.name, quoted=node.quoted) is None:
                found = self.variables[declared]
                return DottedRef(parts=(found.concept,)), Place(concept=found.concept)
            return None
        if isinstance(node, DottedRef):
            tree, _, place = self.path([(p, node.quoted_at(i)) for i, p in enumerate(node.parts)], existence=False)
            return (tree, place) if place is not None and place.link is None else None
        return None

    def same_objects(self, op: str, left: tuple[DottedRef, Place] | None, right: tuple[DottedRef, Place] | None,
                     *, name: str) -> Any:
        """Two entity reads compared (``==`` or ``!=``): equal when every identifying value is."""
        if left is None or right is None or not self.ontology.related(left[1].concept, right[1].concept):
            raise _Unread(_R.TYPE_MISMATCH, f"{name}: an entity compared with a value or an unrelated entity")
        lefts, rights = self.leaves(*_at(left)), self.leaves(*_at(right))
        if len(lefts) != len(rights):
            raise _Unread(_R.TYPE_MISMATCH, f"{name}: entities identified differently")
        equal = _all([Cmp(op="==", left=a, right=b) for a, b in zip(lefts, rights)])
        return _guarded(equal if op == "==" else UnaryOp(op="not", operand=equal), *lefts, *rights)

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
        if (bound := named(self.bound, node.name, quoted=node.quoted)) is not None:
            return self.bound[bound], self.kinds.get(bound)
        if self.var(node.name, quoted=node.quoted) is not None:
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
            return self.membership(node)
        if node.op not in _COMPARISONS:
            raise _Unread(_R.OUTSIDE_SUBSET, node.op)
        objects = self.entity(node.left), self.entity(node.right)
        if _no_value(node.left) or _no_value(node.right):
            return self.with_no_value(node, objects)
        if objects != (None, None):
            if node.op not in ("==", "!="):
                raise _Unread(_R.OUTSIDE_SUBSET, f"entities compared with {node.op}")
            return self.same_objects(node.op, *objects, name=node.op)
        left, left_kind = self.value(node.left)
        right, right_kind = self.value(node.right)
        if left_kind is not None and right_kind is not None and left_kind != right_kind:
            raise _Unread(_R.TYPE_MISMATCH, f"{left_kind} compared with {right_kind}")
        return _guarded(Cmp(op=node.op, left=left, right=right), left, right)

    def membership(self, node: Cmp) -> Any:
        """``IN`` / ``NOT IN`` over a list; a ``NULL`` member matches nothing."""
        left, kind = self.value(node.left)
        members: list[Any] = []
        for element in node.right.elements:
            if _no_value(element):
                continue
            value, member_kind = self.value(element)
            if kind is not None and member_kind is not None and kind != member_kind:
                raise _Unread(_R.TYPE_MISMATCH, f"{kind} compared with {member_kind}")
            members.append(value)
        if not members:
            return _guarded(LiteralNode(value=node.op != "in"), left)
        return _guarded(Cmp(op=node.op, left=left, right=TupleLit(elements=tuple(members))), left)

    def with_no_value(self, node: Cmp, objects: tuple[Any, Any]) -> Any:
        """A comparison with ``NULL``: false, once its other side reads."""
        for side, read in zip((node.left, node.right), objects):
            if read is None and not _no_value(side):
                self.value(side)
        return LiteralNode(value=False)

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
            return self.link_exists(tree, place)
        return _null_test(tree)

    def link_exists(self, tree: DottedRef, place: Place) -> Any:
        """A link of arity three or more exists where its first further role does (links hold no ``NULL``)."""
        assert place.link is not None
        role = place.link.effective_names[1]
        found = member(self.ontology, place, role, quoted=True)
        assert found is not None
        read = DottedRef(parts=(*tree.parts, role))
        reached = found.reaches
        return _null_test(self.leaves(read, reached.concept)[0] if reached is not None else read)

    def fact(self, node: FormulaFact) -> Any:
        """A fact as a condition: its argument equal to the value its path reads."""
        steps = node.steps
        arguments = steps[-1].args
        if arguments is None or len(arguments) != 1:
            raise _Unread(_R.OUTSIDE_SUBSET, "a fact that is not a binary relationship's")
        tree, last, place = self.fact_path(node)
        if place is not None:
            if place.link is not None:
                raise _Unread(_R.OUTSIDE_SUBSET, "a fact of a relationship of arity three or more")
            if _no_value(arguments[0]):
                return LiteralNode(value=False)
            return self.same_objects("==", (tree, place), self.entity(arguments[0]), name=steps[-1].name)
        argument, kind = self.value(arguments[0])
        target_kind = value_kind(self.ontology, last.target if last else None)
        if kind is not None and target_kind is not None and kind != target_kind:
            raise _Unread(_R.TYPE_MISMATCH, steps[-1].name)
        return _guarded(Cmp(op="==", left=tree, right=argument), tree, argument)

    def fact_path(self, node: FormulaFact) -> tuple[DottedRef, Member | None, Place | None]:
        """The path a fact's relationship reads (its arguments checked against its roles)."""
        if any(s.args is not None for s in node.steps[:-1]):
            raise _Unread(_R.OUTSIDE_SUBSET, "a fact that is not a binary relationship's")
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
    return {n: _Var(concept=c, role=i) for i, (n, c) in enumerate(zip(names, concepts))}


def _declared(node: Any, variables: dict[str, _Var]) -> str | None:
    """The declared variable a bare name refers to."""
    return named(variables, node.name, quoted=node.quoted) if isinstance(node, Ref) else None


def _role_of(node: Any, variables: dict[str, _Var]) -> int | None:
    declared = _declared(node, variables)
    return variables[declared].role if declared is not None else None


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
    entry = _Entry(ontology, variables, head=relationship.effective_names[0])
    roles: dict[int, Any] = {}
    places: dict[int, Place] = {}
    pending: list[Any] = []
    for conjunct in _row_conjuncts(entry, tree, relationship=relationship):
        bound = _binding(entry, conjunct, variables=variables, relationship=relationship)
        if bound is None:
            pending.append(conjunct)
        elif bound[0] is not None:
            roles[bound[0]] = bound[1]
            if bound[2] is not None:
                places[bound[0]] = bound[2]
    condition = [entry.condition(c) for c in pending]
    missing = [relationship.effective_names[i] for i in range(1, relationship.arity) if i not in roles]
    if missing:
        raise _Unread(_R.OUTSIDE_SUBSET, f"the role {missing[0]!r} is not bound")
    dimensions = entry.leaves(DottedRef(parts=(relationship.concept,)), relationship.concept)
    for i in range(1, relationship.arity):
        columns = entry.leaves(roles[i], places[i].concept) if i in places else [roles[i]]
        dimensions += columns
        condition += [_null_test(column) for column in columns]
    return CompiledRule(population=relationship.concept, dimensions=dimensions, condition=condition)


def _row_conjuncts(entry: _Entry, tree: Any, *, relationship: Relationship) -> list[Any]:
    """A row rule's conjuncts; an entry that is a value binds the last role to itself."""
    last = relationship.arity - 1
    valued = isinstance(tree, DottedRef) and _reads_value(entry, tree) or not (
        _boolean(tree) or isinstance(tree, (Ref, DottedRef)))
    if last and valued:
        return [Cmp(op="==", left=Ref(name=relationship.effective_names[last]), right=tree)]
    return _conjuncts(tree)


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
        return _fact_binding(entry, conjunct, variables=variables, relationship=relationship)
    if not (isinstance(conjunct, Cmp) and conjunct.op == "=="):
        return None
    sides = ((conjunct.left, conjunct.right), (conjunct.right, conjunct.left))
    for side, other in sides:
        declared = _declared(side, variables)
        role = variables[declared].role if declared is not None else None
        if declared is not None and role and declared not in entry.bound:
            return _role_binding(entry, role, declared, other, relationship=relationship)
    for side, other in sides:
        if isinstance(side, Ref) and _free(entry, side):
            value, kind = entry.value(other)
            entry.bind(side.name, value, kind=kind)
            return None, value, None
    return None


def _fact_binding(entry: _Entry, conjunct: FormulaFact, *, variables: dict[str, _Var],
                  relationship: Relationship) -> tuple[int, Any, Place | None] | None:
    """A fact ``path(Role)`` binding an unbound further role."""
    arguments = conjunct.steps[-1].args or ()
    declared = _declared(arguments[0], variables) if len(arguments) == 1 else None
    role = variables[declared].role if declared is not None else None
    if declared is None or not role or declared in entry.bound:
        return None
    tree, last, place = entry.fact_path(conjunct)
    return _bind(entry, role, tree, relationship=relationship, last=last, place=place, name=declared)


def _role_binding(entry: _Entry, role: int, name: str, other: Any, *,
                  relationship: Relationship) -> tuple[int, Any, Place | None]:
    """``Role == other``."""
    if isinstance(other, DottedRef):
        tree, last, place = entry.path([(p, other.quoted_at(i)) for i, p in enumerate(other.parts)], existence=False)
        return _bind(entry, role, tree, relationship=relationship, last=last, place=place, name=name)
    value, kind = entry.value(other)
    _check_kind(entry, relationship.roles[role - 1], kind, name=name)
    entry.bind(name, value, kind=kind)
    return role, value, None


def _free(entry: _Entry, node: Ref) -> bool:
    """A name a rule may bind as a local variable: no variable, concept or bound name."""
    return named([*entry.variables, *entry.bound], node.name, quoted=node.quoted) is None \
        and not entry.ontology.declares(node.name) and concept_named(entry.ontology, node.name) is None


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
    elif last is not None and last.kind == "unary":
        _check_kind(entry, concept, "boolean", name=name)
    else:
        _check_kind(entry, concept, value_kind(entry.ontology, last.target if last else None), name=name)
    entry.bind(name, tree, place=place)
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
             anchor: _Var(concept=anchor)}
    entry = _Entry(ontology, scope, head=anchor)
    bindings, condition = _group_bindings(entry, aggregate, relationship=relationship, variables=variables)
    dimensions: list[Any] = []
    for role in range(last):
        tree, place = bindings[role]
        leaves = entry.leaves(tree, place.concept)
        dimensions += leaves
        condition += [_null_test(leaf) for leaf in leaves]
    metric, kind = _aggregated(entry, aggregate, anchor=anchor)
    _check_kind(entry, relationship.roles[-1], kind, name=relationship.effective_names[last])
    return CompiledRule(population=anchor, dimensions=dimensions, condition=condition, metric=metric)


def _group_bindings(entry: _Entry, aggregate: FormulaAggregate, *, relationship: Relationship,
                    variables: dict[str, _Var]) -> tuple[dict[int, tuple[DottedRef, Place]], list[Any]]:
    """Each grouped role's path from the anchor, and the rest of the aggregate's ``WHERE`` as a condition."""
    last = relationship.arity - 1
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
        if not entry.ontology.related(place.concept, ([relationship.concept, *relationship.roles])[role]):
            raise _Unread(_R.TYPE_MISMATCH, relationship.effective_names[role])
        bindings[role] = (tree, place)
    if sorted(bindings) != list(range(last)):
        raise _Unread(_R.OUTSIDE_SUBSET, "a grouped role the aggregate does not bind")
    return bindings, condition


def _aggregated(entry: _Entry, aggregate: FormulaAggregate, *, anchor: str) -> tuple[AggCall, str | None]:
    """The aggregate's value (``COUNT`` of the anchor's objects, else of its one value) and the kind it holds."""
    value = aggregate.values[0]
    method = aggregate.method.lower()
    if isinstance(value, Ref) and names_match(anchor, value.name, quoted=value.quoted):
        if method != "count":
            raise _Unread(_R.OUTSIDE_SUBSET, f"{aggregate.method} of objects")
        return AggCall(source=DottedRef(parts=(anchor, "*")), agg=method), "numeric"
    source, kind = entry.value(value)
    if method in ("sum", "avg") and kind not in (None, "numeric"):
        raise _Unread(_R.TYPE_MISMATCH, f"{aggregate.method} of a {kind} value")
    return AggCall(source=source, agg=method), "numeric" if method in ("count", "sum", "avg") else kind


def _anchor(ontology: Ontology, aggregate: FormulaAggregate, *, variables: dict[str, _Var]) -> str:
    """The one further variable every path of the aggregate starts from, as a concept."""
    heads = [h for h in map(_head_of, walk_parsed((aggregate.values, aggregate.where)))
             if h is not None and named(variables, h[0], quoted=h[1]) is None]
    if not heads:
        raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate not over one further variable")
    concepts = {concept_named(ontology, n, quoted=q) for n, q in heads}
    if len(concepts) != 1 or (None in concepts and not all(names_match(heads[0][0], n, quoted=q) for n, q in heads)):
        raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate not over one further variable")
    concept = next(iter(concepts))
    if concept is not None:
        return concept
    name = heads[0][0]
    if ontology.declares(name):
        raise _Unread(_R.OUTSIDE_SUBSET, f"an aggregate over the value type {name!r}")
    raise _Unread(_R.DATASET_FIELD, name)


def _head_of(node: Any) -> tuple[str, bool] | None:
    """The variable a path, a fact or a bare name starts from, and whether it was quoted."""
    if isinstance(node, DottedRef):
        return node.parts[0], node.quoted_at(0)
    if isinstance(node, FormulaFact):
        return node.steps[0].name, node.steps[0].quoted
    if isinstance(node, Ref):
        return node.name, node.quoted
    return None


def _group_binding(entry: _Entry, conjunct: Any, *, variables: dict[str, _Var],
                   last: int) -> tuple[int, DottedRef, Place] | None:
    """``(role, path, place)`` when ``conjunct`` binds a grouped role to a path from the anchor."""
    if isinstance(conjunct, FormulaFact):
        return _grouped_fact(entry, conjunct, variables=variables, last=last)
    if not (isinstance(conjunct, Cmp) and conjunct.op == "=="):
        return None
    for side, other in ((conjunct.left, conjunct.right), (conjunct.right, conjunct.left)):
        role = _role_of(side, variables)
        if role is not None and role != last and isinstance(other, DottedRef):
            return _grouped_path(entry, role, side.name, other)
    return None


def _grouped_fact(entry: _Entry, conjunct: FormulaFact, *, variables: dict[str, _Var],
                  last: int) -> tuple[int, DottedRef, Place] | None:
    """A fact ``path(g)`` binding grouped role ``g``."""
    arguments = conjunct.steps[-1].args or ()
    role = _role_of(arguments[0], variables) if len(arguments) == 1 else None
    if role is None or role == last:
        return None
    tree, _, place = entry.fact_path(conjunct)
    return (role, tree, place) if place is not None and place.link is None else None


def _grouped_path(entry: _Entry, role: int, name: str, path: DottedRef) -> tuple[int, DottedRef, Place]:
    tree, _, place = entry.path([(p, path.quoted_at(i)) for i, p in enumerate(path.parts)], existence=False)
    if place is None or place.link is not None:
        raise _Unread(_R.TYPE_MISMATCH, name)
    return role, tree, place


# --------------------------------------------------------------------------- #
# Concept rules
# --------------------------------------------------------------------------- #
def _concept_rule(ontology: Ontology, concept: str, tree: Any) -> CompiledRule:
    supertypes = [s for s in ontology.ancestors(concept) if s != concept and ontology.is_entity(s)]
    heads = list(_heads(tree))
    chosen = [s for s in supertypes if any(names_match(s, n, quoted=q) for n, q in heads)]
    if len(chosen) != 1:
        raise _Unread(_R.OUTSIDE_SUBSET, "a condition not on one supertype of the concept")
    supertype = chosen[0]
    if not _boolean(tree) and not isinstance(tree, DottedRef):
        raise _Unread(_R.OUTSIDE_SUBSET, "a concept rule that is not a condition")
    entry = _Entry(ontology, {supertype: _Var(concept=supertype)}, head=supertype)
    condition = [entry.condition(c) for c in _conjuncts(tree)]
    return CompiledRule(population=supertype, condition=condition,
                        dimensions=entry.leaves(DottedRef(parts=(supertype,)), supertype))


def _heads(tree: Any) -> Iterator[tuple[str, bool]]:
    """Every name a path or a fact of ``tree`` starts from, and whether it was quoted."""
    for node in walk_parsed(tree):
        if isinstance(node, (DottedRef, FormulaFact)):
            head = _head_of(node)
            assert head is not None
            yield head


def _named_heads(tree: Any) -> Iterator[tuple[str, bool]]:
    """Every name a path, a fact or a bare reference of ``tree`` starts from, and whether it was quoted."""
    for node in walk_parsed(tree):
        head = _head_of(node)
        if head is not None:
            yield head


def _no_aggregate(tree: Any) -> None:
    if any(isinstance(n, FormulaAggregate) for n in walk_parsed(tree)):
        raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate in a rule on one object")


# --------------------------------------------------------------------------- #
# requires entries
# --------------------------------------------------------------------------- #
RequiresLevel = Literal["document", "entity", "value", "relationship"]


class RequiresCheck(BaseModel):
    """A ``requires`` entry compiled: ``condition`` holds for every object of ``population`` within ``scope``
    (identified by ``keys``); at document level it reads each of ``aggregates`` (one row each) as ``a<i>``; at value
    level it reads ``variable`` as the value. Trees read concepts."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    condition: Any
    population: str | None = None
    keys: list[Any] = []
    scope: list[Any] = []
    aggregates: list[CompiledRule] = []
    variable: str | None = None


class RequiresRule(BaseModel):
    """One ``requires`` entry read at its ``level``: a required link, a compiled ``check``, or ``reason`` (with
    ``detail``) it is not checked."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    level: RequiresLevel
    concept: str | None = None
    relationship: str | None = None
    entry: str
    required_link: bool = False
    reason: ConceptQueryReason | None = None
    detail: str | None = None
    check: RequiresCheck | None = Field(default=None, exclude=True)

    @property
    def member(self) -> str:
        """``Concept.relationship``, the concept, or ``""`` at document level."""
        return f"{self.concept}.{self.relationship}" if self.relationship else self.concept or ""

    @property
    def evaluated(self) -> bool:
        return self.reason is None


def link_requirement(ontology: Ontology, concept: str, tree: Any) -> Relationship | None:
    """The relationship an entity's single-path ``requires`` entry demands a link through; ``None`` otherwise."""
    if not ontology.is_entity(concept) or not isinstance(tree, DottedRef) or len(tree.parts) != 2:
        return None
    head = named(ontology.ancestors(concept), tree.parts[0], quoted=tree.quoted_at(0))
    found = relationship_named(ontology, head, tree.parts[1], quoted=tree.quoted_at(1)) if head is not None else None
    return found if found is not None and found.arity <= 2 else None


class _Document(_Entry):
    """A document-level formula: each aggregate (``EXISTS`` read as a count) a one-row stage, read as ``a<i>``."""

    def __init__(self, ontology: Ontology) -> None:
        super().__init__(ontology, {}, head="")
        self.aggregates: list[CompiledRule] = []

    def value(self, node: Any) -> tuple[Any, str | None]:
        if isinstance(node, FormulaAggregate):
            return self.aggregate(node)
        return super().value(node)

    def condition(self, node: Any) -> Any:
        if isinstance(node, FormulaExists):
            anchor = _anchor(self.ontology, FormulaAggregate(method="COUNT", values=(), where=node.formula),
                             variables={})
            count, _ = self.aggregate(FormulaAggregate(method="COUNT", values=(Ref(name=anchor),), where=node.formula))
            return Cmp(op=">", left=count, right=LiteralNode(value=Decimal(0)))
        return super().condition(node)

    def aggregate(self, node: FormulaAggregate) -> tuple[Ref, str | None]:
        if node.group_by:
            raise _Unread(_R.OUTSIDE_SUBSET, "a grouped aggregate in a document rule")
        if len(node.values) != 1:
            raise _Unread(_R.OUTSIDE_SUBSET, "an aggregate of several values")
        anchor = _anchor(self.ontology, node, variables={})
        inner = _Entry(self.ontology, {anchor: _Var(concept=anchor)}, head=anchor)
        condition = [inner.condition(c) for c in _conjuncts(node.where)] if node.where is not None else []
        metric, kind = _aggregated(inner, node, anchor=anchor)
        self.aggregates.append(CompiledRule(population=anchor, dimensions=[], metric=metric, condition=condition))
        return Ref(name=f"a{len(self.aggregates) - 1}"), kind


def _document_check(ontology: Ontology, tree: Any) -> RequiresCheck:
    if not _boolean(tree):
        raise _Unread(_R.OUTSIDE_SUBSET, "a document rule that is not a condition")
    entry = _Document(ontology)
    condition = entry.condition(tree)
    if not entry.aggregates:
        raise _Unread(_R.OUTSIDE_SUBSET, "a document rule reading no concept")
    return RequiresCheck(condition=condition, aggregates=entry.aggregates)


def _entity_check(ontology: Ontology, concept: str, tree: Any) -> RequiresCheck:
    """A rule on one variable named after ``concept`` or a supertype, for every object of ``concept``."""
    _no_aggregate(tree)
    names = list(_named_heads(tree))
    heads = [a for a in ontology.ancestors(concept) if any(names_match(a, n, quoted=q) for n, q in names)]
    if len(heads) > 1:
        raise _Unread(_R.OUTSIDE_SUBSET, "a rule on several variables")
    head = heads[0] if heads else concept
    entry = _Entry(ontology, {head: _Var(concept=concept)}, head=head)
    if not _boolean(tree) and not isinstance(tree, (Ref, DottedRef)):
        raise _Unread(_R.OUTSIDE_SUBSET, _NOT_A_CONDITION)
    return RequiresCheck(population=concept, keys=entry.leaves(DottedRef(parts=(concept,)), concept),
                         condition=entry.condition(tree))


def _relationship_check(ontology: Ontology, relationship: Relationship, tree: Any) -> RequiresCheck:
    """A role constraint: for every first-role object with a link, a further role read through the relationship."""
    _no_aggregate(tree)
    variables = _role_variables(relationship)
    first = relationship.effective_names[0]
    entry = _Entry(ontology, variables, head=first)
    names = list(_named_heads(tree))
    read = [k for k, v in variables.items() if v.role and any(names_match(k, n, quoted=q) for n, q in names)]
    if read and relationship.arity > 2:
        raise _Unread(_R.OUTSIDE_SUBSET, "a further role of a relationship of arity three or more")
    link = [(first, True), (relationship.name, True)]
    if read:
        tree_of, last, place = entry.path(link, existence=False)
        target = last.target if last is not None and place is None else None
        entry.bind(read[0], tree_of, place=place, kind=value_kind(ontology, target))
    if not _boolean(tree) and not isinstance(tree, (Ref, DottedRef)):
        raise _Unread(_R.OUTSIDE_SUBSET, _NOT_A_CONDITION)
    return RequiresCheck(population=relationship.concept,
                         keys=entry.leaves(DottedRef(parts=(relationship.concept,)), relationship.concept),
                         scope=[entry.exists(DottedRef(parts=tuple(p for p, _ in link)))],
                         condition=entry.condition(tree))


def _value_check(ontology: Ontology, concept: str, tree: Any) -> RequiresCheck:
    """A condition on the value type ``concept`` alone, read at every position it plays."""
    entry = _Entry(ontology, {}, head="")
    entry.bind(concept, Ref(name=concept), kind=value_kind(ontology, concept))
    if not _boolean(tree) and not isinstance(tree, Ref):
        raise _Unread(_R.OUTSIDE_SUBSET, _NOT_A_CONDITION)
    return RequiresCheck(variable=concept, condition=entry.condition(tree))


def _requires(ontology: Ontology, reading: RequiresRule, relationship: Relationship | None) -> RequiresRule:
    try:
        tree = read_formula(reading.entry)
    except ValueError as problem:
        return reading.model_copy(update={"reason": _R.UNPARSEABLE, "detail": str(problem)})
    concept = reading.concept or ""
    try:
        if reading.level == "entity" and link_requirement(ontology, concept, tree) is not None:
            return reading.model_copy(update={"required_link": True})
        if reading.level == "document":
            check = _document_check(ontology, tree)
        elif reading.level == "entity":
            check = _entity_check(ontology, concept, tree)
        elif reading.level == "value":
            check = _value_check(ontology, concept, tree)
        else:
            assert relationship is not None
            check = _relationship_check(ontology, relationship, tree)
    except _Unread as problem:
        return reading.model_copy(update={"reason": problem.reason, "detail": problem.detail})
    except ConceptQueryError as problem:
        return reading.model_copy(update={"reason": problem.reason, "detail": problem.detail or problem.subject})
    return reading.model_copy(update={"check": check})


def read_requires_rules(ontology: Ontology) -> list[RequiresRule]:
    """One reading per ``requires`` entry of ``ontology``, document level first, then in document order."""
    out = [_requires(ontology, RequiresRule(level="document", entry=e), None) for e in ontology.document_requires]
    for concept in ontology.kinds:
        level: RequiresLevel = "entity" if ontology.is_entity(concept) else "value"
        out += [_requires(ontology, RequiresRule(level=level, concept=concept, entry=e), None)
                for e in ontology.requires.get(concept, [])]
        for relationship in ontology.relationships.get(concept, {}).values():
            out += [_requires(ontology, RequiresRule(level="relationship", concept=concept,
                                                     relationship=relationship.name, entry=e), relationship)
                    for e in relationship.requires]
    return out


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
        declared = named(variables, parts[0][0], quoted=parts[0][1])
        concept = variables[declared].concept if declared is not None else \
            concept_named(ontology, parts[0][0], quoted=parts[0][1])
        if concept is not None:
            out.setdefault(concept, None)
            out.update(dict.fromkeys(_walked_members(ontology, Place(concept=concept), parts[1:])))
    return list(out)


def _walked_members(ontology: Ontology, place: Place, segments: list[tuple[str, bool]]) -> Iterator[str]:
    """The members a path from ``place`` reads, as far as it walks."""
    current: Place | None = place
    for segment, quoted in segments:
        found = member(ontology, current, segment, quoted=quoted) if current is not None else None
        if found is None:
            return
        yield found.relationship.label
        current = found.reaches
        if current is not None and current.link is None:
            yield current.concept


def _local(ontology: Ontology, *, concept: str, relationship: Relationship | None,
           entry: str) -> RuleReading:
    reading = RuleReading(concept=concept, relationship=relationship.name if relationship else None, entry=entry)
    try:
        tree = read_formula(entry)
    except ValueError as problem:
        return reading.model_copy(update={"reason": _R.UNPARSEABLE, "detail": str(problem)})
    variables = _role_variables(relationship) if relationship is not None else {
        s: _Var(concept=s) for s in ontology.ancestors(concept) if s != concept}
    reads = _reads(ontology, tree, variables=variables)
    if relationship is None:
        reads = [*(s for s in ontology.ancestors(concept) if s != concept and derived(ontology, s)), *reads]
    try:
        form, rule = ("concept", _concept_rule(ontology, concept, tree)) if relationship is None else \
            _relationship_rule(ontology, relationship, tree)
    except _Unread as problem:
        return reading.model_copy(update={"reason": problem.reason, "detail": problem.detail, "reads": reads})
    except ConceptQueryError as problem:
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
