"""The one selection walker: fragments expanded once through a memo within a work budget, @skip and @include applied.
The limit rules, the usage key and the translator all read an operation through it."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping
from typing import Any

from graphql import (
    BooleanValueNode,
    DocumentNode,
    FieldNode,
    FragmentDefinitionNode,
    FragmentSpreadNode,
    InlineFragmentNode,
    OperationDefinitionNode,
    SelectionNode,
    SelectionSetNode,
    ValueNode,
    VariableNode,
)
from pydantic import BaseModel, ConfigDict

from slayer.graphql.names import META_FIELD

Path = tuple[str, ...]

# Root fields that read only the schema: introspection and the schema's own ``_meta``.
SCHEMA_ROOTS = frozenset({"__schema", "__type", "__typename", META_FIELD})
# graphql-core 3.3's ``MAX_COMPLEXITY_BUDGET`` for overlapping fields; applied here on every release line.
OVERLAP_BUDGET = 500_000
# The most selections one walk visits, so that no document makes the walk itself expensive.
WORK_BUDGET = 200_000
TOO_MANY_TO_VALIDATE = "The operation selects too many fields to validate."


class WalkRefused(ValueError):
    """An operation whose selections take more work to read than the walker allows."""


class Fragments:
    """One request's fragments: each expanded once, then served from a memo, within the walk's work budget."""

    def __init__(self, definitions: Mapping[str, FragmentDefinitionNode]) -> None:
        self._definitions = dict(definitions)
        self._expanded: dict[str, list[FieldNode]] = {}
        self._expanding: set[str] = set()
        self._work = 0

    @classmethod
    def of(cls, document: DocumentNode) -> Fragments:
        return cls({d.name.value: d for d in document.definitions if isinstance(d, FragmentDefinitionNode)})

    @property
    def expanded(self) -> list[FragmentDefinitionNode]:
        """The fragment definitions expanded so far; one shadowed by a later one of its name never is."""
        return [self._definitions[name] for name in self._expanded]

    def charge(self, cost: int) -> None:
        """Count ``cost`` units of work; raises ``WalkRefused`` past the budget."""
        self._work += cost
        if self._work > WORK_BUDGET:
            raise WalkRefused(TOO_MANY_TO_VALIDATE)

    def fields(self, name: str, *, variables: Mapping[str, Any] | None) -> list[FieldNode]:
        """The fields of the fragment ``name``; an unknown fragment, or one spread inside itself, has none."""
        found = self._expanded.get(name)
        if found is None:
            definition = self._definitions.get(name)
            if definition is None or name in self._expanding:
                return []
            self._expanding.add(name)
            found = collect(definition.selection_set, fragments=self, variables=variables)
            self._expanding.discard(name)
            self._expanded[name] = found
        self.charge(len(found))
        return found


def plain_variables(values: Any) -> dict[str, Any]:
    """Coerced variable values as a dict: graphql-core 3.2 gives one, 3.3 wraps it in ``VariableValues``."""
    return dict(getattr(values, "coerced", values) or {})


def _flag(node: SelectionNode, *, directive: str, variables: Mapping[str, Any]) -> Any:
    """The ``if`` value of the directive ``directive`` on ``node``, or ``None``."""
    for found in node.directives or ():
        if found.name.value == directive:
            for argument in found.arguments or ():
                if argument.name.value == "if":
                    return _value(argument.value, variables=variables)
    return None


def _value(value: ValueNode, *, variables: Mapping[str, Any]) -> Any:
    """A directive argument's boolean, or its variable's value; ``None`` for anything else."""
    if isinstance(value, BooleanValueNode):
        return value.value
    if isinstance(value, VariableNode):
        return variables.get(value.name.value)
    return None


def _included(node: SelectionNode, *, variables: Mapping[str, Any] | None) -> bool:
    """Whether @skip and @include keep ``node``; with no ``variables`` every selection is kept."""
    return variables is None or (_flag(node, directive="skip", variables=variables) is not True
            and _flag(node, directive="include", variables=variables) is not False)


def collect(
    selection_set: SelectionSetNode | None, *, fragments: Fragments, variables: Mapping[str, Any] | None,
) -> list[FieldNode]:
    """The fields of ``selection_set`` in document order, @skip and @include applied unless ``variables`` is
    ``None``, each fragment expanded once."""
    out: list[FieldNode] = []
    if selection_set is not None:
        _collect_into(out, selection_set, fragments=fragments, variables=variables, spread=set())
    return out


def _collect_into(
    out: list[FieldNode], selection_set: SelectionSetNode, *, fragments: Fragments,
    variables: Mapping[str, Any] | None, spread: set[str],
) -> None:
    for selection in selection_set.selections:
        fragments.charge(1)
        if not _included(selection, variables=variables):
            continue
        if isinstance(selection, FieldNode):
            out.append(selection)
        elif isinstance(selection, InlineFragmentNode):
            _collect_into(out, selection.selection_set, fragments=fragments, variables=variables, spread=spread)
        elif isinstance(selection, FragmentSpreadNode) and selection.name.value not in spread:
            spread.add(selection.name.value)
            out.extend(fragments.fields(selection.name.value, variables=variables))


def response_key(field: FieldNode) -> str:
    """The key ``field`` answers under: its alias, else its name."""
    return field.alias.value if field.alias is not None else field.name.value


def walk(
    selection_set: SelectionSetNode | None, *, fragments: Fragments, variables: Mapping[str, Any], prefix: Path = (),
) -> Iterator[tuple[Path, FieldNode]]:
    """Every field below ``selection_set`` with its response path, depth first in document order."""
    for field in collect(selection_set, fragments=fragments, variables=variables):
        path = (*prefix, response_key(field))
        yield path, field
        yield from walk(field.selection_set, fragments=fragments, variables=variables, prefix=path)


def field_count_refusal(
    operation: OperationDefinitionNode, *, fragments: Fragments, variables: Mapping[str, Any], limit: int,
) -> str | None:
    """Why ``operation`` selects more than ``limit`` fields, if it does."""
    count = 0
    stack = [operation.selection_set]
    while stack:
        found = collect(stack.pop(), fragments=fragments, variables=variables)
        count += len(found)
        if count > limit:
            return f"The operation selects more than {limit} fields."
        stack.extend(f.selection_set for f in found if f.selection_set is not None)
    return None


def _spend_overlap(roots: list[SelectionSetNode], *, fragments: Fragments, spent: int) -> int:
    """``spent`` plus the repeated-field pairs below ``roots``, @skip and @include not applied; raises
    ``WalkRefused`` past graphql-core 3.3's overlapping-fields budget."""
    stack = list(roots)
    while stack:
        found = collect(stack.pop(), fragments=fragments, variables=None)
        spent += sum(n * (n - 1) for n in Counter(response_key(f) for f in found).values())
        if spent > OVERLAP_BUDGET:
            raise WalkRefused(TOO_MANY_TO_VALIDATE)
        stack.extend(f.selection_set for f in found if f.selection_set is not None)
    return spent


def check_overlap(document: DocumentNode) -> None:
    """Refuse a ``document`` with more repeated fields than graphql-core 3.3 lets it validate: every operation, then
    every fragment definition no operation spreads; raises ``WalkRefused``."""
    fragments = Fragments.of(document)
    spent = _spend_overlap([d.selection_set for d in document.definitions if isinstance(d, OperationDefinitionNode)],
                           fragments=fragments, spent=0)
    expanded = {id(d) for d in fragments.expanded}
    _spend_overlap([d.selection_set for d in document.definitions
                    if isinstance(d, FragmentDefinitionNode) and id(d) not in expanded],
                   fragments=fragments, spent=spent)


class RootField(BaseModel):
    """One dataset root field of an operation: its namespace's schema name and every node merged into it."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    namespace: str
    nodes: list[FieldNode]

    @property
    def name(self) -> str:
        return self.nodes[0].name.value


def dataset_root_fields(
    operation: OperationDefinitionNode, *, fragments: Fragments, variables: Mapping[str, Any],
    namespaces: Mapping[str, Any],
) -> dict[Path, RootField]:
    """The dataset root fields ``operation`` runs by response path, merged as GraphQL merges them: each a field of a
    namespace in ``namespaces``."""
    found: dict[Path, RootField] = {}
    for namespace in collect(operation.selection_set, fragments=fragments, variables=variables):
        if namespace.name.value not in namespaces:
            continue
        for root in collect(namespace.selection_set, fragments=fragments, variables=variables):
            if not root.name.value.startswith("__"):
                path = (response_key(namespace), response_key(root))
                found.setdefault(path, RootField(namespace=namespace.name.value, nodes=[])).nodes.append(root)
    return found


def aliases(operation: OperationDefinitionNode, *, fragments: Fragments, variables: Mapping[str, Any]) -> int:
    """How many aliases ``operation`` uses, an alias at one response path counted once."""
    return len({path for path, field in walk(operation.selection_set, fragments=fragments, variables=variables)
                if field.alias is not None})


def runs_no_dataset(
    operation: OperationDefinitionNode, *, fragments: Fragments, variables: Mapping[str, Any],
    namespaces: Mapping[str, Any],
) -> bool:
    """Whether ``operation`` runs no dataset root field: it reads only the schema and namespaces' ``__typename``."""
    roots = collect(operation.selection_set, fragments=fragments, variables=variables)
    return all(f.name.value in SCHEMA_ROOTS or f.name.value in namespaces for f in roots) and not dataset_root_fields(
        operation, fragments=fragments, variables=variables, namespaces=namespaces)
