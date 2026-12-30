"""``ScopeFrame``: every expression enters a SELECT scope through :meth:`ScopeFrame.resolve`.

Law 1: each reference is anchored and the relationship paths it crosses register in the same call.
Law 2: for a named ``consumer`` scope the value projects as ``_val_<n>`` here and a bare alias is returned.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Literal, Mapping, Optional, Tuple, Union

from pydantic import BaseModel, InstanceOf, ConfigDict, Field
from sqlglot import exp
from sqlglot.errors import ParseError
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.errors import ModeASqlParseError, UnknownReferenceError, UnreachableDefinitionError
from slayer.core.relationship_walker import dataset_field, dataset_field_element, dataset_field_type, resolved_terminal
from slayer.core.keys import (
    display_token,
    KeyPath,
    ArithmeticKey,
    AttachedKey,
    ArrayLiteralKey,
    CastKey,
    FieldKey,
    FieldSqlKey,
    FieldTypeFn,
    InKey,
    ListSetKey,
    LiteralKey,
    ScalarCallKey,
    SqlFragmentKey,
    TimeTruncKey,
    ValueKey,
)
from slayer.core.models import DatasetField, SlayerDataset
from slayer.sql.field_expansion import (
    collect_root_scope_joined_paths,
    expand_field_definition_ast,
    ExpansionSinks,
    expand_derived_refs_ast,
)
from slayer.sql.zoned_reads import (
    STORED, VALUE, Context, ReadSite, apply_reads, is_list_position, mark_read, read_column, zone_setting,
)
from slayer.ir.planned import AttachedType
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import SQLGLOT_NAMES
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.naming import AliasAllocator, base_identifier, identity_token, quote_mixed_case_identifiers
from slayer.sql.render.clock import with_zone_clock
from slayer.sql.render.parse import apply_ast_rewrites, parse_expression, parse_predicate
from slayer.sql.render.row_expr import render_row_expression
from slayer.sql.sql_template import sql_template
from slayer.sql.reserved_keywords import (
    install_reserved_keywords,
    prequote_reserved_identifiers,
)

# The resolver relies on sqlglot's reserved-word quoting on emit.
install_reserved_keywords(SQLGLOT_NAMES)

# Mode-A grammar: chosen by the call site, never sniffed from the text.
_PREDICATE = "predicate"
_EXPRESSION = "expression"
_Grammar = Literal["predicate", "expression"]

Ref = Union[
    FieldKey, FieldSqlKey, AttachedKey, SqlFragmentKey, ArithmeticKey, ScalarCallKey, LiteralKey, TimeTruncKey, InKey, CastKey,
    ListSetKey, str,
]


def with_attached_types(
    base: FieldTypeFn, *, table: Mapping[str, AttachedType], element: bool = False,
) -> FieldTypeFn:
    """``base`` with attached values typed from ``table``; an unknown attach id raises."""
    def typed(key: Any) -> Optional[DataType]:
        if not isinstance(key, AttachedKey):
            return base(key)
        found = table.get(key.attach)
        if found is None:
            raise RuntimeError(f"attached value {key.attach!r} has no type in its statement's table")
        return found.element if element else found.value
    return typed


class _OrderedPathSet:
    """Insertion-ordered set of relationship paths; the order is the join emission order."""

    def __init__(self) -> None:
        self._d: "dict[KeyPath, None]" = {}

    def add(self, path: KeyPath) -> None:
        self._d.setdefault(path, None)

    def __contains__(self, path: object) -> bool:
        return path in self._d

    def __iter__(self):
        return iter(self._d)

    def __len__(self) -> int:
        return len(self._d)

    def as_list(self) -> List[KeyPath]:
        return list(self._d)


class Materialization(BaseModel):
    """A Law-2 ``_val_<n>`` projection produced in a scope for a consumer."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    alias: str
    expr: exp.Expression  # anchored template, projected in the producing scope
    dedup_key: Tuple[str, str, str]


def _relation_field(ref: FieldKey, *, root: SlayerDataset) -> FieldKey:
    """An alias's field over a joined relation's to-one hop to the alias's rows, read as the relation's own column, which
    it equals by construction (semantics Law 6)."""
    if len(ref.path) != 1 or not isinstance(ref.path[0], str) or ref.path[0] not in root.joined_aliases:
        return ref
    held = root.joined_columns[ref.path[0]]
    column = {**held.fields, identity_token(held.fields): held.identity}.get(ref.leaf)
    return ref if column is None else ref.model_copy(update={"path": (), "leaf": column})


class ScopeFrame(BaseModel):
    """One SELECT scope rooted at ``root_relation`` (Laws 1 & 2)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    scope_id: str  # generation-local, never emitted
    root_dataset: InstanceOf[SlayerDataset]
    root_relation: str
    bundle: ResolvedSourceBundle
    dialect: SqlDialect
    allocator: AliasAllocator
    relationship_paths: _OrderedPathSet = Field(default_factory=_OrderedPathSet)
    materializations: List[Materialization] = Field(default_factory=list)
    #: Attached value → its rendered column on an attached regroup producer.
    attached_fields: Dict[ValueKey, exp.Expression] = Field(default_factory=dict)
    attached_types: Dict[str, AttachedType] = Field(default_factory=dict)
    context: Context = VALUE
    #: Semi-join tree-node path → its dataset name; not a root relationship path.
    node_datasets: Dict[KeyPath, str] = Field(default_factory=dict)

    def resolve(self, ref: Ref, *, consumer: "ScopeFrame | None" = None) -> exp.Expression:
        """Anchor ``ref``, registering crossed relationship paths; for a ``consumer``, return a materialised alias.
        Paths register structurally: a serialized ``__`` join alias is indistinguishable from a ``__``-named dataset."""
        template = self._anchor(ref)
        return self._close(template, consumer=consumer)

    def register_path_prefixes(self, path: KeyPath) -> None:
        """Register every relationship-path prefix of ``path`` into this scope."""
        for i in range(1, len(path) + 1):
            self.relationship_paths.add(path[:i])

    def enter_predicate(
        self,
        sql: str,
        *,
        consumer: "ScopeFrame | None" = None,
        location: Optional[str] = None,
        owner_path: KeyPath = (),
    ) -> exp.Expression:
        """Enter a Mode-A boolean predicate (a field or dataset filter); see :meth:`_enter`."""
        return self._enter(
            sql, grammar=_PREDICATE, consumer=consumer, location=location,
            owner_path=tuple(owner_path),
        )

    def enter_expression(
        self,
        sql: str,
        *,
        consumer: "ScopeFrame | None" = None,
        location: Optional[str] = None,
        owner_path: KeyPath = (),
    ) -> exp.Expression:
        """Enter a Mode-A scalar expression (``DatasetField.sql``); see :meth:`_enter`."""
        return self._enter(
            sql, grammar=_EXPRESSION, consumer=consumer, location=location,
            owner_path=tuple(owner_path),
        )

    def _enter(
        self,
        sql: str,
        *,
        grammar: _Grammar,
        consumer: "ScopeFrame | None",
        location: Optional[str],
        owner_path: KeyPath = (),
    ) -> exp.Expression:
        """Parse ``sql`` under ``grammar``, expand its derived refs (registering crossed paths), then close it.
        No qualification pass against ``root_relation``: it would corrupt the opaque CTE/subquery refs expansion skips.
        ``owner_path`` anchors the expansion at a to-one sub-scope; empty is the scope root."""
        if owner_path:
            owner_dataset = resolved_terminal(
                root=self.root_dataset, path=owner_path,
                datasets_by_name=self._datasets_by_name(),
            )
            assert owner_dataset is not None, (
                f"owner_path {owner_path!r} does not resolve from "
                f"{self.root_dataset.name!r}"
            )
            alias_path = self.allocator.alias_for(
                root=self.root_relation, path=owner_path,
                limit=self.dialect.max_identifier_bytes,
            )
            self.register_path_prefixes(owner_path)
        else:
            owner_dataset = self.root_dataset
            alias_path = self.root_relation
        prequoted = prequote_reserved_identifiers(
            sql, dialect=self.dialect.sqlglot_name,
        )
        raw_ast = self._parse_mode_a(
            prequoted, grammar=grammar, fragment=sql, location=location,
        )
        # A predicate defining the dataset (a field or dataset filter) reads stored values.
        try:
            expanded = self._expand(
                prequoted, dataset=owner_dataset, alias_path=alias_path, owner_path=owner_path,
                context=STORED if grammar == _PREDICATE else self.context,
            )
        except UnreachableDefinitionError as exc:
            raise exc.labelled(f"definition {sql!r}") from None
        return self._close(expanded if expanded is not None else raw_ast, consumer=consumer)

    def _expand(
        self, sql: str, *, dataset: SlayerDataset, alias_path: str, owner_path: KeyPath, context: Context,
    ) -> Optional[Expression]:
        """``sql`` expanded at ``alias_path``, its column reads in ``context``; ``None`` when it reads as written."""
        return self._read(expand_derived_refs_ast(
            sql=sql,
            dataset=dataset,
            alias_path=alias_path,
            datasets_by_name=self._datasets_by_name(),
            dialect=self.dialect.sqlglot_name,
            owner_path=owner_path,
            alias_resolver=self._alias_resolver(),
            sinks=ExpansionSinks(crossed=self.relationship_paths, read=mark_read, context=context),
        ))

    def _read(self, marked: Optional[Expression]) -> Optional[Expression]:
        """``marked`` (an expansion, its reads marked) with SLayer's parse rewrites, its reads through the read path."""
        if marked is None:
            return None
        tree = apply_ast_rewrites(tree=marked, target_dialect=self.dialect, parse_dialect=self.dialect)
        return apply_reads(tree, dialect=self.dialect, setting=zone_setting(self.bundle))

    def _parse_mode_a(
        self,
        text: str,
        *,
        grammar: _Grammar,
        fragment: str,
        location: Optional[str],
    ) -> exp.Expression:
        """Parse ``text`` under ``grammar``; a ``ParseError`` re-raises naming the author's ``fragment``, never falls back."""
        if grammar == _PREDICATE:
            parse = parse_predicate
        elif grammar == _EXPRESSION:
            parse = parse_expression
        else:  # pragma: no cover — the _Grammar Literal forbids other values
            raise ValueError(
                f"Unknown Mode-A grammar {grammar!r}; expected "
                f"{_PREDICATE!r} or {_EXPRESSION!r}.",
            )
        try:
            return parse(sql=text, target_dialect=self.dialect, prequote=False)
        except ParseError as exc:
            raise ModeASqlParseError(
                fragment=fragment,
                location=location or self._default_location(),
                reason=str(exc).splitlines()[0] if str(exc) else None,
            ) from exc

    def _default_location(self) -> str:
        return f"Mode-A SQL in scope rooted at dataset {self.root_dataset.name!r}"

    def _datasets_by_name(self) -> dict:
        """The bundle's dataset collection, for the shared bidirectional walker."""
        return self.bundle.datasets_by_name

    def _alias_resolver(self) -> Callable[[KeyPath], str]:
        """Maps a root-relative relationship path to the JOIN alias the generator emits."""
        return lambda path: self.allocator.alias_for(
            root=self.root_relation, path=path,
            limit=self.dialect.max_identifier_bytes,
        )

    def _register_relationship_paths(
        self, parsed: exp.Expression,  # pyright: ignore[reportPrivateImportUsage]
    ) -> None:
        """Record every relationship path the root-scope ``parsed`` crosses, so its JOINs are emitted."""
        for path in collect_root_scope_joined_paths(
            parsed=parsed, source_dataset=self.root_dataset, source_relation=self.root_relation, bundle=self.bundle,
        ):
            self.relationship_paths.add(path)

    def materialize_for(
        self, template: exp.Expression, *, consumer: "ScopeFrame",
    ) -> exp.Expression:
        """Law 2 for a template the caller already anchored (e.g. a truncated grain, a CAST value)."""
        self._register_relationship_paths(template)
        return self._close(template, consumer=consumer)

    def _close(
        self, template: exp.Expression, *, consumer: "ScopeFrame | None",
    ) -> exp.Expression:
        """Law 2: materialise for a named consumer, else return a copy so callers never share a mutable AST."""
        if consumer is not None and not self.may_inline(self.relationship_paths.as_list()):
            return exp.column(self._materialize(template))
        return template.copy()

    def resolve_predicate_sql(self, ref: Ref) -> Optional[str]:
        """Resolve a predicate ref to a SQL string for WHERE/HAVING builders."""
        expr = self.resolve(ref)
        return None if expr is None else expr.sql(dialect=self.dialect.sqlglot_name)

    def _anchor(self, ref: Ref) -> exp.Expression:  # NOSONAR(S3776) — flat dispatch over the Ref kinds (FieldKey / FieldSqlKey / str); each arm is independently simple and splitting would scatter the one-resolver-per-scope contract
        if isinstance(ref, AttachedKey):
            attached = self.attached_fields.get(ref)
            if attached is None:
                raise ValueError(f"attached value {ref.attach!r} has no attached producer field in this scope")
            return attached.copy()
        if isinstance(ref, FieldKey):
            ref = _relation_field(ref, root=self.root_dataset)
            declared = self._plain_field(ref)
            if declared is None:
                raise UnknownReferenceError(
                    name=".".join((*map(display_token, ref.path), ref.leaf)),
                    scope_kind="ScopeFrame",
                    scope_summary=f"scope rooted at dataset {self.root_dataset.name!r}",
                    suggestion="A plain field reference must name a field its relationship path's terminal dataset declares.",
                )
            # The allocator is the single join-alias authority.
            alias = self.allocator.alias_for(
                root=self.root_relation, path=ref.path,
                limit=self.dialect.max_identifier_bytes,
            )
            self.register_path_prefixes(ref.path)
            column = quote_mixed_case_identifiers(exp.Column(
                this=base_identifier(declared, name=ref.leaf, dialect=self.dialect), table=exp.to_identifier(alias),
            ))
            owner = self._plain_owner(ref)
            if owner is None or not isinstance(column, exp.Column):
                return column
            site = ReadSite(dataset=owner, field=declared, column=ref.leaf, path=tuple(ref.path),
                            context=self.context)
            return read_column(column, site=site, dialect=self.dialect, setting=zone_setting(self.bundle))
        if isinstance(ref, FieldSqlKey):
            dataset = self._dataset_for(ref.dataset)
            col = next(
                (c for c in dataset.fields if c.name == ref.field_name), None,
            )
            # A derived field on a joined dataset anchors its inner refs at that dataset's ``__``-path alias.
            owner_path = tuple(ref.path)
            if owner_path:
                alias_path = self.allocator.alias_for(
                    root=self.root_relation, path=owner_path,
                    limit=self.dialect.max_identifier_bytes,
                )
            else:
                alias_path = self.root_relation
            self.register_path_prefixes(owner_path)
            if col is None:
                expanded = self._expand(ref.field_name, dataset=dataset, alias_path=alias_path,
                                        owner_path=owner_path, context=self.context)
                return expanded if expanded is not None else self._parse(ref.field_name)
            # A ``DatasetField.filter`` desugars to CASE WHEN; the filter reads stored values.
            expanded = expand_field_definition_ast(
                field=col,
                dataset=dataset,
                alias_path=alias_path,
                datasets_by_name=self._datasets_by_name(),
                dialect=self.dialect.sqlglot_name,
                owner_path=owner_path,
                alias_resolver=self._alias_resolver(),
                crossed_paths=self.relationship_paths,
                read=mark_read,
                context=self.context,
            )
            instant = self.dialect.holds_instant(datatype=col.datatype, db_type=col.db_type) \
                and self.dialect.time_zone is None
            read = self._read(expanded)
            assert read is not None
            if is_list_position(col):
                return self.dialect.read_list_position(read)
            return self.dialect.read_field(value=self.dialect.read_column(column=read, zoned=instant),
                                           money=self.dialect.is_money_db_type(col.db_type))
        if isinstance(ref, SqlFragmentKey):
            # Bound parameter expression: each ref anchors here, substituted into the template.
            template = sql_template(text=ref.template, dialect=self.dialect.sqlglot_name)
            own = (lambda tree: with_zone_clock(tree, dialect=self.dialect)) if self.context == VALUE else None
            return template.render({f"r{i}": self._anchor(r) for i, r in enumerate(ref.refs)}, own=own)
        if isinstance(ref, (
                ArithmeticKey, ScalarCallKey, LiteralKey, ArrayLiteralKey, TimeTruncKey, InKey, CastKey, ListSetKey)):
            # Row-level expression: each field leaf anchors recursively through this scope.
            return render_row_expression(
                key=ref, dialect=self.dialect, resolve_field=self._anchor,
                field_type=self.field_type, field_element=self.field_element,
            )
        if isinstance(ref, str):
            prequoted = prequote_reserved_identifiers(
                ref, dialect=self.dialect.sqlglot_name,
            )
            expanded = self._expand(prequoted, dataset=self.root_dataset, alias_path=self.root_relation,
                                    owner_path=(), context=self.context)
            return expanded if expanded is not None else self._parse(prequoted)
        raise NotImplementedError(
            f"ScopeFrame.resolve does not yet handle ref type {type(ref).__name__}",
        )

    def field_type(self, ref: Ref) -> Optional[DataType]:
        """The declared ``DataType`` of the field ``ref`` names, or ``None`` when unknown."""
        base = dataset_field_type(dataset=self.root_dataset, datasets_by_name=self._datasets_by_name())
        return with_attached_types(base, table=self.attached_types)(ref)

    def field_element(self, ref: Ref) -> Optional[DataType]:
        """The element type of the list field ``ref`` names, or ``None`` when unknown."""
        base = dataset_field_element(dataset=self.root_dataset, datasets_by_name=self._datasets_by_name())
        return with_attached_types(base, table=self.attached_types, element=True)(ref)

    def field(self, ref: FieldKey | FieldSqlKey) -> Optional[DatasetField]:
        """The dataset field ``ref`` names, or ``None`` when unresolvable."""
        return dataset_field(dataset=self.root_dataset, datasets_by_name=self._datasets_by_name(), key=ref)

    def _plain_owner(self, ref: FieldKey) -> Optional[SlayerDataset]:
        """The dataset declaring ``ref``'s field: a semi-join node dataset first, else the relationship graph."""
        node_dataset = self.node_datasets.get(ref.path)
        if node_dataset is not None:
            return self._datasets_by_name()[node_dataset]
        if not ref.path:
            return self.root_dataset
        return resolved_terminal(root=self.root_dataset, path=tuple(ref.path), datasets_by_name=self._datasets_by_name())

    def _plain_field(self, ref: FieldKey) -> Optional[DatasetField]:
        """The field ``ref`` names: through a semi-join node dataset first, else the relationship graph."""
        node_dataset = self.node_datasets.get(ref.path)
        if node_dataset is None:
            return self.field(ref)
        return self._datasets_by_name()[node_dataset].get_field(ref.leaf)

    def _dataset_for(self, name: str) -> SlayerDataset:
        """Resolve a dataset name against the scope root, then the bundle; unresolvable raises, never falls back."""
        if name == self.root_dataset.name:
            return self.root_dataset
        dataset = self.bundle.get_referenced_dataset(name)
        if dataset is None:
            known = sorted(
                {self.root_dataset.name}
                | {m.name for m in self.bundle.referenced_datasets},
            )
            raise UnknownReferenceError(
                name=name,
                scope_kind="ScopeFrame",
                scope_summary=(
                    f"scope rooted at dataset {self.root_dataset.name!r}; "
                    f"datasets resolvable here: {known}"
                ),
                suggestion=(
                    "A FieldSqlKey must name the dataset that owns the derived "
                    "field, and that dataset must be in the query's resolved "
                    "source bundle (reachable from the source dataset via relationships)."
                ),
            )
        return dataset

    def _parse(self, sql: str) -> exp.Expression:
        return parse_expression(sql=sql, target_dialect=self.dialect)

    def may_inline(self, crossed_paths: List[KeyPath]) -> bool:  # NOSONAR(S1172) — crossed_paths is the documented v1 API seam; the Stage-N inlining optimisation reads it, hardcoded False until then.
        """Whether a crossing value may inline into the consumer instead of materialising; ``False`` for now."""
        return False

    def _materialize(self, template: exp.Expression) -> str:
        key = (
            self.scope_id,
            template.sql(dialect=self.dialect.sqlglot_name),
            self.dialect.sqlglot_name,
        )
        for m in self.materializations:
            if m.dedup_key == key:
                return m.alias
        alias = self.allocator.allocate_val()
        self.materializations.append(
            Materialization(alias=alias, expr=template, dedup_key=key),
        )
        return alias

    def apply_materializations(self, select: exp.Select) -> exp.Select:
        """Project each materialisation into ``select`` in place, as a copy so the cached template stays reusable."""
        for m in self.materializations:
            select.select(m.expr.copy().as_(m.alias), copy=False)
        return select
