"""The Ossie form of SLayer datasets: each field, key, relationship and metric as Ossie core where Ossie expresses it
with SLayer's meaning, else SLayer-only. The stored format and the export share this one rendering."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from typing import Any, Literal, cast


import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.expressions.core import Expression

from slayer.core.minting import mint
from slayer.core.errors import (
    AmbiguousReferenceError, SlayerError,
)
from slayer.core.granularity import CustomGranularity
from slayer.core.names import match_name
from slayer.core.field_expression import ExpressionObject, dialect_entries, dialect_tokens, portable_text, token
from slayer.core.range_keys import range_key_text
from slayer.core.enums import RANKED_AGGREGATIONS, RelationshipCardinality, to_ossie_cardinality
from slayer.core.relationship_walker import (
    aggregation_owner, dataset_field_type, terminal_dataset, walk,
)
from slayer.core.time_points import parse_temporal_value
from slayer.core.keys import (
    KeyPath,
    MIRRORED_TIME_POINT_OP,
    AggregateKey,
    ArithmeticKey,
    FieldKey,
    FieldSqlKey,
    LiteralKey,
    SqlFragmentKey,
    StarKey,
    TimePointCmpKey,
    TimeTruncKey,
    TransformKey,
    ValueKey,
    WindowKey,
    filters_rows,
    aggregation_source_type,
    walk_value_keys,
)
from slayer.core.models import (
    WINDOW_PARAM,
    DatasetDocumentIndex,
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    DatasetMetric,
    SlayerDataset,
    is_key_set_unique,
    aggregation_definition,
    relationship_key_error,
    rendered_expression,
)
from slayer.core.syntax import DottedRef, Ref, reference_spans, walk_parsed_refs
from slayer.engine.binding import bind_dataset_expression
from slayer.core import slayer_extension as ext
from slayer.sql.ossie_dialects import ANSI_SQL, PORTABLE_READER, expression_digest, ossie_token, source_digest
from slayer.sql.naming import column_spelling
from slayer.sql.ossie_source import ossie_source
from slayer.core.ossie_content import explicit_description
from slayer.core.ossie_content import ai_context_data
from slayer.core.ossie_content import OSSIE_DATATYPES
from slayer.core.ossie_expression import OSIExpression
from slayer.core.ossie_steps import ossie_step_directions
from slayer.core.ossie_validity import portable_problem
from slayer.core.portable_sql import portable_sql
from slayer.sql.field_expansion import expand_field_definition_parts_sync, expand_derived_refs_sync
from slayer.sql.root_scope import root_scope_field_ids
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import ArrayAggOrder, SqlDialect
from slayer.sql.dialects.ossie import OssieDialect
from slayer.sql.render.aggregates import AggregateSpec, render_aggregate
from slayer.sql.render.value_expr import AliasFacilities, CompositeFacilities, RenderContext, render_value_key



# Aggregations with no Ossie metric form: ranked picks and list collection.
_SLAYER_ONLY_AGGREGATIONS = frozenset(RANKED_AGGREGATIONS) | {"collect"}


_EXCLUDED_FIELD_FIELDS = {"sampled", "sampled_values", "distinct_count"}


_RESTORE = "Re-import the document with `slayer import-osi` to restore it; other Ossie tools do not see it."


_WITH_EXTENSIONS = "Export with SLAYER extensions (drop --no-extensions) to carry it."


_LOSSY = "Export with SLAYER extensions (drop --no-extensions) for an exact SLayer round trip."


class _Refused(Exception):
    def __init__(self, reason: str, suggestion: str) -> None:
        super().__init__(reason)
        self.reason = reason
        self.suggestion = suggestion


class _Names:
    """Names unique under case-insensitive matching."""

    def __init__(self) -> None:
        self._taken: set[str] = set()

    def allocate(self, base: str) -> str:
        name, n = base, 2
        while name.lower() in self._taken:
            name, n = f"{base}_{n}", n + 1
        self._taken.add(name.lower())
        return name


class RenderedDataset(BaseModel):
    """One exported dataset: its graph dataset (a query-backed one's rendered form), source and fields."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    dataset: SlayerDataset
    graph: SlayerDataset
    source: str | dict[str, Any]
    structure: ext.SourceStructure
    osi_fields: dict[str, dict[str, Any]] = {}
    fields: dict[str, DatasetField] = {}
    slayer_fields: list[DatasetField] = []
    slayer_metrics: list[DatasetMetric] = []
    #: Relationships Ossie core cannot hold (a condition), carried in the dataset's ``SLAYER`` entry.
    slayer_relationships: list[DatasetRelationship] = []
    primary_key: list[str] = []
    unique_keys: list[list[str]] = []
    metrics: list[dict[str, Any]] = []


class RenderedMetric(BaseModel):
    """A metric classified as an Ossie metric."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    home: str
    metric: DatasetMetric
    scope: Literal["dataset", "model"]
    dataset: str
    tree: exp.Expr
    portable: bool
    #: Holds ``ARRAY_AGG``, which ``OSSIE_SQL_2026`` does not define: one ``ANSI_SQL`` entry.
    ansi: bool = False
    name: str = ""


#: ``(from_dataset, to, from_columns, to_columns)``.


class _CoreRefusal(BaseModel):
    """Why Ossie core cannot hold a relationship: the report's message after its label, category and suggestion."""

    message: str
    category: str
    suggestion: str


class _Relationship(BaseModel):
    """One relationship in its declared direction, its Ossie ``cardinality`` and the SLayer relationship it stands
    for."""

    from_dataset: str
    to: str
    from_columns: list[str]
    to_columns: list[str]
    cardinality: str | None = None
    declaration: ext.RelationshipDeclaration
    name: str = ""


def slayer_meta(meta: dict[str, Any] | None) -> dict[str, Any] | None:
    """``meta`` without the importer's ``osi_*`` keys, which the Ossie content regenerates."""
    kept = {k: v for k, v in (meta or {}).items() if not k.startswith("osi_")}
    return kept or None


def _strip_self(tree: exp.Expr, *, alias: str) -> exp.Expr:
    for column in tree.find_all(exp.Column):
        if column.table == alias:
            column.set("table", None)
    return tree


def _datatype(field: DatasetField) -> str | None:
    """The field's datatype as Ossie writes it; a list has none."""
    return field.datatype.value if field.datatype is not None and field.datatype.value in OSSIE_DATATYPES else None




_AGGREGATE_MARK = "slayer_rendered_aggregate"
#: Aggregations with no portable Ossie value (approximate) or spelling (a DISTINCT average): dialect entries only.
_DIALECT_ONLY_AGGREGATIONS = frozenset({"count_distinct_approx", "avg_distinct", "percentile_approx"})
#: Aggregations whose standard-SQL form ``OSSIE_SQL_2026`` does not define: an ``ANSI_SQL`` entry only.
_ANSI_ONLY_AGGREGATIONS = frozenset({"array_agg"})
#: The sqlglot writer of an ``ANSI_SQL`` entry: standard SQL, as Mode B reads it.
_ANSI_WRITER = ""


#: Stands in for an ``AGG(d.m)`` operand while a model-scoped metric re-renders.
_SENTINEL = 7_314_159_265_358


def _ossie_division(tree: Expression) -> Expression:
    """Drop the ``NULLIF(d, 0)`` the composer wraps each divisor in (Ossie ``/`` reads back as SLayer ``/``);
    a rendered aggregate's own template is kept."""
    for div in list(tree.find_all(exp.Div)):  # NOSONAR(S7504) — snapshot: replace() mutates the tree mid-walk
        node: exp.Expr | None = div
        while node is not None and not node.meta.get(_AGGREGATE_MARK):
            node = node.parent
        divisor = div.expression
        if node is None and isinstance(divisor, exp.Nullif) and divisor.expression == exp.Literal.number(0):
            divisor.replace(divisor.this)
    return tree


def _instant_comparisons(key: ValueKey) -> ValueKey:
    """``key`` with each comparison against an instant (a bare date is its midnight) as the plain SQL comparison."""
    key = cast(ValueKey, key.map_children(_instant_comparisons))
    if not isinstance(key, TimePointCmpKey) or key.reads_whole_day or parse_temporal_value(key.point.strip()) is None:
        return key
    literal = LiteralKey(value=key.point.strip())
    if key.literal_on_left:
        return ArithmeticKey(op=_SQL_OP[MIRRORED_TIME_POINT_OP[key.op]], operands=(literal, key.operand))
    return ArithmeticKey(op=_SQL_OP[key.op], operands=(key.operand, literal))


_SQL_OP = {"=": "==", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">="}


def _refuse_slayer_only(agg: AggregateKey) -> None:
    if agg.agg in _SLAYER_ONLY_AGGREGATIONS:
        raise _Refused(f"uses {agg.agg}, which has no Ossie metric form", _RESTORE)
    windowed = (agg.partition_keys is not None or agg.locus != "target" or bool(agg.args)
                or any(k == WINDOW_PARAM for k, _ in agg.kwargs))
    if windowed:
        raise _Refused("is a windowed or partitioned aggregate", _RESTORE)


def _nests_windows(tree: exp.Expr) -> bool:
    """Whether a window function sits inside another's call, keys or frame."""
    return any(w.find_ancestor(exp.Window) is not None for w in tree.find_all(exp.Window))


def _calls(tree: exp.Expr) -> set[str]:
    """The lower-cased names of the functions ``tree`` calls."""
    return {(f.name if isinstance(f, exp.Anonymous) else f.sql_name()).lower() for f in tree.find_all(exp.Func)}


def _outermost_aggregates(key: ValueKey) -> Iterator[AggregateKey]:
    if isinstance(key, AggregateKey):
        yield key
        return
    for child in key.children():
        yield from _outermost_aggregates(child)


def _window_key_leaves(key: ValueKey, *, windowed: bool = False) -> Iterator[FieldKey | FieldSqlKey]:
    """The field leaves a measure window reads outside every aggregate (its partition and order keys)."""
    if isinstance(key, AggregateKey):
        return
    if isinstance(key, (FieldKey, FieldSqlKey)):
        if windowed:
            yield key
        return
    for child in key.children():
        yield from _window_key_leaves(child, windowed=windowed or isinstance(key, WindowKey))


def _row_leaves(value: Any) -> Iterator[FieldKey | FieldSqlKey | StarKey]:
    if isinstance(value, (FieldKey, FieldSqlKey, StarKey)):
        yield value
    elif isinstance(value, SqlFragmentKey):
        yield from value.refs
    elif isinstance(value, (AggregateKey, TransformKey)):
        raise _Refused("re-aggregates another aggregate", _RESTORE)
    elif hasattr(value, "children"):
        for child in value.children():
            yield from _row_leaves(child)


def _valid_portable(text: str | None) -> str | None:
    """``text`` in the canonical portable-SQL writer's spelling; ``None`` when it is still not valid portable SQL."""
    written = portable_sql(text) if text is not None else None
    return written if written is not None and portable_problem(written) is None else None


class RenderNote(BaseModel):
    """One rendering finding: what stays SLayer-only, or is left out, and why."""

    dataset_name: str | None = None
    metric_name: str | None = None
    #: The field the finding concerns, if any.
    field_name: str | None = None
    message: str
    category: str = "general"
    severity: Literal["dropped", "info"] = "dropped"
    suggestion: str | None = None


class RenderedDatasets:
    """The datasets a renderer has rendered, by name, in the order an eager rendering registers them; a peer still
    pending is rendered when first looked up. Every access path: ``[name]``, ``in``, :meth:`get`, :meth:`twins`, and
    the whole-map ones (iteration, ``len``, :meth:`items`, :meth:`values`), which render every pending peer first."""

    def __init__(self) -> None:
        self._held: dict[str, RenderedDataset] = {}
        self._order: dict[str, int] = {}
        self._pending: dict[str, None] = {}
        self._render: Callable[[str], None] | None = None

    def defer(self, names: list[str], *, render: Callable[[str], None]) -> None:
        """Render each of ``names`` (eager order) with ``render`` only when it is first looked up."""
        for name in names:
            self._order.setdefault(name, len(self._order))
            self._pending[name] = None
        self._render = render

    def _settle(self, name: str) -> None:
        if name in self._pending and self._render is not None:
            del self._pending[name]  # first: the render looks the name up itself
            try:
                self._render(name)
            except Exception:
                self._pending[name] = None  # every later lookup fails as this one did
                raise

    def _settle_all(self) -> None:
        for name in list(self._pending):  # NOSONAR(S7504) — settling removes names from the dict iterated
            self._settle(name)

    def __setitem__(self, name: str, value: RenderedDataset) -> None:
        self._order.setdefault(name, len(self._order))
        self._held[name] = value

    def __getitem__(self, name: str) -> RenderedDataset:
        self._settle(name)
        return self._held[name]

    def __contains__(self, name: object) -> bool:
        if isinstance(name, str):
            self._settle(name)
        return name in self._held

    def get(self, name: str) -> RenderedDataset | None:
        self._settle(name)
        return self._held.get(name)

    def twins(self, name: str) -> list[str]:
        """The rendered names equal to ``name`` ignoring case (``str.lower``)."""
        for other in [n for n in self._pending if n.lower() == name.lower()]:
            self._settle(other)
        return [n for n in self._held if n.lower() == name.lower()]

    def _ordered(self) -> list[str]:
        self._settle_all()
        return sorted(self._held, key=lambda n: self._order[n])

    def __iter__(self) -> Iterator[str]:
        return iter(self._ordered())

    def __len__(self) -> int:
        self._settle_all()
        return len(self._held)

    def items(self) -> list[tuple[str, RenderedDataset]]:
        return [(n, self._held[n]) for n in self._ordered()]

    def values(self) -> list[RenderedDataset]:
        return [self._held[n] for n in self._ordered()]


class OssieRenderer:
    """Renders the datasets of one datasource as Ossie entities."""

    def __init__(self, *, config: DatasourceConfig, datasets: dict[str, SlayerDataset], selected: list[str],
                 virtual: dict[str, SlayerDataset | Exception], extensions: bool,
                 resolved: dict[str, SlayerDataset | Exception] | None = None) -> None:
        self.config = config
        #: Stored datasets whose Ossie form is their stored entity (the exporter's verbatim ones).
        self.fixed: dict[str, dict[str, Any]] = {}
        #: Stored models whose entity names a rendered document must not reuse.
        self.documents: list[dict[str, Any]] = []
        self.datasets = datasets
        self.selected = selected
        self.extensions = extensions
        self.dialect: SqlDialect = dialect_for_ds_type(config.type)
        self.target = self.dialect.sqlglot_name
        self.token = ossie_token(config.type)
        self.neutral = OssieDialect()
        self.granularities = config.granularity_definitions
        self.virtual = virtual
        self.graph: dict[str, SlayerDataset] = {
            name: r if isinstance(r := (resolved or {}).get(name), SlayerDataset) else d for name, d in datasets.items()}
        for name, rendered in virtual.items():
            if isinstance(rendered, SlayerDataset):
                stored = datasets[name]
                self.graph[name] = rendered.model_copy(update={
                    "metrics": stored.metrics, "relationships": stored.relationships, "aggregations": stored.aggregations,
                })
        #: The alias a dataset's own columns are qualified by while its definitions expand.
        self.own = mint("self", taken={n for d in self.graph.values()
                                       for n in (d.name, *(r.name or r.to for r in d.relationships))})
        self.osi_datasets = RenderedDatasets()
        self.relationships: list[_Relationship] = []
        self.model_metrics: list[dict[str, Any]] = []
        #: Exported dataset-scoped metrics by (home dataset, SLayer name), case-folded: ``(dataset, exported name)``.
        self.exported: dict[tuple[str, str], tuple[str, str]] = {}
        self.notes: list[RenderNote] = []

    def _report(self, message: str, *, severity: Literal["dropped", "info"], category: str, suggestion: str,
                dataset: str | None = None, metric: str | None = None, field: str | None = None) -> None:
        self.notes.append(RenderNote(dataset_name=dataset, metric_name=metric, field_name=field, message=message,
                                     category=category, severity=severity, suggestion=suggestion))

    def _slayer_only(self, message: str, *, dataset: str, metric: str | None = None, field: str | None = None) -> None:
        if self.extensions:
            self._report(f"{message}; it travels only in the SLAYER extension.", severity="info",
                         category="extension_only", suggestion=_RESTORE, dataset=dataset, metric=metric, field=field)
        else:
            self._report(f"{message}; not exported.", severity="dropped", category="slayer_only",
                         suggestion=_WITH_EXTENSIONS, dataset=dataset, metric=metric, field=field)

    def _report_range_keys(self, dataset: SlayerDataset) -> None:
        """Report each range key of ``dataset`` an export without extensions leaves out."""
        if not self.extensions:
            for entry in dataset.range_keys:
                self._slayer_only(f"The {range_key_text(entry)} of {dataset.name!r}", dataset=dataset.name)

    def _lossy(self, message: str, *, dataset: str, metric: str | None = None) -> None:
        if not self.extensions:
            self._report(message, severity="info", category="lossy", suggestion=_LOSSY, dataset=dataset, metric=metric)

    def _missing_datasets(self, needed: set[str]) -> list[str]:
        return sorted(n for n in needed if n not in self.osi_datasets)

    def _needs_suggestion(self, missing: list[str]) -> str:
        outside = [m for m in missing if m in self.datasets and m not in self.selected]
        if outside:
            return f"Add {', '.join(repr(m) for m in outside)} to --datasets."
        return f"Make {', '.join(repr(m) for m in missing)} exportable (see its own report entry)."

    def _fixed_dataset(self, name: str, entity: dict[str, Any]) -> None:
        """A stored dataset as its stored entity holds it; registered so rendered content can reference it."""
        dataset = self.datasets[name]
        self.osi_datasets[name] = RenderedDataset(
            dataset=dataset, graph=self.graph[name], source=entity["source"], structure=ext.SourceStructure(),
            osi_fields={f["name"]: f for f in entity.get("fields") or []}, fields={f.name: f for f in dataset.fields},
            primary_key=list(entity.get("primary_key") or []),
            unique_keys=[list(k) for k in entity.get("unique_keys") or []],
        )

    def _refused_access(self, name: str) -> bool:
        """Whether dataset ``name`` is left out (and reported): its access tags would not travel."""
        if not self.datasets[name].access_tags or self.extensions:
            return False
        self._report_refused_access(name)
        return True

    def _report_refused_access(self, name: str) -> None:
        self._report(f"Dataset {name!r} has access tags; re-importing it without them would make it public, "
                     f"so it is not exported.", severity="dropped", category="access",
                     suggestion="Export with SLAYER extensions so its access tags travel with it.", dataset=name)

    def _dataset(self, name: str) -> None:
        dataset = self.datasets[name]
        if self._refused_access(name):
            return
        try:
            source, structure = self._source(name, dataset)
        except _Refused as refused:
            self._report(f"Dataset {name!r} {refused.reason}; not exported.", severity="dropped", category="dataset",
                         suggestion=refused.suggestion, dataset=name)
            return
        self.osi_datasets[name] = RenderedDataset(dataset=dataset, graph=self.graph[name], source=source, structure=structure)

    def _source(self, name: str, dataset: SlayerDataset) -> tuple[str, ext.SourceStructure]:
        if dataset.source_queries:
            rendered = self.virtual.get(name)
            if not isinstance(rendered, SlayerDataset):
                raise _Refused(f"is query-backed and its query does not render ({rendered})",
                               "Fix the saved query so the dataset runs.")
            rendered_sql = rendered.source_query(self.dialect)
            assert rendered_sql is not None
            return rendered_sql, ext.SourceStructure(
                source_queries=[q.model_dump(mode="json", exclude_none=True) for q in dataset.source_queries],
                query_variables=dict(dataset.query_variables), source_statement=dataset.source_statement,
            )
        table, query = dataset.source_table(self.dialect), dataset.source_query(self.dialect)
        structure = ext.SourceStructure(sql_table=table, source_kind=dataset.source_kind, sql=query,
                                        filters=list(dataset.filters) or None)
        base = ossie_source(table, dialect=self.dialect) if table else query
        if base is None:
            raise _Refused("has no source", "Give the dataset a table or SQL.")
        if not dataset.filters:
            return base, structure
        conditions = [exp.Paren(this=self._own_filter(dataset, f)) for f in dataset.filters]
        relation = (exp.to_table(table, dialect=self.target) if table
                    else exp.Subquery(this=sqlglot.parse_one(base, read=self.target),
                                      alias=exp.TableAlias(this=exp.to_identifier("_src"))))
        query = exp.select("*").from_(relation).where(exp.and_(*conditions))
        return query.sql(dialect=self.target), structure

    def _own_filter(self, dataset: SlayerDataset, predicate: str) -> exp.Expr:
        crossed: set[KeyPath] = set()
        try:
            expanded = expand_derived_refs_sync(sql=predicate, dataset=dataset, alias_path=self.own,
                                                datasets_by_name=self.graph, dialect=self.target,
                                                crossed_paths=crossed)
            tree = sqlglot.parse_one(expanded or predicate, read=self.target)
        except Exception as exc:  # noqa: BLE001 — any expansion failure refuses the dataset
            raise _Refused(f"has a row filter {predicate!r} that does not expand ({exc})",
                           "Fix the filter.") from exc
        if crossed or any(c.table and c.table != self.own for c in tree.find_all(exp.Column)):
            raise _Refused(f"has the row filter {predicate!r}, which reads a joined dataset",
                           "Express the restriction in the dataset's SQL, or apply it as a query filter.")
        return _strip_self(tree, alias=self.own)

    # ---- fields ----

    def _fields(self, name: str) -> None:
        ds = self.osi_datasets[name]
        stored = {c.name: c for c in ds.dataset.fields}
        for field in ds.graph.fields:
            if field.role is not None and field.role.kind == "source":
                continue
            ds.fields[field.name] = stored.get(field.name, field)
            try:
                tree, crossed = self._expand(ds.graph, field)
            except Exception as exc:  # noqa: BLE001 — an unexpandable field is SLayer-only
                self._carry_field(ds, field, reason=f"does not expand to its source ({exc})", needs=set())
                continue
            if crossed:
                needs = {t.name for p in crossed
                         if (t := terminal_dataset(root=ds.graph, path=p, datasets_by_name=self.graph)) is not None}
                self._carry_field(ds, field, reason="reads a joined dataset", needs=needs)
                continue
            portable = _valid_portable(self._portable(ds.dataset, ds.fields[field.name], seen=frozenset()))
            if _nests_windows(tree) or (portable is not None
                                        and _nests_windows(sqlglot.parse_one(portable, read=PORTABLE_READER))):
                self._carry_field(ds, field, reason="holds a window inside a window, which Ossie does not define",
                                  needs=set())
                continue
            ds.osi_fields[field.name] = self._field(ds, field, tree)

    def _carry_field(self, ds: RenderedDataset, field: DatasetField, *, reason: str, needs: set[str]) -> None:
        name = ds.dataset.name
        missing = self._missing_datasets(needs)
        if missing:
            self._report(f"Field {field.name!r} on {name!r} reads {missing}, which are not exported; "
                         f"not exported.", severity="dropped", category="subset",
                         suggestion=self._needs_suggestion(missing), dataset=name)
            return
        self._slayer_only(f"Field {field.name!r} on {name!r} {reason}", dataset=name, field=field.name)
        if self.extensions:
            ds.slayer_fields.append(field.model_copy(deep=True))

    def _expand(self, dataset: SlayerDataset, field: DatasetField) -> tuple[exp.Expr, set[KeyPath]]:
        crossed: set[KeyPath] = set()
        value, predicate = expand_field_definition_parts_sync(
            field=field, dataset=dataset, alias_path=self.own, datasets_by_name=self.graph, dialect=self.target,
            crossed_paths=crossed,
        )
        tree = _strip_self(sqlglot.parse_one(value, read=self.target), alias=self.own)
        if predicate:
            mask = _strip_self(sqlglot.parse_one(predicate, read=self.target), alias=self.own)
            tree = exp.Case(ifs=[exp.If(this=mask, true=tree)])
        return tree, crossed

    def _expression(self, ds: RenderedDataset, field: DatasetField, tree: exp.Expr) -> dict[str, Any]:
        """Each stored form as itself: portable ``sql`` with field paths inlined while every part is portable, each
        dialect entry verbatim; the datasource's own entry is ``tree`` (the native expansion) unless verbatim matches,
        and the only form of a filtered field."""
        stored = ds.fields[field.name]
        native = tree.sql(dialect=self.target)
        if stored.filter is not None:
            return {"nonportable_dialects": [{"dialect": self.token, "expression": native}]}
        own = dialect_entries(stored.expression, self.token)
        verbatim = own[0].expression if own else stored.sql
        if verbatim is not None:
            try:
                if _strip_self(sqlglot.parse_one(verbatim, read=self.target), alias=self.own) == tree:
                    native = verbatim
            except SqlglotError:
                pass
        portable = self._portable(ds.dataset, stored, seen=frozenset())
        others = [{"dialect": e.dialect, "expression": e.expression} for e in (
            stored.expression.nonportable_dialects or [] if isinstance(stored.expression, ExpressionObject) else [])
            if token(e.dialect) != self.token]
        portable = _valid_portable(portable)
        out: dict[str, Any] = {"sql": portable} if portable is not None else {}
        # A field only other dialects' entries define runs by a load's translation: no expansion is stored beside them.
        if own or stored.sql is not None or (portable is None and not others):
            others.append({"dialect": self.token, "expression": native})
        if others:
            out["nonportable_dialects"] = others
        return out

    def _portable(self, dataset: SlayerDataset, field: DatasetField, *, seen: frozenset[str]) -> str | None:
        """``field``'s portable form with each path to a field of ``dataset`` replaced by that field's portable form;
        ``None`` when a part is not portable (a filter, a dialect-only or unconverted field, another dataset)."""
        if field.filter is not None or field.sql is not None or field.name in seen:
            return None
        text = portable_text(field.expression) if field.expression is not None else None
        if text is None:
            return None if field.expression is not None else column_spelling(field.name, dialect=self.dialect)
        try:
            tree = sqlglot.parse_one(text, read=PORTABLE_READER)
        except SqlglotError:
            return None
        if not isinstance(tree, Expression):
            return None
        root = root_scope_field_ids(parsed=tree)
        paths = [col for col in tree.find_all(exp.Column) if id(col) in root and col.table]
        if not paths:
            return text  # nothing to inline: the field's own text
        for col in paths:
            inner = self._portable_path(dataset, col, seen=seen | {field.name})
            if inner is None:
                return None
            col.replace(exp.Paren(this=sqlglot.parse_one(inner, read=PORTABLE_READER)))
        return tree.sql(dialect=PORTABLE_READER)

    def _portable_path(self, dataset: SlayerDataset, col: exp.Column, *, seen: frozenset[str]) -> str | None:
        """The portable form of the field of ``dataset`` that path ``col`` names (each part exactly when quoted, else in
        any case), else ``None``."""
        table = col.args.get("table")
        if not isinstance(table, exp.Identifier) or col.args.get("db") or not isinstance(col.this, exp.Identifier):
            return None
        try:
            own = match_name(name=table.name, declared=[dataset.name], quoted=table.quoted) is not None
            ref = dataset.get_field(col.name, quoted=col.this.quoted) if own else None
        except AmbiguousReferenceError:
            return None
        return self._portable(dataset, ref, seen=seen) if ref is not None else None

    def _field(self, ds: RenderedDataset, field: DatasetField, tree: exp.Expr) -> dict[str, Any]:
        stored = ds.fields[field.name]
        osi_field: dict[str, Any] = {
            "name": field.name,
            "expression": self._expression(ds, field, tree),
        }
        datatype = _datatype(field)
        is_time = stored.dimension.is_time if stored.dimension is not None else None
        if is_time is not None:
            osi_field["dimension"] = {"is_time": is_time}
        if stored.label:
            osi_field["label"] = stored.label
        ai_context = ai_context_data(stored.ai_context)
        description = explicit_description(stored.description, ai_context)
        if description:
            osi_field["description"] = description
        if datatype:
            osi_field["datatype"] = datatype
        if ai_context is not None:
            osi_field["ai_context"] = ai_context
        payload = ext.FieldPayload(entity=field.name, field=ext.FieldContent(
            expression=field.expression, filter=field.filter, datatype=stored.datatype, hidden=stored.hidden,
            format=stored.format, granularity=stored.granularity, time_zone=stored.time_zone,
            allowed_aggregations=stored.allowed_aggregations, meta=slayer_meta(stored.meta),
        ))
        self._extensions(osi_field, stored.nonportable_extensions, payload=payload, dataset=ds.dataset.name,
                         ossie=expression_digest(OSIExpression.model_validate(osi_field["expression"])))
        return osi_field

    def _extensions(self, entity: dict[str, Any], extensions: Any, *, payload: Any, dataset: str,
                    ossie: Any) -> None:
        """Re-emit the entity's valid foreign extensions, then its ``SLAYER`` payload."""
        out = self._foreign(extensions, owner=repr(entity["name"]), dataset=dataset)
        if self.extensions:
            out.append(ext.encode(payload, ossie=ossie))
        if out:
            entity["nonportable_extensions"] = out

    def _foreign(self, entries: Any, *, owner: str, dataset: str | None) -> list[dict[str, Any]]:
        """The valid foreign entries of a recorded list; the malformed ones are reported."""
        out: list[dict[str, Any]] = []
        if entries is None:
            entries = []
        for raw in entries if isinstance(entries, list) else [entries]:
            if isinstance(raw, dict) and ext.is_slayer(raw):
                continue
            entry = (ext.checked(vendor_name=raw["vendor_name"], data=raw["data"])
                     if isinstance(raw, dict) and set(raw) == {"vendor_name", "data"} else None)
            if entry is None:
                self._report(f"Non-portable extension {raw!r} on {owner} is malformed (it needs exactly a "
                             f"non-empty vendor_name and a JSON object data); not exported.", severity="dropped",
                             category="extension", suggestion="Fix or remove it in the entity's metadata.",
                             dataset=dataset)
                continue
            out.append(entry)
        return out

    # ---- keys ----

    def _keys(self, name: str) -> None:
        ds = self.osi_datasets[name]
        plain = {n for n in ds.osi_fields if ds.fields[n].filter is None}
        primary = list(ds.graph.primary_key)
        if primary and self._key_ok(name, primary, plain, kind="primary key"):
            ds.primary_key = primary
        for key in ds.graph.unique_keys:
            if self._key_ok(name, list(key), plain, kind="unique key"):
                ds.unique_keys.append(list(key))

    def _key_ok(self, name: str, key: list[str], plain: set[str], *, kind: str) -> bool:
        bad = [k for k in key if k not in plain]
        if bad:
            self._slayer_only(f"The {kind} {key} of {name!r} names {bad}, which are not plain, unfiltered fields",
                              dataset=name)
        return not bad

    def _is_key(self, name: str, fields: list[str]) -> bool:
        """``fields`` hold a unique key of the dataset: one routing proves, or one the document exports."""
        ds = self.osi_datasets[name]
        return is_key_set_unique(key_fields=fields, unique_key_sets=[*ds.graph.key_sets, *ds.unique_keys])

    # ---- relationships ----

    def _relationship(self, name: str, relationship: DatasetRelationship) -> None:
        label = f"Relationship {relationship.name or relationship.to!r} from {name!r} to {relationship.to!r}"
        if relationship.to in self.osi_datasets and relationship.condition is not None:
            self._conditioned_relationship(name, relationship, label=label)
            return
        shape = self._core_shape(name, relationship)
        if isinstance(shape, _CoreRefusal):
            self._report(f"{label}{shape.message}; not exported.", severity="dropped", category=shape.category,
                         suggestion=shape.suggestion, dataset=name)
            return
        self.relationships.append(shape)
        plain = (relationship.cardinality is not None and relationship.join_type.value == "left"
                 and relationship.name is None and not relationship.trusted)
        if not plain:
            self._lossy(f"{label} ({relationship.cardinality.value if relationship.cardinality else 'no cardinality'}, "
                        f"{relationship.join_type.value}{', named' if relationship.name else ''}"
                        f"{', trusted' if relationship.trusted else ''}) imports back as a plain untrusted "
                        f"{shape.cardinality or 'ManyToOne'} left join.", dataset=name)

    def _core_shape(self, name: str, relationship: DatasetRelationship) -> "_Relationship | _CoreRefusal":
        """``relationship``, declared on ``name``, as Ossie core holds it, or why core cannot."""
        target = relationship.to
        if target not in self.osi_datasets:
            return _CoreRefusal(message=f": {target!r} is not exported", category="subset",
                                suggestion=self._needs_suggestion([target]))
        if relationship.condition is not None:
            return _CoreRefusal(message=" joins on a condition", category="relationship", suggestion=_RESTORE)
        if relationship.cardinality is RelationshipCardinality.MANY_TO_MANY:
            return _CoreRefusal(message=" is many-to-many, which Ossie relationships cannot express",
                                category="relationship", suggestion="Model the bridge as its own dataset with "
                                                                    "many-to-one relationships to both sides.")
        sources = [p[0] for p in relationship.column_pairs]
        targets = [p[1] for p in relationship.column_pairs]
        bad = self._bad_keys(name, target, sources) + self._bad_keys(target, name, targets)
        if bad:
            return _CoreRefusal(message=f" keys on {bad}", category="relationship",
                                suggestion="Key the relationship on unfiltered base fields exported as fields.")
        cardinality = self._ossie_cardinality(relationship, name=name, target=target, sources=sources,
                                              targets=targets)
        if cardinality is None:
            return _CoreRefusal(message=" has no cardinality and its keys are a primary or unique key of neither side",
                                category="relationship", suggestion="Set the relationship's cardinality.")
        return _Relationship(from_dataset=name, to=target, from_columns=sources, to_columns=targets,
                             cardinality=None if cardinality == "ManyToOne" else cardinality,
                             declaration=ext.RelationshipDeclaration(dataset=name, relationship=relationship))

    def _conditioned_relationship(self, name: str, relationship: DatasetRelationship, *, label: str) -> None:
        """Carry a conditioned relationship in the ``SLAYER`` entry, which Ossie core cannot hold."""
        condition = relationship.condition
        assert condition is not None
        written = portable_text(condition) or ", ".join(dialect_tokens(condition))
        if self.extensions:
            self.osi_datasets[name].slayer_relationships.append(relationship)
        self._slayer_only(f"{label} joins on the condition {written!r}, which Ossie relationships cannot express",
                          dataset=name)

    def _ossie_cardinality(self, relationship: DatasetRelationship, *, name: str, target: str, sources: list[str],
                           targets: list[str]) -> str | None:
        """The Ossie ``cardinality`` of ``relationship`` declared on ``name``: its own, else the one its key proofs give
        (the step directions they allow); ``None`` when undeterminable."""
        declared = to_ossie_cardinality(relationship.cardinality)
        if declared is not None:
            return declared
        directions = set(ossie_step_directions(declaring=name, to=target, cardinality=None, declaring_keys=sources,
                                               to_keys=targets, keyed=lambda ds, keys: self._is_key(ds, list(keys))))
        forward, backward = (name, target) in directions, (target, name) in directions
        if forward:
            return "OneToOne" if backward else "ManyToOne"
        return "OneToMany" if backward else None

    def _bad_keys(self, side: str, other: str, keys: list[str]) -> list[str]:
        ds = self.osi_datasets[side]
        return [f"{side}.{k}" for k in keys
                if k not in ds.osi_fields
                or relationship_key_error(dataset=side, target=other, key=k, side=side, fields=ds.graph.fields) is not None]

    # ---- metrics ----

    def _metrics(self, name: str) -> list[RenderedMetric]:
        ds = self.osi_datasets[name]
        out: list[RenderedMetric] = []
        for slayer_metric in ds.graph.metrics:
            label = f"Metric {slayer_metric.name or slayer_metric.expression!r} on {name!r}"
            try:
                key = bind_dataset_expression(slayer_metric.text, dataset=ds.graph, datasets=list(self.graph.values()),
                                              dialect=self.target, granularities=self.granularities)
            except Exception as exc:  # noqa: BLE001 — an unbindable metric travels verbatim
                self._carry_metric(ds, slayer_metric, label=f"{label} does not bind ({exc})", needs=set())
                continue
            needs = self._read_datasets(ds.graph, key)
            try:
                metric = self._classify(ds, slayer_metric, key)
            except _Refused as refused:
                self._carry_metric(ds, slayer_metric, label=f"{label} {refused.reason}", needs=needs)
                continue
            missing = self._missing_datasets(needs)
            if missing:
                self._report(f"{label} reads {missing}, which are not exported; not exported.",
                             severity="dropped", category="subset", suggestion=self._needs_suggestion(missing),
                             dataset=name, metric=slayer_metric.name)
                continue
            out.append(metric)
        return out

    def _carry_metric(self, ds: RenderedDataset, metric: DatasetMetric, *, label: str, needs: set[str]) -> None:
        name = ds.dataset.name
        missing = self._missing_datasets(needs)
        if missing:
            self._report(f"{label}; it reads {missing}, which are not exported; not exported.",
                         severity="dropped", category="subset", suggestion=self._needs_suggestion(missing),
                         dataset=name, metric=metric.name)
            return
        self._slayer_only(label, dataset=name, metric=metric.name)
        if self.extensions:
            ds.slayer_metrics.append(metric.model_copy(deep=True))

    def _read_datasets(self, home: SlayerDataset, key: ValueKey) -> set[str]:
        out: set[str] = set()
        for leaf in walk_value_keys(key):
            if isinstance(leaf, (FieldKey, FieldSqlKey, StarKey)):
                owner = terminal_dataset(root=home, path=leaf.path, datasets_by_name=self.graph)
                if owner is not None:
                    out.add(owner.name)
        return out

    def _classify(self, ds: RenderedDataset, metric: DatasetMetric, key: ValueKey) -> RenderedMetric:
        if any(isinstance(k, TransformKey) for k in walk_value_keys(key)):
            raise _Refused("is a transform, which Ossie metrics exclude", _RESTORE)
        aggregates = list(_outermost_aggregates(key))
        if not aggregates:
            raise _Refused("has no aggregate", _RESTORE)
        readers: list[str] = []
        for agg in aggregates:
            readers.append(self._aggregate_reader(ds, agg))
        readers += [self._field_reader(ds, leaf) for leaf in _window_key_leaves(key)]
        portable = not any(a.agg in _DIALECT_ONLY_AGGREGATIONS for a in aggregates) and not any(
            isinstance(k, TimeTruncKey) and isinstance(k.granularity, CustomGranularity) for k in walk_value_keys(key))
        ansi = any(a.agg in _ANSI_ONLY_AGGREGATIONS for a in aggregates)
        if ansi and not portable:
            raise _Refused("uses ARRAY_AGG, which exports only as an ANSI_SQL entry, beside a construct only a "
                           f"{self.token} entry holds", _RESTORE)
        scoped = len(set(readers)) == 1
        try:
            tree = self._render(ds.graph, _instant_comparisons(key), scoped=scoped, portable=portable or ansi)
        except Exception as exc:  # noqa: BLE001 — anything the shared renderer refuses stays SLayer-only
            raise _Refused(f"does not render as standard SQL ({exc})", _RESTORE) from exc
        if _nests_windows(tree):
            raise _Refused("holds a window inside a window, which Ossie does not define", _RESTORE)
        if not portable:
            self._check_dialect_entry(self.graph[readers[0]] if scoped else ds.graph, tree)
        return RenderedMetric(home=ds.dataset.name, metric=metric, scope="dataset" if scoped else "model",
                       dataset=readers[0], tree=tree, portable=portable and not ansi, ansi=ansi)

    def _check_dialect_entry(self, receiver: SlayerDataset, tree: exp.Expr) -> None:
        """Refuse a dialect entry SLayer cannot read back on ``receiver``, or that calls SLayer's own registered
        functions."""
        registered = sorted(_calls(tree) & self.dialect.slayer_registered_functions)
        if registered:
            raise _Refused(f"renders on {self.token} only through SLayer's own functions {registered}", _RESTORE)
        try:
            bind_dataset_expression(tree.sql(dialect=self.target), dataset=receiver, datasets=list(self.graph.values()),
                                    dialect=self.target, granularities=self.granularities)
        except Exception as exc:  # noqa: BLE001 — any failure means load could not read the entry
            raise _Refused(f"renders on {self.token} only as SQL SLayer cannot read back "
                           f"({str(exc).splitlines()[0]})", _RESTORE) from exc

    def _aggregate_reader(self, ds: RenderedDataset, agg: AggregateKey) -> str:
        """The one dataset ``agg`` reads, or refused."""
        _refuse_slayer_only(agg)
        inputs = [agg.source, *(v for _, v in agg.kwargs), *agg.order, *([agg.filter] if agg.filter else [])]
        leaves = [leaf for value in inputs for leaf in _row_leaves(value)]
        paths = {leaf.path for leaf in leaves} or {()}
        if len(paths) != 1:
            raise _Refused("has an aggregate reading several datasets", _RESTORE)
        (path,) = paths
        owner = terminal_dataset(root=ds.graph, path=path, datasets_by_name=self.graph)
        if owner is None or not self._unique_route(ds.graph, path):
            raise _Refused("reads a dataset it reaches by more than one relationship route", _RESTORE)
        for leaf in leaves:
            self._refuse_slayer_only_field(owner, leaf)
        return owner.name

    def _field_reader(self, ds: RenderedDataset, leaf: FieldKey | FieldSqlKey) -> str:
        """The dataset a window's key field lives on, or refused."""
        owner = terminal_dataset(root=ds.graph, path=leaf.path, datasets_by_name=self.graph)
        if owner is None or not self._unique_route(ds.graph, leaf.path):
            raise _Refused("reads a dataset it reaches by more than one relationship route", _RESTORE)
        self._refuse_slayer_only_field(owner, leaf)
        return owner.name

    def _refuse_slayer_only_field(self, owner: SlayerDataset, leaf: FieldKey | FieldSqlKey | StarKey) -> None:
        leaf_name = leaf.leaf if isinstance(leaf, FieldKey) else getattr(leaf, "field_name", None)
        exported = self.osi_datasets.get(owner.name)
        if leaf_name is not None and exported is not None and leaf_name not in exported.osi_fields:
            raise _Refused(f"reads the SLayer-only field {leaf_name!r}", _RESTORE)

    def _unique_route(self, home: SlayerDataset, path: KeyPath) -> bool:
        try:
            chain = walk(judge_revisits=True, root=home, path=path, datasets_by_name=self.graph)
        except SlayerError:
            return False
        if chain is None:
            return False
        for hop in chain:
            src, dst = self.graph.get(hop.source_dataset), self.graph.get(hop.to)
            if src is None or dst is None:  # a synthetic hop (a list's elements) has no Ossie route
                return False
            edges = [(src.name, j) for j in src.relationships if j.to == dst.name]
            edges += [(dst.name, j) for j in dst.relationships if j.to == src.name]
            if len(edges) != 1 or isinstance(self._core_shape(*edges[0]), _CoreRefusal):
                return False
        return True

    # ---- metric rendering ----

    def _ident(self, name: str, names: list[str]) -> exp.Identifier:
        ambiguous = sum(n.lower() == name.lower() for n in names) > 1
        ident = exp.to_identifier(name)
        if ambiguous:
            ident.set("quoted", True)
        return ident

    def _ref(self, home: SlayerDataset, leaf: FieldKey | FieldSqlKey, *, scoped: bool) -> exp.Column:
        owner = terminal_dataset(root=home, path=leaf.path, datasets_by_name=self.graph)
        assert owner is not None
        name = leaf.leaf if isinstance(leaf, FieldKey) else leaf.field_name
        column = exp.Column(this=self._ident(name, list(self.osi_datasets[owner.name].osi_fields)))
        if not scoped:
            column.set("table", self._ident(owner.name, self.osi_datasets.twins(owner.name)))
        return column

    def _render(self, home: SlayerDataset, key: ValueKey, *, scoped: bool, portable: bool) -> exp.Expr:
        dialect = self.neutral if portable else self.dialect
        field_type = dataset_field_type(dataset=home, datasets_by_name=self.graph)

        def slotted(leaves: list[FieldKey | FieldSqlKey]) -> AliasFacilities:
            slots = {leaf: f"s{i}" for i, leaf in enumerate(leaves)}
            return AliasFacilities(slotted_kinds=(FieldKey, FieldSqlKey), slot_id_by_key=slots,
                                   value_by_slot_id={s: self._ref(home, k, scoped=scoped) for k, s in slots.items()})

        def row(value: ValueKey) -> Expression:
            leaves = [k for k in walk_value_keys(value) if isinstance(k, (FieldKey, FieldSqlKey))]
            return _ossie_division(render_value_key(key=value, ctx=RenderContext(
                dialect=dialect, aliases=slotted(leaves), field_type=field_type)))

        def param(value: Any) -> Expression:
            if isinstance(value, (FieldKey, FieldSqlKey)):
                return row(value)
            return render_value_key(key=LiteralKey(value=value), ctx=RenderContext(dialect=dialect))

        def aggregate(agg: AggregateKey) -> Expression:
            owner = aggregation_owner(root=home, source=agg.source, datasets_by_name=self.graph)
            definition = aggregation_definition(owner=owner, agg=agg.agg)
            rendered = render_aggregate(AggregateSpec(
                aggregation=agg.agg,
                value=None if isinstance(agg.source, StarKey) else row(agg.source),
                bindings={name: param(value) for name, value in agg.kwargs},
                input_type=aggregation_source_type(agg.source, field_type=field_type),
                expression=None if agg.distinct or agg.order else rendered_expression(agg=agg.agg,
                                                                                       definition=definition),
                distinct=agg.distinct,
                order=tuple(ArrayAggOrder(value=row(o), descending=d, nulls_first=n)
                            for o, d, n in zip(agg.order, agg.descending, agg.nulls_first)),
                mask=row(agg.filter) if agg.filter is not None and filters_rows(agg) else None,
            ), dialect=dialect)
            rendered.meta[_AGGREGATE_MARK] = True
            return rendered

        return _ossie_division(render_value_key(key=key, ctx=RenderContext(
            dialect=dialect, aliases=slotted(list(dict.fromkeys(_window_key_leaves(key)))),
            composites=CompositeFacilities(agg_builder=aggregate), field_type=field_type)))

    # ---- naming and placement ----

    def _name_entities(self, metrics: list[RenderedMetric]) -> None:
        scopes = self._field_scopes()
        dataset_scoped = [m for m in metrics if m.scope == "dataset"]
        for metric in (m for m in dataset_scoped if m.dataset == m.home):
            metric.name = scopes[metric.home].allocate(metric.metric.name or "measure")
        for metric in (m for m in dataset_scoped if m.dataset != m.home):
            metric.name = scopes[metric.dataset].allocate(f"{metric.home}_{metric.metric.name or 'measure'}")
        self._name_document_entities([m for m in metrics if m.scope == "model"])

    def _field_scopes(self) -> dict[str, _Names]:
        scopes: dict[str, _Names] = {}
        for name, ds in self.osi_datasets.items():
            scopes[name] = _Names()
            for field in ds.osi_fields:
                scopes[name].allocate(field)
            for metric in (self.fixed.get(name) or {}).get("metrics") or []:
                scopes[name].allocate(str(metric.get("name")))
        return scopes

    def _name_document_entities(self, dataset_metrics: list[RenderedMetric]) -> None:
        """Explicitly named relationships first, then model metrics, then the remaining relationships."""
        document = _Names()
        for doc in self.documents:
            for taken in [*(doc.get("relationships") or []), *(doc.get("metrics") or [])]:
                document.allocate(taken["name"])
        for rel in self.relationships:
            explicit = rel.declaration.relationship.name
            if explicit:
                rel.name = document.allocate(explicit)
        for metric in dataset_metrics:
            metric.name = document.allocate(metric.metric.name or "measure")
        for rel in self.relationships:
            if not rel.name:
                rel.name = document.allocate(f"{rel.from_dataset}_{rel.to}")

    def _referenced(self, home: SlayerDataset, ref: Ref | DottedRef) -> tuple[str, str] | None:
        """The exported dataset-scoped metric ``ref`` (a metric reference of ``home``) names: ``(dataset, name)``."""
        parts: tuple[str, ...] = (ref.name,) if isinstance(ref, Ref) else ref.parts
        path, leaf = parts[:-1], parts[-1]
        owner = terminal_dataset(root=home, path=path, datasets_by_name=self.graph) if path else home
        target = owner.get_metric(leaf) if owner is not None else None
        if target is None or target.name is None:
            return None
        return self.exported.get((owner.name.casefold(), target.name.casefold()))  # type: ignore[union-attr]

    def _with_agg(self, metric: RenderedMetric) -> exp.Expr | None:
        """A model-scoped metric with each reference to an exported dataset-scoped metric written ``AGG(d.m)``
        (Ossie's only way to refer to one); ``None`` when it has none or does not re-render."""
        home = self.graph[metric.home]
        text = metric.metric.text
        try:
            parsed, spans = reference_spans(text)
        except ValueError:
            return None
        found = [(spans[id(r)], hit) for r in walk_parsed_refs(parsed)
                 if isinstance(r, (Ref, DottedRef)) and id(r) in spans and (hit := self._referenced(home, r))]
        if not found or str(_SENTINEL) in text:
            return None
        aggs: dict[str, tuple[str, str]] = {}
        for k, ((start, end), hit) in enumerate(sorted(found, key=lambda f: f[0][0], reverse=True)):
            aggs[str(_SENTINEL + k)] = hit
            text = f"{text[:start]}({_SENTINEL + k}){text[end:]}"
        try:
            key = bind_dataset_expression(text, dataset=home, datasets=list(self.graph.values()), dialect=self.target,
                                          granularities=self.granularities)
            tree = self._render(home, _instant_comparisons(key), scoped=False, portable=metric.portable or metric.ansi)
        except Exception:  # noqa: BLE001 — the expanded form stands
            return None
        for literal in tree.find_all(exp.Literal):
            if (hit := aggs.get(literal.this)) is not None:
                dataset, name = hit
                literal.replace(exp.Agg(this=exp.Column(
                    this=self._ident(name, list(self.osi_datasets[dataset].osi_fields)),
                    table=self._ident(dataset, self.osi_datasets.twins(dataset)))))
        return tree

    def _metric_tree(self, metric: RenderedMetric) -> exp.Expr:
        return (self._with_agg(metric) if metric.scope == "model" else None) or metric.tree

    def _counts_no_dataset(self, metric: RenderedMetric) -> bool:
        """Whether a model-scoped metric's Ossie form holds a ``COUNT(*)``, which names no dataset there."""
        return metric.scope == "model" and any(
            isinstance(count.this, exp.Star) for count in self._metric_tree(metric).find_all(exp.Count))

    def _metric_expression(self, metric: RenderedMetric) -> dict[str, Any]:
        """The metric's Ossie expression: portable SQL where its rendering is portable, else its dialect entry."""
        tree = self._metric_tree(metric)
        if metric.ansi:
            return {"nonportable_dialects": [{"dialect": ANSI_SQL, "expression": tree.sql(dialect=_ANSI_WRITER)}]}
        portable = _valid_portable(tree.sql(dialect=PORTABLE_READER)) if metric.portable else None
        return {"sql": portable} if portable is not None else {
            "nonportable_dialects": [{"dialect": self.token, "expression": tree.sql(dialect=self.target)}]}

    def _place(self, metric: RenderedMetric) -> None:
        slayer_metric = metric.metric
        if self._counts_no_dataset(metric):
            self._carry_metric(self.osi_datasets[metric.home], slayer_metric, needs=set(), label=(
                f"Metric {slayer_metric.name!r} on {metric.home!r} counts rows with * in a metric over several "
                f"datasets, where Ossie's COUNT(*) names no dataset"))
            return
        expression = self._metric_expression(metric)
        entity: dict[str, Any] = {"name": metric.name, "expression": expression}
        ai_context = ai_context_data(slayer_metric.ai_context)
        description = explicit_description(slayer_metric.description, ai_context)
        if description:
            entity["description"] = description
        if slayer_metric.datatype is not None and slayer_metric.datatype.value in OSSIE_DATATYPES:
            entity["datatype"] = slayer_metric.datatype.value
        if ai_context is not None:
            entity["ai_context"] = ai_context
        payload = ext.MetricPayload(entity=metric.name, dataset=metric.home, metric=slayer_metric.model_copy(
            update={"meta": slayer_meta(slayer_metric.meta)}))
        self._extensions(entity, slayer_metric.nonportable_extensions, payload=payload, dataset=metric.home,
                         ossie=expression_digest(OSIExpression.model_validate(expression)))
        if metric.scope == "dataset":
            self.osi_datasets[metric.dataset].metrics.append(entity)
            relocated = metric.dataset != metric.home
        else:
            self.model_metrics.append(entity)
            relocated = metric.home not in self._read_osi_datasets(metric)
        if relocated:
            self._lossy(f"Metric {slayer_metric.name!r} on {metric.home!r} is exported as metric {metric.name!r} "
                        f"{'on ' + repr(metric.dataset) if metric.scope == 'dataset' else 'of the model'} and "
                        f"imports back there.", dataset=metric.home, metric=slayer_metric.name)

    def _read_osi_datasets(self, metric: RenderedMetric) -> set[str]:
        return {c.table for c in metric.tree.find_all(exp.Column) if c.table}

    def _dataset_entity(self, ds: RenderedDataset) -> dict[str, Any]:
        dataset = ds.dataset
        entity: dict[str, Any] = {"name": dataset.name, "source": ds.source}
        if ds.primary_key:
            entity["primary_key"] = ds.primary_key
        if ds.unique_keys:
            entity["unique_keys"] = ds.unique_keys
        ai_context = ai_context_data(dataset.ai_context)
        description = explicit_description(dataset.description, ai_context)
        if description:
            entity["description"] = description
        if ai_context is not None:
            entity["ai_context"] = ai_context
        if ds.osi_fields:
            entity["fields"] = list(ds.osi_fields.values())
        if ds.metrics:
            entity["metrics"] = ds.metrics
        payload = ext.DatasetPayload(
            entity=dataset.name, source=ds.structure, hidden=dataset.hidden, access_tags=list(dataset.access_tags),
            default_time_dimension=dataset.default_time_dimension, meta=slayer_meta(dataset.meta),
            aggregations=list(dataset.aggregations),
            fields=[DatasetField.model_validate(c.model_dump(exclude=_EXCLUDED_FIELD_FIELDS))
                     for c in ds.slayer_fields],
            metrics=ds.slayer_metrics,
            enforced_keys=[list(k) for k in dataset.enforced_keys],
            enforced_not_null=list(dataset.enforced_not_null),
            # The keys core cannot hold (a member is not a plain, unfiltered core field).
            primary_key=list(dataset.primary_key) if list(dataset.primary_key) != ds.primary_key else [],
            unique_keys=[list(k) for k in dataset.unique_keys if list(k) not in ds.unique_keys],
            document_index=self._exported_document_index(ds),
            relationships=list(ds.slayer_relationships), range_keys=list(dataset.range_keys),
        )
        self._report_range_keys(dataset)
        self._extensions(entity, dataset.nonportable_extensions, payload=payload, dataset=dataset.name,
                         ossie=source_digest(ds.source, reader=self.target))
        return entity

    def _exported_document_index(self, ds: RenderedDataset) -> DatasetDocumentIndex | None:
        """The dataset's document index when every field it names is exported; else ``None``, reported dropped."""
        index = ds.dataset.document_index
        if index is None or not self.extensions:
            return index
        exported = {*ds.osi_fields, *(f.name for f in ds.slayer_fields)}
        missing = sorted({index.content, index.title, index.url, index.id} - exported - {None})
        if not missing:
            return index
        name = ds.dataset.name
        self._report(f"The document index of {name!r} names {missing}, which are not exported; not exported.",
                     severity="dropped", category="subset", suggestion="Export the datasets its fields read.",
                     dataset=name)
        return None

    def _relationship_entity(self, rel: _Relationship) -> dict[str, Any]:
        entity: dict[str, Any] = {"name": rel.name, "from": rel.from_dataset, "to": rel.to,
                                  "from_columns": rel.from_columns, "to_columns": rel.to_columns}
        if rel.cardinality is not None:
            entity["cardinality"] = rel.cardinality
        declared = rel.declaration.relationship
        if (ai_context := ai_context_data(declared.ai_context)) is not None:
            entity["ai_context"] = ai_context
        declaration = rel.declaration.model_copy(
            update={"relationship": declared.model_copy(update={"meta": slayer_meta(declared.meta)})})
        self._extensions(entity, declared.nonportable_extensions,
                         payload=ext.RelationshipPayload(entity=rel.name, declarations=[declaration]),
                         dataset=rel.from_dataset, ossie=ext.relationship_digest(
                             from_dataset=rel.from_dataset, to=rel.to, from_columns=rel.from_columns,
                             to_columns=rel.to_columns, cardinality=rel.cardinality))
        return entity


class Admission(BaseModel):
    """What of one dataset Ossie core holds, as the export renders it; everything else is SLayer-only."""

    #: Core expression of each field core holds, by name.
    fields: dict[str, dict[str, Any]] = {}
    #: Core expression of each metric core holds on the dataset itself, by name.
    metrics: dict[str, dict[str, Any]] = {}
    #: Core expression of each dataset-scoped metric by the dataset core holds it on and its name, relocated ones
    #: included.
    placed: dict[tuple[str, str], dict[str, Any]] = {}
    #: Metrics the rendering makes model-scoped metrics of the document.
    model_scoped: list[str] = []
    #: What the rendering keeps SLayer-only or leaves out, and why.
    notes: list[RenderNote] = []
    #: Core ``(from, to, from_columns, to_columns)`` of each relationship core holds, by its position.
    relationships: dict[int, tuple[str, str, list[str], list[str]]] = {}
    primary_key: list[str] = []
    unique_keys: list[list[str]] = []


def admission(dataset: SlayerDataset, *, config: DatasourceConfig, source: str | dict[str, Any], peers: Mapping[str, SlayerDataset],
              stored: Mapping[str, dict[str, Any]]) -> Admission:
    """``dataset`` (stored with core ``source``) rendered among its datasource's other datasets ``peers``, those
    ``stored`` already as their stored entities; a peer is rendered only when the rendering reads it."""
    others = {n: d for n, d in peers.items() if n != dataset.name}
    renderer = OssieRenderer(config=config, datasets={**others, dataset.name: dataset}, selected=[dataset.name],
                             virtual={}, extensions=True)

    def render(name: str) -> None:
        if name in stored:
            renderer._fixed_dataset(name, stored[name])
            return
        renderer._dataset(name)
        if name in renderer.osi_datasets:
            renderer._fields(name)
            renderer._keys(name)

    renderer.osi_datasets.defer(list(others), render=render)
    renderer.osi_datasets[dataset.name] = RenderedDataset(dataset=dataset, graph=renderer.graph[dataset.name],
                                                          source=source, structure=ext.SourceStructure())
    renderer._fields(dataset.name)
    renderer._keys(dataset.name)
    for relationship in dataset.relationships:
        renderer._relationship(dataset.name, relationship)
    held = renderer.osi_datasets[dataset.name]
    shapes = {i: (r.from_dataset, r.to, r.from_columns, r.to_columns) for r in renderer.relationships
              for i, own in enumerate(dataset.relationships) if r.declaration.relationship is own}
    rendered = renderer._metrics(dataset.name)
    placed = {(m.dataset, m.metric.name): renderer._metric_expression(m) for m in rendered
              if m.scope == "dataset" and m.metric.name}
    return Admission(fields={n: f["expression"] for n, f in held.osi_fields.items()},
                     metrics={n: e for (d, n), e in placed.items() if d == dataset.name}, placed=placed,
                     model_scoped=[m.metric.name for m in rendered if m.scope == "model" and m.metric.name],
                     notes=[n for n in renderer.notes if n.dataset_name == dataset.name],
                     relationships=shapes, primary_key=held.primary_key, unique_keys=held.unique_keys)
