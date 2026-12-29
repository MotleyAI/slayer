"""A LookML view as a hidden SLayer dataset: dimensions as fields, measures as metrics (``importers/lookml-import``)."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Mapping
from typing import Any, Literal

import sqlglot
from pydantic import BaseModel, ConfigDict, Field
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.enums import DataType, NUMERIC_DATATYPES
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.names import name_taken
from slayer.core.query import render_probe_text
from slayer.core.refs import functional_agg_text
from slayer.core.vocabulary import query_source
from slayer.importers.aggregates import OperandPolicy, Unconvertible, convert_aggregates
from slayer.importers.column_types import (
    LiveDatasource, LiveSource, Typed, contradiction_note, contradicts, implied_type, offline_note, untyped_message,
)
from slayer.importers.metrics import metric_problems
from slayer.importers.physical import PhysicalIndex, finished_fields, raw_name, unreadable_fields
from slayer.lookml import timeframes
from slayer.lookml.expressions import Folder, Refused, bare_identifier, parses, wrapped
from slayer.lookml.filters import FilterKind, FilterRefused, condition
from slayer.lookml.liquid import LiquidRefused, Templated, Variable, claim, has_liquid, translate
from slayer.lookml.models import LookmlModel, LookmlView
from slayer.lookml.refs import Ref, find_refs, replace_refs
from slayer.lookml.report import LookmlImportReport, fragment
from slayer.sql.dialects import SqlDialect
from slayer.sql.ossie_source import ossie_source
from slayer.sql.render.parse import is_read_only_query

_TABLE = "__lkml_table__"
_DECLARED: dict[str, DataType] = {
    "string": DataType.STRING, "zipcode": DataType.STRING, "number": DataType.FLOAT, "yesno": DataType.BOOLEAN,
    "date": DataType.DATE, "time": DataType.DATETIME, "date_time": DataType.DATETIME, "tier": DataType.STRING,
}
_FILTER_KINDS: dict[str, FilterKind] = {"number": "number", "yesno": "yesno", "date": "date", "time": "date",
                                        "date_time": "date"}
_AGGREGATIONS = {"count_distinct": "count_distinct", "sum": "sum", "average": "avg", "min": "min", "max": "max",
                 "median": "median", "percentile": "percentile"}
_DISTINCT = {"sum_distinct": "sum", "average_distinct": "avg", "median_distinct": "median",
             "percentile_distinct": "percentile"}
_EXPRESSION_TYPES = ("number", "string", "date", "yesno")
_RESULT_TYPES = ("percent_of_total", "running_total", "percent_of_previous")
_PERSISTENCE = ("persist_for", "datagroup_trigger", "sql_trigger_value", "materialized_view", "increment_key",
                "increment_offset", "cluster_keys", "partition_keys", "indexes", "distribution", "sortkeys",
                "distribution_style", "publish_as_db_view", "create_process", "sql_create", "interval_trigger")
_FORMATS: dict[str, dict[str, Any]] = {
    "usd": {"type": NumberFormatType.CURRENCY, "precision": 2}, "usd_0": {"type": NumberFormatType.CURRENCY, "precision": 0},
    "gbp": {"type": NumberFormatType.CURRENCY, "precision": 2, "symbol": "£"},
    "gbp_0": {"type": NumberFormatType.CURRENCY, "precision": 0, "symbol": "£"},
    "eur": {"type": NumberFormatType.CURRENCY, "precision": 2, "symbol": "€"},
    "eur_0": {"type": NumberFormatType.CURRENCY, "precision": 0, "symbol": "€"},
    "id": {"type": NumberFormatType.INTEGER},
    **{f"decimal_{n}": {"type": NumberFormatType.FLOAT, "precision": n} for n in range(5)},
    **{f"percent_{n}": {"type": NumberFormatType.PERCENT, "precision": n} for n in range(5)},
}
#: Keys of a field this importer reads; any other is kept in ``meta`` and reported.
_FIELD_KEYS = frozenset({
    "name", "type", "sql", "primary_key", "label", "description", "hidden", "group_label", "value_format_name",
    "tiers", "style", "case", "timeframes", "intervals", "sql_start", "sql_end", "datatype", "convert_tz",
    "filters", "sql_distinct_key", "percentile", "list_field", "based_on", "based_on_time", "period", "kind",
    "allowed_values", "default_value", "suggestions", "suggest_dimension", "suggest_explore", "suggestable",
    "full_suggestions", "can_filter", "view_label", "group_item_label", "alpha_sort", "required_access_grants",
})
_ADAPTED = {
    "percent_of_total": ("as its measure over that measure's total across every row passing the query's filters; "
                         "Looker divides by the total of the rows its result shows, which differs when the result "
                         "is limited or a row total is shown"),
    "running_total": ("as its measure accumulated along the query's time dimension, within each group of the other "
                      "dimensions; Looker accumulates down the result in its sort order, so a query sorted otherwise "
                      "or without a time dimension reads differently (a query without one fails)"),
    "percent_of_previous": ("as 100 times its measure over its value in the previous time bucket present, within "
                            "each group of the other dimensions; Looker compares with the previous row in its sort "
                            "order, so a query sorted otherwise or without a time dimension reads differently (a "
                            "query without one fails)"),
}


class Name(BaseModel):
    """A LookML field of a view as SLayer reads it."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["field", "metric", "bucket"]
    name: str
    granularity: str | None = None
    filter_kind: FilterKind | None = None
    #: The period a filter on this bucket matches whole; ``""`` when SLayer has none.
    filter_period: str | None = None

    def condition(self, value: str, *, path: str) -> str:
        """Looker filter ``value`` on this name, read at ``path``, as a SLayer condition."""
        if self.filter_period == "":
            raise FilterRefused("SLayer has no period for this bucket")
        operand = f"date_trunc('{self.filter_period}', {path})" if self.filter_period else path
        return condition(value, field=operand, kind=self.filter_kind or "string")


class CrossItem(BaseModel):
    """A dimension or measure reading another view: it imports on each explore holding both."""

    kind: Literal["dimension", "measure"]
    name: str
    entry: dict[str, Any]
    reads: list[str]


class DerivedSource(BaseModel):
    """A native derived table: the query over an explore its rows are."""

    explore: str
    columns: list[tuple[str, str]] = Field(default_factory=list)
    filters: list[dict[str, str]] = Field(default_factory=list)
    derived_columns: list[tuple[str, str]] = Field(default_factory=list)
    limit: int | None = None
    refused: str | None = None


class Context(BaseModel):
    """What every view of one model's import shares."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    model: LookmlModel
    data_source: str
    dialect: SqlDialect | None
    live: LiveDatasource
    report: LookmlImportReport
    folder: Folder
    templated: Callable[[str, str | None, str], Templated | None]
    table_of: Callable[[str], tuple[str, list[Variable]] | None]
    offline_noted: set[str] = Field(default_factory=set)

    @property
    def sqlglot(self) -> str | None:
        return self.dialect.sqlglot_name if self.dialect is not None else None

    @property
    def token(self) -> str | None:
        return self.sqlglot.upper() if self.sqlglot is not None else None

    @property
    def week_start(self) -> int:
        day = str(self.model.settings.get("week_start_day", "monday")).lower()
        return timeframes.WEEK_DAYS.index(day) if day in timeframes.WEEK_DAYS else 0

    @property
    def fiscal_offset(self) -> int:
        try:
            return int(self.model.settings.get("fiscal_month_offset", 0)) % 12
        except (TypeError, ValueError):
            return 0


class _Policy(OperandPolicy):
    """A measure's raw SQL aggregates: a bare reference aggregates its field, anything else a hidden helper."""

    sql_residual = True

    def __init__(self, build: "ViewBuild", *, measure: str, markers: Mapping[str, str]) -> None:
        super().__init__()
        self.build = build
        self.measure = measure
        self.markers = markers
        self.used: list[tuple[str, str]] = []

    def operand(self, operand: exp.Expr, *, mask: exp.Expr | None, agg: str) -> str:
        name = self._operand(operand, mask=mask)
        self.used.append((name, agg))
        return name

    def _operand(self, operand: exp.Expr, *, mask: exp.Expr | None) -> str:
        if isinstance(operand, exp.Column) and mask is None and not operand.table:
            marker = self.markers.get(operand.name)
            if marker is None:
                return self.build.reader(operand.this)
            found = self.build.names.get(marker)
            if found is None:
                raise Unconvertible(f"it reads {marker!r}, no field of view {self.build.view.name!r}")
            if found.kind == "metric":
                raise Unconvertible(f"it aggregates the measure {marker!r}")
            if found.kind == "field":
                return found.name
        return self.build.helper(self.measure, sql=self._native(operand), predicate=self._native(mask) if mask else None)

    def _native(self, node: exp.Expr) -> str:
        text = node.sql(dialect=self.build.ctx.sqlglot)
        for marker, name in self.markers.items():
            text = text.replace(marker, wrapped(self.build.native(name)))
        return text

    def residual(self, node: exp.Column) -> str | None:
        marker = self.markers.get(node.name) if not node.table else None
        found = self.build.names.get(marker) if marker is not None else None
        return found.name if found is not None and found.kind == "metric" else None

    def condition(self, predicate: exp.Expr) -> str:
        return self.build.helper(self.measure, sql=self._native(predicate), boolean=True)


class ViewBuild:
    """One view while it is converted; ``finish`` turns it into its dataset."""

    def __init__(self, view: LookmlView, *, ctx: Context, dataset_name: str) -> None:
        self.view = view
        self.ctx = ctx
        self.dataset_name = dataset_name
        self.dims = {d["name"]: d for d in view.named("dimensions")}
        self.groups = {g["name"]: g for g in view.named("dimension_groups")}
        self.measures = {m["name"]: m for m in view.named("measures")}
        self.fields: list[DatasetField] = []
        self.metrics: list[DatasetMetric] = []
        self.names: dict[str, Name] = {}
        self.cross: list[CrossItem] = []
        self.declared: dict[str, tuple[Typed, bool]] = {}
        self.sources: dict[str, list[tuple[str, str]]] = defaultdict(list)
        self.helpers: dict[tuple[str, str | None, bool], str] = {}
        self.cache: dict[str, str] = {}
        self.timeframe_of: dict[str, tuple[str, str]] = {}
        self.interval_of: dict[str, tuple[str, str]] = {}
        self.group_values: dict[str, str] = {}
        self.used: set[str] = set()
        self.primary_key: str | None = None
        self.variables: dict[str, Any] = {}
        self.liquid: dict[str, Variable] = {}
        self.source: str | None = None
        self.live: LiveSource | None = None
        self.derived: DerivedSource | None = None
        self.dropped = False
        self.meta: dict[str, Any] = {}
        self.carriers: dict[str, str] = {}
        self.table_text: str | None = None
        self.prepared = False
        #: Metrics validated as the metric they wrap (the order-free forms), and each metric's report note.
        self.checked_as: dict[str, str] = {}
        self.notes: dict[str, tuple[Any, str, str, dict[str, Any]]] = {}

    # -- report --------------------------------------------------------------------------------------------------
    def report(self, severity: Any, category: str, message: str, *, field: str | None = None,
               entry: dict[str, Any] | None = None, kind: str = "dimension") -> None:
        self.ctx.report.add(severity, category, message, model=self.ctx.model.name, view=self.view.name, field=field,
                            dataset_name=self.dataset_name, file=self.view.file, fragment=fragment(entry, kind=kind))

    def drop_field(self, name: str, reason: str, *, entry: dict[str, Any] | None, kind: str) -> None:
        self.report("dropped", f"{kind}_dropped", f"{kind.capitalize()} {self.view.name}.{name} was not imported: "
                                                  f"{reason}.", field=name, entry=entry, kind=kind)

    # -- names ---------------------------------------------------------------------------------------------------
    def take(self, base: str) -> str:
        name, n = base, 2
        while name_taken(name, self.used):
            name, n = f"{base}_{n}", n + 1
        self.used.add(name)
        return name

    # -- the whole -----------------------------------------------------------------------------------------------
    def prepare(self) -> None:
        """Read the source and every field, once; ``finish`` types and validates them."""
        if self.prepared:
            return
        self.prepared = True
        try:
            self._read_source()
        except Refused as exc:
            self.dropped = True
            self.report("dropped", "view_dropped", f"View {self.view.name!r} was not imported: {exc}.", kind="view",
                        entry={"name": self.view.name, **{k: v for k, v in self.view.data.items()
                                                          if k in ("sql_table_name", "derived_table")}})
            return
        self._plan_names()
        self._mark_cross()
        if self.derived is not None:
            self._derived_names()
            return
        for name, dim in self.dims.items():
            if name in self.names and self.names[name].kind == "field":
                self._dimension(name, dim)
        for name, group in self.groups.items():
            self._group(name, group)
        for name in self._measure_order():
            self._measure(name, self.measures[name])

    def _report_access_grants(self) -> None:
        for kind, key in (("dimension", "dimensions"), ("dimension_group", "dimension_groups"), ("measure", "measures")):
            for entry in self.view.named(key):
                if entry.get("required_access_grants"):
                    self.report("unconverted", "required_access_grants", f"{kind.replace('_', ' ').capitalize()} "
                                f"{self.view.name}.{entry['name']} declares required_access_grants: a security rule, "
                                f"which was not converted; every user who can read the datasource reads it.",
                                field=entry["name"], entry=entry, kind=kind)

    def _report_unmapped(self) -> None:
        for kind, key in (("dimension", "dimensions"), ("dimension_group", "dimension_groups"), ("measure", "measures")):
            for entry in self.view.named(key):
                extra = {k: v for k, v in entry.items() if k not in _FIELD_KEYS}
                if entry.get("value_format_name") and (kind == "measure" or
                                                       str(entry["value_format_name"]) not in _FORMATS):
                    extra["value_format_name"] = entry["value_format_name"]
                if extra:
                    self.meta.setdefault("lookml", {})[entry["name"]] = extra
                    self.report("info", "presentation", f"{kind.replace('_', ' ').capitalize()} "
                                f"{self.view.name}.{entry['name']} keeps {', '.join(sorted(extra))} in meta; SLayer "
                                f"has no such setting.", field=entry["name"], entry=entry, kind=kind)

    # -- source ----------------------------------------------------------------------------------------------------
    def _read_source(self) -> None:
        derived = self.view.get("derived_table")
        table = self.view.get("sql_table_name")
        for key in _PERSISTENCE:
            if isinstance(derived, dict) and key in derived:
                self.report("info", "persistence", f"View {self.view.name!r} declares {key}; SLayer reads the "
                            f"derived table's query each time, so persistence changes nothing.", kind="view",
                            entry={"name": self.view.name, key: derived[key]})
        if isinstance(derived, dict) and derived.get("explore_source") is not None:
            self.derived = self._explore_source(derived["explore_source"])
            return
        if isinstance(derived, dict) and derived.get("sql"):
            query = self._derived_sql(str(derived["sql"]))
            self.table_text = f"({query})"
            self.live = self._live(sql=render_probe_text(query))
            self.source = query_source(query)
            return
        if isinstance(derived, dict):
            built = next((k for k in ("create_process", "sql_create") if derived.get(k)), None)
            raise Refused(f"its derived table is built by {built}, which SLayer has no form for" if built else
                          "its derived table has neither sql nor explore_source")
        text = str(table).strip() if table else self.view.name
        if has_liquid(text) or "${" in text:
            raise Refused(f"its sql_table_name {text!r} is chosen by Liquid or a reference, which SLayer has no "
                          f"form for in a table name")
        folded = self.ctx.folder.fold(text, table=True)
        self.table_text = folded
        self.source = ossie_source(folded, dialect=self.ctx.dialect)
        self.live = self._live(sql_table=folded)

    def _derived_sql(self, sql: str) -> str:
        try:
            translated = translate(sql, place="source", lookup=lambda view, name: self.ctx.templated(
                self.view.name, view, name))
        except LiquidRefused as exc:
            raise Refused(f"its derived table's Liquid has no SLayer form: {exc}") from exc
        held = {v.name: v for v in translated.variables}
        text = replace_refs(self.ctx.folder.fold(translated.text), lambda ref: self._other_table(ref, held=held))
        self.liquid = held
        for variable in held.values():
            if not variable.required and variable.default is not None:
                self.variables[variable.name] = variable.default
        try:
            statements = [t for t in sqlglot.parse(render_probe_text(text), read=self.ctx.sqlglot) if t is not None]
        except (SqlglotError, ValueError) as exc:
            raise Refused(f"its derived table's SQL does not parse ({type(exc).__name__})") from exc
        if len(statements) != 1 or not is_read_only_query(statements[0]):
            raise Refused("its derived table's SQL is not one read-only query")
        return text

    def _other_table(self, ref: Ref, *, held: dict[str, Variable]) -> str:
        """What a derived table's ``${view.SQL_TABLE_NAME}`` reads, its variables claimed in ``held``."""
        if ref.kind != "sql_table_name":
            raise Refused(f"its derived table reads {ref.text}, which is no other view's table")
        found = self.ctx.table_of(str(ref.view))
        if found is None:
            raise Refused(f"its derived table reads {ref.text}, a view that did not import")
        text, inner = found
        try:
            for variable in inner:
                claim(held, variable)
        except LiquidRefused as exc:
            raise Refused(f"its derived table's Liquid has no SLayer form: {exc}") from exc
        return text

    def _live(self, *, sql_table: str | None = None, sql: str | None = None) -> LiveSource | None:
        found = self.ctx.live.source(sql_table=sql_table, sql=sql)
        if isinstance(found, str):
            if found not in self.ctx.offline_noted:
                self.ctx.offline_noted.add(found)
                self.ctx.report.add("info", "typing", offline_note(found), model=self.ctx.model.name)
            return None
        return found

    def _explore_source(self, source: Any) -> DerivedSource:
        if not isinstance(source, dict) or not source.get("name"):
            return DerivedSource(explore="", refused="its explore_source names no explore")
        refused = next((key for key in ("bind_all_filters", "bind_filters", "expression_custom_filter")
                        if source.get(key)), None)
        columns = [(c["name"], str(c.get("field") or f"{source['name']}.{c['name']}"))
                   for c in source.get("columns") or [] if isinstance(c, dict) and c.get("name")]
        derived = [(c["name"], str(c.get("sql", ""))) for c in source.get("derived_columns") or []
                   if isinstance(c, dict) and c.get("name")]
        limit = str(source.get("limit") or "")
        return DerivedSource(explore=str(source["name"]), columns=columns, filters=list(source.get("filters") or []),
                             derived_columns=derived, limit=int(limit) if limit.isdigit() else None,
                             refused=f"it declares {refused}, which binds the derived table to the query reading it"
                             if refused else None)

    def _derived_names(self) -> None:
        assert self.derived is not None
        columns = {name for name, _ in self.derived.columns} | {name for name, _ in self.derived.derived_columns}
        for name, dim in self.dims.items():
            sql = dim.get("sql")
            reads = bare_identifier(str(sql).replace("${TABLE}.", "")) if sql else name
            if reads not in columns:
                self.names.pop(name, None)
                self.drop_field(name, "it computes a value from the derived table's columns, which SLayer has no "
                                      "form for on a derived table of an explore", entry=dim, kind="dimension")
            else:
                self.names[name] = Name(kind="field", name=reads, filter_kind=_FILTER_KINDS.get(dim.get("type", "")))
        for name in columns:
            self.names.setdefault(name, Name(kind="field", name=name))

    # -- names and cross-view reads ----------------------------------------------------------------------------
    def _plan_names(self) -> None:
        for name, dim in self.dims.items():
            self.names[name] = Name(kind="field", name=name, filter_kind=_FILTER_KINDS.get(str(dim.get("type", "")),
                                                                                          "string"))
            self.used.add(name)
        for name, group in self.groups.items():
            if group.get("type", "time") == "duration":
                self._plan_intervals(name, group)
            else:
                self._plan_timeframes(name, group)
        for name in self.measures:
            self.names[name] = Name(kind="metric", name=name)
            self.used.add(name)

    def _plan_intervals(self, name: str, group: dict[str, Any]) -> None:
        for interval in group.get("intervals") or ["day"]:
            field = f"{interval}s_{name}"
            self.interval_of[field] = (name, interval)
            self.names[field] = Name(kind="field", name=field, filter_kind="number")
            self.used.add(field)

    def _plan_timeframes(self, name: str, group: dict[str, Any]) -> None:
        self.used.add(name)
        for timeframe in group.get("timeframes") or ["raw", "time", "date", "week", "month", "quarter", "year"]:
            looker = f"{name}_{timeframe}"
            self.timeframe_of[looker] = (name, timeframe)
            if timeframes.is_bucket(timeframe):
                self.names[looker] = Name(kind="bucket", name=name, filter_kind="date",
                                          granularity=timeframes.BUCKETS.get(timeframe),
                                          filter_period=timeframes.filter_period(timeframe,
                                                                                 week_start=self.ctx.week_start))
            else:
                kind: FilterKind = "number" if timeframes.extraction_type(timeframe) in NUMERIC_DATATYPES else "string"
                self.names[looker] = Name(kind="field", name=looker, filter_kind=kind)
                self.used.add(looker)

    def _reads(self, entry: dict[str, Any]) -> list[Ref]:
        texts = [entry.get("sql"), entry.get("sql_start"), entry.get("sql_end"), entry.get("sql_distinct_key")]
        texts += [w.get("sql") for w in (entry.get("case") or {}).get("whens") or [] if isinstance(w, dict)]
        refs = [r for t in texts if t for r in find_refs(str(t))]
        for pair in entry.get("filters") or []:
            view, _, field = str(pair.get("field", "")).rpartition(".")
            refs.append(Ref(text=pair.get("field", ""), view=view or None, name=field))
        if entry.get("list_field"):
            refs.append(Ref(text=str(entry["list_field"]), view=None, name=str(entry["list_field"])))
        return refs

    def _mark_cross(self) -> None:
        """Move each field reading another view, directly or through the view's own fields, to the explores."""
        entries = {**self.dims, **self.groups, **self.measures}
        reads: dict[str, set[str]] = {}
        for name, entry in entries.items():
            found = self._other_views(name, entries=entries, reads=reads, stack=())
            if found and name not in self.groups:
                kind: Literal["dimension", "measure"] = "measure" if name in self.measures else "dimension"
                self.cross.append(CrossItem(kind=kind, name=name, entry=entry, reads=sorted(found)))
                self.names.pop(name, None)
        crossed = {c.name for c in self.cross}
        self.dims = {n: d for n, d in self.dims.items() if n not in crossed}
        self.measures = {n: m for n, m in self.measures.items() if n not in crossed}

    def _other_views(self, name: str, *, entries: dict[str, dict[str, Any]], reads: dict[str, set[str]],
                     stack: tuple[str, ...]) -> set[str]:
        """The other views field ``name`` reads, through this view's fields too."""
        if name in reads:
            return reads[name]
        entry = entries.get(self._owner(name))
        if entry is None or name in stack:
            return set()
        found: set[str] = set()
        for ref in self._reads(entry):
            if (other := ref.other_view(self.view.name)) is not None:
                found.add(other)
            elif ref.kind == "field":
                found |= self._other_views(ref.name, entries=entries, reads=reads, stack=(*stack, name))
        reads[name] = found
        return found

    def _timeframe(self, name: str) -> tuple[str, str] | None:
        """``(group, timeframe)`` a ``<group>_<timeframe>`` name reads, declared or not."""
        if name in self.timeframe_of:
            return self.timeframe_of[name]
        group = next((g for g in self.groups if name.startswith(f"{g}_") and self.groups[g].get("type", "time") == "time"),
                     None)
        return (group, name[len(group) + 1:]) if group is not None else None

    def _owner(self, name: str) -> str:
        """The dimension, group or measure a LookML field name belongs to."""
        if name in self.timeframe_of:
            return self.timeframe_of[name][0]
        if name in self.interval_of:
            return self.interval_of[name][0]
        return name

    # -- native SQL ----------------------------------------------------------------------------------------------
    def expand(self, sql: str, *, stack: tuple[str, ...] = ()) -> str:
        """LookML SQL of this view as the native SQL it runs: references inlined, physical columns bare."""
        if has_liquid(sql):
            raise Refused(f"its SQL {sql.strip()!r} holds Liquid that chooses SQL")
        folded = self.ctx.folder.fold(sql)

        def ref(found: Ref) -> str:
            if found.kind == "table":
                return _TABLE
            if found.kind == "sql_table_name":
                raise Refused(f"it reads {found.text}, a table, where a value is read")
            if found.other_view(self.view.name) is not None:
                raise Refused(f"it reads {found.text} of another view")
            return wrapped(self.native(found.name, stack=stack))

        text = replace_refs(folded, ref).replace(f"{_TABLE}.", "")
        if _TABLE in text:
            raise Refused("it reads ${TABLE} as a value")
        parses(text, dialect=self.ctx.sqlglot)
        return text

    def native(self, name: str, *, stack: tuple[str, ...] = ()) -> str:
        """The native SQL giving LookML field ``name``'s value."""
        if name in self.cache:
            return self.cache[name]
        if name in stack:
            raise Refused(f"its references form a cycle through {name!r}")
        inner = (*stack, name)
        if name in self.dims:
            text = self._dimension_sql(name, self.dims[name], stack=inner)
        elif (found := self._timeframe(name)) is not None:
            text = self._timeframe_sql(*found, stack=inner)
        elif name in self.interval_of:
            group, interval = self.interval_of[name]
            text = self._interval_sql(group, interval, stack=inner)
        elif name in self.measures:
            raise Refused(f"it reads the measure {name!r} where a row value is read")
        else:
            raise Refused(f"it reads {name!r}, no field of view {self.view.name!r}")
        self.cache[name] = text
        return text

    def _dimension_sql(self, name: str, dim: dict[str, Any], *, stack: tuple[str, ...]) -> str:
        kind = str(dim.get("type", "string"))
        if "case" in dim:
            return self._case_sql(dim["case"], stack=stack)
        sql = self.expand(str(dim["sql"]), stack=stack) if dim.get("sql") else name
        if kind == "tier":
            return _tier_sql(sql, dim)
        if kind == "yesno":
            return f"CASE WHEN {sql} THEN TRUE ELSE FALSE END"
        return sql

    def _case_sql(self, case: dict[str, Any], *, stack: tuple[str, ...]) -> str:
        whens = [w for w in case.get("whens") or [] if isinstance(w, dict)]
        if not whens:
            raise Refused("its case lists no when")
        parts = [f"WHEN {self.expand(str(w.get('sql', '')), stack=stack)} THEN {_literal(str(w.get('label', '')))}"
                 for w in whens]
        tail = f" ELSE {_literal(str(case['else']))}" if case.get("else") is not None else ""
        return f"CASE {' '.join(parts)}{tail} END"

    def _group_value(self, group: str, *, stack: tuple[str, ...]) -> exp.Expr:
        entry = self.groups[group]
        if group not in self.group_values:
            sql = self.expand(str(entry["sql"]), stack=stack) if entry.get("sql") else group
            datatype = str(entry.get("datatype", "")).lower()
            value = parses(sql, dialect=self.ctx.sqlglot)
            if datatype == "epoch":
                value = exp.UnixToTime(this=value)
            elif datatype == "yyyymmdd":
                value = exp.StrToTime(this=exp.Cast(this=value, to=exp.DataType.build("TEXT")),
                                      format=exp.Literal.string("%Y%m%d"))
            self.group_values[group] = value.sql(dialect=self.ctx.sqlglot) if datatype in ("epoch", "yyyymmdd") \
                else sql
        return parses(self.group_values[group], dialect=self.ctx.sqlglot)

    def _timeframe_sql(self, group: str, timeframe: str, *, stack: tuple[str, ...]) -> str:
        value = self._group_value(group, stack=stack)
        form = timeframes.bucket(timeframe, value, week_start=self.ctx.week_start)
        if form is None:
            extracted = timeframes.extraction(timeframe, value, week_start=self.ctx.week_start,
                                              fiscal_offset=self.ctx.fiscal_offset)
            if extracted is None:
                raise Refused(f"timeframe {timeframe!r} has no SLayer form")
            form = extracted[0]
        return form.sql(dialect=self.ctx.sqlglot)

    def _interval_sql(self, group: str, interval: str, *, stack: tuple[str, ...]) -> str:
        entry = self.groups[group]
        if not entry.get("sql_start") or not entry.get("sql_end"):
            raise Refused("its duration lacks sql_start or sql_end")
        start = parses(self.expand(str(entry["sql_start"]), stack=stack), dialect=self.ctx.sqlglot)
        end = parses(self.expand(str(entry["sql_end"]), stack=stack), dialect=self.ctx.sqlglot)
        form = timeframes.duration(interval, start, end)
        if form is None:
            raise Refused(f"interval {interval!r} has no SLayer form")
        return form.sql(dialect=self.ctx.sqlglot)

    # -- dimensions ----------------------------------------------------------------------------------------------
    def _dimension(self, name: str, dim: dict[str, Any]) -> None:
        kind = str(dim.get("type", "string"))
        if kind in ("location", "distance"):
            self.names.pop(name, None)
            self.drop_field(name, f"a {kind} dimension has no SLayer type", entry=dim, kind="dimension")
            return
        if kind not in _DECLARED and "case" not in dim:
            self.names.pop(name, None)
            self.drop_field(name, f"type {kind!r} has no SLayer form", entry=dim, kind="dimension")
            return
        try:
            sql = self.native(name)
        except Refused as exc:
            self.names.pop(name, None)
            self.drop_field(name, str(exc), entry=dim, kind="dimension")
            return
        field = self._field(name, sql, entry=dim, kind="dimension")
        if field is None:
            return
        self.declared[field.name] = ((_DECLARED.get(kind, DataType.STRING), None), "type" in dim and "case" not in dim)
        if str(dim.get("primary_key", "")).lower() == "yes":
            self.primary_key = field.name

    def _field(self, name: str, sql: str, *, entry: dict[str, Any], kind: str, **extra: Any) -> DatasetField | None:
        try:
            field = DatasetField.model_validate({
                "name": name, "expression": None if sql == name else sql, **_presentation(entry), **extra})
        except Exception as exc:  # noqa: BLE001
            # One field the dataset cannot hold drops that field alone.
            self.names.pop(name, None)
            self.drop_field(name, f"SLayer cannot hold it ({exc.__class__.__name__}: {str(exc).splitlines()[0]})",
                            entry=entry, kind=kind)
            return None
        self.fields.append(field)
        return field

    def _group(self, name: str, group: dict[str, Any]) -> None:
        if group.get("type", "time") == "duration":
            self._duration_group(name, group)
            return
        try:
            self._group_value(name, stack=(name,))
        except Refused as exc:
            for looker in [n for n, (g, _) in self.timeframe_of.items() if g == name]:
                self.names.pop(looker, None)
            self.drop_field(name, str(exc), entry=group, kind="dimension_group")
            return
        if self._time_field(name, group) is None:
            return
        mapping = [self._timeframe_field(name, looker, timeframe, group=group)
                   for looker, (owner, timeframe) in self.timeframe_of.items() if owner == name]
        self.report("info", "timeframes", f"Dimension group {self.view.name}.{name} imports as one time field: "
                    + "; ".join(m for m in mapping if m) + ".", field=name, entry=group, kind="dimension_group")

    def _duration_group(self, name: str, group: dict[str, Any]) -> None:
        for field_name, (owner, _) in self.interval_of.items():
            if owner != name:
                continue
            try:
                sql = self.native(field_name)
            except Refused as exc:
                self.names.pop(field_name, None)
                self.drop_field(field_name, str(exc), entry=group, kind="dimension_group")
                continue
            if (field := self._field(field_name, sql, entry=group, kind="dimension_group")) is not None:
                self.declared[field.name] = ((DataType.INTEGER, None), False)

    def _time_field(self, name: str, group: dict[str, Any]) -> DatasetField | None:
        """The one time field a time group imports as."""
        extra: dict[str, Any] = {}
        datatype = DataType.DATE if str(group.get("datatype", "")).lower() == "date" else DataType.DATETIME
        sql = self.group_values[name]
        if str(group.get("convert_tz", "")).lower() == "no":
            if bare_identifier(sql) and datatype is DataType.DATETIME:
                extra["time_zone"] = "civil"
            else:
                self.report("info", "time_zone", f"Dimension group {self.view.name}.{name} declares convert_tz: no; "
                            f"SLayer marks only a plain timestamp column as never converted, so its values follow "
                            f"the datasource's time zone.", field=name, entry=group, kind="dimension_group")
        field = self._field(name, sql, entry=group, kind="dimension_group", datatype=datatype, **extra)
        if field is not None:
            self.declared[field.name] = ((datatype, None), False)
        return field

    def _timeframe_field(self, name: str, looker: str, timeframe: str, *, group: dict[str, Any]) -> str | None:
        """How a group's timeframe imports, as the report states it; ``None`` when it does not."""
        if timeframes.is_bucket(timeframe):
            granularity = timeframes.BUCKETS.get(timeframe)
            return f"{self.view.name}.{looker} as {self.dataset_name}.{name}" + (f" at {granularity}" if granularity
                                                                                 else "")
        found = timeframes.extraction(timeframe, self._group_value(name, stack=(name,)),
                                      week_start=self.ctx.week_start, fiscal_offset=self.ctx.fiscal_offset)
        if found is None:
            self.names.pop(looker, None)
            self.drop_field(looker, f"timeframe {timeframe!r} of dimension group {name!r} has no SLayer form",
                            entry=group, kind="dimension_group")
            return None
        made = self._field(looker, found[0].sql(dialect=self.ctx.sqlglot), entry={}, kind="dimension_group",
                           hidden=_yes(group.get("hidden")))
        if made is None:
            return None
        self.declared[made.name] = ((found[1], None), False)
        return f"{self.view.name}.{looker} as {self.dataset_name}.{looker}"

    # -- measures ------------------------------------------------------------------------------------------------
    def _measure_order(self) -> list[str]:
        """Measures each after the ones it reads; a cycle among them is dropped."""
        deps = {name: {r.name for r in self._reads(m) if r.kind == "field" and r.name in self.measures}
                for name, m in self.measures.items()}
        order: list[str] = []
        pending = dict(deps)
        while pending:
            ready = [n for n, d in pending.items() if not d - set(order)]
            if not ready:
                break
            order += ready
            pending = {n: d for n, d in pending.items() if n not in ready}
        for name in pending:
            self.names.pop(name, None)
            self.drop_field(name, f"its references form a cycle among {', '.join(sorted(pending))}",
                            entry=self.measures[name], kind="measure")
        return order

    def _measure(self, name: str, measure: dict[str, Any]) -> None:
        kind = str(measure.get("type", "count"))
        try:
            expression, sources = self._measure_expression(name, measure, kind=kind)
        except (Refused, Unconvertible, FilterRefused) as exc:
            self.names.pop(name, None)
            self.drop_field(name, str(exc), entry=measure, kind="measure")
            return
        try:
            metric = DatasetMetric.model_validate({"name": name, "expression": expression,
                                                   **_presentation(measure, metric=True)})
        except Exception as exc:  # noqa: BLE001
            # Reported, the rest of the view imports.
            self.names.pop(name, None)
            self.drop_field(name, f"SLayer cannot hold it ({exc.__class__.__name__})", entry=measure, kind="measure")
            return
        self.metrics.append(metric)
        self.sources[name] = sources
        if kind in _ADAPTED:
            self.checked_as[name] = self._single_measure(measure)
            self.notes[name] = ("adapted", "order_free", f"Measure {self.view.name}.{name} ({kind}) imports "
                                f"{_ADAPTED[kind]}.", measure)
        elif kind == "list":
            self.notes[name] = ("info", "list", f"Measure {self.view.name}.{name} (list) imports as the list of "
                                f"distinct values of {measure.get('list_field')}; Looker returns them joined into one "
                                f"string.", measure)

    def _measure_expression(self, name: str, measure: dict[str, Any], *, kind: str) -> tuple[str, list[tuple[str, str]]]:
        cond = self._conditions(measure)
        if kind in ("count", "list", *_AGGREGATIONS):
            return self._aggregate(name, measure, kind=kind, cond=cond)
        if kind in _DISTINCT:
            return self._distinct(name, measure, agg=_DISTINCT[kind], cond=cond)
        if kind in _EXPRESSION_TYPES:
            if measure.get("filters"):
                raise Refused(f"a {kind} measure takes no filters")
            return self._expression(name, self._sql(measure, name))
        if kind in _RESULT_TYPES:
            inner = self._single_measure(measure)
            return {"percent_of_total": f"100 * {inner} / sum({inner}, partition_by=[])",
                    "running_total": f"cumsum({inner})",
                    "percent_of_previous": f"100 * {inner} / lag({inner})"}[kind], []
        if kind == "period_over_period":
            return self._period_over_period(measure), []
        raise Refused(f"its type {kind!r} has no rule")

    def _aggregate(self, name: str, measure: dict[str, Any], *, kind: str,
                   cond: str | None) -> tuple[str, list[tuple[str, str]]]:
        """A count, a plain aggregation or a list, over its operand."""
        if kind == "count" and not measure.get("sql"):
            return ("count(CASE WHEN " + cond + " THEN 1 END)" if cond else "count(*)"), []
        if kind == "list":
            target = self.names.get(str(measure.get("list_field", "")))
            if target is None or target.kind != "field":
                raise Refused(f"its list_field {measure.get('list_field')!r} is no dimension of the view")
            return self._agg("collect", target.name, cond), [(target.name, "collect")]
        field = self.operand(name, self._sql(measure, name))
        agg = _AGGREGATIONS.get(kind, "count")
        args = f"p={_fraction(measure)}" if kind == "percentile" else ""
        return self._agg(agg, field, cond, args=args), [(field, agg)]

    def _sql(self, measure: dict[str, Any], name: str) -> str:
        if not measure.get("sql"):
            raise Refused(f"measure {name!r} has no sql")
        return str(measure["sql"])

    def _agg(self, agg: str, field: str, cond: str | None, *, args: str = "") -> str:
        source = f"CASE WHEN {cond} THEN {field} END" if cond else field
        return functional_agg_text(source=source, suffix=f"{agg}({args})" if args else agg)

    def _conditions(self, measure: dict[str, Any]) -> str | None:
        parts = []
        for pair in measure.get("filters") or []:
            field, value = str(pair.get("field", "")), str(pair.get("value", ""))
            view, _, local = field.rpartition(".")
            target = self.names.get(local) if view in ("", self.view.name) else None
            if target is None or target.kind == "metric":
                raise Refused(f"it filters on {field!r}, no dimension of the view")
            try:
                parts.append(target.condition(value, path=target.name))
            except FilterRefused as exc:
                raise Refused(f"its filter value {value!r} on {field} has no SLayer form: {exc}") from exc
        return " AND ".join(parts) if parts else None

    def _single_measure(self, measure: dict[str, Any]) -> str:
        refs = find_refs(str(measure.get("sql") or ""))
        text = str(measure.get("sql") or "").strip()
        if len(refs) != 1 or refs[0].text != text or refs[0].view not in (None, self.view.name):
            raise Refused("it reads anything but one measure of the view")
        target = self.names.get(refs[0].name)
        if target is None or target.kind != "metric":
            raise Refused(f"it reads {refs[0].text}, no measure of the view")
        return target.name

    def _period_over_period(self, measure: dict[str, Any]) -> str:
        base = self.names.get(str(measure.get("based_on", "")))
        if base is None or base.kind != "metric":
            raise Refused(f"its based_on {measure.get('based_on')!r} is no measure of the view")
        period = str(measure.get("period", "")).lower()
        if period not in ("year", "quarter", "month", "week", "day"):
            raise Refused(f"its period {period!r} has no SLayer form")
        shifted = f"time_shift({base.name}, -1, '{period}')"
        kind = str(measure.get("kind", "previous")).lower()
        forms = {"previous": shifted, "difference": f"{base.name} - {shifted}",
                 "relative_change": f"({base.name} - {shifted}) / {shifted}"}
        if kind not in forms:
            raise Refused(f"its kind {kind!r} has no SLayer form")
        return forms[kind]

    def _distinct(self, name: str, measure: dict[str, Any], *, agg: str,
                  cond: str | None) -> tuple[str, list[tuple[str, str]]]:
        field = self.operand(name, self._sql(measure, name))
        args = f"p={_fraction(measure)}" if agg == "percentile" else ""
        key = self.operand(name, str(measure["sql_distinct_key"]), suffix="_key") \
            if measure.get("sql_distinct_key") else self.primary_key
        if key is None:
            raise Refused("it has no sql_distinct_key and the view has no primary key")
        if key == self.primary_key or (self.primary_key is not None and self.native_of_field(key) ==
                                       self.native_of_field(self.primary_key)):
            plain = {"sum": "sum", "avg": "avg", "median": "median", "percentile": "percentile"}[agg]
            return self._agg(plain, field, cond, args=args), [(field, plain)]
        keep = f"{key} IS NOT NULL" + (f" AND ({cond})" if cond else "")
        inner = f"max(CASE WHEN {keep} THEN {field} END, partition_by={key})"
        return functional_agg_text(source=inner, suffix=f"{agg}({args})" if args else agg), [(field, "max")]

    def native_of_field(self, name: str) -> str | None:
        found = next((f for f in self.fields if f.name == name), None)
        return found.running_sql(self.ctx.dialect) if found is not None else None

    def operand(self, measure: str, sql: str, *, suffix: str = "_col") -> str:
        """The field a measure's ``sql`` aggregates: the dimension it names, a physical reader, or a helper."""
        text = sql.strip()
        refs = find_refs(text)
        if len(refs) == 1 and refs[0].text == text and refs[0].kind == "field" and refs[0].view in (None, self.view.name):
            found = self.names.get(refs[0].name)
            if found is not None and found.kind == "field" and any(f.name == found.name for f in self.fields):
                return found.name
            if found is not None and found.kind == "metric":
                raise Refused(f"it aggregates the measure {refs[0].text}")
        native = self.expand(text)
        column = bare_identifier(native)
        if column is not None and column.lower() not in ("null", "true", "false"):
            return self.reader(exp.to_identifier(column))
        return self.helper(measure, sql=native, suffix=suffix)

    def reader(self, ident: exp.Identifier) -> str:
        """The unfiltered field reading physical column ``ident``, a hidden one added when none does."""
        index = PhysicalIndex(self.fields, dialect=self.ctx.sqlglot, live=self.live.names if self.live else ())
        found = index.reader(ident)
        if found is not None:
            return found.name
        if (problem := index.problem(ident)) is not None:
            raise Unconvertible(problem)
        name = raw_name(ident.name, taken=self.used)
        self.used.add(name)
        self.fields.append(DatasetField(name=name, expression=ident.sql(dialect=self.ctx.sqlglot), hidden=True,
                                        datatype=None))
        return name

    def helper(self, measure: str, *, sql: str, predicate: str | None = None, boolean: bool = False,
               suffix: str = "_col") -> str:
        """A hidden field holding native ``sql`` (over the rows ``predicate`` keeps), shared per definition."""
        key = (sql, predicate, boolean)
        if key not in self.helpers:
            name = self.take(f"{measure}{'_filter' if boolean else suffix}")
            self.helpers[key] = name
            self.fields.append(DatasetField(name=name, expression=sql, filter=predicate, hidden=True,
                                            datatype=DataType.BOOLEAN if boolean else None))
        return self.helpers[key]

    def _expression(self, name: str, sql: str) -> tuple[str, list[tuple[str, str]]]:
        """A measure over other measures and raw SQL aggregates, as a metric expression."""
        if has_liquid(sql):
            raise Refused(f"its SQL {sql.strip()!r} holds Liquid that chooses SQL")
        folded = self.ctx.folder.fold(sql)
        markers: dict[str, str] = {}

        def ref(found: Ref) -> str:
            if found.kind == "table":
                return _TABLE
            if found.kind == "sql_table_name" or found.other_view(self.view.name) is not None:
                raise Refused(f"it reads {found.text}")
            if found.name in self.measures and found.name not in self.names:
                raise Refused(f"it reads the measure {found.name!r}, which did not import")
            marker = f"lkml_ref_{len(markers)}__"
            markers[marker] = found.name
            return marker

        text = replace_refs(folded, ref).replace(f"{_TABLE}.", "")
        policy = _Policy(self, measure=name, markers=markers)
        result = convert_aggregates(text, policy=policy, sql_dialect=self.ctx.dialect, dialect=self.ctx.sqlglot)
        if not result.ok or result.expression is None:
            raise Refused(f"its SQL {sql.strip()!r} has no expression form ({result.reason})")
        return result.expression, policy.used

    # -- carriers ------------------------------------------------------------------------------------------------
    def add_carrier(self, explore: str, sql: str) -> str:
        """A hidden boolean field holding an explore's always-applied condition over this view."""
        if sql in self.carriers:
            return self.carriers[sql]
        name = self.take(f"{explore}_always_where")
        self.fields.append(DatasetField(name=name, expression=sql, hidden=True, datatype=DataType.BOOLEAN))
        self.declared[name] = ((DataType.BOOLEAN, None), False)
        self.carriers[sql] = name
        return name

    # -- the dataset ---------------------------------------------------------------------------------------------
    def finish(self) -> SlayerDataset | None:
        """The view's dataset, its fields typed and every field and metric that cannot be read dropped."""
        if self.dropped:
            return None
        self._report_access_grants()
        if self.derived is not None:
            return None
        self._report_unmapped()
        self._drop_unreadable()
        untyped = self._type_fields()
        self._drop_untyped_metrics(untyped)
        used = {f for sources in self.sources.values() for f, _ in sources}
        self.fields = [f for f in self.fields if f.name not in untyped or f.name in used]
        fields = finished_fields(self.fields, dataset=self.dataset_name, token=self.ctx.token,
                                 dialect=self.ctx.sqlglot)
        meta = dict(self.meta)
        if self.view.get("label"):
            meta["label"] = self.view.get("label")
        try:
            dataset = SlayerDataset.model_validate({
                "name": self.dataset_name, "data_source": self.ctx.data_source, "source": self.source, "hidden": True,
                "description": self.view.get("description"), "meta": meta or None,
                "fields": fields, "metrics": self.metrics,
                "primary_key": [self.primary_key] if self.primary_key in {f.name for f in fields} else [],
                "query_variables": self.variables})
        except Exception as exc:  # noqa: BLE001
            # The view is reported, the rest of the import goes on.
            self.dropped = True
            self.report("dropped", "view_dropped", f"View {self.view.name!r} was not imported: SLayer cannot hold it "
                        f"({exc.__class__.__name__}: {str(exc).splitlines()[0]}).", kind="view")
            return None
        checked = dataset.model_copy(update={"metrics": [
            m.model_copy(update={"expression": self.checked_as[m.name]}) if m.name in self.checked_as else m
            for m in dataset.metrics]})
        problems = metric_problems(checked, datasets_by_name={}, dialect=self.ctx.dialect)
        for metric, problem in zip(list(dataset.metrics), problems):
            if problem is not None:
                self.names.pop(metric.name, None)
                self.drop_field(metric.name, problem.rstrip("."), entry=self.measures.get(metric.name),
                                kind="measure")
            elif metric.name in self.notes:
                severity, category, message, entry = self.notes[metric.name]
                self.report(severity, category, message, field=metric.name, entry=entry, kind="measure")
        dataset.metrics = [m for m, p in zip(dataset.metrics, problems) if p is None]
        return dataset

    def _drop_unreadable(self) -> None:
        problems = unreadable_fields(self.fields, dialect=self.ctx.sqlglot,
                                     live=self.live.names if self.live is not None else (), prepare=render_probe_text)
        while problems:
            for name, problem in problems.items():
                self.names.pop(name, None)
                self.drop_field(name, problem, entry=self.dims.get(name), kind="dimension")
            self.fields = [f for f in self.fields if f.name not in problems]
            dropped = set(problems)
            self.metrics = [m for m in self.metrics
                            if not {f for f, _ in self.sources.get(m.name, [])} & dropped]
            problems = {}

    def _type_fields(self) -> set[str]:
        """Each field typed from the database, then its declared type, then its aggregations; the untyped ones."""
        aggs: dict[str, list[str]] = defaultdict(list)
        for sources in self.sources.values():
            for field, agg in sources:
                aggs[field].append(agg)
        index = PhysicalIndex(self.fields, dialect=self.ctx.sqlglot)
        untyped: set[str] = set()
        for field in self.fields:
            typed = self._type_of(field, index=index) or _implied(aggs.get(field.name, []))
            if typed is None:
                untyped.add(field.name)
                continue
            field.assign(datatype=typed[0], element_type=typed[1])
            if field.datatype not in NUMERIC_DATATYPES:
                field.format = None
        return untyped

    def _type_of(self, field: DatasetField, *, index: PhysicalIndex) -> Typed | None:
        """``field``'s live type, else its declared one (a reader takes its column's dimension's)."""
        live = self._live_type(field)
        declared, explicit = self.declared.get(field.name, (None, False))
        if declared is None and field.is_physical_reader:
            reader = index.reader(exp.to_identifier(field.physical_name))
            found = self.declared.get(reader.name) if reader is not None and reader.name != field.name else None
            declared = found[0] if found is not None else None
        if live is not None and declared is not None and explicit and contradicts(declared, live):
            self.report("info", "typing", contradiction_note(field.name, declared=declared, live=live),
                        field=field.name)
        return live or declared

    def _live_type(self, field: DatasetField) -> Typed | None:
        if self.live is None:
            return None
        sql = field.definition_sql
        if sql is None or bare_identifier(sql) is not None:
            return self.live.field(sql or field.name)
        return self.live.probe(render_probe_text(sql)) if field.filter is None else None

    def _drop_untyped_metrics(self, untyped: set[str]) -> None:
        kept = []
        for metric in self.metrics:
            problem = next((untyped_message(metric.name, agg=agg, field=field)
                            for field, agg in self.sources.get(metric.name, []) if field in untyped
                            and implied_type(agg) is None), None)
            if problem is None:
                kept.append(metric)
                continue
            self.names.pop(metric.name, None)
            self.drop_field(metric.name, problem, entry=self.measures.get(metric.name), kind="measure")
        self.metrics = kept


def _implied(aggs: list[str]) -> Typed | None:
    implied = [t for a in aggs if (t := implied_type(a)) is not None]
    return next((t for t in implied if t[0] is not DataType.STRING), implied[0] if implied else None)


def _yes(value: Any) -> bool:
    return str(value).lower() == "yes"


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _fraction(measure: dict[str, Any]) -> str:
    try:
        value = float(str(measure.get("percentile", "50")))
    except ValueError as exc:
        raise Refused(f"its percentile {measure.get('percentile')!r} is no number") from exc
    if not 0 <= value <= 100:
        raise Refused(f"its percentile {value} is not between 0 and 100")
    return f"{value / 100:g}"


def _presentation(entry: dict[str, Any], *, metric: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if entry.get("label"):
        out["label"] = str(entry["label"])
    if entry.get("description"):
        out["description"] = str(entry["description"])
    if _yes(entry.get("hidden")):
        out["hidden"] = True
    if entry.get("group_label"):
        out["group_labels"] = [str(entry["group_label"])]
    found = _FORMATS.get(str(entry.get("value_format_name", "")))
    if found is not None and not metric:  # a metric has no format: its format name is kept in the dataset's meta
        out["format"] = NumberFormat.model_validate(found).model_dump(exclude_none=True)
    return out


def _number(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else str(value)


def _tier_label(style: str, shown: list[str], bounds: list[float], i: int) -> str:
    """The label of the tier from bound ``i`` (``-1``: below the first) to the next, in Looker's ``style``."""
    low = shown[i] if i >= 0 else "-inf"
    high = shown[i + 1] if i + 1 < len(shown) else "inf"
    top = i + 1 >= len(shown)
    if style == "integer":
        if i < 0:
            return f"Below {shown[0]}"
        return f"{low} or Above" if top else f"{low} to {_number(bounds[i + 1] - 1)}"
    if style == "relational":
        if i < 0:
            return f"<{shown[0]}"
        return f">={low}" if top else f">={low} and < {high}"
    interval = f"[{low},{high})" if i >= 0 else f"(-inf,{high})"
    return interval if style == "interval" else f"T{i + 1:02d} {interval}"


def _tier_sql(sql: str, dim: dict[str, Any]) -> str:
    try:
        bounds = [float(t) for t in dim.get("tiers") or []]
    except (TypeError, ValueError) as exc:
        raise Refused(f"its tiers {dim.get('tiers')!r} are not numbers") from exc
    if not bounds:
        raise Refused("its tier lists no bounds")
    style = str(dim.get("style", "classic")).lower()
    if style not in ("classic", "interval", "integer", "relational"):
        raise Refused(f"its tier style {style!r} has no rule")
    shown = [_number(b) for b in bounds]
    value = wrapped(sql)
    labels = [_literal(_tier_label(style, shown, bounds, i)) for i in range(-1, len(shown))]
    whens = [f"WHEN {value} IS NULL THEN NULL", f"WHEN {value} < {shown[0]} THEN {labels[0]}"]
    whens += [f"WHEN {value} < {shown[i + 1]} THEN {labels[i + 1]}" for i in range(len(shown) - 1)]
    return f"CASE {' '.join(whens)} ELSE {labels[-1]} END"
