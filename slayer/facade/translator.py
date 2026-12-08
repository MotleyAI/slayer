"""SQL → SlayerQuery translator: the shared parse/classify/translate pipeline
for every SQL string entering a wire facade (Arrow Flight SQL or Postgres).

Returns a tagged-union ``TranslatorResult`` whose subclass tells the handler
which response to send; raises ``TranslationError`` on user-visible failures
(parse error, unknown table, ``SELECT *``, DML/DDL). Never touches the engine
or storage — it produces a ``SlayerQuery`` and lets the handler execute it.
``dialect`` affects only the parse step; WHERE conjuncts are emitted verbatim
into ``SlayerQuery.filter`` for the engine's Mode B DSL.
"""

from __future__ import annotations

import logging
import re
from contextvars import ContextVar
from typing import Protocol
from collections.abc import Callable, Mapping, Sequence, Set as AbstractSet

import sqlglot
import sqlglot.errors
import sqlglot.expressions as exp
from sqlglot.expressions.core import Expression
from sqlglot.expressions.datatypes import DType
from pydantic import BaseModel, ConfigDict

from slayer.core.enums import (
    DataType,
    JoinType,
    RelationshipCardinality,
    TEMPORAL_DATATYPES,
    TimeGranularity,
    canonical_datatype,
)
from slayer.core.granularity import bucket_type
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.refs import functional_agg_text
from slayer.core.query import (
    FieldRef,
    DatasetExtension,
    OrderItem,
    SlayerQuery,
    TimeDimension,
)
from slayer.core.syntax import metric_text_at_path, parse_expr
from slayer.engine.cardinality.inference import declares_solo_unique
from slayer.engine.population.anchors import derived_entry_key
from slayer.engine.legacy_references import population_relative
from slayer.facade.catalog import (
    CATALOG_NAME,
    FacadeCatalog,
    FacadeDimension,
    FacadeRelationship,
    FacadeMetric,
    FacadeTable,
    advertised_dimensions,
    build_local_view,
)
from slayer.facade.info_schema import match_info_schema
from slayer.facade.probe_queries import match_probe
from slayer.facade.rows import RowBatch

logger = logging.getLogger(__name__)

_IN_FACADE_PARSE: ContextVar[bool] = ContextVar("slayer_facade_parse", default=False)
_COMMAND_FALLBACK_MARKER = "Falling back to parsing as a 'Command'"


class _SuppressCommandFallbackWarning(logging.Filter):
    """Suppress sqlglot's generic-``Command`` fallback warning while ``translate``
    parses — that fallback is the expected path for facade traffic. Engine/user
    parse paths keep the warning."""

    def filter(self, record: logging.LogRecord) -> bool:
        return not (
            _IN_FACADE_PARSE.get() and _COMMAND_FALLBACK_MARKER in record.getMessage()
        )


logging.getLogger("sqlglot").addFilter(_SuppressCommandFallbackWarning())


# --- session-setting capture ------------------------------------------------


class SetSettingOp(BaseModel):
    """A ``SET <name> = <value>`` / ``set_config(...)`` capture (name lowercased);
    the Postgres facade mutates its per-connection map, Flight ignores it."""

    name: str
    value: str


class ResetSettingOp(BaseModel):
    """``RESET <name>`` (``name`` set) or ``RESET ALL`` (``reset_all=True``)."""

    name: str | None = None
    reset_all: bool = False


class ProbeMatcherOutcome(BaseModel):
    """Postgres-facade probe result: a row batch plus any pending session-setting
    mutation (from ``set_config(...)``). Flight's matcher returns a bare
    ``RowBatch``; the translator accepts either."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    batch: RowBatch
    settings_mutation: SetSettingOp | None = None


ProbeMatcher = Callable[
    [Expression], RowBatch | ProbeMatcherOutcome | None,
]


# --- result types (tagged union via subclassing) -----------------------------


class TranslatorResult(BaseModel):
    """Base for every translator outcome. Handlers ``isinstance``-dispatch."""

    model_config = ConfigDict(arbitrary_types_allowed=True)


class ProbeResult(TranslatorResult):
    """A whitelisted connection probe matched. ``settings_mutation`` carries a
    ``set_config`` hint (pg facade applies it on Execute, not Describe); Flight
    leaves it ``None``."""

    batch: RowBatch
    settings_mutation: SetSettingOp | None = None


class InfoSchemaResult(TranslatorResult):
    """``SELECT ... FROM INFORMATION_SCHEMA.<TABLE>`` matched."""

    batch: RowBatch


class PgCatalogResult(TranslatorResult):
    """An injected catalog matcher (e.g. ``pg_catalog.*``) matched."""

    batch: RowBatch


class NoOpResult(TranslatorResult):
    """``BEGIN`` / ``COMMIT`` / ``ROLLBACK`` / ``SET`` / ``SHOW`` — empty success.

    ``command_tag`` is the facade-neutral verb the pg facade uses to drive its
    transaction state machine and pick the ``CommandComplete`` tag. ``set_setting``
    / ``reset_setting`` carry captured SET/RESET intent. All PG-facade-only;
    Flight ignores them.
    """

    command_tag: str | None = None
    set_setting: SetSettingOp | None = None
    reset_setting: ResetSettingOp | None = None


class QueryResult(TranslatorResult):
    """Translated SlayerQuery for engine execution.

    ``field_name_mapping`` (ordered to match the projection list) rewrites the
    response's ``dataset.field`` keys back to the BI tool's flat names.
    ``projection_types`` is the catalog-declared ``DataType`` per item, ``None``
    → text at wire-schema build time.
    """

    query: SlayerQuery
    field_name_mapping: list[tuple[str, str]]
    facade_table: FacadeTable
    schema_name: str
    projection_types: "list[DataType | None]"
    # Datasource to execute against, from the FROM (and joined) table's dataset;
    # ``None`` → facade falls back to its connection datasource.
    data_source: str | None = None

    @property
    def flight_table(self) -> FacadeTable:
        """Back-compat alias for the pre-facade-extraction ``flight_table`` field."""
        return self.facade_table


# --- error types -------------------------------------------------------------


class TranslationError(Exception):
    """User-visible translation failure; carries a status hint."""

    def __init__(self, message: str, *, status: str = "INVALID_ARGUMENT") -> None:
        super().__init__(message)
        self.status = status


READ_ONLY_MESSAGE = "SLayer wire facade is read-only"
SELECT_STAR_MESSAGE = (
    "SELECT * with aggregates is not supported; project specific metric or "
    "dimension names. Use 'SELECT * FROM INFORMATION_SCHEMA.METRICS "
    "WHERE table_name=...' to discover available names."
)


def _is_browse_mode_select(parsed: exp.Select, proj_exprs: list[Expression]) -> bool:
    """``SELECT * FROM t`` browse-mode predicate: no GROUP BY / HAVING / aggregate
    anywhere in the projection. When it holds, ``*`` expands to every non-hidden
    column; otherwise ``*`` stays rejected."""
    if parsed.args.get("group") is not None:
        return False
    if parsed.args.get("having") is not None:
        return False
    return not any(
        isinstance(n, exp.AggFunc)
        for proj in proj_exprs
        for n in proj.walk()
    )


def _expand_select_star(
    proj_exprs: list[Expression], table: "FacadeTable",
) -> list[Expression]:
    """Replace each top-level ``exp.Star`` with one column ref per non-hidden
    column on ``table``, preserving the order of any non-Star projections.
    Only advertised dims expand; a fanning one stays resolvable in grouped queries."""
    column_names = [d.name for d in advertised_dimensions(table)]
    out: list[Expression] = []
    for expr in proj_exprs:
        if isinstance(expr, exp.Star):
            out.extend(
                exp.Column(this=exp.to_identifier(n)) for n in column_names
            )
        else:
            out.append(expr)
    return out


AGG_OVER_METRIC_MESSAGE = (
    "Aggregating over a saved metric or a non-column expression is not "
    "supported yet (only aggregates over base/joined columns are mapped). "
    "Project the saved metric by its name instead."
)


# --- AST helpers -------------------------------------------------------------


_TIME_GRAIN_NAMES: dict[str, TimeGranularity] = {
    "year": TimeGranularity.YEAR,
    "quarter": TimeGranularity.QUARTER,
    "month": TimeGranularity.MONTH,
    "week": TimeGranularity.WEEK,
    "day": TimeGranularity.DAY,
    "hour": TimeGranularity.HOUR,
    "minute": TimeGranularity.MINUTE,
    "second": TimeGranularity.SECOND,
}

# One-arg date-part functions parse to dedicated nodes (exp.Month, …): integer extraction, never a bucket.
_EXTRACTION_CLASSES: dict[type, str] = {
    cls: part for name, part in (
        ("Year", "year"), ("Quarter", "quarter"), ("Month", "month"), ("Week", "week"), ("Day", "day"),
        ("Hour", "hour"), ("Minute", "minute"), ("Second", "second"),
    ) if (cls := getattr(exp, name, None)) is not None
}
_EXTRACTION_PARTS = frozenset(_TIME_GRAIN_NAMES)

# Aggregate AST classes → SLayer aggregation names. COUNT handled separately.
_AGG_CLASS_TO_NAME: dict[type, str] = {
    exp.Sum: "sum",
    exp.Avg: "avg",
    exp.Min: "min",
    exp.Max: "max",
}

_COMPARATOR_SQL: dict[type, str] = {
    exp.GT: ">",
    exp.GTE: ">=",
    exp.LT: "<",
    exp.LTE: "<=",
    exp.EQ: "=",
    exp.NEQ: "<>",
}

# sqlglot DataType.Type → SLayer DataType for CAST(<col> AS <type>). CAST is a
# COARSE wire-OID hint, not a precision-preserving conversion: DECIMAL/NUMERIC →
# DOUBLE, narrow ints → INT (OID int8), TIMESTAMPTZ/LTZ → TIMESTAMP (no TZ).
# Callers needing exact precision/TZ must compute upstream; see pg-facade.md.
_SQLGLOT_TYPE_TO_DATATYPE: dict[DType, DataType] = {
    exp.DataType.Type.TEXT: DataType.STRING,
    exp.DataType.Type.VARCHAR: DataType.STRING,
    exp.DataType.Type.CHAR: DataType.STRING,
    exp.DataType.Type.NCHAR: DataType.STRING,
    exp.DataType.Type.NVARCHAR: DataType.STRING,
    exp.DataType.Type.INT: DataType.INTEGER,
    exp.DataType.Type.BIGINT: DataType.INTEGER,
    exp.DataType.Type.SMALLINT: DataType.INTEGER,
    exp.DataType.Type.TINYINT: DataType.INTEGER,
    exp.DataType.Type.MEDIUMINT: DataType.INTEGER,
    exp.DataType.Type.DOUBLE: DataType.FLOAT,
    exp.DataType.Type.FLOAT: DataType.FLOAT,
    exp.DataType.Type.DECIMAL: DataType.FLOAT,
    exp.DataType.Type.BOOLEAN: DataType.BOOLEAN,
    exp.DataType.Type.DATE: DataType.DATE,
    exp.DataType.Type.TIMESTAMP: DataType.DATETIME,
    exp.DataType.Type.DATETIME: DataType.DATETIME,
    exp.DataType.Type.TIMESTAMPTZ: DataType.DATETIME,
    exp.DataType.Type.TIMESTAMPLTZ: DataType.DATETIME,
}

# Per-pair allowlist of CAST coercions the wire encoders handle losslessly.
# Unknown-source (None) admits only TEXT; identity (X→X) admitted implicitly.
_CAST_ADMITTED_TARGETS: dict[DataType, frozenset] = {
    DataType.DATE: frozenset({DataType.DATE, DataType.DATETIME, DataType.STRING}),
    DataType.DATETIME: frozenset({DataType.DATETIME, DataType.DATE, DataType.STRING}),
    DataType.INTEGER: frozenset({DataType.INTEGER, DataType.FLOAT, DataType.STRING}),
    # DOUBLE → INT dropped: Python int() truncates, Postgres rounds half-even.
    DataType.FLOAT: frozenset({DataType.FLOAT, DataType.STRING}),
    DataType.BOOLEAN: frozenset({DataType.BOOLEAN, DataType.STRING}),
    DataType.STRING: frozenset({DataType.STRING}),
}

# CAST pairs rejected in ORDER BY / GROUP BY because the bare-column engine
# projection would sort/group differently than the casted type under Postgres.
# ORDER BY lossy: every X→TEXT (lex ≠ natural sort); order-preserving pairs stay.
_LOSSY_ORDER_BY_CAST_PAIRS: frozenset = frozenset({
    (DataType.INTEGER, DataType.STRING),
    (DataType.FLOAT, DataType.STRING),
    (DataType.BOOLEAN, DataType.STRING),
    (DataType.DATE, DataType.STRING),
    (DataType.DATETIME, DataType.STRING),
})
# GROUP BY lossy: many-to-one casts where bare-column grouping over-reports
# groups vs the casted column (TIMESTAMP→DATE; INT→DOUBLE past ±2^53).
_LOSSY_GROUP_BY_CAST_PAIRS: frozenset = frozenset({
    (DataType.DATETIME, DataType.DATE),
    (DataType.INTEGER, DataType.FLOAT),
})

# Single source of truth for the GROUP BY string used in lossy-CAST error
# messages and the LEFT-JOIN-subquery forbidden-clauses list.
_GROUP_BY_KIND = "GROUP BY"


def _sqlglot_type_to_datatype(node: exp.DataType) -> DataType | None:
    """Map a sqlglot ``DataType`` node to a SLayer ``DataType``, or ``None`` for
    unmapped members (UUID, JSON, …) so the caller raises unsupported-projection."""
    return _SQLGLOT_TYPE_TO_DATATYPE.get(node.this)


def _is_admitted_cast(source: DataType | None, target: DataType) -> bool:
    """Strict per-pair admission. ``None`` source admits only ``TEXT``."""
    if source is None:
        return target is DataType.STRING
    source, target = canonical_datatype(source), canonical_datatype(target)
    if source == target:
        return True
    return target in _CAST_ADMITTED_TARGETS.get(source, frozenset())


def _field_to_dotted(
    col: exp.Column,
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> str:
    """Reconstruct the dotted reference from a sqlglot ``Column``
    (``"customers"."regions"."name"`` → ``"customers.regions.name"``).

    ``strip_prefix=(schema, table)`` drops a leading ``schema.table.`` qualifier
    (case-insensitive, ``public`` accepted) so ``"public"."orders"."customer_id"``
    resolves to bare ``customer_id``. ``alias_map`` rewrites a leading join-alias
    qualifier to its SLayer dataset name first (``"Stores"."name"`` → ``stores.name``).
    """
    parts: list[str] = []
    for key in ("catalog", "db", "table"):
        node = col.args.get(key)
        if node is None:
            continue
        parts.append(str(node.this) if hasattr(node, "this") else str(node))
    leaf = col.this
    parts.append(str(leaf.this) if hasattr(leaf, "this") else str(leaf))
    parts = _apply_alias_remap(parts, alias_map)
    return ".".join(_apply_strip_prefix(parts, strip_prefix))


def _apply_alias_remap(
    parts: list[str], alias_map: dict[str, str] | None,
) -> list[str]:
    """Rewrite the table-qualifier (2nd-to-last part) to its ``alias_map`` target
    dataset name (case-insensitive), mapping ``<JoinAlias>.<col>`` → ``<dataset>.<col>``;
    return ``parts`` unchanged if no entry matches."""
    if not alias_map or len(parts) < 2:
        return parts
    qual = parts[-2]
    target = alias_map.get(qual)
    if target is None:
        # case-insensitive fallback for quoted-identifier mismatches
        lower = qual.lower()
        for k, v in alias_map.items():
            if k.lower() == lower:
                target = v
                break
    if target is None:
        return parts
    new = list(parts)
    new[-2] = target
    return new


def _apply_strip_prefix(
    parts: list[str], strip_prefix: tuple[str, str] | None,
) -> list[str]:
    """Drop the leading ``schema.table.`` qualifier from ``parts`` when it matches
    ``strip_prefix`` (4-part drops 3, 3-part drops 2, 2-part drops 1); bare and
    unrelated refs pass through. A 4-part ref's catalog must match ``slayer``."""
    if strip_prefix is None:
        return parts
    schema_p, table_p = strip_prefix
    if len(parts) >= 4:
        c = parts[-4].lower()
        s = parts[-3].lower()
        t = parts[-2].lower()
        if (c == CATALOG_NAME.lower()
                and t == table_p.lower()
                and s in {"public", schema_p.lower()}):
            return parts[:-4] + parts[-1:]
    if len(parts) >= 3:
        s = parts[-3].lower()
        t = parts[-2].lower()
        if t == table_p.lower() and s in {"public", schema_p.lower()}:
            return parts[:-3] + parts[-1:]
    if len(parts) == 2 and parts[0].lower() == table_p.lower():
        return parts[1:]
    return parts


def _detect_time_grain_date_trunc(
    node: Expression,
) -> tuple[TimeGranularity, exp.Column] | None:
    """Plain ``DATE_TRUNC(<unit>, <col>)`` detector.

    Does NOT unwrap column-side day offsets — a bare shifted bucket is user
    intent, not the Metabase Sunday-week wrapper (see ``_detect_sunday_week_wrapper``).
    """
    unit = node.args.get("unit")
    col = node.this
    if unit is None:
        return None
    # The unit is a string literal under the dialect-less parse and a bare
    # identifier (``exp.Var``) under the Postgres dialect's TIMESTAMP_TRUNC.
    if isinstance(unit, (exp.Literal, exp.Var)):
        unit_str = str(unit.this).lower()
    else:
        unit_str = str(unit).lower()
    grain = _TIME_GRAIN_NAMES.get(unit_str)
    if grain is None:
        return None
    if isinstance(col, exp.Cast):
        col = col.this
    if not isinstance(col, exp.Column):
        return None
    return grain, col


def _date_trunc_unit(node: Expression) -> str | None:
    """Lowercase unit string of a ``DATE_TRUNC``/``TIMESTAMP_TRUNC`` node, else ``None``."""
    if not isinstance(node, (exp.DateTrunc, exp.TimestampTrunc)):
        return None
    unit = node.args.get("unit")
    if unit is None:
        return None
    if isinstance(unit, (exp.Literal, exp.Var)):
        return str(unit.this).lower()
    return str(unit).lower()


def _detect_sunday_week_wrapper(
    node: Expression,
) -> tuple[TimeGranularity, exp.Column] | None:
    """Recognise Metabase's complete Sunday-week wrapper as a single shape:
    ``CAST(DATE_TRUNC('week', <col> + INTERVAL '1 day') AS DATE) + INTERVAL '-1 day'``,
    mapping it to ``TimeGranularity.WEEK_SUNDAY``.

    Both shift legs (outer -1 day, inner +1 day, each exactly one day) must be
    present together — a partial wrapper is user intent / another gap and must
    keep raising. Returns ``(WEEK_SUNDAY, col)`` on match, else ``None``.
    """
    inner = _unwrap_signed_day_offset(node, expected_sign=-1)
    if inner is node:
        return None  # no outer -1-day shift
    if isinstance(inner, exp.Cast):
        inner = inner.this
    if isinstance(inner, exp.Paren):
        inner = inner.this
    if _TIME_GRAIN_NAMES.get(_date_trunc_unit(inner) or "") != TimeGranularity.WEEK:
        return None
    col = inner.this
    if isinstance(col, exp.Cast):
        col = col.this
    unwrapped_col = _unwrap_signed_day_offset(col, expected_sign=1)
    if unwrapped_col is col:
        return None  # no inner +1-day shift — partial wrapper, not Sunday-week
    if not isinstance(unwrapped_col, exp.Column):
        return None
    return TimeGranularity.WEEK_SUNDAY, unwrapped_col


def _day_interval_sign(node: Expression) -> int | None:
    """``+1`` for ``INTERVAL '1 day'``, ``-1`` for ``INTERVAL '-1 day'``, else ``None``.
    Handles both the dialect-less form (unit in the literal) and the Postgres
    ``INTERVAL '1' DAY`` form (unit a separate node)."""
    if not isinstance(node, exp.Interval):
        return None
    val = node.this
    if not isinstance(val, exp.Literal):
        return None
    s = str(val.this).strip().lower().replace("'", "")
    unit = node.args.get("unit")
    unit_str = ""
    if unit is not None:
        unit_str = str(unit.this if hasattr(unit, "this") else unit).lower()
    if s in {"1", "-1"}:
        if not unit_str.startswith("day"):
            return None
        return 1 if s == "1" else -1
    if s == "1 day":
        return 1
    if s == "-1 day":
        return -1
    return None


def _unwrap_signed_day_offset(
    node: Expression, *, expected_sign: int,
) -> Expression:
    """If ``node`` shifts by exactly ``expected_sign`` days via a single ADD/SUB
    of a one-day interval, return the inner expression; else ``node`` unchanged.
    Direction matters so a user-written shift outside the Sunday-week wrapper is
    preserved (won't match the opposite sign)."""
    if isinstance(node, exp.Paren):
        inner = _unwrap_signed_day_offset(node.this, expected_sign=expected_sign)
        if inner is not node.this:
            return inner
    if isinstance(node, exp.Add):
        # Adding +1 day → net +1; adding -1 day → net -1.
        right_sign = _day_interval_sign(node.expression)
        if right_sign is not None and right_sign == expected_sign:
            return node.this
        left_sign = _day_interval_sign(node.this)
        if left_sign is not None and left_sign == expected_sign:
            return node.expression
    if isinstance(node, exp.Sub):
        # Subtracting +1 day → net -1; subtracting -1 day → net +1.
        right_sign = _day_interval_sign(node.expression)
        if right_sign is not None and -right_sign == expected_sign:
            return node.this
    return node


def _detect_extraction(node: Expression) -> tuple[str, exp.Column] | None:
    """``(part, column)`` when ``node`` is ``MONTH(col)`` and its siblings, ``EXTRACT(<part> FROM col)`` or
    ``date_part('<part>', col)`` for one of the eight date parts, else ``None``."""
    if isinstance(node, exp.Paren):
        return _detect_extraction(node.this)
    part: str | None = None
    target: Expression | None = None
    cls_part = next((p for cls, p in _EXTRACTION_CLASSES.items() if isinstance(node, cls)), None)
    if cls_part is not None:
        part, target = cls_part, node.this
    elif isinstance(node, exp.Extract):
        part, target = str(node.this.name).lower(), node.expression
    elif isinstance(node, exp.Anonymous):
        name, args = str(node.this).lower(), node.args.get("expressions") or []
        if name in _EXTRACTION_PARTS and len(args) == 1:
            part, target = name, args[0]
        elif name == "date_part" and len(args) == 2 and isinstance(args[0], exp.Literal) and args[0].is_string:
            part, target = str(args[0].this).lower(), args[1]
    if part in _EXTRACTION_PARTS and isinstance(target, exp.Column):
        return part, target
    return None


def _alias_for_extraction(
    part: str, col: exp.Column, *, strip_prefix: tuple[str, str] | None = None, alias_map: dict[str, str] | None = None,
) -> str:
    """The canonical projection name every spelling of one extraction shares."""
    return f"date_part('{part}', {_field_to_dotted(col, strip_prefix=strip_prefix, alias_map=alias_map)})"


def _detect_time_grain(node: Expression) -> tuple[TimeGranularity, exp.Column] | None:
    """If ``node`` is ``date_trunc('<grain>', <column>)`` (or the Sunday-week wrapper), return
    ``(granularity, column)``, else ``None``. Also unwraps an outer
    ``CAST(...)`` (Metabase casts DATE-typed trunc results back to DATE)."""
    if isinstance(node, exp.Cast):
        unwrapped = _detect_time_grain(node.this)
        if unwrapped is not None:
            return unwrapped
    sunday_week = _detect_sunday_week_wrapper(node)
    if sunday_week is not None:
        return sunday_week
    if isinstance(node, exp.Paren):
        recur = _detect_time_grain(node.this)
        if recur is not None:
            return recur
    if isinstance(node, (exp.DateTrunc, exp.TimestampTrunc)):
        return _detect_time_grain_date_trunc(node)
    return None


def _alias_for_time_grain(
    grain: TimeGranularity, col: exp.Column,
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> str:
    """The flat projection name for ``month(ordered_at)`` etc.: lowercased
    ``"<grain>(<column-ref>)"`` so it round-trips through GROUP BY / ORDER BY."""
    return f"{grain.value}({_field_to_dotted(col, strip_prefix=strip_prefix, alias_map=alias_map)})"


# --- aggregate-call detection -------------------------


class _AggCall(BaseModel):
    """A recognised SQL aggregate function call in a projection / HAVING."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    agg: str  # SLayer aggregation name: sum/avg/min/max/count/count_distinct
    inner_ref: str | None = None  # dotted column ref, or None for COUNT(*)
    inner_is_field: bool = False  # False → COUNT(*) or non-column arg
    is_count_star: bool = False  # True only for the literal COUNT(*)


def _detect_aggregate(  # NOSONAR(S3776) — flat per-aggregate-kind dispatch; splitting hides the shape
    node: Expression,
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> _AggCall | None:
    """If ``node`` is a SQL aggregate call, classify it into an ``_AggCall``; else
    ``None``. ``COUNT(*)`` → count/no ref; ``COUNT(DISTINCT col)`` → count_distinct;
    ``SUM/AVG/MIN/MAX(col)`` → the matching agg. A non-column argument sets
    ``inner_is_field=False`` (caller raises the saved-metric error). ``strip_prefix``
    / ``alias_map`` normalise the inner column ref as in ``_field_to_dotted``.
    """
    def _dot(col: exp.Column) -> str:
        return _field_to_dotted(col, strip_prefix=strip_prefix, alias_map=alias_map)
    if isinstance(node, exp.Count):
        inner = node.this
        if isinstance(inner, exp.Star):
            return _AggCall(agg="count", inner_is_field=False, is_count_star=True)
        if isinstance(inner, exp.Distinct):
            exprs = inner.expressions
            if len(exprs) == 1 and isinstance(exprs[0], exp.Column):
                return _AggCall(
                    agg="count_distinct",
                    inner_ref=_dot(exprs[0]),
                    inner_is_field=True,
                )
            return _AggCall(agg="count_distinct", inner_is_field=False)
        if isinstance(inner, exp.Column):
            return _AggCall(
                agg="count", inner_ref=_dot(inner), inner_is_field=True,
            )
        # COUNT(<non-column expression>) — not the row-count star.
        return _AggCall(agg="count", inner_is_field=False)
    for cls, name in _AGG_CLASS_TO_NAME.items():
        if isinstance(node, cls):
            inner = node.this
            if isinstance(inner, exp.Column):
                return _AggCall(
                    agg=name, inner_ref=_dot(inner), inner_is_field=True,
                )
            return _AggCall(agg=name, inner_ref=None, inner_is_field=False)
    return None


def _agg_expression(call: _AggCall) -> str:
    """The functional metric expression for a recognised aggregate."""
    if call.is_count_star:
        return "count(*)"
    return functional_agg_text(source=call.inner_ref or "", suffix=call.agg)


def _saved_metric_names(table: FacadeTable) -> set[str]:
    """Names of saved ``DatasetMetric`` metrics (expression == name)."""
    return {m.name for m in table.metrics if m.metric_expression == m.name}


def _assert_local_metric(metric: FacadeMetric) -> None:
    """Reject cross-dataset metric projection (dotted name) in a flat SELECT.

    The catalog pre-expands cross-dataset metrics into dotted-name entries a
    hand-written ref can still resolve to; letting one into
    ``SlayerQuery.metrics[*].name`` trips the validator or mis-keys the engine
    result. Guard mirrors ``catalog.py:local_metrics``.
    """
    if "." in metric.name:
        raise TranslationError(
            f"Cross-dataset metric {metric.name!r} cannot be projected in "
            f"a flat SELECT. Use a saved metric or rewrite as a multi-"
            f"stage query."
        )


def _metric_for_aggregate(
    call: _AggCall, table: FacadeTable, metrics_by_expression: dict[str, FacadeMetric],
) -> FacadeMetric:
    """Resolve an aggregate call to its catalog ``FacadeMetric``. The catalog
    pre-expands every eligible column × aggregation, so an expression lookup
    validates column existence + aggregation eligibility in one step; failures
    raise ``TranslationError``.
    """
    # Only literal COUNT(*) is the row-count star; other non-column args need a
    # multi-stage rewrite.
    if not call.is_count_star and not call.inner_is_field:
        raise TranslationError(AGG_OVER_METRIC_MESSAGE)
    expression = _agg_expression(call)
    metric = metrics_by_expression.get(expression)
    if metric is not None:
        _assert_local_metric(metric)
        return metric
    # Distinguish the saved-metric case for a clearer message.
    if call.inner_ref is not None and call.inner_ref in _saved_metric_names(table):
        raise TranslationError(AGG_OVER_METRIC_MESSAGE)
    raise TranslationError(
        f"Aggregate {expression!r} is not available on table {table.name!r} — "
        f"the column may not exist or the aggregation may not be allowed for it."
    )


# --- table resolution --------------------------------------------------------


def _flatten_catalog(catalog: FacadeCatalog) -> dict[str, list[tuple[str, FacadeTable]]]:
    """Build a (dataset_name → [(schema, table), …]) index for bare-name lookup."""
    by_name: dict[str, list[tuple[str, FacadeTable]]] = {}
    for sch in catalog.schemas:
        for tbl in sch.tables:
            by_name.setdefault(tbl.name, []).append((sch.name, tbl))
    return by_name


def _unwrap_identifier(node: Expression | None) -> str | None:
    """Pull the string value out of a sqlglot identifier-ish node."""
    if node is None:
        return None
    return str(node.this) if hasattr(node, "this") else str(node)


def _resolve_qualified_table(
    *, schema_str: str, table_name: str, catalog: FacadeCatalog,
) -> tuple[str, FacadeTable]:
    # Honour an explicit schema qualifier that actually exists in the catalog.
    for sch in catalog.schemas:
        if sch.name != schema_str:
            continue
        for tbl in sch.tables:
            if tbl.name == table_name:
                return sch.name, tbl
        raise TranslationError(
            f"Unknown table {table_name!r} in schema {schema_str!r}"
        )
    # Pg-facade fall-back: accept ``public`` as a synonym for the sole schema
    # (the facade always advertises ``public``). Only unambiguous with one
    # schema; with several, ``public.<table>`` would cross isolation → reject.
    if schema_str.lower() == "public" and len(catalog.schemas) == 1:
        return _resolve_bare_table(table_name=table_name, catalog=catalog)
    raise TranslationError(f"Unknown schema: {schema_str!r}")


def _resolve_bare_table(
    *, table_name: str, catalog: FacadeCatalog,
) -> tuple[str, FacadeTable]:
    matches = _flatten_catalog(catalog).get(table_name, [])
    if not matches:
        raise TranslationError(f"Unknown table: {table_name!r}")
    if len(matches) > 1:
        candidates = ", ".join(f"{s}.{t.name}" for s, t in matches)
        raise TranslationError(
            f"Ambiguous table name {table_name!r}; qualify with one of: "
            f"{candidates}"
        )
    return matches[0]


def _resolve_query_datasource(
    *, table: FacadeTable, join_plan: "_JoinPlan | None",
) -> str | None:
    """Datasource the engine should execute against, or raise on a cross-datasource
    query (FROM and an explicitly joined table resolving to different sources),
    which SLayer cannot execute."""
    sources: set[str] = set()
    if table.dataset_ref is not None and table.dataset_ref.data_source:
        sources.add(table.dataset_ref.data_source)
    if (
        join_plan is not None
        and join_plan.target_table.dataset_ref is not None
        and join_plan.target_table.dataset_ref.data_source
    ):
        sources.add(join_plan.target_table.dataset_ref.data_source)
    if len(sources) > 1:
        raise TranslationError(
            "cross-datasource queries are not supported (referenced "
            f"datasources: {sorted(sources)})"
        )
    return next(iter(sources), None)


def _resolve_table(
    from_clause: exp.From, catalog: FacadeCatalog,
) -> tuple[str, FacadeTable]:
    """Resolve a SELECT's FROM into ``(schema_name, FacadeTable)``, handling the
    three qualification forms: ``catalog.schema.table`` (must match ``slayer``),
    ``schema.table``, and bare ``table`` (unique match across schemas, else error).
    """
    inner = from_clause.this
    if not isinstance(inner, exp.Table):
        raise TranslationError(
            f"FROM clause must reference a table, got "
            f"{type(inner).__name__}"
        )
    table_name = _unwrap_identifier(inner.this)
    if not table_name:
        raise TranslationError("FROM clause is missing a table name")
    schema_str = _unwrap_identifier(inner.args.get("db"))
    catalog_str = _unwrap_identifier(inner.args.get("catalog"))

    if catalog_str is not None and catalog_str.lower() != CATALOG_NAME.lower():
        raise TranslationError(
            f"Unknown catalog: {catalog_str!r} (only {CATALOG_NAME!r} is exposed)"
        )

    if schema_str is not None:
        return _resolve_qualified_table(
            schema_str=schema_str, table_name=table_name, catalog=catalog,
        )
    return _resolve_bare_table(table_name=table_name, catalog=catalog)


# --- projection translation --------------------------------------------------


class _ProjectionItem(BaseModel):
    """One resolved projection entry."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    projected_name: str  # what the BI tool sees (alias or natural name)
    metric: FacadeMetric | None = None
    dimension: FacadeDimension | None = None
    time_grain: TimeGranularity | None = None
    time_grain_underlying: FacadeDimension | None = None
    # A date-part extraction of ``time_grain_underlying`` (``month``, …).
    extraction: str | None = None
    # CAST(<column> AS <type>) target: overrides projection_types[i], leaving
    # the engine alias and SlayerQuery metric/dimension untouched.
    cast_target: DataType | None = None


def _resolve_time_grain_projection(
    *,
    grain: TimeGranularity,
    col: exp.Column,
    alias_name: str | None,
    table: FacadeTable,
    dims_by_name: dict[str, FacadeDimension],
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> _ProjectionItem:
    dotted = _field_to_dotted(col, strip_prefix=strip_prefix, alias_map=alias_map)
    dim = dims_by_name.get(dotted)
    if dim is None:
        raise TranslationError(
            f"Unknown dimension {dotted!r} inside time-grain "
            f"{grain.value}() on table {table.name!r}"
        )
    if not dim.is_time:
        raise TranslationError(
            f"Dimension {dotted!r} is not a time column; cannot wrap "
            f"in {grain.value}()"
        )
    return _ProjectionItem(
        projected_name=alias_name or _alias_for_time_grain(
            grain, col, strip_prefix=strip_prefix, alias_map=alias_map,
        ),
        dimension=dim,
        time_grain=grain,
        time_grain_underlying=dim,
    )


def _resolve_extraction_projection(
    *,
    part: str,
    col: exp.Column,
    alias_name: str | None,
    table: FacadeTable,
    dims_by_name: dict[str, FacadeDimension],
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> _ProjectionItem:
    dotted = _field_to_dotted(col, strip_prefix=strip_prefix, alias_map=alias_map)
    dim = dims_by_name.get(dotted)
    if dim is None or not dim.is_time:
        raise TranslationError(
            f"{part}() extracts a date part of a time column; {dotted!r} is not one on table {table.name!r}"
        )
    return _ProjectionItem(
        projected_name=alias_name or _alias_for_extraction(part, col, strip_prefix=strip_prefix, alias_map=alias_map),
        dimension=dim,
        time_grain_underlying=dim,
        extraction=part,
    )


def _resolve_aggregate_projection(
    *,
    call: _AggCall,
    alias_name: str | None,
    table: FacadeTable,
    metrics_by_expression: dict[str, FacadeMetric],
) -> _ProjectionItem:
    """Map a SQL aggregate call to the same projection item a bare metric
    name would produce."""
    metric = _metric_for_aggregate(
        call=call, table=table, metrics_by_expression=metrics_by_expression,
    )
    return _ProjectionItem(
        projected_name=alias_name or metric.name,
        metric=metric,
    )


def _resolve_field_projection(
    *,
    body: exp.Column,
    alias_name: str | None,
    table: FacadeTable,
    metrics_by_name: dict[str, FacadeMetric],
    dims_by_name: dict[str, FacadeDimension],
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> _ProjectionItem:
    dotted = _field_to_dotted(body, strip_prefix=strip_prefix, alias_map=alias_map)
    if dotted in metrics_by_name:
        metric = metrics_by_name[dotted]
        _assert_local_metric(metric)
        return _ProjectionItem(
            projected_name=alias_name or dotted,
            metric=metric,
        )
    if dotted in dims_by_name:
        return _ProjectionItem(
            projected_name=alias_name or dotted,
            dimension=dims_by_name[dotted],
        )
    raise TranslationError(
        f"Unknown projection item {dotted!r} on table {table.name!r}"
    )


def _detect_field_cast(
    body: Expression,
) -> tuple[exp.Column, DataType] | None:
    """If ``body`` is ``CAST(<Column> AS <supported_type>)``, return ``(inner_col,
    target_data_type)``, else ``None``. Requires a bare ``exp.Column`` inner
    (aggregates/wrappers/arithmetic out of scope); ``exp.TryCast`` is rejected."""
    if not isinstance(body, exp.Cast) or isinstance(body, exp.TryCast):
        return None
    inner = body.this
    if not isinstance(inner, exp.Column):
        return None
    target = _sqlglot_type_to_datatype(body.to)
    if target is None:
        return None
    return inner, target


def _resolve_field_cast_projection(
    *,
    body: exp.Column,
    cast_target: DataType,
    alias_name: str | None,
    table: FacadeTable,
    metrics_by_name: dict[str, FacadeMetric],
    dims_by_name: dict[str, FacadeDimension],
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> _ProjectionItem:
    """Resolve ``CAST(<column> AS <type>)`` to a projection item that runs the bare
    column through the engine and overrides the wire OID via ``cast_target``,
    enforcing the strict per-pair coercion allowlist."""
    inner = _resolve_field_projection(
        body=body, alias_name=alias_name, table=table,
        metrics_by_name=metrics_by_name, dims_by_name=dims_by_name,
        strip_prefix=strip_prefix, alias_map=alias_map,
    )
    source = _item_cast_source_type(inner)
    if not _is_admitted_cast(source=source, target=cast_target):
        offending = exp.Cast(this=body, to=exp.DataType.build(cast_target.kind.value)).sql()
        raise TranslationError(
            f"Unsupported CAST: cannot project {source!s} column as "
            f"{cast_target!s} ({offending!r}). Admitted coercions: see "
            f"docs/interfaces/pg-facade.md."
        )
    return inner.model_copy(update={"cast_target": cast_target})


# Hygiene-scalar wrappers Metabase uses for fingerprint queries → printable name.
_HYGIENE_FUNC_CLASSES: dict[type, str] = {
    exp.Substring: "SUBSTRING",
    exp.Upper: "UPPER",
    exp.Lower: "LOWER",
    exp.Trim: "TRIM",
    exp.Length: "LENGTH",
    # exp.Left / exp.Right exist for some dialects; check at runtime.
}
for _cls_name in ("Left", "Right"):
    _cls = getattr(exp, _cls_name, None)
    if _cls is not None:
        _HYGIENE_FUNC_CLASSES[_cls] = _cls_name.upper()

# Anonymous-form hygiene calls (sqlglot doesn't always lift them to a Func
# subclass) — names match `_function_name_lower` output.
_HYGIENE_ANONYMOUS_NAMES = {"substr", "substring", "left", "right",
                            "upper", "lower", "trim", "length"}


def _detect_hygiene_wrapper(body: Expression) -> tuple[str, exp.Column] | None:
    """If ``body`` is a hygiene-scalar wrapper around exactly one column
    reference, return ``(printable_func_name, inner_col)``. Otherwise None.
    """
    for cls, name in _HYGIENE_FUNC_CLASSES.items():
        if isinstance(body, cls):
            inner = body.this
            if isinstance(inner, exp.Column):
                return name, inner
            return None
    if isinstance(body, exp.Anonymous):
        fname = str(body.this).lower()
        if fname in _HYGIENE_ANONYMOUS_NAMES:
            args = body.args.get("expressions") or []
            if args and isinstance(args[0], exp.Column):
                return fname.upper(), args[0]
    return None


def _is_fingerprint_shape_wrap(
    inner_col: exp.Column, *, strip_prefix: tuple[str, str] | None,
) -> bool:
    """True iff ``inner_col`` is shaped like Metabase's fingerprint projection — a
    3-part qualified ref whose ``schema.table.`` prefix matches the FROM table.
    Hand-written ``LENGTH(name)`` etc. does NOT match and stays an error, so the
    unsupported projection is surfaced rather than silently returning bare values."""
    if strip_prefix is None:
        return False
    qualifier_parts = sum(
        1 for k in ("catalog", "db", "table") if inner_col.args.get(k) is not None
    )
    if qualifier_parts < 2:
        return False  # not a 3-part (or deeper) qualified ref
    # strip_prefix dropping something confirms the schema.table prefix matches.
    raw = _raw_field_parts(inner_col)
    stripped = _apply_strip_prefix(list(raw), strip_prefix)
    return len(stripped) < len(raw)


def _raw_field_parts(col: exp.Column) -> list[str]:
    """The qualifier parts plus leaf identifier of ``col``, in order."""
    parts: list[str] = []
    for key in ("catalog", "db", "table"):
        node = col.args.get(key)
        if node is None:
            continue
        parts.append(str(node.this) if hasattr(node, "this") else str(node))
    leaf = col.this
    parts.append(str(leaf.this) if hasattr(leaf, "this") else str(leaf))
    return parts


def _build_projection_lookups(
    table: FacadeTable,
    *,
    extra_dims_by_name: dict[str, FacadeDimension] | None = None,
    extra_metrics_by_name: dict[str, FacadeMetric] | None = None,
    extra_metrics_by_expression: dict[str, FacadeMetric] | None = None,
) -> tuple[dict[str, FacadeMetric], dict[str, FacadeMetric], dict[str, FacadeDimension]]:
    """Assemble the (metrics_by_name, metrics_by_formula, dims_by_name) lookups
    from the table metadata, overlaid with dynamic-join extras when supplied."""
    metrics_by_name = {m.name: m for m in table.metrics}
    metrics_by_expression = {m.metric_expression: m for m in table.metrics}
    dims_by_name = {d.name: d for d in table.dimensions}
    if extra_dims_by_name:
        dims_by_name.update(extra_dims_by_name)
    if extra_metrics_by_name:
        metrics_by_name.update(extra_metrics_by_name)
    if extra_metrics_by_expression:
        metrics_by_expression.update(extra_metrics_by_expression)
    return metrics_by_name, metrics_by_expression, dims_by_name


def _resolve_projection(  # NOSONAR(S3776) — flat dispatch over projection-expression shapes; one branch per shape by design
    expressions: Sequence[Expression], table: FacadeTable,
    *,
    schema_name: str | None = None,
    alias_map: dict[str, str] | None = None,
    extra_dims_by_name: dict[str, FacadeDimension] | None = None,
    extra_metrics_by_name: dict[str, FacadeMetric] | None = None,
    extra_metrics_by_expression: dict[str, FacadeMetric] | None = None,
    allow_field_cast: bool = True,
) -> list[_ProjectionItem]:
    """Walk the projection list, classifying each item against the table.

    ``extra_dims_by_name`` / ``extra_metrics_by_*`` carry a dynamic LEFT-JOIN
    target's materialised ``<target>.<col>`` lookups. ``allow_field_cast`` gates
    the CAST branch: pg-facade passes ``True`` (its wire encoders coerce), Flight
    passes ``False`` (its Arrow schema-binding has no value-coercion pass).
    """
    metrics_by_name, metrics_by_expression, dims_by_name = _build_projection_lookups(
        table,
        extra_dims_by_name=extra_dims_by_name,
        extra_metrics_by_name=extra_metrics_by_name,
        extra_metrics_by_expression=extra_metrics_by_expression,
    )
    # Schema-qualified FROM: let column refs with the same prefix strip to bare.
    strip_prefix: tuple[str, str] | None = (
        (schema_name, table.name) if schema_name else None
    )

    out: list[_ProjectionItem] = []
    for expr in expressions:
        if isinstance(expr, exp.Star):
            raise TranslationError(SELECT_STAR_MESSAGE)

        alias_name: str | None = None
        body: Expression = expr
        if isinstance(expr, exp.Alias):
            alias_name = str(expr.alias)
            body = expr.this

        grain_match = _detect_time_grain(body)
        if grain_match is not None:
            grain, col = grain_match
            out.append(_resolve_time_grain_projection(
                grain=grain, col=col, alias_name=alias_name,
                table=table, dims_by_name=dims_by_name,
                strip_prefix=strip_prefix, alias_map=alias_map,
            ))
            continue
        extraction = _detect_extraction(body)
        if extraction is not None:
            part, col = extraction
            out.append(_resolve_extraction_projection(
                part=part, col=col, alias_name=alias_name, table=table, dims_by_name=dims_by_name,
                strip_prefix=strip_prefix, alias_map=alias_map,
            ))
            continue

        agg_call = _detect_aggregate(body, strip_prefix=strip_prefix, alias_map=alias_map)
        if agg_call is not None:
            out.append(_resolve_aggregate_projection(
                call=agg_call, alias_name=alias_name, table=table,
                metrics_by_expression=metrics_by_expression,
            ))
            continue

        # CAST(<column> AS <type>): runs after the time-grain unwrap and the
        # aggregate detector (both take precedence). Gated by allow_column_cast.
        if allow_field_cast:
            cast_match = _detect_field_cast(body)
            if cast_match is not None:
                inner_col, cast_target = cast_match
                out.append(_resolve_field_cast_projection(
                    body=inner_col, cast_target=cast_target,
                    alias_name=alias_name, table=table,
                    metrics_by_name=metrics_by_name, dims_by_name=dims_by_name,
                    strip_prefix=strip_prefix, alias_map=alias_map,
                ))
                continue

        if isinstance(body, exp.Column):
            out.append(_resolve_field_projection(
                body=body, alias_name=alias_name, table=table,
                metrics_by_name=metrics_by_name, dims_by_name=dims_by_name,
                strip_prefix=strip_prefix, alias_map=alias_map,
            ))
            continue

        # Hygiene-scalar wrappers (Metabase field-value rescan): drop the wrapper
        # and project the bare column under the user's alias.
        hygiene = _detect_hygiene_wrapper(body)
        if hygiene is not None and _is_fingerprint_shape_wrap(
            hygiene[1], strip_prefix=strip_prefix,
        ):
            func_name, inner_col = hygiene
            logger.debug(
                "hygiene-scalar wrapper %r dropped for fingerprint projection "
                "(column %r)",
                func_name, _field_to_dotted(inner_col, strip_prefix=strip_prefix),
            )
            out.append(_resolve_field_projection(
                body=inner_col, alias_name=alias_name, table=table,
                metrics_by_name=metrics_by_name, dims_by_name=dims_by_name,
                strip_prefix=strip_prefix, alias_map=alias_map,
            ))
            continue

        raise TranslationError(
            f"Unsupported projection expression: {body.sql()!r}"
        )
    return out


# --- WHERE translation -------------------------------------------------------


def _split_and_chain(node: Expression) -> list[Expression]:
    """Flatten a top-level AND chain into its conjuncts."""
    out: list[Expression] = []
    stack = [node]
    while stack:
        cur = stack.pop()
        if isinstance(cur, exp.And):
            stack.append(cur.expression)
            stack.append(cur.this)
        else:
            out.append(cur)
    return out


def _lift_time_between(
    conj: exp.Between, time_dim_names: set[str],
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> tuple[str, str, str] | None:
    col = conj.this
    if not isinstance(col, exp.Column):
        return None
    dotted = _field_to_dotted(col, strip_prefix=strip_prefix, alias_map=alias_map)
    if dotted not in time_dim_names:
        return None
    lo = _literal_str(conj.args.get("low"))
    hi = _literal_str(conj.args.get("high"))
    if lo and hi:
        return dotted, lo, hi
    return None


def _aggregate_alias_for_field(
    side: Expression,
    items_by_projected_name: dict[str, "_ProjectionItem"],
    *, strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
    metrics_by_name: Mapping[str, FacadeMetric] | None = None,
) -> FacadeMetric | None:
    """The metric a column reference names: a projected aggregate's alias, else a catalog metric by name.

    A projected dimension sharing the name wins, so it is never read as an aggregate.
    """
    if not isinstance(side, exp.Column):
        return None
    name = _field_to_dotted(side, strip_prefix=strip_prefix, alias_map=alias_map)
    item = items_by_projected_name.get(name)
    if item is not None:
        return item.metric
    return (metrics_by_name or {}).get(name)


_FLIPPED_COMPARATOR: dict[type, type] = {
    exp.GT: exp.LT, exp.LT: exp.GT, exp.GTE: exp.LTE, exp.LTE: exp.GTE, exp.EQ: exp.EQ, exp.NEQ: exp.NEQ,
}


def _is_literal_operand(node: Expression) -> bool:
    return isinstance(node, exp.Literal) or (isinstance(node, exp.Neg) and isinstance(node.this, exp.Literal))


def _literal_last(conj: Expression) -> Expression:
    """``100 < x`` → ``x > 100``."""
    flipped = _FLIPPED_COMPARATOR.get(type(conj))
    if flipped is None or not _is_literal_operand(conj.this) or _is_literal_operand(conj.expression):
        return conj
    return flipped(this=conj.expression.copy(), expression=conj.this.copy())


def _metric_filter(
    conj: Expression,
    items_by_projected_name: dict[str, "_ProjectionItem"],
    *, strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
    metrics_by_name: Mapping[str, FacadeMetric] | None = None,
    temporal_fields: AbstractSet[str] = frozenset(),
) -> str | None:
    """``conj`` as an aggregate filter, each metric reference (projected aggregate alias or catalog metric) replaced
    by its metric expression and each time bound's literals as instants; ``None`` when it names no metric.

    Metabase compiles post-aggregation filters to alias-bearing SQL (``WHERE "count" > 1``).
    """
    found: list[FacadeMetric] = []

    def swap(node: Expression) -> Expression:
        metric = _aggregate_alias_for_field(
            node, items_by_projected_name, strip_prefix=strip_prefix, alias_map=alias_map,
            metrics_by_name=metrics_by_name,
        )
        if metric is None:
            return node
        found.append(metric)
        return exp.var(metric.metric_expression)

    temporal = _temporal_predicate(temporal_fields, strip_prefix=strip_prefix, alias_map=alias_map)
    instantized = conj.transform(lambda n: _instantized_time_bound(n, temporal) or n)
    rewritten = _literal_last(instantized).transform(swap)
    if not found:
        return None
    normalised = _normalise_predicate_fields(
        _expand_between(rewritten), strip_prefix=strip_prefix, alias_map=alias_map)
    return _rewrite_neq(normalised.sql())


_DATE_ONLY_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_TIME_BOUND_OPS: dict[type, str] = {**_COMPARATOR_SQL, exp.NEQ: "!="}


def _temporal_literal_text(node: Expression) -> str | None:
    """The text of a string literal or a typed ``DATE '…'`` / ``TIMESTAMP '…'`` literal."""
    if isinstance(node, exp.Cast) and node.to.this in (exp.DataType.Type.DATE, exp.DataType.Type.TIMESTAMP):
        node = node.this
    return str(node.this) if isinstance(node, exp.Literal) and node.is_string else None


def _as_instant(node: Expression) -> Expression:
    """A date-only temporal literal as the string literal of its midnight instant; else unchanged."""
    text = _temporal_literal_text(node)
    if text is None:
        return node
    return exp.Literal.string(f"{text} 00:00:00" if _DATE_ONLY_RE.fullmatch(text) else text)


def _instantized_time_bound(node: Expression, temporal: Callable[[Expression], bool]) -> Expression | None:
    """``node`` with its date-only literals as midnight instants when it is a time bound
    (a DATE / TIMESTAMP column compared with a temporal literal); else ``None``."""
    if isinstance(node, exp.Between) and temporal(node.this):
        return exp.Between(this=node.this, low=_as_instant(node.args["low"]), high=_as_instant(node.args["high"]))
    if type(node) in _TIME_BOUND_OPS:
        if temporal(node.this) and _temporal_literal_text(node.expression) is not None:
            return type(node)(this=node.this, expression=_as_instant(node.expression))
        if temporal(node.expression) and _temporal_literal_text(node.this) is not None:
            return type(node)(this=_as_instant(node.this), expression=node.expression)
    return None


def _expand_between(node: Expression) -> Expression:
    """Every ``x BETWEEN lo AND hi`` as ``(x >= lo AND x <= hi)``: the filter DSL has no ``BETWEEN``."""
    def expand(n: Expression) -> Expression:
        if not isinstance(n, exp.Between):
            return n
        return exp.Paren(this=exp.And(
            this=exp.GTE(this=n.this, expression=n.args["low"]),
            expression=exp.LTE(this=n.this.copy(), expression=n.args["high"]),
        ))
    return node.transform(expand)


def _temporal_predicate(
    temporal_fields: AbstractSet[str],
    *, strip_prefix: tuple[str, str] | None, alias_map: dict[str, str] | None,
) -> Callable[[Expression], bool]:
    def temporal(node: Expression) -> bool:
        return isinstance(node, exp.Column) and _field_to_dotted(
            node, strip_prefix=strip_prefix, alias_map=alias_map,
        ) in temporal_fields
    return temporal


def _classify_where_conjunct(
    conj: Expression, time_dim_names: set[str],
    *,
    temporal_fields: AbstractSet[str] = frozenset(),
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> tuple[tuple[str, str, str] | None, str | None]:
    """Classify a single conjunct.

    Returns ``((time_dim, low, high), None)`` for a two-literal ``BETWEEN`` on a
    time dimension, which lifts to ``time_dimensions[*].date_range``. Relational
    comparators (``>=``/``>``/``<=``/``<``) do NOT lift — a one-sided bound would
    render as ``BETWEEN x AND NULL`` (never true, silent zero rows), so they fall
    through to the verbatim path. Returns ``(None, verbatim_sql)`` otherwise.

    The engine's Mode-B DSL parses ``SlayerQuery.filter``
    and only accepts single-dot dotted paths. Before serialising the
    verbatim fallback, normalise any ``exp.Column`` nodes in the
    predicate via ``strip_prefix`` so a WHERE clause like
    ``"public"."orders"."total" > 0`` lands as ``"total" > 0`` in
    SlayerQuery.filter, not as the original 3-part-qualified form that
    the DSL parser would reject.
    """
    temporal = _temporal_predicate(temporal_fields, strip_prefix=strip_prefix, alias_map=alias_map)
    instantized = conj.transform(lambda n: _instantized_time_bound(n, temporal) or n)
    if isinstance(instantized, exp.Between):
        lifted = _lift_time_between(
            instantized, time_dim_names, strip_prefix=strip_prefix, alias_map=alias_map,
        )
        if lifted is not None:
            return lifted, None
    normalised = _normalise_predicate_fields(
        _expand_between(instantized), strip_prefix=strip_prefix, alias_map=alias_map,
    )
    op = _TIME_BOUND_OPS.get(type(normalised))
    if op is not None and _instantized_time_bound(conj, temporal) is not None:
        return None, f"{normalised.this.sql()} {op} {normalised.expression.sql()}"
    return None, _rewrite_neq(normalised.sql())


def _normalise_predicate_fields(
    node: Expression,
    *,
    strip_prefix: tuple[str, str] | None,
    alias_map: dict[str, str] | None = None,
) -> Expression:
    """Walk ``node`` and rewrite every ``exp.Column``: apply ``alias_map``
    first (so ``<JoinAlias>.<col>`` becomes ``<dataset>.<col>``), then
    ``strip_prefix`` (so the parent table's ``schema.table.`` qualifier
    drops), then ALWAYS emit the identifiers UNQUOTED.

    The un-quoting is load-bearing, not cosmetic. ``SlayerQuery.filter``
    is parsed by the Mode B (Python-AST) DSL, where a double-quoted
    ``"merchantId"`` is a STRING LITERAL identical to ``'merchantId'`` —
    NOT a column reference (Python doesn't distinguish quote styles).
    Emitting the quoted form silently rewrites ``WHERE "merchantId" = 'x'``
    into the constant-vs-constant comparison ``'merchantId' = 'x'``, which
    matches no rows. Bare identifiers resolve as columns. We un-quote every
    column regardless of whether alias_map / strip_prefix changed anything,
    so this fires for the common ``FROM "Table" WHERE "col" = 'x'`` shape
    that has neither a schema prefix nor a join alias.
    """

    def rewrite(child: Expression) -> Expression:
        if not isinstance(child, exp.Column):
            return child
        original = _raw_field_parts(child)
        parts = _apply_alias_remap(list(original), alias_map)
        parts = _apply_strip_prefix(parts, strip_prefix)
        # Rebuild the Column with UNQUOTED identifiers. Even when the parts
        # are unchanged, the original may carry ``quoted=True`` that must be
        # dropped for the DSL to see a column rather than a string literal.
        new = exp.Column(this=exp.Identifier(this=parts[-1], quoted=False))
        if len(parts) >= 2:
            new.set("table", exp.Identifier(this=parts[-2], quoted=False))
        if len(parts) >= 3:
            new.set("db", exp.Identifier(this=parts[-3], quoted=False))
        if len(parts) >= 4:
            new.set("catalog", exp.Identifier(this=parts[-4], quoted=False))
        return new

    return node.transform(rewrite)


def _literal_str(node: Expression | None) -> str | None:
    if node is None:
        return None
    if isinstance(node, exp.Literal):
        return str(node.this)
    return None


def _rewrite_neq(sql: str) -> str:
    """SQL ``!=`` → SLayer DSL ``<>`` (DSL preference per §6.2)."""
    return sql.replace("!=", "<>")


# SQL reserved words Metabase v0.62 uses as unquoted column aliases in its
# captured corpus (e.g. ``AS select``, ``AS update``, ``AS delete`` in the
# table-privileges CTE). sqlglot rejects these without quotes; we
# preprocess by quoting them on a parse-fail retry.
_KEYWORD_ALIAS_QUOTE = re.compile(
    r"\b(AS)\s+(select|update|insert|delete|create|drop|alter|grant|revoke)\b",
    re.IGNORECASE,
)


def _quote_keyword_aliases(sql: str) -> str:
    """Quote unquoted SQL-keyword aliases. ``AS select`` → ``AS "select"``."""
    return _KEYWORD_ALIAS_QUOTE.sub(
        lambda m: f'{m.group(1)} "{m.group(2)}"', sql,
    )


def _parse_with_keyword_alias_fallback(
    sql: str, *, dialect: str | None,
) -> Expression:
    """Parse ``sql`` with sqlglot. On failure, retry once with unquoted
    SQL keyword aliases auto-quoted — Metabase's table-privileges CTE
    (corpus #8) uses ``AS select`` / ``AS update`` / ``AS delete`` which
    sqlglot rejects, but Postgres accepts. Raises ``TranslationError``
    with the original parse error if both attempts fail."""
    try:
        return sqlglot.parse_one(sql, dialect=dialect)  # pyright: ignore[reportReturnType] — parse_one's Expr TypeVar
    except sqlglot.errors.SqlglotError as primary:
        retry_sql = _quote_keyword_aliases(sql)
        if retry_sql == sql:
            raise TranslationError(f"SQL parse error: {primary}") from primary
        try:
            return sqlglot.parse_one(retry_sql, dialect=dialect)  # pyright: ignore[reportReturnType] — parse_one's Expr TypeVar
        except sqlglot.errors.SqlglotError:
            raise TranslationError(f"SQL parse error: {primary}") from primary


def _apply_where(
    where: exp.Where | None,
    time_dims_built: dict[str, TimeDimension],
    items_by_projected_name: dict[str, "_ProjectionItem"],
    filters_out: list[str],
    *,
    temporal_fields: AbstractSet[str] = frozenset(),
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
    metrics_by_name: Mapping[str, FacadeMetric] | None = None,
) -> bool:
    """Walk the WHERE chain; route conjuncts naming a metric to aggregate
    filters, lift time-dim filters, append verbatim rest. True when any conjunct reads an aggregate."""
    if where is None:
        return False
    reads_aggregate = False
    time_dim_names = set(time_dims_built.keys())
    for conj in _split_and_chain(where.this):
        metric_form = _metric_filter(
            conj, items_by_projected_name, strip_prefix=strip_prefix, alias_map=alias_map,
            metrics_by_name=metrics_by_name, temporal_fields=temporal_fields | time_dim_names,
        )
        if metric_form is not None:
            filters_out.append(metric_form)
            reads_aggregate = True
            continue
        lifted, verbatim = _classify_where_conjunct(
            conj, time_dim_names, temporal_fields=temporal_fields | time_dim_names,
            strip_prefix=strip_prefix, alias_map=alias_map,
        )
        if lifted is not None:
            name, lo, hi = lifted
            time_dims_built[name].date_range = [lo, hi]
        elif verbatim is not None:
            filters_out.append(verbatim)
    return reads_aggregate


def _apply_having(
    having: exp.Having | None,
    table: FacadeTable,
    items_by_projected_name: dict[str, "_ProjectionItem"],
    filters_out: list[str],
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
    extra_metrics_by_expression: dict[str, FacadeMetric] | None = None,
    metrics_by_name: Mapping[str, FacadeMetric] | None = None,
    temporal_fields: AbstractSet[str] = frozenset(),
) -> None:
    """Map HAVING conjuncts naming a metric, and ``HAVING <agg(col)> <cmp> <literal>``,
    to aggregate filters, which the engine classifies as HAVING.

    ``extra_metrics_by_expression`` overlay covers dynamic-join
    targets whose metrics aren't yet in the catalog's projection.
    """
    if having is None:
        return
    metrics_by_expression = {m.metric_expression: m for m in table.metrics}
    if extra_metrics_by_expression:
        metrics_by_expression.update(extra_metrics_by_expression)
    for conj in _split_and_chain(having.this):
        # Metric-name form (``HAVING "rev" > 1000``) wins before the agg-call form.
        metric_form = _metric_filter(
            conj, items_by_projected_name, strip_prefix=strip_prefix, alias_map=alias_map,
            metrics_by_name=metrics_by_name, temporal_fields=temporal_fields,
        )
        if metric_form is not None:
            filters_out.append(metric_form)
            continue
        while isinstance(conj, exp.Paren):
            conj = conj.this
        op_sql = _COMPARATOR_SQL.get(type(conj))
        if op_sql is None:
            raise TranslationError(
                f"Unsupported HAVING expression: {conj.sql()!r}; expected "
                f"<aggregate> <comparison> <literal>."
            )
        lhs, rhs = conj.this, conj.expression
        agg_lhs = _detect_aggregate(lhs, strip_prefix=strip_prefix, alias_map=alias_map)
        agg_rhs = _detect_aggregate(rhs, strip_prefix=strip_prefix, alias_map=alias_map)
        if agg_lhs is not None and agg_rhs is None and _is_literal_operand(rhs):
            _metric_for_aggregate(call=agg_lhs, table=table, metrics_by_expression=metrics_by_expression)
            filters_out.append(f"{_agg_expression(agg_lhs)} {op_sql} {rhs.sql()}")
        elif agg_rhs is not None and agg_lhs is None and _is_literal_operand(lhs):
            _metric_for_aggregate(call=agg_rhs, table=table, metrics_by_expression=metrics_by_expression)
            flipped = _flip_comparator(op_sql)
            filters_out.append(f"{_agg_expression(agg_rhs)} {flipped} {lhs.sql()}")
        else:
            raise TranslationError(
                f"Unsupported HAVING expression: {conj.sql()!r}; expected "
                f"exactly one aggregate compared to a literal."
            )


def _flip_comparator(op_sql: str) -> str:
    """Flip a comparator so ``100 < SUM(x)`` becomes ``SUM(x) > 100``."""
    return {">": "<", "<": ">", ">=": "<=", "<=": ">=", "=": "=", "<>": "<>"}[op_sql]


# --- ORDER BY / GROUP BY -----------------------------------------------------


def _item_cast_source_type(item: _ProjectionItem) -> DataType | None:
    """Return the underlying source DataType of a CAST-projected item, or
    None when the source type is unknown (custom metric without a declared
    ``data_type``). Caller MUST gate on ``item.cast_target is not None``
    before calling this — the helper's None return is intentionally
    overloaded with the unknown-source case so the lossy-pair check can
    treat unknown-source casts as lossy by default."""
    if item.metric is not None:
        return item.metric.data_type
    if item.dimension is not None:
        return item.dimension.data_type
    return None


def _cast_pair_is_lossy(
    *, source: DataType | None, target: DataType,
    lossy_pairs: frozenset,
) -> bool:
    """A cast is lossy when either: (a) the source is known and (source,
    target) is in ``lossy_pairs``, or (b) the source is unknown — the only
    admitted unknown-source target is TEXT (see ``_is_admitted_cast``)
    which is always lossy for ORDER BY (lex vs engine's natural sort).
    For GROUP BY the unknown-source path is admitted because the engine's
    bare-value grouping preserves whatever per-value distinction TEXT
    would expose."""
    if source is None:
        return target is DataType.STRING
    return (canonical_datatype(source), canonical_datatype(target)) in lossy_pairs


def _lossy_cast_error_message(
    *, kind: str, name: str, source: DataType | None, target: DataType,
) -> str:
    """One-line user-facing message for the lossy-CAST-pair rejection. The
    ``kind`` is ``ORDER BY`` or ``GROUP BY``; ``name`` is the user-visible
    identifier the message points at (typically the alias). ``source`` is
    None when the underlying metric/dimension has no declared data_type
    (custom metric path), which is treated as lossy by default."""
    source_str = str(source) if source is not None else "unknown"
    return (
        f"{kind} on CAST projection {name!r} with lossy pair "
        f"{source_str}→{target!s} is unsupported: the engine query projects "
        f"the bare column, so the underlying sort/group semantics don't "
        f"match the casted type. Use the bare column, or wait for engine-"
        f"side CAST pushdown."
    )


def _reject_lossy_cast_or_pass(
    *, kind: str, name: str, item: _ProjectionItem, lossy_pairs: frozenset,
) -> None:
    """If ``item`` is a CAST projection AND its (source, target) pair is
    lossy under bare-column ORDER BY / GROUP BY semantics, raise. Otherwise
    no-op. Unknown-source casts (custom metrics without a declared
    data_type) are admitted as None→TEXT only; ``_cast_pair_is_lossy``
    treats that case as lossy for ORDER BY by default."""
    if item.cast_target is None:
        return
    source = _item_cast_source_type(item)
    if not _cast_pair_is_lossy(
        source=source, target=item.cast_target, lossy_pairs=lossy_pairs,
    ):
        return
    raise TranslationError(_lossy_cast_error_message(
        kind=kind, name=name, source=source, target=item.cast_target,
    ))


def _resolve_order_by_item(
    body: Expression,
    item_by_projected_name: dict[str, _ProjectionItem],
    metric_item_by_expression: dict[str, _ProjectionItem],
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> tuple[_ProjectionItem, str]:
    """Look up the projection item an ORDER BY term resolves to.

    Tries the bare-name lookup first (alias or canonical metric name from
    ``_order_by_name``); on miss, fallback maps a literal aggregate
    call (``ORDER BY SUM(revenue)``) to the projection registered under a
    different alias (``SELECT SUM(revenue) AS "rev"``) by matching on the
    aggregate's canonical ``metric_expression``. Returns ``(item, name)`` so
    the lossy-CAST check downstream has both the resolved item and
    the user-visible name for error messaging. Raises ``TranslationError``
    if neither path resolves.
    """
    name = _order_by_name(body, strip_prefix=strip_prefix, alias_map=alias_map)
    item = item_by_projected_name.get(name)
    if item is None:
        agg = _detect_aggregate(body, strip_prefix=strip_prefix, alias_map=alias_map)
        if agg is not None:
            item = metric_item_by_expression.get(_agg_expression(agg))
    if item is None:
        raise TranslationError(
            f"ORDER BY column {name!r} is not in the projection list"
        )
    return item, name


def _translate_order_by(
    order: exp.Order | None,
    item_by_projected_name: dict[str, _ProjectionItem],
    *,
    items: Sequence[_ProjectionItem] = (),
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> list[OrderItem]:
    if order is None:
        return []
    # when a SELECT aliases an aggregate (``SUM(revenue) AS "rev"``)
    # and the ORDER BY repeats the call literally (``ORDER BY SUM(revenue)``),
    # ``_order_by_name`` returns the canonical metric name (``"revenue_sum"``)
    # — but ``item_by_projected_name`` is keyed on the user alias (``"rev"``).
    # Build a fallback map keyed by ``metric.measure_formula`` so a repeated
    # aggregate call resolves to the same projection the alias does.
    metric_item_by_expression: dict[str, _ProjectionItem] = {
        item.metric.metric_expression: item
        for item in item_by_projected_name.values()
        if item.metric is not None
    }
    out: list[OrderItem] = []
    for ord_expr in order.args.get("expressions") or []:
        if not isinstance(ord_expr, exp.Ordered):
            continue
        direction = "desc" if ord_expr.args.get("desc") else "asc"
        ordinal = _ordinal(ord_expr.this, count=len(items))
        item, name = (items[ordinal - 1], items[ordinal - 1].projected_name) if ordinal is not None else (
            _resolve_order_by_item(
                ord_expr.this, item_by_projected_name, metric_item_by_expression,
                strip_prefix=strip_prefix, alias_map=alias_map,
            )
        )
        _reject_lossy_cast_or_pass(
            kind="ORDER BY", name=name, item=item,
            lossy_pairs=_LOSSY_ORDER_BY_CAST_PAIRS,
        )
        if item.extraction is not None:
            out.append(OrderItem.model_validate({"field": _extraction_expression(item), "direction": direction}))
            continue
        if item.metric is not None:
            # use the projection's SELECT alias, not the catalog
            # ``FacadeMetric.name``. ``_record_metric`` registered the SLayer
            # metric under ``projected_name``, so the OrderItem must point
            # at the same name. Pre-fix the engine saw ``FieldRef("row_count")``
            # against a metric named ``"count"`` and DuckDB rejected with
            # ``Referenced column "orders.row_count" not found``.
            ref = FieldRef(name=item.projected_name)
        else:
            assert item.dimension is not None
            ref = FieldRef.from_string(item.dimension.dimension_ref)
        out.append(OrderItem(field=ref.spelling, direction=direction))
    return out


def _ordinal(node: Expression, *, count: int) -> int | None:
    """A 1-based select-list position written as an integer literal (``ORDER BY 1``), else ``None``."""
    if isinstance(node, exp.Literal) and not node.is_string and str(node.this).isdigit():
        position = int(str(node.this))
        if 1 <= position <= count:
            return position
    return None


def _order_by_name(
    body: Expression,
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> str:
    """Resolve an ORDER BY term to its projected name.

    A bare column / alias resolves by name. An aggregate term
    (``ORDER BY SUM(amount)``) resolves to the same canonical metric name
    a bare ``amount_sum`` projection would, so it matches the projection
    item registered for ``SUM(amount)``.
    """
    if isinstance(body, exp.Column):
        return _field_to_dotted(body, strip_prefix=strip_prefix, alias_map=alias_map)
    agg = _detect_aggregate(body, strip_prefix=strip_prefix, alias_map=alias_map)
    if agg is not None and agg.inner_is_field:
        return f"{agg.inner_ref}_{agg.agg}"
    if agg is not None and agg.is_count_star:
        return "row_count"
    grain_match = _detect_time_grain(body)
    if grain_match is not None:
        grain, col = grain_match
        return _alias_for_time_grain(grain, col, strip_prefix=strip_prefix, alias_map=alias_map)
    extraction = _detect_extraction(body)
    if extraction is not None:
        return _alias_for_extraction(*extraction, strip_prefix=strip_prefix, alias_map=alias_map)
    return body.sql()


def _validate_group_by(  # NOSONAR(S3776) — single GROUP BY validation pass; extraction adds indirection
    group: exp.Group | None,
    derived: list[str],
    item_by_projected_name: dict[str, _ProjectionItem],
    *,
    strip_prefix: tuple[str, str] | None = None,
    alias_map: dict[str, str] | None = None,
) -> None:
    """Apply the strict-on-extras / lenient-on-omissions policy (§6.1).

    ``item_by_projected_name`` is consulted only to look up the projection
    item behind a user-facing name so the lossy-CAST-pair rejection
    can fire. Membership validation still runs against the ``derived`` list
    (which carries time-grain canonical forms in addition to the projected
    names) to preserve the existing strict-on-extras behaviour.
    """
    if group is None:
        return
    derived_set = set(derived)
    user_items: list[str] = []
    for g in group.args.get("expressions") or []:
        if isinstance(g, exp.Column):
            user_items.append(_field_to_dotted(g, strip_prefix=strip_prefix, alias_map=alias_map))
        else:
            grain_match = _detect_time_grain(g)
            if grain_match is not None:
                grain, col = grain_match
                user_items.append(_alias_for_time_grain(
                    grain, col, strip_prefix=strip_prefix, alias_map=alias_map,
                ))
                continue
            extraction = _detect_extraction(g)
            if extraction is not None:
                user_items.append(_alias_for_extraction(*extraction, strip_prefix=strip_prefix, alias_map=alias_map))
                continue
            user_items.append(g.sql())
    for u in user_items:
        if u not in derived_set:
            # GROUP BY positional refs (GROUP BY 1) and aggregate terms are
            # tolerated — the dimension set is derived from the projection,
            # so a positional / aggregate GROUP BY adds nothing to validate.
            if _is_ignorable_group_item(u):
                continue
            raise TranslationError(
                f"GROUP BY item {u!r} is not in the projection's derived "
                f"dimension set ({sorted(derived_set)})"
            )
        # reject GROUP BY on CAST projections
        # whose (source, target) pair is lossy under bare-column grouping.
        # Unknown-source casts (only admitted as None→TEXT) are admitted
        # here — the engine's per-value grouping already collapses to the
        # same set of TEXT representations.
        item = item_by_projected_name.get(u)
        if item is None:
            continue
        _reject_lossy_cast_or_pass(
            kind=_GROUP_BY_KIND, name=u, item=item,
            lossy_pairs=_LOSSY_GROUP_BY_CAST_PAIRS,
        )


def _is_ignorable_group_item(item: str) -> bool:
    """``GROUP BY 1`` (positional) is ignorable; the derived dim set already
    captures the grouping."""
    return item.isdigit()


def _reject_lossy_cast_in_implicit_grouping(
    group: exp.Group | None, items: Sequence[_ProjectionItem],
) -> None:
    """When the user omits an explicit GROUP BY
    but projects at least one dimension, SLayer auto-groups (dim-only-dedup
    when there are no metrics, mandatory dim-group when there are
    metrics). The auto-grouping is by the bare engine column, so a
    CAST-projected dimension with a lossy (source, target) pair has the
    same correctness gap as an explicit ``GROUP BY <alias>`` would. Run
    the same lossy check the explicit-GROUP-BY path runs, on each
    dim-shaped CAST item.

    No-op when ``group is not None``: the explicit path's
    ``_validate_group_by`` already covers that case.
    """
    if group is not None:
        return
    for item in items:
        if item.dimension is None:
            continue
        _reject_lossy_cast_or_pass(
            kind=_GROUP_BY_KIND, name=item.projected_name, item=item,
            lossy_pairs=_LOSSY_GROUP_BY_CAST_PAIRS,
        )


# --- main entry point --------------------------------------------------------


def _is_start_transaction(node: Expression) -> bool:
    """`START TRANSACTION` parses oddly: sqlglot sees `START` as a column and
    `TRANSACTION` as an alias. Match that pattern explicitly."""
    if not isinstance(node, exp.Alias):
        return False
    body = node.this
    if not isinstance(body, exp.Column):
        return False
    body_name = (
        str(body.this.this) if hasattr(body.this, "this") else str(body.this)
    ).upper()
    alias_name = str(node.alias).upper()
    return body_name == "START" and alias_name == "TRANSACTION"


def _extract_set_setting(parsed: exp.Set) -> SetSettingOp | None:
    """Extract a ``SetSettingOp`` from a clean ``SET <name> = <value>`` /
    ``SET <name> TO <value>`` AST. Returns ``None`` for multi-item SETs or
    SetItem shapes whose body isn't a single ``EQ(Column(Identifier), rhs)``
    pair — those are silently no-op'd by the caller.

    Dotted custom names (``SET myapp.user_id
    = '42'``) parse as ``Column(table='myapp', name='user_id')``;
    reconstruct the dotted form so ``SHOW myapp.user_id`` round-trips.
    """
    items = parsed.args.get("expressions") or []
    if len(items) != 1:
        return None
    item = items[0]
    body = item.this if hasattr(item, "this") else None
    if not isinstance(body, exp.EQ):
        return None
    lhs = body.this
    rhs = body.expression
    if not isinstance(lhs, exp.Column):
        return None
    # LHS is the setting name — Postgres GUC names are case-insensitive; we
    # normalise to lowercase. For multi-part `a.b.c.name` shapes (custom
    # GUCs like `myapp.user_id` or `my.app.user_id`) reconstruct the full
    # dotted form via lhs.parts (Codex round 4 F2). Bare names have a
    # single part and produce the same string as `lhs.name`.
    name = ".".join(part.name for part in lhs.parts).lower()
    value = _extract_setting_value(rhs)
    if value is None:
        return None
    return SetSettingOp(name=name, value=value)


def _extract_setting_value(rhs: Expression | None) -> str | None:
    """Return the string value of a ``SET`` rhs node, robust across the
    parser's literal vs. identifier vs. variable encodings:

    - ``Literal(this='UTF8', is_string=True)`` → ``'UTF8'``
    - ``Var(this='UTF8')``                      → ``'UTF8'`` (unquoted form
       pgjdbc emits for `SET client_encoding TO UTF8`)
    - ``Var(this='DEFAULT')``                   → ``'DEFAULT'`` (treated as
       literal string; users wanting reset semantics use ``RESET``)
    - ``Column`` / ``Identifier``               → name
    - ``Cast(this=<literal-like>)``             → recurse one level (Codex
       round 4 F3: after extended-protocol bind substitution the rhs may
       arrive as ``'foo'::text``)

    Returns ``None`` for shapes we don't recognise so the caller can decide
    to silently no-op the SET rather than store a malformed value.
    """
    if rhs is None:
        return None
    if isinstance(rhs, exp.Cast):
        return _extract_setting_value(rhs.this)
    # Signed numeric literals — `SET extra_float_digits = -1` parses as
    # `Neg(Literal(1))` (Codex round 5 F2). Recurse and prefix the sign.
    if isinstance(rhs, exp.Neg):
        inner = _extract_setting_value(rhs.this)
        return f"-{inner}" if inner is not None else None
    if isinstance(rhs, exp.Literal):
        return str(rhs.this)
    if isinstance(rhs, exp.Var):
        return str(rhs.this)
    if isinstance(rhs, exp.Identifier):
        return str(rhs.this)
    if isinstance(rhs, exp.Column):
        return rhs.name
    return None


def _extract_reset_setting(parsed: exp.Command) -> ResetSettingOp | None:
    """Extract ``RESET <name>`` or ``RESET ALL`` intent from an ``exp.Command``
    root. Returns ``None`` for the bare ``RESET`` spelling — defensive
    fallback (drivers don't emit this in practice).

    Multi-word names (``RESET TIME ZONE`` / ``RESET SESSION AUTHORIZATION``)
    are returned with internal whitespace preserved and lowercased; the
    Postgres facade's ``_apply_reset_setting`` alias-resolves them via the
    same ``_SHOW_ALIASES`` table that ``SHOW`` consults.
    """
    expr = parsed.expression
    if expr is None:
        return None
    # Mirror the pattern used by ``_show_setting_name`` for robustness across
    # sqlglot's various expression shapes.
    raw = expr.this if hasattr(expr, "this") else expr
    name = str(raw).strip().strip("'\"")
    if name.upper() == "ALL":
        return ResetSettingOp(reset_all=True)
    # Collapse multi-word names into a single-space lowercase form so the
    # facade can apply the alias table (`"TIME ZONE"` → `"time zone"` →
    # `"timezone"`).
    name = re.sub(r"\s+", " ", name).lower()
    return ResetSettingOp(name=name)


# Single-identifier-or-dotted-chain validation regex (single quantifier on
# identifier chars; the optional dotted-tail uses one bounded `*` segment —
# safe from ReDoS / S5852). Used below to validate the name half of a
# Command-form SET after the value has been peeled off by plain string ops.
# Accepts both `application_name` and `myapp.user_id` shapes to stay
# consistent with the exp.Set path's lhs.parts reconstruction (Codex
# round 5 F3).
_COMMAND_SET_NAME_RE = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*")


def _command_expression_text(expr) -> str:
    """Extract raw text from a Command's ``expression`` slot (which sqlglot
    sometimes carries as a bare ``str`` and sometimes as a node)."""
    if isinstance(expr, str):
        return expr
    if hasattr(expr, "this"):
        return str(expr.this)
    return str(expr)


def _extract_command_form_set(parsed: exp.Command) -> SetSettingOp | None:
    """For an ``exp.Command(this='SET', expression='<raw>')`` root, try to
    parse the raw expression text into a ``(name, value)`` pair.

    Returns ``None`` for shapes the spec cuts: multi-word names
    (``SET TIME ZONE 'UTC'``), ``SET SESSION CHARACTERISTICS …``, no
    value, etc. Implementation uses plain string operations rather than
    a multi-segment regex to keep clear of catastrophic backtracking
    (Sonar S5852).
    """
    expr = parsed.expression
    if expr is None:
        return None
    raw = _command_expression_text(expr).strip().rstrip(";").strip()
    if not raw:
        return None
    # Find the first separator on the original raw so internal whitespace
    # inside captured values is preserved (Codex round 4 F1). `=` wins over
    # ` TO ` so `SET x = TO_DATE(...)` never accidentally splits on TO.
    # The TO match uses `\sTO\s` with case-insensitive matching: each `\s`
    # is a single-char (bounded) match — no ReDoS risk under S5852, and it
    # accepts tab / newline separators the round-2 regex did.
    eq_idx = raw.find("=")
    if eq_idx != -1:
        name = raw[:eq_idx].strip()
        value = raw[eq_idx + 1:].strip()
    else:
        to_match = re.search(r"\sTO\s", raw, flags=re.IGNORECASE)
        if to_match is None:
            return None
        name = raw[:to_match.start()].strip()
        value = raw[to_match.end():].strip()
    if not name or not value:
        return None
    if not _COMMAND_SET_NAME_RE.fullmatch(name):
        return None
    return SetSettingOp(name=name.lower(), value=value)


def _classify_noop_root(parsed: Expression) -> NoOpResult | None:
    """Classify SET/SHOW/BEGIN/COMMIT/ROLLBACK roots into a NoOpResult with a
    facade-neutral ``command_tag``; ``None`` if not a no-op root.

    Also extracts the parsed-out ``SET <name> = <value>`` and
    ``RESET <name>`` / ``RESET ALL`` shapes onto ``set_setting`` /
    ``reset_setting`` for the Postgres facade to apply per-connection.
    """
    if isinstance(parsed, exp.Transaction):
        return NoOpResult(command_tag="BEGIN")
    if isinstance(parsed, exp.Commit):
        return NoOpResult(command_tag="COMMIT")
    if isinstance(parsed, exp.Rollback):
        return NoOpResult(command_tag="ROLLBACK")
    if isinstance(parsed, exp.Set):
        return NoOpResult(
            command_tag="SET", set_setting=_extract_set_setting(parsed),
        )
    if _is_start_transaction(parsed):
        return NoOpResult(command_tag="START TRANSACTION")
    if isinstance(parsed, exp.Command):
        verb = str(parsed.this).upper() if parsed.this else ""
        # "SET" covers spellings sqlglot cannot parse into exp.Set, e.g.
        # pgjdbc's setTransactionIsolation() emitting `SET SESSION
        # CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL ...`. We
        # acknowledge but do not capture (set_setting stays None) since
        # the rhs isn't a clean (name, value) pair.
        if verb == "RESET":
            return NoOpResult(
                command_tag="RESET",
                reset_setting=_extract_reset_setting(parsed),
            )
        if verb == "SET":
            # also try to extract a (name, value) pair
            # from the Command-form fallback so spellings like
            # `SET search_path = public, extensions` round-trip through
            # SHOW. Multi-word names (`SET TIME ZONE 'UTC'`) and
            # session-characteristics spellings deliberately don't match
            # the regex and remain silent no-ops.
            return NoOpResult(
                command_tag="SET",
                set_setting=_extract_command_form_set(parsed),
            )
        if verb in {"SHOW", "USE"}:
            return NoOpResult(command_tag=verb)
    return None


def _unwrap_probe(
    probe: "RowBatch | ProbeMatcherOutcome",
) -> ProbeResult:
    """Normalise a probe matcher's return value into a ``ProbeResult``.

    ``ProbeMatcher`` may return either a bare ``RowBatch`` (Flight default)
    or a ``ProbeMatcherOutcome`` (Postgres facade, carrying an optional
    session-setting mutation hint from ``set_config``). Both shapes
    collapse into ``ProbeResult`` here so the dispatcher's branch count
    stays low (Sonar S3776).
    """
    if isinstance(probe, ProbeMatcherOutcome):
        return ProbeResult(
            batch=probe.batch, settings_mutation=probe.settings_mutation,
        )
    return ProbeResult(batch=probe)


# Transaction-open statements. sqlglot's postgres dialect parses bare ``BEGIN``
# / ``START TRANSACTION`` but REJECTS the characteristic forms Metabase emits
# (``BEGIN READ ONLY``, ``START TRANSACTION ISOLATION LEVEL …``). The facade is
# read-only, so every variant is a no-op that just opens a transaction; we
# recognise them BEFORE the parse to avoid the parse error entirely.
#
# The characteristic run uses a POSSESSIVE quantifier (``[^;]*+``) so the
# engine can't backtrack into it when the trailing ``;?\s*$`` fails to match.
# The prior ``(?:\s+[^;]*?)?\s*;?\s*$`` form had ``\s`` matched by both the
# lazy inner class and the trailing ``\s*``, so a crafted long whitespace run
# before a mid-string ``;`` drove O(n²) backtracking on the asyncio loop —
# stalling every connection (SonarCloud ReDoS finding, PR #221).
_TX_START_RE = re.compile(
    r"^\s*START\s+TRANSACTION\b[^;]*+;?\s*$",
    re.IGNORECASE | re.DOTALL,
)
_TX_BEGIN_RE = re.compile(
    r"^\s*BEGIN\b(?:\s+(?:WORK|TRANSACTION))?[^;]*+;?\s*$",
    re.IGNORECASE | re.DOTALL,
)


def _classify_transaction_open(sql: str) -> NoOpResult | None:
    """Recognise ``BEGIN`` / ``START TRANSACTION`` (with optional
    characteristics like ``READ ONLY`` / ``ISOLATION LEVEL …``) pre-parse.

    Returns a ``NoOpResult`` opening a transaction, or ``None`` when the
    statement isn't a transaction-open. ``COMMIT`` / ``ROLLBACK`` / ``END``
    parse fine on their own and are handled by ``_classify_noop_root``.
    """
    if _TX_START_RE.match(sql):
        return NoOpResult(command_tag="START TRANSACTION")
    if _TX_BEGIN_RE.match(sql):
        return NoOpResult(command_tag="BEGIN")
    return None


def translate(
    sql: str,
    catalog: FacadeCatalog,
    *,
    dialect: str | None = None,
    probe_matcher: ProbeMatcher | None = None,
    catalog_sql_executor: (
        "CatalogSqlExecutorProtocol | Callable[[], CatalogSqlExecutorProtocol] | None"
    ) = None,
    allow_field_cast: bool = True,
    expand_star_in_browse_mode: bool = False,
) -> TranslatorResult:
    """Translate a SQL string into a TranslatorResult.

    ``dialect`` is passed to the sqlglot parser only. ``probe_matcher``
    overrides the default Flight probe whitelist (the Postgres facade
    injects a datasource-aware one). ``catalog_sql_executor`` routes
    catalog SQL through an in-memory DuckDB (the Postgres facade does
    this; Flight passes ``None`` and falls back to ``match_info_schema``).

    ``expand_star_in_browse_mode``: when True, a ``SELECT *`` with no
    GROUP BY / HAVING / aggregate expands to every non-hidden column
    of the table (pg-facade convenience for interactive psql sessions).
    When False (default — Flight's contract), ``SELECT *`` always
    raises, since Flight's clients (dbt-SL JDBC, Tableau, etc.) project
    explicit metric/dim names by construction and a bare ``*`` from
    them almost always indicates a query-builder bug worth surfacing.

    Raises ``TranslationError`` on user-visible failures.
    """
    # Step 0 — transaction-open shim (before parse): sqlglot rejects the
    # characteristic forms (``BEGIN READ ONLY`` etc.) that BI tools wrap reads
    # in, so recognise them here rather than letting the parse fail.
    tx_open = _classify_transaction_open(sql)
    if tx_open is not None:
        return tx_open

    token = _IN_FACADE_PARSE.set(True)
    try:
        parsed = _parse_with_keyword_alias_fallback(sql, dialect=dialect)
    finally:
        _IN_FACADE_PARSE.reset(token)

    # Step 2 — probe-query whitelist (runs first so facade-specific probes,
    # e.g. SHOW for Postgres, win before generic root classification).
    pm = probe_matcher or match_probe
    probe = pm(parsed)
    if probe is not None:
        return _unwrap_probe(probe)

    # Step 3 — AST root classification.
    if isinstance(parsed, (exp.Insert, exp.Update, exp.Delete, exp.Merge,
                            exp.TruncateTable)):
        raise TranslationError(READ_ONLY_MESSAGE)
    if isinstance(parsed, (exp.Create, exp.Drop, exp.Alter)):
        raise TranslationError(READ_ONLY_MESSAGE)
    noop = _classify_noop_root(parsed)
    if noop is not None:
        return noop

    # Step 4 — runs BEFORE the "must be exp.Select" gate so catalog
    # UNIONs / set-ops / WITH-only constructs reach the executor.
    catalog_result = _route_catalog_query(
        parsed=parsed, sql=sql, catalog=catalog, catalog_sql_executor=catalog_sql_executor)
    if catalog_result is not None:
        return catalog_result

    if not isinstance(parsed, exp.Select):
        raise TranslationError(
            f"Unsupported statement: {type(parsed).__name__}"
        )

    # Step 5 / 6 — SLayer-table translation.
    return _translate_slayer_select(
        parsed, catalog, allow_field_cast=allow_field_cast,
        expand_star_in_browse_mode=expand_star_in_browse_mode,
    )


def _route_catalog_query(
    *,
    parsed: Expression,
    sql: str,
    catalog: FacadeCatalog,
    catalog_sql_executor: "CatalogSqlExecutorProtocol | Callable[[], CatalogSqlExecutorProtocol] | None",
) -> TranslatorResult | None:
    """DuckDB catalog executor (Postgres facade) or canned info-schema answer (Flight facade).

    Non-catalog statements return ``None`` and continue to SLayer-table translation.
    """
    if catalog_sql_executor is None:
        if not isinstance(parsed, exp.Select):
            return None
        info = match_info_schema(parsed=parsed, catalog=catalog)
        return InfoSchemaResult(batch=info) if info is not None else None
    from slayer.facade.catalog_sql import is_catalog_only  # ALLOW(import-not-top): circular import with catalog_sql
    if not is_catalog_only(parsed):
        return None
    # A zero-arg factory defers the DuckDB materialisation to catalog queries only.
    executor = catalog_sql_executor() if callable(catalog_sql_executor) else catalog_sql_executor
    return PgCatalogResult(batch=executor.execute(parsed=parsed, sql=sql))


# Lightweight Protocol so the translator doesn't pull catalog_sql at import
# time (which would create a duckdb-at-import dependency for Flight).
class CatalogSqlExecutorProtocol(Protocol):
    """Protocol the catalog SQL executor must satisfy. Defined here so
    ``translate`` can type-annotate its parameter without importing
    catalog_sql (which imports duckdb)."""

    def execute(self, *, parsed: Expression, sql: str) -> RowBatch: ...


class _ProjectionPlan(BaseModel):
    """Pieces of a SlayerQuery derived from the SELECT projection."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    metrics: list[dict]
    dimension_refs: list[FieldRef]
    expression_dims: list[str]
    time_dims: list[TimeDimension]
    time_dim_by_name: dict[str, TimeDimension]
    derived_dims: list[str]
    field_name_mapping: list[tuple[str, str]]
    projection_types: list[DataType | None]


def _record_metric(*, plan: _ProjectionPlan, item: _ProjectionItem) -> None:
    assert item.metric is not None
    plan.metrics.append({
        "metric": item.metric.metric_expression,
        "alias": item.projected_name,
    })
    plan.field_name_mapping.append((item.projected_name, item.projected_name))
    # CAST(<metric_ref> AS T) overrides the declared metric type.
    plan.projection_types.append(item.cast_target or item.metric.data_type)


def _record_time_grain(
    *, plan: _ProjectionPlan, item: _ProjectionItem, table: FacadeTable,
) -> None:
    assert item.time_grain is not None and item.time_grain_underlying is not None
    dotted = item.time_grain_underlying.dimension_ref
    td = TimeDimension.model_validate({"field": dotted, "granularity": item.time_grain})
    plan.time_dims.append(td)
    plan.time_dim_by_name[dotted] = td
    plan.derived_dims.append(item.projected_name)
    # When the projection aliases the time-grain expression (Metabase emits
    # ``SELECT CAST(DATE_TRUNC('month', ordered_at) AS DATE) AS "ordered_at"``
    # together with ``GROUP BY CAST(DATE_TRUNC('month', ordered_at) AS DATE)``)
    # the GROUP BY validator computes the canonical ``month(ordered_at)`` form
    # for the unaliased GROUP BY expression. Register both forms so either one
    # validates against the projection's derived dimension set.
    canonical = f"{item.time_grain.value}({dotted})"
    if canonical != item.projected_name:
        plan.derived_dims.append(canonical)
    engine_alias = f"{table.name}.{dotted}"
    plan.field_name_mapping.append((engine_alias, item.projected_name))
    underlying = item.time_grain_underlying.data_type
    temporal = underlying in TEMPORAL_DATATYPES
    plan.projection_types.append(bucket_type(underlying, item.time_grain) if temporal else underlying)


def _record_extraction(
    *, plan: _ProjectionPlan, item: _ProjectionItem, table: FacadeTable,
) -> None:
    assert item.extraction is not None and item.time_grain_underlying is not None
    expression = _extraction_expression(item)
    plan.expression_dims.append(expression)
    plan.derived_dims.append(item.projected_name)
    if expression != item.projected_name:
        plan.derived_dims.append(expression)
    key = derived_entry_key(parse_expr(expression), reader=None, datasets_by_name={})
    plan.field_name_mapping.append((key if "." in key else f"{table.name}.{key}", item.projected_name))
    plan.projection_types.append(DataType.INTEGER)


def _extraction_expression(item: _ProjectionItem) -> str:
    assert item.extraction is not None and item.time_grain_underlying is not None
    return f"date_part('{item.extraction}', {item.time_grain_underlying.dimension_ref})"


def _record_dimension(
    *, plan: _ProjectionPlan, item: _ProjectionItem, table: FacadeTable,
) -> None:
    assert item.dimension is not None
    plan.dimension_refs.append(FieldRef.from_string(item.dimension.dimension_ref))
    plan.derived_dims.append(item.projected_name)
    # (mirrors the time-grain canonical-alias trick): when the
    # projection aliases a joined-col dim (e.g. ``"Stores"."name" AS
    # "Stores__name"``) the GROUP BY / ORDER BY may reference the alias-
    # qualified form, which alias-remap rewrites to the dotted SLayer
    # form (``stores.name``). Register that form too so validation finds it.
    if item.dimension.dimension_ref != item.projected_name:
        plan.derived_dims.append(item.dimension.dimension_ref)
    engine_alias = f"{table.name}.{item.dimension.dimension_ref}"
    plan.field_name_mapping.append((engine_alias, item.projected_name))
    # CAST(<dim_ref> AS T) overrides the declared dim type.
    plan.projection_types.append(item.cast_target or item.dimension.data_type)


def _build_projection_plan(
    items: Sequence[_ProjectionItem], table: FacadeTable,
) -> _ProjectionPlan:
    plan = _ProjectionPlan(
        metrics=[], dimension_refs=[], expression_dims=[], time_dims=[], time_dim_by_name={},
        derived_dims=[], field_name_mapping=[], projection_types=[],
    )
    for item in items:
        if item.metric is not None:
            _record_metric(plan=plan, item=item)
        elif item.time_grain is not None:
            _record_time_grain(plan=plan, item=item, table=table)
        elif item.extraction is not None:
            _record_extraction(plan=plan, item=item, table=table)
        else:
            _record_dimension(plan=plan, item=item, table=table)
    return plan


def _index_items_by_canonical_form(
    items: Sequence[_ProjectionItem],
) -> dict[str, _ProjectionItem]:
    """Index projection items by alias plus canonical forms (time-grain only).

    Time-grain items are also keyed by ``grain(col)`` so an unaliased
    Metabase-style GROUP BY / ORDER BY (``ORDER BY CAST(DATE_TRUNC('month',
    ordered_at) AS DATE)``) resolves against the aliased projection.

    Column-CAST items are intentionally NOT registered here: CAST
    projection is a wire-type override that leaves the engine query
    projecting the bare column, so ``ORDER BY CAST(col AS T)`` would sort by
    the engine column's natural type (numeric/temporal) instead of the
    casted type's semantics (e.g. lex for TEXT), and
    ``GROUP BY CAST(ts AS DATE)`` would group per-timestamp instead of
    per-date. Both are silently wrong. We reject these queries with the
    existing "ORDER BY column not in projection list" / GROUP BY
    strict-on-extras error and the user aliases the CAST projection to
    reference it (``SELECT CAST(c AS T) AS x ... ORDER BY x``).
    """
    by_name: dict[str, _ProjectionItem] = {item.projected_name: item for item in items}
    for item in items:
        if item.time_grain is not None and item.time_grain_underlying is not None:
            canonical = (
                f"{item.time_grain.value}({item.time_grain_underlying.dimension_ref})"
            )
            by_name.setdefault(canonical, item)
        elif item.extraction is not None:
            by_name.setdefault(_extraction_expression(item), item)
    return by_name


def _parse_int_literal(node: Expression | None) -> int | None:
    """Pull an int out of ``LIMIT N`` / ``OFFSET N`` style nodes."""
    if node is None or not isinstance(node.expression, exp.Literal):
        return None
    try:
        return int(str(node.expression.this))
    except ValueError:
        return None


# --- LEFT JOIN-with-subquery recognition ---------------------------


class _JoinPlan(BaseModel):
    """Result of recognising Metabase's single LEFT-JOIN-with-subquery shape."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    alias: str
    target_table: FacadeTable
    target_schema: str
    source_col: str
    target_col: str
    is_dynamic: bool
    # The hop token the joined columns resolve through: the matched edge's canonical spelling.
    path: str
    warn_cardinality: bool = False


def _parse_left_join(
    *,
    parsed_joins: list[exp.Join],
    parent_table: FacadeTable,
    catalog: FacadeCatalog,
) -> _JoinPlan | None:
    """Validate and parse the single LEFT JOIN on the SELECT, if any.

    Returns ``None`` when no joins are present. Raises ``TranslationError``
    for any shape outside the Phase-1 scope (multiple joins, non-LEFT type,
    bare-table right side, exotic subquery body, malformed ON clause)."""
    if not parsed_joins:
        return None
    if len(parsed_joins) > 1:
        raise TranslationError(
            f"Multiple JOINs in one query are not supported; got "
            f"{len(parsed_joins)}. Use one LEFT JOIN."
        )
    join = parsed_joins[0]
    _reject_non_left_join(join)
    target_table, target_schema, alias = _resolve_join_subquery_target(join, catalog)
    source_col, target_col = _parse_on_clause(
        on=join.args.get("on"),
        parent_table=parent_table,
        target_table=target_table,
        alias=alias,
    )
    matched = _match_parent_join(
        parent_table=parent_table,
        target_name=target_table.name,
        source_col=source_col,
        target_col=target_col,
    )
    return _JoinPlan(
        alias=alias,
        target_table=target_table,
        target_schema=target_schema,
        source_col=source_col,
        target_col=target_col,
        is_dynamic=matched is None,
        path=(matched.name or target_table.name) if matched else target_table.name,
        warn_cardinality=matched is not None and matched.join_type != JoinType.LEFT,
    )


def _join_subquery_fields(inner: exp.Select) -> frozenset[str] | None:
    """The columns a join subquery exposes, each a plain column under its own name; ``None`` with a ``*``."""
    names: set[str] = set()
    star = False
    for projected in inner.expressions:
        if isinstance(projected, exp.Star) or (
            isinstance(projected, exp.Column) and isinstance(projected.this, exp.Star)
        ):
            star = True
            continue
        source = projected.this if isinstance(projected, exp.Alias) else projected
        if not isinstance(source, exp.Column) or projected.alias_or_name.casefold() != source.name.casefold():
            raise TranslationError(
                f"LEFT JOIN subquery must project plain columns under their own names; got {projected.sql()!r}."
            )
        names.add(source.name)
    return None if star else frozenset(names)


def _reject_unprojected_join_fields(parsed: exp.Select) -> None:
    """Every ``<join alias>.<col>`` must name a column its subquery projects (case-insensitively, as ON resolves)."""
    joins = parsed.args.get("joins") or []
    if not joins:
        return
    subquery = joins[0].this
    exposed = _join_subquery_fields(subquery.this)
    if exposed is None:
        return
    exposed_folded = {name.casefold() for name in exposed}
    alias = subquery.alias.casefold()
    inner = {id(c) for c in subquery.find_all(exp.Column)}
    for col in parsed.find_all(exp.Column):
        if id(col) not in inner and col.table.casefold() == alias and col.name.casefold() not in exposed_folded:
            raise TranslationError(
                f"{subquery.alias}.{col.name} is not a column the LEFT JOIN subquery projects."
            )


def _reject_non_left_join(join: exp.Join) -> None:
    """Phase 1 accepts only LEFT JOIN (sqlglot: side='LEFT', kind in (None,
    'OUTER')). Every other shape — INNER / RIGHT / FULL / CROSS / plain
    JOIN — is rejected with a single error surface."""
    side = join.args.get("side")
    kind = join.args.get("kind")
    side_upper = (side or "").upper()
    kind_upper = (kind or "").upper()
    if side_upper == "LEFT" and kind_upper in ("", "OUTER"):
        return
    raise TranslationError(
        f"Only LEFT JOIN is supported; got "
        f"{(side_upper + ' ' + kind_upper).strip() or 'JOIN'}."
    )


def _resolve_join_subquery_target(
    join: exp.Join, catalog: FacadeCatalog,
) -> tuple[FacadeTable, str, str]:
    """Validate the right-side subquery shape and resolve its FROM table.

    Returns ``(target_facade_table, target_schema, join_alias)``. Raises
    on bare-table right side, non-Select subquery body, missing FROM,
    inner WHERE/HAVING/GROUP/JOIN/CTE."""
    right = join.this
    if not isinstance(right, exp.Subquery):
        raise TranslationError(
            "LEFT JOIN right side must be a subquery '(SELECT … FROM "
            "<table>) AS <alias>'; got a bare table "
            "reference."
        )
    alias = right.alias
    if not alias:
        raise TranslationError(
            "LEFT JOIN subquery must have an alias: '(SELECT … FROM "
            "<table>) AS <alias>'."
        )
    inner = right.this
    if not isinstance(inner, exp.Select):
        raise TranslationError(
            "LEFT JOIN subquery body must be a SELECT statement; "
            "set-ops (UNION/INTERSECT/EXCEPT) not accepted."
        )
    for forbidden, label in (
        ("where", "WHERE"),
        ("group", _GROUP_BY_KIND),
        ("having", "HAVING"),
        ("joins", "JOIN"),
        ("with_", "WITH (CTE)"),
        # DISTINCT / LIMIT / OFFSET inside
        # the subquery change the joined row set in ways the translator
        # would silently drop (the configured/dynamic join treats the
        # right side as the full target table). Postgres also accepts
        # OFFSET without LIMIT — handle both so the cardinality change
        # always surfaces.
        ("distinct", "DISTINCT"),
        ("limit", "LIMIT"),
        ("offset", "OFFSET"),
    ):
        if inner.args.get(forbidden):
            raise TranslationError(
                f"LEFT JOIN subquery body must be 'SELECT … FROM <single "
                f"table>'; inner {label} not accepted."
            )
    inner_from = inner.args.get("from_")
    if inner_from is None:
        raise TranslationError(
            "LEFT JOIN subquery body must have a FROM clause naming a "
            "single SLayer dataset."
        )
    # Reject inner comma-join shape (FROM a, b).
    inner_table = inner_from.this
    if not isinstance(inner_table, exp.Table):
        raise TranslationError(
            "LEFT JOIN subquery body must reference exactly one table in "
            "its FROM; got "
            f"{type(inner_table).__name__}."
        )
    # _resolve_table accepts an exp.From wrapper, so feed the inner FROM.
    schema_name, target_table = _resolve_table(inner_from, catalog)
    return target_table, schema_name, alias


def _parse_on_clause(
    *,
    on: Expression | None,
    parent_table: FacadeTable,
    target_table: FacadeTable,
    alias: str,
) -> tuple[str, str]:
    """Parse the ON clause as exactly one equality between a parent-table-
    qualified column and a join-alias-qualified column.

    Returns ``(source_col, target_col)`` in the canonical case used by
    the underlying ``SlayerDataset.fields[]`` (case-insensitive ON-column
    lookup catches hand-written UPPERCASE refs that Postgres folds to
    lowercase). Hidden columns counted.
    """
    if on is None or not isinstance(on, exp.EQ):
        raise TranslationError(
            "LEFT JOIN ON clause must be a single equality "
            "'<parent>.<col> = <alias>.<col>'; got "
            f"{type(on).__name__ if on is not None else 'no ON clause'}."
        )
    lhs, rhs = on.this, on.expression
    if not isinstance(lhs, exp.Column) or not isinstance(rhs, exp.Column):
        raise TranslationError(
            "LEFT JOIN ON clause must compare two simple column refs; "
            "function calls and expressions not accepted."
        )
    lhs_qual = _on_qualifier(lhs)
    rhs_qual = _on_qualifier(rhs)
    parent_match_l = _matches_parent_qualifier(lhs_qual, parent_table.name)
    parent_match_r = _matches_parent_qualifier(rhs_qual, parent_table.name)
    alias_match_l = _ci_eq(lhs_qual, alias)
    alias_match_r = _ci_eq(rhs_qual, alias)
    if parent_match_l and alias_match_r and not (parent_match_r and alias_match_l):
        source_raw, target_raw = _leaf(lhs), _leaf(rhs)
    elif parent_match_r and alias_match_l and not (parent_match_l and alias_match_r):
        source_raw, target_raw = _leaf(rhs), _leaf(lhs)
    else:
        raise TranslationError(
            f"LEFT JOIN ON clause must have one side qualified by the "
            f"parent table ({parent_table.name!r}) and the other by the "
            f"join alias ({alias!r}); got {on.sql()!r}."
        )
    return (
        _canonical_field_or_raise(parent_table, source_raw, role="parent"),
        _canonical_field_or_raise(target_table, target_raw, role="target"),
    )


def _on_qualifier(col: exp.Column) -> str | None:
    """The table-qualifier of an ON-clause column ref, or None if bare."""
    table_node = col.args.get("table")
    if table_node is None:
        return None
    return str(table_node.this) if hasattr(table_node, "this") else str(table_node)


def _matches_parent_qualifier(
    qual: str | None, parent_name: str,
) -> bool:
    """True if the qualifier names the parent table (case-insensitive).
    Schema-prefix form is handled by ``_field_to_dotted``'s strip path,
    so this only matches the table-name segment."""
    return qual is not None and _ci_eq(qual, parent_name)


def _ci_eq(a: str | None, b: str | None) -> bool:
    return a is not None and b is not None and a.lower() == b.lower()


def _leaf(col: exp.Column) -> str:
    leaf = col.this
    return str(leaf.this) if hasattr(leaf, "this") else str(leaf)


def _canonical_field_or_raise(
    table: FacadeTable, col_name: str, *, role: str,
) -> str:
    """Lookup ``col_name`` against the underlying ``SlayerDataset.fields[]``
    (hidden cols counted). Returns the canonical column name; raises
    ``TranslationError`` on no match OR on case-insensitive ambiguity.

    Resolution order (Codex round 2):
      1. Exact (case-sensitive) match — preferred so user intent wins
         when the dataset has two fields differing only by case
         (``store_id`` and ``Store_ID``).
      2. Case-insensitive match — used when no exact match exists.
         Raises if multiple columns match case-insensitively (Postgres
         folds unquoted identifiers; sqlglot preserves what's written,
         so a hand-written ``ON ... = STORE_ID`` should pick the lower-
         case canonical column when that's the only match, but error
         loudly if the dataset carries both cases).

    Postgres folds unquoted identifiers to lowercase but
    sqlglot preserves what was written, so hand-written SQL like
    ``ON ORDERS.STORE_ID = STORES.ID`` would otherwise fail to match
    against a dataset whose ``DatasetField.name`` is ``store_id``. The canonical
    return propagates the dataset-side casing to every downstream
    comparison (the configured-relationship existence check, the dynamic-join
    ``DatasetExtension`` build).
    """
    if table.dataset_ref is None:
        return col_name
    fields = table.dataset_ref.fields
    for c in fields:
        if c.name == col_name:
            return c.name
    needle = col_name.lower()
    matches = [c.name for c in fields if c.name.lower() == needle]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        raise TranslationError(
            f"LEFT JOIN ON {role}-side column {col_name!r} is "
            f"case-insensitively ambiguous on table {table.name!r} "
            f"(matches: {sorted(matches)}); quote the exact column name."
        )
    raise TranslationError(
        f"LEFT JOIN ON {role}-side column {col_name!r} does not exist "
        f"on table {table.name!r}."
    )


def _match_parent_join(
    *,
    parent_table: FacadeTable,
    target_name: str,
    source_col: str,
    target_col: str,
) -> FacadeRelationship | None:
    """The parent's incident edge (either orientation) to ``target_name`` on exactly
    the emitted ON columns; ``None`` when no edge reaches the target (dynamic fallback).

    Raises when edges reach the target but none — or several — match the ON columns
    (an additive DatasetExtension would duplicate an existing relationship).
    """
    same_target = [j for j in parent_table.relationships if j.to == target_name]
    if not same_target:
        return None
    matching = [j for j in same_target if list(j.column_pairs) == [(source_col, target_col)]]
    if len(matching) == 1:
        return matching[0]
    configured = [j.column_pairs for j in same_target]
    problem = "match several configured relationships" if matching else "do not match the configured relationship keys"
    raise TranslationError(
        f"LEFT JOIN to {target_name!r} uses ON columns "
        f"({source_col!r}, {target_col!r}) which {problem} ({configured}) on "
        f"{parent_table.name!r}. DatasetExtension cannot override an existing relationship — "
        f"adjust the emitted SQL to match a configured relationship, or update the dataset relationships."
    )


def _materialise_dynamic_join_lookups(
    *,
    target_dataset: SlayerDataset,
    extra_dims_by_name: dict[str, FacadeDimension],
    extra_metrics_by_name: dict[str, FacadeMetric],
    extra_metrics_by_expression: dict[str, FacadeMetric],
) -> None:
    """For a dynamic-join target (no configured BFS expansion in the
    catalog), build the bare-col dims and col×agg metrics keyed by
    ``<target>.<col>`` / ``<agg>(<target>.<col>)`` so the projection /
    aggregate / WHERE / HAVING resolution paths find the joined refs.
    """
    local_dims, local_metrics = build_local_view(target_dataset)
    prefix = target_dataset.name
    for dim in local_dims:
        ref = f"{prefix}.{dim.dimension_ref}"
        extra_dims_by_name[ref] = FacadeDimension(
            name=ref,
            description=dim.description,
            label=dim.label,
            data_type=dim.data_type,
            is_time=dim.is_time,
            dimension_ref=ref,
        )
    for m in local_metrics:
        expression = metric_text_at_path(m.metric_expression, path=[prefix])
        new_metric = FacadeMetric(
            name=f"{prefix}.{m.name}",
            description=m.description,
            label=m.label,
            data_type=m.data_type,
            metric_expression=expression,
        )
        extra_metrics_by_name[f"{prefix}.{m.name}"] = new_metric
        extra_metrics_by_expression[expression] = new_metric


def _extensions_from_join(
    *, parent_name: str, plan: _JoinPlan,
) -> list[DatasetExtension]:
    """The query extensions the join plan needs: none when an existing configured relationship matched, else one
    ``DatasetExtension`` of the parent carrying the dynamically-built ``DatasetRelationship``."""
    if not plan.is_dynamic:
        return []
    return [DatasetExtension(
        dataset=parent_name,
        relationships=[DatasetRelationship(
            to=plan.target_table.name,
            from_columns=[plan.source_col], to_columns=[plan.target_col],
            join_type=JoinType.LEFT,
            cardinality=_dynamic_join_cardinality(plan),
        )],
    )]


def _dynamic_join_cardinality(plan: "_JoinPlan") -> RelationshipCardinality | None:
    """``many_to_one`` when the target column alone is unique, else undetermined."""
    dataset_ref = plan.target_table.dataset_ref
    if dataset_ref is None:
        return None
    for col in dataset_ref.fields:
        if col.name.lower() == plan.target_col.lower():
            # The join constrains one column, so a composite-PK member does
            # not qualify — same subset rule as is_key_set_unique.
            if declares_solo_unique(fields=dataset_ref.fields, field=col):
                return RelationshipCardinality.MANY_TO_ONE
            return None
    return None


def _emit_join_warnings(plan: _JoinPlan, parent_name: str) -> None:
    if plan.is_dynamic:
        logger.warning(
            "pg-facade: dynamic join from %r to %r on %r=%r — no configured "
            "relationship matched in parent.relationships[]; using a DatasetExtension to honor "
            "the emitted ON clause.",
            parent_name, plan.target_table.name, plan.source_col, plan.target_col,
        )
    elif plan.warn_cardinality:
        logger.warning(
            "pg-facade: LEFT JOIN to %r matched a configured non-LEFT relationship "
            "(join_type=INNER on %r.relationships) — using the configured join_type "
            "but cardinality semantics differ from the emitted SQL.",
            plan.target_table.name, parent_name,
        )


def _metrics_by_name(table: FacadeTable, overlays: "_JoinOverlays") -> dict[str, FacadeMetric]:
    """The catalog metrics a WHERE may name; a dimension of the same name shadows a metric."""
    dims = {d.name for d in table.dimensions} | set(overlays.extra_dims_by_name)
    metrics = {m.name: m for m in table.metrics} | overlays.extra_metrics_by_name
    return {n: m for n, m in metrics.items() if n not in dims}


class _JoinOverlays(BaseModel):
    """Translator-state derived from a parsed ``_JoinPlan``: the alias
    rewrite map and the on-demand projection-lookup overlays for the
    dynamic-fallback case."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    alias_map: dict[str, str] | None = None
    extra_dims_by_name: dict[str, FacadeDimension] = {}
    extra_metrics_by_name: dict[str, FacadeMetric] = {}
    extra_metrics_by_expression: dict[str, FacadeMetric] = {}


def _prepare_join_overlays(
    join_plan: _JoinPlan | None, parent_name: str,
) -> _JoinOverlays:
    """Build the alias map + (for dynamic joins) the materialised lookup
    overlays, and emit the join-related warnings. Extracted from
    ``_translate_slayer_select`` to keep its cognitive complexity in check."""
    if join_plan is None:
        return _JoinOverlays()
    overlays = _JoinOverlays(
        alias_map={join_plan.alias: join_plan.path},
    )
    if join_plan.is_dynamic and join_plan.target_table.dataset_ref is not None:
        _materialise_dynamic_join_lookups(
            target_dataset=join_plan.target_table.dataset_ref,
            extra_dims_by_name=overlays.extra_dims_by_name,
            extra_metrics_by_name=overlays.extra_metrics_by_name,
            extra_metrics_by_expression=overlays.extra_metrics_by_expression,
        )
    _emit_join_warnings(join_plan, parent_name)
    return overlays


def _build_item_index(items: list[_ProjectionItem]) -> dict[str, _ProjectionItem]:
    """Map every projection item by its user-facing name PLUS its canonical
    secondary key (time-grain canonical form for `CAST(date_trunc(...))`
    GROUP BY matches; dimension_ref dotted form for joined-col aliased
    projections). ``setdefault`` preserves the primary
    projected_name entry when the secondary key collides with it.

    CAST-projected items are NOT registered under their
    ``dimension_ref`` secondary key — that would route ``ORDER BY <bare col>``
    on a query like ``SELECT CAST(id AS TEXT) AS x ... ORDER BY id`` to the
    cast item and trip the lossy-pair rejection, even though the user
    explicitly named the bare column (and the engine ordering already
    matches that intent).
    """
    out: dict[str, _ProjectionItem] = {item.projected_name: item for item in items}
    for item in items:
        if item.time_grain is not None and item.time_grain_underlying is not None:
            canonical = (
                f"{item.time_grain.value}({item.time_grain_underlying.dimension_ref})"
            )
            out.setdefault(canonical, item)
        elif item.extraction is not None:
            out.setdefault(_extraction_expression(item), item)
        elif (
            item.dimension is not None
            and item.cast_target is None
            and item.dimension.dimension_ref != item.projected_name
        ):
            out.setdefault(item.dimension.dimension_ref, item)
    return out


def _projection_exprs(
    parsed: exp.Select, table: FacadeTable, *, expand_star_in_browse_mode: bool,
) -> list:
    """The SELECT list, with a browse-mode ``SELECT *`` expanded.

    Only the pg facade sets ``expand_star_in_browse_mode``; a ``*`` otherwise
    raises, as does ``*`` mixed with GROUP BY / HAVING / an aggregate.
    """
    proj_exprs = parsed.args.get("expressions") or []
    if not any(isinstance(e, exp.Star) for e in proj_exprs):
        return proj_exprs
    if expand_star_in_browse_mode and _is_browse_mode_select(parsed, proj_exprs):
        return _expand_select_star(proj_exprs, table)
    raise TranslationError(SELECT_STAR_MESSAGE)


def _temporal_field_names(table: FacadeTable, overlays: _JoinOverlays) -> set[str]:
    return {
        d.name for d in (*table.dimensions, *overlays.extra_dims_by_name.values())
        if d.data_type in TEMPORAL_DATATYPES
    }


def _translate_slayer_select(
    parsed: exp.Select, catalog: FacadeCatalog,
    *, allow_field_cast: bool = True,
    expand_star_in_browse_mode: bool = False,
) -> QueryResult:
    from_clause = parsed.args.get("from_")
    if from_clause is None:
        raise TranslationError(
            "No FROM clause; expected one of the registered Flight tables "
            "or INFORMATION_SCHEMA.*"
        )
    schema_name, table = _resolve_table(from_clause, catalog)

    proj_exprs = _projection_exprs(
        parsed, table, expand_star_in_browse_mode=expand_star_in_browse_mode)

    # every helper that resolves a column ref needs the same
    # ``(schema, table)`` prefix-strip context as ``_resolve_projection``.
    strip_prefix: tuple[str, str] | None = (
        (schema_name, table.name) if schema_name else None
    )

    join_plan = _parse_left_join(
        parsed_joins=parsed.args.get("joins") or [],
        parent_table=table,
        catalog=catalog,
    )
    _reject_unprojected_join_fields(parsed)
    data_source = _resolve_query_datasource(table=table, join_plan=join_plan)
    overlays = _prepare_join_overlays(join_plan, table.name)

    items = _resolve_projection(
        proj_exprs, table,
        schema_name=schema_name,
        alias_map=overlays.alias_map,
        extra_dims_by_name=overlays.extra_dims_by_name or None,
        extra_metrics_by_name=overlays.extra_metrics_by_name or None,
        extra_metrics_by_expression=overlays.extra_metrics_by_expression or None,
        allow_field_cast=allow_field_cast,
    )
    plan = _build_projection_plan(items, table)
    item_by_projected_name = _index_items_by_canonical_form(items)

    group = parsed.args.get("group")
    _validate_group_by(
        group, plan.derived_dims, item_by_projected_name,
        strip_prefix=strip_prefix, alias_map=overlays.alias_map,
    )
    _reject_lossy_cast_in_implicit_grouping(group, items)

    filters: list[str] = []
    metrics_by_name = _metrics_by_name(table, overlays)
    temporal_fields = _temporal_field_names(table, overlays)
    where_reads_aggregate = _apply_where(
        parsed.args.get("where"), plan.time_dim_by_name,
        item_by_projected_name, filters,
        temporal_fields=temporal_fields,
        strip_prefix=strip_prefix, alias_map=overlays.alias_map,
        metrics_by_name=metrics_by_name,
    )
    _apply_having(
        parsed.args.get("having"), table,
        item_by_projected_name, filters,
        strip_prefix=strip_prefix, alias_map=overlays.alias_map,
        extra_metrics_by_expression=overlays.extra_metrics_by_expression or None,
        metrics_by_name=metrics_by_name, temporal_fields=temporal_fields,
    )

    order_items = _translate_order_by(
        parsed.args.get("order"), _build_item_index(items), items=items,
        strip_prefix=strip_prefix, alias_map=overlays.alias_map,
    )

    extensions = _extensions_from_join(parent_name=table.name, plan=join_plan) if join_plan is not None else []

    query = population_relative(SlayerQuery.model_validate({
        "population": table.name,
        "extensions": extensions or None,
        "metrics": plan.metrics or None,
        "dimensions": [*plan.dimension_refs, *plan.expression_dims] or None,
        "time_dimensions": plan.time_dims or None,
        "filter": filters or None,
        "order": order_items or None,
        "limit": _parse_int_literal(parsed.args.get("limit")),
        "offset": _parse_int_literal(parsed.args.get("offset")),
        # SQL row semantics: only an aggregate, a metric, GROUP BY, HAVING or DISTINCT groups.
        "distinct_dimension_values": bool(
            plan.metrics or group or parsed.args.get("having") or parsed.args.get("distinct")
            or where_reads_aggregate
        ),
    }))

    return QueryResult(
        query=query,
        field_name_mapping=plan.field_name_mapping,
        facade_table=table,
        schema_name=schema_name,
        projection_types=plan.projection_types,
        data_source=data_source,
    )
