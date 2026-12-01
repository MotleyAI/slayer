"""SqlDialect strategy base class: Postgres-shaped defaults that dialects override."""

from __future__ import annotations

import hashlib
import math
import re
from datetime import date, datetime
from functools import lru_cache
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Optional, TypeGuard, get_args
from collections.abc import Callable, Mapping, Sequence

import sqlalchemy as sa
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.engine.url import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression
from sqlglot.dialects.dialect import Dialect as _SqlglotDialect

from slayer.core.enums import SUB_DAY_GRANULARITIES, DataType, DatePart, TimeGranularity
from slayer.core.errors import IdentifierCollisionError, IdentifierLengthError
from slayer.core.granularity import CustomGranularity, Granularity, granularity_parts, nests_into
from slayer.sql._identifier_fit import (
    SqlLexis,
    fit_identifier,
    overlimit_tokens,
    quoted_identifiers,
    substitute_quoted,
)
from slayer.sql.dialects.connection import (
    CHECKED_WITH_URL,
    CONNECTION_FIELDS,
    DEFAULT_CONNECT_TIMEOUT,
    TIER2_CONNECTION_FIELDS,
    TLS_FIELDS,
    is_set,
    refusal,
    unread_field_warning,
)
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    ReflectedColumn,
    ResultColumnType,
    TableKeys,
    TableLocation,
    all_of,
    best_effort,
    clean_comment,
    col,
    column_from_sa_type,
    column_from_type_string,
    eq_literal,
    fetch,
    inspector_column_names,
    inspector_foreign_keys,
    inspector_unique_constraints,
    inspector_unique_indexes,
    is_untyped_sa_type,
    recover,
    relation,
    result_column_type_of_name,
    schema_token,
    without_primary_key,
)
from slayer.sql.naming_bijection import decode_alias, encode_alias

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig


_GRANULARITY_TO_DATE_TRUNC = {
    TimeGranularity.SECOND: "second",
    TimeGranularity.MINUTE: "minute",
    TimeGranularity.HOUR: "hour",
    TimeGranularity.DAY: "day",
    TimeGranularity.WEEK: "week",
    TimeGranularity.MONTH: "month",
    TimeGranularity.QUARTER: "quarter",
    TimeGranularity.YEAR: "year",
}

_INTERVAL_UNITS: dict[TimeGranularity, tuple[str, int]] = {
    TimeGranularity.SECOND: ("SECOND", 1), TimeGranularity.MINUTE: ("MINUTE", 1),
    TimeGranularity.HOUR: ("HOUR", 1), TimeGranularity.DAY: ("DAY", 1),
    TimeGranularity.WEEK: ("WEEK", 1), TimeGranularity.WEEK_SUNDAY: ("WEEK", 1),
    TimeGranularity.MONTH: ("MONTH", 1), TimeGranularity.QUARTER: ("MONTH", 3),
    TimeGranularity.YEAR: ("YEAR", 1),
}
_UNIT_SECONDS = {TimeGranularity.MINUTE: 60, TimeGranularity.HOUR: 3600}
SUB_DAY_PARTS = frozenset({DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND})


def literal_int(node: Expression) -> Optional[int]:
    """The value of an integer literal node (``-2`` included), else ``None``."""
    negative = isinstance(node, exp.Neg)
    inner = node.this if negative else node
    if not (isinstance(inner, exp.Literal) and not inner.is_string):
        return None
    try:
        value = int(inner.name)
    except ValueError:
        return None
    return -value if negative else value


StatAgg1Name = Literal["stddev_samp", "stddev_pop", "var_samp", "var_pop"]
StatAgg2Name = Literal["corr", "covar_samp", "covar_pop"]

def is_stat_agg1(name: str) -> TypeGuard[StatAgg1Name]:
    return name in get_args(StatAgg1Name)


def is_stat_agg2(name: str) -> TypeGuard[StatAgg2Name]:
    return name in get_args(StatAgg2Name)


_OPERATOR_SHAPED = (exp.Binary, exp.Unary, exp.Between, exp.In)


def is_operator(node: object) -> bool:
    """Whether ``node`` is an operator expression (needs parens as an operand)."""
    return isinstance(node, _OPERATOR_SHAPED) and not isinstance(node, exp.Paren)


def operand_copy(value: Expression) -> Expression:
    """A copy of ``value`` safe to place as an operator's operand."""
    return exp.Paren(this=value.copy()) if is_operator(value) else value.copy()


def iso_text(value: date) -> str:
    """``YYYY-MM-DD``, or ``YYYY-MM-DD HH:MM:SS[.ffffff]`` for a datetime."""
    return str(value)


TemporalComparisonOp = Literal["=", "!=", "<", "<=", ">", ">="]
COMPARISON_NODES: dict[str, Any] = {
    "=": exp.EQ, "!=": exp.NEQ, "<": exp.LT, "<=": exp.LTE, ">": exp.GT, ">=": exp.GTE,
}


def temporal_type_of(value: date) -> DataType:
    return DataType.TIMESTAMP if isinstance(value, datetime) else DataType.DATE


def _build_covar_decomposition(
    *,
    col_expr: Expression,
    other_expr: Expression,
    agg: StatAgg2Name,
    var_fn_samp: str,
    var_fn_pop: str,
    stddev_fn: str,
) -> Expression:
    """corr / covar via ``cov(x, y) = (Var(x+y) - Var(x) - Var(y)) / 2`` for dialects without them.

    Each leg is NULL-guarded by the other; ``exp.Anonymous`` calls dodge sqlglot's
    MySQL VAR_SAMP → VARIANCE (= VAR_POP) rewrite.
    """
    var_fn = var_fn_samp if agg in ("covar_samp", "corr") else var_fn_pop

    def _guarded(value: Expression, guard: Expression) -> Expression:
        return exp.Case(ifs=[exp.If(
            this=exp.Not(this=exp.Is(this=operand_copy(guard), expression=exp.Null())),
            true=value.copy(),
        )])

    x_guarded = _guarded(col_expr, other_expr)
    y_guarded = _guarded(other_expr, col_expr)

    def _call(fn: str, *args: Expression) -> exp.Anonymous:
        return exp.Anonymous(this=fn, expressions=[a.copy() for a in args])

    xy_sum = exp.Add(this=x_guarded.copy(), expression=y_guarded.copy())
    covar = exp.Div(
        this=exp.Paren(this=exp.Sub(
            this=exp.Sub(this=_call(var_fn, xy_sum), expression=_call(var_fn, x_guarded)),
            expression=_call(var_fn, y_guarded),
        )),
        expression=exp.Literal.number(2),
    )

    if agg != "corr":
        return covar

    raw_denom = exp.Paren(this=exp.Mul(
        this=_call(stddev_fn, x_guarded), expression=_call(stddev_fn, y_guarded),
    ))
    denom = exp.Anonymous(
        this="NULLIF", expressions=[raw_denom, exp.Literal.number(0)]
    )
    return exp.Div(this=covar, expression=denom)


@lru_cache(maxsize=None)
def _sqlglot_backslash_escapes(sqlglot_name: str) -> bool:
    """Whether sqlglot's tokenizer treats backslash as a string escape."""
    tokenizer = _SqlglotDialect.get_or_raise(sqlglot_name).tokenizer_class
    escapes = getattr(tokenizer, "STRING_ESCAPES", None)
    if not isinstance(escapes, (list, tuple, set, frozenset)):
        raise RuntimeError(
            f"Cannot derive the backslash-escaping regime for sqlglot dialect "
            f"{sqlglot_name!r}: its tokenizer's STRING_ESCAPES is "
            f"{type(escapes).__name__}, expected a collection of strings. A "
            f"sqlglot upgrade may have changed this internal API."
        )
    return "\\" in escapes


@lru_cache(maxsize=None)
def _sqlglot_masking_lexis(sqlglot_name: str) -> SqlLexis:
    """Lexical rules the identifier masker needs, read from sqlglot's tokenizer."""
    tokenizer = _SqlglotDialect.get_or_raise(sqlglot_name).tokenizer_class
    nested = getattr(tokenizer, "NESTED_COMMENTS", None)
    heredoc = getattr(tokenizer, "HEREDOC_STRINGS", None)
    raw = getattr(tokenizer, "RAW_STRINGS", None)
    if not isinstance(nested, bool) or not isinstance(
        heredoc, (list, tuple, set, frozenset)
    ) or not isinstance(raw, (list, tuple, set, frozenset)):
        raise RuntimeError(
            f"Cannot derive the masking lexis for sqlglot dialect {sqlglot_name!r}: "
            f"tokenizer NESTED_COMMENTS/HEREDOC_STRINGS/RAW_STRINGS shape changed. A "
            f"sqlglot upgrade may have changed these internal APIs."
        )
    return SqlLexis(
        backslash_escapes=_sqlglot_backslash_escapes(sqlglot_name),
        nested_comments=nested,
        dollar_quotes="$" in heredoc or any("$" in str(r) for r in raw),
    )


_SLAYER_TYPE_CATEGORIES: Mapping[DataType, str] = {
    DataType.INT: "number", DataType.DOUBLE: "number", DataType.DATE: "time", DataType.TIMESTAMP: "time",
    DataType.BOOLEAN: "boolean",
}


class LegacyTypeCategories(BaseModel):
    """A dialect's SLayer 1.6.0 category per database type name, read only by the deprecated category probes.

    A name (lower-case, parenthesised parts dropped) matches ``names``, else the first ``contains`` substring
    (upper-case), else takes ``other``; an unclassified column takes its SLayer type's category."""

    model_config = ConfigDict(frozen=True)

    names: Mapping[str, str] = Field(default_factory=dict)
    contains: tuple[tuple[str, str], ...] = ()
    other: str | None = None
    unnamed: Mapping[DataType, str] = Field(default_factory=dict)

    def category(self, column: ResultColumnType) -> str:
        if column.db_type is not None:
            name = " ".join(re.sub(r"\([^)]*\)", " ", column.db_type).lower().split())
            found = self.names.get(name) or next(
                (c for token, c in self.contains if token in column.db_type.upper()), self.other)
            if found is not None:
                return found
            return _SLAYER_TYPE_CATEGORIES.get(column.type, "string")
        return self.unnamed.get(column.type) or _SLAYER_TYPE_CATEGORIES.get(column.type, "string")


def describe_type_name_code(
    description_row: Sequence[Any], *, overrides: Mapping[str, DataType] | None = None,
) -> ResultColumnType | None:
    """A description row whose type code is a type name (DuckDB, BigQuery, Trino, ClickHouse); ``None`` otherwise."""
    code = description_row[1]
    if code is None or isinstance(code, (int, type)):
        return None
    return result_column_type_of_name(str(code), overrides=overrides)


def _scheme_driver(url_scheme: str | None) -> str | None:
    return (url_scheme or "").partition("+")[2] or None


def _digest(secret: str | None) -> str:
    """Non-reversible 16-hex id for secret material in cache keys."""
    if not secret:
        return ""
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()[:16]


def anon(name: str, *args: Expression) -> exp.Anonymous:
    """``NAME(args)`` emitted as written on every dialect (no transpilation)."""
    return exp.Anonymous(this=name, expressions=[a.copy() for a in args])


def case(*branches: tuple[Expression, Expression], default: Optional[Expression] = None) -> exp.Case:
    return exp.Case(ifs=[exp.If(this=c, true=v) for c, v in branches], default=default)


def lit(value: int | str) -> Expression:
    return exp.Literal.number(value) if isinstance(value, int) else exp.Literal.string(value)


def is_null(value: Expression) -> Expression:
    return exp.Is(this=operand_copy(value), expression=exp.Null())


def is_not_null(value: Expression) -> Expression:
    return exp.Is(this=operand_copy(value), expression=exp.Null(), negate=True)


def any_null(*values: Expression) -> Expression:
    out = is_null(values[0])
    for v in values[1:]:
        out = exp.Or(this=out, expression=is_null(v))
    return out


ListFn = Literal["contains", "contains_any", "contains_all", "length"]
#: The element variable of a list lambda (reserved prefix: never a user name).
LIST_ELEMENT = "__slayer_e"


def is_list_fn(name: str) -> TypeGuard[ListFn]:
    return name in get_args(ListFn)


def is_empty_array(node: Expression) -> bool:
    return isinstance(node, exp.Array) and not node.expressions


def non_null_elements(values: Expression, *, filter_name: str = "FILTER") -> Expression:
    """``filter_name(values, e -> e IS NOT NULL)`` (a list lambda filter)."""
    element = exp.to_identifier(LIST_ELEMENT)
    return exp.Anonymous(this=filter_name, expressions=[
        values.copy(), exp.Lambda(this=is_not_null(exp.Column(this=element.copy())), expressions=[element]),
    ])


#: A list child's element column, as every list relation exposes it.
LIST_VALUE = "value"
_UNNESTED = "__slayer_u"


class ListRelation(BaseModel):
    """A list child as a relation: ``relation`` exposes ``<alias>.value``; ``join_kind`` attaches it to its parent."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    relation: Expression
    join_kind: Literal["CROSS", "ARRAY"] = "CROSS"


def unnest_elements(values: Expression, *, alias: exp.Identifier) -> exp.Unnest:
    """``UNNEST(values) AS alias(value)``."""
    return exp.Unnest(expressions=[values.copy()], alias=exp.TableAlias(
        this=alias.copy(), columns=[exp.to_identifier(LIST_VALUE)],
    ))


def element_lambda(predicate: Expr, *, alias: exp.Identifier) -> exp.Lambda:
    """``e -> predicate`` with each ``alias.value`` read as the lambda's element ``e``."""
    element_name = exp.to_identifier(LIST_ELEMENT)

    def bind(node: Expression) -> Expression:
        if isinstance(node, exp.Column) and node.name == LIST_VALUE and node.table == alias.name:
            return exp.Column(this=element_name.copy())
        return node

    return exp.Lambda(this=predicate.copy().transform(bind), expressions=[element_name])


def kept_elements(values: Expression) -> exp.Select:
    """``SELECT u.value FROM UNNEST(values) AS u(value) WHERE u.value IS NOT NULL``."""
    unnested = exp.to_identifier(_UNNESTED)
    value = exp.column(LIST_VALUE, table=_UNNESTED)
    return exp.select(value).from_(unnest_elements(values, alias=unnested)).where(is_not_null(value))


class ServerProfile(BaseModel):
    """What the server reports about itself and the connected user; ``None`` = unknown."""

    model_config = ConfigDict(frozen=True)

    version: tuple[int, int] | None = None
    readonly: int | None = None
    correlated_subqueries: bool | None = None


class DriverFacts(BaseModel):
    """The URL scheme, drivers and pip extra one datasource type connects with."""

    model_config = ConfigDict(frozen=True)

    url_scheme: str | None = None
    url_backend_aliases: frozenset[str] = frozenset()
    install_extra: str | None = None
    extra_drivers: dict[str, str] = Field(default_factory=dict)
    refused_loops: dict[str, frozenset[str]] = Field(default_factory=dict)

    @property
    def url_backend(self) -> str:
        """The SQLAlchemy backend name of ``url_scheme``."""
        return (self.url_scheme or "").partition("+")[0]

    @property
    def url_backends(self) -> frozenset[str]:
        """Every SQLAlchemy backend this type serves; none without a scheme."""
        if self.url_scheme is None:
            return frozenset()
        return frozenset({self.url_backend}) | self.url_backend_aliases

    @property
    def default_driver(self) -> str | None:
        """The default driver: ``url_scheme``'s ``+driver`` part."""
        return _scheme_driver(self.url_scheme)

    def bundled_non_default(self, url: URL) -> bool:
        """Whether ``url`` names a driver the extra installs besides the default."""
        driver = url.get_driver_name()
        return url.get_backend_name() in self.url_backends and driver in self.extra_drivers and (
            driver != self.default_driver
        )

    def refuses_loop(self, driver: str | None, loop: object) -> bool:
        """Whether ``driver``'s async mode refuses ``loop``'s kind."""
        refused = self.refused_loops.get(driver or "", frozenset())
        return any(kind.__name__ in refused for kind in type(loop).__mro__)

    def pin_default_driver(self, url: str) -> str:
        """``url`` with the default driver named when it names none on a served backend; else unchanged."""
        if self.default_driver is None:
            return url
        try:
            parsed = make_url(url)
        except (ArgumentError, ValueError):
            return url
        backend = parsed.get_backend_name()
        if "+" in parsed.drivername or backend not in self.url_backends:
            return url
        return parsed.set(drivername=f"{backend}+{self.default_driver}").render_as_string(hide_password=False)


class SqlDialect(BaseModel):
    """One database's quirks; the base IS the Postgres-shaped default, subclasses override what differs."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    sqlglot_name: str = "postgres"
    ds_type_aliases: frozenset[str] = frozenset()
    explain_prefix: str | None = "EXPLAIN"
    explain_postfix: str = ""
    log10_native: bool = True
    log2_native: bool = True

    # Whether NUMERIC/DECIMAL is stored exactly (False: SQLite's numeric affinity).
    exact_decimal_native: bool = True

    # ``AVG`` over integers returns a truncated integer, so a non-DOUBLE input is read as a float.
    integer_avg: bool = False

    # Identifier budget in bytes (``None`` = unbounded); defaults to Postgres, the tightest.
    max_identifier_bytes: int | None = 63

    # Oracle/T-SQL name the call: sqlglot mis-spells theirs.
    approx_count_distinct_native: bool = False
    approx_count_distinct_anonymous_name: str | None = None

    # A rejected ``statement_timeout_sql`` is rolled back and reported instead of raised.
    statement_timeout_best_effort: bool = False

    # Correlated subqueries need a server setting this user may be unable to set.
    correlated_subqueries_gated: bool = False

    # An ``IN`` subquery and its joins run once on the initiator (``GLOBAL``): exact over shards.
    global_in_subqueries: bool = False

    # ``ROW_NUMBER()`` rejects an empty window, so ``row_number`` orders by a constant.
    row_number_needs_order: bool = False

    # URL scheme (``None`` = datasource type; its ``+driver`` is the default driver), extra URL
    # backends served, the pip extra, the drivers it installs (driver → distribution) and the
    # event-loop classes each driver's async mode refuses; read through ``driver_facts``.
    url_scheme: str | None = None
    url_backend_aliases: frozenset[str] = frozenset()
    install_extra: str | None = None
    extra_drivers: dict[str, str] = Field(default_factory=dict)
    refused_loops: dict[str, frozenset[str]] = Field(default_factory=dict)

    # SQLAlchemy backend names (``engine.dialect.name``) whose structure this dialect reflects.
    sa_backend_names: frozenset[str] = frozenset()

    # Declared-INT columns may store non-integers (SQLite affinity): ingestion probes them.
    probes_integer_affinity: bool = False

    # The deprecated category probes' 1.6.0 classification.
    legacy_type_categories: LegacyTypeCategories = LegacyTypeCategories()

    # Cursor metadata carries column types; when not, types are read off a row, so an empty result has none.
    cursor_reports_types: bool = True

    # Rows a ``result_census_select`` samples.
    result_census_rows: int | None = None

    # The Inspector's PK is final: an empty one means "no PK", never an INFORMATION_SCHEMA retry.
    primary_key_inspector_only: bool = False

    # ``get_schema_names()`` yields ``catalog.schema`` tokens; elsewhere a dot is part of the name.
    catalog_qualified_schema_tokens: bool = False

    @property
    def default_driver(self) -> str | None:
        """The default driver: ``url_scheme``'s ``+driver`` part."""
        return _scheme_driver(self.url_scheme)

    def driver_facts(self, ds_type: str | None) -> DriverFacts:
        """``ds_type``'s driver facts: this dialect's when it serves ``ds_type``, else only ``ds_type`` as scheme."""
        if ds_type is None or ds_type not in self.ds_type_aliases:
            return DriverFacts(url_scheme=ds_type)
        return DriverFacts(
            url_scheme=self.url_scheme or ds_type,
            url_backend_aliases=self.url_backend_aliases,
            install_extra=self.install_extra,
            extra_drivers=self.extra_drivers,
            refused_loops=self.refused_loops,
        )

    @property
    def backslash_escapes_strings(self) -> bool:
        """Whether string literals treat backslash as an escape; feeds Mode-A ``{var}`` escaping."""
        return _sqlglot_backslash_escapes(self.sqlglot_name)

    @property
    def identifier_masking_lexis(self) -> SqlLexis:
        """Lexical rules for the identifier masker, including this dialect's identifier quotes."""
        return _sqlglot_masking_lexis(self.sqlglot_name).model_copy(
            update={"identifier_quote": self._identifier_quote_anchors()},
        )

    def declared_cast_type(self, dt: Optional[DataType]) -> Optional[DataType]:
        """The CAST target for a value of type ``dt`` (``None`` skips the cast)."""
        return dt

    # Lists (spec: queries/list-functions, aggregations/collect): a list's elements are its non-NULL elements.

    #: Whether the database has native lists; elsewhere every list construct is refused at plan time.
    native_lists: ClassVar[bool] = True
    #: The database's name in a refusal.
    database_name: ClassVar[str] = "Postgres"

    def build_list_call(
        self, fn: ListFn, args: tuple[Expression, ...], *,
        element: Optional[DataType] = None,  # NOSONAR(S1172) — read by dialect overrides
    ) -> Expression:
        """A list function, NULL only when an operand is NULL; ``[]`` as the second list is decided here.
        ``element``: the lists' shared element type, when known."""
        values = args[0]
        if fn == "length":
            return case((is_null(values), exp.Null()), default=self.list_length(values))
        other = args[1]
        if is_empty_array(other):
            return case((is_null(values), exp.Null()), default=exp.false() if fn == "contains_any" else exp.true())
        if fn == "contains":
            core = self.list_contains(values, other)
        elif fn == "contains_any":
            core = self.list_overlaps(values, other)
        else:
            core = self.list_contains_all(values, other)
        return case((any_null(values, other), exp.Null()), default=core)

    def list_length(self, values: Expression) -> Expression:
        return anon("CARDINALITY", anon("ARRAY_REMOVE", values, exp.Null()))

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        found = exp.EQ(this=operand_copy(value), expression=exp.Any(this=exp.Paren(this=values.copy())))
        return exp.Coalesce(this=found, expressions=[exp.false()])

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return exp.ArrayOverlaps(this=operand_copy(values), expression=operand_copy(other))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        return exp.ArrayContainsAll(this=operand_copy(values), expression=anon("ARRAY_REMOVE", other, exp.Null()))

    def row_number(self) -> Expression:
        """An arbitrary distinct number per row of the enclosing relation."""
        if self.row_number_needs_order:
            return exp.Window(this=exp.RowNumber(), order=exp.Order(expressions=[exp.Ordered(this=exp.Null())]))
        return exp.Window(this=exp.RowNumber())

    def result_readers(self, description: Sequence[Any]) -> dict[int, Callable[[Any], Any]]:  # NOSONAR(S1172) — hook default
        """Per result-column position, how to read a non-NULL cell the driver returns as text (default: none)."""
        return {}

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier,
        element: Optional[DataType],  # NOSONAR(S1172) — hook parameter read by dialect overrides
        leading: bool, distinct: bool = False,
    ) -> ListRelation:
        """The elements of ``values`` (non-NULL; ``distinct``: each once) as ``alias``; ``leading``: the first FROM
        item (no LATERAL)."""
        rows = kept_elements(values).distinct() if distinct else kept_elements(values)
        table_alias = exp.TableAlias(this=alias.copy())
        subquery = exp.Subquery(this=rows, alias=table_alias) if leading else None
        return ListRelation(relation=subquery or exp.Lateral(this=exp.Subquery(this=rows), alias=table_alias))

    def list_exists(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], predicate: Expr,
    ) -> Expression:
        """Whether some non-NULL element of ``values`` (read as ``alias.value``) satisfies ``predicate``."""
        relation = self.list_relation(values, alias=alias, element=element, leading=True)
        return exp.Exists(this=exp.select(exp.Literal.number(1)).from_(relation.relation).where(predicate.copy()))

    def list_element_types_query(self, *, table: exp.Table, column: exp.Identifier) -> Optional[exp.Select]:  # NOSONAR(S1172) — hook default
        """The query naming an untyped list column's element types (``None``: every list is typed here)."""
        return None

    def list_element_type(self, names: Sequence[Any]) -> DataType:  # NOSONAR(S1172) — hook default
        """The element type the ``list_element_types_query`` rows name."""
        return DataType.UNKNOWN

    def build_array_literal(self, values: Sequence[Expression]) -> Expression:
        return exp.Array(expressions=[v.copy() for v in values])

    def empty_list(self) -> Expression:
        """An untyped ``[]``, which takes the type of the list it meets (``collect``'s empty value)."""
        return exp.Array(expressions=[])

    def distinct_sorted(self, value: Expression) -> exp.Order:
        """``DISTINCT value ORDER BY value`` (NULLs where the engine puts them, so no NULLS clause is emitted)."""
        nulls = "first" if self.native_nulls_first(descending=False) else "last"
        return exp.Order(this=exp.Distinct(expressions=[value.copy()]),
                         expressions=[self.build_ordered(value.copy(), descending=False, nulls=nulls)])

    def build_collect(
        self, value: Expression, element: Optional[DataType],  # NOSONAR(S1172) — hook signature
    ) -> Expression:
        """The distinct non-NULL values, sorted ascending; ``[]`` when there are none."""
        return self.filtered_collect(value)

    def filtered_collect(self, value: Expression) -> Expression:
        """``COALESCE(ARRAY_AGG(DISTINCT value ORDER BY value) FILTER (WHERE value IS NOT NULL), [])``."""
        aggregate = exp.Filter(this=exp.ArrayAgg(this=self.distinct_sorted(value)),
                               expression=exp.Where(this=is_not_null(value)))
        return exp.Coalesce(this=aggregate, expressions=[self.empty_list()])

    def build_null_safe_eq(
        self, left: Expression, right: Expression,
    ) -> Expression:
        """Null-safe equality (``IS NOT DISTINCT FROM``) for grain join-backs."""
        return exp.NullSafeEQ(this=left, expression=right)

    def build_ordered(
        self,
        order_col: Expression,
        *,
        descending: bool,
        nulls: Literal["default", "first", "last"] = "default",
    ) -> exp.Ordered:
        """The one builder of ``ORDER BY`` terms; ``"default"`` renders nulls last."""
        kwargs: dict = {"this": order_col, "desc": descending}
        if nulls == "first":
            kwargs["nulls_first"] = True
        elif nulls == "last":
            kwargs["nulls_first"] = False
        return exp.Ordered(**kwargs)

    def native_nulls_first(self, *, descending: bool) -> bool:
        """Where NULLs natively sort for ``descending``, read from sqlglot's emitter."""
        ordering = getattr(
            _SqlglotDialect.get_or_raise(self.sqlglot_name),
            "NULL_ORDERING", None,
        )
        if ordering == "nulls_are_last":
            return False
        if ordering == "nulls_are_small":
            return not descending
        if ordering == "nulls_are_large":
            return descending
        raise RuntimeError(
            f"Cannot derive the native null ordering for sqlglot dialect "
            f"{self.sqlglot_name!r}: NULL_ORDERING is {ordering!r}. A sqlglot "
            f"upgrade may have changed this API.",
        )

    @staticmethod
    def _expanded_null_safe_eq(
        left: Expression, right: Expression,
    ) -> Expression:
        """``left = right OR (left IS NULL AND right IS NULL)``."""
        eq = exp.EQ(this=left.copy(), expression=right.copy())
        both_null = exp.And(
            this=exp.Is(this=left.copy(), expression=exp.Null()),
            expression=exp.Is(this=right.copy(), expression=exp.Null()),
        )
        return exp.paren(exp.Or(this=eq, expression=exp.paren(both_null)))

    def build_date_trunc(
        self,
        col_expr: Expression,
        granularity: TimeGranularity,
    ) -> Expression:
        """``DATE_TRUNC``; other operands are cast to TIMESTAMP so Postgres picks an overload."""
        if granularity == TimeGranularity.WEEK_SUNDAY:
            # Sunday week = Monday week of (col + 1 day), shifted back a day.
            shifted = self.build_date_add(
                expr=col_expr, count=exp.Literal.number(1), unit=TimeGranularity.DAY,
                operand=DataType.TIMESTAMP,
            )
            monday = self.build_date_trunc(
                col_expr=shifted, granularity=TimeGranularity.WEEK,
            )
            return self.build_date_add(
                expr=monday, count=exp.Literal.number(-1), unit=TimeGranularity.DAY,
                operand=DataType.TIMESTAMP,
            )
        gran_str = _GRANULARITY_TO_DATE_TRUNC.get(granularity, granularity.value)
        if not isinstance(col_expr, (exp.Column, exp.Cast)):
            col_expr = exp.Cast(this=col_expr, to=exp.DataType.build("TIMESTAMP"))
        return exp.DateTrunc(this=col_expr, unit=exp.Literal.string(gran_str))

    def build_bucket(self, *, col_expr: Expression, granularity: Granularity) -> Expression:
        """Bucket start of ``col_expr``; custom: last ``origin + k·multiple·base`` at or before it."""
        if not isinstance(granularity, CustomGranularity):
            return self.build_date_trunc(col_expr=col_expr, granularity=granularity)
        base, multiple, origin = granularity_parts(granularity)
        ts = self.promote_to_timestamp(col_expr)
        anchor = self.build_temporal_literal(value=origin, dt=DataType.TIMESTAMP)

        def at(count: Expression) -> Expression:
            return self.build_date_add(expr=anchor, count=count, unit=base, operand=DataType.TIMESTAMP)

        crossed = self.build_date_diff(unit=base, start=anchor, end=ts, operand=DataType.TIMESTAMP)
        # Boundaries crossed equal whole periods unless the origin is off the base's own boundaries.
        whole = crossed if nests_into(base, granularity) else exp.Case(ifs=[exp.If(
            this=exp.GT(this=at(crossed), expression=ts.copy()),
            true=exp.Sub(this=exp.Paren(this=crossed.copy()), expression=exp.Literal.number(1)),
        )], default=crossed.copy())
        if multiple == 1:
            return at(whole)
        m = exp.Literal.number(multiple)

        def natural_div(value: Expression) -> Expression:
            return self.natural_div(exp.Paren(this=value), divisor=m.copy())

        floored = exp.Case(ifs=[exp.If(
            this=exp.GTE(this=exp.Paren(this=whole.copy()), expression=exp.Literal.number(0)),
            true=natural_div(whole.copy()),
        )], default=exp.Neg(this=exp.Paren(this=natural_div(exp.Add(
            this=exp.Neg(this=exp.Paren(this=whole.copy())), expression=exp.Literal.number(multiple - 1),
        )))))
        return at(exp.Mul(this=exp.Paren(this=floored), expression=m))

    def natural_div(self, value: Expression, *, divisor: Expression) -> Expression:
        """``value // divisor`` for non-negative integers."""
        return exp.IntDiv(this=value, expression=divisor)

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        """``SELECT i`` over the integers ``0 .. size - 1``; default: a recursive CTE."""
        seq = exp.to_identifier("_seq")
        step = exp.select(exp.Add(this=exp.column("i"), expression=exp.Literal.number(1))).from_(
            exp.Table(this=seq.copy()),
        ).where(exp.LT(this=exp.column("i"), expression=exp.Literal.number(size - 1)))
        cte = exp.CTE(
            this=exp.union(exp.select(exp.Literal.number(0).as_("i")), step, distinct=False),
            alias=exp.TableAlias(this=seq.copy(), columns=[exp.to_identifier("i")]),
        )
        out = exp.select(exp.column("i")).from_(exp.Table(this=seq.copy()))
        out.set("with_", exp.With(expressions=[cte], recursive=True))
        return out

    def attach_sequence_setting(self, statement: Expression, *, size: int) -> None:  # NOSONAR(S1172) — no-op hook default
        """Statement-level setting a generated integer sequence of ``size`` rows needs."""

    def bucket_step(self, *, bucket: Expression, count: int, unit: Granularity) -> Expression:
        """A time bucket moved by ``count`` ``unit`` steps (a custom unit steps ``multiple`` of its base)."""
        base, multiple, _ = granularity_parts(unit)
        return self.bucket_offset(bucket=bucket, count=count * multiple, unit=base)

    def promote_to_timestamp(self, expr: Expression) -> Expression:
        """A DATE value as the dialect's naive timestamp (midnight)."""
        return exp.Cast(this=expr.copy(), to=exp.DataType.build("TIMESTAMP"))

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        return exp.Cast(this=exp.Literal.string(iso_text(value)), to=exp.DataType.build(dt.value))

    def build_temporal_comparison(
        self, *, op: TemporalComparisonOp, operand: Expression, value: date,
    ) -> Expression:
        """``operand <op> value`` for a DATE / TIMESTAMP ``value`` (the operand's type)."""
        literal = self.build_temporal_literal(value=value, dt=temporal_type_of(value))
        return COMPARISON_NODES[op](this=operand, expression=literal)

    def build_current_date(self) -> Expression:
        return exp.CurrentDate()

    def build_current_timestamp(self) -> Expression:
        return exp.Cast(this=exp.CurrentTimestamp(), to=exp.DataType.build("TIMESTAMP"))

    def build_date_part(self, *, part: DatePart, expr: Expression, operand: DataType) -> Expression:
        """``date_part``: an integer; sub-day parts of a DATE are 0."""
        if part in SUB_DAY_PARTS and operand is DataType.DATE:
            return self._date_part(part, self.promote_to_timestamp(expr))
        return self._date_part(part, expr.copy())

    _EXTRACT_FIELDS: ClassVar[dict[DatePart, str]] = {
        DatePart.YEAR: "YEAR", DatePart.ISO_YEAR: "ISOYEAR", DatePart.QUARTER: "QUARTER",
        DatePart.MONTH: "MONTH", DatePart.WEEK: "WEEK", DatePart.DAY: "DAY",
        DatePart.DAY_OF_WEEK: "ISODOW", DatePart.DAY_OF_YEAR: "DOY",
        DatePart.HOUR: "HOUR", DatePart.MINUTE: "MINUTE", DatePart.SECOND: "SECOND",
    }

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """``part`` of ``expr`` (owned by the caller); timestamp parts only for a timestamp."""
        node: Expression = exp.Extract(this=exp.var(self._EXTRACT_FIELDS[part]), expression=expr)
        if part is DatePart.SECOND:
            node = exp.Floor(this=node)
        return exp.Cast(this=node, to=exp.DataType.build("INT"))

    def build_date_diff(
        self, *, unit: TimeGranularity, start: Expression, end: Expression, operand: DataType,
    ) -> Expression:
        """``unit`` boundaries crossed from ``start`` to ``end`` (both of type ``operand``)."""
        if unit in (TimeGranularity.YEAR, TimeGranularity.QUARTER, TimeGranularity.MONTH):
            years = self._part_gap(DatePart.YEAR, start=start, end=end, operand=operand)
            if unit is TimeGranularity.YEAR:
                return years
            sub, per_year = (
                (DatePart.QUARTER, 4) if unit is TimeGranularity.QUARTER else (DatePart.MONTH, 12)
            )
            return exp.Add(
                this=exp.Mul(this=exp.Literal.number(per_year), expression=exp.Paren(this=years)),
                expression=exp.Paren(this=self._part_gap(sub, start=start, end=end, operand=operand)),
            )
        if unit in (TimeGranularity.WEEK, TimeGranularity.WEEK_SUNDAY):
            gap = self._day_gap(
                start=self.build_date_trunc(col_expr=start.copy(), granularity=unit),
                end=self.build_date_trunc(col_expr=end.copy(), granularity=unit),
            )
            return self._exact_div(gap, 7)
        if unit is TimeGranularity.DAY:
            return self._day_gap(start=start.copy(), end=end.copy())
        if operand is DataType.DATE:
            start, end = self.promote_to_timestamp(start), self.promote_to_timestamp(end)
        gap = self._second_gap(
            start=self.build_date_trunc(col_expr=start.copy(), granularity=unit),
            end=self.build_date_trunc(col_expr=end.copy(), granularity=unit),
        )
        return gap if unit is TimeGranularity.SECOND else self._exact_div(gap, _UNIT_SECONDS[unit])

    def _part_gap(self, part: DatePart, *, start: Expression, end: Expression, operand: DataType) -> Expression:
        return exp.Sub(
            this=self.build_date_part(part=part, expr=end, operand=operand),
            expression=self.build_date_part(part=part, expr=start, operand=operand),
        )

    def _day_gap(self, *, start: Expression, end: Expression) -> Expression:
        """Whole days from ``start``'s date to ``end``'s date; operands are owned by the caller."""
        return exp.Sub(
            this=exp.Cast(this=end, to=exp.DataType.build("DATE")),
            expression=exp.Cast(this=start, to=exp.DataType.build("DATE")),
        )

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        """Whole seconds between two second-aligned timestamps; operands are owned by the caller."""
        return exp.Cast(
            this=exp.Extract(this=exp.var("EPOCH"), expression=exp.Paren(this=exp.Sub(this=end, expression=start))),
            to=exp.DataType.build("BIGINT"),
        )

    def _exact_div(self, value: Expression, divisor: int) -> Expression:
        """``value / divisor`` for an exact multiple, as an integer."""
        return exp.IntDiv(this=exp.Paren(this=value), expression=exp.Literal.number(divisor))

    def bucket_offset(self, *, bucket: Expression, count: int, unit: TimeGranularity) -> Expression:
        """A time bucket moved by ``count`` ``unit``s, comparable with ``bucket_comparand`` of a bucket."""
        return self.build_date_add(
            expr=self.bucket_comparand(bucket), count=exp.Literal.number(count), unit=unit,
            operand=DataType.TIMESTAMP,
        )

    def bucket_comparand(self, bucket: Expression) -> Expression:
        """A time bucket as compared with a ``bucket_offset``."""
        return bucket

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``expr`` moved by ``count`` ``unit``s; months clamp at month-end.

        A DATE stays a DATE for day-or-coarser units."""
        interval_unit, per_count = _INTERVAL_UNITS[unit]
        literal = literal_int(count)
        if literal is not None:
            amount = literal * per_count
            op = exp.Add if amount >= 0 else exp.Sub
            moved: Expression = op(this=expr.copy(), expression=self._interval(abs(amount), exp.var(interval_unit)))
        else:
            moved = exp.Add(this=expr.copy(), expression=exp.Mul(
                this=exp.Paren(this=count.copy()), expression=self._interval(per_count, exp.var(interval_unit)),
            ))
        if operand is DataType.DATE and unit not in SUB_DAY_GRANULARITIES:
            return exp.Cast(this=moved, to=exp.DataType.build("DATE"))
        return moved

    def _interval(self, amount: int, unit: exp.Var) -> exp.Interval:
        """``INTERVAL amount unit`` for a non-negative ``amount``."""
        return exp.Interval(this=exp.Literal.number(amount), unit=unit)

    def frame_time_operand(self, expr: Expression) -> Expression:
        """The source time column as compared in a trailing-window frame."""
        return expr

    def build_median(self, inner: Expression) -> Expression:
        """``PERCENTILE_CONT(0.5)``."""
        return self.build_percentile(p=exp.Literal.number("0.5"), col_expr=inner)

    def build_percentile(
        self, p: Expression, col_expr: Expression,
    ) -> Expression:
        """``PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY col)``."""
        return exp.WithinGroup(
            this=exp.PercentileCont(this=p.copy()),
            expression=exp.Order(expressions=[exp.Ordered(
                this=col_expr.copy(),
                nulls_first=self.native_nulls_first(descending=False),
            )]),
        )

    def build_approx_count_distinct(self, col_expr: Expression) -> Expression:
        """Approximate distinct; the exact ``COUNT(DISTINCT col)`` unless the dialect has a native one."""
        if self.approx_count_distinct_anonymous_name is not None:
            return exp.Anonymous(
                this=self.approx_count_distinct_anonymous_name,
                expressions=[col_expr.copy()],
            )
        if self.approx_count_distinct_native:
            return exp.ApproxDistinct(this=col_expr.copy())
        return exp.Count(this=exp.Distinct(expressions=[col_expr.copy()]))

    def build_stat_agg_1arg(
        self, agg_name: StatAgg1Name, col_expr: Expression,
    ) -> Expression:
        """Canonical name; sqlglot transpiles per dialect."""
        return self._named_call(agg_name, col_expr)

    def build_covar_2arg(
        self,
        agg_name: StatAgg2Name,
        col_expr: Expression,
        other_expr: Expression,
    ) -> Expression:
        """Native ``CORR`` / ``COVAR_SAMP`` / ``COVAR_POP``."""
        return self._named_call(agg_name, col_expr, other_expr)

    def _named_call(
        self, agg_name: StatAgg1Name | StatAgg2Name, *args: Expression,
    ) -> Expression:
        """``AGG_NAME(args)`` as this dialect's parser would build it, spelling kept."""
        name = agg_name.upper()
        node = exp.func(name, *(a.copy() for a in args), dialect=self.sqlglot_name)
        assert isinstance(node, Expression)  # concrete Func classes and Anonymous all are
        node.meta["name"] = name
        return node

    def should_use_native_log(self, base: int) -> bool:
        """Whether ``log{N}(x)`` uses a native single-arg function rather than ``LOG(N, x)``."""
        if base == 10:
            return self.log10_native
        if base == 2:
            return self.log2_native
        return False

    def rewrite_parsed_ast(self, tree: Expression) -> Expression:
        """Hook: input-side AST rewrite keyed on the dialect the text was parsed with."""
        return tree

    def rewrite_target_ast(self, tree: Expression) -> Expression:
        """Hook: output-shaping AST rewrite keyed on the target dialect."""
        return tree

    def rewrite_statement(self, statement: Expression) -> Expression:
        """Rewrite the assembled statement once, just before its single render. Default: identity."""
        return statement

    def apply_pagination(
        self,
        select: exp.Select,
        *,
        limit: Optional[int],
        offset: Optional[int],
    ) -> exp.Select:
        """The single place LIMIT/OFFSET is applied to a completed ``SELECT``.

        Set on the ``Select``: sqlglot transpiles bounds only there, never from a free ``Limit``.
        """
        out = select
        if limit is not None:
            out = out.limit(limit)
        if offset is not None:
            out = out.offset(offset)
        return out

    # Aliases stay canonical inside SLayer; fitted on emission, restored on result keys.

    def quote_identifier(self, name: str) -> str:
        """``name`` wrapped in this dialect's identifier quotes."""
        return exp.Identifier(this=name, quoted=True).sql(dialect=self.sqlglot_name)

    def fit_alias(self, name: str) -> str:
        """Length-only fitting; identity when ``name`` already fits."""
        return fit_identifier(name=name, limit=self.max_identifier_bytes)

    def emit_alias(self, alias: str) -> str:
        """The final identifier a canonical alias reaches the SQL as."""
        return self.fit_alias(alias)

    def alias_rewrite_map(self, aliases: Sequence[str]) -> dict[str, str]:
        """``{canonical: fitted}`` where they differ; collisions checked over identities too."""
        if self.max_identifier_bytes is None:
            return {}
        allocation: dict[str, str] = {}
        owner: dict[str, str] = {}
        for alias in aliases:
            if alias in allocation:
                continue
            fitted = self.fit_alias(alias)
            prior = owner.get(fitted)
            if prior is not None and prior != alias:
                raise IdentifierCollisionError(
                    first=prior, second=alias, emitted=fitted,
                    dialect=self.sqlglot_name, limit=self.max_identifier_bytes,
                    namespace="projection alias",
                )
            owner[fitted] = alias
            allocation[alias] = fitted
        return {k: v for k, v in allocation.items() if k != v}

    def decode_alias_map(self, aliases: Sequence[str]) -> dict[str, str]:
        """``{emitted: canonical}`` read-side inverse; raises if two aliases emit alike."""
        out: dict[str, str] = {}
        owner: dict[str, str] = {}
        for alias in aliases:
            emitted = self.emit_alias(alias)
            prior = owner.get(emitted)
            if prior is not None and prior != alias:
                raise IdentifierCollisionError(
                    first=prior, second=alias, emitted=emitted,
                    dialect=self.sqlglot_name, limit=self.max_identifier_bytes,
                    namespace="result key",
                )
            owner[emitted] = alias
            if emitted != alias:
                out[emitted] = alias
        return out

    def _rekey_row(
        self,
        row: dict[str, Any],
        mapping: dict[str, str],
        *,
        fallback: Callable[[str], str] | None = None,
    ) -> dict[str, Any]:
        """Rekey a row via ``mapping`` (else ``fallback``); raises if two keys collapse."""
        out: dict[str, Any] = {}
        for key, value in row.items():
            if key in mapping:
                decoded = mapping[key]
            elif fallback is not None:
                decoded = fallback(key)
            else:
                decoded = key
            if decoded in out:
                raise IdentifierCollisionError(
                    first=key, second=decoded, emitted=decoded,
                    dialect=self.sqlglot_name, limit=self.max_identifier_bytes,
                    namespace="result key",
                )
            out[decoded] = value
        return out

    def _identifier_quote_anchors(self) -> tuple[str, str]:
        """This dialect's identifier open/close quote chars, read off ``quote_identifier``."""
        probe = self.quote_identifier("x")
        return probe[0], probe[-1]

    def _emission_fit_map(
        self, *, sql: str, aliases: Sequence[str], exempt: frozenset[str],
    ) -> dict[str, str]:
        """``{canonical: fitted}`` for over-limit aliases and scanned CTE columns; exempt pass through."""
        limit = self.max_identifier_bytes
        if limit is None:
            return {}
        quote_open, quote_close = self._identifier_quote_anchors()
        present = quoted_identifiers(
            sql, quote_open=quote_open, quote_close=quote_close,
            lexis=self.identifier_masking_lexis,
        )
        # Post-mangle sizing also catches dotted aliases that mangling pushes over.
        scanned = sorted(n for n in present if self.fit_alias(n) != n)
        allocation: dict[str, str] = {}
        owner: dict[str, str] = {}
        for name in (*aliases, *scanned):
            if name in exempt or name in allocation:
                continue
            fitted = self.fit_alias(name)
            prior = owner.get(fitted)
            if prior is not None and prior != name:
                raise IdentifierCollisionError(
                    first=prior, second=name, emitted=fitted,
                    dialect=self.sqlglot_name, limit=limit,
                )
            owner[fitted] = name
            allocation[name] = fitted
        for name, fitted in allocation.items():
            if fitted != name and fitted in present and fitted not in allocation:
                raise IdentifierCollisionError(
                    first=name, second=fitted, emitted=fitted,
                    dialect=self.sqlglot_name, limit=limit,
                )
        return {k: v for k, v in allocation.items() if k != v}

    def rewrite_emitted_sql(
        self, sql: str, *, aliases: Sequence[str] = (), exempt: frozenset[str] = frozenset(),
    ) -> str:
        """Fit over-limit SLayer-minted identifiers in the final SQL (literals/comments excepted)."""
        mapping = self._emission_fit_map(sql=sql, aliases=aliases, exempt=exempt)
        if not mapping:
            return sql
        return substitute_quoted(
            sql=sql, mapping=mapping, quote=self.quote_identifier,
            lexis=self.identifier_masking_lexis,
        )

    def assert_no_overlimit_identifiers(
        self, sql: str, *, exempt: frozenset[str] = frozenset(),
    ) -> None:
        """Raise if the final SQL still carries a non-exempt over-limit identifier."""
        limit = self.max_identifier_bytes
        if limit is None:
            return
        survivors = [
            t for t in overlimit_tokens(
                sql, limit=limit, quote_styles=[self._identifier_quote_anchors()],
                lexis=self.identifier_masking_lexis,
            )
            if t not in exempt
        ]
        if survivors:
            raise IdentifierLengthError(
                tokens=survivors, dialect=self.sqlglot_name, limit=limit,
            )

    def decode_result_keys(
        self,
        rows: list[dict[str, Any]],
        *,
        aliases: Sequence[str] = (),
    ) -> list[dict[str, Any]]:
        """Reverse the write-side rewrite on result-row keys."""
        mapping = self.decode_alias_map(aliases)
        if not mapping:
            return rows
        return [self._rekey_row(row=row, mapping=mapping) for row in rows]

    def register_udfs(self, dbapi_connection) -> None:  # NOSONAR(S1172) — no-op hook default; overrides use it
        """Hook: register UDFs on every fresh connection."""
        return None

    def build_explain_sql(self, sql: str) -> str:
        """Wrap ``sql`` in the dialect's EXPLAIN prefix/postfix pair."""
        if self.explain_prefix is None:
            raise ValueError(
                f"EXPLAIN is not supported for dialect '{self.sqlglot_name}'. "
                "Use dry_run=True to inspect the generated SQL instead."
            )
        return f"{self.explain_prefix} {sql}{self.explain_postfix}"

    # Runtime hooks: keep dialect conditionals out of engine_factory / client.

    #: The connection fields this type reads; ``None`` for a type that predates the field check (unread ones warn).
    connection_fields: ClassVar[frozenset[str] | None] = None

    def check_connection_fields(self, datasource: "DatasourceConfig") -> list[str]:
        """Hook: refuse what this type cannot connect with (``DatasourceFieldError``); returns the warnings a save
        reports. Fields this type does not read are refused when it builds its URL from fields."""
        if self.connection_fields is None:
            return [unread_field_warning(datasource, f) for f in TIER2_CONNECTION_FIELDS if is_set(datasource, f)]
        limit = datasource.connect_timeout
        if limit is not None and not (math.isfinite(limit) and limit > 0):
            raise refusal(datasource, "connect_timeout", reason="connect_timeout must be a positive number of seconds")
        unread = sorted(f for f in CONNECTION_FIELDS - self.connection_fields if is_set(datasource, f))
        if datasource.connection_string:
            unread = [f for f in unread if f in CHECKED_WITH_URL]
        if unread:
            raise refusal(datasource, *unread, reason=f"type {datasource.type!r} does not read {', '.join(unread)}")
        if datasource.connection_string:
            return []
        if is_set(datasource, "ca_certificate") and not datasource.tls:
            raise refusal(datasource, *TLS_FIELDS, reason="ca_certificate applies only with tls: true")
        return []

    def build_connection_url(self, datasource: "DatasourceConfig") -> str:
        """Hook: the URL built from ``datasource``'s fields; here ``<scheme>://user:password@host:port/database``."""
        scheme = self.driver_facts(datasource.type).url_scheme
        if scheme is None:
            raise refusal(datasource, "type", reason="a datasource without a connection_string needs a type")
        host, port = datasource.split_host_port()
        return URL.create(
            drivername=scheme, username=datasource.username or None, password=datasource.password or None,
            host=host, port=port, database=datasource.database or "",
        ).render_as_string(hide_password=False)

    def engine_fingerprint(self, datasource: "DatasourceConfig") -> str:
        """Digest of the connection fields this type reads, which an engine is built from beyond its URL."""
        if not self.connection_fields:
            return ""
        return _digest("\x00".join(f"{f}={getattr(datasource, f)!r}" for f in sorted(self.connection_fields)))

    def connect_limit(self, datasource: "DatasourceConfig") -> float | None:
        """Seconds establishing a connection may take where this type bounds it; ``None`` where it does not."""
        if not self.connection_fields or "connect_timeout" not in self.connection_fields:
            return None
        return datasource.connect_timeout or DEFAULT_CONNECT_TIMEOUT

    def credentials_rejected(self, exc: BaseException) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether ``exc`` is the server refusing the datasource's credentials."""
        return False

    def build_engine(
        self,
        datasource: "DatasourceConfig",  # NOSONAR(S1172) — no-op hook default; overrides use it
        *,
        connection_string: str,  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> "sa.Engine | None":
        """Hook: a dialect-built engine, or ``None`` for ``engine_factory``'s default ``create_engine``."""
        return None

    def deferred_driver_modules(
        self,
        connection_string: str,  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> tuple[str, ...]:
        """Hook: driver modules the engine first imports at connect time, checked up front instead."""
        return ()

    def credential_fingerprint(self, datasource: "DatasourceConfig") -> str:
        """Digest of credentials not in the connection string; part of the engine cache key."""
        return _digest(datasource.credentials_json)

    def apply_session_overrides(
        self,
        dbapi_connection: Any,  # NOSONAR(S1172) — no-op hook default; overrides use it
        datasource: "DatasourceConfig",  # NOSONAR(S1172) — no-op hook default; overrides use it
    ) -> None:
        """Hook: session setup on every new pooled connection (e.g. ``USE WAREHOUSE``)."""
        return None

    @property
    def needs_sync_connections(self) -> bool:
        """Whether a per-connection hook (UDFs, session overrides) runs, which an async driver's connections cannot take."""
        cls = type(self)
        return (
            cls.register_udfs is not SqlDialect.register_udfs
            or cls.apply_session_overrides is not SqlDialect.apply_session_overrides
        )

    @property
    def builds_sync_engines(self) -> bool:
        """Whether this type's engines are synchronous ones: a per-connection hook or its own build needs them."""
        return self.needs_sync_connections or type(self).build_engine is not SqlDialect.build_engine

    def statement_timeout_sql(self, timeout_seconds: int) -> str | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: statement that sets the timeout before the query, or ``None``."""
        return None

    def set_connection_timeout(self, dbapi_connection: Any, timeout_seconds: int) -> object:  # NOSONAR(S1172) — hook
        """Hook: put the timeout on the DBAPI connection; returns the prior state for restore."""
        return None

    def restore_connection_timeout(self, dbapi_connection: Any, prior: object) -> None:  # NOSONAR(S1172) — hook
        """Hook: undo ``set_connection_timeout`` with the state it returned."""
        return None

    def server_profile_sql(self) -> str | None:
        """Hook: probe whose one row ``parse_server_profile`` reads as ``base_row``, or ``None``."""
        return None

    def correlated_setting_sql(self, profile: ServerProfile) -> str | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: follow-up probe for the correlated-subquery setting (its row is ``correlated_row``), or ``None``."""
        return None

    def parse_server_profile(
        self,
        *,
        base_row: Sequence[Any] | None,  # NOSONAR(S1172) — no-op hook default; overrides use it
        correlated_row: Sequence[Any] | None = None,  # NOSONAR(S1172) — no-op hook default
    ) -> ServerProfile:
        """Hook: probe rows → profile; tolerant, never raises."""
        return ServerProfile()

    def timeout_permitted(self, profile: ServerProfile) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether this user may set the statement timeout."""
        return True

    def correlated_subquery_refusal(
        self, profile: ServerProfile, *, sql: str = "",  # NOSONAR(S1172) — no-op hook default
    ) -> str | None:
        """Hook: why this user cannot run ``sql``'s correlated subquery, or ``None``."""
        return None

    def attach_correlated_setting(self, statement: Expression) -> None:  # NOSONAR(S1172) — no-op hook default
        """Hook: enable correlated subqueries on ``statement`` in place."""
        return None

    def in_subquery_key(self, key: Expression) -> Expression:
        """Hook: the key an uncorrelated ``IN`` subquery projects; default unchanged."""
        return key

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        """Hook: one DB-API ``cursor.description`` row → its type, or ``None`` when the code is not this dialect's."""
        return describe_type_name_code(description_row)

    def describe_result_statement(self, probe: exp.National) -> Expression | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: a statement whose rows describe ``probe``'s result columns, or ``None`` to read the cursor."""
        return None

    def read_result_description(self, rows: list[dict[str, Any]]) -> dict[str, ResultColumnType]:  # NOSONAR(S1172) — no-op hook default
        """Hook: ``describe_result_statement``'s rows → the result's column types."""
        return {}

    def result_undescribable(self, exc: BaseException) -> bool:  # NOSONAR(S1172) — no-op hook default
        """Hook: whether ``exc`` says the describe statement cannot type this result (the cursor is read instead)."""
        return False

    def result_census_select(self, columns: Sequence[str]) -> list[Expression] | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: a select-list counting ``columns``' stored value kinds over a sample, or ``None`` when the cursor types them."""
        return None

    def result_census_types(  # NOSONAR(S1172) — no-op hook default
        self, *, columns: Sequence[str], row: Sequence[Any] | None,
    ) -> dict[str, ResultColumnType]:
        """Hook: ``result_census_select``'s row → the result's column types."""
        return dict.fromkeys(columns, ResultColumnType(type=DataType.TEXT))

    # Structure reflection: the one reader of a live table's columns and keys.

    def reflect_columns(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> list[ReflectedColumn]:
        """Inspector columns; when it raises, ``columns_query`` plus ``column_comments_query``."""
        location = TableLocation(name=table, schema_name=schema, catalog=catalog)
        try:
            raw = inspector.get_columns(table, schema=schema_token(schema=schema, catalog=catalog))
            return self.columns_from_inspector(raw, connection=connection, inspector=inspector, location=location)
        except Exception:  # noqa: BLE001 — catalog fallback below
            recover(connection)
        rows = fetch(connection, self.columns_query(location), dialect=self.sqlglot_name)
        comments = self._column_comments(connection=connection, location=location)
        return [column_from_type_string(name=name, data_type=dtype, comment=comments.get(name)) for name, dtype in rows]

    def columns_from_inspector(
        self, raw: list[dict[str, Any]], *, connection: CatalogConnection | None, inspector: Any,
        location: TableLocation,  # NOSONAR(S1172) — hook signature
    ) -> list[ReflectedColumn]:
        """Hook: the Inspector's column dicts as columns; where ``catalog_types_query`` is given, one the driver cannot
        type (``NullType``) reads its catalog type."""
        sa_dialect = getattr(inspector, "dialect", None)
        columns = [
            column_from_sa_type(name=c["name"], sa_type=c["type"], comment=c.get("comment"), sa_dialect=sa_dialect)
            for c in raw
        ]
        untyped = {c["name"] for c in raw if is_untyped_sa_type(c["type"])}
        catalog = self.catalog_types_query(location) if untyped else None
        if catalog is None:
            return columns
        declared = dict(fetch(connection, catalog, dialect=self.sqlglot_name))
        return [
            column_from_type_string(name=c.name, data_type=declared.get(c.name), comment=c.comment)
            if c.name in untyped else c
            for c in columns
        ]

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:  # NOSONAR(S1172) — hook signature
        """``(column name, declared type)`` of one table, for the columns its driver cannot type; ``None``: such
        columns keep the driver's reading."""
        return None

    def columns_query(self, location: TableLocation) -> exp.Select:
        """``(column_name, data_type)`` of one table from INFORMATION_SCHEMA, in column order."""
        conditions = [eq_literal(col("table_name"), location.name)]
        if location.schema_name:
            conditions.append(eq_literal(col("table_schema"), location.schema_name))
        if location.catalog:
            conditions.append(eq_literal(col("table_catalog"), location.catalog))
        return (
            exp.select(col("column_name"), col("data_type"))
            .from_(relation("columns", db="information_schema", catalog=self.information_schema_catalog(location)))
            .where(all_of(conditions))
            .order_by(col("ordinal_position"))
        )

    def information_schema_catalog(self, location: TableLocation) -> exp.Identifier | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: the catalog whose INFORMATION_SCHEMA describes ``location``; ``None`` reads the connection's."""
        return None

    def column_comments_query(self, location: TableLocation) -> exp.Select | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: ``(column_name, comment)`` of one table, or ``None`` when comments have no catalog source."""
        return None

    def _column_comments(self, *, connection: CatalogConnection | None, location: TableLocation) -> dict[str, str]:
        query = self.column_comments_query(location)
        if query is None:
            return {}
        try:
            rows = fetch(connection, query, dialect=self.sqlglot_name)
        except Exception:  # noqa: BLE001 — comments are optional
            recover(connection)
            return {}
        return {name: comment for name, raw in rows if (comment := clean_comment(raw))}

    def reflect_table_keys(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> TableKeys:
        """PK, FKs and whole-table unique key sets; each read best-effort, a failure logged at WARNING."""
        token = schema_token(schema=schema, catalog=catalog)
        pk = best_effort(
            lambda: self._primary_key(
                connection=connection, inspector=inspector, table=table, schema=schema, catalog=catalog,
            ),
            connection=connection, default=[], table=table, what="primary key",
        )
        fks = best_effort(
            lambda: inspector_foreign_keys(inspector, table=table, token=token),
            connection=connection, default=[], table=table, what="foreign keys",
        )
        uniques = best_effort(
            lambda: inspector_unique_constraints(inspector, table=table, token=token),
            connection=connection, default=[], table=table, what="unique constraints",
        )
        indexes = best_effort(
            lambda: inspector_unique_indexes(inspector, table=table, token=token),
            connection=connection, default=[], table=table, what="unique indexes",
        )
        return TableKeys(
            primary_key=pk, foreign_keys=fks, unique_key_sets=without_primary_key(pk, uniques + indexes),
        )

    def _primary_key(
        self, *, connection: CatalogConnection | None, inspector: Any, table: str, schema: str | None,
        catalog: str | None,
    ) -> list[str]:
        """The Inspector's PK; when it yields none, ``primary_key_query`` (unless the Inspector is final)."""
        try:
            result = inspector.get_pk_constraint(table, schema=schema_token(schema=schema, catalog=catalog))
            found = inspector_column_names(result.get("constrained_columns")) if isinstance(result, dict) else None
        except Exception:
            if self.primary_key_inspector_only:
                raise
            recover(connection)
            found = None
        if found or self.primary_key_inspector_only:
            return found or []
        query = self.primary_key_query(TableLocation(name=table, schema_name=schema, catalog=catalog))
        return [row[0] for row in fetch(connection, query, dialect=self.sqlglot_name)]

    def primary_key_query(self, location: TableLocation) -> exp.Select:
        """PK column names from INFORMATION_SCHEMA; joined on the catalog too (DuckDB reuses constraint names)."""
        on = [
            exp.EQ(this=col("constraint_name", "tc"), expression=col("constraint_name", "kcu")),
            exp.EQ(this=col("table_schema", "tc"), expression=col("table_schema", "kcu")),
        ]
        where = [
            eq_literal(col("table_name", "tc"), location.name),
            eq_literal(col("constraint_type", "tc"), "PRIMARY KEY"),
        ]
        if location.catalog:
            on.append(exp.EQ(this=col("table_catalog", "tc"), expression=col("table_catalog", "kcu")))
            where.append(eq_literal(col("table_catalog", "tc"), location.catalog))
        if location.schema_name:
            where.append(eq_literal(col("table_schema", "tc"), location.schema_name))
        return (
            exp.select(col("column_name", "kcu"))
            .from_(relation("table_constraints", db="information_schema", alias="tc"))
            .join(relation("key_column_usage", db="information_schema", alias="kcu"), on=all_of(on))
            .where(all_of(where))
        )

    def url_default_schema(self, *, url: URL) -> str | None:  # NOSONAR(S1172) — no-op hook default
        """Hook: the default schema the connection URL fixes, known without a request; ``None`` when it fixes none."""
        return None

    def reflect_default_schema(self, *, connection: sa.Connection | None, inspector: Any) -> str | None:
        """The connection's default schema: the Inspector's, else ``current_schema()``; ``None`` when unknown."""
        try:
            name = inspector.default_schema_name
        except Exception:  # noqa: BLE001
            name = None
        if isinstance(name, str) and name:
            return name
        if connection is None:
            return None
        try:
            row = connection.exec_driver_sql("SELECT current_schema()").fetchone()
        except Exception:  # noqa: BLE001 — dialect may lack current_schema()
            recover(connection)
            return None
        value = row[0] if row else None
        return value if isinstance(value, str) and value else None

    def reflect_schema_description(
        self, *, connection: sa.Connection, schema: str | None, configured_schema: str | None,  # NOSONAR(S1172) — no-op hook default
    ) -> str | None:
        """Hook: the schema's own description (``schema``, else the connection's, else ``configured_schema``)."""
        return None

    def current_catalog_sql(self) -> str | None:
        """Hook: the statement reading the connection's current catalog where schema tokens are catalog-qualified."""
        return None

    def normalize_reflected_name(self, name: str) -> str:
        """Hook: a schema name as reflection reports it (case-folding dialects lower an all-upper name)."""
        return name


class DottedAliasManglingMixin:
    """Shared ``.``-to-``___`` alias mangling for BigQuery / T-SQL.

    Mix in before ``SqlDialect`` so the base length pass runs first.
    """

    dotted_alias_re: ClassVar[re.Pattern[str]]
    alias_quote_open: ClassVar[str]
    alias_quote_close: ClassVar[str]

    def fit_alias(self, name: str) -> str:
        """Fit against the post-mangle length; the result stays dotted."""
        return fit_identifier(
            name=name, limit=self.max_identifier_bytes, expand=encode_alias,
        )

    def emit_alias(self, alias: str) -> str:
        """The final identifier: length-fitted, then dot-mangled."""
        return encode_alias(self.fit_alias(alias))

    def rewrite_emitted_sql(
        self, sql: str, *, aliases: Sequence[str] = (), exempt: frozenset[str] = frozenset(),
    ) -> str:
        """Base LENGTH pass, then ``.`` -> ``___`` inside quoted identifiers."""
        sql = super().rewrite_emitted_sql(sql=sql, aliases=aliases, exempt=exempt)
        return self.dotted_alias_re.sub(
            lambda m: (
                f"{self.alias_quote_open}{encode_alias(m.group(1))}"
                f"{self.alias_quote_close}"
            ),
            sql,
        )

    def decode_result_keys(
        self,
        rows: list[dict[str, Any]],
        *,
        aliases: Sequence[str] = (),
    ) -> list[dict[str, Any]]:
        """Reverse the mangling on result-row keys."""
        mapping = self.decode_alias_map(aliases)
        return [
            self._rekey_row(row=row, mapping=mapping, fallback=decode_alias)
            for row in rows
        ]
