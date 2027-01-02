"""TrinoDialect over the Presto-family grammar it shares with Presto / Athena."""

from __future__ import annotations

import re
from datetime import datetime
from zoneinfo import ZoneInfo
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Optional

import sqlalchemy as sa
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.dialects.trino import Trino
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import SUB_DAY_GRANULARITIES, DataType, DatePart, TimeGranularity
from slayer.core.errors import SlayerError
from slayer.core.json_path import JsonPath, json_path_text
from slayer.core.regex_pattern import RegexPattern, RegexReplacement
from slayer.sql import connection_policy
from slayer.sql.dialects.base import (
    BuilderPin, GeneratorPin, integer_division, type_preserving_trunc,
    ArrayAggOrder, BoundStep, LIST_POSITION, PORTABLE_LIBRARY,
    NativeFn, ListRelation, SqlDialect, TrimFn, anon, any_null, case, element_lambda, fresh_name, is_not_null, lit,
    non_null_elements, text_try_cast, unnest_elements,
    as_text,
    iso_text,
    trimmed_fraction,
    zone_name,
)
from slayer.sql.dialects._ordered_set_split import ranked_percentiles, split_percentile_selects
from slayer.sql.dialects.patterns import JAVA, RegexFlavour
from slayer.sql.dialects.reflection import CatalogConnection, NameEquality, TableLocation

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig


_TIMEOUT_PROPERTY = "query_max_run_time"
_ABSENT = object()
_HTTP_SCHEME = "http_scheme"
_HTTP_SCHEMES = frozenset({"http", "https"})
_SEQUENCE_MAX = 10_000  # entries one SEQUENCE call may return


def _unnest_sequence(*, size: int, name: str) -> exp.Unnest:
    """``UNNEST(SEQUENCE(0, size - 1)) AS name(i)``."""
    return exp.Unnest(
        expressions=[exp.Anonymous(this="SEQUENCE", expressions=[
            exp.Literal.number(0), exp.Literal.number(size - 1),
        ])],
        alias=exp.TableAlias(this=exp.to_identifier(name), columns=[exp.to_identifier("i")]),
    )


def _through(value: Expression, *, each: exp.Lambda) -> Expression:
    """``element_at(transform(repeat(value, 1), each), 1)``: ``repeat``, as sqlglot parses nested ``ARRAY[…]``
    super-linearly."""
    return anon("ELEMENT_AT", anon("TRANSFORM", anon("REPEAT", value, lit(1)), each), lit(1))


def _carries_credentials(url: URL) -> bool:
    """Whether the driver would configure authentication for ``url`` (its own predicates)."""
    query = url.query
    return bool(
        url.password
        or "access_token" in query
        or ("cert" in query and "key" in query)
        or "externalAuthentication" in query
    )


def _presto_path(path: JsonPath) -> str:
    """The path in Presto-family JSONPath: a key that is not a plain identifier goes in ``["…"]``."""
    out = ["$"]
    for step in path.steps:
        if isinstance(step, int):
            out.append(f"[{step}]")
        elif json_path_text((step,)) == f"$.{step}":
            out.append(f".{step}")
        else:
            out.append(f'["{step}"]')
    return "".join(out)


# Trino reads ``value AT TIME ZONE zone`` natively; sqlglot otherwise writes the Presto function ``AT_TIMEZONE``.
Trino.Generator.TRANSFORMS.pop(exp.AtTimeZone, None)


class PrestoFamilyDialect(SqlDialect):
    """Grammar and portable library shared by Trino, Presto and Athena."""
    enforces_unique_keys: ClassVar[bool] = False
    round_keeps_scale: ClassVar[bool] = True
    decimal_text_exponent: ClassVar[bool] = False
    name_equality: ClassVar[NameEquality] = NameEquality.uniform("lower")
    system_schemas_any_case: ClassVar[frozenset[str]] = frozenset({"information_schema"})

    sqlglot_name: str = "presto"
    array_cast_types: ClassVar[bool] = True
    explain_prefix: str | None = "EXPLAIN ANALYZE"
    log10_native: bool = True
    log2_native: bool = True
    max_identifier_bytes: int | None = None  # unbounded
    approx_count_distinct_native: bool = True
    approx_percentile_native: bool = True
    native_lists: ClassVar[bool] = True
    regex_flavour: ClassVar[Optional[RegexFlavour]] = JAVA
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({
        "LPAD", "RPAD", "REVERSE", "CONCAT_WS", "CHR", "PI", "CBRT", "GREATEST", "LEAST",
    })
    extremum_propagates_null: ClassVar[bool] = True

    def rewrite_statement(self, statement: Expression) -> Expression:
        """Both percentiles exactly: sqlglot would emit the approximate ``APPROX_PERCENTILE``."""
        return split_percentile_selects(statement.copy(), columns=ranked_percentiles)

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        return text_try_cast(value, to)

    def bind(self, value: Expression, body: Expression, *, name: exp.Column) -> Expression:
        """``element_at(transform(repeat(value, 1), name -> body), 1)``: ``value`` computed once."""
        return _through(value, each=exp.Lambda(this=body.copy(), expressions=[exp.to_identifier(name.name)]))

    def bind_steps(self, steps: Sequence[BoundStep], body: Expression) -> Expression:
        """A pipeline through the array argument: each lambda computes the steps reading only earlier ones, returning a
        ROW of the values later steps or ``body`` read. Trino plans a lambda nested in a lambda's body several times
        slower per level."""
        if len(steps) < 2:
            return super().bind_steps(steps, body)
        row = exp.to_identifier(fresh_name("r", body, *(s.value for s in steps), *(s.name for s in steps)))

        def reads(tree: Expression) -> set[str]:
            return {c.name for c in tree.find_all(exp.Column) if not c.table}

        level: dict[str, int] = {}
        for step in steps:
            level[step.name.name] = 1 + max((level[n] for n in reads(step.value) if n in level), default=-1)
        stages = [[s for s in steps if level[s.name.name] == k] for k in range(max(level.values()) + 1)]
        # ``wanted[k]``: the names read after stage ``k``.
        wanted, later = [set[str]()] * len(stages), reads(body)
        for k in range(len(stages) - 1, -1, -1):
            wanted[k] = set(later)
            later |= set().union(*(reads(s.value) for s in stages[k]))

        def read(tree: Expression, layout: Sequence[str]) -> Expression:
            index = {name: i for i, name in enumerate(layout, start=1)}

            def named(node: Expression) -> Expression:
                if isinstance(node, exp.Column) and not node.table and node.name in index:
                    # ``offset``: the index is written 1-based already.
                    return exp.Bracket(this=exp.column(row.copy()), expressions=[lit(index[node.name])], offset=1)
                return node

            return tree.transform(named)

        def through(rows: Expression, *, out: Expression) -> Expression:
            return _through(rows, each=exp.Lambda(this=out, expressions=[row.copy()]))

        layout = [s.name.name for s in stages[0]]
        rows: Expression = anon("ROW", *(s.value for s in stages[0]))
        for k, stage in enumerate(stages[1:], start=1):
            kept = [name for name in layout if name in wanted[k]]
            fields = [read(exp.column(name), layout) for name in kept]
            rows = through(rows, out=anon("ROW", *fields, *(read(s.value, layout) for s in stage)))
            layout = [*kept, *(s.name.name for s in stage)]
        return through(rows, out=read(body, layout))

    def decimal_cast_text(self, value: Expression) -> Expression:
        """``VARCHAR``: ``strpos`` takes no ``CHAR``."""
        return as_text(value)

    def text_repeat(self, value: Expression, count: Expression) -> Expression:
        """``repeat`` builds an array here, its count an INTEGER (Presto takes no BIGINT)."""
        times = exp.Cast(this=count.copy(), to=exp.DataType.build("INTEGER"))
        return anon("ARRAY_JOIN", anon("REPEAT", value, times), lit(""))

    def first_code_point(self, s: Expression) -> Expression:
        first = exp.Cast(this=anon("SUBSTR", s, lit(1), lit(1)), to=exp.DataType.build("VARCHAR(1)"))
        return case((exp.EQ(this=s.copy(), expression=lit("")), lit(0)), default=anon("CODEPOINT", first))

    def trim_spaces(self, fn: TrimFn, s: Expression) -> Expression:
        """The bare form strips every whitespace character."""
        return anon(fn.upper(), s, lit(" "))

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        """``element_at`` indexes from either end and is NULL past it."""
        field = exp.Coalesce(this=anon("ELEMENT_AT", anon("SPLIT", value, delimiter), lit(index)),
                             expressions=[lit("")])
        return case((any_null(value, delimiter), exp.Null()), default=field)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_LIKE", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        extracted = anon("REGEXP_EXTRACT", value, self.regex_text(pattern), lit(group))
        return self.skipped_group_empty(value, pattern, group, extracted)

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern, case_insensitive=case_insensitive),
                    self.replacement_text(replacement))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_COUNT", value, self.regex_text(pattern, case_insensitive=case_insensitive))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        return anon("JSON_EXTRACT_SCALAR", value, lit(_presto_path(path)))

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        """The JSON text keeps a string's quotes, so only a number reads as one."""
        found = anon("JSON_FORMAT", anon("JSON_EXTRACT", value, lit(_presto_path(path))))
        return exp.TryCast(this=found, to=exp.DataType.build("DOUBLE"))

    def information_schema_catalog(self, location: TableLocation) -> exp.Identifier | None:
        """Each catalog has its own INFORMATION_SCHEMA, holding only its own tables."""
        return exp.to_identifier(location.catalog) if location.catalog else None

    def reflect_table_exists(
        self, *, connection: CatalogConnection | None, inspector: Any, location: TableLocation,
    ) -> bool:
        """Whether ``location`` is a listed table or view, its schema and name compared by the engine's name equality
        (``has_table`` and the listings take a schema as spelled)."""
        schema_location = location.schema_location
        if schema_location is not None:
            schema_location = self.reflect_listed_location(connection=connection, inspector=inspector,
                                                           location=schema_location, equality=self.name_equality)
            if schema_location is None:
                return False
        listing = self.reflect_schema_objects(connection=connection, inspector=inspector, location=schema_location)
        schema = self.inspector_schema(schema_location)
        key = self.name_equality.table_key(location.name, schema=schema)
        return any(self.name_equality.table_key(name, schema=schema) == key
                   for name in (*listing.tables, *listing.views, *listing.materialized_views))

    def list_length(self, values: Expression) -> Expression:
        return anon("CARDINALITY", values)

    def build_list_set(self, values: Expression, element: Optional[DataType]) -> Expression:
        return anon("ARRAY_SORT", anon("ARRAY_DISTINCT", non_null_elements(values)))

    def build_list_key(self, values: Expression) -> Expression:
        return values

    def list_relation(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], leading: bool,
        positioned: bool = False,
    ) -> ListRelation:
        relation = unnest_elements(non_null_elements(values), alias=alias)
        if positioned:
            relation.set("offset", exp.to_identifier(LIST_POSITION))
        return ListRelation(relation=relation)

    def list_contains(self, values: Expression, value: Expression) -> Expression:
        return anon("CONTAINS", non_null_elements(values), value)

    def list_exists(
        self, values: Expression, *, alias: exp.Identifier, element: Optional[DataType], predicate: Expr,
    ) -> Expression:
        """``any_match(values, e -> predicate(e))``: Trino rejects a correlated subquery over ``UNNEST``."""
        matched = anon("any_match", non_null_elements(values), element_lambda(predicate, alias=alias))
        return exp.Coalesce(this=matched, expressions=[exp.false()])

    def list_overlaps(self, values: Expression, other: Expression) -> Expression:
        return anon("ARRAYS_OVERLAP", non_null_elements(values), non_null_elements(other))

    def list_contains_all(self, values: Expression, other: Expression) -> Expression:
        missing = anon("ARRAY_EXCEPT", non_null_elements(other), values)
        return exp.EQ(this=anon("CARDINALITY", missing), expression=lit(0))

    def build_collect(self, value: Expression, element: Optional[DataType]) -> Expression:
        kept = exp.Filter(this=exp.ArrayAgg(this=exp.Distinct(expressions=[value.copy()])),
                          expression=exp.Where(this=is_not_null(value)))
        return exp.Coalesce(this=anon("ARRAY_SORT", kept), expressions=[self.empty_list()])

    def build_array_agg(
        self, value: Expression, element: Optional[DataType], *, distinct: bool, order: Sequence[ArrayAggOrder],
        mask: Optional[Expression],
    ) -> Expression:
        return self.native_array_agg(value, distinct=distinct, order=order, mask=mask)

    _EXTRACT_FIELDS: ClassVar[dict[DatePart, str]] = {
        **SqlDialect._EXTRACT_FIELDS,
        DatePart.ISO_YEAR: "YEAR_OF_WEEK", DatePart.DAY_OF_WEEK: "DAY_OF_WEEK",
        DatePart.DAY_OF_YEAR: "DAY_OF_YEAR",
    }

    def build_trunc(self, value: Expression, digits: Expression, *, integer: bool) -> Expression:
        """``TRUNCATE(x, d)`` takes only a DECIMAL."""
        return self.rounded_trunc(value, digits, integer=integer)

    def epoch_part(self, expr: Expression) -> Expression:
        """Milliseconds from the epoch's wall clock to ``expr``'s, in seconds."""
        epoch = exp.Cast(this=exp.Literal.string("1970-01-01 00:00:00"), to=exp.DataType.build("TIMESTAMP"))
        gap = exp.Anonymous(this="DATE_DIFF", expressions=[exp.Literal.string("millisecond"), epoch, expr])
        return exp.Div(this=gap, expression=exp.Literal.number("1000.0"))

    def millisecond_part(self, expr: Expression) -> Expression:
        """``EXTRACT`` has no sub-second field; ``MILLISECOND`` truncates."""
        return exp.Cast(this=anon("MILLISECOND", expr), to=exp.DataType.build("INT"))

    def _interval(self, amount: int, unit: exp.Var) -> exp.Interval:
        """The count is a quoted string: ``INTERVAL '1' DAY``."""
        return exp.Interval(this=exp.Literal.string(str(amount)), unit=unit)

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """A DATE takes no sub-day interval, so it moves as a TIMESTAMP."""
        if operand is DataType.DATE and unit in SUB_DAY_GRANULARITIES:
            expr, operand = self.promote_to_timestamp(expr), DataType.DATETIME
        return super().build_date_add(expr=expr, count=count, unit=unit, operand=operand)

    def _day_gap(self, *, start: Expression, end: Expression) -> Expression:
        return exp.DateDiff(
            this=exp.Cast(this=end, to=exp.DataType.build("DATE")),
            expression=exp.Cast(this=start, to=exp.DataType.build("DATE")),
            unit=exp.var("DAY"),
        )

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        return exp.DateDiff(this=end, expression=start, unit=exp.var("SECOND"))

    def _exact_div(self, value: Expression, divisor: int) -> Expression:
        return self.natural_div(exp.Paren(this=value), divisor=exp.Literal.number(divisor))

    def natural_div(self, value: Expression, *, divisor: Expression) -> Expression:
        """Integer ``/`` truncates; sqlglot's ``IntDiv`` would round through DOUBLE."""
        return exp.Div(this=value, expression=divisor, typed=True)

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        """``UNNEST(SEQUENCE(..))``; past ``SEQUENCE``'s entry cap, a filtered product of base-cap digits."""
        if size <= _SEQUENCE_MAX:
            return exp.select(exp.column("i")).from_(_unnest_sequence(size=size, name="_seq"))
        places = [1]
        while places[-1] * _SEQUENCE_MAX < size:
            places.append(places[-1] * _SEQUENCE_MAX)
        places.reverse()  # most significant digit first
        names = ["_hi", *(f"_d{j}" for j in range(len(places) - 2, 0, -1)), "_lo"]

        def value() -> Expression:
            total: Expression = exp.Mul(this=exp.column("i", table="_hi"), expression=exp.Literal.number(places[0]))
            for name, place in zip(names[1:], places[1:]):
                digit = exp.column("i", table=name)
                total = exp.Add(
                    this=total, expression=exp.Mul(this=digit, expression=exp.Literal.number(place)) if place > 1 else digit,
                )
            return total

        select = exp.select(value().as_("i")).from_(_unnest_sequence(size=-(-size // places[0]), name="_hi"))
        for name in names[1:]:
            select = select.join(_unnest_sequence(size=_SEQUENCE_MAX, name=name), join_type="cross")
        return select.where(exp.LT(this=value(), expression=exp.Literal.number(size)))


_FRACTION = re.compile(r":\d\d\.(\d+)$")


def _fraction_precision(cast: exp.Cast) -> None:
    """In place: a string literal cast to ``TIMESTAMP`` at least as precise as its fraction, bare at 0."""
    value, to = cast.this, cast.to
    if not (isinstance(value, exp.Literal) and value.is_string and to.this is exp.DataType.Type.TIMESTAMP):
        return
    fraction = _FRACTION.search(value.this.strip())
    written = int(to.expressions[0].name) if to.expressions else 0
    precision = max(written, len(fraction[1]) if fraction else 0)
    cast.set("to", exp.DataType.build(f"TIMESTAMP({precision})" if precision else "TIMESTAMP", dialect="trino"))


class TrinoDialect(PrestoFamilyDialect):
    builder_pins: ClassVar[dict[str, BuilderPin]] = {"DATE_TRUNC": type_preserving_trunc()}
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {exp.IntDiv: integer_division(cast_rounds=True)}
    greatest_date_sql: ClassVar[str] = "DATE '5881580-07-11'"
    greatest_timestamp_sql: ClassVar[str] = "TIMESTAMP '294247-01-10 04:00:54.775807'"
    enforces_unique_keys: ClassVar[bool] = False
    set_all_native: ClassVar[bool] = True
    sqlglot_name: str = "trino"
    number_cast_rounds: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"trino"})
    tier1: ClassVar[bool] = True
    sa_backend_names: frozenset[str] = frozenset({"trino"})
    url_scheme: str | None = "trino"
    install_extra: str | None = "trino"
    database_name: ClassVar[str] = "Trino"
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    time_of_day_parts: ClassVar[bool] = True
    # A bare ``TIME`` is ``TIME(3)`` here.
    time_of_day_precision: ClassVar[Optional[int]] = 6

    def rewrite_statement(self, statement: Expression) -> Expression:
        """Each timestamp literal at the precision of its fraction: a bare ``TIMESTAMP`` keeps milliseconds."""
        rewritten = super().rewrite_statement(statement)
        for node in rewritten.find_all(exp.Cast):
            _fraction_precision(node)
        return rewritten

    def current_catalog_sql(self) -> str | None:
        return "SELECT current_catalog"

    def epoch_part(self, expr: Expression) -> Expression:
        """``to_unixtime`` of the wall clock read as UTC: microseconds kept (``date_diff`` stops at milliseconds)."""
        wall = exp.Cast(this=expr, to=exp.DataType.build("TIMESTAMP(6)", dialect="trino"))
        return anon("to_unixtime", exp.Anonymous(this="with_timezone", expressions=[wall, exp.Literal.string("UTC")]))

    def build_time_text(self, value: Expression) -> Expression:
        return trimmed_fraction(as_text(exp.Cast(this=value, to=self.time_of_day_type())))

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``CAST(with_timezone(v, S) AT TIME ZONE Q AS TIMESTAMP(6))``; an instant: ``CAST(v AT TIME ZONE Q AS
        TIMESTAMP(6))``; microseconds kept (a bare ``TIMESTAMP`` rounds to milliseconds)."""
        instant = value if source is None else exp.Anonymous(this="with_timezone", expressions=[value, zone_name(source)])
        return exp.Cast(this=exp.AtTimeZone(this=instant, zone=zone_name(target)),
                        to=exp.DataType.build("TIMESTAMP(6)", dialect="trino"))

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Cast(this=exp.Literal.string(f"{iso_text(value)}+00:00"),
                        to=exp.DataType.build("TIMESTAMP(6) WITH TIME ZONE", dialect="trino"))

    def set_connection_timeout(self, dbapi_connection: Any, timeout_seconds: int) -> object:
        """``query_max_run_time`` as a client-session property: sent with the next statement only."""
        properties = dbapi_connection._client_session.properties
        prior = properties.get(_TIMEOUT_PROPERTY, _ABSENT)
        properties[_TIMEOUT_PROPERTY] = f"{timeout_seconds}s"
        return prior

    def restore_connection_timeout(self, dbapi_connection: Any, prior: object) -> None:
        properties = dbapi_connection._client_session.properties
        if prior is _ABSENT:
            properties.pop(_TIMEOUT_PROPERTY, None)
        else:
            properties[_TIMEOUT_PROPERTY] = prior

    def build_engine(
        self,
        datasource: DatasourceConfig,
        *,
        connection_string: str,
    ) -> sa.Engine | None:
        """HTTPS when the URL carries credentials; ``?http_scheme=`` overrides."""
        url = make_url(connection_string)
        scheme = url.query.get(_HTTP_SCHEME)
        if scheme is None:
            if not _carries_credentials(url):
                return None
            scheme = "https"
        elif scheme not in _HTTP_SCHEMES:
            raise SlayerError(
                f"Datasource '{datasource.name}': http_scheme must be 'http' or 'https', got {scheme!r}."
            )
        url = url.difference_update_query([_HTTP_SCHEME])
        return sa.create_engine(url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource, connect_args={_HTTP_SCHEME: scheme},
        ))
