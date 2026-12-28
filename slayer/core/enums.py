"""Core enums for SLayer."""

import datetime
import re
from enum import Enum, EnumType
from typing import Any, Literal, Optional, TypeVar


class StrEnum(str, Enum):
    def __str__(self) -> str:
        return self.value


class TypeKind(StrEnum):
    """The engine's type kinds, reached only through ``DataType.kind``; values match sqlglot's type names.

    ``UNKNOWN`` is opaque (no database equality): stored and displayed, never grouped, aggregated or cast.
    """

    TEXT = "TEXT"
    INT = "INT"
    DECIMAL = "DECIMAL"
    DOUBLE = "DOUBLE"
    BOOLEAN = "BOOLEAN"
    DATE = "DATE"
    TIMESTAMP = "TIMESTAMP"
    TIME = "TIME"
    UNKNOWN = "UNKNOWN"
    ARRAY = "ARRAY"


#: The pre-2.0 member names of the four renamed ``DataType`` values; resolved on lookup, never members.
_PRE_2_0_DATATYPE_NAMES = {"INT": "INTEGER", "DOUBLE": "FLOAT", "TEXT": "STRING", "TIMESTAMP": "DATETIME"}


class _DataTypeType(EnumType):
    def __getattr__(cls, name: str) -> Any:
        new = _PRE_2_0_DATATYPE_NAMES.get(name)
        if new is None:
            raise AttributeError(f"type object {cls.__name__!r} has no attribute {name!r}")
        from slayer.core import vocabulary  # noqa: PLC0415  # ALLOW(import-not-top): circular — vocabulary imports enums
        vocabulary.deprecated_spelling(f"DataType.{name}", f"DataType.{new}")
        return cls[new]


class DataType(StrEnum, metaclass=_DataTypeType):
    # No docstring on purpose — it would ship to agents in the MCP query schema.
    # Ossie's datatype names plus Array (a list); the engine reads each through ``kind``.

    STRING = "String"
    INTEGER = "Integer"
    DECIMAL = "Decimal"
    FLOAT = "Float"
    BOOLEAN = "Boolean"
    DATE = "Date"
    TIME = "Time"
    DATETIME = "DateTime"
    DATETIME_TZ = "DateTimeTz"
    OPAQUE = "Opaque"
    ARRAY = "Array"

    @property
    def kind(self) -> TypeKind:
        """The engine kind this value behaves as."""
        return _KINDS[self]

    @property
    def is_opaque(self) -> bool:
        """True when SLayer can store/display the field but not operate on it."""
        return _KINDS[self] is TypeKind.UNKNOWN

    @property
    def is_list(self) -> bool:
        return self is DataType.ARRAY

    @property
    def is_numeric(self) -> bool:
        return _KINDS[self] in (TypeKind.INT, TypeKind.DECIMAL, TypeKind.DOUBLE)

    @property
    def is_temporal(self) -> bool:
        return _KINDS[self] in (TypeKind.DATE, TypeKind.TIMESTAMP)

    @property
    def is_time_of_day(self) -> bool:
        """A clock time with no date: ordered, never a time axis."""
        return _KINDS[self] is TypeKind.TIME


#: Each logical type as Mode B casts to it.
CAST_TYPES: dict[DataType, str] = {
    DataType.STRING: "VARCHAR", DataType.INTEGER: "INTEGER", DataType.DECIMAL: "DECIMAL", DataType.FLOAT: "DOUBLE",
    DataType.BOOLEAN: "BOOLEAN", DataType.DATE: "DATE", DataType.TIME: "TIME", DataType.DATETIME: "TIMESTAMP",
    DataType.DATETIME_TZ: "TIMESTAMPTZ",
}


#: The one wire → kind table.
_KINDS: dict[DataType, TypeKind] = {
    DataType.STRING: TypeKind.TEXT, DataType.INTEGER: TypeKind.INT, DataType.DECIMAL: TypeKind.DECIMAL,
    DataType.FLOAT: TypeKind.DOUBLE, DataType.BOOLEAN: TypeKind.BOOLEAN, DataType.DATE: TypeKind.DATE,
    DataType.TIME: TypeKind.TIME, DataType.DATETIME: TypeKind.TIMESTAMP, DataType.DATETIME_TZ: TypeKind.TIMESTAMP,
    DataType.OPAQUE: TypeKind.UNKNOWN, DataType.ARRAY: TypeKind.ARRAY,
}

#: The values of each engine kind.
NUMERIC_DATATYPES: frozenset[DataType] = frozenset(t for t in DataType if t.is_numeric)
TEMPORAL_DATATYPES: frozenset[DataType] = frozenset(t for t in DataType if t.is_temporal)
#: The types whose fields have the time role by Ossie's default.
TIME_ROLE_DATATYPES: frozenset[DataType] = TEMPORAL_DATATYPES | {DataType.TIME}


def canonical_datatype(datatype: DataType) -> DataType:
    """The value SLayer itself produces for ``datatype``'s kind (``DateTimeTz`` → ``DateTime``)."""
    return _CANONICAL[_KINDS[datatype]]


_CANONICAL: dict[TypeKind, DataType] = {
    TypeKind.TEXT: DataType.STRING, TypeKind.INT: DataType.INTEGER, TypeKind.DECIMAL: DataType.DECIMAL,
    TypeKind.DOUBLE: DataType.FLOAT,
    TypeKind.BOOLEAN: DataType.BOOLEAN, TypeKind.DATE: DataType.DATE, TypeKind.TIMESTAMP: DataType.DATETIME,
    TypeKind.TIME: DataType.TIME, TypeKind.UNKNOWN: DataType.OPAQUE, TypeKind.ARRAY: DataType.ARRAY,
}


def kind_of(datatype: Optional[DataType]) -> Optional[TypeKind]:
    """``datatype``'s engine kind, ``None`` for none."""
    return None if datatype is None else _KINDS[datatype]


#: The types a list's elements may have (``Opaque``: opaque elements).
ELEMENT_TYPES: frozenset[DataType] = frozenset(t for t in DataType if t is not DataType.ARRAY)


def type_display(data_type: Optional[DataType], element_type: Optional[DataType] = None) -> str:
    """``Array<String>`` for a list, else the type's value (``?`` when unknown)."""
    if data_type is None:
        return "?"
    if data_type is DataType.ARRAY:
        return f"Array<{element_type.value if element_type is not None else DataType.OPAQUE.value}>"
    return data_type.value


_EXACT_NUMERIC = re.compile(r"^\s*(DECIMAL|NUMERIC|NUMBER|DEC|MONEY|SMALLMONEY|BIGNUMERIC|BIGDECIMAL)\b", re.I)
_WITH_TZ = re.compile(r"WITH\s+(LOCAL\s+)?TIME\s+ZONE|TIMESTAMPTZ|TIMESTAMP_TZ|TIMESTAMP_LTZ|DATETIMEOFFSET", re.I)
_WITHOUT_TZ = re.compile(r"WITHOUT\s+TIME\s+ZONE", re.I)


def finer_datatype(datatype: DataType, db_type: Optional[str]) -> DataType:
    """``datatype`` narrowed by the database type: ``Float`` → ``Decimal`` for an exact numeric, ``DateTime`` →
    ``DateTimeTz`` for a zoned timestamp."""
    text = db_type or ""
    if datatype is DataType.FLOAT and _EXACT_NUMERIC.match(text):
        return DataType.DECIMAL
    if datatype is DataType.DATETIME and _WITH_TZ.search(text) and not _WITHOUT_TZ.search(text):
        return DataType.DATETIME_TZ
    return datatype


#: Pre-2.0 datatype values (and their lowercase legacy spellings); ``None``: a pseudo-type, dropped.
PRE_2_0_DATATYPES: dict[str, DataType | None] = {
    "TEXT": DataType.STRING, "INT": DataType.INTEGER, "DOUBLE": DataType.FLOAT, "BOOLEAN": DataType.BOOLEAN,
    "DATE": DataType.DATE, "TIMESTAMP": DataType.DATETIME, "UNKNOWN": DataType.OPAQUE, "ARRAY": DataType.ARRAY,
    "string": DataType.STRING, "number": DataType.FLOAT, "integer": DataType.INTEGER, "time": DataType.DATETIME,
    "date": DataType.DATE, "boolean": DataType.BOOLEAN, "unknown": DataType.OPAQUE,
    # Aggregation pseudo-types, dropped in v5 because they were unused.
    "count": None, "count_distinct": None, "sum": None, "avg": None, "min": None, "max": None, "last": None,
}


def stored_datatype(value: Any) -> DataType | None:
    """A stored datatype ``value`` in either vocabulary (a pre-2.0 one unsplit), ``None`` when it names none."""
    if not isinstance(value, str):
        return None
    if value in _WIRE_VALUES:
        return DataType(value)
    return PRE_2_0_DATATYPES.get(value)


_WIRE_VALUES = frozenset(t.value for t in DataType)


def pre_2_0_datatype(value: str, *, db_type: Optional[str] = None) -> DataType | None:
    """A pre-2.0 datatype ``value`` as its Ossie value, split by ``db_type``; ``None`` for a pseudo-type."""
    mapped = PRE_2_0_DATATYPES[value]
    return None if mapped is None else finer_datatype(mapped, db_type)



_CONFORMANCE_REMOVED = ("{} was removed: use Conformance.OSSIE ('ossie'), which runs a native query under Ossie "
                        "Layer 3 and a SLayer SQL statement under Layer 2")
_REMOVED_CONFORMANCE_MEMBERS = {"OSSIE_L3": "ossie-l3", "OSSIE_L2": "ossie-l2"}


class _ConformanceType(EnumType):
    def __getattr__(cls, name: str) -> Any:
        if name in _REMOVED_CONFORMANCE_MEMBERS:
            raise AttributeError(_CONFORMANCE_REMOVED.format(f"Conformance.{name}"))
        raise AttributeError(f"type object {cls.__name__!r} has no attribute {name!r}")


class Conformance(StrEnum, metaclass=_ConformanceType):
    """The rules a query or statement runs under: SLayer's own language, or strict Ossie (Layer 3 for a native query,
    Layer 2 for a SLayer SQL statement)."""

    SLAYER = "slayer"
    OSSIE = "ossie"

    @classmethod
    def _missing_(cls, value: object) -> None:
        if isinstance(value, str) and value.lower() in _REMOVED_CONFORMANCE_MEMBERS.values():
            raise ValueError(_CONFORMANCE_REMOVED.format(f"Conformance({value!r})"))
        return None


class ResultBinding(StrEnum):
    """How a strict Ossie Layer 3 result names its columns: by whole reference (``json``) or as SQL does (``sql``)."""

    JSON = "json"
    SQL = "sql"


class McpFlavor(StrEnum):
    """The query language an MCP server advertises."""

    JSON = "json"
    SQL = "sql"


class McpToolset(StrEnum):
    """The tools an MCP server lists."""

    ALL = "all"
    QUERY = "query"


_Choice = TypeVar("_Choice", bound=StrEnum)


def strict_choice(enum_cls: type[_Choice], value: object, *, name: str) -> _Choice:
    """``value`` as a member of ``enum_cls``; anything else is refused listing the members."""
    try:
        return enum_cls(value)
    except ValueError:
        raise ValueError(f"unknown {name} {value!r}; use one of: "
                         f"{', '.join(m.value for m in enum_cls)}") from None


class TimeGranularity(StrEnum):
    SECOND = "second"
    MINUTE = "minute"
    HOUR = "hour"
    DAY = "day"
    WEEK = "week"
    # Sunday-anchored week (Metabase convention); WEEK is Monday-anchored ISO-8601.
    WEEK_SUNDAY = "week_sunday"
    MONTH = "month"
    QUARTER = "quarter"
    YEAR = "year"

    def period_start(self, date: datetime.date) -> datetime.date:
        if self in (TimeGranularity.SECOND, TimeGranularity.MINUTE, TimeGranularity.HOUR):
            return date
        if self == TimeGranularity.DAY:
            return date
        elif self == TimeGranularity.WEEK:
            return date - datetime.timedelta(days=date.weekday())
        elif self == TimeGranularity.WEEK_SUNDAY:
            # Round back to the Sunday at or before ``date``. weekday(): Mon=0..
            # Sun=6, so (weekday + 1) % 7 is the number of days since Sunday.
            return date - datetime.timedelta(days=(date.weekday() + 1) % 7)
        elif self == TimeGranularity.MONTH:
            return date.replace(day=1)
        elif self == TimeGranularity.QUARTER:
            quarter_month = ((date.month - 1) // 3) * 3 + 1
            return date.replace(month=quarter_month, day=1)
        elif self == TimeGranularity.YEAR:
            return date.replace(month=1, day=1)
        raise ValueError(f"Unexpected granularity: {self}")

    def period_end(self, date: datetime.date) -> datetime.date:
        if self in (TimeGranularity.SECOND, TimeGranularity.MINUTE, TimeGranularity.HOUR):
            return date
        if self == TimeGranularity.DAY:
            return date
        elif self == TimeGranularity.WEEK:
            return date + datetime.timedelta(days=6 - date.weekday())
        elif self == TimeGranularity.WEEK_SUNDAY:
            # Advance to the Saturday at or after ``date`` (last day of the
            # Sunday-anchored week). weekday(): Mon=0..Sun=6, Saturday=5.
            return date + datetime.timedelta(days=(5 - date.weekday()) % 7)
        elif self == TimeGranularity.MONTH:
            if date.month == 12:
                return date.replace(year=date.year + 1, month=1, day=1) - datetime.timedelta(days=1)
            else:
                return date.replace(month=date.month + 1, day=1) - datetime.timedelta(days=1)
        elif self == TimeGranularity.QUARTER:
            quarter_end_month = ((date.month - 1) // 3) * 3 + 3
            if quarter_end_month == 12:
                return datetime.date(date.year, 12, 31)
            else:
                return datetime.date(date.year, quarter_end_month + 1, 1) - datetime.timedelta(days=1)
        elif self == TimeGranularity.YEAR:
            return date.replace(month=12, day=31)
        raise ValueError(f"Unexpected granularity: {self}")

    def nests_into(self, other: "TimeGranularity") -> bool:
        """True iff every ``other`` boundary is a boundary of this bucket."""
        return boundaries_nest(
            fine=(self, 1, natural_origin(self)), coarse=(other, 1, natural_origin(other)),
        )


GRANULARITY_NAMES: frozenset[str] = frozenset(g.value for g in TimeGranularity)


class DatePart(StrEnum):
    """A ``date_part`` extraction; ``week``/``iso_year``/``day_of_week`` follow ISO-8601 (Mon=1…Sun=7), ``dow`` Postgres
    (Sun=0…Sat=6), ``epoch`` the seconds since 1970-01-01 of the wall clock."""

    YEAR = "year"
    ISO_YEAR = "iso_year"
    QUARTER = "quarter"
    MONTH = "month"
    WEEK = "week"
    DAY = "day"
    DAY_OF_WEEK = "day_of_week"
    DOW = "dow"
    DAY_OF_YEAR = "day_of_year"
    HOUR = "hour"
    MINUTE = "minute"
    SECOND = "second"
    MILLISECOND = "millisecond"
    EPOCH = "epoch"


# Lowercased spellings meaning one ``date_part`` part, as ``<alias>(x)`` and as a part word.
DATE_PART_ALIASES: dict[str, DatePart] = {
    "year": DatePart.YEAR, "quarter": DatePart.QUARTER, "month": DatePart.MONTH, "week": DatePart.WEEK,
    "day": DatePart.DAY, "hour": DatePart.HOUR, "minute": DatePart.MINUTE, "second": DatePart.SECOND,
    "isodow": DatePart.DAY_OF_WEEK, "day_of_week": DatePart.DAY_OF_WEEK,
    "doy": DatePart.DAY_OF_YEAR, "dayofyear": DatePart.DAY_OF_YEAR, "day_of_year": DatePart.DAY_OF_YEAR,
    "isoyear": DatePart.ISO_YEAR, "iso_year": DatePart.ISO_YEAR,
    "isoweek": DatePart.WEEK, "iso_week": DatePart.WEEK, "weekofyear": DatePart.WEEK,
    "dayofmonth": DatePart.DAY, "day_of_month": DatePart.DAY,
}
# Weekday names whose numbering differs across databases.
AMBIGUOUS_WEEKDAY_NAMES: frozenset[str] = frozenset({"weekday"})
# Part calls a custom aggregation of the same name shadows (so unreserved): ``dow(x)`` is ``date_part('dow', x)``.
SHADOWABLE_PART_CALLS: dict[str, DatePart] = {"dow": DatePart.DOW}
# Part words with no function form (Ossie's ``EXTRACT(DAYOFWEEK FROM x)``); a call of one is refused.
PART_ONLY_WORDS: dict[str, DatePart] = {"dayofweek": DatePart.DAY_OF_WEEK, "millisecond": DatePart.MILLISECOND}
# Weekday words refused as functions, each naming both numberings.
WEEKDAY_CALLS: frozenset[str] = AMBIGUOUS_WEEKDAY_NAMES | {"dayofweek"}
# Date spellings a custom aggregation or granularity may not take (lowercased).
RESERVED_DATE_SYNTAX_NAMES: frozenset[str] = frozenset({*DATE_PART_ALIASES, "extract"})
#: Ossie's measure evaluation function.
AGG_FUNCTION = "agg"
# Function names Ossie reserves (``AGG`` evaluates a metric, ``METRIC`` defines one); a field or metric may take one.
RESERVED_NAMES: frozenset[str] = frozenset({AGG_FUNCTION, "metric"})


def ambiguous_weekday_message(name: str) -> str:
    extract = "EXTRACT(DAYOFWEEK FROM x) or " if name.lower() == "dayofweek" else ""
    return (
        f"{name!r} has conflicting weekday numberings across databases; write "
        f"{extract}date_part('day_of_week', x) (ISO, Monday = 1 … Sunday = 7) or "
        f"date_part('dow', x) (Sunday = 0 … Saturday = 6)."
    )


def part_call_hint(name: str) -> Optional[str]:
    """Why a call of ``name`` is refused when it names a weekday or a part word rather than a function."""
    low = name.lower()
    if low in WEEKDAY_CALLS:
        return ambiguous_weekday_message(name)
    if low in PART_ONLY_WORDS:
        return (f"{name!r} is a date part, not a function; write EXTRACT({low.upper()} FROM x) or "
                f"date_part('{PART_ONLY_WORDS[low].value}', x).")
    return None


SUB_DAY_GRANULARITIES: frozenset[TimeGranularity] = frozenset({
    TimeGranularity.SECOND, TimeGranularity.MINUTE, TimeGranularity.HOUR,
})


_EPOCH = datetime.datetime(2000, 1, 1)
_NATURAL_ORIGINS: dict[TimeGranularity, datetime.datetime] = {
    TimeGranularity.WEEK: datetime.datetime(2000, 1, 3),         # a Monday
    TimeGranularity.WEEK_SUNDAY: datetime.datetime(2000, 1, 2),  # a Sunday
}
UNIT_SECONDS: dict[TimeGranularity, int] = {
    TimeGranularity.SECOND: 1, TimeGranularity.MINUTE: 60, TimeGranularity.HOUR: 3600,
    TimeGranularity.DAY: 86400, TimeGranularity.WEEK: 604800, TimeGranularity.WEEK_SUNDAY: 604800,
}
UNIT_MONTHS: dict[TimeGranularity, int] = {
    TimeGranularity.MONTH: 1, TimeGranularity.QUARTER: 3, TimeGranularity.YEAR: 12,
}

# (base, multiple, origin): boundaries at origin + k × multiple × base.
GranularityParts = tuple[TimeGranularity, int, datetime.datetime]


def natural_origin(unit: TimeGranularity) -> datetime.datetime:
    """A boundary of ``unit``'s natural alignment."""
    return _NATURAL_ORIGINS.get(unit, _EPOCH)


def boundaries_nest(*, fine: GranularityParts, coarse: GranularityParts) -> bool:
    """Every ``coarse`` boundary is a ``fine`` boundary, decided arithmetically."""
    b1, m1, o1 = fine
    b2, m2, o2 = coarse
    if b1 in UNIT_MONTHS and b2 in UNIT_MONTHS:
        l1, l2 = UNIT_MONTHS[b1] * m1, UNIT_MONTHS[b2] * m2
        months = (o2.year * 12 + o2.month) - (o1.year * 12 + o1.month)
        same_day = (o1.day, o1.time()) == (o2.day, o2.time())
        return l2 % l1 == 0 and same_day and months % l1 == 0
    if b1 not in UNIT_SECONDS:
        return False
    l1 = UNIT_SECONDS[b1] * m1
    offset = int((o2 - o1).total_seconds())
    if b2 in UNIT_SECONDS:
        return (UNIT_SECONDS[b2] * m2) % l1 == 0 and offset % l1 == 0
    return UNIT_SECONDS[TimeGranularity.DAY] % l1 == 0 and offset % l1 == 0


class OrderDirection(StrEnum):
    ASC = "asc"
    DESC = "desc"


class JoinType(StrEnum):
    LEFT = "left"
    INNER = "inner"


class RelationshipCardinality(StrEnum):
    """Arity of a relationship, read source->target ("many orders -> one customer").

    Descriptive metadata, orthogonal to ``JoinType`` — it does not change the
    emitted join.
    """
    ONE_TO_ONE = "one_to_one"
    ONE_TO_MANY = "one_to_many"
    MANY_TO_ONE = "many_to_one"
    MANY_TO_MANY = "many_to_many"


def invert_cardinality(
    cardinality: "RelationshipCardinality | None",
) -> "RelationshipCardinality | None":
    """Cardinality of the reverse edge; one_to_one / many_to_many / None are
    self-inverse.
    """
    if cardinality is RelationshipCardinality.MANY_TO_ONE:
        return RelationshipCardinality.ONE_TO_MANY
    if cardinality is RelationshipCardinality.ONE_TO_MANY:
        return RelationshipCardinality.MANY_TO_ONE
    return cardinality


#: An Ossie relationship's ``cardinality`` values; absent reads as ``ManyToOne``.
OssieCardinality = Literal["ManyToOne", "OneToMany", "OneToOne"]
_FROM_OSSIE: dict[str, RelationshipCardinality] = {
    "ManyToOne": RelationshipCardinality.MANY_TO_ONE, "OneToMany": RelationshipCardinality.ONE_TO_MANY,
    "OneToOne": RelationshipCardinality.ONE_TO_ONE,
}


def from_ossie_cardinality(value: str | None) -> RelationshipCardinality:
    """The native cardinality an Ossie ``cardinality`` (absent: ``ManyToOne``) reads as."""
    return _FROM_OSSIE[value or "ManyToOne"]


def to_ossie_cardinality(cardinality: "RelationshipCardinality | None") -> str | None:
    """The Ossie ``cardinality`` of a native one; ``None`` when Ossie cannot express it (many-to-many, unset)."""
    return next((k for k, v in _FROM_OSSIE.items() if v is cardinality), None)


# The kind of database object a ``sql_table``-mode dataset points at. A plain
# ``Literal`` (not ``StrEnum``) so the values persist as bare strings in
# YAML/SQLite without an enum-serialisation round-trip.
ObjectKind = Literal["table", "view", "materialized_view"]

#: Ossie ``extended_metadata`` vocabularies: presentation hints that never change a query result.
DefaultAggregation = Literal["sum", "avg", "min", "max", "count", "count_distinct", "median", "stddev", "variance",
                             "none"]
DefaultTimeGranularity = Literal["day", "week", "month", "quarter", "year", "auto"]
DesiredDirection = Literal["higher_is_better", "lower_is_better", "neutral"]


# ---------------------------------------------------------------------------
# Aggregation constants
# ---------------------------------------------------------------------------

# Built-in aggregation names (always available without dataset-level definition).
BUILTIN_AGGREGATIONS: frozenset[str] = frozenset({
    "sum", "avg", "min", "max",
    "count", "count_distinct", "count_distinct_approx",
    "sum_distinct", "avg_distinct",
    "first", "last",
    "weighted_avg",
    "median", "percentile", "percentile_disc", "percentile_approx",
    "stddev_samp", "stddev_pop",
    "var_samp", "var_pop",
    "corr", "covar_samp", "covar_pop",
    "collect", "array_agg",
})

# One sentence per built-in aggregation, for surfaces that describe them.
BUILTIN_AGGREGATION_DESCRIPTIONS: dict[str, str] = {
    "sum": "The sum of the values.",
    "avg": "The average of the values.",
    "min": "The smallest value.",
    "max": "The largest value.",
    "count": "The number of non-null values; count(<dataset>.*) counts rows.",
    "count_distinct": "The number of distinct non-null values.",
    "count_distinct_approx": "The approximate number of distinct non-null values.",
    "sum_distinct": "The sum of the distinct values.",
    "avg_distinct": "The average of the distinct values.",
    "first": "The value in the earliest row, by the time dimension.",
    "last": "The value in the latest row, by the time dimension.",
    "weighted_avg": "The average of the values, weighted by the parameter weight.",
    "median": "The median of the values.",
    "percentile": "The continuous percentile of the values at the fraction p.",
    "percentile_disc": "The observed value at the percentile p.",
    "percentile_approx": "The approximate percentile of the values at the fraction p.",
    "stddev_samp": "The sample standard deviation of the values.",
    "stddev_pop": "The population standard deviation of the values.",
    "var_samp": "The sample variance of the values.",
    "var_pop": "The population variance of the values.",
    "corr": "The correlation of the values with the field other.",
    "covar_samp": "The sample covariance of the values with the field other.",
    "covar_pop": "The population covariance of the values with the field other.",
    "collect": "The distinct values in each group, sorted, as a list; needs a database with native lists.",
    "array_agg": "SQL's ARRAY_AGG: every value in each group as a list, NULLs kept; NULL over no rows.",
}

# Aggregations whose result is a list of their input's type.
LIST_AGGREGATIONS: frozenset[str] = frozenset({"collect", "array_agg"})
# List aggregations whose value over no rows is the empty list (any other is NULL).
EMPTY_LIST_AGGREGATIONS: frozenset[str] = frozenset({"collect"})

# Named once so classifier, planner and renderer agree.
RANKED_AGGREGATIONS = ("first", "last")

# Transforms that require a time dimension for ORDER BY
TIME_TRANSFORMS = {
    "cumsum",
    "change",
    "change_pct",
    "time_shift",
    "lag",
    "lead",
    "consecutive_periods",
}

# Transforms that don't need time ordering
TIMELESS_TRANSFORMS = {"rank", "percent_rank", "dense_rank", "ntile"}

ALL_TRANSFORMS = TIME_TRANSFORMS | TIMELESS_TRANSFORMS

# Default partition is the whole result set, not the group-by dimensions;
# ``partition_by=`` opts into per-partition ranking.
RANK_FAMILY_TRANSFORMS = {"rank", "percent_rank", "dense_rank", "ntile"}

# ``classify_aggregation`` buckets each aggregation by result-vs-source relation;
# slot type and display format both read the bucket, so the axes cannot drift.

# Result is always an integer count, independent of the source field.
INTEGER_AGGREGATIONS: frozenset[str] = frozenset({
    "count", "count_distinct", "count_distinct_approx",
})


def builtin_empty_value(aggregation: str) -> Optional[int]:
    """A built-in aggregation's value over no rows: 0 for the count family, else NULL."""
    return 0 if aggregation in INTEGER_AGGREGATIONS else None
# Result is a float in the SAME units as the source (display format inherited).
FLOAT_SOURCE_UNIT_AGGREGATIONS: frozenset[str] = frozenset({
    "avg", "avg_distinct", "weighted_avg", "median", "percentile", "percentile_approx",
    "stddev_samp", "stddev_pop",
})
# Result is a float in different units (dimensionless / squared / product), so it
# carries a plain FLOAT format, not the source's units.
FLOAT_PLAIN_AGGREGATIONS: frozenset[str] = frozenset({
    "corr", "var_samp", "var_pop", "covar_samp", "covar_pop",
})
# Result preserves the source field's type AND format.
PRESERVING_AGGREGATIONS: frozenset[str] = frozenset({
    "sum", "sum_distinct", "min", "max", "first", "last", "percentile_disc",
})
# Sums: a boolean input gives an integer count.
SUM_AGGREGATIONS: frozenset[str] = frozenset({"sum", "sum_distinct"})
# Result is one of the input values, so it keeps the input's type (temporal, text or boolean).
OBSERVED_VALUE_AGGREGATIONS: frozenset[str] = frozenset({"min", "max", "first", "last", "percentile_disc"})


class AggregationValueClass(StrEnum):
    """How an aggregation's result relates to its source field, for slot-type
    and display-format inference."""

    COUNT = "count"                            # INT type, INTEGER format
    PRESERVING = "preserving"                  # source type & format
    FLOAT_SOURCE_UNITS = "float_source_units"  # DOUBLE type, source format (else FLOAT)
    FLOAT_PLAIN = "float_plain"                # DOUBLE type, plain FLOAT format
    LIST = "list"                              # ARRAY of the source type, no format


def classify_aggregation(
    *, metric_name: Optional[str], aggregation: str, source_type: Optional[DataType],
) -> AggregationValueClass:
    """Bucket an aggregation for slot-type / display-format inference.

    ``measure_name == "*"`` (``count(*)``) and a boolean ``sum`` (a count of trues) are
    COUNT; custom/unknown aggregations fall through to PRESERVING (inherit source type & format).
    """
    if metric_name == "*":
        return AggregationValueClass.COUNT
    if aggregation in INTEGER_AGGREGATIONS:
        return AggregationValueClass.COUNT
    if aggregation in LIST_AGGREGATIONS:
        return AggregationValueClass.LIST
    if source_type is DataType.BOOLEAN and aggregation in SUM_AGGREGATIONS:
        return AggregationValueClass.COUNT
    if aggregation in FLOAT_SOURCE_UNIT_AGGREGATIONS:
        return AggregationValueClass.FLOAT_SOURCE_UNITS
    if aggregation in FLOAT_PLAIN_AGGREGATIONS:
        return AggregationValueClass.FLOAT_PLAIN
    return AggregationValueClass.PRESERVING

# Aliases agents routinely emit; ``stddev``/``var``/``variance`` map to the
# sample variants, matching Postgres defaults.
AGGREGATION_ALIASES: dict[str, str] = {
    "countd": "count_distinct",
    "countdistinct": "count_distinct",  # also matches "countDistinct" once lowercased
    # Approximate-distinct spellings agents / dbt-to-cube emit.
    "approx_count_distinct": "count_distinct_approx",
    "countdistinctapprox": "count_distinct_approx",  # matches "countDistinctApprox" lowercased
    "approx_percentile": "percentile_approx",
    "approx_quantile": "percentile_approx",  # DuckDB
    "stddev": "stddev_samp",
    "var": "var_samp",
    "variance": "var_samp",
}


#: A transform's positional parameters after its value, by keyword name; any other transform takes keywords only.
TRANSFORM_POSITIONAL_KWARGS: dict[str, tuple[str, ...]] = {
    "time_shift": ("periods", "granularity"),
    "lag": ("periods",),
    "lead": ("periods",),
}


#: The aggregations a repeated row cannot change; every other one, a custom one included, is duplicate-sensitive.
DUPLICATE_INSENSITIVE_AGGREGATIONS = frozenset({
    "min", "max", "count_distinct", "count_distinct_approx", "sum_distinct", "avg_distinct", "first", "last",
    "collect",
})


def duplicate_sensitive(name: str) -> bool:
    """Whether aggregation ``name`` can change when one of its rows is repeated."""
    return normalize_aggregation_name(name) not in DUPLICATE_INSENSITIVE_AGGREGATIONS


def normalize_aggregation_name(name: str) -> str:
    """Lowercase + alias-map to the canonical spelling; adopted only when the
    result is a builtin, else the original returns unchanged (custom names keep
    casing, unknown names still raise downstream)."""
    lowered = name.lower()
    candidate = AGGREGATION_ALIASES.get(lowered, lowered)
    return candidate if candidate in BUILTIN_AGGREGATIONS else name


# Built-in aggregation SQL expressions (for aggregations that use a template).
# {value} = metric's SQL expression; {param_name} = parameter values.
# Note: percentile is dialect-dependent (no single template works on
# SQLite/ClickHouse/MySQL) and lives in render_aggregate instead.
BUILTIN_AGGREGATION_EXPRESSIONS: dict[str, str] = {
    # A NULL value's weight is skipped like the value; ``* 1.0`` keeps integer inputs from dividing as integers.
    "weighted_avg": "SUM({value} * {weight}) * 1.0 / NULLIF(SUM(CASE WHEN {value} IS NOT NULL THEN {weight} END), 0)",
}

# Built-in aggregations that require specific parameters.
# Percentile's required-param check lives in render_aggregate.
BUILTIN_AGGREGATION_REQUIRED_PARAMS: dict[str, list[str]] = {
    "weighted_avg": ["weight"],
    "corr": ["other"],
    "covar_samp": ["other"],
    "covar_pop": ["other"],
}

# Declared parameter order for built-in parametric aggregations: positional
# call values fold onto these names at binding (`percentile(x, 0.9)` ≡ `p=0.9`).
# first/last are absent on purpose — their positional arg is the ranking field.
# Percentiles: ``p`` is one numeric literal in [0, 1].
PERCENTILE_AGGREGATIONS: frozenset[str] = frozenset({"percentile", "percentile_disc", "percentile_approx"})

BUILTIN_AGGREGATION_PARAM_ORDER: dict[str, list[str]] = {
    "percentile": ["p"],
    "percentile_disc": ["p"],
    "percentile_approx": ["p"],
    **BUILTIN_AGGREGATION_REQUIRED_PARAMS,
}

# Rejected at binding on non-numeric metrics; min/max/count*/first/last
# work on any type and are deliberately absent.
NUMERIC_ONLY_AGGREGATIONS: frozenset[str] = frozenset({
    "sum", "sum_distinct", "avg", "avg_distinct", "median", "weighted_avg", "percentile", "percentile_approx",
    "stddev_samp", "stddev_pop", "var_samp", "var_pop",
    "corr", "covar_samp", "covar_pop",
})

# Aggregations that read a boolean input as its integer (true 1, false 0); min / max
# convert the result back to BOOLEAN.
BOOLEAN_RESTORED_AGGREGATIONS: frozenset[str] = frozenset({"min", "max", "percentile_disc"})
BOOLEAN_LOWERED_AGGREGATIONS: frozenset[str] = NUMERIC_ONLY_AGGREGATIONS | BOOLEAN_RESTORED_AGGREGATIONS


# Per-type default whitelist, used when a field declares no explicit
# ``allowed_aggregations``.
_NUMERIC_AGGREGATIONS: frozenset[str] = frozenset({
    "sum", "avg", "min", "max", "count", "count_distinct", "count_distinct_approx",
    "sum_distinct", "avg_distinct", "median", "weighted_avg", "percentile", "percentile_disc", "percentile_approx",
    "first", "last",
    "stddev_samp", "stddev_pop", "var_samp", "var_pop",
    "corr", "covar_samp", "covar_pop", "collect", "array_agg",
})
_ORDERED_AGGREGATIONS: frozenset[str] = frozenset({
    "count", "count_distinct", "count_distinct_approx", "first", "last", "min", "max", "percentile_disc", "collect",
    "array_agg",
})

_AGGREGATIONS_BY_KIND: dict[TypeKind, frozenset[str]] = {
    # The numeric kinds share one aggregation set.
    TypeKind.INT: _NUMERIC_AGGREGATIONS,
    TypeKind.DECIMAL: _NUMERIC_AGGREGATIONS,
    TypeKind.DOUBLE: _NUMERIC_AGGREGATIONS,
    TypeKind.TEXT: _ORDERED_AGGREGATIONS,
    # A boolean is its integer inside a numeric aggregation.
    TypeKind.BOOLEAN: _NUMERIC_AGGREGATIONS,
    TypeKind.DATE: _ORDERED_AGGREGATIONS,
    TypeKind.TIMESTAMP: _ORDERED_AGGREGATIONS,
    TypeKind.TIME: _ORDERED_AGGREGATIONS - {"percentile_disc"},
    # A list counts as a whole or by distinct element sets; its elements aggregate through ``<field>.value``.
    TypeKind.ARRAY: frozenset({"count", "count_distinct"}),
}


#: Per-type default whitelist, by each value's kind.
DEFAULT_AGGREGATIONS_BY_TYPE: dict[DataType, frozenset[str]] = {
    t: _AGGREGATIONS_BY_KIND[t.kind] for t in DataType if t.kind in _AGGREGATIONS_BY_KIND
}

# A sole primary key is restricted to counting, min/max and the list aggregations, regardless of data type.
PRIMARY_KEY_AGGREGATIONS: frozenset[str] = frozenset({
    "count", "count_distinct", "count_distinct_approx", "min", "max", "collect", "array_agg",
})


def __getattr__(name: str) -> Any:
    # ImportError, not AttributeError: ``from … import`` replaces an AttributeError's message with its own.
    if name == "SqlConformance":
        raise ImportError(_CONFORMANCE_REMOVED.format("SqlConformance") + "; Conformance.SLAYER is 'slayer'",
                          name=__name__)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
