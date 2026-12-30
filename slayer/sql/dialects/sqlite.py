"""SqliteDialect plus its JSON-extract rewrite and Python UDFs."""

from __future__ import annotations

import math
import re
from calendar import monthrange
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from decimal import ROUND_DOWN, ROUND_HALF_UP, Context, Decimal
from functools import lru_cache
from urllib.parse import unquote

from fractions import Fraction
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Optional

from pydantic import BaseModel
from sqlalchemy.dialects.sqlite.base import SQLiteDialect as SaSqliteDialect
from sqlalchemy.engine.url import URL
from sqlglot import exp
from sqlglot.expressions.datatypes import DType
from sqlglot.expressions.core import Expr, Expression
from sqlglot.generator import Generator

from slayer.core.enums import DataType, DatePart, TEMPORAL_DATATYPES, TimeGranularity, TypeKind
from slayer.core.granularity import bucket_type
from slayer.core.keys import NULL_SAFE_COMPARISON_OPS
from slayer.core.json_path import JsonPath
from slayer.core.like_pattern import LikePattern, LikeWildcard, parse_like
from slayer.core.regex_pattern import RegexGroupRef, RegexPattern, RegexReplacement, parse_replacement
from slayer.core.time_points import parse_temporal_value, parse_time_of_day
from slayer.core.time_zones import from_zone
from slayer.sql.dialects.base import (
    GeneratorPin, binop,
    CorrelatedReads,
    COMPARISON_NODES,
    DecimalAggregateName,
    DecimalArithmeticOp,
    DecimalComparisonOp,
    DecimalScalarName,
    FALSE_WORDS,
    INTEGER_TEXT_PATTERN,
    NARROW_INTEGER_BOUNDS,
    PORTABLE_LIBRARY,
    TRUE_WORDS,
    VENDOR_ONLY_CAST_TYPES,
    ExtremumFn,
    LocalDatabase,
    MathFn,
    ServerProfile,
    SqlDialect,
    TemporalComparisonOp,
    TextFn,
    anon,
    as_text,
    case,
    literal_int,
    iso_text,
    lit,
    slayer_type_of,
    time_precision,
    trimmed_fraction,
    zone_name,
)
from slayer.sql.column_sources import ColumnSource
from slayer.sql.dialects.clock_calls import ClockCall
from slayer.sql.dialects.patterns import PYTHON, RegexFlavour, like_text
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    KeyReadFailure,
    ReflectedColumn,
    ReflectedForeignKey,
    ResultColumnType,
    TableKeys,
    best_effort,
    column_from_sa_type,
    fetch,
    keys_of_reads,
    time_of_day_type,
)
from slayer.sql.dialects.connection import file_database_url
from slayer.sql.dialects.sqlite_decimals import (
    DECIMAL_AGGREGATES,
    DECIMAL_COLLATION,
    DECIMAL_FUNCTIONS,
    DECIMAL_WINDOW_AGGREGATES,
    cast_decimal,
    decimal_of,
    decimal_text,
    register_decimal_functions,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

# Rows sampled to certify integers; a sample of ``PROBE_SCAN_CAP + 1`` rows is saturated.
PROBE_SCAN_CAP: int = 100_000


class StorageCensus(BaseModel):
    """One column's stored value kinds over a sample of ``n_rows`` rows."""

    n_rows: int
    n_non_null: int
    n_real: int
    n_text: int
    n_blob: int
    n_non_integral: int

    @classmethod
    def of(cls, *, n_rows: Any, counts: Sequence[Any]) -> StorageCensus:
        """From ``COUNT(*)`` and :func:`census_counts`' values (an empty sample sums to NULL)."""
        non_null, real, text, blob, non_integral = (int(v or 0) for v in counts)
        return cls(
            n_rows=int(n_rows or 0), n_non_null=non_null, n_real=real, n_text=text, n_blob=blob,
            n_non_integral=non_integral,
        )

    def numeric_verdict(self, *, cap: int) -> DataType | None:
        """With no text or blob stored: DOUBLE on a real or fractional value, INT when an unsaturated sample
        holds integers only, else ``None`` (saturated, or no non-NULL value)."""
        if self.n_real or self.n_non_integral:
            return DataType.FLOAT
        if self.n_rows > cap or not self.n_non_null:
            return None
        return DataType.INTEGER


def _count_where(condition: Expr) -> Expression:
    return exp.Sum(this=exp.Case(
        ifs=[exp.If(this=condition, true=exp.Literal.number(1))], default=exp.Literal.number(0),
    ))


def census_counts(value: Expression) -> list[Expression]:
    """``value``'s non-NULL, real, text, blob and fractional counts, in :class:`StorageCensus` order."""
    typeof = exp.Anonymous(this="typeof", expressions=[value.copy()])

    def _is(kind: str) -> Expression:
        return exp.EQ(this=typeof.copy(), expression=exp.Literal.string(kind))

    numeric = exp.In(this=typeof.copy(), expressions=[exp.Literal.string("integer"), exp.Literal.string("real")])
    fractional = exp.NEQ(this=exp.Round(this=value.copy()), expression=value.copy())
    return [
        _count_where(exp.NEQ(this=typeof.copy(), expression=exp.Literal.string("null"))),
        _count_where(_is("real")),
        _count_where(_is("text")),
        _count_where(_is("blob")),
        _count_where(exp.and_(exp.Not(this=exp.Is(this=value.copy(), expression=exp.Null())), numeric, fractional)),
    ]


def _census_verdict(census: StorageCensus) -> DataType:
    """A result column's type: stored text or blob, or no value, is TEXT; a saturated integer sample DOUBLE."""
    if census.n_text or census.n_blob or not census.n_non_null:
        return DataType.STRING
    return census.numeric_verdict(cap=PROBE_SCAN_CAP) or DataType.FLOAT


def rewrite_sqlite_json_extract(node: Expression) -> Expression:
    """Rewrite every ``exp.JSONExtract`` to ``json_extract(...)``; returns the possibly new root.

    SQLite's ``->`` returns JSON-quoted text (``'"Owned"'``), breaking equality with bare strings.
    """
    while True:
        if isinstance(node, exp.JSONExtract):
            node = _to_anonymous(node)
            continue
        je = node.find(exp.JSONExtract)
        if je is None:
            return node
        je.replace(_to_anonymous(je))


def _strftime(fmt: str, col_expr: Expression, *modifiers: str) -> exp.Anonymous:
    return exp.Anonymous(this="STRFTIME", expressions=[
        exp.Literal.string(fmt), col_expr.copy(), *(exp.Literal.string(m) for m in modifiers),
    ])


def _timestamp_text(expr: Expression) -> Expression:
    """``expr`` as ``YYYY-MM-DD HH:MM:SS.ffffff`` text through the registered UDF (``%f`` keeps only milliseconds)."""
    return exp.Anonymous(this="slayer_timestamp_text", expressions=[expr])


def _strftime_int(fmt: str, col_expr: Expression) -> Expression:
    return exp.Cast(this=_strftime(fmt, col_expr), to=exp.DataType.build("INTEGER"))


def _days_since_monday(col_expr: Expression) -> Expression:
    """0 for Monday … 6 for Sunday (``%w`` counts from Sunday)."""
    return exp.Mod(
        this=exp.Paren(this=exp.Add(this=_strftime_int("%w", col_expr), expression=exp.Literal.number(6))),
        expression=exp.Literal.number(7),
    )


_STRFTIME_PARTS = {
    DatePart.YEAR: "%Y", DatePart.MONTH: "%m", DatePart.DAY: "%d", DatePart.DAY_OF_YEAR: "%j",
    DatePart.HOUR: "%H", DatePart.MINUTE: "%M", DatePart.SECOND: "%S",
}


def _to_anonymous(je: exp.JSONExtract) -> exp.Anonymous:
    return exp.Anonymous(
        this="JSON_EXTRACT",
        expressions=[je.this, je.expression],
    )


class _MedianAgg:
    """1-arg median: average of the two middle values for even N."""

    def __init__(self) -> None:
        self._vals: list[float] = []

    def step(self, value) -> None:
        if value is not None:
            self._vals.append(value)

    def finalize(self) -> float | None:
        if not self._vals:
            return None
        s = sorted(self._vals)
        n = len(s)
        mid = n // 2
        if n % 2:
            return s[mid]
        return (s[mid - 1] + s[mid]) / 2.0


class _PercentileContAgg:
    """2-arg PERCENTILE_CONT(value, p): linear interpolation, matches Postgres."""

    def __init__(self) -> None:
        self._vals: list[float] = []
        self._p: float | None = None

    def step(self, value, p) -> None:
        if p is not None:
            p_float = float(p)
            if not 0.0 <= p_float <= 1.0:
                raise ValueError(f"percentile p must be in [0, 1], got {p_float}")
            self._p = p_float
        if value is not None:
            self._vals.append(value)

    def finalize(self) -> float | None:
        if not self._vals or self._p is None:
            return None
        s = sorted(self._vals)
        n = len(s)
        if n == 1:
            return s[0]
        rank = self._p * (n - 1)
        lo = int(rank)
        hi = min(lo + 1, n - 1)
        return s[lo] + (rank - lo) * (s[hi] - s[lo])


class _PercentileDiscAgg:
    """2-arg PERCENTILE_DISC(value, p) over any ordered type: smallest value v with cume_dist(v) >= p."""

    def __init__(self) -> None:
        self._vals: list[Any] = []
        self._p: Fraction | None = None

    def step(self, value, p) -> None:
        if p is not None:
            # Text keeps every digit of the literal (a SQLite REAL would round it); a Fraction multiplies exactly.
            exact = Fraction(Decimal(p if isinstance(p, str) else str(p)))
            if not 0 <= exact <= 1:
                raise ValueError(f"percentile p must be in [0, 1], got {exact}")
            self._p = exact
        if value is not None:
            self._vals.append(value)

    def finalize(self):
        if not self._vals or self._p is None:
            return None
        s = sorted(self._vals)
        n = len(s)
        # Smallest k with cume_dist (k+1)/n >= p; exact, so p·n never rounds past an integer.
        k = max(0, math.ceil(self._p * n) - 1)
        return s[k]


class _OneVarMoments:
    """Exact ``(n, Σx, Σx²)`` state for the 1-arg stat aggregates, NULLs skipped: constant memory, and a row leaving a
    window frame is removed exactly, whatever its magnitude."""

    def __init__(self) -> None:
        self._n: int = 0
        self._nonfinite: int = 0
        self._sum = Fraction(0)
        self._sum_sq = Fraction(0)

    def _add(self, value, sign: int) -> None:
        if value is None:
            return
        self._n += sign
        if isinstance(value, float) and not math.isfinite(value):
            self._nonfinite += sign
            return
        x = Fraction(value)
        self._sum += sign * x
        self._sum_sq += sign * x * x

    def step(self, value) -> None:
        self._add(value, 1)

    def inverse(self, value) -> None:
        """Remove ``value``: the row leaving a window frame."""
        self._add(value, -1)

    @property
    def _m2(self) -> float:
        """The sum of squared deviations from the mean, rounded once; NaN beside an infinite or NaN row."""
        if self._nonfinite:
            return math.nan
        return float(self._sum_sq - self._sum * self._sum / self._n) if self._n else 0.0

    def finalize(self) -> float | None:
        """Each statistic's result; the state alone has none."""
        return None

    def value(self) -> float | None:
        """The current frame's result, as a window function."""
        return self.finalize()


class _StddevSampAgg(_OneVarMoments):
    """Sample standard deviation. NULL when N <= 1."""

    def finalize(self) -> float | None:
        if self._n <= 1:
            return None
        return math.sqrt(self._m2 / (self._n - 1))


class _StddevPopAgg(_OneVarMoments):
    """Population standard deviation. NULL at N=0; 0 at N=1."""

    def finalize(self) -> float | None:
        if self._n == 0:
            return None
        if self._n == 1:
            return 0
        return math.sqrt(self._m2 / self._n)


class _VarSampAgg(_OneVarMoments):
    """Sample variance. NULL when N <= 1."""

    def finalize(self) -> float | None:
        if self._n <= 1:
            return None
        return self._m2 / (self._n - 1)


class _VarPopAgg(_OneVarMoments):
    """Population variance. NULL at N=0; 0 at N=1."""

    def finalize(self) -> float | None:
        if self._n == 0:
            return None
        if self._n == 1:
            return 0
        return self._m2 / self._n


class _PairAgg:
    """Shared 2-variable Welford state for corr / covar_samp / covar_pop."""

    def __init__(self) -> None:
        self._n: int = 0
        self._mean_x: float = 0.0
        self._mean_y: float = 0.0
        self._m2_x: float = 0.0
        self._m2_y: float = 0.0
        self._c: float = 0.0

    def step(self, x, y) -> None:
        if x is None or y is None:
            return
        self._n += 1
        dx = x - self._mean_x
        self._mean_x += dx / self._n
        dy = y - self._mean_y
        self._mean_y += dy / self._n
        self._m2_x += dx * (x - self._mean_x)
        self._m2_y += dy * (y - self._mean_y)
        self._c += dx * (y - self._mean_y)


class _CorrAgg(_PairAgg):
    """Pearson correlation. NULL when N < 2 or either side has zero variance."""

    def finalize(self) -> float | None:
        if self._n < 2:
            return None
        if self._m2_x == 0 or self._m2_y == 0:
            return None
        return self._c / math.sqrt(self._m2_x * self._m2_y)


class _CovarSampAgg(_PairAgg):
    """Sample covariance. NULL when N <= 1."""

    def finalize(self) -> float | None:
        if self._n <= 1:
            return None
        return self._c / (self._n - 1)


class _CovarPopAgg(_PairAgg):
    """Population covariance. NULL at N=0; 0 at N=1."""

    def finalize(self) -> float | None:
        if self._n == 0:
            return None
        if self._n == 1:
            return 0
        return self._c / self._n


def _in_domain(fn):
    """``fn`` NULL-propagating, and NULL for an argument outside its domain; overflow still raises."""
    def wrapped(*args):
        if any(a is None for a in args):
            return None
        try:
            return fn(*args)
        except (ValueError, ZeroDivisionError):
            return None
    return wrapped


_ln = _in_domain(math.log)
_log10 = _in_domain(math.log10)
# Overrides SQLite >=3.35's built-ins, so every database reads the same domain.
_log2 = _in_domain(math.log2)
# ``log(B, X)`` returns log_B(X): base first, value second.
_log_base_x = _in_domain(lambda b, x: math.log(x, b))
_exp = _in_domain(math.exp)
_sqrt = _in_domain(math.sqrt)
# ``math.pow``, not ``**``: a negative base's fractional power is a domain error, never a complex number.
_pow = _in_domain(math.pow)


_SUB_DAY_DELTAS = {"second": "seconds", "minute": "minutes", "hour": "hours"}
_MONTH_STEPS = {"month": 1, "quarter": 3, "year": 12}
_DAY_STEPS = {"day": 1, "week": 7, "week_sunday": 7}


_SQLITE_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_SQLITE_TIME_RE = re.compile(r"[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?")


def _is_sqlite_temporal_text(value: str) -> bool:
    if not _SQLITE_DATE_RE.fullmatch(value, 0, 10):
        return False
    return len(value) == 10 or _SQLITE_TIME_RE.fullmatch(value, 10) is not None


def _parse_sqlite_temporal(value) -> Optional[datetime]:
    """Stored SQLite date text as a datetime; ``None`` when it is not ISO date/timestamp text."""
    if not isinstance(value, str) or not _is_sqlite_temporal_text(value):
        return None
    try:
        return datetime.fromisoformat(value) if len(value) > 10 else datetime.fromisoformat(value + " 00:00:00")
    except ValueError:
        return None


def _slayer_timestamp_text(value) -> Optional[str]:
    """Stored date / timestamp text as ``YYYY-MM-DD HH:MM:SS.ffffff``; NULL when it is not ISO temporal text."""
    moment = _parse_sqlite_temporal(value)
    return None if moment is None else moment.isoformat(sep=" ", timespec="microseconds")


def _time_text(value: time) -> str:
    """The canonical text of a time of day: ``HH:MM:SS.ffffff``."""
    return value.isoformat(timespec="microseconds")


def _slayer_time_text(value):
    """Stored time-of-day text in its canonical form; any other value as stored."""
    moment = parse_time_of_day(value) if isinstance(value, str) else None
    return value if moment is None else _time_text(moment)


def _slayer_time_cast(value, precision):
    """Time-of-day or timestamp text as canonical time-of-day text rounded to ``precision`` digits, else NULL."""
    if not isinstance(value, str):
        return None
    moment = parse_time_of_day(value)
    if moment is None:
        stamp = _parse_sqlite_temporal(value.strip())
        if stamp is None or len(value.strip()) == 10:
            return None
        moment = stamp.time()
    unit = 10 ** (6 - int(precision))
    micros = (round(moment.microsecond / unit) * unit) if unit > 1 else moment.microsecond
    # Rounding past the last microsecond of a second carries; past the day it stays at its last instant.
    carried = datetime.combine(date.min, moment.replace(microsecond=0)) + timedelta(microseconds=micros)
    return _time_text(carried.time() if carried.date() == date.min else moment.replace(microsecond=1_000_000 - unit))


#: The zone-conversion function (queries/time-zones).
CONVERT_TZ_FUNCTION = "slayer_convert_tz"


def _slayer_convert_tz(value, source, target) -> Optional[str]:
    """ISO text as ``target`` wall clock ``YYYY-MM-DD HH:MM:SS.ffffff``: offset text is an instant, naive text is
    ``source`` wall clock (the Postgres DST rule); NULL on NULL or malformed input."""
    if not isinstance(value, str) or not value or not isinstance(source, str) or not isinstance(target, str):
        return None
    try:
        moment = datetime.fromisoformat(value)
        instant = moment if moment.tzinfo is not None else from_zone(moment, source)
        return instant.astimezone(ZoneInfo(target)).replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
    except (ValueError, OverflowError, ZoneInfoNotFoundError):
        return None


def _slayer_date_add(ts, n, unit):
    """``ts`` moved by ``n`` ``unit``s, month-based moves clamped at month-end; NULL on NULL / malformed input."""
    moment = _parse_sqlite_temporal(ts)
    if moment is None or not isinstance(n, (int, float)) or int(n) != n:
        return None
    count = int(n)
    try:
        if unit in _SUB_DAY_DELTAS:
            moved = moment + timedelta(**{_SUB_DAY_DELTAS[unit]: count})
        elif unit in _DAY_STEPS:
            moved = moment + timedelta(days=count * _DAY_STEPS[unit])
        else:
            total = moment.month - 1 + count * _MONTH_STEPS[unit]
            year, month = moment.year + total // 12, total % 12 + 1
            moved = moment.replace(year=year, month=month, day=min(moment.day, monthrange(year, month)[1]))
    except (OverflowError, ValueError):
        return None
    if len(ts) == 10 and unit not in _SUB_DAY_DELTAS:
        return moved.date().isoformat()
    return moved.isoformat(sep=" ")


_NUMBER_TEXT_RE = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


_INTEGER_TEXT_RE = re.compile(INTEGER_TEXT_PATTERN)
_INT64_MIN, _INT64_MAX = -(2 ** 63), 2 ** 63 - 1


def _try_double(text: str):
    stripped = text.strip()
    if not _NUMBER_TEXT_RE.fullmatch(stripped):
        return None
    number = float(stripped)
    return number if math.isfinite(number) else None


def _exact(value) -> Optional[Decimal]:
    """A number, or numeric text, as the exact decimal it is written as; else ``None``."""
    if isinstance(value, str):
        stripped = value.strip()
        return Decimal(stripped) if _NUMBER_TEXT_RE.fullmatch(stripped) else None
    if isinstance(value, float):
        return Decimal(repr(value)) if math.isfinite(value) else None
    return Decimal(value) if isinstance(value, int) else None


def _slayer_try_integer(value, low, high):
    """``TRY_CAST`` to an integer type in ``[low, high]``: integer text or a number rounded half away from zero,
    else NULL."""
    if isinstance(value, str):
        number = int(value) if _INTEGER_TEXT_RE.fullmatch(value) else None
    elif isinstance(value, float):
        finite = math.isfinite(value)
        number = int(Decimal(value).to_integral_value(rounding=ROUND_HALF_UP)) if finite else None
    else:
        number = value if isinstance(value, int) else None
    return number if number is not None and low <= number <= high else None


def _slayer_try_number(value, low, high, _number):
    """``TRY_CAST`` of a number to an integer type in ``[low, high]``: a ``Decimal``'s text read exactly, then as
    ``_slayer_try_integer``."""
    if isinstance(value, str):
        exact = decimal_of(value)
        value = None if exact is None else int(exact.to_integral_value(rounding=ROUND_HALF_UP))
    return _slayer_try_integer(value, low, high)


def _half_away(exact: Decimal, digits: int) -> Decimal:
    """``exact`` rounded to ``digits`` fractional digits, ties away from zero, at any magnitude."""
    exponent = -digits
    if exponent <= int(exact.as_tuple().exponent):
        return exact
    context = Context(prec=max(exact.adjusted() - exponent + 2, 1))
    return exact.quantize(Decimal(1).scaleb(exponent), rounding=ROUND_HALF_UP, context=context)


def _round(x, digits):
    """``round(x, digits)``, ties away from zero; a negative ``digits`` rounds left of the decimal point."""
    if isinstance(x, float) and math.isinf(x) and digits is not None:
        return x
    exact = _exact(x) if isinstance(x, (int, float)) else None
    if exact is None or digits is None:
        return None
    return _sqlite_number(_half_away(exact, int(digits)), integer=isinstance(x, int))


def _trunc_digits(x, digits):
    """``trunc(x, digits)``: toward zero; a negative ``digits`` truncates left of the decimal point."""
    exact = _exact(x) if isinstance(x, (int, float)) else None
    if exact is None or digits is None:
        return None
    exponent = -int(digits)
    if exponent <= int(exact.as_tuple().exponent):
        return x
    context = Context(prec=max(exact.adjusted() - exponent + 2, 1))
    truncated = exact.quantize(Decimal(1).scaleb(exponent), rounding=ROUND_DOWN, context=context)
    return _sqlite_number(truncated, integer=isinstance(x, int))


def _sqlite_number(value: Decimal, *, integer: bool):
    """``value`` as SQLite stores it: an INTEGER when wanted and in range, else a REAL."""
    return int(value) if integer and _INT64_MIN <= value <= _INT64_MAX else float(value)


def _try_boolean(text: str):
    word = text.strip().lower()
    if word in TRUE_WORDS:
        return 1
    if word in FALSE_WORDS:
        return 0
    return None


def _try_temporal(text: str, kind: DataType):
    moment = parse_temporal_value(text.strip())
    if moment is None:
        return None
    if kind is DataType.DATE:
        return (moment.date() if isinstance(moment, datetime) else moment).isoformat()
    stamp = moment if isinstance(moment, datetime) else datetime(moment.year, moment.month, moment.day)
    return stamp.isoformat(sep=" ")


def _slayer_try_cast(text, target):
    """``TRY_CAST`` of ``text`` to the SLayer type named ``target``: the converted value, or NULL where it cannot convert."""
    if text is None:
        return None
    kind = DataType(target)
    if kind is DataType.INTEGER:
        return _slayer_try_integer(text, _INT64_MIN, _INT64_MAX)
    if kind.kind is TypeKind.DOUBLE:
        return _try_double(text)
    if kind is DataType.DECIMAL:
        return decimal_text(decimal_of(text))
    if kind is DataType.BOOLEAN:
        return _try_boolean(text)
    if kind in TEMPORAL_DATATYPES:
        return _try_temporal(text, kind)
    return text


def _nulls(fn: Callable) -> Callable:
    def wrapped(*args):
        return None if any(a is None for a in args) else fn(*args)
    return wrapped


@lru_cache(maxsize=1024)
def _compiled(pattern: str, flags: str) -> "re.Pattern[str]":
    return re.compile(pattern, re.DOTALL | (re.IGNORECASE if "i" in flags else 0))


def python_regexp_like(value, pattern, flags):
    if value is None or pattern is None:
        return None
    return int(_compiled(pattern, flags or "").search(str(value)) is not None)


def python_regexp_count(value, pattern, flags):
    if value is None or pattern is None:
        return None
    return sum(1 for _ in _compiled(pattern, flags or "").finditer(str(value)))


def python_regexp_extract(value, pattern, group):
    if value is None or pattern is None or group is None:
        return None
    match = _compiled(pattern, "").search(str(value))
    return None if match is None else match.group(int(group)) or ""


def python_regexp_replace(value, pattern, replacement, flags):
    """``replacement`` is portable text: ``\\1``-``\\9`` insert a group, ``\\\\`` a backslash."""
    if value is None or pattern is None or replacement is None:
        return None
    compiled = _compiled(pattern, flags or "")
    parts = parse_replacement(replacement, groups=compiled.groups).parts

    def substitute(match: "re.Match[str]") -> str:
        return "".join(p if isinstance(p, str) else (match.group(p.index) or "") for p in parts)
    return compiled.sub(substitute, str(value))


_GLOB_SPECIALS = {"*": "[*]", "?": "[?]", "[": "[[]"}


def like_to_glob(pattern: Optional[str]) -> Optional[str]:
    """A LIKE pattern as the GLOB pattern with its meaning (case-sensitive, collation-free)."""
    if pattern is None:
        return None
    out = []
    for part in parse_like(pattern).parts:
        if isinstance(part, LikeWildcard):
            out.append("*" if part.kind == "any" else "?")
        else:
            out.append("".join(_GLOB_SPECIALS.get(ch, ch) for ch in part))
    return "".join(out)


def _pad(s: str, n, fill: str, *, left: bool) -> str:
    n = int(n)
    if n <= 0:
        return ""
    if len(s) >= n or not fill:
        return s[:n]
    padding = (fill * n)[:n - len(s)]
    return padding + s if left else s + padding


def _split_part(s: str, delimiter: str, index) -> str:
    fields = s.split(delimiter) if delimiter else [s]
    index = int(index)
    if index > 0:
        return fields[index - 1] if index <= len(fields) else ""
    return fields[index] if -index <= len(fields) else ""


def _fmod(a, b):
    if a is None or b is None or b == 0:
        return None
    return math.fmod(a, b) if isinstance(a, float) or isinstance(b, float) else int(math.fmod(a, b))


def _trunc(x):
    if x is None:
        return None
    return math.trunc(x) if isinstance(x, int) else float(math.trunc(x))


_TEXT_UDFS: dict = {
    "slayer_lpad": (3, _nulls(lambda s, n, f: _pad(str(s), n, str(f), left=True))),
    "slayer_rpad": (3, _nulls(lambda s, n, f: _pad(str(s), n, str(f), left=False))),
    "slayer_reverse": (1, _nulls(lambda s: str(s)[::-1])),
    "slayer_repeat": (2, _nulls(lambda s, n: str(s) * max(int(n), 0))),
    "slayer_split_part": (3, _nulls(lambda s, d, k: _split_part(str(s), str(d), k))),
    "slayer_concat_ws": (-1, lambda sep, *args: None if sep is None else str(sep).join(
        str(a) for a in args if a is not None)),
    "slayer_like_glob": (1, like_to_glob),
    "slayer_regexp_like": (3, python_regexp_like),
    "slayer_regexp_extract": (3, python_regexp_extract),
    "slayer_regexp_replace": (4, python_regexp_replace),
    "slayer_regexp_count": (3, python_regexp_count),
    # SQLAlchemy's pysqlite registers ``floor`` as ``math.floor``, which fails on NULL.
    "floor": (1, _nulls(lambda x: float(math.floor(x)) if isinstance(x, float) else math.floor(x))),
    "slayer_fmod": (2, _fmod),
    "slayer_trunc": (1, _trunc),
    "slayer_pi": (0, lambda: math.pi),
    "slayer_cbrt": (1, _nulls(math.cbrt)),  # exact on perfect cubes, unlike abs(x) ** (1 / 3)
    "slayer_atan2": (2, _nulls(math.atan2)),
    **{f"slayer_{name}": (1, _nulls(getattr(math, name)))
       for name in ("sin", "cos", "tan", "asin", "acos", "atan", "radians", "degrees")},
}

#: Every scalar function SLayer registers on a connection: ``(name, narg, fn, deterministic)``.
_SCALAR_UDFS: tuple[tuple[str, int, Callable[..., Any], bool], ...] = (
    *((name, narg, fn, True) for name, (narg, fn) in _TEXT_UDFS.items()),
    ("ln", 1, _ln, False),
    ("log10", 1, _log10, False),
    ("log2", 1, _log2, False),
    # SQLite >=3.35's built-in ``log(B, X)`` silently returns NULL on domain errors.
    ("log", 2, _log_base_x, False),
    ("exp", 1, _exp, False),
    ("sqrt", 1, _sqrt, False),
    ("pow", 2, _pow, False),
    ("power", 2, _pow, False),
    ("slayer_date_add", 3, _slayer_date_add, False),
    ("slayer_timestamp_text", 1, _slayer_timestamp_text, True),
    ("slayer_time_text", 1, _slayer_time_text, True),
    ("slayer_time_cast", 2, _slayer_time_cast, True),
    (CONVERT_TZ_FUNCTION, 3, _slayer_convert_tz, True),
    ("slayer_try_cast", 2, _slayer_try_cast, False),
    ("slayer_try_cast", 3, _slayer_try_integer, False),
    ("slayer_try_cast", 4, _slayer_try_number, False),
    ("slayer_cast_decimal", 3, cast_decimal, True),
    ("slayer_round", 2, _round, True),
    ("slayer_trunc", 2, _trunc_digits, True),
)

#: Every aggregate SLayer registers, the statistical ones also under the names sqlglot rewrites them to on SQLite.
_AGGREGATE_UDFS: tuple[tuple[str, int, type], ...] = (
    ("median", 1, _MedianAgg),
    ("percentile_cont", 2, _PercentileContAgg),
    ("percentile_disc", 2, _PercentileDiscAgg),
    ("stddev_samp", 1, _StddevSampAgg),
    ("stddev_pop", 1, _StddevPopAgg),
    ("var_samp", 1, _VarSampAgg),
    ("variance", 1, _VarSampAgg),
    ("var_pop", 1, _VarPopAgg),
    ("variance_pop", 1, _VarPopAgg),
    ("corr", 2, _CorrAgg),
    ("covar_samp", 2, _CovarSampAgg),
    ("covar_pop", 2, _CovarPopAgg),
)

#: The registered function of each ``Decimal`` arithmetic operator.
_DECIMAL_ARITHMETIC = {"+": "slayer_dec_add", "-": "slayer_dec_sub", "*": "slayer_dec_mul", "%": "slayer_dec_mod"}
#: Each comparison of ``slayer_dec_cmp``'s sign with 0.
_COMPARISONS: dict[str, Callable[[Expression], Expression]] = {
    "=": lambda s: exp.EQ(this=s, expression=lit(0)), "==": lambda s: exp.EQ(this=s, expression=lit(0)),
    "!=": lambda s: exp.NEQ(this=s, expression=lit(0)), "<>": lambda s: exp.NEQ(this=s, expression=lit(0)),
    "<": lambda s: exp.LT(this=s, expression=lit(0)), "<=": lambda s: exp.LTE(this=s, expression=lit(0)),
    ">": lambda s: exp.GT(this=s, expression=lit(0)), ">=": lambda s: exp.GTE(this=s, expression=lit(0)),
}

SLAYER_REGISTERED_FUNCTIONS: frozenset[str] = frozenset(
    name for name, *_ in (*_SCALAR_UDFS, *_AGGREGATE_UDFS, *DECIMAL_FUNCTIONS, *DECIMAL_WINDOW_AGGREGATES,
                          *DECIMAL_AGGREGATES)
)


def register_sqlite_udfs(dbapi_connection) -> None:
    """Register all SLayer SQLite UDFs on a fresh DBAPI connection (idempotent)."""
    for name, narg, fn, deterministic in _SCALAR_UDFS:
        if deterministic:
            dbapi_connection.create_function(name, narg, fn, deterministic=True)
        else:
            dbapi_connection.create_function(name, narg, fn)
    for name, narg, cls in _AGGREGATE_UDFS:
        if issubclass(cls, _OneVarMoments):
            dbapi_connection.create_window_function(name, narg, cls)  # also usable under OVER
        else:
            dbapi_connection.create_aggregate(name, narg, cls)
    register_decimal_functions(dbapi_connection)


def _like_source(pattern: LikePattern) -> str:
    """``pattern`` back as LIKE text (the GLOB conversion runs in ``slayer_like_glob``)."""
    return like_text(pattern)


# Reads SQLite's type-affinity rules; never connects.
_SA_SQLITE = SaSqliteDialect()

_MEMORY = ":memory:"
_FILE_URI = "file:"
_GENERATED_TYPE_WORDS = re.compile(r"\b(?:GENERATED|ALWAYS)\b", re.IGNORECASE)


def _pragma(
    connection: CatalogConnection | None, name: str, *args: str, columns: Sequence[str],
    where: Expression | None = None, order_by: Sequence[str] = (),
) -> list[tuple[Any, ...]]:
    """``columns`` of the table-valued pragma ``name(args)`` (the last argument is the schema)."""
    def column(c: str) -> exp.Column:
        return exp.column(exp.to_identifier(c, quoted=True))

    query = exp.select(*(column(c) for c in columns)).from_(
        exp.Table(this=exp.Anonymous(this=name, expressions=[exp.Literal.string(a) for a in args])),
    )
    if where is not None:
        query = query.where(where)
    if order_by:
        query = query.order_by(*(column(c) for c in order_by))
    return fetch(connection, query, dialect="sqlite")


def _primary_key_members(connection: CatalogConnection | None, *, table: str, schema: str) -> list[tuple[str, int]]:
    """The declared primary key's ``(name, notnull)`` members, in key order."""
    return [(name, notnull) for name, notnull in _pragma(
        connection, "pragma_table_xinfo", table, schema, columns=["name", "notnull"],
        where=exp.GT(this=exp.column(exp.to_identifier("pk", quoted=True)), expression=exp.Literal.number(0)),
        order_by=["pk"],
    )]


def _primary_key(connection: CatalogConnection | None, *, table: str, schema: str) -> list[str]:
    """The declared primary key, NULL-safe or not."""
    return [name for name, _ in _primary_key_members(connection, table=table, schema=schema)]


def _is_rowid_alias(connection: CatalogConnection | None, *, table: str, schema: str) -> bool:
    """Whether the primary key is the rowid alias: the one primary key SQLite backs by no index."""
    origin = exp.column(exp.to_identifier("origin", quoted=True))
    return not _pragma(
        connection, "pragma_index_list", table, schema, columns=["name"],
        where=exp.EQ(this=origin, expression=exp.Literal.string("pk")),
    )


def _split_primary_key(
    connection: CatalogConnection | None, *, table: str, schema: str,
) -> tuple[list[str], list[list[str]]]:
    """``(primary key, [demoted set])``: the declared key is the primary key only when SQLite keeps it non-NULL,
    else one unique set."""
    members = _primary_key_members(connection, table=table, schema=schema)
    key = [name for name, _ in members]
    if not key or all(notnull for _, notnull in members) or _is_rowid_alias(connection, table=table, schema=schema):
        return key, []
    return [], [key]


def _foreign_keys(
    connection: CatalogConnection | None, *, table: str, schema: str, referred_schema: str | None,
) -> list[ReflectedForeignKey]:
    """FKs grouped by id; an FK naming no parent columns refers to the parent's declared primary key."""
    groups: dict[int, tuple[str, list[str], list[str | None]]] = {}
    for fk_id, referred, column, target in _pragma(
        connection, "pragma_foreign_key_list", table, schema, columns=["id", "table", "from", "to"],
        order_by=["id", "seq"],
    ):
        _, columns, targets = groups.setdefault(fk_id, (referred, [], []))
        columns.append(column)
        targets.append(target)
    out: list[ReflectedForeignKey] = []
    for referred, columns, targets in groups.values():
        named = [t for t in targets if t is not None]
        referred_columns = named if named else _primary_key(connection, table=referred, schema=schema)
        if referred_columns:
            out.append(ReflectedForeignKey(
                columns=columns, referred_schema=referred_schema, referred_table=referred,
                referred_columns=referred_columns,
            ))
    return out


def _unique_sets(connection: CatalogConnection | None, *, table: str, schema: str, origin: str) -> list[list[str]]:
    """Unique column sets of the non-partial indexes of ``origin`` (``u`` constraint, ``c`` created index); an
    index with an expression member constrains no column set."""
    sets: list[list[str]] = []
    for name, unique, index_origin, partial in _pragma(
        connection, "pragma_index_list", table, schema, columns=["name", "unique", "origin", "partial"],
    ):
        if not unique or partial or index_origin != origin:
            continue
        members = _pragma(
            connection, "pragma_index_xinfo", name, schema, columns=["cid", "name"],
            where=exp.EQ(this=exp.column(exp.to_identifier("key", quoted=True)), expression=exp.Literal.number(1)),
            order_by=["seqno"],
        )
        if members and all(cid >= 0 and column is not None for cid, column in members):
            sets.append([column for _, column in members])
    return sets


_DATE_CAST_TYPES = frozenset({exp.DataType.Type.DATE, exp.DataType.Type.DATE32})
_PLAIN_TIMESTAMP_CASTS = frozenset({
    exp.DataType.Type.TIMESTAMP, exp.DataType.Type.DATETIME, exp.DataType.Type.TIMESTAMPNTZ,
})


#: The date functions reading a ``'now'`` time value: as sqlglot types them, and as it leaves them anonymous.
_NOW_FUNCTIONS = (exp.Date, exp.TsOrDsToDate, exp.TsOrDsToTimestamp, exp.TimeStrToTime)
_NOW_CALLS = frozenset({"date", "time", "datetime", "julianday", "unixepoch", "strftime", "timediff"})


_DATETIME_TYPES = (DType.DATETIME, DType.TIMESTAMP, DType.TIMESTAMPNTZ, DType.TIMESTAMPTZ, DType.TIMESTAMPLTZ)
#: The function a cast to each type is: a ``CAST`` to any of them has NUMERIC affinity.
_CAST_FUNCTIONS = (((DType.DATE,), "DATE"), (_DATETIME_TYPES, "DATETIME"), ((DType.TIME,), "TIME"),
                   ((DType.JSON, DType.JSONB), "JSON"))


def _cast_as_function(gen: Generator, expression: Expr, original: Callable[[Generator, Expr], str]) -> str:
    """``DATE(x)``, ``DATETIME(x)``, ``TIME(x)`` or ``JSON(x)`` for a cast to that type."""
    assert isinstance(expression, exp.Cast)
    for types, function in _CAST_FUNCTIONS:
        if expression.is_type(*types):
            return gen.func(function, expression.this)
    return original(gen, expression)


#: Units SQLite's own modifiers roll past month-end in (``'floor'`` clamps only from 3.46).
_MONTH_UNITS = ("MONTH", "QUARTER", "YEAR")


def _amount_and_unit(expression: exp.DateAdd) -> tuple[Expr, Expr | None, str]:
    """A date addition's amount, unit and unit name (singular, upper case)."""
    unit, amount = expression.args.get("unit"), expression.expression
    if isinstance(amount, exp.Interval):
        unit, amount = unit or amount.unit, amount.this
    return amount.unnest(), unit, unit.name.upper().removesuffix("S") if unit else ""


def _date_modifier(gen: Generator, *, amount: Expr, unit: Expr | None, unit_name: str) -> Expr:
    """The date-function modifier ``'<n> <unit>'`` of a move by days or less."""
    if unit_name == "WEEK":
        amount, unit = binop(exp.Mul, left=amount, right=exp.Literal.number(7)), exp.var("DAY")
    return _spelled_modifier(gen, amount.unnest(), unit=unit)


def _clamped_move(base: Expr, *, amount: Expr, unit_name: str) -> Expr:
    """``slayer_date_add``: a month-based move clamped at month-end on every SQLite build."""
    count = exp.cast(amount, DType.INT) if amount.is_string else amount
    return anon("slayer_date_add", base, count, exp.Literal.string(unit_name.lower()))


def _spelled_modifier(gen: Generator, modifier: Expr, *, unit: Expr | None) -> Expr:
    """``'<n> <unit>'``, or ``(n) || ' <unit>'`` for a computed ``n``."""
    constant = isinstance(modifier, exp.Literal) or (isinstance(modifier, exp.Neg) and modifier.this.is_number)
    if unit and not constant:
        return exp.DPipe(this=exp.paren(modifier), expression=exp.Literal.string(f" {unit.name}"))
    value = modifier.name if modifier.is_string else gen.sql(modifier)
    return exp.Literal.string(f"{value} {unit.name}" if unit else value)


def _date_addition(gen: Generator, expression: Expr, _original: Callable[[Generator, Expr], str]) -> str:
    """``DATE``, ``TIME`` or ``DATETIME`` of the moved value, by the result's type and unit: ``DATE`` drops the time."""
    assert isinstance(expression, exp.DateAdd)
    base = expression.this
    amount, unit, unit_name = _amount_and_unit(expression)
    if expression.is_type(DType.DATE, DType.DATE32):
        function = "DATE"
    elif expression.is_type(DType.TIME, DType.TIMETZ):
        function = "TIME"
    elif (expression.is_type(*exp.DataType.TEMPORAL_TYPES) or unit_name in ("HOUR", "MINUTE", "SECOND")
          or isinstance(base, exp.CurrentTimestamp) or base.is_type(*_DATETIME_TYPES)):
        function = "DATETIME"
    else:
        function = "DATE"
    if unit_name in _MONTH_UNITS:
        return gen.func(function, _clamped_move(base, amount=amount, unit_name=unit_name))
    return gen.func(function, base, _date_modifier(gen, amount=amount, unit=unit, unit_name=unit_name))


class SqliteDialect(SqlDialect):
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {exp.Cast: _cast_as_function, exp.DateAdd: _date_addition}
    correlated_reads: CorrelatedReads = CorrelatedReads.DERIVED_TABLE
    greatest_date_sql: ClassVar[str] = "'9999-12-31'"
    greatest_timestamp_sql: ClassVar[str] = "'9999-12-31 23:59:59.999999'"
    enforces_unique_keys: ClassVar[bool] = True
    name_equality: ClassVar[NameEquality] = NameEquality.uniform("ascii")
    sqlglot_name: str = "sqlite"
    database_name: ClassVar[str] = "SQLite"
    type_probe_rows: ClassVar[int] = 1
    # Any type name is a column affinity on SQLite.
    vendor_cast_types: ClassVar[frozenset[DType]] = VENDOR_ONLY_CAST_TYPES
    ds_type_aliases: frozenset[str] = frozenset({"sqlite"})
    tier1: ClassVar[bool] = True
    sa_backend_names: frozenset[str] = frozenset({"sqlite"})
    probes_integer_affinity: bool = True
    temporal_text_compatible: bool = True
    cursor_reports_types: bool = False
    explain_prefix: str | None = "EXPLAIN QUERY PLAN"
    log10_native: bool = True
    log2_native: bool = True
    # Numeric affinity stores INTEGER/REAL — nothing exact to preserve.
    exact_decimal_native: bool = False
    max_identifier_bytes: int | None = None  # unbounded
    url_scheme: str | None = "sqlite"
    result_census_rows: int | None = PROBE_SCAN_CAP + 1

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``slayer_convert_tz(v, S, Q)``; an instant's text carries its offset (UTC when it carries none)."""
        return exp.Anonymous(this=CONVERT_TZ_FUNCTION,
                             expressions=[value, zone_name(source or ZoneInfo("UTC")), zone_name(target)])

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return exp.Literal.string(f"{iso_text(value)}+00:00")

    # Structure comes from SQLite's own catalog, scoped to the table's schema (none is ``main``), never the Inspector.
    def reflect_columns(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        table: str, schema: str | None, catalog: str | None,  # NOSONAR(S1172) — hook signature
    ) -> list[ReflectedColumn]:
        """``pragma_table_xinfo``'s columns, hidden ones skipped, typed by SQLite's affinity rules."""
        rows = _pragma(
            connection, "pragma_table_xinfo", table, schema or "main", columns=["name", "type", "hidden", "notnull"],
            order_by=["cid"],
        )
        return [
            column_from_sa_type(
                name=name,
                sa_type=_SA_SQLITE._resolve_type_affinity(  # pyright: ignore[reportPrivateUsage]
                    (_GENERATED_TYPE_WORDS.sub("", declared) if hidden else declared).upper().strip(),
                ),
                zoned_types=self.zoned_timestamp_db_types, json_types=self.json_db_types, sa_dialect=_SA_SQLITE,
                nullable={0: True, 1: False}.get(notnull),
            )
            for name, declared, hidden, notnull in rows
            if hidden != 1
        ]

    def reflect_table_keys(
        self, *, connection: CatalogConnection | None, inspector: Any,  # NOSONAR(S1172) — hook signature
        table: str, schema: str | None, catalog: str | None,  # NOSONAR(S1172) — hook signature
    ) -> TableKeys:
        """PK, FKs and unique key sets from SQLite's own catalog; each read best-effort, a failure listed. A primary
        key SQLite does not keep non-NULL is a unique set."""
        scope = schema or "main"

        def read(what: str, fn: Callable[[], list[Any]]) -> tuple[list[Any], KeyReadFailure | None]:
            return best_effort(fn, connection=connection, default=[], table=table, what=what)

        (primary_key, demoted), pk_failure = best_effort(
            lambda: _split_primary_key(connection, table=table, schema=scope),
            connection=connection, default=([], []), table=table, what="primary key",
        )
        return keys_of_reads(
            primary_key=(primary_key, pk_failure),
            foreign_keys=read("foreign keys", lambda: _foreign_keys(
                connection, table=table, schema=scope, referred_schema=schema,
            )),
            unique_sets=[
                (demoted, None),
                read("unique constraints", lambda: _unique_sets(connection, table=table, schema=scope, origin="u")),
                read("unique indexes", lambda: _unique_sets(connection, table=table, schema=scope, origin="c")),
            ],
        )

    def result_census_select(self, columns: Sequence[str]) -> list[Expression]:
        """``COUNT(*)``, then each column's :func:`census_counts`."""
        counts = [c for name in columns for c in census_counts(exp.column(exp.to_identifier(name, quoted=True)))]
        return [exp.Count(this=exp.Star()), *counts]

    def result_census_types(
        self, *, columns: Sequence[str], row: Sequence[Any] | None,
    ) -> dict[str, ResultColumnType]:
        values = list(row) if row else [0] * (1 + 5 * len(columns))
        return {
            name: ResultColumnType(type=_census_verdict(
                StorageCensus.of(n_rows=values[0], counts=values[1 + 5 * i: 6 + 5 * i]),
            ))
            for i, name in enumerate(columns)
        }

    def declared_types_select(self, sources: Sequence[ColumnSource]) -> Expression | None:
        """The declared type of each plain column read: a stored time of day is text to the census."""
        name, declared = (exp.column(exp.to_identifier(c, quoted=True)) for c in ("name", "type"))
        selects = []
        for source in sources:
            # No schema: SQLite resolves the table as the statement does.
            schema = [] if source.schema_name is None else [lit(source.schema_name)]
            columns = exp.Table(this=anon("pragma_table_xinfo", lit(source.table), *schema))
            if source.result is None or source.column is None:
                selects.append(exp.select(name.copy(), declared.copy()).from_(columns))
                continue
            same = exp.EQ(this=exp.Lower(this=name.copy()), expression=lit(source.column.lower()))
            selects.append(exp.select(lit(source.result).as_("name"), declared.copy()).from_(columns).where(same))
        if not selects:
            return None
        query = selects[0]
        for select in selects[1:]:
            query = exp.union(query, select, distinct=False)
        return query

    def declared_result_types(self, rows: Sequence[Sequence[Any]]) -> dict[str, ResultColumnType]:
        """A result's time-of-day type when every column it may read declares that type; else the census decides."""
        found: dict[str, set[DataType | None]] = {}
        for result, declared in rows:
            found.setdefault(str(result), set()).add(time_of_day_type(str(declared or "")))
        agreed = {result: next(iter(kinds)) for result, kinds in found.items() if len(kinds) == 1}
        return {result: ResultColumnType(type=kind) for result, kind in agreed.items() if kind is not None}

    regex_flavour: ClassVar[Optional[RegexFlavour]] = PYTHON
    json_db_types: ClassVar[frozenset[str]] = frozenset()
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    extremum_propagates_null: ClassVar[bool] = True

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        """SQLite lacks the padding, reversing, repeating and separator functions: registered ones stand in."""
        if fn in ("lpad", "rpad"):
            return anon(f"slayer_{fn}", *args, *([] if len(args) > 2 else [lit(" ")]))
        if fn in ("reverse", "repeat", "concat_ws"):
            return anon(f"slayer_{fn}", *args)
        return super().build_text_call(fn, args)

    def code_point_char(self, n: Expression) -> Expression:
        return anon("CHAR", n)

    def first_code_point(self, s: Expression) -> Expression:
        return case((exp.EQ(this=s.copy(), expression=lit("")), lit(0)), default=anon("UNICODE", s))

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        return anon("slayer_split_part", value, delimiter, lit(index))

    def build_math_call(self, fn: MathFn, args: tuple[Expression, ...]) -> Expression:
        """Math functions are registered (SQLite builds may lack them); the domain guards stay."""
        if fn in ("asin", "acos"):
            inside = exp.Between(this=args[0].copy(), low=lit(-1), high=lit(1))
            return case((inside, anon(f"slayer_{fn}", args[0])))
        if fn == "div":
            return super().build_math_call(fn, args)
        return anon(f"slayer_{fn}", *args)

    def truncate(self, value: Expression) -> Expression:
        return anon("slayer_trunc", value)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,
    ) -> Optional[Expression]:
        """``ROUND`` ignores a negative digits argument and rounds a REAL just below a tie up: a registered one stands
        in unless the digits are known non-negative and the value is exact."""
        known = literal_int(digits)
        native = not floating and known is not None and known >= 0
        return None if native else anon("slayer_round", value, digits)

    def build_trunc(self, value: Expression, digits: Expression, *, integer: bool) -> Expression:  # NOSONAR(S1172) — hook signature
        return anon("slayer_trunc", value, digits)

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("slayer_regexp_count", value, self.regex_text(pattern), lit("i" if case_insensitive else ""))

    def extremum_call(self, fn: ExtremumFn, args: tuple[Expression, ...]) -> Expression:
        """Scalar ``MAX`` / ``MIN``."""
        return anon("MAX" if fn == "greatest" else "MIN", *args)

    def build_modulo(self, left: Expression, right: Expression, integer: bool) -> Expression:
        """``%`` truncates real operands to integers first; non-integers use ``fmod``."""
        if integer:
            return super().build_modulo(left, right, integer)
        return anon("slayer_fmod", left, right)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("slayer_regexp_like", value, self.regex_text(pattern), lit("i" if case_insensitive else ""))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        return anon("slayer_regexp_extract", value, self.regex_text(pattern), lit(group))

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        portable = "".join(
            f"\\{p.index}" if isinstance(p, RegexGroupRef) else p.replace("\\", "\\\\") for p in replacement.parts
        )
        return anon("slayer_regexp_replace", value, self.regex_text(pattern), lit(portable),
                    lit("i" if case_insensitive else ""))

    def build_like(
        self, value: Expression, pattern: LikePattern | Expression, case_insensitive: bool,
    ) -> Expression:
        """``LIKE`` is ``GLOB`` over the converted pattern (case-sensitive whatever the collation);
        ``ILIKE`` is SQLite's own case-insensitive ``LIKE``."""
        if case_insensitive:
            return super().build_like(value, pattern, case_insensitive)
        text = lit(_like_source(pattern)) if isinstance(pattern, LikePattern) else pattern.copy()
        return exp.Glob(this=value.copy(), expression=anon("slayer_like_glob", text))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        kind, read = self._json_parts(value, path)
        text = case(
            (exp.In(this=kind, expressions=[lit("true"), lit("false")]), kind.copy()),
            (exp.In(this=kind.copy(), expressions=[lit("text"), lit("integer"), lit("real")]),
             exp.Cast(this=read, to=exp.DataType.build("TEXT"))),
        )
        return case((anon("JSON_VALID", value), text))

    def build_json_value_as(
        self, value: Expression, path: JsonPath, native: bool, to: exp.DataType, target: DataType,
    ) -> Expression:
        """A JSON number or boolean converts directly (never through its text); a JSON string by ``TRY_CAST``. An
        integer past int64 extracts as a REAL: it is out of range."""
        kind, read = self._json_parts(value, path)
        from_text = (exp.EQ(this=kind.copy(), expression=lit("text")), self.build_try_cast(read.copy(), to))
        direct: list = []
        if target is DataType.INTEGER:
            from_text = (from_text[0], self.build_integer_try_cast(read.copy(), to, source=None))
            exact = exp.EQ(this=anon("TYPEOF", read.copy()), expression=lit("integer"))
            direct = [(exp.And(this=exp.EQ(this=kind.copy(), expression=lit("integer")), expression=exact),
                       self.build_integer_try_cast(read.copy(), to, source=DataType.INTEGER)),
                      (exp.EQ(this=kind.copy(), expression=lit("real")),
                       self.build_integer_try_cast(read.copy(), to, source=DataType.FLOAT))]
        elif target.kind is TypeKind.DOUBLE:
            direct = [(exp.In(this=kind.copy(), expressions=[lit("integer"), lit("real")]),
                       exp.Cast(this=read.copy(), to=exp.DataType.build("REAL")))]
        elif target is DataType.BOOLEAN:
            direct = [(exp.EQ(this=kind.copy(), expression=lit("true")), lit(1)),
                      (exp.EQ(this=kind.copy(), expression=lit("false")), lit(0))]
        elif target is DataType.STRING:
            return self.build_json_value(value, path, native)
        return case((anon("JSON_VALID", value), case(*direct, from_text)))

    def _json_parts(self, value: Expression, path: JsonPath) -> tuple[Expression, Expression]:
        text = lit(path.text)
        return anon("JSON_TYPE", value, text), anon("JSON_EXTRACT", value, text)

    def cast_type_supported(self, data_type: exp.DataType) -> bool:
        """A time of day only unzoned, and a timestamp only unzoned and without precision: SQLite keeps no other."""
        t = data_type.this
        if t is exp.DataType.Type.TIME:
            return (time_precision(data_type) or 0) <= 6
        if t in exp.DataType.TEMPORAL_TYPES and t not in _DATE_CAST_TYPES:
            return t in _PLAIN_TIMESTAMP_CASTS and not data_type.expressions
        return super().cast_type_supported(data_type)

    def build_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """A timestamp or boolean cast converts as ``TRY_CAST`` does: a plain cast collapses a date text to its year
        and reads a numeric prefix."""
        if to.this in _PLAIN_TIMESTAMP_CASTS or to.is_type(exp.DataType.Type.BOOLEAN):
            return self.build_try_cast(value, to)
        return super().build_cast(value, to)

    time_of_day_parts: ClassVar[bool] = True
    rounds_time_precision: ClassVar[bool] = True

    def build_time_literal(self, value: time) -> Expression:
        """A time of day lives in canonical ISO text here."""
        return lit(_time_text(value))

    def build_current_time(self) -> Expression:
        return anon("slayer_time_cast", self.build_current_timestamp(), lit(6))

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        """Converts as ``TRY_CAST`` does: text that names no time of day is NULL."""
        digits = time_precision(to)
        return anon("slayer_time_cast", as_text(value), lit(6 if digits is None else digits))

    def build_time_text(self, value: Expression) -> Expression:
        return trimmed_fraction(value)

    def read_time_of_day(self, column: Expression) -> Expression:
        return anon("slayer_time_text", column)

    def build_decimal_cast(
        self, value: Expression, to: exp.DataType, *, precision: int, scale: int, source: Optional[DataType],
        try_: bool,
    ) -> Expression:
        """Converts as ``TRY_CAST`` does: there is no fixed-point type here."""
        return anon("slayer_cast_decimal", value, lit(precision), lit(scale))

    # A ``Decimal`` is decimal text carrying the ``SLAYER_DECIMAL`` collation, computed by registered functions.
    def read_decimal(self, column: Expression) -> Expression:
        """Canonical decimal text, NULL for text that is not a number."""
        return self.carry_decimal(anon("slayer_dec", column))

    def carries_decimal(self, value: Expression) -> bool:
        return isinstance(value, exp.Collate) and value.expression.name == DECIMAL_COLLATION

    def carry_decimal(self, value: Expression) -> Expression:
        if isinstance(value, exp.Collate):
            return value
        return exp.Collate(this=value, expression=exp.Var(this=DECIMAL_COLLATION))

    def decimal_as_float(self, value: Expression) -> Expression:
        """A bare number literal is a REAL already."""
        if isinstance(value, exp.Literal) and not value.is_string:
            return value
        return exp.Cast(this=value, to=exp.DataType.build("REAL"))

    def exact_decimal_literal(self, literal: Expression, value: Decimal) -> Expression:
        return lit(format(value, "f"))

    def build_decimal_arithmetic(self, op: DecimalArithmeticOp, operands: Sequence[Expression]) -> Optional[Expression]:
        if len(operands) == 1:
            return anon("slayer_dec_neg", operands[0]) if op == "-" else operands[0]
        result = operands[0]
        for operand in operands[1:]:
            result = anon(_DECIMAL_ARITHMETIC[op], result, operand)
        return result

    def build_decimal_comparison(
        self, op: DecimalComparisonOp, left: Expression, right: Expression,
    ) -> Optional[Expression]:
        if op in NULL_SAFE_COMPARISON_OPS:
            distinct = int(op == "is distinct from")
            return exp.EQ(this=anon("slayer_dec_distinct", left, right), expression=lit(distinct))
        return _COMPARISONS[op](anon("slayer_dec_cmp", left, right))

    def build_decimal_scalar(self, name: DecimalScalarName, args: Sequence[Expression]) -> Optional[Expression]:
        if name in ("round", "trunc"):
            return anon(f"slayer_dec_{name}", args[0], args[1] if len(args) > 1 else lit(0))
        if name == "mod":
            return anon("slayer_dec_mod", *args)
        return anon(f"slayer_dec_{'ceil' if name == 'ceiling' else name}", args[0])

    def build_decimal_aggregate(self, name: DecimalAggregateName, value: Expression) -> Optional[Expression]:
        return anon(f"slayer_dec_{name}", value) if name in ("sum", "min", "max") else None

    def build_decimal_quotient(
        self, dividend: Expression, divisor: Expression, *, digits: int, truncate: bool,
    ) -> Expression:
        return anon("slayer_dec_quotient", dividend, divisor, lit(digits), lit(int(truncate)))

    def decimal_cells(self, rows: list[dict[str, Any]], *, columns: Sequence[str]) -> list[dict[str, Any]]:
        """Each ``Decimal`` cell's text (or a number numeric affinity stored) as a decimal value."""
        if not columns:
            return rows
        return [{**row, **{c: decimal_of(row[c]) for c in columns if c in row}} for row in rows]

    def declared_cast_type(self, dt: Optional[DataType]) -> Optional[DataType]:
        """No DATE / TIMESTAMP cast: under numeric affinity it collapses a text date to its year."""
        if dt in TEMPORAL_DATATYPES:
            return None
        return dt

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        return exp.Anonymous(this="slayer_try_cast", expressions=[
            as_text(value), exp.Literal.string(slayer_type_of(to)[0].value),
        ])

    def build_integer_try_cast(self, value: Expression, to: exp.DataType, *, source: Optional[DataType]) -> Expression:
        """Every integer is 64-bit here: a narrower type's range is checked; a number (a ``Decimal``'s text
        included) is read as itself."""
        low, high = NARROW_INTEGER_BOUNDS.get(to.this, (_INT64_MIN, _INT64_MAX))
        if source is DataType.FLOAT:
            return anon("slayer_try_cast", value, lit(low), lit(high), lit(1))
        return anon("slayer_try_cast", as_text(value) if source is None else value, lit(low), lit(high))

    def build_null_safe_eq(
        self, left: Expression, right: Expression,
    ) -> Expression:
        """Bare ``IS``: ``IS NOT DISTINCT FROM`` needs SQLite ≥ 3.39."""
        return exp.Is(this=left, expression=right)

    def build_date_trunc(
        self, *, col_expr: Expression, granularity: TimeGranularity, operand: DataType,
    ) -> Expression:
        """STRFTIME text, ``YYYY-MM-DD`` for a DATE bucket and ``YYYY-MM-DD HH:MM:SS`` for a TIMESTAMP one,
        whatever the stored spelling; a CASE for quarter, a weekday modifier for week."""
        midnight = "" if bucket_type(operand, granularity) is DataType.DATE else " 00:00:00"
        day = f"%Y-%m-%d{midnight}"
        if granularity == TimeGranularity.WEEK:
            # weekday 0 = Sunday on or after; back up to that week's Monday.
            return _strftime(day, col_expr, "weekday 0", "-6 days")
        if granularity == TimeGranularity.WEEK_SUNDAY:
            return super().build_date_trunc(col_expr=col_expr, granularity=granularity, operand=operand)
        if granularity == TimeGranularity.QUARTER:
            return exp.DPipe(this=_strftime("%Y-", col_expr), expression=exp.Case(
                ifs=[
                    exp.If(
                        this=exp.LTE(
                            this=exp.Cast(this=_strftime("%m", col_expr), to=exp.DataType.build("INTEGER")),
                            expression=exp.Literal.number(last_month),
                        ),
                        true=exp.Literal.string(start + midnight),
                    )
                    for last_month, start in ((3, "01-01"), (6, "04-01"), (9, "07-01"))
                ],
                default=exp.Literal.string("10-01" + midnight),
            ))
        fmt_map = {
            TimeGranularity.YEAR: f"%Y-01-01{midnight}",
            TimeGranularity.MONTH: f"%Y-%m-01{midnight}",
            TimeGranularity.DAY: day,
            TimeGranularity.HOUR: "%Y-%m-%d %H:00:00",
            TimeGranularity.MINUTE: "%Y-%m-%d %H:%M:00",
            TimeGranularity.SECOND: "%Y-%m-%d %H:%M:%S",
        }
        return _strftime(fmt_map[granularity], col_expr)

    def demote_to_date(self, expr: Expression) -> Expression:
        return exp.Anonymous(this="DATE", expressions=[expr])

    def build_temporal_comparands(self, left: Expression, right: Expression) -> tuple[Expression, Expression]:
        """Both sides as microsecond ISO text: equal instants compare equal whatever their stored spelling."""
        return _timestamp_text(left), _timestamp_text(right)

    def promote_to_timestamp(self, expr: Expression) -> Expression:
        return exp.Anonymous(this="DATETIME", expressions=[expr.copy()])

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        """SQLite stores dates as text: a plain ISO literal compares and parses like a stored value."""
        return exp.Literal.string(iso_text(value))

    def build_current_timestamp(self) -> Expression:
        return exp.CurrentTimestamp()

    def database_clock(self, node: Expr) -> Optional[ClockCall]:
        """A date function's ``'now'`` time value reads the clock in UTC."""
        if isinstance(node, exp.Literal) and node.is_string and str(node.this).strip().lower() == "now" and (
                isinstance(node.parent, _NOW_FUNCTIONS) or (isinstance(node.parent, exp.Anonymous)
                                                            and str(node.parent.this).lower() in _NOW_CALLS)):
            return ClockCall(name="now", local=False)
        return super().database_clock(node)

    def build_temporal_comparison(
        self, *, op: TemporalComparisonOp, operand: Expression, value: date,
    ) -> Expression:
        """A midnight ``>=`` / ``<`` bound compares as date text (sargable); anything else
        compares as microsecond ISO text, independent of the stored spelling."""
        day = value.date() if isinstance(value, datetime) else value
        instant = value if isinstance(value, datetime) else datetime(day.year, day.month, day.day)
        if op in (">=", "<") and instant.time() == datetime.min.time():
            return COMPARISON_NODES[op](this=operand, expression=exp.Literal.string(day.isoformat()))
        return COMPARISON_NODES[op](
            this=_timestamp_text(operand),
            expression=exp.Literal.string(instant.isoformat(sep=" ", timespec="microseconds")),
        )

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """STRFTIME components; ISO week/year via the week's Thursday (no ``%V``/``%G`` before 3.46)."""
        if part is DatePart.QUARTER:
            return exp.IntDiv(this=exp.Paren(this=exp.Add(
                this=_strftime_int("%m", expr), expression=exp.Literal.number(2),
            )), expression=exp.Literal.number(3))
        if part is DatePart.DAY_OF_WEEK:
            return exp.Add(this=exp.Paren(this=_days_since_monday(expr)), expression=exp.Literal.number(1))
        if part is DatePart.MILLISECOND:
            # ``YYYY-MM-DD HH:MM:SS.ffffff``: the first three fraction digits, truncated (``%f`` rounds).
            digits = exp.Substring(this=_timestamp_text(expr), start=lit(21), length=lit(3))
            return exp.Cast(this=digits, to=exp.DataType.build("INTEGER"))
        if part in (DatePart.WEEK, DatePart.ISO_YEAR):
            # Thursday of the ISO week: its year is the ISO year, its day-of-year fixes the week.
            thursday = exp.Anonymous(this="DATE", expressions=[expr, exp.DPipe(
                this=exp.Paren(this=exp.Sub(
                    this=exp.Literal.number(3), expression=exp.Paren(this=_days_since_monday(expr)),
                )),
                expression=exp.Literal.string(" days"),
            )])
            if part is DatePart.ISO_YEAR:
                return _strftime_int("%Y", thursday)
            return exp.Add(
                this=exp.IntDiv(this=exp.Paren(this=exp.Sub(
                    this=_strftime_int("%j", thursday), expression=exp.Literal.number(1),
                )), expression=exp.Literal.number(7)),
                expression=exp.Literal.number(1),
            )
        return _strftime_int(_STRFTIME_PARTS[part], expr)

    def epoch_part(self, expr: Expression) -> Expression:
        """Whole seconds by ``%s`` of the fraction-free text (``%s`` rounds), plus the ``.ffffff`` fraction."""
        text = _timestamp_text(expr.copy())
        fraction = exp.Cast(this=exp.Substring(this=text, start=lit(20), length=lit(7)), to=exp.DataType.build("REAL"))
        seconds = _strftime("%s", exp.Substring(this=text.copy(), start=lit(1), length=lit(19)))
        return exp.Add(this=exp.Cast(this=seconds, to=exp.DataType.build("REAL")), expression=fraction)

    def _day_gap(self, *, start: Expression, end: Expression) -> Expression:
        def julian(e: Expression) -> Expression:
            return exp.Anonymous(this="JULIANDAY", expressions=[exp.Anonymous(this="DATE", expressions=[e])])
        return exp.Cast(this=exp.Sub(this=julian(end), expression=julian(start)), to=exp.DataType.build("INTEGER"))

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        return exp.Sub(this=_strftime_int("%s", end), expression=_strftime_int("%s", start))

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """The ``slayer_date_add`` UDF: SQLite's own modifiers overflow past month-end."""
        return exp.Anonymous(this="slayer_date_add", expressions=[
            expr.copy(), count.copy(), exp.Literal.string(unit.value),
        ])

    def frame_time_operand(self, expr: Expression) -> Expression:
        """DATETIME-wrap: a bare-date text sorts before the same day's DATETIME frame bound."""
        return exp.Anonymous(this="DATETIME", expressions=[expr])

    def build_median(self, inner: Expression, *, input_type: Optional[DataType] = None) -> Expression:
        """SQLite: ``exp.Median``, emitted as the registered ``PERCENTILE_CONT(x, 0.5)`` UDF."""
        return exp.Median(this=inner.copy())

    def build_percentile(
        self, p: Expression, col_expr: Expression, *, input_type: Optional[DataType] = None,
    ) -> Expression:
        """SQLite: ``percentile_cont(value, p)`` — registered UDF."""
        return exp.PercentileCont(this=col_expr.copy(), expression=p.copy())

    def build_percentile_disc(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType],
    ) -> Expression:
        """SQLite: ``percentile_disc(value, p)`` — registered UDF (a ``Decimal``'s orders by value); a literal ``p``
        passed as text, every digit kept."""
        exact = exp.Literal.string(p.this) if isinstance(p, exp.Literal) and p.is_number else p.copy()
        if input_type is DataType.DECIMAL:
            return anon("slayer_dec_percentile_disc", col_expr.copy(), exact)
        return exp.PercentileDisc(this=col_expr.copy(), expression=exact)

    def rewrite_parsed_ast(self, tree: Expression) -> Expression:
        """Emit JSON extraction in the ``json_extract(...)`` function-call form."""
        return rewrite_sqlite_json_extract(tree)

    slayer_registered_functions: ClassVar[frozenset[str]] = SLAYER_REGISTERED_FUNCTIONS

    def register_udfs(self, dbapi_connection) -> None:
        """Register the Python aggregate / scalar UDFs on the connection."""
        register_sqlite_udfs(dbapi_connection)

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        return file_database_url(datasource)

    def local_database(self, url: URL) -> LocalDatabase:
        """A ``file:`` name is a URI only with ``uri=true``; otherwise SQLite reads it as a literal filename."""
        database = url.database or ""
        if not database or database == _MEMORY:
            return LocalDatabase(kind="memory")
        if str(url.query.get("uri", "")).lower() != "true" or not database.startswith(_FILE_URI):
            return LocalDatabase(kind="file", path=database)
        target, _, params = database[len(_FILE_URI):].partition("?")
        if not target or target == _MEMORY or url.query.get("mode") == "memory" or "mode=memory" in params:
            return LocalDatabase(kind="memory")
        if target.startswith("//"):  # ``file://<authority>/<path>``
            target = "/" + target[2:].partition("/")[2]
        return LocalDatabase(kind="file", path=unquote(target))

    def make_connection_read_only(self, dbapi_connection: Any, *, profile: ServerProfile) -> None:
        """Covers the main, attached and temporary databases alike."""
        dbapi_connection.execute("PRAGMA query_only = ON")


