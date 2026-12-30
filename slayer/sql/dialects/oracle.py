"""OracleDialect: thin-mode ``oracledb``, read-only per session from 23ai and per transaction before."""

from __future__ import annotations

import gc
import re
import socket
import ssl
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from zoneinfo import ZoneInfo
from typing import TYPE_CHECKING, Any, ClassVar, Optional, cast

import sqlalchemy as sa
from sqlalchemy.dialects import oracle as sa_oracle
from sqlalchemy.engine.url import URL, make_url
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression
from sqlglot.generator import Generator
from sqlglot.expressions.datatypes import DType

from slayer.core.format import encode_json
from slayer.core.errors import IdentifierCollisionError, WindowFunctionError
from slayer.core.enums import SUB_DAY_GRANULARITIES, DataType, DatePart, TimeGranularity, TypeKind, kind_of
from slayer.core.granularity import bucket_type
from slayer.core.json_path import JsonPath, json_path_text
from slayer.core.keys import WindowFrameSpec, WindowKey
from slayer.core.regex_pattern import RegexPattern, RegexReplacement
from slayer.sql.dialects.clock_calls import ClockCall
from slayer.sql.dialects._conditions import in_condition_position, is_predicate, number_condition, predicate_number
from slayer.sql._identifier_fit import fit_identifier
from slayer.sql.introduced_names import rename_introduced
from slayer.sql.naming_bijection import encode_quotes
from slayer.sql.dialects.schema_names import listing_has, needs_quotes, persisted_schema_location
from slayer.sql import connection_policy
from slayer.sql.dialects.base import (
    renamed,
    GeneratorPin, binop, integer_division,
    CorrelatedReads,
    _INTERVAL_UNITS,
    DEFAULT_DECIMAL_PRECISION,
    FALSE_WORDS,
    INT64_BOUNDS,
    SET_TRANSACTION_READ_ONLY,
    TRUE_WORDS,
    WIDE_INTEGER_BOUNDS,
    PORTABLE_LIBRARY,
    AngleFn,
    IdentifierFolding,
    NativeFn,
    ServerProfile,
    MathFn,
    SqlDialect,
    StatAgg1Name,
    TextFn,
    anon,
    any_null,
    as_text,
    decimal_parts,
    case,
    is_not_null,
    is_null,
    iso_text,
    lit,
    pad_fill,
    time_precision,
    trimmed_fraction,
)
from slayer.sql.dialects.connection import referenced, refusal, require, require_one, unverified_tls, url_option
from slayer.sql.dialects.drivers import import_driver
from slayer.sql.dialects.patterns import ORACLE, RegexFlavour
from slayer.sql.dialects.reflection import (
    CatalogConnection,
    NameEquality,
    ReflectedColumn,
    ResultColumnType,
    SchemaLocation,
    TableLocation,
    call,
    clean_comment,
    col,
    eq_literal,
    fetch,
    is_untyped_sa_type,
    recover,
    relation,
)

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

_TCPS = "tcps"
_DEFAULT_PORT = 1521
#: The first release with a session read-only mode.
_SESSION_READ_ONLY_MAJOR = 23
_SESSION_READ_ONLY = "ALTER SESSION SET READ_ONLY = TRUE"
_REJECTED_CREDENTIALS = "ORA-01017"
#: A connect descriptor's host-name matching switch; oracledb reads any value but these as off.
_DN_MATCH = re.compile(r"SSL_SERVER_DN_MATCH\s*=\s*([^)\s]*)", re.IGNORECASE)
_DN_MATCH_ON = frozenset({"on", "yes", "true"})
_PROTOCOL = re.compile(r"PROTOCOL\s*=\s*([^)\s]*)", re.IGNORECASE)
_VERSION = re.compile(r"\s*(\d+)\.(\d+)\.(\d+)")
#: Releases whose forms differ: 21c (``ANY_VALUE``, ``INTERSECT ALL``), 23ai (``BOOLEAN``, ``VALUES``).
_ORACLE_21 = (21, 0, 0)
_ORACLE_23 = (23, 0, 0)
#: How many object levels below a thin connection its socket may sit (2 in oracledb 2 and 3).
_SOCKET_DEPTH = 4
#: A name Oracle reads unquoted, upper-casing it: a letter of any script, then letters, digits, ``_``, ``$``, ``#``.
_PLAIN_IDENTIFIER = re.compile(r"[^\W\d_][\w$#]*")
_SA_ORACLE = sa_oracle.dialect()
#: The one-row source no CTE or local table named ``dual`` captures.
_DUAL = "SYS.DUAL"
_CURRENT_SCHEMA_SQL = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM SYS.DUAL"


#: An exact numeric type name, spaces removed, with its precision and scale.
_NUMBER = re.compile(r"(?:NUMBER|NUMERIC|DECIMAL|DEC)(?:\((\d+|\*)(?:,(-?\d+))?\))?")
_DAY_FREE_INTERVAL = re.compile(r"INTERVAL DAY\(0\) TO SECOND(?:\(\d\))?")
_ZONED = re.compile(r"TIMESTAMP(?:\(\d\))? WITH (?:LOCAL )?TIME ZONE")
_TEXT_TYPES = frozenset({"VARCHAR2", "NVARCHAR2", "VARCHAR", "CHAR", "NCHAR", "CLOB", "NCLOB", "LONG", "CHARACTER"})
_FLOAT_TYPES = frozenset({"BINARY_FLOAT", "BINARY_DOUBLE", "FLOAT", "DOUBLE PRECISION", "REAL"})
_INTEGER_TYPES = frozenset({"INTEGER", "INT", "SMALLINT"})
#: A thin-mode description's type code (its name less ``DB_TYPE_``) → the Oracle type name it reports.
_DESCRIBED_NAMES = {
    "VARCHAR": "VARCHAR2", "NVARCHAR": "NVARCHAR2", "TIMESTAMP_TZ": "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMP_LTZ": "TIMESTAMP WITH LOCAL TIME ZONE", "LONG_VARCHAR": "LONG", "BINARY_INTEGER": "INTEGER",
}


#: A timestamp literal's format: every fraction length, none included, reads through ``FF6``.
_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
_TRUNC_MASKS = {
    TimeGranularity.MINUTE: "MI", TimeGranularity.HOUR: "HH", TimeGranularity.DAY: "DD", TimeGranularity.WEEK: "IW",
    TimeGranularity.MONTH: "MM", TimeGranularity.QUARTER: "Q", TimeGranularity.YEAR: "YYYY",
}
#: Date parts ``EXTRACT`` lacks, read through their numeric ``TO_CHAR`` masks (independent of NLS settings).
_TO_CHAR_PARTS = {DatePart.QUARTER: "Q", DatePart.WEEK: "IW", DatePart.DAY_OF_YEAR: "DDD", DatePart.ISO_YEAR: "IYYY"}


def _trunc(value: Expression, mask: str) -> Expression:
    """``TRUNC(value, mask)`` as written: sqlglot respells a ``DateTrunc`` mask (``'Q'`` as ``'QUARTER'``, ORA-01821)."""
    return anon("TRUNC", value, exp.Literal.string(mask))


def _seconds(amount: Expression) -> Expression:
    return anon("NUMTODSINTERVAL", amount, exp.Literal.string("SECOND"))


def _interval_seconds(interval: Expression) -> Expression:
    """A day-time interval's length in seconds, its fraction kept."""
    parts = [(field, per) for field, per in (("DAY", 86400), ("HOUR", 3600), ("MINUTE", 60))]
    total: Expression = exp.Extract(this=exp.var("SECOND"), expression=interval.copy())
    for field, per in parts:
        total = exp.Add(this=exp.Mul(this=exp.Extract(this=exp.var(field), expression=interval.copy()),
                                     expression=lit(per)), expression=total)
    return exp.Paren(this=total)


#: A text ``TRY_CAST`` to a date or timestamp reads ISO text (date alone, seconds, a fraction) by this format.
_ISO_TIMESTAMP_MASK = "YYYY-MM-DD HH24:MI:SS.FF6"
_PI = exp.Anonymous(this="ACOS", expressions=[exp.Literal.number(-1)])
#: Characters a delimiter escapes to stand for itself in a regex.
_REGEX_SPECIALS = "\\.^$|?*+()[]{}"
_TEXT_TYPE = exp.DataType.build("VARCHAR2(4000)", dialect="oracle")


#: The date and timestamp types a cast reads ISO text into.
_MOMENT_TYPES = frozenset({
    exp.DataType.Type.DATE, exp.DataType.Type.TIMESTAMP, exp.DataType.Type.DATETIME, exp.DataType.Type.TIMESTAMPNTZ,
})
_UNSIZED_TEXT = frozenset({
    exp.DataType.Type.TEXT, exp.DataType.Type.VARCHAR, exp.DataType.Type.NVARCHAR, exp.DataType.Type.MEDIUMTEXT,
    exp.DataType.Type.LONGTEXT,
})


def _unsized_text(to: exp.DataType) -> bool:
    """A text type without a length: bare ``VARCHAR2`` is invalid (ORA-00906), and a ``CLOB`` cannot be grouped
    (ORA-22849)."""
    return to.this in _UNSIZED_TEXT and not to.expressions


_HOLISTIC_LABELS = {"count_distinct": "COUNT(DISTINCT …)", "median": "MEDIAN", "percentile_cont": "PERCENTILE_CONT"}
#: Windows Oracle refuses without an ORDER BY.
_ORDERED_WINDOWS = frozenset({
    "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead",
    "first_value", "last_value", "nth_value",
})
#: An IEEE double: Oracle's ``DOUBLE PRECISION`` is ``FLOAT(126)``, a ``NUMBER`` (no 1e308, no NaN); sqlglot respells a
#: named ``BINARY_DOUBLE`` as that.
_BINARY_DOUBLE = exp.DataType(this=exp.DataType.Type.USERDEFINED, kind="BINARY_DOUBLE")
_DAY_TO_SECOND = exp.DataType.build("INTERVAL DAY TO SECOND", dialect="oracle")
_TIMESTAMP_6 = exp.DataType.build("TIMESTAMP(6)", dialect="oracle")
_CLOCK_WITHOUT_SECONDS = re.compile(r"\s*\d{1,2}:\d{2}\s*")


_ISO_SHAPE = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}( [0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]{1,6})?)?)?\z"


def _iso_moment(text: Expression) -> Expression:
    """Whether ISO text (date, then optionally ``HH:MM[:SS[.ffffff]]``) names a real moment: the shape, then the
    calendar, each part read only once the shape holds (18c's ``VALIDATE_CONVERSION`` refuses ``JSON_VALUE`` input)."""
    def part(start: int, length: int) -> Expression:
        return exp.ToNumber(this=exp.Substring(this=text.copy(), start=lit(start), length=lit(length)))

    def between(value: Expression, low: int, high: Expression | int) -> Expression:
        return exp.Between(this=value, low=lit(low), high=high if isinstance(high, Expression) else lit(high))

    def clock(start: int, high: int) -> Expression:
        """The clock field at ``start`` is absent or below ``high``."""
        absent = exp.LT(this=exp.Length(this=text.copy()), expression=lit(start))
        return exp.Or(this=absent, expression=between(part(start, 2), 0, high - 1))

    first_day = exp.DateStrToDate(this=exp.DPipe(this=exp.Substring(this=text.copy(), start=lit(1), length=lit(7)),
                                                 expression=lit("-01")))
    last_day = exp.Extract(this=exp.var("DAY"), expression=anon("LAST_DAY", first_day))
    calendar = cast(Expression, exp.and_(between(part(1, 4), 1, 9999), between(part(6, 2), 1, 12)))
    day_and_clock = cast(Expression, exp.and_(between(part(9, 2), 1, last_day), clock(12, 24), clock(15, 60), clock(18, 60)))
    shape = exp.RegexpLike(this=text.copy(), expression=lit(_ISO_SHAPE), flag=lit("c"))
    return exp.EQ(this=case((shape, case((calendar, case((day_and_clock, lit(1)))))), default=lit(0)), expression=lit(1))


def _sign(value: Expression) -> Expression:
    """-1, 0 or 1 by comparison: a ``BINARY_DOUBLE``'s ``SIGN`` is 1 for 0, and garbage on 18c beside a
    ``JSON_VALUE`` in the same statement."""
    return case((exp.GT(this=value.copy(), expression=lit(0)), lit(1)),
                (exp.LT(this=value.copy(), expression=lit(0)), lit(-1)),
                (exp.EQ(this=value.copy(), expression=lit(0)), lit(0)))


def _half_away(value: Expression) -> Expression:
    """``value`` rounded half away from zero in its own type, exactly for a double and a ``NUMBER`` alike."""
    magnitude = exp.Abs(this=value.copy())
    whole = exp.Floor(this=magnitude.copy())
    step = case((exp.GTE(this=exp.Sub(this=magnitude.copy(), expression=whole.copy()), expression=exp.Literal.number("0.5")),
                 lit(1)), default=lit(0))
    return exp.Mul(this=_sign(value), expression=exp.Paren(this=exp.Add(this=whole, expression=step)))


#: 2^32: an integral double splits exactly into whole multiples of it and a remainder below it.
_WORD = 4294967296


def _exact_integer(value: Expression) -> Expression:
    """An integral double as the exact ``NUMBER``: each half converts exactly (a direct cast keeps 17 digits)."""
    high = exp.Floor(this=exp.Div(this=exp.Paren(this=value.copy()), expression=lit(_WORD)))
    low = exp.Sub(this=exp.Paren(this=value.copy()), expression=exp.Mul(this=high.copy(), expression=lit(_WORD)))
    number = exp.DataType.build("NUMBER", dialect="oracle")
    return exp.Paren(this=exp.Add(this=exp.Mul(this=exp.Cast(this=high, to=number), expression=lit(_WORD)),
                                  expression=exp.Cast(this=low, to=number.copy())))


def _decimal_try_cast(text: Expression, *, precision: int, scale: int) -> Expression:
    """Numeric text as ``NUMBER(precision, scale)``, NULL past the precision: a cast with ``DEFAULT … ON CONVERSION
    ERROR`` ignores the type's precision and scale."""
    number = exp.Cast(this=text, to=exp.DataType.build("NUMBER", dialect="oracle"), default=exp.Null())
    rounded = exp.Round(this=number, decimals=lit(scale))
    fits = exp.LT(this=exp.Abs(this=rounded.copy()), expression=lit(10 ** (precision - scale)))
    return case((fits, exp.Cast(this=rounded.copy(), to=exp.DataType.build(f"NUMBER({precision}, {scale})", dialect="oracle"))))


def _text_boolean(text: Expression) -> Expression:
    """Text read as a boolean by its words (any case, spaces ignored); NULL for any other."""
    word = exp.Lower(this=exp.Trim(this=text))

    def among(words: Sequence[str]) -> Expression:
        return exp.In(this=word.copy(), expressions=[lit(w) for w in words])

    return case((among(TRUE_WORDS), exp.true()), (among(FALSE_WORDS), exp.false()))


def _json_text(cell: Any) -> Any:
    return cell if isinstance(cell, str) else encode_json(cell)


def _planned(cell: Any, data_type: DataType) -> Any:
    if data_type is DataType.DATE and isinstance(cell, datetime):
        return cell.date()
    if data_type is DataType.BOOLEAN and type(cell) in (int, Decimal) and cell in (0, 1):
        return bool(cell)
    return cell


def _is_utc_read(value: Expression) -> bool:
    return isinstance(value, exp.Anonymous) and value.name.upper() == "SYS_EXTRACT_UTC"


def _wall_clock(utc: Expression, *, zone: str) -> Expression:
    """The UTC instant ``utc`` (a naive TIMESTAMP) as ``zone``'s wall clock, without a zone."""
    instant = anon("FROM_TZ", exp.Cast(this=utc.copy(), to=exp.DataType.build("TIMESTAMP")), lit("UTC"))
    return exp.Cast(this=exp.AtTimeZone(this=instant, zone=lit(zone)), to=exp.DataType.build("TIMESTAMP"))


def _offset(utc: Expression, *, zone: str) -> Expression:
    """``zone``'s UTC offset at the instant ``utc``, as a day-time interval."""
    return exp.Paren(this=exp.Sub(this=_wall_clock(utc, zone=zone), expression=exp.Paren(this=utc.copy())))


def _wall_instant(wall: Expression, *, zone: str) -> Expression:
    """The UTC instant of ``zone`` wall clock ``wall`` by the Postgres rule (one transition within a day assumed)."""
    day = anon("NUMTODSINTERVAL", lit(1), lit("DAY"))
    before = _offset(exp.Sub(this=wall.copy(), expression=day.copy()), zone=zone)
    after = _offset(exp.Add(this=wall.copy(), expression=day), zone=zone)
    later = exp.Sub(this=wall.copy(), expression=after)
    holds = exp.EQ(this=_offset(later, zone=zone), expression=after.copy())
    return case((holds, later.copy()), default=exp.Sub(this=wall.copy(), expression=before))


def _clock_text(value: Expression) -> Expression:
    """Time-of-day text with ``HH:MM`` padded to ``HH:MM:SS`` (an interval reads no shorter form)."""
    if isinstance(value, exp.Literal) and value.is_string:
        text = value.name.strip()
        return lit(f"{text}:00" if _CLOCK_WITHOUT_SECONDS.fullmatch(text) else text)
    text = exp.Trim(this=_text(value))
    short = exp.RegexpLike(this=text, expression=lit(r"^[0-9]{1,2}:[0-9]{2}$"), flag=lit("c"))
    return case((short, exp.DPipe(this=text.copy(), expression=lit(":00"))), default=text.copy())


def _text(value: Expression) -> Expression:
    return exp.Cast(this=value.copy(), to=_TEXT_TYPE.copy())


def _regex_flags(case_insensitive: bool) -> Expression:
    """Case as asked (never the session's NLS_SORT), ``.`` across newlines."""
    return lit("in" if case_insensitive else "cn")


def _regex_literal(text: Expression) -> Expression:
    """``text`` as a regex matching itself: a literal escaped here, any other value at run time."""
    if isinstance(text, exp.Literal) and text.is_string:
        return lit("".join("\\" + c if c in _REGEX_SPECIALS else c for c in text.name))
    return anon("REGEXP_REPLACE", text, lit(r"([][\.^$|?*+(){}])"), lit(r"\\\1"))


def _nchar(code: Expression) -> Expression:
    return exp.Chr(expressions=[code], charset=exp.var("NCHAR_CS"))


def _reversed(text: Expression) -> Expression:
    """Characters reversed: UTF-16LE bytes reversed are the units reversed in UTF-16BE, each surrogate pair then
    swapped back (one aligned match per unit or pair)."""
    raw = anon("UTL_RAW.REVERSE", anon("UTL_RAW.CAST_TO_RAW", anon("CONVERT", text, lit("AL16UTF16LE"))))
    fixed = anon("REGEXP_REPLACE", anon("RAWTOHEX", raw),
                 lit("(D[C-F][0-9A-F]{2})(D[89AB][0-9A-F]{2})|([0-9A-F]{4})"), lit("\\2\\1\\3"))
    return anon("UTL_I18N.RAW_TO_CHAR", anon("HEXTORAW", fixed), lit("AL16UTF16"))


def _joined(separator: Expression, values: Sequence[Expression]) -> Expression:
    """``concat_ws``: the non-NULL values each after the separator, the leading separator cut off."""
    parts: Expression = case((is_not_null(values[0]), exp.DPipe(this=separator.copy(), expression=values[0].copy())))
    for value in values[1:]:
        parts = exp.DPipe(this=parts, expression=case(
            (is_not_null(value), exp.DPipe(this=separator.copy(), expression=value.copy()))))
    joined = exp.Substring(this=parts, start=exp.Add(this=exp.Length(this=separator.copy()), expression=lit(1)))
    return case((is_not_null(separator), joined))


def _doubles(node: Expression, *, keep: Sequence[Expression]) -> Expression:
    """``node`` with each number constant it adds around ``keep`` as a ``BINARY_DOUBLE``."""
    def visit(current: Expression) -> None:
        for child in list(current.iter_expressions()):  # NOSONAR(S7504) — each step edits the tree being walked
            if any(child == k for k in keep):
                continue
            if isinstance(child, exp.Literal) and not child.is_string:
                child.replace(anon("TO_BINARY_DOUBLE", lit(child.name)))
            else:
                visit(child)
    visit(node)
    return node


def _boolean_operand(value: Expression) -> Expression:
    """A value cast to ``BOOLEAN`` as the predicate it stands for: a number is true when not zero."""
    inner = value.unnest() if isinstance(value, exp.Paren) else value
    if is_predicate(inner) or isinstance(inner, exp.Boolean):
        return value
    return exp.Paren(this=exp.NEQ(this=value, expression=lit(0)))


#: ``NUMBER``'s magnitude range: a literal past it overflows (ORA-01426) and is read as a ``BINARY_DOUBLE``.
_NUMBER_MAX, _NUMBER_MIN = Decimal("1E126"), Decimal("1E-130")


def _past_number(node: exp.Literal) -> bool:
    if node.is_string or (isinstance(node.parent, exp.Anonymous) and node.parent.name.upper() == "TO_BINARY_DOUBLE"):
        return False
    try:
        magnitude = abs(Decimal(node.name))
    except ArithmeticError:
        return False
    return magnitude >= _NUMBER_MAX or Decimal(0) < magnitude < _NUMBER_MIN


def _numeric_target(to: exp.DataType) -> bool:
    return to.this in exp.DataType.NUMERIC_TYPES or (
        to.this is exp.DataType.Type.USERDEFINED and str(to.args.get("kind", "")).upper() == "BINARY_DOUBLE")


def _in_row_filter(node: Expression) -> bool:
    """Whether ``node`` stands in its SELECT's ``WHERE`` or a ``JOIN … ON``: 18c's session dies evaluating a
    conversion-error cast to a number there (DPY-4011)."""
    child, parent = node, node.parent
    while parent is not None and not isinstance(parent, (exp.Select, exp.Subquery)):
        if isinstance(parent, exp.Where) or (isinstance(parent, exp.Join) and child.arg_key == "on"):
            return True
        child, parent = parent, parent.parent
    return False


def _drop_boolean_comparison(node: exp.EQ | exp.NEQ) -> None:
    """``p = TRUE`` as ``p``, ``p = FALSE`` as ``NOT p`` (and ``<>`` the other way): Oracle compares no predicate."""
    for predicate, literal in ((node.this, node.expression), (node.expression, node.this)):
        if isinstance(literal, exp.Boolean) and is_predicate(predicate.unnest()):
            keep = bool(literal.this) is isinstance(node, exp.EQ)
            inner = exp.Paren(this=predicate.unnest().copy())
            node.replace(inner if keep else exp.Not(this=inner))
            return


def _number_boolean(node: Expression) -> None:
    """Before 23ai, in place: a predicate read as a value is 1 / 0, and a 1 / 0 value read as a condition ``= 1``."""
    if isinstance(node, exp.Paren):
        return
    if in_condition_position(node):
        if isinstance(node, exp.Boolean):
            node.replace(exp.EQ(this=lit(1), expression=lit(1 if node.this else 0)))
        elif not is_predicate(node):
            node.replace(number_condition(node.copy()))
    elif isinstance(node, exp.Boolean):
        node.replace(lit(1 if node.this else 0))
    elif is_predicate(node) and not isinstance(node.parent, (exp.Escape, exp.Case)):
        node.replace(predicate_number(node.copy()))


def _subquery_filter_conversions(statement: Expression) -> None:
    """In place, before 21c: a numeric conversion-error cast in a row filter is read through a scalar subquery."""
    for node in list(statement.find_all(exp.Cast)):  # NOSONAR(S7504) — each step edits the tree being walked
        if node.args.get("default") is not None and _numeric_target(node.to) and _in_row_filter(node):
            node.replace(exp.Subquery(this=exp.select(node.copy()).from_(_DUAL)))


def _unfiltered(node: exp.Filter) -> Expression:
    """``AGG(x) FILTER (WHERE c)`` as ``AGG(CASE WHEN c THEN x END)``; ``COUNT(*)`` counts ``1``."""
    aggregate = node.this.copy()
    condition = node.expression.this

    def kept(value: Expression) -> Expression:
        return exp.Case(ifs=[exp.If(this=condition.copy(), true=lit(1) if isinstance(value, exp.Star) else value)])

    argument = aggregate.this
    if isinstance(argument, exp.Distinct):
        argument.set("expressions", [kept(e.copy()) for e in argument.expressions])
    elif isinstance(argument, Expression):
        aggregate.set("this", kept(argument.copy()))
    return aggregate


def _values_select(node: exp.Values) -> Expression:
    """``(VALUES (…), (…)) AS v(a, b)`` as a ``UNION ALL`` of one-row SELECTs from ``SYS.DUAL``."""
    alias = node.args.get("alias")
    names = [c.name for c in alias.columns] if alias is not None else []
    rows = []
    for row in node.expressions:
        values = row.expressions if isinstance(row, exp.Tuple) else [row]
        columns = [v.copy().as_(names[i]) if i < len(names) else v.copy() for i, v in enumerate(values)]
        rows.append(exp.select(*columns).from_(_DUAL))
    union = rows[0]
    for row in rows[1:]:
        union = exp.union(union, row, distinct=False)
    table_alias = exp.TableAlias(this=alias.this.copy()) if alias is not None and alias.this else None
    return exp.Subquery(this=union, alias=table_alias)


def _type_name(text: str) -> str:
    return " ".join(text.upper().replace(" CHAR)", ")").replace(" BYTE)", ")").split())


def oracle_type(text: str | None) -> DataType:
    """The one Oracle type map: a type name (as the catalog, SQLAlchemy or the driver spells it) → its SLayer type."""
    name = _type_name(text or "")
    number = _NUMBER.fullmatch(name.replace(" ", ""))
    if number is not None:
        precision, scale = number.groups()
        return DataType.INTEGER if scale == "0" or (precision is not None and scale is None) else DataType.DECIMAL
    base = name.split("(")[0].strip()
    if base in _INTEGER_TYPES:
        return DataType.INTEGER
    if base in _FLOAT_TYPES:
        return DataType.FLOAT
    if base in _TEXT_TYPES:
        return DataType.STRING
    if _ZONED.fullmatch(name):
        return DataType.DATETIME_TZ
    if base in ("DATE", "TIMESTAMP"):
        return DataType.DATETIME
    if _DAY_FREE_INTERVAL.fullmatch(name):
        return DataType.TIME
    return DataType.BOOLEAN if name == "BOOLEAN" else DataType.OPAQUE


def _described_name(code: Any, precision: Any, scale: Any) -> str | None:
    """A thin-mode ``cursor.description`` type as the Oracle type name it reports; ``None`` for a foreign code."""
    code_name = str(getattr(code, "name", "")).removeprefix("DB_TYPE_")
    if not code_name:
        return None
    if code_name == "NUMBER":
        if scale == -127:
            return f"FLOAT({precision})" if precision else "NUMBER"
        return f"NUMBER({precision},{scale})"
    if code_name == "INTERVAL_DS":
        return f"INTERVAL DAY({precision}) TO SECOND({scale})"
    if code_name == "INTERVAL_YM":
        return f"INTERVAL YEAR({precision}) TO MONTH"
    return _DESCRIBED_NAMES.get(code_name, code_name)


def _oracle_column(*, name: str, type_name: str | None, comment: str | None, quoted: bool) -> ReflectedColumn:
    """A live column of Oracle type ``type_name``, shaped as every reader shapes one (``Decimal``: an exact-numeric
    ``Float``)."""
    data_type = oracle_type(type_name)
    stored = {DataType.DECIMAL: DataType.FLOAT, DataType.DATETIME_TZ: DataType.DATETIME}.get(data_type, data_type)
    lossy = data_type in (DataType.OPAQUE, DataType.DATETIME_TZ) or _NUMBER.fullmatch(_type_name(type_name or "").replace(" ", ""))
    return ReflectedColumn(
        name=name, type=stored, is_float=data_type in (DataType.DECIMAL, DataType.FLOAT),
        db_type=type_name if lossy else None, comment=clean_comment(comment), type_name=type_name, quoted=quoted,
        instant=data_type is DataType.DATETIME_TZ,
    )


def _over_tcps(url: URL) -> bool:
    """TCPS by the ``protocol`` option, or by a descriptor in ``dsn`` or the host."""
    descriptors = (url_option(url, "dsn") or "", url.host or "")
    protocols = [url_option(url, "protocol") or ""] + [p for d in descriptors for p in _PROTOCOL.findall(d)]
    return any(protocol.lower() == _TCPS for protocol in protocols)


def _descriptor_skips_dn_match(descriptor: str | None) -> bool:
    return any(value.lower() not in _DN_MATCH_ON for value in _DN_MATCH.findall(descriptor or ""))


def _skips_dn_match(url: URL) -> bool:
    """Host-name matching off as oracledb reads it: the option, or a descriptor in ``dsn`` or the host."""
    option = url_option(url, "ssl_server_dn_match")
    if option is not None and option.lower() not in _DN_MATCH_ON:
        return True
    return _descriptor_skips_dn_match(url_option(url, "dsn")) or _descriptor_skips_dn_match(url.host)


def _session_read_only(dbapi_connection: Any) -> bool:
    """Whether the connected server has a session read-only mode."""
    major = str(getattr(dbapi_connection, "version", "") or "").partition(".")[0]
    return major.isdigit() and int(major) >= _SESSION_READ_ONLY_MAJOR


def _thin_socket(dbapi_connection: Any) -> socket.socket:
    """The socket under a thin-mode connection: the driver exposes none, its objects hold it a few levels down."""
    frontier, seen = [dbapi_connection._impl], set()
    for _ in range(_SOCKET_DEPTH):
        below = []
        for node in frontier:
            for ref in gc.get_referents(node):
                if isinstance(ref, socket.socket):
                    return ref
                if id(ref) not in seen and type(ref).__module__.startswith("oracledb"):
                    seen.add(id(ref))
                    below.append(ref)
        frontier = below
    raise RuntimeError("no socket found under the oracledb connection")


def _run(dbapi_connection: Any, sql: str) -> None:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute(sql)
    finally:
        cursor.close()


#: Oracle's ``TRUNC`` format mask per date part (``DAY`` there is the week's first day).
_PART_MASKS = {"CENTURY": "CC", "YEAR": "YEAR", "YY": "YEAR", "YYYY": "YEAR", "ISOYEAR": "IYYY", "QUARTER": "Q",
                "MONTH": "MONTH", "MM": "MONTH", "MON": "MONTH", "WEEK": "IW", "WEEK_OF_MONTH": "W",
                "WEEK_OF_YEAR": "WW", "ISOWEEK": "IW", "DAY": "DD", "HOUR": "HH", "MINUTE": "MI"}


_WEEKDAYS = ("MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY")


def _week_from(value: Expr, *, start: str) -> Expr:
    """The week starting on ``start`` holding ``value``: ``TRUNC(value - k, 'IW') + k``, whatever the territory."""
    shift = _WEEKDAYS.index(start.upper()) if start.upper() in _WEEKDAYS else 0
    monday = anon("TRUNC", binop(exp.Sub, left=value, right=lit(shift)) if shift else value.copy(), lit("IW"))
    return binop(exp.Add, left=monday, right=lit(shift)) if shift else monday


def _masked_trunc(gen: Generator, expression: Expr, _original: Callable[[Generator, Expr], str]) -> str:
    """``TRUNC(x, '<mask>')``: a date part as Oracle's format mask."""
    unit = expression.args.get("unit")
    if isinstance(unit, exp.WeekStart):
        return gen.sql(_week_from(expression.this, start=unit.name))
    if isinstance(unit, (exp.Literal, exp.Var)):
        mask = _PART_MASKS.get(unit.name.upper())
        if mask is None:
            gen.unsupported(f"Unexpected interval unit: {unit.name.upper()}")
        else:
            unit = exp.Literal.string(mask)
    return gen.func("TRUNC", expression.this, unit)


class OracleDialect(SqlDialect):
    generator_pins: ClassVar[dict[type[Expr], GeneratorPin]] = {
        exp.Variance: renamed("VAR_SAMP"), exp.VariancePop: renamed("VAR_POP"),
        exp.ApproxDistinct: renamed("APPROX_COUNT_DISTINCT"), exp.IntDiv: integer_division(cast_rounds=True),
        exp.DateTrunc: _masked_trunc}
    correlated_reads: CorrelatedReads = CorrelatedReads.JOIN_ON
    greatest_timestamp_sql: ClassVar[str] = "TIMESTAMP '9999-12-31 23:59:59.999999999'"

    def greatest_value(self, datatype: DataType) -> Expr:
        """A timestamp keeps its nine fractional digits (a round trip of the literal reads six)."""
        if datatype is DataType.DATE:
            return super().greatest_value(datatype)
        return anon("TO_TIMESTAMP", exp.Literal.string("9999-12-31 23:59:59.999999999"),
                    exp.Literal.string("YYYY-MM-DD HH24:MI:SS.FF9"))
    enforces_unique_keys: ClassVar[bool] = True
    sqlglot_name: str = "oracle"
    database_name: ClassVar[str] = "Oracle"
    library_functions: ClassVar[frozenset[str]] = PORTABLE_LIBRARY
    native_functions: ClassVar[frozenset[NativeFn]] = frozenset({"GREATEST", "LEAST"})
    regex_flavour: ClassVar[Optional[RegexFlavour]] = ORACLE
    # Every integer type is an alias of NUMBER(38): its range is checked here.
    aliased_integer_types: ClassVar[frozenset[DType]] = frozenset({
        exp.DataType.Type.TINYINT, exp.DataType.Type.SMALLINT, exp.DataType.Type.INT, exp.DataType.Type.BIGINT,
    })
    extremum_propagates_null: ClassVar[bool] = True
    ds_type_aliases: frozenset[str] = frozenset({"oracle"})
    tier1: ClassVar[bool] = True
    offline_placeholders: ClassVar[Mapping[str, str]] = {
        "host": "offline", "username": "offline", "service_name": "offline",
        "password": "offline",  # NOSONAR(S2068) — offline placeholder, never sent
    }
    identifier_folding: ClassVar[IdentifierFolding] = "upper"
    unquoted_name: ClassVar[re.Pattern[str] | None] = _PLAIN_IDENTIFIER
    # Before 23ai.
    select_needs_from: ClassVar[bool] = True
    system_schemas: ClassVar[frozenset[str]] = frozenset({"SYS", "SYSTEM"})
    sa_backend_names: frozenset[str] = frozenset({"oracle"})
    url_scheme: str | None = "oracle+oracledb"
    install_extra: str | None = "oracle"
    explain_prefix: str | None = "EXPLAIN PLAN FOR"
    # Oracle has neither LOG10 nor LOG2 as single-arg functions — keep
    # the canonical 2-arg LOG(base, x) form.
    log10_native: bool = False
    log2_native: bool = False
    row_number_needs_order: bool = True
    max_identifier_bytes: int | None = 128  # 12.2+; pre-12.2 (30) not modelled
    # Anonymous: sqlglot re-emits a parsed APPROX_COUNT_DISTINCT as its
    # Presto-family APPROX_DISTINCT canonical, which is not an Oracle function.
    approx_count_distinct_anonymous_name: str | None = "APPROX_COUNT_DISTINCT"
    read_only_transaction_sql: ClassVar[str | None] = SET_TRANSACTION_READ_ONLY
    # SQLAlchemy's first connect then stores Oracle's own reading of ``schema_name`` as the default schema.
    session_overrides_first: ClassVar[bool] = True
    connection_fields: ClassVar[frozenset[str] | None] = frozenset({
        "host", "port", "username", "password", "service_name", "sid", "schema_name", "tls", "ca_certificate",
        "connect_timeout",
    })

    # No INFORMATION_SCHEMA: keys come from the Inspector alone.
    primary_key_inspector_only: bool = True
    client_side_timeout: ClassVar[bool] = True
    set_operations_profiled: ClassVar[bool] = True

    def server_profile_sql(self) -> str | None:
        return "SELECT MAX(version) FROM product_component_version WHERE product LIKE 'Oracle%'"

    def parse_server_profile(
        self, *, base_row: Sequence[Any] | None,
        time_row: Sequence[Any] | None = None,
    ) -> ServerProfile:
        text = base_row[0] if base_row else None
        match = _VERSION.match(text) if isinstance(text, str) else None
        return ServerProfile(version=None if match is None else tuple(int(part) for part in match.groups()))

    def profile_needed(self, keys: Iterable[object]) -> bool:
        """Booleans, ``VALUES`` and set operators differ by release: every statement reads it."""
        return True

    def _from(self, minimum: tuple[int, int, int]) -> bool:
        """Whether the server is known to be ``minimum`` or later."""
        version = self.server_profile.version
        return version is not None and version >= minimum

    @property
    def native_booleans(self) -> bool:
        return self._from(_ORACLE_23)

    def set_operation_native(self, operation: str, *, all_rows: bool) -> bool:
        return operation == "union" or self._from(_ORACLE_21)

    # Names: an Oracle identifier holds ``.`` but never ``"`` (ORA-01741), so only ``"`` is encoded.

    def fit_alias(self, name: str) -> str:
        return fit_identifier(name=name, limit=self.max_identifier_bytes, expand=encode_quotes)

    def emit_alias(self, alias: str) -> str:
        return encode_quotes(self.fit_alias(alias))

    def encode_names(
        self, statement: Expression, *, exempt: frozenset[str] = frozenset(),
    ) -> tuple[Expression, frozenset[str]]:
        """Each introduced name holding ``"``, and each reference to one, length-fitted then encoded."""
        owner: dict[str, str] = {}

        def rename(name: str) -> Optional[str]:
            if '"' not in name:
                return None
            emitted = encode_quotes(name) if name in exempt else self.emit_alias(name)
            prior = owner.setdefault(emitted, name)
            if prior != name:
                raise IdentifierCollisionError(first=prior, second=name, emitted=emitted, dialect=self.sqlglot_name,
                                               limit=self.max_identifier_bytes)
            return emitted

        return rename_introduced(statement, rename=rename), frozenset(owner)

    def rewrite_library_ast(self, tree: Expression) -> Expression:
        """``concat`` / ``||``: NULL when any operand is NULL (Oracle's own ``||`` and ``CONCAT`` skip NULLs); the
        ``sign`` of a double zero is 0 (author SQL keeps Oracle's own)."""
        def _fix(node: Expression) -> Expression:
            if isinstance(node, exp.Sign):
                return _sign(node.this)
            if not isinstance(node, exp.Concat):
                return node
            parts = [e.copy() for e in node.expressions]
            joined = parts[0]
            for part in parts[1:]:
                joined = exp.DPipe(this=joined, expression=part)
            return case((exp.Not(this=exp.Paren(this=any_null(*parts))), joined))
        return tree.transform(_fix)

    def rewrite_statement(self, statement: Expression) -> Expression:
        """Each release's forms: before 23ai a boolean value is 1 / 0, no ``VALUES`` and no ``FILTER``; before 21c no ``ANY_VALUE``. ``CAST(<predicate> AS BOOLEAN)`` is invalid on every release."""
        statement = statement.copy()
        self._cast_forms(statement)
        for node in list(statement.find_all(exp.EQ, exp.NEQ)):  # NOSONAR(S7504) — each step edits the tree being walked
            _drop_boolean_comparison(node)
        for node in list(statement.find_all(exp.Literal)):  # NOSONAR(S7504) — each step edits the tree being walked
            if _past_number(node):
                node.replace(anon("TO_BINARY_DOUBLE", lit(node.name)))
        if not self._from(_ORACLE_21):
            _subquery_filter_conversions(statement)
        for node in list(statement.find_all(exp.IntDiv)):  # NOSONAR(S7504) — each step edits the tree being walked
            node.replace(anon("TRUNC", exp.Div(this=node.this.copy(), expression=node.expression.copy())))
        if self.native_booleans:
            for node in list(statement.find_all(exp.Cast)):  # NOSONAR(S7504) — each step edits the tree being walked
                if is_predicate(node.this.unnest()):
                    node.set("this", predicate_number(node.this.unnest().copy()))
        self._release_forms(statement)
        return statement

    def _cast_forms(self, statement: Expression) -> None:
        """In place: no ``CAST(… AS BOOLEAN)``, sized text, ``BINARY_DOUBLE``, and temporal casts by format."""
        for node in reversed(list(statement.find_all(exp.Cast))):  # NOSONAR(S7504) — each step edits the tree being walked
            if node.to.this is exp.DataType.Type.BOOLEAN:
                node.replace(_boolean_operand(node.this.copy()))
            elif _unsized_text(node.to):
                node.set("to", _TEXT_TYPE.copy())
            elif node.to.this is exp.DataType.Type.DOUBLE:
                node.set("to", _BINARY_DOUBLE.copy())
            elif node.to.this in _MOMENT_TYPES and node.args.get("default") is None:
                node.replace(self._temporal_cast(node))

    def _release_forms(self, statement: Expression) -> None:
        """In place: 1 / 0 booleans, no ``FILTER`` and no ``VALUES`` before 23ai; no ``ANY_VALUE`` before 21c."""
        native = self.native_booleans
        any_value = self._from(_ORACLE_21)
        for node in reversed(list(statement.dfs())):  # NOSONAR(S7504) — each step edits the tree being walked
            if not native and isinstance(node, Expression):
                _number_boolean(node)
            if isinstance(node, exp.AnyValue) and not any_value:
                node.replace(exp.Min(this=node.this.copy()))
        if not native:
            for node in list(statement.find_all(exp.Filter)):  # NOSONAR(S7504) — each step edits the tree being walked
                node.replace(_unfiltered(node))
            for node in list(statement.find_all(exp.Values)):  # NOSONAR(S7504) — each step edits the tree being walked
                node.replace(_values_select(node))

    def transaction_open(self, dbapi_connection: Any) -> bool:
        """A SELECT opens no transaction here; ``SET TRANSACTION READ ONLY`` (before 23ai) does."""
        return bool(getattr(dbapi_connection, "transaction_in_progress", True))

    def result_readers(
        self, description: Sequence[Any], *, column_types: Sequence[str] = (),  # NOSONAR(S1172) — unread here
    ) -> dict[int, Callable[[Any], Any]]:
        """Thin mode decodes a ``JSON`` cell: it is encoded back to JSON text."""
        return {i: _json_text for i, d in enumerate(description) if str(getattr(d[1], "name", "")) == "DB_TYPE_JSON"}

    def _temporal_cast(self, node: exp.Cast) -> Expression:
        """A cast to ``DATE`` / ``TIMESTAMP``: ISO text by its format (a ``CAST`` reads the session's), a ``DATE``
        truncated to its day (Oracle's holds a time)."""
        value, date_target = node.this, node.to.this is exp.DataType.Type.DATE
        if isinstance(value, exp.Literal) and value.is_string:
            moment = exp.StrToTime(this=lit(value.name.strip().replace("T", " ")), format=lit(_TIMESTAMP_FORMAT))
            return _trunc(moment, "DD") if date_target else moment
        return _trunc(value.copy(), "DD") if date_target else node

    def cancel_statement(self, dbapi_connection: Any, *, limit: float) -> None:
        dbapi_connection.cancel()

    def abort_connection(self, dbapi_connection: Any) -> None:
        """Shut the thin driver's socket down: the statement's thread then fails on its next read."""
        _thin_socket(dbapi_connection).shutdown(socket.SHUT_RDWR)

    # The one type map (``oracle_type``) types ingestion, drift, the column-type probe and results.

    def column_of_sa_type(
        self, *, name: str, sa_type: sa.types.TypeEngine, comment: str | None, sa_dialect: Any,
    ) -> ReflectedColumn:
        type_name = None if is_untyped_sa_type(sa_type) else str(sa_type.compile(dialect=_SA_ORACLE))
        return _oracle_column(name=name, type_name=type_name, comment=comment, quoted=getattr(name, "quote", None) is True)

    def needs_catalog_type(self, sa_type: sa.types.TypeEngine) -> bool:
        """SQLAlchemy reflects an ``INTERVAL`` without its precisions, which decide ``Time`` from ``Opaque``."""
        lost = isinstance(sa_type, sa_oracle.INTERVAL) and sa_type.day_precision is None and sa_type.second_precision is None
        return is_untyped_sa_type(sa_type) or lost

    def column_of_type_name(self, *, name: str, data_type: str | None, comment: str | None) -> ReflectedColumn:
        return _oracle_column(name=name, type_name=data_type, comment=comment, quoted=False)

    def catalog_types_query(self, location: TableLocation) -> Optional[exp.Select]:
        """``ALL_TAB_COLUMNS``, each name spelled as SQLAlchemy reports it (an upper-case one lower-cased)."""
        name = col("column_name")
        normalized = exp.Case(ifs=[exp.If(this=exp.EQ(this=name, expression=exp.Upper(this=name.copy())),
                                          true=exp.Lower(this=name.copy()))], default=name.copy())
        schema = location.schema_name
        owner = (exp.Literal.string(_SA_ORACLE.denormalize_name(schema)) if schema else
                 call("SYS_CONTEXT", exp.Literal.string("USERENV"), exp.Literal.string("CURRENT_SCHEMA")))
        return exp.select(normalized, col("data_type")).from_(relation("all_tab_columns")).where(exp.and_(
            eq_literal(col("table_name"), str(_SA_ORACLE.denormalize_name(location.name))),
            exp.EQ(this=col("owner"), expression=owner),
        ))

    def describe_cursor_column(self, description_row: Sequence[Any]) -> ResultColumnType | None:
        type_name = _described_name(description_row[1], description_row[4], description_row[5])
        return None if type_name is None else ResultColumnType(type=oracle_type(type_name), db_type=type_name)

    def is_zoned_db_type(self, db_type: Optional[str]) -> bool:
        return bool(db_type) and oracle_type(db_type) is DataType.DATETIME_TZ

    def decimal_cells(self, rows: list[dict[str, Any]], *, columns: Sequence[str]) -> list[dict[str, Any]]:
        """A whole-valued ``Decimal`` cell arrives as ``int`` (SQLAlchemy's handler reads scale 0 so)."""
        if not columns:
            return rows
        return [{**row, **{c: Decimal(row[c]) for c in columns if type(row.get(c)) is int}} for row in rows]

    # The portable library (queries/scalar-functions); Oracle holds no ``''``, so a ``''`` result is NULL.

    def decimal_type(self, precision: int, scale: int) -> exp.DataType:
        return exp.DataType.build(f"NUMBER({precision}, {scale})", dialect="oracle")

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """``CAST(… DEFAULT NULL ON CONVERSION ERROR)`` of the text; a date or timestamp reads ISO text by its format,
        checked by ``VALIDATE_CONVERSION`` (a format-less cast reads the session's)."""
        text = _text(value)
        if to.this in exp.DataType.TEXT_TYPES:
            return exp.Cast(this=text, to=to.copy())
        if to.this is exp.DataType.Type.BOOLEAN:
            return _text_boolean(text)
        parts = decimal_parts(to)
        if parts is not None:
            return _decimal_try_cast(text, precision=parts[0] or DEFAULT_DECIMAL_PRECISION, scale=parts[1] or 0)
        if to.this not in _MOMENT_TYPES:
            return exp.Cast(this=text, to=to.copy(), default=exp.Null())
        iso = exp.Trim(this=anon("REPLACE", text, lit("T"), lit(" ")))
        moment = case((_iso_moment(iso), exp.StrToTime(this=iso.copy(), format=lit(_TIMESTAMP_FORMAT))))
        return _trunc(moment, "DD") if to.this is exp.DataType.Type.DATE else moment

    def build_author_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
        temporal: Optional[DataType] = None, decimal: bool = False,
    ) -> Expression:
        """A date or timestamp target: a date or timestamp as it is (a ``DATE`` truncated to its day), text by its
        ISO format (a ``CAST`` reads the session's)."""
        date_target = to.this is exp.DataType.Type.DATE
        if source is not None or to.this not in _MOMENT_TYPES:
            return super().build_author_cast(value, to, source=source, try_=try_, temporal=temporal, decimal=decimal)
        if temporal is not None:
            return _trunc(value, "DD") if date_target else exp.Cast(this=value, to=self.naive_timestamp_type())
        if try_:
            return self.build_try_cast(value, to)
        moment = exp.StrToTime(this=anon("REPLACE", _text(value), lit("T"), lit(" ")), format=lit(_TIMESTAMP_FORMAT))
        return _trunc(moment, "DD") if date_target else moment

    def build_integer_try_cast(self, value: Expression, to: exp.DataType, *, source: Optional[DataType]) -> Expression:
        """A number rounded half away from zero and range-checked in its own type, then made exact: ``ROUND(x, 0)`` of
        a ``BINARY_DOUBLE``, and its cast to ``NUMBER``, keep 17 digits (2^63 reads 9223372036854775800)."""
        if kind_of(source) is not TypeKind.DOUBLE or to.this in WIDE_INTEGER_BOUNDS:
            return super().build_integer_try_cast(value, to, source=source)
        rounded = _half_away(value)
        low, high = INT64_BOUNDS[0], INT64_BOUNDS[1] + 1
        in_range = exp.And(this=exp.GTE(this=rounded.copy(), expression=self.integer_bound(low)),
                           expression=exp.LT(this=rounded.copy(), expression=self.integer_bound(high)))
        whole = exp.Cast(this=case((in_range, _exact_integer(rounded))), to=exp.DataType.build("BIGINT"))
        return self.build_integer_text_try_cast(as_text(whole), to)

    def build_varchar_cast(self, value: Expression, length: int) -> Expression:
        """The first ``length`` characters (a ``VARCHAR2(n)`` holds ``n`` bytes)."""
        return exp.Substring(this=_text(value), start=lit(1), length=lit(length))

    def build_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """Text to a boolean by its words (Oracle casts no text to ``BOOLEAN``, and none at all before 23ai)."""
        if to.this is exp.DataType.Type.BOOLEAN and not (is_predicate(value) or isinstance(value, exp.Boolean)):
            return _text_boolean(_text(value))
        return super().build_cast(value, to)

    def build_round(
        self, value: Expression, digits: Expression, *, floating: bool, integer: bool = False,  # NOSONAR(S1172) — hook signature
    ) -> Optional[Expression]:
        """A ``BINARY_DOUBLE`` tie rounds to even here: the exact-tie form, its constants ``BINARY_DOUBLE`` (as
        ``NUMBER`` the maximum double overflows)."""
        if not floating:
            return None
        rounded = _doubles(self.exact_tie_round(value, digits), keep=(value, digits))
        return rounded.transform(lambda n: _sign(n.this) if isinstance(n, exp.Sign) else n)

    def text_repeat(self, value: Expression, count: Expression) -> Expression:
        """Each ``x`` of ``count`` ASCII ``x``s as ``value``: ``RPAD`` counts display width (an emoji is two)."""
        marks = exp.Pad(this=lit("x"), expression=count.copy(), fill_pattern=lit("x"), is_left=False)
        return anon("REPLACE", marks, lit("x"), value)

    def build_text_call(self, fn: TextFn, args: tuple[Expression, ...]) -> Expression:
        if fn == "reverse":
            return case((is_not_null(args[0]), _reversed(args[0])))
        if fn in ("lpad", "rpad"):
            return self.portable_pad(fn=fn, s=args[0], n=args[1], fill=pad_fill(args))
        if fn == "concat_ws":
            return _joined(args[0], args[1:])
        return super().build_text_call(fn, args)

    def code_point_char(self, n: Expression) -> Expression:
        """UTF-16 through the national character set: a code point past the BMP as its surrogate pair."""
        above = exp.Paren(this=exp.Sub(this=n.copy(), expression=lit(0x10000)))
        high = exp.Add(this=lit(0xD800), expression=exp.Floor(this=exp.Div(this=above, expression=lit(0x400))))
        low = exp.Add(this=lit(0xDC00), expression=exp.Mod(this=above.copy(), expression=lit(0x400)))
        pair = exp.DPipe(this=_nchar(high), expression=_nchar(low))
        return case((exp.LT(this=n.copy(), expression=lit(0x10000)), exp.ToChar(this=_nchar(n.copy()))),
                    default=exp.ToChar(this=pair))

    def first_code_point(self, s: Expression) -> Expression:
        """``ASCII`` of the first character in UTF-16: a surrogate pair's two units combined to its code point."""
        units = anon("ASCII", anon("TO_NCHAR", exp.Substring(this=s.copy(), start=lit(1), length=lit(1))))
        high = exp.Sub(this=exp.Floor(this=exp.Div(this=units, expression=lit(0x10000))), expression=lit(0xD800))
        low = exp.Sub(this=exp.Mod(this=units.copy(), expression=lit(0x10000)), expression=lit(0xDC00))
        pair = exp.Add(this=exp.Add(this=exp.Mul(this=exp.Paren(this=high), expression=lit(0x400)),
                                    expression=exp.Paren(this=low)), expression=lit(0x10000))
        return case((exp.LT(this=units.copy(), expression=lit(0x10000)), units.copy()), default=pair)

    def field_count(self, value: Expression, delimiter: Expression) -> Expression:
        return exp.Add(this=anon("REGEXP_COUNT", value, _regex_literal(delimiter), lit(1), lit("c")), expression=lit(1))

    def build_split_part(self, value: Expression, delimiter: Expression, index: int) -> Expression:
        """The ``index``-th field (from the end when negative) through ``REGEXP_SUBSTR``'s group; NULL past the
        last."""
        fields = exp.DPipe(this=value.copy(), expression=delimiter.copy())
        pattern = exp.DPipe(this=lit("(.*?)"), expression=_regex_literal(delimiter))
        if index > 0:
            return anon("REGEXP_SUBSTR", fields, pattern, lit(1), lit(index), lit("cn"), lit(1))
        occurrence = exp.Add(this=self.field_count(value, delimiter), expression=lit(index + 1))
        found = anon("REGEXP_SUBSTR", fields, pattern, lit(1), occurrence, lit("cn"), lit(1))
        return case((exp.GTE(this=occurrence.copy(), expression=lit(1)), found))

    def build_math_call(self, fn: MathFn, args: tuple[Expression, ...]) -> Expression:
        if fn == "pi":
            return _PI.copy()
        return super().build_math_call(fn, args)

    def angle(self, fn: AngleFn, value: Expression) -> Expression:
        factor = (exp.Div(this=_PI.copy(), expression=lit(180)) if fn == "radians"
                  else exp.Div(this=lit(180), expression=_PI.copy()))
        return exp.Mul(this=exp.Cast(this=value.copy(), to=exp.DataType.build("DOUBLE")), expression=factor)

    def cube_root(self, value: Expression) -> Expression:
        """``POWER`` of a negative base fails (ORA-01428): the root of the magnitude, signed."""
        root = exp.Pow(this=exp.Abs(this=value.copy()), expression=exp.Div(this=lit(1), expression=lit(3)))
        return exp.Mul(this=_sign(value), expression=root)

    def build_regexp_like(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return exp.RegexpLike(this=value.copy(), expression=self.regex_text(pattern), flag=_regex_flags(case_insensitive))

    def build_regexp_extract(
        self, value: Expression, pattern: RegexPattern, group: int, case_insensitive: bool,
    ) -> Expression:
        """``REGEXP_SUBSTR``'s subexpression picks the group (Oracle has no non-capturing group)."""
        extracted = anon("REGEXP_SUBSTR", value, self.regex_text(pattern), lit(1), lit(1), _regex_flags(case_insensitive),
                         lit(group))
        return self.skipped_group_empty(value, pattern, group, extracted)

    def build_regexp_replace(
        self, value: Expression, pattern: RegexPattern, replacement: RegexReplacement, case_insensitive: bool,
    ) -> Expression:
        return anon("REGEXP_REPLACE", value, self.regex_text(pattern), self.replacement_text(replacement), lit(1),
                    lit(0), _regex_flags(case_insensitive))

    def build_regexp_count(self, value: Expression, pattern: RegexPattern, case_insensitive: bool) -> Expression:
        return anon("REGEXP_COUNT", value, self.regex_text(pattern), lit(1), _regex_flags(case_insensitive))

    def build_json_value(self, value: Expression, path: JsonPath, native: bool) -> Expression:
        """``JSON_VALUE``: NULL for a missing key, a JSON null, an object, an array or invalid JSON. Its path is lax
        (an array unwrapped before a key, an object read as ``[0]``), so each step's container is checked first."""
        steps = path.steps
        checks = [exp.EQ(this=anon("JSON_VALUE", value, lit(f"{json_path_text(steps[:i])}.type()")),
                         expression=lit("object" if isinstance(step, str) else "array")) for i, step in enumerate(steps)]
        found = anon("JSON_VALUE", value, lit(json_path_text(steps)))
        return case((cast(Expression, exp.and_(*checks)), found)) if checks else found

    def json_fraction(self, value: Expression, path: JsonPath, native: bool) -> Optional[Expression]:
        """A JSON number (``type()`` tells it from a string) as a ``BINARY_DOUBLE``."""
        kind = anon("JSON_VALUE", value, lit(f"{json_path_text(path.steps)}.type()"))
        number = exp.Cast(this=self.build_json_value(value, path, native), to=_BINARY_DOUBLE.copy())
        return case((exp.EQ(this=kind, expression=lit("number")), number))

    # Aggregates and windows (queries/window-functions)

    windowed_holistic: ClassVar[frozenset[str]] = frozenset({"count_distinct", "median", "percentile_cont"})

    def build_percentile_approx(
        self, *, p: Expression, col_expr: Expression, input_type: Optional[DataType] = None,
    ) -> Expression:
        """``APPROX_PERCENTILE(p) WITHIN GROUP (ORDER BY x)`` (12.2 and later)."""
        return exp.WithinGroup(this=anon("APPROX_PERCENTILE", p),
                               expression=exp.Order(expressions=[exp.Ordered(this=col_expr.copy())]))

    def build_stat_agg_1arg(self, agg_name: StatAgg1Name, col_expr: Expression) -> Expression:
        """Oracle's own names: its ``VARIANCE`` / ``STDDEV`` are 0 over one row, not NULL."""
        return anon(agg_name.upper(), col_expr)

    def finish_window(self, key: WindowKey, window: exp.Window, *, frame: Optional[WindowFrameSpec]) -> Expression:
        """A holistic aggregate takes only ``PARTITION BY`` (ORA-30487); a ranking, offset or framed window without an
        order orders by a constant (ORA-30485)."""
        if key.function in _HOLISTIC_LABELS and (key.order or key.frame is not None):
            raise WindowFunctionError(
                summary=f"{_HOLISTIC_LABELS[key.function]} under OVER on Oracle takes only PARTITION BY, not ORDER BY "
                f"or a frame.",
                suggestion="Drop the ORDER BY and frame, or run the query on a database that windows it.",
            )
        if window.args.get("order") is None and (key.function in _ORDERED_WINDOWS or window.args.get("spec") is not None):
            window.set("order", exp.Order(expressions=[exp.Ordered(this=exp.Null())]))
        return window

    # Time of day (queries/time-of-day): a day-time interval, ``DAY(0)`` stored, ``DAY TO SECOND`` computed (sqlglot
    # cannot read a cast to ``INTERVAL DAY(0) TO SECOND(6)``).

    time_of_day_parts: ClassVar[bool] = True

    def time_of_day_type(self) -> exp.DataType:
        return _DAY_TO_SECOND.copy()

    def build_time_literal(self, value: time) -> Expression:
        span = exp.IntervalSpan(this=exp.Day(this=lit(0)), expression=exp.Second(this=lit(6)))
        return exp.Interval(this=lit(f"0 {value.isoformat()}"), unit=span)

    def build_current_time(self) -> Expression:
        return self._time_of(self.build_current_timestamp())

    def _time_of(self, moment: Expression) -> Expression:
        """A timestamp's time of day: its distance from its own midnight."""
        midnight = exp.Cast(this=_trunc(moment.copy(), "DD"), to=_TIMESTAMP_6.copy())
        return exp.Cast(this=exp.Paren(this=exp.Sub(this=moment, expression=midnight)), to=_DAY_TO_SECOND.copy())

    def build_time_cast(
        self, value: Expression, to: exp.DataType, *, source: Optional[DataType], try_: bool,
    ) -> Expression:
        """A time of day as it is; a timestamp's own; text as ``'0 HH:MM:SS'`` (``HH:MM`` padded), out of the day
        an error, or NULL under ``TRY_CAST``. ``TIME(p)`` rounds to ``p`` digits."""
        if source is DataType.TIME:
            cast = value
        elif source is not None:
            cast = self._time_of(self.promote_to_timestamp(value) if source is DataType.DATE else value)
        else:
            cast = exp.Cast(this=exp.DPipe(this=lit("0 "), expression=_clock_text(value)), to=_DAY_TO_SECOND.copy(),
                            default=exp.Null() if try_ else None)
        digits = time_precision(to)
        if digits is None or digits >= 6:
            return cast
        rounded = exp.Round(this=_interval_seconds(cast), decimals=lit(digits))
        return case((is_not_null(cast), _seconds(rounded)))

    def declared_time_cast(self, value: Expression, to: exp.DataType) -> Expression:
        """A value planned as a time of day is already an interval here."""
        return value if isinstance(value, exp.Interval) else exp.Cast(this=value, to=_DAY_TO_SECOND.copy())

    def build_time_text(self, value: Expression) -> Expression:
        """``HH:MM:SS``, its fraction after it only when not zero."""
        moment = exp.Add(this=self.build_temporal_literal(value=datetime(2000, 1, 1), dt=DataType.DATETIME),
                         expression=value.copy())
        return trimmed_fraction(exp.ToChar(this=moment, format=lit("HH24:MI:SS.FF6")))

    def build_time_part(self, part: DatePart, expr: Expression) -> Expression:
        node: Expression = exp.Extract(this=exp.var(part.value.upper()), expression=expr.copy())
        if part is DatePart.SECOND:
            node = exp.Floor(this=node)
        return exp.Cast(this=node, to=exp.DataType.build("INT"))

    # Zones (queries/time-zones): every zoned value reads as a TIMESTAMP (thin mode cannot fetch a named-zone value,
    # DPY-3022); a naive value leaves its zone through offsets read at UTC instants (``FROM_TZ`` of a skipped wall
    # time fails, ORA-01878).

    naive_instant_reads: ClassVar[bool] = True

    def read_column(self, column: Expression, *, zoned: bool) -> Expression:
        return anon("SYS_EXTRACT_UTC", column) if zoned else column

    def instant_literal(self, value: datetime) -> Optional[Expression]:
        return anon("FROM_TZ", self.build_temporal_literal(value=value, dt=DataType.DATETIME), lit("UTC"))

    def convert_zone(self, value: Expression, *, source: Optional[ZoneInfo], target: ZoneInfo) -> Expression:
        """``value`` as ``target`` wall clock. A wall time a forward transition skips takes the offset before it, a
        repeated one its later occurrence: the offset a day after, where it holds, else the offset a day before."""
        if source is None:
            utc = value if _is_utc_read(value) else anon("SYS_EXTRACT_UTC", value)
        else:
            wall = self._timestamp_operand(value)
            utc = wall if source.key == "UTC" else _wall_instant(wall, zone=source.key)
        if target.key != "UTC":
            return _wall_clock(utc, zone=target.key)
        return utc if isinstance(utc, exp.Cast) or _is_utc_read(utc) else exp.Cast(this=utc, to=self.naive_timestamp_type())

    # Dates (queries/date-functions): ``TRUNC`` masks, ``ADD_MONTHS``, day-time intervals; a ``DATE`` holds a time.

    def build_temporal_literal(self, *, value: date, dt: DataType) -> Expression:
        """``TO_DATE`` / ``TO_TIMESTAMP`` with an explicit format: a ``CAST`` of text reads the session's format."""
        text = exp.Literal.string(iso_text(value))
        if dt.kind is TypeKind.TIMESTAMP:
            return exp.StrToTime(this=text, format=exp.Literal.string(_TIMESTAMP_FORMAT))
        return exp.DateStrToDate(this=text)

    def build_current_date(self) -> Expression:
        return _trunc(exp.CurrentDate(), "DD")

    def database_clock(self, node: Expr) -> Optional[ClockCall]:
        """``CURRENT_DATE`` and ``SYSDATE`` read the session's and the server's clock as a ``DATE`` with its time."""
        if isinstance(node, exp.CurrentDate) or (isinstance(node, exp.CurrentTimestamp) and node.args.get("sysdate")):
            converted = isinstance(node.parent, (exp.AtTimeZone, exp.ConvertTimezone))
            return ClockCall(name="now", local=not converted, reading="date_time")
        return super().database_clock(node)

    def clock_reading(self, call: ClockCall) -> Expression:
        """A ``DATE`` reading as ``TO_DATE`` with its time, so ``DATE`` arithmetic stays a number of days."""
        if call.reading != "date_time" or self.zone_now is None:
            return super().clock_reading(call)
        text = exp.Literal.string(self.zone_now.replace(microsecond=0).isoformat(sep=" "))
        return exp.StrToDate(this=text, format=exp.Literal.string("%Y-%m-%d %H:%M:%S"))

    def build_current_timestamp(self) -> Expression:
        return exp.Localtimestamp()

    def demote_to_date(self, expr: Expression) -> Expression:
        """The day of a midnight value: ``TRUNC`` keeps a ``DATE`` (a ``CAST`` would keep its time)."""
        return _trunc(expr, "DD")

    def build_date_trunc(
        self, *, col_expr: Expression, granularity: TimeGranularity, operand: DataType,
    ) -> Expression:
        """``TRUNC(v, mask)``, a timestamp bucket cast back from the ``DATE`` it returns; seconds add the whole
        seconds to the minute (``TRUNC(v, 'SS')`` is invalid and a ``TIMESTAMP(0)`` cast rounds)."""
        if granularity == TimeGranularity.WEEK_SUNDAY:
            return self._sunday_week(col_expr=col_expr, operand=operand)
        if granularity is TimeGranularity.SECOND:
            ts = self._timestamp_operand(col_expr)
            whole = exp.Floor(this=exp.Extract(this=exp.var("SECOND"), expression=ts.copy()))
            start = exp.Add(this=_trunc(ts, "MI"), expression=_seconds(whole))
            return exp.Cast(this=start, to=self.naive_timestamp_type())
        operand_read = col_expr.copy() if isinstance(col_expr, (exp.Column, exp.Cast)) else self._timestamp_operand(col_expr)
        trunc = _trunc(operand_read, _TRUNC_MASKS[granularity])
        if bucket_type(operand, granularity) is DataType.DATE:
            return trunc
        return exp.Cast(this=trunc, to=self.naive_timestamp_type())

    def build_date_add(
        self, *, expr: Expression, count: Expression, unit: TimeGranularity, operand: DataType,
    ) -> Expression:
        """Days and finer as ``NUMTODSINTERVAL``; months through ``ADD_MONTHS``, which keeps a month end a month end
        and drops the fraction, both put back so the value is Postgres's."""
        interval_unit, per_count = _INTERVAL_UNITS[unit]
        amount = count.copy() if per_count == 1 else exp.Mul(this=exp.Paren(this=count.copy()), expression=lit(per_count))
        if interval_unit not in ("MONTH", "YEAR"):
            base = self.promote_to_timestamp(expr) if unit in SUB_DAY_GRANULARITIES and operand is DataType.DATE else expr
            days, step = (("DAY", 7) if interval_unit == "WEEK" else (interval_unit, 1))
            moved = amount if step == 1 else exp.Mul(this=exp.Paren(this=amount), expression=lit(step))
            return exp.Add(this=base.copy(), expression=anon("NUMTODSINTERVAL", moved, exp.Literal.string(days)))
        months = amount if interval_unit == "MONTH" else exp.Mul(this=exp.Paren(this=amount), expression=lit(12))
        added = exp.AddMonths(this=expr.copy(), expression=months)
        overshoot = exp.Sub(this=exp.Extract(this=exp.var("DAY"), expression=added.copy()),
                            expression=exp.Extract(this=exp.var("DAY"), expression=expr.copy()))
        back = anon("NUMTODSINTERVAL", exp.Greatest(this=overshoot, expressions=[lit(0)]), exp.Literal.string("DAY"))
        if operand is DataType.DATE:
            return exp.Sub(this=added, expression=back)
        fraction = exp.Mod(this=exp.Extract(this=exp.var("SECOND"), expression=self._timestamp_operand(expr)),
                           expression=lit(1))
        moved_ts = exp.Sub(this=exp.Cast(this=added, to=self.naive_timestamp_type()), expression=back)
        return exp.Add(this=moved_ts, expression=_seconds(fraction))

    def is_one_row_source(self, table: exp.Table) -> bool:
        """``SYS.DUAL`` as SLayer emits it (unquoted, no catalog)."""
        schema = table.args.get("db")
        return (not table.catalog and isinstance(schema, exp.Identifier) and not schema.quoted
                and isinstance(table.this, exp.Identifier) and not table.this.quoted
                and (schema.name.upper(), table.name.upper()) == ("SYS", "DUAL"))

    def build_integer_sequence(self, *, size: int) -> exp.Select:
        """``CONNECT BY LEVEL``: Oracle has no ``WITH RECURSIVE`` (``LEVEL`` a pseudo-column, never quoted)."""
        level = exp.var("LEVEL")
        sequence = exp.select(exp.Sub(this=level, expression=lit(1)).as_("i")).from_(_DUAL)
        sequence.set("connect", exp.Connect(connect=exp.LTE(this=level.copy(), expression=lit(size))))
        return sequence

    def _day_gap(self, *, start: Expression, end: Expression) -> Expression:
        return exp.Sub(this=_trunc(end, "DD"), expression=_trunc(start, "DD"))

    def _second_gap(self, *, start: Expression, end: Expression) -> Expression:
        return exp.Cast(this=_interval_seconds(exp.Paren(this=exp.Sub(this=end, expression=start))),
                        to=exp.DataType.build("BIGINT"))

    def epoch_part(self, expr: Expression) -> Expression:
        epoch = self.build_temporal_literal(value=datetime(1970, 1, 1), dt=DataType.DATETIME)
        gap = exp.Paren(this=exp.Sub(this=self._timestamp_operand(expr), expression=epoch))
        return exp.Cast(this=_interval_seconds(gap), to=exp.DataType.build("DOUBLE"))

    def millisecond_part(self, expr: Expression) -> Expression:
        seconds = exp.Extract(this=exp.var("SECOND"), expression=self._timestamp_operand(expr))
        millis = exp.Floor(this=exp.Mul(this=seconds, expression=lit(1000)))
        return exp.Cast(this=exp.Mod(this=millis, expression=lit(1000)), to=exp.DataType.build("INT"))

    def _date_part(self, part: DatePart, expr: Expression) -> Expression:
        """``EXTRACT`` for the calendar fields it has (a time field reads a ``TIMESTAMP``), ``TO_CHAR`` masks for the
        rest; the ISO weekday counts from ``TRUNC(d, 'IW')``, whatever ``NLS_TERRITORY`` says."""
        node: Expression
        if part is DatePart.MILLISECOND:
            return self.millisecond_part(expr)
        if part is DatePart.DAY_OF_WEEK:
            node = exp.Add(this=exp.Sub(this=_trunc(expr, "DD"), expression=_trunc(expr.copy(), "IW")), expression=lit(1))
        elif part in _TO_CHAR_PARTS:
            node = exp.ToNumber(this=exp.ToChar(this=expr, format=exp.Literal.string(_TO_CHAR_PARTS[part])))
        elif part in (DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND):
            node = exp.Extract(this=exp.var(part.value.upper()), expression=self._timestamp_operand(expr))
            if part is DatePart.SECOND:
                node = exp.Floor(this=node)
        else:
            node = exp.Extract(this=exp.var(self._EXTRACT_FIELDS[part]), expression=expr)
        return exp.Cast(this=node, to=exp.DataType.build("INT"))

    def planned_cells(self, rows: list[dict[str, Any]], *, column_types: Mapping[str, DataType]) -> list[dict[str, Any]]:
        """A ``DATE`` arrives as a ``datetime`` (a ``Date`` cell is its day), a boolean before 23ai as 1 / 0."""
        columns = {c: t for c, t in column_types.items() if t in (DataType.DATE, DataType.BOOLEAN)}
        if not columns:
            return rows
        return [{**row, **{c: _planned(row[c], columns[c]) for c in columns if c in row}} for row in rows]

    def build_null_safe_eq(self, left: Expression, right: Expression) -> Expression:
        """``CASE WHEN l = r OR (l IS NULL AND r IS NULL) THEN 1 ELSE 0 END = 1``: before 23ai the expanded ``OR``
        form in a ``LEFT JOIN … ON`` is mis-evaluated; ``DECODE`` compares ``CHAR`` unpadded."""
        same = exp.Or(this=exp.EQ(this=left.copy(), expression=right.copy()),
                      expression=exp.Paren(this=exp.And(this=is_null(left), expression=is_null(right))))
        return exp.EQ(this=case((same, lit(1)), default=lit(0)), expression=lit(1))

    def check_connection_fields(self, datasource: DatasourceConfig) -> list[str]:
        """A host, a user and password, and exactly one of service name and SID; a URL whose TLS matches the host."""
        warnings = super().check_connection_fields(datasource)
        if datasource.connection_string:
            if not referenced(datasource=datasource, field="connection_string") and _skips_dn_match(make_url(datasource.connection_string)):
                raise unverified_tls(datasource, reason="turns ssl_server_dn_match off")
            return warnings
        require(datasource, "host", "username", "password")
        require_one(datasource, "service_name", "sid", exactly=True)
        return warnings

    def build_connection_url(self, datasource: DatasourceConfig) -> str:
        query = {"service_name": datasource.service_name} if datasource.service_name else {}
        if datasource.tls:
            query["protocol"] = _TCPS
        return URL.create(
            "oracle+oracledb", username=datasource.username, password=datasource.password, host=datasource.host,
            port=datasource.port, database=datasource.sid or "", query=query,
        ).render_as_string(hide_password=False)

    def build_engine(self, datasource: DatasourceConfig, *, connection_string: str) -> sa.Engine | None:
        """The connect limit per address; over TCPS, a descriptor that says so, verified against ``ca_certificate``."""
        url = make_url(connection_string)
        connect_args: dict[str, Any] = {"tcp_connect_timeout": self.connect_limit(datasource)}
        if _over_tcps(url):
            connect_args.update(self._tcps_args(datasource, url=url))
        return sa.create_engine(url, **connection_policy.engine_kwargs(
            url=url, dialect=self, datasource=datasource, connect_args=connect_args,
        ))

    def _tcps_args(self, datasource: DatasourceConfig, *, url: URL) -> dict[str, Any]:
        """A host's descriptor names its protocol over any ``protocol`` argument, so TCPS gets its own descriptor."""
        args: dict[str, Any] = {}
        if url.host and (url.database or url_option(url, "service_name")):
            oracledb = import_driver("oracledb", datasource=datasource, dialect=self)
            target = {"sid": url.database} if url.database else {"service_name": url_option(url, "service_name")}
            args["dsn"] = oracledb.ConnectParams(
                host=url.host, port=url.port or _DEFAULT_PORT, protocol=_TCPS, ssl_server_dn_match=True, **target,
            ).get_connect_string()
        if datasource.ca_certificate:
            args["ssl_context"] = ssl.create_default_context(cadata=datasource.ca_certificate)
        return args

    def credentials_rejected(self, exc: BaseException) -> bool:
        return _REJECTED_CREDENTIALS in str(exc)

    def make_connection_read_only(self, dbapi_connection: Any, *, profile: ServerProfile) -> None:
        """23ai and later: the whole session; earlier servers start each transaction read-only instead."""
        if _session_read_only(dbapi_connection):
            _run(dbapi_connection, _SESSION_READ_ONLY)

    def begins_read_only(self, *, url: URL, datasource: DatasourceConfig) -> bool:
        return True

    def begin_read_only(self, dbapi_connection: Any) -> None:
        if not _session_read_only(dbapi_connection):
            _run(dbapi_connection, SET_TRANSACTION_READ_ONLY)

    def apply_session_overrides(self, dbapi_connection: Any, datasource: DatasourceConfig) -> None:
        """``schema_name`` as the session's current schema: a plain name unquoted, any other as one quoted identifier."""
        location = persisted_schema_location(datasource.schema_name, dialect=self, catalog=None)
        if location is None:
            return
        name = location.name
        schema = exp.to_identifier(str(name), quoted=needs_quotes(name, dialect=self)).sql(dialect=self.sqlglot_name)
        # sqlglot has no ALTER SESSION node: a Command around the rendered identifier.
        statement = exp.Command(this="ALTER", expression=f"SESSION SET CURRENT_SCHEMA = {schema}")
        try:
            with dbapi_connection.cursor() as cursor:
                cursor.execute(statement.sql(dialect=self.sqlglot_name))
        except Exception as exc:
            raise refusal(
                datasource, "schema_name", reason=f"schema_name could not be made the current schema: {exc}",
            ) from exc

    def reflect_default_schema(self, *, connection: sa.Connection | None, inspector: Any) -> str | None:
        """The session's current schema, read live: the Inspector's is cached before ``schema_name`` applies."""
        if connection is not None:
            try:
                row = connection.exec_driver_sql(_CURRENT_SCHEMA_SQL).fetchone()
            except Exception:  # noqa: BLE001 — the Inspector's reading below
                recover(connection)
            else:
                if row and isinstance(row[0], str) and row[0]:
                    return row[0]
        return super().reflect_default_schema(connection=connection, inspector=inspector)

    def reflect_schema_locations(
        self, *, connection: CatalogConnection | None, inspector: Any,
    ) -> list[SchemaLocation]:
        """Every user Oracle does not maintain, in SQLAlchemy's spelling."""
        own = exp.or_(exp.Is(this=col("oracle_maintained"), expression=exp.Null()),
                      exp.NEQ(this=col("oracle_maintained"), expression=exp.Literal.string("Y")))
        return self._users(connection=connection, inspector=inspector, where=own)

    def reflect_schema_exists(
        self, *, connection: CatalogConnection | None, inspector: Any, location: SchemaLocation,
        equality: NameEquality,
    ) -> bool:
        """Any user, maintained ones included: the listing leaves those out, yet they exist."""
        return listing_has(self._users(connection=connection, inspector=inspector), location, dialect=self,
                           equality=equality)

    def _users(
        self, *, connection: CatalogConnection | None, inspector: Any, where: exp.Condition | None = None,
    ) -> list[SchemaLocation]:
        query = exp.select(col("username")).from_(relation("all_users")).order_by(col("username"))
        if where is not None:
            query = query.where(where)
        normalize = inspector.dialect.normalize_name
        return [SchemaLocation(name=normalize(name)) for (name,) in fetch(connection, query, dialect=self.sqlglot_name)]
