"""Every REQUIRED and RECOMMENDED construct of Ossie's expression spec, with Ossie's value and its state per engine.

Scalars evaluate at ``orders.id = 3`` of ``tests._dev2215_fixtures`` (pending, amount 30, qty 1, created_at
2024-12-30 10:15:42, order_date 2024-12-30, shipped_at NULL, note 'c'); aggregates over all six orders; a window
runs over all six orders and is read at order 3.
"""

from __future__ import annotations

import datetime
import math
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import (
    ServerVersionError, TimeLiteralError, UnsupportedServerFunctionError,
)
from tests._ossie_gate import PASS, TIER1, Approx, Declared, Now, expand
from tests._ossie_gate import gap as gap_state
from tests._ossie_gate import passes
from tests._ossie_gate import refused as refused_state

#: The issues that will add each family of missing constructs.
FAMILIES: frozenset[str] = frozenset()

Kind = Literal["scalar", "aggregate", "window", "reserved"]


class Row(BaseModel):
    """One construct probe and its declared state on every Tier-1 engine."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    section: str
    form: str
    expression: str
    kind: Kind = "scalar"
    value: Any = None
    states: tuple[Declared, ...] = (PASS,)

    @property
    def id(self) -> str:
        return f"{self.form}|{self.expression}"

    @property
    def required(self) -> bool:
        return "(RECOMMENDED)" not in self.section

    def state(self, engine: str) -> Declared:
        return expand(self.id, self.states)[engine]

    @property
    def admitted(self) -> bool:
        """Passes on some engine outside strict."""
        return any(s.state == "pass" for s in self.states)


def ok(section: str, construct: str, expression: str, value: Any, *, kind: Kind = "scalar") -> Row:
    return Row(section=section, form=construct, expression=expression, value=value, kind=kind)


def gap(section: str, construct: str, expression: str, value: Any, *, issue: str, fails_with: type[BaseException],
        kind: Kind = "scalar", holds_on: frozenset[str] = frozenset()) -> Row:
    """A gap on every engine but ``holds_on``, where the construct already answers outside strict."""
    states = (gap_state(issue, fails_with, *(e for e in TIER1 if e not in holds_on)),
              *((passes(*holds_on),) if holds_on else ()))
    return Row(section=section, form=construct, expression=expression, value=value, kind=kind, states=states)


def refused(section: str, construct: str, expression: str, value: Any, *, error: type[BaseException],
            kind: Kind = "scalar") -> Row:
    return Row(section=section, form=construct, expression=expression, value=value, kind=kind,
               states=(refused_state(error),))


CORE = "Core Aggregation Functions (REQUIRED)"
STATS = "Statistical Aggregations (REQUIRED)"
PCT = "Percentile Functions (REQUIRED)"
APPROX = "Approximate Aggregations (RECOMMENDED)"
COND_AGG = "Conditional Aggregations (REQUIRED)"
FILTER = "FILTER (WHERE ...) (REQUIRED)"
AGG = "Measure Evaluation: AGG"
METRIC = "Metric Definition: METRIC (RESERVED)"
NOW = "Current Date/Time (REQUIRED)"
EXTRACTION = "Date/Time Extraction (REQUIRED)"
ALT = "Alternative Extraction Syntax (REQUIRED)"
TRUNC = "Date Truncation (REQUIRED)"
ARITH = "Date Arithmetic (REQUIRED)"
BUILD = "Date/Time Construction (REQUIRED)"
STRING = "String Manipulation (REQUIRED)"
SEARCH = "String Search (REQUIRED)"
PATTERN = "Pattern Matching (REQUIRED)"
REGEX = "Regular Expressions (RECOMMENDED)"
BASIC = "Basic Math (REQUIRED)"
NUMERIC = "Numeric Semantics"
ADVANCED = "Advanced Math (REQUIRED)"
TRIG = "Trigonometric (RECOMMENDED)"
COMPARE = "Comparison Functions (REQUIRED)"
CASE = "CASE Expression (REQUIRED)"
COND = "Conditional Functions (REQUIRED)"
BOOLEAN = "Boolean Functions (REQUIRED)"
SYNTAX = "Syntax"
RANKING = "Ranking Functions (REQUIRED)"
OFFSET = "Offset Functions (REQUIRED)"
WINDOW_AGG = "Window Aggregations (REQUIRED)"
NULL_ORDER = "Window ORDER BY NULL Placement"
CAST = "CAST (REQUIRED)"
TRY_CAST = "TRY_CAST (RECOMMENDED)"
#: Requirements outside the REQUIRED and RECOMMENDED headings: prose, and the window syntax's frame clauses.
PROSE = frozenset({AGG, NUMERIC, NULL_ORDER, SYNTAX})

TS = "orders.created_at"
#: Row 3's ``created_at`` per extraction part.
PARTS = {"YEAR": 2024, "QUARTER": 4, "MONTH": 12, "WEEK": 1, "DAY": 30, "DAYOFYEAR": 365, "HOUR": 10, "MINUTE": 15,
         "SECOND": 42}
TRUNCATED = {p: datetime.datetime.fromisoformat(v) for p, v in {
    "YEAR": "2024-01-01 00:00:00", "QUARTER": "2024-10-01 00:00:00", "MONTH": "2024-12-01 00:00:00",
    "WEEK": "2024-12-30 00:00:00", "DAY": "2024-12-30 00:00:00", "HOUR": "2024-12-30 10:00:00",
    "MINUTE": "2024-12-30 10:15:00", "SECOND": "2024-12-30 10:15:42"}.items()}
OVER = "OVER (ORDER BY orders.amount)"
JAN_15 = datetime.date(2024, 1, 15)
JAN_15_1030 = datetime.datetime(2024, 1, 15, 10, 30)
TEN_THIRTY = datetime.time(10, 30)
#: ISO numbering: row 3 is a Monday.
DAYOFWEEK = 1
#: The Sunday before row 3.
SUNDAY = f"DATEADD(day, -1, {TS})"
#: A NULL integer at row 3 (qty 1).
NULL_INT = "NULLIF(orders.qty, 1)"
#: The millisecond component of a whole-second timestamp.
MILLISECOND = 0
#: Order 3's value under ``OVER``: amounts ascending are 10, 20, 30, 40, 60, NULL.
WINDOW_VALUES = {"ROW_NUMBER": 3, "RANK": 3, "DENSE_RANK": 3, "NTILE": 1, "PERCENT_RANK": 0.4, "CUME_DIST": 0.5,
                 "LAG": 20, "LEAD": 40, "FIRST_VALUE": 10, "LAST_VALUE": 30, "NTH_VALUE": 20}
FRAMES = ("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
          "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING", "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")
#: Order 3's ``SUM(orders.amount) OVER (ORDER BY orders.id <frame>)``.
FRAME_VALUES = dict(zip(FRAMES, (60, 50, 90, 60)))
#: Spec form of each frame clause.
FRAME_FORMS = dict(zip(FRAMES, ("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                                "ROWS BETWEEN N PRECEDING AND CURRENT ROW",
                                "ROWS BETWEEN N PRECEDING AND N FOLLOWING",
                                "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")))


#: The gate's SQL Server (2022) has no regular expressions; 2025 runs these rows too.
NO_REGEX = "tsql"
#: Presto's time of day holds milliseconds: a finer literal is refused.
MILLISECOND_TIME = "presto"
#: REQUIRED cells refused where the database has no translation.
REQUIRED_REFUSALS = frozenset({("REGEXP_LIKE", NO_REGEX), ("TIME '10:30:00'", MILLISECOND_TIME)})
#: MySQL and MariaDB have no translation of ``REGEXP_COUNT``.
NO_REGEXP_COUNT = ("mysql", "mariadb")


def _regex(section: str, form: str, expression: str, value: Any) -> Row:
    return Row(section=section, form=form, expression=expression, value=value,
               states=(passes(*(e for e in TIER1 if e != NO_REGEX)), refused_state(ServerVersionError, NO_REGEX)))


def _regexp_count(section: str, form: str, expression: str, value: Any) -> Row:
    return Row(section=section, form=form, expression=expression, value=value,
               states=(passes(*(e for e in TIER1 if e != NO_REGEX and e not in NO_REGEXP_COUNT)),
                       refused_state(ServerVersionError, NO_REGEX),
                       refused_state(UnsupportedServerFunctionError, *NO_REGEXP_COUNT)))


def _window(section: str, form: str, expression: str, value: Any) -> Row:
    return ok(section, form, expression, value, kind="window")


ROWS: tuple[Row, ...] = (
    ok(CORE, "SUM", "SUM(orders.amount)", 160, kind="aggregate"),
    ok(CORE, "COUNT", "COUNT(orders.amount)", 5, kind="aggregate"),
    ok(CORE, "COUNT(*)", "COUNT(*)", 6, kind="aggregate"),
    ok(CORE, "COUNT(DISTINCT EXPR)", "COUNT(DISTINCT orders.status)", 3, kind="aggregate"),
    ok(CORE, "AVG", "AVG(orders.amount)", 32, kind="aggregate"),
    ok(CORE, "MIN", "MIN(orders.amount)", 10, kind="aggregate"),
    ok(CORE, "MAX", "MAX(orders.amount)", 60, kind="aggregate"),
    ok(STATS, "STDDEV", "STDDEV(orders.amount)", Approx(value=370 ** 0.5), kind="aggregate"),
    ok(STATS, "STDDEV_POP", "STDDEV_POP(orders.amount)", Approx(value=296 ** 0.5), kind="aggregate"),
    ok(STATS, "STDDEV_SAMP", "STDDEV_SAMP(orders.amount)", Approx(value=370 ** 0.5), kind="aggregate"),
    ok(STATS, "VARIANCE", "VARIANCE(orders.amount)", Approx(value=370), kind="aggregate"),
    ok(STATS, "VAR_POP", "VAR_POP(orders.amount)", Approx(value=296), kind="aggregate"),
    ok(STATS, "VAR_SAMP", "VAR_SAMP(orders.amount)", Approx(value=370), kind="aggregate"),
    ok(PCT, "MEDIAN", "MEDIAN(orders.amount)", 30, kind="aggregate"),
    ok(PCT, "PERCENTILE_CONT", "PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY orders.amount)", 20, kind="aggregate"),
    ok(PCT, "PERCENTILE_DISC", "PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY orders.amount)", 20, kind="aggregate"),
    ok(APPROX, "APPROX_COUNT_DISTINCT", "APPROX_COUNT_DISTINCT(orders.status)", Approx(value=3, tolerance=0.1),
       kind="aggregate"),
    ok(APPROX, "APPROX_PERCENTILE", "APPROX_PERCENTILE(orders.amount, 0.5)", Approx(value=30, tolerance=1),
       kind="aggregate"),
    ok(COND_AGG, "DISTINCT MODIFIER", "SUM(DISTINCT orders.qty)", 6, kind="aggregate"),
    ok(COND_AGG, "DISTINCT MODIFIER", "COUNT(DISTINCT orders.customer_id)", 4, kind="aggregate"),
    ok(COND_AGG, "FILTERED AGGREGATION VIA CASE", "SUM(CASE WHEN orders.status = 'paid' THEN orders.amount END)", 130,
       kind="aggregate"),
    ok(COND_AGG, "FILTERED AGGREGATION VIA CASE", "COUNT(CASE WHEN orders.status = 'paid' THEN 1 END)", 4,
       kind="aggregate"),
    ok(COND_AGG, "FILTERED AGGREGATION VIA FILTER (WHERE ...)",
       "SUM(orders.amount) FILTER (WHERE orders.status = 'paid')", 130, kind="aggregate"),
    ok(COND_AGG, "FILTERED AGGREGATION VIA FILTER (WHERE ...)", "COUNT(*) FILTER (WHERE orders.status = 'paid')", 4,
       kind="aggregate"),
    ok(FILTER, "FILTER (WHERE ...)", "COUNT(DISTINCT orders.customer_id) FILTER (WHERE orders.status = 'paid')", 3,
       kind="aggregate"),
    ok(FILTER, "FILTER (WHERE ...)", "AVG(orders.amount) FILTER (WHERE orders.status = 'paid')", 32.5,
       kind="aggregate"),
    ok(FILTER, "FILTER (WHERE ...)", "MAX(orders.qty) FILTER (WHERE orders.region = 'EU')", 2, kind="aggregate"),
    Row(section=AGG, form="AGG", expression="AGG(orders.amount)", kind="reserved"),
    Row(section=METRIC, form="METRIC", expression="METRIC(orders.amount)", kind="reserved"),
    ok(NOW, "CURRENT_DATE", "CURRENT_DATE", Now(kind="date")),
    ok(NOW, "CURRENT_DATE", "CURRENT_DATE()", Now(kind="date")),
    ok(NOW, "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP", Now(kind="timestamp")),
    ok(NOW, "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP()", Now(kind="timestamp")),
    ok(NOW, "CURRENT_TIME", "CURRENT_TIME", Now(kind="time")),
    ok(NOW, "CURRENT_TIME", "CURRENT_TIME()", Now(kind="time")),
    *(ok(EXTRACTION, p, f"{p}({TS})", PARTS[p])
      for p in ("YEAR", "QUARTER", "MONTH", "DAY", "DAYOFYEAR", "HOUR", "MINUTE", "SECOND")),
    ok(EXTRACTION, "HOUR", "HOUR(TIME '10:30:00')", 10),
    *(ok(ALT, f"EXTRACT({p})", f"EXTRACT({p} FROM {TS})", v) for p, v in PARTS.items()),
    *(ok(ALT, f"DATE_PART({p})", f"DATE_PART('{p.lower()}', {TS})", v) for p, v in PARTS.items()),
    *(ok(ALT, f"{fn}({p})", f"EXTRACT({p} FROM {TS})" if fn == "EXTRACT" else f"DATE_PART('{p.lower()}', {TS})", v)
      for p, v in (("DAYOFWEEK", DAYOFWEEK), ("MILLISECOND", MILLISECOND)) for fn in ("EXTRACT", "DATE_PART")),
    ok(ALT, "EXTRACT(DAYOFWEEK)", f"EXTRACT(DAYOFWEEK FROM {SUNDAY})", 7),
    ok(ALT, "DATE_PART(DAYOFWEEK)", f"DATE_PART('dayofweek', {SUNDAY})", 7),
    ok(TRUNC, "DATE_TRUNC", f"DATE_TRUNC('month', {TS})", TRUNCATED["MONTH"]),
    *(ok(TRUNC, f"DATE_TRUNC({p})", f"DATE_TRUNC('{p.lower()}', {TS})", v) for p, v in TRUNCATED.items()),
    ok(ARITH, "DATEADD", "DATEADD(day, 7, orders.order_date)", datetime.date(2025, 1, 6)),
    ok(ARITH, "DATEADD", "DATEADD(month, -1, orders.order_date)", datetime.date(2024, 11, 30)),
    ok(ARITH, "DATEDIFF", "DATEDIFF(day, orders.order_date, DATE '2025-01-09')", 10),
    ok(ARITH, "DATEDIFF", "DATEDIFF(month, orders.order_date, DATE '2025-03-01')", 3),
    ok(ARITH, "DATEDIFF", "DATEDIFF(month, DATE '2015-12-31', DATE '2016-01-01')", 1),
    ok(ARITH, "DATEDIFF", "DATEDIFF(year, DATE '2015-12-31', DATE '2016-01-01')", 1),
    ok(ARITH, "DATEDIFF", "DATEDIFF(month, DATE '2026-01-01', DATE '2026-01-31')", 0),
    ok(ARITH, "DATEDIFF",
       "DATEDIFF(day, TIMESTAMP_NTZ '2026-01-01 23:59:59', TIMESTAMP_NTZ '2026-01-02 00:00:01')", 1),
    ok(ARITH, "DATEDIFF", "DATEDIFF(month, DATE '2016-01-01', DATE '2015-12-31')", -1),
    ok(ARITH, "DATEDIFF", "DATEDIFF(week, DATEADD(day, -1, orders.order_date), orders.order_date)", 1),
    ok(BUILD, "DATE '2024-01-15'", "DATE '2024-01-15'", JAN_15),
    ok(BUILD, "TIMESTAMP_NTZ '2024-01-15 10:30:00'", "TIMESTAMP_NTZ '2024-01-15 10:30:00'", JAN_15_1030),
    ok(BUILD, "TIME '10:30:00'", "TIME '10:30:00'", TEN_THIRTY),
    Row(section=BUILD, form="TIME '10:30:00'", expression="TIME '10:30:00.123456'",
        value=datetime.time(10, 30, 0, 123456),
        states=(passes(*(e for e in TIER1 if e != MILLISECOND_TIME)), refused_state(TimeLiteralError, MILLISECOND_TIME))),
    ok(BUILD, "CAST('2024-01-15' AS DATE)", "CAST('2024-01-15' AS DATE)", JAN_15),
    ok(BUILD, "CAST('2024-01-15 10:30:00' AS TIMESTAMP_NTZ)", "CAST('2024-01-15 10:30:00' AS TIMESTAMP_NTZ)",
       JAN_15_1030),
    ok(BUILD, "CAST('10:30:00' AS TIME)", "CAST('10:30:00' AS TIME)", TEN_THIRTY),
    ok(BUILD, "TO_DATE", "TO_DATE('2024-01-15')", JAN_15),
    ok(BUILD, "TO_TIMESTAMP", "TO_TIMESTAMP('2024-01-15 10:30:00')", JAN_15_1030),
    ok(STRING, "CONCAT", "CONCAT(orders.status, '-', orders.note)", "pending-c"),
    ok(STRING, "||", "orders.status || orders.note", "pendingc"),
    ok(STRING, "LENGTH", "LENGTH(orders.status)", 7),
    ok(STRING, "LOWER", "LOWER('AbC')", "abc"),
    ok(STRING, "UPPER", "UPPER(orders.status)", "PENDING"),
    ok(STRING, "TRIM", "TRIM('  x  ')", "x"),
    ok(STRING, "LTRIM", "LTRIM('  x  ')", "x  "),
    ok(STRING, "RTRIM", "RTRIM('  x  ')", "  x"),
    ok(STRING, "LEFT", "LEFT(orders.status, 3)", "pen"),
    ok(STRING, "RIGHT", "RIGHT(orders.status, 3)", "ing"),
    ok(STRING, "SUBSTRING", "SUBSTRING(orders.status, 2, 3)", "end"),
    ok(STRING, "REPLACE", "REPLACE(orders.status, 'en', 'EN')", "pENding"),
    ok(STRING, "SPLIT_PART", "SPLIT_PART('a-b-c', '-', 2)", "b"),
    ok(SEARCH, "POSITION", "POSITION('d' IN orders.status)", 4),
    ok(SEARCH, "CHARINDEX", "CHARINDEX('d', orders.status)", 4),
    ok(SEARCH, "CONTAINS", "CONTAINS(orders.status, 'end')", True),
    ok(SEARCH, "STARTSWITH", "STARTSWITH(orders.status, 'pe')", True),
    ok(SEARCH, "ENDSWITH", "ENDSWITH(orders.status, 'ing')", True),
    ok(PATTERN, "LIKE", "orders.status LIKE 'pe%'", True),
    ok(PATTERN, "ILIKE", "orders.status ILIKE 'PE%'", True),
    _regex(PATTERN, "REGEXP_LIKE", "REGEXP_LIKE(orders.status, '^pe')", True),
    _regex(REGEX, "REGEXP_EXTRACT", "REGEXP_EXTRACT(orders.status, 'e.d')", "end"),
    _regex(REGEX, "REGEXP_REPLACE", "REGEXP_REPLACE(orders.status, 'n', 'N')", "peNdiNg"),
    _regexp_count(REGEX, "REGEXP_COUNT", "REGEXP_COUNT(orders.status, 'n')", 2),
    ok(BASIC, "ABS", "ABS(-2.5)", 2.5),
    ok(BASIC, "ROUND", "ROUND(orders.amount / 7, 2)", 4.29),
    ok(BASIC, "FLOOR", "FLOOR(-2.5)", -3),
    ok(BASIC, "CEIL", "CEIL(2.1)", 3),
    ok(BASIC, "CEILING", "CEILING(2.1)", 3),
    ok(BASIC, "TRUNC", "TRUNC(2.789, 1)", 2.7),
    ok(BASIC, "TRUNCATE", "TRUNCATE(2.789, 1)", 2.7),
    ok(BASIC, "MOD", "MOD(orders.qty + 6, 4)", 3),
    ok(BASIC, "SIGN", "SIGN(-3)", -1),
    ok(NUMERIC, "ROUND TIES", "ROUND(2.5, 0)", 3),
    ok(NUMERIC, "ROUND TIES", "ROUND(-2.5, 0)", -3),
    ok(NUMERIC, "ROUND TIES", "ROUND(0.125, 2)", 0.13),
    ok(NUMERIC, "ROUND TIES", "ROUND(CAST(2.5 AS DOUBLE), 0)", 3),
    ok(NUMERIC, "ROUND TIES", "ROUND(CAST(-2.5 AS DOUBLE), 0)", -3),
    ok(NUMERIC, "ROUND TIES", "ROUND(CAST(0.125 AS DOUBLE), 2)", 0.13),
    ok(NUMERIC, "ROUND TIES", "ROUND(CAST(-0.125 AS DOUBLE), 2)", -0.13),
    ok(NUMERIC, "ROUND TIES", "ROUND(orders.amount / 12, 0)", 3),
    ok(NUMERIC, "ROUND TIES", "ROUND(-orders.amount / 12, 0)", -3),
    ok(NUMERIC, "ROUND TIES", "ROUND(orders.qty / 2, 0)", 1),
    ok(NUMERIC, "ROUND NEGATIVE DIGITS", "ROUND(1250, -2)", 1300),
    ok(NUMERIC, "ROUND NEGATIVE DIGITS", "ROUND(1234.5678, -1)", 1230),
    ok(NUMERIC, "TRUE DIVISION", "5 / 2", 2.5),
    ok(NUMERIC, "TRUE DIVISION", "orders.qty / 2", 0.5),
    ok(ADVANCED, "POWER", "POWER(2, 10)", 1024),
    ok(ADVANCED, "SQRT", "SQRT(16)", 4),
    ok(ADVANCED, "EXP", "EXP(0)", 1),
    ok(ADVANCED, "LN", "LN(1)", 0),
    ok(ADVANCED, "LOG", "LOG(2, 8)", Approx(value=3)),
    ok(ADVANCED, "LOG10", "LOG10(1000)", Approx(value=3)),
    ok(TRIG, "SIN", "SIN(0)", 0),
    ok(TRIG, "COS", "COS(0)", 1),
    ok(TRIG, "TAN", "TAN(0)", 0),
    ok(TRIG, "ASIN", "ASIN(1)", Approx(value=math.pi / 2)),
    ok(TRIG, "ACOS", "ACOS(1)", 0),
    ok(TRIG, "ATAN", "ATAN(1)", Approx(value=math.pi / 4)),
    ok(TRIG, "ATAN2", "ATAN2(1, 1)", Approx(value=math.pi / 4)),
    ok(TRIG, "RADIANS", "RADIANS(180)", Approx(value=math.pi)),
    ok(TRIG, "DEGREES", "DEGREES(0)", 0),
    ok(TRIG, "PI", "PI()", Approx(value=math.pi)),
    ok(COMPARE, "GREATEST", "GREATEST(1, 5, 3)", 5),
    ok(COMPARE, "LEAST", "LEAST(4, 2, 8)", 2),
    ok(COMPARE, "GREATEST", f"GREATEST({NULL_INT}, 5)", None),
    ok(COMPARE, "GREATEST", f"GREATEST(1, {NULL_INT}, 3)", None),
    ok(COMPARE, "LEAST", f"LEAST({NULL_INT}, 5)", None),
    ok(COMPARE, "LEAST", f"LEAST(4, {NULL_INT}, 8)", None),
    ok(COMPARE, "LEAST", "LEAST(orders.order_date, orders.shipped_at)", None),
    ok(CASE, "SEARCHED CASE", "CASE WHEN orders.amount > 20 THEN 'big' ELSE 'small' END", "big"),
    ok(CASE, "SIMPLE CASE", "CASE orders.status WHEN 'pending' THEN 1 WHEN 'paid' THEN 2 ELSE 0 END", 1),
    ok(COND, "IF", "IF(orders.amount > 20, 1, 0)", 1),
    ok(COND, "IFF", "IFF(orders.amount > 20, 1, 0)", 1),
    ok(COND, "NULLIF", "NULLIF(orders.qty, 1)", None),
    ok(COND, "COALESCE", "COALESCE(NULL, orders.status, 'x')", "pending"),
    ok(COND, "IFNULL", "IFNULL(NULLIF(orders.status, 'pending'), 'x')", "x"),
    ok(COND, "NVL", "NVL(NULLIF(orders.status, 'pending'), 'x')", "x"),
    ok(COND, "NVL2", "NVL2(orders.status, 'y', 'n')", "y"),
    ok(COND, "ZEROIFNULL", "ZEROIFNULL(orders.amount)", 30),
    ok(COND, "NULLIFZERO", "NULLIFZERO(orders.amount)", 30),
    ok(BOOLEAN, "BOOLEAN", "TRUE", True),
    ok(BOOLEAN, "BOOLEAN", "FALSE", False),
    ok(BOOLEAN, "NOT", "NOT (orders.qty > 1)", True),
    ok(BOOLEAN, "AND", "orders.qty = 1 AND orders.amount > 20", True),
    ok(BOOLEAN, "OR", "orders.qty = 2 OR orders.amount > 20", True),
    *(_window(SYNTAX, FRAME_FORMS[f], f"SUM(orders.amount) OVER (ORDER BY orders.id {f})", FRAME_VALUES[f])
      for f in FRAMES),
    *(_window(SYNTAX, f"NULLS {p}", f"RANK() OVER (ORDER BY orders.amount DESC NULLS {p})", v)
      for p, v in (("FIRST", 4), ("LAST", 3))),
    *(_window(RANKING, f, f"{f}({arg}) {OVER}", WINDOW_VALUES[f]) for f, arg in (
        ("ROW_NUMBER", ""), ("RANK", ""), ("DENSE_RANK", ""), ("NTILE", "2"), ("PERCENT_RANK", ""),
        ("CUME_DIST", ""))),
    *(_window(OFFSET, f, f"{f}({args}) {OVER}", WINDOW_VALUES[f]) for f, args in (
        ("LAG", "orders.amount, 1, 0"), ("LEAD", "orders.amount, 1, 0"), ("FIRST_VALUE", "orders.amount"),
        ("LAST_VALUE", "orders.amount"), ("NTH_VALUE", "orders.amount, 2"))),
    _window(WINDOW_AGG, "RUNNING TOTAL", "SUM(orders.amount) OVER (ORDER BY orders.order_date)", 60),
    _window(WINDOW_AGG, "RUNNING AVERAGE",
            "AVG(orders.amount) OVER (ORDER BY orders.order_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)", 20),
    _window(WINDOW_AGG, "PARTITION TOTALS", "SUM(orders.amount) OVER (PARTITION BY orders.region)", 70),
    _window(WINDOW_AGG, "PERCENT OF TOTAL", "orders.amount / SUM(orders.amount) OVER () * 100", 18.75),
    _window(NULL_ORDER, "DEFAULT NULL PLACEMENT", "RANK() OVER (ORDER BY orders.amount DESC)", 4),
    ok(CAST, "CAST AS VARCHAR", "CAST(orders.qty AS VARCHAR)", "1"),
    ok(CAST, "CAST AS STRING", "CAST(orders.qty AS STRING)", "1"),
    ok(CAST, "CAST AS INTEGER", "CAST(2.5 AS INTEGER)", 3),
    ok(CAST, "CAST AS INT", "CAST(-2.5 AS INT)", -3),
    ok(CAST, "CAST AS BIGINT", "CAST(orders.amount / 8 AS BIGINT)", 4),
    ok(CAST, "CAST AS DECIMAL", "CAST(12.345 AS DECIMAL(10, 2))", 12.35),
    ok(CAST, "CAST AS DECIMAL", "CAST(12.5 AS DECIMAL)", Decimal("12.5")),
    ok(CAST, "CAST AS DECIMAL", "CAST('9007199254740993e0' AS DECIMAL(20,0))", 9007199254740993),
    ok(CAST, "CAST AS DECIMAL", "CAST('12345e-2' AS DECIMAL(10,2))", Decimal("123.45")),
    ok(CAST, "CAST AS DECIMAL", "CAST('1.2345e1' AS DECIMAL(10,3))", Decimal("12.345")),
    ok(CAST, "CAST AS DECIMAL", "CAST('1.25e0' AS DECIMAL(5,1))", Decimal("1.3")),
    ok(CAST, "CAST AS NUMERIC", "CAST(orders.amount / 8 AS NUMERIC(10, 1))", 3.8),
    ok(CAST, "CAST AS FLOAT", "CAST(orders.qty AS FLOAT)", 1),
    ok(CAST, "CAST AS DOUBLE", "CAST('2.5' AS DOUBLE)", 2.5),
    ok(CAST, "CAST AS BOOLEAN", "CAST(orders.qty + 4 AS BOOLEAN)", True),
    ok(CAST, "CAST AS BOOLEAN", "CAST(0 AS BOOLEAN)", False),
    ok(CAST, "CAST AS DATE", "CAST('2024-01-15' AS DATE)", JAN_15),
    ok(CAST, "CAST AS TIMESTAMP", "CAST('2024-01-15 10:30:00' AS TIMESTAMP)", JAN_15_1030),
    ok(CAST, "CAST AS TIMESTAMP_NTZ", "CAST('2024-01-15 10:30:00' AS TIMESTAMP_NTZ)", JAN_15_1030),
    ok(CAST, "CAST AS TIME", "CAST('10:30:00' AS TIME)", TEN_THIRTY),
    ok(CAST, "CAST AS VARCHAR", "CAST('abcdef' AS VARCHAR(3))", "abc"),
    ok(TRY_CAST, "TRY_CAST", "TRY_CAST('12' AS INTEGER)", 12),
    ok(TRY_CAST, "TRY_CAST", "TRY_CAST('x' AS INTEGER)", None),
    ok(TRY_CAST, "TRY_CAST", "TRY_CAST(2.5 AS INT)", 3),
    ok(TRY_CAST, "TRY_CAST", "TRY_CAST(5 AS BOOLEAN)", True),
)
