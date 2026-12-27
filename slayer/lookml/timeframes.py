"""The value Looker gives each timeframe of a time dimension group and each interval of a duration group, as SQL."""

from __future__ import annotations

import re

from sqlglot import exp

from slayer.core.enums import DataType

#: Timeframes a query buckets the group's one field to, with the SLayer granularity of each (``None``: the time).
BUCKETS: dict[str, str | None] = {
    "raw": None, "time": None, "date": "day", "week": "week", "month": "month", "quarter": "quarter", "year": "year",
    "hour": "hour", "minute": "minute", "second": "second", "millisecond": None, "microsecond": None,
}
_BUCKET_N = re.compile(r"^(hour|minute|second|millisecond)\d+$")
WEEK_DAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
_SECONDS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 604800}
_MONTHS = {"month": 1, "quarter": 3, "year": 12}


def is_bucket(timeframe: str) -> bool:
    return timeframe in BUCKETS or bool(_BUCKET_N.match(timeframe))


def filter_period(timeframe: str, *, week_start: int) -> str | None:
    """The SLayer period a filter on bucket ``timeframe`` matches whole: ``None`` for a moment, ``""`` for none."""
    if timeframe == "week":
        return {0: "week", 6: "week_sunday"}.get(week_start, "")
    if _BUCKET_N.match(timeframe):
        return ""
    return BUCKETS.get(timeframe)


def _fmt(value: exp.Expr, pattern: str) -> exp.Expr:
    return exp.TimeToStr(this=value.copy(), format=exp.Literal.string(pattern))


def _part(part: str, value: exp.Expr) -> exp.Expr:
    return exp.Extract(this=exp.var(part), expression=value.copy())


def _concat(*parts: exp.Expr) -> exp.Expr:
    return exp.Concat(expressions=[exp.Cast(this=p, to=exp.DataType.build("TEXT")) if not isinstance(p, exp.Literal)
                                   else p for p in parts], safe=True)


def _mod(left: exp.Expr, right: int) -> exp.Expr:
    return exp.Mod(this=exp.paren(left), expression=exp.Literal.number(right))


def _week_start(value: exp.Expr, *, week_start: int) -> exp.Expr:
    shift = (7 - week_start) % 7
    if not shift:
        return exp.Cast(this=exp.DateTrunc(this=value.copy(), unit=exp.var("WEEK")), to=exp.DataType.build("DATE"))
    moved = exp.DateAdd(this=value.copy(), expression=exp.Literal.number(shift), unit=exp.var("DAY"))
    start = exp.DateAdd(this=exp.DateTrunc(this=moved, unit=exp.var("WEEK")),
                        expression=exp.Literal.number(-shift), unit=exp.var("DAY"))
    return exp.Cast(this=start, to=exp.DataType.build("DATE"))


def _quarter(value: exp.Expr) -> exp.Expr:
    return _concat(_part("YEAR", value), exp.Literal.string("-Q"), _part("QUARTER", value))


def bucket(timeframe: str, value: exp.Expr, *, week_start: int) -> exp.Expr | None:
    """The value Looker gives ``${group_<timeframe>}``; ``None`` when SLayer has no such form."""
    forms = {
        "raw": lambda: value.copy(), "time": lambda: value.copy(),
        "date": lambda: exp.Cast(this=value.copy(), to=exp.DataType.build("DATE")),
        "week": lambda: _week_start(value, week_start=week_start),
        "month": lambda: _fmt(value, "%Y-%m"), "quarter": lambda: _quarter(value),
        "year": lambda: _part("YEAR", value), "hour": lambda: _fmt(value, "%Y-%m-%d %H"),
        "minute": lambda: _fmt(value, "%Y-%m-%d %H:%M"), "second": lambda: _fmt(value, "%Y-%m-%d %H:%M:%S"),
    }
    form = forms.get(timeframe)
    return form() if form is not None else None


def _fiscal_month(value: exp.Expr, *, offset: int) -> exp.Expr:
    month = _part("MONTH", value)
    if not offset:
        return month
    return exp.Add(this=_mod(exp.Add(this=month, expression=exp.Literal.number(11 - offset)), 12),
                   expression=exp.Literal.number(1))


def _fiscal_year(value: exp.Expr, *, offset: int) -> exp.Expr:
    if not offset:
        return _part("YEAR", value)
    return _part("YEAR", exp.DateAdd(this=value.copy(), expression=exp.Literal.number(-offset), unit=exp.var("MONTH")))


def _fiscal_quarter_number(value: exp.Expr, *, offset: int) -> exp.Expr:
    zero_based = exp.Sub(this=_fiscal_month(value, offset=offset), expression=exp.Literal.number(1))
    return exp.Add(this=exp.IntDiv(this=exp.paren(zero_based), expression=exp.Literal.number(3)),
                   expression=exp.Literal.number(1))


def extraction(timeframe: str, value: exp.Expr, *, week_start: int,
               fiscal_offset: int) -> tuple[exp.Expr, DataType] | None:
    """The field an extraction timeframe imports as, with its type; ``None`` when SLayer has no such form."""
    day_index: exp.Expr = exp.Sub(this=_part("ISODOW", value), expression=exp.Literal.number(1))
    if week_start:  # the week's first day reads 0
        day_index = _mod(exp.Add(this=day_index, expression=exp.Literal.number(7 - week_start)), 7)
    forms: dict[str, tuple[exp.Expr, DataType]] = {
        "day_of_week": (_fmt(value, "%A"), DataType.STRING),
        "day_of_week_index": (day_index, DataType.INTEGER),
        "day_of_month": (_part("DAY", value), DataType.INTEGER),
        "day_of_year": (exp.DayOfYear(this=value.copy()), DataType.INTEGER),
        "week_of_year": (_part("WEEK", value), DataType.INTEGER),
        "month_num": (_part("MONTH", value), DataType.INTEGER),
        "month_name": (_fmt(value, "%B"), DataType.STRING),
        "quarter_of_year": (_concat(exp.Literal.string("Q"), _part("QUARTER", value)), DataType.STRING),
        "hour_of_day": (_part("HOUR", value), DataType.INTEGER),
        "time_of_day": (_fmt(value, "%H:%M"), DataType.STRING),
        "fiscal_month_num": (_fiscal_month(value, offset=fiscal_offset), DataType.INTEGER),
        "fiscal_quarter_of_year": (_concat(exp.Literal.string("Q"),
                                           _fiscal_quarter_number(value, offset=fiscal_offset)), DataType.STRING),
        "fiscal_quarter": (_concat(_fiscal_year(value, offset=fiscal_offset), exp.Literal.string("-Q"),
                                   _fiscal_quarter_number(value, offset=fiscal_offset)), DataType.STRING),
        "fiscal_year": (_concat(exp.Literal.string("FY"), _fiscal_year(value, offset=fiscal_offset)), DataType.STRING),
    }
    return forms.get(timeframe)


def extraction_type(timeframe: str) -> DataType | None:
    """The type extraction ``timeframe`` imports as; ``None`` when SLayer has no such form."""
    found = extraction(timeframe, exp.column("t"), week_start=0, fiscal_offset=0)
    return found[1] if found is not None else None


def duration(interval: str, start: exp.Expr, end: exp.Expr) -> exp.Expr | None:
    """Whole ``interval``s from ``start`` to ``end``, floored, as Looker counts them; ``None`` for no such form."""
    if interval in _SECONDS:
        seconds = exp.Sub(this=exp.TimeToUnix(this=end.copy()), expression=exp.TimeToUnix(this=start.copy()))
        return exp.Cast(this=exp.Floor(this=exp.Div(this=exp.paren(seconds),
                                                    expression=exp.Literal.number(_SECONDS[interval]))),
                        to=exp.DataType.build("BIGINT"))
    if interval in _MONTHS:
        months = exp.Add(
            this=exp.Mul(this=exp.paren(exp.Sub(this=_part("YEAR", end), expression=_part("YEAR", start))),
                         expression=exp.Literal.number(12)),
            expression=exp.Sub(this=_part("MONTH", end), expression=_part("MONTH", start)))
        reached = exp.DateAdd(this=start.copy(), expression=exp.paren(months.copy()), unit=exp.var("MONTH"))
        whole = exp.Sub(this=exp.paren(months), expression=exp.Case(
            ifs=[exp.If(this=exp.GT(this=reached, expression=end.copy()), true=exp.Literal.number(1))],
            default=exp.Literal.number(0)))
        if _MONTHS[interval] == 1:
            return whole
        return exp.Cast(this=exp.Floor(this=exp.Div(this=exp.paren(whole),
                                                    expression=exp.Literal.number(_MONTHS[interval]))),
                        to=exp.DataType.build("BIGINT"))
    return None
