"""Seeds and builders for range keys bounded by points (spec: models/range-keys, queries/carried-instants,
sql/conditioned-joins).

Tables (datasource ``test``)::

    levels (account, line, changed_on, seq, product, tier):
        A 1 2026-03-01 1 P bronze | A 1 2026-03-01 2 P silver | A 1 2026-03-05 1 P gold | B 1 2026-03-01 1 P iron
    steps (account, line, day, seq):
        A 1 2026-03-01 1 | A 1 2026-03-01 2 | A 1 2026-03-03 1 | A 1 2026-03-05 4 | A 1 2026-02-01 9 | B 1 2026-03-01 1
    price (product, tier, valid_from, valid_to, fee):
        P bronze 2026-01-01 NULL 1 | P silver 2026-01-01 2026-03-02 2 | P silver 2026-03-02 NULL 3
        P gold 2026-01-01 NULL 5 | P iron 2026-01-01 NULL 7
    periods (account, line, last_day):
        A 1 2026-02-15 | A 1 2026-03-01 | A 1 2026-03-04 | A 1 2026-03-31
    other_log (account, line, changed_on, seq, note, grp): A 1 2026-03-01 2 x g | A 1 2026-03-03 1 y g
    seq_bands (grp, lo, hi, label): g 1 3 low | g 4 9 high

The field ``date`` of ``levels`` and ``other_log`` reads the column ``changed_on``; ``next_date`` and ``next_seq`` are
the next row's start of the same ``(account, line)``.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any, Optional

from slayer.core.enums import DataType
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._conditioned_fixtures import _f, dataset, interval_test, norm, q, rel
from tests._dev1737_fixtures import TableSpec, exec_engine

_LOG_COLUMNS = [("account", "TEXT"), ("line", "INT"), ("changed_on", "DATE"), ("seq", "INT")]
LEVEL_ROWS = [("A", 1, "2026-03-01", 1, "P", "bronze"), ("A", 1, "2026-03-01", 2, "P", "silver"),
              ("A", 1, "2026-03-05", 1, "P", "gold"), ("B", 1, "2026-03-01", 1, "P", "iron")]
STEP_ROWS = [("A", 1, "2026-03-01", 1), ("A", 1, "2026-03-01", 2), ("A", 1, "2026-03-03", 1),
             ("A", 1, "2026-03-05", 4), ("A", 1, "2026-02-01", 9), ("B", 1, "2026-03-01", 1)]
PRICE = TableSpec(name="price", columns=[("product", "TEXT"), ("tier", "TEXT"), ("valid_from", "DATE"),
                                         ("valid_to", "DATE"), ("fee", "DOUBLE")],
                  rows=[("P", "bronze", "2026-01-01", None, 1.0), ("P", "silver", "2026-01-01", "2026-03-02", 2.0),
                        ("P", "silver", "2026-03-02", None, 3.0), ("P", "gold", "2026-01-01", None, 5.0),
                        ("P", "iron", "2026-01-01", None, 7.0)])
PERIODS = TableSpec(name="periods", columns=[("account", "TEXT"), ("line", "INT"), ("last_day", "DATE")],
                    rows=[("A", 1, "2026-02-15"), ("A", 1, "2026-03-01"), ("A", 1, "2026-03-04"),
                          ("A", 1, "2026-03-31")])
OTHER_LOG = TableSpec(name="other_log", columns=[*_LOG_COLUMNS, ("note", "TEXT"), ("grp", "TEXT")],
                      rows=[("A", 1, "2026-03-01", 2, "x", "g"), ("A", 1, "2026-03-03", 1, "y", "g")])
SEQ_BANDS = TableSpec(name="seq_bands", columns=[("grp", "TEXT"), ("lo", "INT"), ("hi", "INT"), ("label", "TEXT")],
                      rows=[("g", 1, 3, "low"), ("g", 4, 9, "high")])


def levels_table(rows: Optional[list[tuple]] = None, *, name: str = "levels") -> TableSpec:
    return TableSpec(name=name, columns=[*_LOG_COLUMNS, ("product", "TEXT"), ("tier", "TEXT")],
                     rows=rows if rows is not None else LEVEL_ROWS)


def steps_table(rows: Optional[list[tuple]] = None, *, name: str = "steps") -> TableSpec:
    return TableSpec(name=name, columns=[("account", "TEXT"), ("line", "INT"), ("day", "DATE"), ("seq", "INT")],
                     rows=rows if rows is not None else STEP_ROWS)


def point_tables(*, level_rows: Optional[list[tuple]] = None, step_rows: Optional[list[tuple]] = None,
                 ) -> list[TableSpec]:
    return [levels_table(level_rows), steps_table(step_rows), PRICE, PERIODS, OTHER_LOG, SEQ_BANDS]


# --------------------------------------------------------------------------- #
# Conditions
# --------------------------------------------------------------------------- #
def lower_test(via: str, *, day: str = "day", seq: str = "seq") -> str:
    """The point ``(day, seq)`` at or after ``via``'s ``(date, seq)``."""
    return f"({day} > {via}.date or ({day} = {via}.date and {seq} >= {via}.seq))"


def upper_test(via: str, *, day: str = "day", seq: str = "seq", guarded: bool = True) -> str:
    """The point ``(day, seq)`` before ``via``'s ``(next_date, next_seq)``, an open end matching when ``guarded``."""
    test = f"{day} < {via}.next_date or ({day} = {via}.next_date and {seq} < {via}.next_seq)"
    return f"({via}.next_date is null or {test})" if guarded else f"({test})"


def point_test(via: str, *, day: str = "day", seq: str = "seq", guarded: bool = True) -> str:
    return f"{lower_test(via, day=day, seq=seq)} and {upper_test(via, day=day, seq=seq, guarded=guarded)}"


CUR = point_test("cur")
#: ``CUR`` with the operands of each comparison and the branches of each ``or`` and ``and`` the other way round.
CUR_REORDERED = ("((cur.date = day and cur.seq <= seq) or cur.date < day) and "
                 "((day = cur.next_date and seq < cur.next_seq) or day < cur.next_date or cur.next_date is null)")
LEVEL_AT = interval_test("last_day", via="level_at", start="date", end="next_date")
AT = interval_test("as_of()", via="at")
AT1 = interval_test("as_of(1)", via="at1")
OTHER = point_test("other", day="as_of(1)", seq="as_of(2)")
SEQ_BAND = "as_of(2) >= seq_band.lo and as_of(2) <= seq_band.hi"
LEVEL_PAIRS = [("account", "account"), ("line", "line")]
POINT_KEY = {"key": ["account", "line"], "start": ["date", "seq"], "end": ["next_date", "next_seq"]}


def lead_end(field: str, *, date_column: str = "changed_on", order: Optional[str] = None, offset: str = "") -> str:
    """``field`` of the next row of one ``(account, line)``, rows ordered by ``order`` (default: date, then seq)."""
    return (f"lead({field}{offset}) over (partition by account, line "
            f"order by {order or f'{date_column}, seq'})")


# --------------------------------------------------------------------------- #
# Datasets
# --------------------------------------------------------------------------- #
def _log_fields(*, date_column: str, next_date: Optional[str], next_seq: Optional[str],
                seq_not_null: bool = False) -> list[Any]:
    start = _f("date", DataType.DATE, expression=None if date_column == "date" else date_column)
    seq = _f("seq", DataType.INTEGER).model_copy(update={"not_null": seq_not_null})
    return [_f("account"), _f("line", DataType.INTEGER), start, seq,
            _f("next_date", DataType.DATE, expression=next_date or lead_end(date_column, date_column=date_column)),
            _f("next_seq", DataType.INTEGER, expression=next_seq or lead_end("seq", date_column=date_column))]


def levels_dataset(*, date_column: str = "changed_on", next_date: Optional[str] = None,
                   next_seq: Optional[str] = None, range_keys: Optional[list[dict]] = None,
                   relationships: Optional[list[DatasetRelationship]] = None, name: str = "levels",
                   extra_fields: Optional[list[Any]] = None, seq_not_null: bool = True) -> SlayerDataset:
    """``levels`` with the as-of key on ``[date, seq]``, ``seq`` declared ``not_null``, and the hops ``at`` / ``at1``
    to ``price`` and ``other`` to ``other_log``, unless replaced."""
    if relationships is None:
        relationships = [
            rel("price", pairs=[("product", "product"), ("tier", "tier")], condition=AT, name="at"),
            rel("price", pairs=[("product", "product"), ("tier", "tier")], condition=AT1, name="at1"),
            rel("other_log", pairs=LEVEL_PAIRS, condition=OTHER, name="other")]
    fields = [*_log_fields(date_column=date_column, next_date=next_date, next_seq=next_seq,
                           seq_not_null=seq_not_null), _f("product"),
              _f("tier"), *(extra_fields or [])]
    return dataset(name, fields, relationships=relationships, source="levels",
                   range_keys=[POINT_KEY] if range_keys is None else range_keys)


def generic_levels_dataset(name: str = "levels") -> SlayerDataset:
    """``levels`` whose ends are ``lead(x, 1)``: the same values over an ordinary range key."""
    return levels_dataset(name=name, next_date=lead_end("changed_on", offset=", 1"),
                          next_seq=lead_end("seq", offset=", 1"))


def steps_dataset() -> SlayerDataset:
    return dataset("steps", [_f("account"), _f("line", DataType.INTEGER), _f("day", DataType.DATE),
                             _f("seq", DataType.INTEGER)])


def price_dataset() -> SlayerDataset:
    return dataset("price", [_f("product"), _f("tier"), _f("valid_from", DataType.DATE),
                             _f("valid_to", DataType.DATE), _f("fee", DataType.FLOAT)],
                   range_keys=[{"key": ["product", "tier"], "start": "valid_from", "end": "valid_to"}])


def periods_dataset(condition: str = LEVEL_AT) -> SlayerDataset:
    return dataset("periods", [_f("account"), _f("line", DataType.INTEGER), _f("last_day", DataType.DATE)],
                   relationships=[rel("levels", pairs=LEVEL_PAIRS, condition=condition, name="level_at")])


def other_log_dataset(relationships: Optional[list[DatasetRelationship]] = None) -> SlayerDataset:
    if relationships is None:
        relationships = [rel("seq_bands", pairs=[("grp", "grp")], condition=SEQ_BAND, name="seq_band")]
    return dataset("other_log", [*_log_fields(date_column="changed_on", next_date=None, next_seq=None), _f("note"),
                                 _f("grp")], relationships=relationships, range_keys=[POINT_KEY])


def seq_bands_dataset() -> SlayerDataset:
    return dataset("seq_bands", [_f("grp"), _f("lo", DataType.INTEGER), _f("hi", DataType.INTEGER), _f("label")],
                   range_keys=[{"key": ["grp"], "start": "lo", "end": "hi", "end_inclusive": True}])


SPAN_COLUMNS = [("k", "INT"), ("d", "DATE"), ("s", "INT"), ("e", "DATE"), ("es", "INT")]


def spans_dataset(**flags: Any) -> SlayerDataset:
    """``spans(k, d, s, e, es)`` with the ordinary range key ``[(d, s), (e, es))`` per ``k``."""
    return dataset("spans", [_f("k", DataType.INTEGER), _f("d", DataType.DATE), _f("s", DataType.INTEGER),
                             _f("e", DataType.DATE), _f("es", DataType.INTEGER)],
                   range_keys=[{"key": ["k"], "start": ["d", "s"], "end": ["e", "es"], **flags}])


def cur_rel(condition: str = CUR, *, to: str = "levels", pairs: Optional[list[tuple[str, str]]] = None,
            **extra: Any) -> DatasetRelationship:
    return rel(to, pairs=LEVEL_PAIRS if pairs is None else pairs, condition=condition, name="cur", **extra)


def point_datasets(**replace: SlayerDataset) -> list[SlayerDataset]:
    """Every dataset of the seed, each replaceable by name."""
    out = {d.name: d for d in (levels_dataset(), steps_dataset(), price_dataset(), periods_dataset(),
                               other_log_dataset(), seq_bands_dataset())}
    out.update(replace)
    return list(out.values())


@contextlib.asynccontextmanager
async def point_engine(backend: str, datasets: Optional[list[SlayerDataset]] = None, *,
                       level_rows: Optional[list[tuple]] = None, step_rows: Optional[list[tuple]] = None,
                       ) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the seed; ``datasets`` defaults to ``point_datasets()``."""
    async with exec_engine(backend, tables=point_tables(level_rows=level_rows, step_rows=step_rows),
                           datasets=datasets if datasets is not None else point_datasets()) as eng:
        yield eng


# --------------------------------------------------------------------------- #
# The step query
# --------------------------------------------------------------------------- #
STEP_KEY = ("k.account", "k.day", "k.seq")


def cur_extension(condition: str = CUR, *, to: str = "levels", pairs: Optional[list[tuple[str, str]]] = None,
                  **extra: Any) -> dict[str, Any]:
    """The query-scoped relationship ``cur`` from the stage ``k`` to ``to`` on ``pairs`` (default
    ``[account, line]``)."""
    pairs = LEVEL_PAIRS if pairs is None else pairs
    return {"dataset": "k", "relationships": [{
        "to": to, "name": "cur", "from_columns": [a for a, _ in pairs], "to_columns": [b for _, b in pairs],
        "condition": condition, **extra}]}


def k_stage(steps: str = "steps") -> SlayerQuery:
    """The stage ``k(account, line, day, seq)``, one row per row of ``steps``."""
    return q(name="k", population=steps, distinct_dimension_values=False,
             dimensions=[f"{steps}.account", f"{steps}.line", f"{steps}.day", f"{steps}.seq"])


def over_k(*, condition: str = CUR, to: str = "levels", pairs: Optional[list[tuple[str, str]]] = None,
           **body: Any) -> SlayerQuery:
    """A query over ``k`` declaring ``cur``."""
    return q(population="k", extensions=[cur_extension(condition, to=to, pairs=pairs)], **body)


def step_queries(*read: str, condition: str = CUR, to: str = "levels", steps: str = "steps",
                 pairs: Optional[list[tuple[str, str]]] = None) -> list[SlayerQuery | dict[Any, Any]]:
    """``k`` and a query reading each step's key and ``read`` across ``cur``, one row per step."""
    return [k_stage(steps), over_k(condition=condition, to=to, pairs=pairs, distinct_dimension_values=False,
                                   dimensions=[*STEP_KEY, *read])]


def per_step(resp: SlayerResponse, value: str) -> dict[tuple[Any, ...], Any]:
    """``{(account, day, seq): row[value]}``; a repeated step is a failure."""
    out: dict[tuple[Any, ...], Any] = {}
    for row in resp.data:
        key = tuple(norm(row[k]) for k in STEP_KEY)
        assert key not in out, (key, resp.data)
        out[key] = norm(row[value])
    return out


def step(day: str, seq: Optional[int], account: str = "A") -> tuple[Any, ...]:
    return account, day, None if seq is None else float(seq)


#: The tier in effect at each step.
STEP_TIERS = {step("2026-03-01", 1): "bronze", step("2026-03-01", 2): "silver", step("2026-03-03", 1): "silver",
              step("2026-03-05", 4): "gold", step("2026-02-01", 9): None, step("2026-03-01", 1, "B"): "iron"}
#: The ``price`` fee in effect on each step's day, for the tier in effect at the step.
STEP_FEES = {step("2026-03-01", 1): 1.0, step("2026-03-01", 2): 2.0, step("2026-03-03", 1): 3.0,
             step("2026-03-05", 4): 5.0, step("2026-02-01", 9): None, step("2026-03-01", 1, "B"): 7.0}
#: The ``other_log`` note in effect at each step.
STEP_NOTES = {step("2026-03-01", 1): None, step("2026-03-01", 2): "x", step("2026-03-03", 1): "y",
              step("2026-03-05", 4): "y", step("2026-02-01", 9): None, step("2026-03-01", 1, "B"): None}
#: The band of each step's ``seq``, where an ``other_log`` row is in effect.
STEP_BANDS = {step("2026-03-01", 1): None, step("2026-03-01", 2): "low", step("2026-03-03", 1): "low",
              step("2026-03-05", 4): "high", step("2026-02-01", 9): None, step("2026-03-01", 1, "B"): None}
#: The tier in effect at the end of each period: the last row of a date, never an earlier one.
PERIOD_TIERS = {"2026-02-15": None, "2026-03-01": "silver", "2026-03-04": "silver", "2026-03-31": "gold"}
