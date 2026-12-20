"""Shared fixtures for rank-family ordering direction and NULL-input semantics over the sales graph."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import sqlglot
from pydantic import BaseModel
from sqlglot import exp
from sqlglot.expressions.core import Expression

from tests._dev1847_fixtures import _SALES_ROWS_WIDE

RANK_FNS = (exp.Rank, exp.DenseRank, exp.PercentRank, exp.Ntile)
DIALECTS = ["postgres", "sqlite", "duckdb", "tsql", "bigquery"]

#: sum(amount) by region; Void's two rows are all-NULL.
REGION_TOTALS = {"North": 90.0, "South": 140.0, "East": 180.0, "Gap": 20.0, "Void": None}
RANK_ASC = {"Gap": 1, "North": 2, "South": 3, "East": 4, "Void": None}
RANK_DESC = {"East": 1, "South": 2, "North": 3, "Gap": 4, "Void": None}
NTILE2 = {"Gap": 1, "North": 1, "South": 2, "East": 2, "Void": None}
PERCENT_RANK = {"Gap": 0.0, "North": 1 / 3, "South": 2 / 3, "East": 1.0, "Void": None}
#: rank(min(city), direction='asc') by region: Alpha, Alpha, Delta, Kappa, Xi.
MIN_CITY_RANK_ASC = {"North": 1, "South": 1, "East": 3, "Gap": 4, "Void": 5}
#: rank(sum(amount), partition_by=region, direction='asc') over [region, city].
CITY_RANK_ASC = {
    ("East", "Delta"): 1, ("East", "Epsilon"): 1, ("East", "Zeta"): 3,
    ("North", "Alpha"): 1, ("North", "Beta"): 2,
    ("South", "Alpha"): 1, ("South", "Gamma"): 2,
    ("Gap", "Kappa"): 1, ("Gap", None): 2,
    ("Void", "Xi"): None,
}
#: dense_rank(sum(amount), partition_by=region, direction='desc') over [region, city].
CITY_DENSE_DESC = {
    ("East", "Zeta"): 1, ("East", "Delta"): 2, ("East", "Epsilon"): 2,
    ("North", "Beta"): 1, ("North", "Alpha"): 2,
    ("South", "Gamma"): 1, ("South", "Alpha"): 2,
    ("Gap", None): 1, ("Gap", "Kappa"): 2,
    ("Void", "Xi"): None,
}
#: rank(city, partition_by=region, direction='asc') over [region, city].
CITY_NAME_RANK_ASC = {
    ("East", "Delta"): 1, ("East", "Epsilon"): 2, ("East", "Zeta"): 3,
    ("North", "Alpha"): 1, ("North", "Beta"): 2,
    ("South", "Alpha"): 1, ("South", "Gamma"): 2,
    ("Gap", "Kappa"): 1, ("Gap", None): None,
    ("Void", "Xi"): 1,
}


#: Multi-key rank-family oracles over [region, city]; each is re-derived from the rows by the self-check tests.
#: rank(order_by=[desc(sum(amount)), asc(city)], partition_by=region).
TIE_RANK_ASC_CITY = {
    ("East", "Zeta"): 1, ("East", "Delta"): 2, ("East", "Epsilon"): 3,
    ("North", "Beta"): 1, ("North", "Alpha"): 2,
    ("South", "Gamma"): 1, ("South", "Alpha"): 2,
    ("Gap", None): 1, ("Gap", "Kappa"): 2,
    ("Void", "Xi"): None,
}
#: ... with desc(city).
TIE_RANK_DESC_CITY = {**TIE_RANK_ASC_CITY, ("East", "Epsilon"): 2, ("East", "Delta"): 3}
#: dense_rank(order_by=[desc(sum(amount)), desc(sum(quantity))], partition_by=region).
DENSE_AMOUNT_QUANTITY = dict(TIE_RANK_ASC_CITY)
#: rank(order_by=[desc(sum(amount) / sum(quantity)), asc(city)], partition_by=region).
RATIO_RANK = {**TIE_RANK_ASC_CITY, ("East", "Epsilon"): 1, ("East", "Zeta"): 2, ("East", "Delta"): 3}
#: rank(order_by=[asc(rank(sum(amount), partition_by=region, direction='desc')), asc(city)]).
NESTED_RANK = {
    ("North", "Beta"): 1, ("South", "Gamma"): 2, ("East", "Zeta"): 3, ("Gap", None): 4,
    ("North", "Alpha"): 5, ("South", "Alpha"): 5, ("East", "Delta"): 7, ("East", "Epsilon"): 8,
    ("Gap", "Kappa"): 9, ("Void", "Xi"): None,
}
#: ntile(n=2, order_by=[desc(sum(amount)), desc(city)], partition_by=region).
NTILE_TIE_DESC_CITY = {
    ("East", "Zeta"): 1, ("East", "Epsilon"): 1, ("East", "Delta"): 2,
    ("North", "Beta"): 1, ("North", "Alpha"): 2,
    ("South", "Gamma"): 1, ("South", "Alpha"): 2,
    ("Gap", None): 1, ("Gap", "Kappa"): 2,
    ("Void", "Xi"): None,
}
#: ... with asc(city).
NTILE_TIE_ASC_CITY = {**NTILE_TIE_DESC_CITY, ("East", "Delta"): 1, ("East", "Epsilon"): 2}
#: max over [region] of the tie-break rank.
MAX_TIE_RANK = {"East": 3, "North": 2, "South": 2, "Gap": 2, "Void": None}
#: weighted_avg(amount, weight=rank(order_by=[asc(<region total>), desc(<[region, city] total>)])): 2428 / 59.
WEIGHTED_TIE_RANK = 2428 / 59
#: ntile(sum(amount), n=2, direction='desc') / percent_rank(..., direction='desc') by region.
NTILE2_DESC = {"East": 1, "South": 1, "North": 2, "Gap": 2, "Void": None}
PERCENT_RANK_DESC = {"East": 0.0, "South": 1 / 3, "North": 2 / 3, "Gap": 1.0, "Void": None}
#: rank(order_by=[asc(city), asc(region)]): a NULL first key ranks NULL.
NULL_FIRST_KEY_RANK = {
    ("North", "Alpha"): 1, ("South", "Alpha"): 2, ("North", "Beta"): 3, ("East", "Delta"): 4,
    ("East", "Epsilon"): 5, ("South", "Gamma"): 6, ("Gap", "Kappa"): 7, ("Void", "Xi"): 8, ("East", "Zeta"): 9,
    ("Gap", None): None,
}
#: rank(order_by=[asc(region), asc(city)]): a NULL later key sorts as the largest value.
NULL_LATER_KEY_ASC = {
    ("East", "Delta"): 1, ("East", "Epsilon"): 2, ("East", "Zeta"): 3, ("Gap", "Kappa"): 4, ("Gap", None): 5,
    ("North", "Alpha"): 6, ("North", "Beta"): 7, ("South", "Alpha"): 8, ("South", "Gamma"): 9, ("Void", "Xi"): 10,
}
#: ... with desc(city).
NULL_LATER_KEY_DESC = {
    ("East", "Zeta"): 1, ("East", "Epsilon"): 2, ("East", "Delta"): 3, ("Gap", None): 4, ("Gap", "Kappa"): 5,
    ("North", "Beta"): 6, ("North", "Alpha"): 7, ("South", "Gamma"): 8, ("South", "Alpha"): 9, ("Void", "Xi"): 10,
}


def cell_sums(key: Callable[[tuple], Tuple], *, column: int = 4) -> Dict[Tuple, Optional[float]]:
    """sum(row[column]) per ``key(row)``; an all-NULL cell is NULL."""
    acc: Dict[Tuple, Optional[float]] = {}
    for row in _SALES_ROWS_WIDE:
        k, a = key(row), row[column]
        prev = acc.get(k)
        acc[k] = prev if a is None else (prev or 0.0) + a
    return acc


def cell_totals(key: Callable[[tuple], Tuple]) -> Dict[Tuple, Optional[float]]:
    """sum(amount) per ``key(row)``; an all-NULL cell is NULL."""
    return cell_sums(key)


def _ahead(a: Tuple, b: Tuple, descending: Sequence[bool]) -> bool:
    """``a`` sorts strictly before ``b``: each key in its direction, NULL the largest value."""
    for x, y, desc in zip(a, b, descending, strict=True):
        if x == y:
            continue
        x_larger = x is None if x is None or y is None else x > y
        return x_larger is desc
    return False


def sort_rank(cells: Mapping[Tuple, Tuple], *, descending: Sequence[bool],
              part: Callable[[Tuple], Any] = lambda k: k[0], dense: bool = False) -> Dict[Tuple, Optional[int]]:
    """Rank of each cell by its sort-key tuple within ``part(cell)``; a NULL first key ranks NULL."""
    groups: Dict = defaultdict(dict)
    for k, v in cells.items():
        groups[part(k)][k] = v
    out: Dict[Tuple, Optional[int]] = {}
    for members in groups.values():
        ranked = [v for v in members.values() if v[0] is not None]
        for k, v in members.items():
            ahead = [x for x in ranked if _ahead(x, v, descending)]
            out[k] = None if v[0] is None else 1 + (len(set(ahead)) if dense else len(ahead))
    return out


def sort_ntile(cells: Mapping[Tuple, Tuple], *, n: int, descending: Sequence[bool],
               part: Callable[[Tuple], Any] = lambda k: k[0]) -> Dict[Tuple, Optional[int]]:
    """NTILE(n) of each cell by its sort-key tuple within ``part(cell)``; remaining ties by the cell; NULL first key NULL."""
    groups: Dict = defaultdict(dict)
    for k, v in cells.items():
        groups[part(k)][k] = v
    out: Dict[Tuple, Optional[int]] = {}
    for members in groups.values():
        out.update({k: None for k, v in members.items() if v[0] is None})
        ranks = sort_rank(members, descending=descending, part=lambda _: None)
        ordered = sorted((k for k in members if ranks[k] is not None), key=lambda k: (ranks[k], repr(k)))
        base, extra = divmod(len(ordered), n)
        buckets = [b + 1 for b in range(n) for _ in range(base + (1 if b < extra else 0))]
        out.update(zip(ordered, buckets))
    return out


def rank_within(values: Mapping[Tuple, Any], *, descending: bool, dense: bool = False) -> Dict[Tuple, Optional[int]]:
    """Competition (or dense) rank within ``k[0]``; a NULL value ranks NULL."""
    groups: Dict = defaultdict(dict)
    for k, v in values.items():
        groups[k[0]][k] = v
    out: Dict[Tuple, Optional[int]] = {}
    for cells in groups.values():
        nonnull = [v for v in cells.values() if v is not None]
        for k, v in cells.items():
            if v is None:
                out[k] = None
                continue
            ahead = [x for x in nonnull if (x > v if descending else x < v)]
            out[k] = 1 + (len(set(ahead)) if dense else len(ahead))
    return out


class LaterKey(BaseModel):
    """A sort key after the first: its value, direction and effective NULL placement."""

    sql: str
    descending: bool
    nulls_first: bool


class RankWindow(BaseModel):
    """The ordering-relevant shape of one emitted rank-family window."""

    fn: str
    order_sql: str
    descending: bool
    partition_sql: List[str]
    null_flag: bool
    null_guarded: bool
    later: List[LaterKey] = []
    #: ``ntile``'s tie-breaking ORDER BY terms after the written keys: the cell's grain columns.
    tie_sql: List[str] = []


def _is_null_test(node: Expression, target: str, dialect: str) -> bool:
    return isinstance(node, exp.Is) and isinstance(node.expression, exp.Null) and (
        node.this.sql(dialect=dialect) == target)


def _is_null_flag(node: Expression, target: str, dialect: str) -> bool:
    """``CASE WHEN <target> IS NULL THEN 1 ELSE 0 END``."""
    if not isinstance(node, exp.Case) or len(node.args.get("ifs") or []) != 1:
        return False
    [branch] = node.args["ifs"]
    default = node.args.get("default")
    return (_is_null_test(branch.this, target, dialect)
            and branch.args.get("true") is not None and branch.args["true"].sql() == "1"
            and default is not None and default.sql() == "0")


def _is_null_guard(window: exp.Window, target: str, dialect: str) -> bool:
    """The window is the ELSE of ``CASE WHEN <target> IS NULL THEN NULL ELSE <window> END``."""
    case = window.parent
    if not isinstance(case, exp.Case) or case.args.get("default") is not window:
        return False
    ifs = case.args.get("ifs") or []
    return (len(ifs) == 1 and _is_null_test(ifs[0].this, target, dialect)
            and isinstance(ifs[0].args.get("true"), exp.Null))


def _later_keys(terms: List[Expression], *, count: int, dialect: str) -> Tuple[List[LaterKey], List[Expression]]:
    """``count`` later keys off the front of ``terms`` (a NULL-flag ``CASE`` term folds into the key it precedes)."""
    keys: List[LaterKey] = []
    rest = list(terms)
    for _ in range(count):
        term = rest.pop(0)
        if rest and _is_null_flag(term.this, rest[0].this.sql(dialect=dialect), dialect):
            item = rest.pop(0)
            keys.append(LaterKey(sql=item.this.sql(dialect=dialect), descending=bool(item.args.get("desc")),
                                 nulls_first=bool(term.args.get("desc"))))
            continue
        keys.append(LaterKey(sql=term.this.sql(dialect=dialect), descending=bool(term.args.get("desc")),
                             nulls_first=bool(term.args.get("nulls_first"))))
    return keys, rest


def rank_windows(sql: str, *, dialect: str, later: int = 0) -> List[RankWindow]:
    """Every rank-family window in ``sql``, in document order; each has ``later`` sort keys after the first."""
    out: List[RankWindow] = []
    for window in sqlglot.parse_one(sql, read=dialect).find_all(exp.Window):
        if not isinstance(window.this, RANK_FNS):
            continue
        ordered, *terms = window.args["order"].expressions
        later_keys, ties = _later_keys(terms, count=later, dialect=dialect)
        assert not ties or isinstance(window.this, exp.Ntile), "only ntile breaks ties by the cell"
        target = ordered.this.sql(dialect=dialect)
        parts = window.args.get("partition_by") or []
        flags = [p for p in parts if _is_null_flag(p, target, dialect)]
        out.append(RankWindow(
            fn=type(window.this).__name__.upper(),
            order_sql=target,
            descending=bool(ordered.args.get("desc")),
            partition_sql=[p.sql(dialect=dialect) for p in parts if p not in flags],
            null_flag=len(flags) == 1,
            null_guarded=_is_null_guard(window, target, dialect),
            later=later_keys,
            tie_sql=[t.this.sql(dialect=dialect) for t in ties],
        ))
    return out
