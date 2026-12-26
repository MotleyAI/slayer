"""Windows a database without ``RANGE`` frames cannot run as written, rewritten exactly over windows it can.

An ordered window over whole peer groups or the whole partition becomes the equal ``ROWS`` window. A running frame (up
to the current row's last peer, or from its first) and ``LAG`` / ``LEAD`` with a default wrap their SELECT in levels:
its own rows with the values the windows read, a ``ROW_NUMBER`` of each window's order, then the window ordered by that
number, which every level reads so tied rows keep one order. A running value is read at its peer group's boundary row;
an offset reads the row number to tell a missing row from a NULL one.
"""

from __future__ import annotations

from typing import Callable, List, Optional

from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression

from slayer.core.errors import WindowFunctionError
from slayer.sql.dialects._ordered_set_split import grouping_term, own_nodes
from slayer.sql.minted_columns import identifiers_in, minted_column

__all__ = ["peer_windows"]

_UNBOUNDED, _CURRENT = "UNBOUNDED", "CURRENT ROW"
_RANKING = (exp.RowNumber, exp.Rank, exp.DenseRank, exp.PercentRank, exp.CumeDist, exp.Ntile)
#: (start, end) bounds of a ``RANGE`` frame, each ``preceding`` / ``current`` / ``following``.
_RUNNING, _RUNNING_FROM = ("preceding", "current"), ("current", "following")
_WHOLE, _PEERS = ("preceding", "following"), ("current", "current")


def _rows(start: tuple[str, Optional[str]], end: tuple[str, Optional[str]]) -> exp.WindowSpec:
    return exp.WindowSpec(kind="ROWS", start=start[0], start_side=start[1], end=end[0], end_side=end[1])


def _bound(point: object, side: Optional[str], *, database: str) -> str:
    if point == _CURRENT:
        return "current"
    if point == _UNBOUNDED and side:
        return side.lower()
    raise WindowFunctionError(
        summary=f"A RANGE frame with an offset cannot run on {database}, which has no RANGE frames.",
        suggestion="Use a ROWS frame, or a RANGE frame bounded by UNBOUNDED and CURRENT ROW.",
    )


def _range_bounds(window: exp.Window, *, database: str) -> Optional[tuple[str, str]]:
    """The ``RANGE`` frame an ordered window computes over (the running one when it states none); ``None``: ``ROWS``."""
    spec = window.args.get("spec")
    if spec is None:
        return _RUNNING
    if str(spec.args.get("kind") or "").upper() != "RANGE":
        return None
    start = _bound(spec.args.get("start"), spec.args.get("start_side"), database=database)
    end_point = spec.args.get("end")
    end = "current" if end_point is None else _bound(end_point, spec.args.get("end_side"), database=database)
    return start, end


def _needs_levels(window: exp.Window, *, database: str) -> bool:
    """Whether ``window`` needs the level rewrite; a whole-partition or peer-group frame is rewritten in place."""
    call = window.this
    if isinstance(call, (exp.Lag, exp.Lead)):
        return call.args.get("default") is not None
    if isinstance(call, _RANKING):
        return False
    order = window.args.get("order")
    if order is None:
        if _range_bounds(window, database=database) is not None:  # a ROWS frame bounds rows, not peers
            window.set("spec", None)  # every row is a peer: the frame is the partition
        return False
    bounds = _range_bounds(window, database=database)
    if bounds == _WHOLE:
        window.set("spec", _rows((_UNBOUNDED, "PRECEDING"), (_UNBOUNDED, "FOLLOWING")))
    elif bounds == _PEERS:
        keys = [item.this.copy() for item in order.expressions]
        window.set("partition_by", [*(window.args.get("partition_by") or []), *keys])
        window.set("spec", _rows((_UNBOUNDED, "PRECEDING"), (_UNBOUNDED, "FOLLOWING")))
    elif bounds is not None and bounds not in (_RUNNING, _RUNNING_FROM):
        raise WindowFunctionError(summary=f"The frame of `{window.sql()}` holds no rows.",
                                  suggestion="Start the frame at or before its end.")
    return bounds in (_RUNNING, _RUNNING_FROM)


def peer_windows(statement: Expression, *, database: str) -> Expression:
    """``statement`` with every window ``database`` cannot run as written rewritten as above."""
    for select in list(statement.find_all(exp.Select)):  # NOSONAR(S7504) — each rewrite edits the tree being walked
        windows = [n for n in own_nodes(select) if isinstance(n, exp.Window) and _needs_levels(n, database=database)]
        if windows:
            _Levels(select, taken=identifiers_in(statement)).rewrite(windows)
    return statement


def _reads_rows(node: Expr) -> bool:
    return any(isinstance(n, (exp.Column, exp.Star, exp.AggFunc, exp.Window)) for n in node.walk())


def _star(alias: str) -> exp.Column:
    return exp.Column(this=exp.Star(), table=exp.to_identifier(alias))


def _derived(select: exp.Select, *, alias: str) -> exp.From:
    return exp.From(this=exp.Subquery(this=select, alias=exp.TableAlias(this=exp.to_identifier(alias))))


def _over(inner: exp.Select, *, alias: str, extra: List[Expr]) -> exp.Select:
    """``SELECT alias.*, extra… FROM (inner) AS alias``."""
    outer = exp.Select(expressions=[_star(alias), *extra])
    outer.set("from_", _derived(inner, alias=alias))
    return outer


class _Levels:
    """``select`` rewritten over three levels: its rows (``l0``), row numbers (``l1``), the windows (``l2``)."""

    def __init__(self, select: exp.Select, *, taken: set[str]) -> None:
        self.select = select
        self.taken = taken
        self.l0, self.l1, self.l2 = self._name("l0"), self._name("l1"), self._name("l2")
        self.atoms: List[Expr] = []
        self._kept: List[Expr] = []
        self.numbers: List[Expr] = []
        self.windowed: List[Expr] = []

    def _name(self, base: str) -> str:
        name = minted_column(base, taken=self.taken)
        self.taken.add(name)
        return name

    @staticmethod
    def _read(level: str, name: str) -> exp.Column:
        return exp.column(name, table=level)

    def _atom(self, node: Expr) -> str:
        """``node`` (row-level at ``select``) as a column of ``l0``."""
        name = self._name("a")
        self.atoms.append(node.copy().as_(name))
        return name

    def _value(self, node: Expr) -> Callable[[str], Expr]:
        """``node`` as read at a level: a constant as itself, else an ``l0`` column."""
        if not _reads_rows(node):
            return lambda _level: node.copy()
        name = self._atom(node)
        return lambda level: self._read(level, name)

    def rewrite(self, windows: List[exp.Window]) -> None:
        select = self.select
        group = select.args.get("group")
        if group is not None:
            group.set("expressions", [grouping_term(k, select) for k in group.expressions])
        targets = {id(w): self._window(w) for w in windows}
        projections = self._projections(targets)
        order = select.args.get("order")
        if order is not None:
            order.set("expressions", [self._order_item(item, targets) for item in order.expressions])
        l0 = exp.Select(expressions=self._kept + self.atoms, **{
            k: select.args[k] for k in ("from_", "joins", "where", "group", "having") if select.args.get(k)})
        l1 = _over(l0, alias=self.l0, extra=self.numbers)
        l2 = _over(l1, alias=self.l1, extra=self.windowed)
        for key in ("joins", "where", "group", "having"):
            select.set(key, None)
        select.set("from_", _derived(l2, alias=self.l2))
        select.set("expressions", projections)

    # -- projections ------------------------------------------------------------------------------------------------

    def _projections(self, targets: dict[int, Callable[[], Expr]]) -> List[Expr]:
        """The outer projections; ``_kept``: those computed at ``l0`` as written."""
        star = any(isinstance(p, exp.Star) or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
                   for p in self.select.expressions)
        out: List[Expr] = [_star(self.l2)] if star else []
        for projection in self.select.expressions:
            if not any(id(n) in targets for n in projection.walk()):
                named = projection if isinstance(projection, exp.Alias) or star else exp.alias_(
                    projection, projection.alias_or_name)
                self._kept.append(named)
                if not star:
                    out.append(self._read(self.l2, named.alias_or_name).as_(named.alias_or_name))
                continue
            out.append(self._outer(projection, targets))
        return out

    def _outer(self, node: Expr, targets: dict[int, Callable[[], Expr]]) -> Expr:
        """``node`` at the outer level: each rewritten window its value, every other row read an ``l0`` column."""
        if id(node) in targets:
            return targets[id(node)]()
        if not any(id(n) in targets for n in node.walk()):
            return self._value(node)(self.l2)
        rebuilt = node.copy()
        for key, original in node.args.items():
            if isinstance(original, list):
                rebuilt.set(key, [self._outer(o, targets) if isinstance(o, Expr) else o for o in original])
            elif isinstance(original, Expr):
                rebuilt.set(key, self._outer(original, targets))
        return rebuilt

    def _order_item(self, item: Expr, targets: dict[int, Callable[[], Expr]]) -> Expr:
        """An ORDER BY item: an output name as written, anything else read through the levels."""
        value = item.this if isinstance(item, exp.Ordered) else item
        outputs = {p.alias_or_name for p in self.select.expressions}
        if isinstance(value, exp.Column) and not value.table and value.name in outputs:
            return item
        if isinstance(item, exp.Ordered):
            rebuilt = item.copy()
            rebuilt.set("this", self._outer(value, targets))
            return rebuilt
        return self._outer(item, targets)

    # -- windows ------------------------------------------------------------------------------------------------------

    def _window(self, window: exp.Window) -> Callable[[], Expr]:
        """Register ``window``'s levels; the builder of its outer value."""
        partition = [self._value(p) for p in window.args.get("partition_by") or []]
        order_items = window.args["order"].expressions if window.args.get("order") else []
        keys = [(self._value(item.this), item) for item in order_items]
        number = self._name("rn")

        def ordered(level: str) -> exp.Order:
            items = []
            for read, item in keys:
                copied = item.copy()
                copied.set("this", read(level))
                copied.meta.update(item.meta)
                items.append(copied)
            return exp.Order(expressions=items)

        self.numbers.append(exp.Window(this=exp.RowNumber(), partition_by=[p(self.l0) for p in partition] or None,
                                       order=ordered(self.l0)).as_(number))
        by_number = exp.Order(expressions=[exp.Ordered(this=self._read(self.l1, number))])
        call = window.this
        if isinstance(call, (exp.Lag, exp.Lead)):
            return self._offset(call, partition=partition, number=number, by_number=by_number)
        return self._running(window, partition=partition, peers=[read for read, _ in keys], number=number,
                             by_number=by_number)

    def _call(self, call: Expr) -> Expr:
        """The window's call over ``l1`` reads of its arguments."""
        rebuilt = call.copy()
        for key, value in call.args.items():
            if isinstance(value, exp.Distinct):
                rebuilt.set(key, exp.Distinct(expressions=[self._value(e)(self.l1) for e in value.expressions]))
            elif isinstance(value, Expr) and not isinstance(value, exp.Star):
                rebuilt.set(key, self._value(value)(self.l1))
        return rebuilt

    def _running(
        self, window: exp.Window, *, partition: List[Callable[[str], Expr]], peers: List[Callable[[str], Expr]],
        number: str, by_number: exp.Order,
    ) -> Callable[[], Expr]:
        running = _range_bounds(window, database="") == _RUNNING
        frame = _rows((_UNBOUNDED, "PRECEDING"), (_CURRENT, None)) if running else _rows(
            (_CURRENT, None), (_UNBOUNDED, "FOLLOWING"))
        value = self._name("w")
        self.windowed.append(exp.Window(this=self._call(window.this), partition_by=[p(self.l1) for p in partition]
                                        or None, order=by_number, spec=frame).as_(value))

        def outer() -> Expr:
            boundary = exp.Ordered(this=self._read(self.l2, number), desc=running)
            return exp.Window(this=exp.FirstValue(this=self._read(self.l2, value)),
                              partition_by=[r(self.l2) for r in (*partition, *peers)] or None,
                              order=exp.Order(expressions=[boundary]),
                              spec=_rows((_UNBOUNDED, "PRECEDING"), (_UNBOUNDED, "FOLLOWING")))

        return outer

    def _offset(
        self, call: exp.Lag | exp.Lead, *, partition: List[Callable[[str], Expr]], number: str, by_number: exp.Order,
    ) -> Callable[[], Expr]:
        offset_node = call.args.get("offset")
        offset = self._value(offset_node) if offset_node is not None else (lambda _level: exp.Literal.number(1))
        default = self._value(call.args["default"])
        shifted = call.copy()
        shifted.set("this", self._value(call.this)(self.l1))
        shifted.set("offset", offset(self.l1))
        shifted.set("default", None)
        value = self._name("w")
        self.windowed.append(exp.Window(this=shifted, partition_by=[p(self.l1) for p in partition] or None,
                                        order=by_number).as_(value))
        size: Optional[str] = None
        if isinstance(call, exp.Lead):
            size = self._name("n")
            self.windowed.append(exp.Window(this=exp.Count(this=exp.Star()),
                                            partition_by=[p(self.l1) for p in partition] or None).as_(size))

        def outer() -> Expr:
            position = self._read(self.l2, number)
            if size is None:
                present: Expression = exp.GT(this=position, expression=offset(self.l2))
            else:
                present = exp.LTE(this=exp.Add(this=position, expression=offset(self.l2)),
                                  expression=self._read(self.l2, size))
            return exp.Case(ifs=[exp.If(this=present, true=self._read(self.l2, value))], default=default(self.l2))

        return outer
