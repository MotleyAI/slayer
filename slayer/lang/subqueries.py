"""Subqueries in expressions, lowered to stages: a singleton read across the product hop when uncorrelated, a
query-local relationship from the enclosing query's population on its correlation keys when correlated."""

from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import SubqueryShapeError
from slayer.core.syntax import (
    AggCall, Arith, BoolOp, Cmp, DottedRef, Exists, InSubquery, Literal, Ref, ScalarCall, ScalarSubquery, SelectItem,
    SqlExpr, SqlQuery, SqlSelect, UnaryOp, statement_text, walk_parsed,
)
from slayer.lang.bind import Binder, OuterRef, Use, text_of
from slayer.lang.native import Native
from slayer.lang.refusals import refuse_correlation
from slayer.lang.scope import Source

if TYPE_CHECKING:
    from slayer.lang.lower import _SelectLowering

_TRUE, _FALSE, _NULL = Literal(value=True), Literal(value=False), Literal(value=None)
_ZERO, _ONE = Literal(value=Decimal(0)), Literal(value=Decimal(1))
#: For each ordering comparison: the extreme of the subquery's values ``ALL`` compares with, then ``ANY``.
_EXTREMES = {">": ("max", "min"), ">=": ("max", "min"), "<": ("min", "max"), "<=": ("min", "max")}


class SubqueryRows(BaseModel):
    """A subquery's result rows: one column per select item (``width``), then one per correlation key, each named
    with the enclosing query's column it equals; ``unique`` when each key has one row by construction."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    source: Source
    width: int
    keys: List[Tuple[str, Any]] = []
    unique: bool = False
    #: The subquery aggregates: its value over no rows is its aggregates' empty values, not NULL.
    aggregated: bool = False


class PendingGuard(BaseModel):
    """A scalar subquery not unique by construction: the native tree reading its row count, its text, and the
    ``WHERE`` conjunct holding it (``None`` elsewhere)."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    count: Any
    subquery: str
    conjunct: Optional[int] = None


def _is(value: Any) -> Any:
    return Cmp(op="is not", left=value, right=_NULL)


def _iif(condition: Any, then: Any, otherwise: Any) -> Any:
    return ScalarCall(name="iif", args=(condition, then, otherwise))


def _and(*operands: Any) -> Any:
    return BoolOp(op="and", operands=tuple(operands))


def _or(*operands: Any) -> Any:
    return BoolOp(op="or", operands=tuple(operands))


def _coalesce(value: Any) -> Any:
    return ScalarCall(name="coalesce", args=(value, _ZERO))


def _truth(true: Any, false: Any) -> Any:
    """TRUE when ``true`` holds, else FALSE when ``false`` holds, else NULL."""
    return _iif(true, _TRUE, _iif(false, _FALSE, _NULL))


class _Facts(BaseModel):
    """What a comparison with a subquery's values reads of them: its operand ``x``, whether there are none, whether
    ``x`` and every value are known, and their extremes."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    x: Any
    empty: Any
    known: Any
    no_null: Any
    lowest: Any
    highest: Any

    @classmethod
    def read(cls, *, x: Any, total: Any, non_null: Any, lowest: Any, highest: Any) -> "_Facts":
        known = _is(x)
        nulls = Arith(op="-", left=total, right=non_null)
        return cls(x=x, empty=Cmp(op="==", left=total, right=_ZERO), known=known,
                   no_null=_and(known, Cmp(op="==", left=nulls, right=_ZERO)), lowest=lowest, highest=highest)

    def equality(self, op: str) -> Any:
        """``x = ALL`` or ``x <> ANY``: every value equals ``x``, or some differs."""
        x = self.x
        same = _and(Cmp(op="==", left=self.lowest, right=x), Cmp(op="==", left=self.highest, right=x))
        other = _and(self.known, _or(Cmp(op="!=", left=self.lowest, right=x), Cmp(op="!=", left=self.highest, right=x)))
        every = _or(self.empty, _and(self.no_null, same))
        return _truth(every, other) if op == "==" else _truth(other, every)

    def ordering(self, op: str, *, quantifier: str) -> Any:
        """``x <op> ALL`` against the values' far extreme, ``x <op> ANY`` against the near one."""
        all_side, any_side = (self.lowest if e == "min" else self.highest for e in _EXTREMES[op])
        if quantifier == "ALL":
            holds = Cmp(op=op, left=self.x, right=all_side)
            return _truth(_or(self.empty, _and(self.no_null, holds)),
                          _and(self.known, _is(all_side), UnaryOp(op="not", operand=holds)))
        holds = Cmp(op=op, left=self.x, right=any_side)
        return _truth(_and(self.known, _is(any_side), holds),
                      _or(self.empty, _and(self.no_null, UnaryOp(op="not", operand=holds))))


class SubqueryLowering:
    """Lowers the subqueries of one ``SELECT`` (``host``), each kind onto its stages; an identical one is lowered once."""

    def __init__(self, host: "_SelectLowering") -> None:
        self.host = host
        self.memo: Dict[Tuple[Any, ...], Any] = {}

    async def lower(self, node: Any, binder: Binder, use: Use) -> Any:
        """``node``'s native tree in the host's terms; a value read from the host's rows counts as a field of ``use``."""
        expr = self.host.expr
        assert expr is not None
        query: SqlQuery = expr.subqueries[node.index]
        if isinstance(node, ScalarSubquery):
            return await self.memoized(("scalar", node.text), lambda: self.scalar(node, query), use=use)
        if isinstance(node, Exists):
            return await self.memoized(("exists", node.text), lambda: self.exists(query), use=use)
        left = [await binder.bind(o, use) for o in (node.operands if isinstance(node, InSubquery) else (node.left,))]
        if isinstance(node, InSubquery) and len(left) > 1:
            return await self.memoized(("row", node.text, text_of(left)), lambda: self.row_in(node, query, left),
                                       use=use)
        op, quantifier = ("==", "ANY") if isinstance(node, InSubquery) else (node.op, node.quantifier)
        negated = isinstance(node, InSubquery) and node.negated
        key = ("compare", node.text, text_of(left[0]), op, quantifier, negated)
        return await self.memoized(key, lambda: self.compare(node, query, x=left[0], op=op, quantifier=quantifier,
                                                             negated=negated), use=use)

    async def memoized(self, key: Tuple[Any, ...], lower: Any, *, use: Use) -> Any:
        if key not in self.memo:
            self.memo[key] = await lower()
        tree = self.memo[key]
        if self._reads_host(tree):
            use.fields.append((text_of(tree), tree))
        return tree

    def _reads_host(self, tree: Any) -> bool:
        population = self.host.source.population
        return any(isinstance(n, DottedRef) and n.parts[0] == population for n in walk_parsed(tree))

    # ---- rows and stages ---------------------------------------------------------
    async def rows(self, query: SqlQuery, *, empty: bool = False) -> SubqueryRows:
        return await self.host.owner.subquery_rows(query, scope=self.host.scope, outer=self.host.outer_scope,
                                                   empty=empty)

    @staticmethod
    def one_column(rows: SubqueryRows, *, text: str, width: int = 1) -> None:
        if rows.width != width:
            raise SubqueryShapeError(construct=text, reason=f"the subquery returns {rows.width} columns where its "
                                                            f"position reads {width}")

    def fields(self, rows: SubqueryRows) -> List[str]:
        """The host fields the correlation keys equal."""
        out = []
        for _alias, outer in rows.keys:
            value = outer.value if isinstance(outer, OuterRef) else outer
            if not (isinstance(value, DottedRef) and len(value.parts) == 2 and not value.evaluated
                    and value.parts[0] == self.host.source.population):
                written = outer.written if isinstance(outer, OuterRef) else text_of(value)
                refuse_correlation(written, "a correlation on a value of the enclosing query other than its field")
            out.append(value.parts[1])
        return out

    def summary(self, rows: SubqueryRows, metrics: List[Tuple[str, Any]], *, dimensions: Sequence[Any] = (),
                filters: Sequence[Any] = ()) -> Tuple[Any, Dict[str, str]]:
        """A stage over ``rows``: per correlation key (and ``dimensions``), the ``metrics``; how a key alias is read
        from the host, and each metric's alias."""
        owner = self.host.owner
        source = rows.source
        native = Native(population=source.population, filters=[text_of(f) for f in [*source.filters, *filters]],
                        relationships=list(source.relationships))
        columns = {c.name: c for c in source.columns}
        keys = []
        for alias, _outer in rows.keys:
            keys.append(owner.key())
            native.dimensions.append({"field": text_of(columns[alias].value), "alias": keys[-1]})
            native.filters.append(text_of(_is(columns[alias].value)))
        for dimension in dimensions:
            keys.append(owner.key())
            native.dimensions.append({"field": text_of(dimension), "alias": keys[-1]})
        aliases = {name: owner.key() for name, _ in metrics}
        native.metrics = [{"metric": text_of(tree), "alias": aliases[name]} for name, tree in metrics]
        stage = owner.stage(native)
        return self.reader(stage, rows=rows, keys=keys), aliases

    def reader(self, stage: str, *, rows: SubqueryRows, keys: List[str], extra: Sequence[str] = ()) -> Any:
        """How the host reads a column of ``stage``: across the product hop when it has no keys, else over a
        relationship from the host's correlation fields (and ``extra``) onto them."""
        fields = [*self.fields(rows), *extra]
        if not keys:
            return lambda alias: DottedRef(parts=(stage, alias))
        name = self.host.owner.relationship()
        self.host.relationships.append({"name": name, "to": stage, "from_columns": fields, "to_columns": keys,
                                        "join_type": "left", "cardinality": "many_to_one"})
        population = self.host.source.population
        assert population is not None  # a correlated host reads a relation
        return lambda alias: DottedRef(parts=(population, name, alias))

    def count(self, rows: SubqueryRows) -> Any:
        population = rows.source.population
        assert population is not None  # a root-less subquery lowers to a stage
        return AggCall(source=DottedRef(parts=(population, "*")), agg="count")

    # ---- kinds -------------------------------------------------------------------
    async def scalar(self, node: ScalarSubquery, query: SqlQuery) -> Any:
        rows = await self.rows(query)
        self.one_column(rows, text=node.text)
        value = rows.source.columns[0].value
        direct = rows.unique and rows.aggregated and not rows.source.filters
        if direct and not rows.keys:
            return value
        present = await self.present(query, rows)
        if direct:
            # One row per key: read it over the relationship.
            stage = rows.source.population
            assert stage is not None  # an aggregated subquery lowers to a stage
            keyed = self.reader(stage, rows=rows, keys=[alias for alias, _ in rows.keys])(
                value.parts[-1])
        else:
            read, aliases = self.summary(rows, [("n", self.count(rows)), ("v", AggCall(source=value, agg="max"))])
            if not rows.unique:
                self.host.guards.append(PendingGuard(count=read(aliases["n"]), subquery=node.text,
                                                     conjunct=self.host.conjunct))
            keyed = read(aliases["v"])
        if present is None:
            return keyed
        # Where no inner row matches, the subquery over no rows: at most one row, read as a singleton.
        empty = await self.rows(query, empty=True)
        read_empty, empty_aliases = self.summary(empty, [("v", AggCall(source=empty.source.columns[0].value, agg="max"))])
        return _iif(present, keyed, read_empty(empty_aliases["v"]))

    async def exists(self, query: SqlQuery) -> Any:
        rows = await self.rows(query)
        read, aliases = self.summary(rows, [("n", self.count(rows))])
        n = read(aliases["n"])
        if not rows.keys:
            return Cmp(op=">", left=n, right=_ZERO)
        present = await self.present(query, rows)
        if present is None:
            return _is(n)
        empty = await self.rows(query, empty=True)
        read_empty, empty_aliases = self.summary(empty, [("n", self.count(empty))])
        return _iif(present, _is(n), Cmp(op=">", left=_coalesce(read_empty(empty_aliases["n"])), right=_ZERO))

    async def present(self, query: SqlQuery, rows: SubqueryRows) -> Optional[Any]:
        """For a correlated subquery that aggregates: whether an inner row matches the host row's keys, its answer
        otherwise being the subquery's over no rows; ``None`` for any other subquery."""
        if not (rows.keys and rows.aggregated and isinstance(query.body, SqlSelect)):
            return None
        one = SelectItem(expr=SqlExpr(tree=_ONE, text="1", start=0))
        body = query.body.model_copy(update={"items": (one,), "group_by": None, "having": None, "distinct": False})
        inner = await self.rows(SqlQuery(ctes=query.ctes, body=body))
        stage, keys, _n = self.values_stage(inner, values=[])
        return _is(self.reader(stage, rows=inner, keys=keys)(keys[0]))

    async def row_in(self, node: InSubquery, query: SqlQuery, left: List[Any]) -> Any:
        rows = await self.rows(query)
        self.one_column(rows, text=node.text, width=len(left))
        values = [c.value for c in rows.source.columns[:rows.width]]
        return self.hit(rows, values=values, operands=left, text=statement_text(node))

    def hit(self, rows: SubqueryRows, *, values: List[Any], operands: List[Any], text: str) -> Any:
        """Whether the host row's ``operands``, each one of its fields, equal a row of ``values`` (its correlation keys
        too)."""
        fields = [self.host_field(x, text=text) for x in operands]
        stage, keys, n = self.values_stage(rows, values=values)
        return _is(self.reader(stage, rows=rows, keys=keys, extra=fields)(n))

    def host_field(self, x: Any, *, text: str) -> str:
        if isinstance(x, DottedRef) and len(x.parts) == 2 and not x.evaluated \
                and x.parts[0] == self.host.source.population:
            return x.parts[1]
        # A computed operand needs a join on an expression: FROM's join predicate (future DEV-2501).
        refuse_correlation(text, "an IN comparing a value of the enclosing query other than its field")

    def values_stage(self, rows: SubqueryRows, *, values: List[Any]) -> Tuple[str, List[str], str]:
        """A stage of the distinct non-NULL rows of ``values`` (its correlation keys first): its name, key aliases and
        the alias of its row count."""
        owner = self.host.owner
        source = rows.source
        native = Native(population=source.population, relationships=list(source.relationships),
                        filters=[text_of(f) for f in [*source.filters, *(_is(v) for v in values)]])
        columns = {c.name: c for c in source.columns}
        keys = []
        for tree in [*(columns[alias].value for alias, _ in rows.keys), *values]:
            keys.append(owner.key())
            native.dimensions.append({"field": text_of(tree), "alias": keys[-1]})
            native.filters.append(text_of(_is(tree)))
        n = owner.key()
        native.metrics = [{"metric": text_of(self.count(rows)), "alias": n}]
        return owner.stage(native), keys, n

    async def compare(self, node: Any, query: SqlQuery, *, x: Any, op: str, quantifier: str, negated: bool) -> Any:
        """``x <op> ANY | ALL (query)``, ``IN`` and ``NOT IN`` in SQL's three-valued logic."""
        rows = await self.rows(query)
        self.one_column(rows, text=node.text)
        if op == "!=" and quantifier == "ALL":
            op, quantifier, negated = "==", "ANY", not negated
        member = op == "==" and quantifier != "ALL"
        reads = self.compared(rows, x=x, member=member, text=statement_text(node))
        present = await self.present(query, rows)
        if present is not None:
            empty = self.compared(await self.rows(query, empty=True), x=x, member=member, text=statement_text(node))
            reads = {k: _iif(present, v, empty[k]) for k, v in reads.items()}
        facts = _Facts.read(x=x, total=_coalesce(reads["t"]), non_null=_coalesce(reads["nn"]),
                            lowest=reads["mn"], highest=reads["mx"])
        if member:
            result = _truth(reads["hit"], _or(facts.empty, facts.no_null))
        elif op in ("==", "!="):
            result = facts.equality(op)
        else:
            result = facts.ordering(op, quantifier=quantifier)
        return UnaryOp(op="not", operand=result) if negated else result

    def compared(self, rows: SubqueryRows, *, x: Any, member: bool, text: str) -> Dict[str, Any]:
        """What a comparison of ``x`` with ``rows``' values reads, per host row: the count, non-NULL count, extremes,
        and for a membership whether some value equals ``x``."""
        value = rows.source.columns[0].value
        metrics = [("t", self.count(rows)), ("nn", AggCall(source=value, agg="count")),
                   ("mn", AggCall(source=value, agg="min")), ("mx", AggCall(source=value, agg="max"))]
        constant = not any(isinstance(n, (Ref, DottedRef, OuterRef)) for n in walk_parsed(x))
        if member and constant:
            metrics.append(("h", AggCall(source=_iif(Cmp(op="==", left=value, right=x), _ONE, _ZERO), agg="sum")))
        read, aliases = self.summary(rows, metrics)
        out = {name: read(aliases[name]) for name, _ in metrics}
        if member:
            out["hit"] = Cmp(op=">", left=_coalesce(out.pop("h")), right=_ZERO) if constant else self.hit(
                rows, values=[value], operands=[x], text=text)
        return out
