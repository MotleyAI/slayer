"""Subqueries in expressions, lowered to stages: a singleton read across the product hop when uncorrelated, a
query-local relationship from the enclosing query's population on its correlation keys when correlated; over a joined
population, a stage joined onto it. A correlation lowered by neither is decorrelated: the subquery reads the distinct
tuples of its enclosing query's columns, each a key."""

from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict

from slayer.core.errors import SubqueryShapeError
from slayer.core.syntax import (
    AggCall, Arith, BoolOp, Cmp, DottedRef, Exists, InSubquery, Literal, Ref, ScalarCall, ScalarSubquery, SelectItem,
    SqlExpr, SqlQuery, SqlSelect, StarSource, UnaryOp, statement_text, walk_parsed,
)
from slayer.lang.bind import Binder, OuterRef, Use, text_of
from slayer.lang.native import Native
from slayer.lang.refusals import CorrelationRefused, refuse_correlation
from slayer.lang.scope import Source

if TYPE_CHECKING:
    from slayer.lang.lower import Tuples, _SelectLowering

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
    #: The leading keys compared null-safely: its enclosing query's tuples.
    null_safe: int = 0


class Decorrelate(Exception):
    """``host``'s subquery ``key`` met a correlation it is not lowered by: ``host`` decorrelates it (``tuples``), or
    only reads it over a joined population."""

    def __init__(self, *, host: Any, key: str, tuples: bool = True) -> None:
        super().__init__(key)
        self.host = host
        self.key = key
        self.tuples = tuples


class NullCorrelated(Exception):
    """``host``'s subqueries ``texts`` correlate on a key its grouping set does not hold: it lowers them over no
    rows."""

    def __init__(self, *, host: Any, texts: frozenset) -> None:
        super().__init__(", ".join(sorted(texts)))
        self.host = host
        self.texts = texts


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
        #: The subquery being lowered, and each decorrelated one's tuples.
        self.current: Optional[str] = None
        self.tuples: Dict[str, Optional["Tuples"]] = {}
        #: Each subquery's columns of the host's rows it correlates on: as written, and their native value.
        self.outer: Dict[str, List[Tuple[str, Any]]] = {}
        #: The subqueries read after grouping (outside ``WHERE``): only these read NULL for an absent grouping key.
        self.after_grouping: Set[str] = set()

    @property
    def grouped(self) -> bool:
        """Whether the subquery being lowered reads the host's groups, not its rows before grouping."""
        return self.host.conjunct is None

    async def lower(self, node: Any, binder: Binder, use: Use) -> Any:
        """``node``'s native tree in the host's terms; a value read from the host's rows counts as a field of ``use``.
        A correlation on the host's rows it is not lowered by decorrelates it."""
        previous, self.current = self.current, node.text
        try:
            return await self.lowered(node, binder, use)
        except CorrelationRefused as refused:
            refused.depth -= 1
            if refused.depth != 0:
                raise
            if node.text in self.host.decorrelated:
                raise refused.error from None
            raise Decorrelate(host=self.host, key=node.text) from None
        finally:
            self.current = previous

    async def lowered(self, node: Any, binder: Binder, use: Use) -> Any:
        expr = self.host.expr
        assert expr is not None
        query: SqlQuery = expr.subqueries[node.index]
        if isinstance(node, ScalarSubquery):
            return await self.memoized(("scalar", node.text), lambda: self.scalar(node, query), use=use)
        if isinstance(node, Exists):
            return await self.memoized(("exists", node.text), lambda: self.exists(query), use=use)
        left = [await binder.bind(o, use) for o in (node.operands if isinstance(node, InSubquery) else (node.left,))]
        if isinstance(node, InSubquery) and len(left) > 1:
            top = node is binder.top_level and not node.negated
            lower = self.row_in if top else self.row_in_anywhere
            return await self.memoized(("row", node.text, text_of(left), top), lambda: lower(node, query, left),
                                       use=use)
        op, quantifier = ("==", "ANY") if isinstance(node, InSubquery) else (node.op, node.quantifier)
        negated = isinstance(node, InSubquery) and node.negated
        key = ("compare", node.text, text_of(left[0]), op, quantifier, negated)
        return await self.memoized(key, lambda: self.compare(node, query, x=left[0], op=op, quantifier=quantifier,
                                                             negated=negated), use=use)

    async def memoized(self, key: Tuple[Any, ...], lower: Any, *, use: Use) -> Any:
        key = (*key, self.grouped)
        if key not in self.memo:
            self.memo[key] = await lower()
        tree = self.memo[key]
        correlated = self.outer.get(self.current or "", [])
        if correlated:
            use.fields.extend(correlated)
        elif self._reads_host(tree):
            use.fields.append((text_of(tree), tree))
        return tree

    def _reads_host(self, tree: Any) -> bool:
        population = self.host.source.population
        names = _aliases(population) if self.host.source.joined else {population}
        return any(isinstance(n, DottedRef) and n.parts[0] in names for n in walk_parsed(tree))

    # ---- rows and stages ---------------------------------------------------------
    async def rows(self, query: SqlQuery, *, empty: bool = False) -> SubqueryRows:
        tuples = None
        if self.current is not None and self.current in self.host.decorrelated:
            if self.current not in self.tuples:
                self.tuples[self.current] = self.host.tuples(query)
            tuples = self.tuples[self.current]
        nulled = self.current is not None and self.grouped and self.current in self.host.nulled
        rows = await self.host.owner.subquery_rows(query, scope=self.host.scope, outer=self.host.outer_scope,
                                                   empty=empty or nulled, tuples=tuples)
        if self.current is not None and not nulled:
            found = self.outer.setdefault(self.current, [])
            found.extend(r for r in map(_written, (outer for _alias, outer in rows.keys)) if r not in found)
            if self.grouped:
                self.after_grouping.add(self.current)
        return rows

    @staticmethod
    def one_column(rows: SubqueryRows, *, text: str, width: int = 1) -> None:
        if rows.width != width:
            raise SubqueryShapeError(construct=text, reason=f"the subquery returns {rows.width} columns where its "
                                                            f"position reads {width}")

    def fields(self, rows: SubqueryRows) -> List[str]:
        """The host fields the correlation keys equal (a population other than a joined one)."""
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
        native.filters.extend(text_of(_is(columns[alias].value)) for alias, _ in rows.keys[rows.null_safe:])
        for dimension in dimensions:
            keys.append(owner.key())
            native.dimensions.append({"field": text_of(dimension), "alias": keys[-1]})
        aliases = {name: owner.key() for name, _ in metrics}
        native.metrics = [{"metric": text_of(tree), "alias": aliases[name]} for name, tree in metrics]
        stage = owner.stage(native)
        return self.reader(stage, rows=rows, keys=keys), aliases

    def reader(self, stage: str, *, rows: SubqueryRows, keys: List[str], extra: Sequence[Any] = ()) -> Any:
        """How the host reads a column of ``stage``: across the product hop when it has no keys; over a joined
        population, ``stage`` left-joined on its keys equal to the host's values (and ``extra``), its tuples' null-safely;
        else over a relationship from the host's correlation fields (and ``extra``) onto them."""
        if not keys:
            return lambda alias: DottedRef(parts=(stage, alias))
        if self.host.source.joined:
            values = [outer.value if isinstance(outer, OuterRef) else outer for _alias, outer in rows.keys]
            return self.joined(stage, keys=keys, values=[*values, *extra], null_safe=rows.null_safe)
        fields = [*self.fields(rows), *extra]
        name = self.host.owner.relationship()
        self.host.correlated_on[name] = [_written(outer) for _alias, outer in rows.keys]
        self.host.owner.correlations[name] = [w for w, _ in self.host.correlated_on[name]]
        self.host.relationships.append({"name": name, "to": stage, "from_columns": fields, "to_columns": keys,
                                        "join_type": "left", "cardinality": "many_to_one"})
        population = self.host.source.population
        assert population is not None  # a correlated host reads a relation
        return lambda alias: DottedRef(parts=(population, name, alias))

    def joined(self, stage: str, *, keys: List[str], values: List[Any], null_safe: int) -> Any:
        """``stage`` left-joined onto the host's joined population on each key equal to its value."""
        alias = self.host.owner.tuple_alias()
        pairs = [f"{text_of(DottedRef(parts=(alias, k)))} {'IS NOT DISTINCT FROM' if i < null_safe else '='} "
                 f"{text_of(v)}" for i, (k, v) in enumerate(zip(keys, values))]
        population = self.host.source.population
        steps = [*population["joins"], {"type": "left", "dataset": stage, "alias": alias, "on": " AND ".join(pairs)}]
        self.host.source = self.host.source.model_copy(update={"population": {**population, "joins": steps}})
        return lambda name: DottedRef(parts=(alias, name))

    def count(self, rows: SubqueryRows) -> Any:
        population = rows.source.population
        assert population is not None  # a root-less subquery lowers to a stage
        if not isinstance(population, str):
            return AggCall(source=StarSource(), agg="count")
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
        stage, keys, n = self.values_stage(inner, values=[])
        # A tuple key may be NULL in a matching row: its count tells.
        return _is(self.reader(stage, rows=inner, keys=keys)(n if inner.null_safe else keys[0]))

    async def row_in(self, node: InSubquery, query: SqlQuery, left: List[Any]) -> Any:
        rows = await self.rows(query)
        self.one_column(rows, text=node.text, width=len(left))
        values = [c.value for c in rows.source.columns[:rows.width]]
        return self.hit(rows, values=values, operands=left, text=statement_text(node))

    async def row_in_anywhere(self, node: InSubquery, query: SqlQuery, left: List[Any]) -> Any:
        """A row value ``IN`` in SQL's three-valued logic: true on an equal row, false when no row can equal it (each
        pair equal or NULL), else NULL; read over a joined population."""
        if not self.host.source.joined:
            raise Decorrelate(host=self.host, key=node.text, tuples=False)
        rows = await self.rows(query)
        self.one_column(rows, text=node.text, width=len(left))
        values = [c.value for c in rows.source.columns[:rows.width]]
        exact = self.hit(rows, values=values, operands=left, text=statement_text(node))
        result = _truth(exact, UnaryOp(op="not", operand=self.possible(rows, values=values, operands=left)))
        return UnaryOp(op="not", operand=result) if node.negated else result

    def possible(self, rows: SubqueryRows, *, values: List[Any], operands: List[Any]) -> Any:
        """Whether a row of ``values`` can equal the host row's ``operands``: per distinct operand tuple (and
        correlation key), the rows whose each pair is equal or NULL."""
        owner = self.host.owner
        source = rows.source
        columns = {c.name: c for c in source.columns}
        # Correlation keys first, the null-safe ones leading: compared as ``reader`` compares them.
        inner = [columns[alias].value for alias, _ in rows.keys]
        outer = [o.value if isinstance(o, OuterRef) else o for _, o in rows.keys]
        found = Native(population=source.population, relationships=list(source.relationships),
                       filters=[text_of(f) for f in [*source.filters, *(_is(v) for v in inner[rows.null_safe:])]])
        found_keys = [owner.key() for _ in [*inner, *values]]
        found.dimensions = [{"field": text_of(v), "alias": k} for v, k in zip([*inner, *values], found_keys)]
        tuples = Native(population=self.host.base)
        tuple_keys = [owner.key() for _ in [*outer, *operands]]
        tuples.dimensions = [{"field": text_of(x), "alias": k} for x, k in zip([*outer, *operands], tuple_keys)]
        f, t = owner.tuple_alias(), owner.tuple_alias()
        pairs = []
        for i, (fk, tk) in enumerate(zip(found_keys, tuple_keys)):
            a, b = DottedRef(parts=(f, fk)), DottedRef(parts=(t, tk))
            if i < len(inner):
                pairs.append(f"{text_of(a)} {'IS NOT DISTINCT FROM' if i < rows.null_safe else '='} {text_of(b)}")
            else:
                either = _or(Cmp(op='is', left=a, right=_NULL), Cmp(op='is', left=b, right=_NULL), Cmp(op='==', left=a, right=b))
                pairs.append(f"({text_of(either)})")
        counted = Native(population={"dataset": owner.stage(tuples), "alias": t, "joins": [
            {"type": "inner", "dataset": owner.stage(found), "alias": f, "on": " AND ".join(pairs)}]})
        keys = [owner.key() for _ in tuple_keys]
        counted.dimensions = [{"field": text_of(DottedRef(parts=(t, tk))), "alias": k} for tk, k in zip(tuple_keys, keys)]
        n = owner.key()
        counted.metrics = [{"metric": "count(*)", "alias": n}]
        # The operands null-safely, after the null-safe correlation keys and before the others.
        ns = rows.null_safe
        order = [*range(ns), *range(len(inner), len(keys)), *range(ns, len(inner))]
        read = self.joined(owner.stage(counted), keys=[keys[i] for i in order],
                           values=[[*outer, *operands][i] for i in order], null_safe=ns + len(operands))
        return _is(read(n))

    def hit(self, rows: SubqueryRows, *, values: List[Any], operands: List[Any], text: str) -> Any:
        """Whether the host row's ``operands``, each one of its fields (any value over a joined population), equal a
        row of ``values`` (its correlation keys too)."""
        fields = operands if self.host.source.joined else [self.host_field(x, text=text) for x in operands]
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
        for i, tree in enumerate([*(columns[alias].value for alias, _ in rows.keys), *values]):
            keys.append(owner.key())
            native.dimensions.append({"field": text_of(tree), "alias": keys[-1]})
            if i >= rows.null_safe:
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


def _written(outer: Any) -> Tuple[str, Any]:
    """An outer column a subquery correlates on: as written, and its native value."""
    return (outer.written, outer.value) if isinstance(outer, OuterRef) else (text_of(outer), outer)


def _aliases(relation: Dict[str, Any]) -> set:
    """Every alias of a joined population's tree."""
    out = {relation.get("alias")}
    for step in relation.get("joins", []):
        out |= _aliases(step["relation"]) if "relation" in step else {step.get("alias")}
    return out
