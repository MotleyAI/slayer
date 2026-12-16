"""Source SQL aggregation expression -> SLayer metric expression, shared by the importers.

``convert_expression`` replaces each outermost aggregate (``FILTER`` included)
with a sentinel, renders the surrounding arithmetic with sqlglot, and
substitutes each aggregate's expression text. How an aggregate's operand becomes an
expression reference is the importer's ``OperandPolicy``: OSI writes it inline in
expression syntax (``InlineOperands``), Cube reads it through a Mode-A field.
Anything inexpressible is clean-failed (``ok=False``) with a reason.
"""

from __future__ import annotations

import math
import re
from decimal import Decimal
from typing import Any, Callable, Optional, get_args

import sqlglot
from pydantic import BaseModel
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError
from sqlglot.tokenizer_core import TokenType
from sqlglot.expressions.core import Expression

from slayer.core.keys import SCALAR_PASSTHROUGH, check_scalar_arity
from slayer.core.refs import functional_agg_text
from slayer.core.errors import UnsupportedServerFunctionError
from slayer.core.syntax import AggCall, ScalarCall, parse_expr, walk_parsed
from slayer.sql.dialects import SqlDialect
from slayer.sql.dialects.base import ListFn

_SENTINEL_PREFIX = "SLAYERTOKEN"
_SIMPLE_AGG = {exp.Sum: "sum", exp.Avg: "avg", exp.Min: "min", exp.Max: "max"}
#: ``F(DISTINCT x)`` → its aggregation (DISTINCT leaves an extreme unchanged).
_DISTINCT_AGG = {"sum": "sum_distinct", "avg": "avg_distinct", "min": "min", "max": "max"}
_STAT_AGG: dict[type[exp.Expr], str] = {
    exp.Stddev: "stddev_samp", exp.StddevSamp: "stddev_samp", exp.StddevPop: "stddev_pop",
    exp.Variance: "var_samp", exp.VariancePop: "var_pop",
}
_STAT_AGG2: dict[type[exp.Expr], str] = {exp.Corr: "corr", exp.CovarSamp: "covar_samp", exp.CovarPop: "covar_pop"}
_AGG_NODES = (exp.Filter, exp.AggFunc, exp.WithinGroup)

_BINARY_OPS: dict[type[exp.Expr], str] = {
    exp.Add: "+", exp.Sub: "-", exp.Mul: "*", exp.Div: "/", exp.Mod: "%",
    exp.EQ: "=", exp.NEQ: "!=", exp.GT: ">", exp.GTE: ">=", exp.LT: "<", exp.LTE: "<=",
    exp.And: "and", exp.Or: "or",
}
# Passthrough scalars whose sqlglot argument order is not the expression's.
_NOT_INLINE_FUNCS = frozenset({"log"})
_FUNC_ARG_KEYS = frozenset({"this", "expression", "expressions", "decimals"})
_LIST_LENGTH_NAMES = frozenset({"cardinality", "array_length"})

OwnerOf = Callable[[Optional[str], str], Optional[str]]
RefOf = Callable[[str, str], Optional[str]]
NameTaken = Callable[[str, str], bool]  # (owning_dataset, name) -> already exists?
IsList = Callable[[Optional[str], str], bool]  # (qualifier, field) -> list-valued?


class MaterializedField(BaseModel):
    """A hidden helper field the converter must create on ``owning_dataset``."""

    owning_dataset: str
    name: str
    sql: str
    filter: str | None = None
    agg: str | None = None


class ExprResult(BaseModel):
    """Outcome of converting one source expression to a SLayer expression."""

    ok: bool
    expression: str | None = None
    reason: str | None = None
    materialized: list[MaterializedField] = []
    warnings: list[str] = []


def outermost_aggregates(tree: exp.Expr) -> list[exp.Expr]:
    """Aggregates (``FILTER`` wrappers included) not nested inside another aggregate."""
    result: list[exp.Expr] = []
    for node in tree.find_all(*_AGG_NODES):
        ancestor = node.parent
        while ancestor is not None and not isinstance(ancestor, _AGG_NODES):
            ancestor = ancestor.parent
        if ancestor is None:
            result.append(node)
    return result


class Unconvertible(Exception):
    """Control-flow signal carrying a clean-fail reason."""


def _fraction(node: exp.Expr | None) -> str:
    """A percentile fraction's literal text, refused unless a number in [0, 1]."""
    if not (isinstance(node, exp.Literal) and node.is_number):
        raise Unconvertible("percentile fraction must be a numeric literal")
    if not 0.0 <= float(node.name) <= 1.0:
        raise Unconvertible("percentile fraction must be between 0 and 1")
    return node.name


def _approx_percentile_calls(node: exp.Expr) -> exp.Expr:
    """An unparsed ``APPROX_PERCENTILE(x, p)`` as its aggregate; any other argument count stays a function call."""
    if isinstance(node, exp.Anonymous) and node.name.upper() == "APPROX_PERCENTILE" and len(node.expressions) == 2:
        return exp.ApproxQuantile(this=node.expressions[0], quantile=node.expressions[1])
    return node


class _NotInline(Exception):
    """The operand has no expression-syntax rendering."""


def sql_string(value: str) -> str:
    """A single-quoted string literal, ``'`` doubled."""
    return "'" + value.replace("'", "''") + "'"


def contains_args(
    node: exp.ArrayContains, *, is_list: Callable[[exp.Expr], bool],
) -> tuple[Expression, Expression]:
    """``(list, value)`` of an ``ARRAY_CONTAINS``, whichever order the dialect wrote them in."""
    first, second = node.this, node.expression
    if is_list(second) or (isinstance(first, exp.Literal) and not is_list(first)):
        return second, first
    return first, second


def _value_branches(node: exp.Expr) -> list[exp.Expr | None] | None:
    """The operands whose value ``node`` passes through (a conditional's results), else ``None``."""
    if isinstance(node, exp.Paren):
        return [node.this]
    if isinstance(node, exp.Case):
        return [*(branch.args.get("true") for branch in node.args.get("ifs") or []), node.args.get("default")]
    if isinstance(node, exp.If):
        return [node.args.get("true"), node.args.get("false")]
    if isinstance(node, exp.Coalesce):
        return [node.this, *node.expressions]
    if isinstance(node, exp.Nullif):
        return [node.this]
    return None


def list_valued(node: exp.Expr, *, is_list: Callable[[exp.Expr], bool]) -> bool:
    """Whether ``node`` yields a list: a list field, or a conditional that can return one."""
    branches = _value_branches(node)
    if branches is None:
        return is_list(node)
    return any(b is not None and list_valued(b, is_list=is_list) for b in branches)


def length_arg(node: exp.Expr) -> Expression | None:
    """The list an ``ARRAY_LENGTH`` / ``CARDINALITY`` call measures; ``None`` when ``node`` is not one.

    Raises ``Unconvertible`` for a dimension argument (``ARRAY_LENGTH(a, 2)``), which ``length`` cannot express."""
    if isinstance(node, exp.ArraySize):
        args = [a for a in (node.this, node.args.get("expression")) if a is not None]
    elif isinstance(node, exp.Anonymous) and node.name.lower() in _LIST_LENGTH_NAMES:
        args = list(node.expressions)
    else:
        return None
    if len(args) != 1:
        raise Unconvertible("an array length with a dimension argument has no SLayer form")
    return args[0]


class OperandPolicy:
    """How an importer turns an aggregate's operand into an expression reference."""

    #: Whether ``CASE`` and string literals may appear between aggregates (the expression grammar reads them).
    sql_residual = False

    def __init__(self) -> None:
        self.materialized: list[MaterializedField] = []

    def operand(self, operand: exp.Expr, *, mask: exp.Expr | None, agg: str) -> str:
        """The reference ``agg`` aggregates: ``operand`` over the rows ``mask`` keeps."""
        raise NotImplementedError

    def param(self, operand: exp.Expr, *, mask: exp.Expr | None, agg: str) -> str:
        """The reference an aggregation parameter binds (``other=``)."""
        return self.operand(operand, mask=mask, agg=agg)

    def is_list(self, operand: exp.Expr) -> bool:  # NOSONAR(S1172) — hook default
        """Whether ``operand`` is a list-valued field."""
        return False

    def residual(self, node: exp.Column) -> str | None:  # NOSONAR(S1172) — hook default
        """The expression text of a name allowed outside an aggregate (a metric), else ``None``."""
        return None

    def condition(self, predicate: exp.Expr) -> str:
        """The row-level condition a ``FILTER`` excluding rows reads."""
        raise NotImplementedError


def _parens(text: str, node: exp.Expr) -> str:
    return f"({text})" if isinstance(node, (exp.Binary, exp.Not, exp.Neg, exp.Is)) else text


class InlineOperands(OperandPolicy):
    """OSI: operands written inline in expression syntax, else a hidden field on their single owning dataset."""

    def __init__(self, *, entity_name: str, owner_of: OwnerOf, ref_of: RefOf, name_taken: NameTaken,
                 target: str | None, is_list: IsList) -> None:
        super().__init__()
        self.entity_name = entity_name
        self.owner_of = owner_of
        self.ref_of = ref_of
        self.name_taken = name_taken
        self.target = target
        self._is_list = is_list
        self._dedup: dict[tuple[str, str], str] = {}
        self._counter = 0

    def is_list(self, operand: exp.Expr) -> bool:
        return isinstance(operand, exp.Column) and self._is_list(operand.table or None, operand.name)

    def param(self, operand: exp.Expr, *, mask: exp.Expr | None, agg: str) -> str:
        """A parameter binds only a field: a bare one, else a materialized one."""
        if mask is None and isinstance(operand, exp.Column):
            return self._field_ref(operand.table or None, operand.name)
        if mask is not None:
            operand = exp.Case(ifs=[exp.If(this=mask.copy(), true=operand.copy())])
        return self._materialize(operand)

    def operand(self, operand: exp.Expr, *, mask: exp.Expr | None, agg: str) -> str:
        if mask is not None:
            if len(self._owners(mask) | self._owners(operand)) > 1:
                raise Unconvertible("FILTER predicate reads a dataset other than the aggregate's")
            operand = exp.Case(ifs=[exp.If(this=mask.copy(), true=operand.copy())])
        if isinstance(operand, exp.Column):
            return self._field_ref(operand.table or None, operand.name)
        try:
            text = self._inline(operand)
            parse_expr(f"count({text})")
        except (_NotInline, ValueError, SyntaxError):
            return self._materialize(operand)
        return text

    def condition(self, predicate: exp.Expr) -> str:
        try:
            text = self._inline(predicate)
            parse_expr(f"count({text})")
        except (_NotInline, ValueError, SyntaxError):
            return self._materialize(predicate)
        return text

    def _field_ref(self, qualifier: Optional[str], field: str) -> str:
        owner = self.owner_of(qualifier or None, field)
        if owner is None:
            raise Unconvertible(f"cannot resolve owning dataset for field {field!r}")
        ref = self.ref_of(owner, field)
        if ref is None:
            raise Unconvertible(f"field {field!r} on dataset {owner!r} is not reachable from the anchor")
        return ref

    def _owners(self, node: exp.Expr) -> set[str]:
        """Owning datasets of every field in ``node``; an unresolvable field fails."""
        owners = {self.owner_of(c.table or None, c.name) for c in node.find_all(exp.Column)}
        if None in owners:
            raise Unconvertible("expression references a field that cannot be resolved")
        return {o for o in owners if o is not None}

    def _materialize(self, operand: exp.Expr) -> str:
        """Create/reuse a hidden derived field for ``operand``; return its anchor-relative ref."""
        if operand.find(exp.AggFunc, exp.Window, exp.WithinGroup):
            raise Unconvertible("nested aggregate in aggregate operand")
        owners = self._owners(operand)
        if not owners:
            raise Unconvertible("aggregate operand references no field")
        if len(owners) != 1:
            raise Unconvertible("aggregate operand spans multiple datasets and is not expressible inline")
        owner = owners.pop()
        operand_sql = operand.sql(dialect=self.target)
        name = self._dedup.get((owner, operand_sql))
        if name is None:
            name = self._fresh_field_name(owner)
            self._dedup[(owner, operand_sql)] = name
            self.materialized.append(MaterializedField(owning_dataset=owner, name=name, sql=operand_sql))
        ref = self.ref_of(owner, name)
        if ref is None:
            raise Unconvertible("materialized operand is not reachable from the anchor")
        return ref

    def _fresh_field_name(self, owner: str) -> str:
        """A hidden-field name that collides with no existing name on ``owner``."""
        while True:
            name = f"_{self.entity_name}_{self._counter}"
            self._counter += 1
            if not self.name_taken(owner, name):
                return name

    # ---- SQL AST -> expression syntax ----

    def _inline(self, node: exp.Expr) -> str:  # NOSONAR(S3776) — one flat dispatch over SQL node kinds
        if isinstance(node, exp.Column):
            return self._field_ref(node.table or None, node.name)
        if isinstance(node, exp.Literal):
            return sql_string(node.this) if node.is_string else node.this
        if isinstance(node, exp.Null):
            return "None"
        if isinstance(node, exp.Boolean):
            return "True" if node.this else "False"
        if isinstance(node, exp.Paren):
            return f"({self._inline(node.this)})"
        if isinstance(node, exp.Neg):
            return f"-{_parens(self._inline(node.this), node.this)}"
        if isinstance(node, exp.Not):
            inner = node.this
            if isinstance(inner, exp.Is) and isinstance(inner.expression, exp.Null):
                return f"{_parens(self._inline(inner.this), inner.this)} is not None"
            return f"not {_parens(self._inline(inner), inner)}"
        if isinstance(node, exp.Is):
            if not isinstance(node.expression, exp.Null):
                raise _NotInline("IS with a non-NULL operand")
            return f"{_parens(self._inline(node.this), node.this)} is None"
        if isinstance(node, exp.EQ) and isinstance(node.expression, exp.Any):
            return f"contains({self._inline(node.expression.this)}, {self._inline(node.this)})"
        op = _BINARY_OPS.get(type(node))
        if op is not None:
            left, right = node.this, node.expression
            return f"{_parens(self._inline(left), left)} {op} {_parens(self._inline(right), right)}"
        if isinstance(node, exp.In):
            if node.args.get("query") or node.args.get("unnest") or not node.expressions:
                raise _NotInline("IN without a literal list")
            items = ", ".join(self._inline(e) for e in node.expressions)
            return f"{_parens(self._inline(node.this), node.this)} in ({items})"
        if isinstance(node, exp.Case):
            return self._inline_case(node)
        if isinstance(node, exp.If):
            false = node.args.get("false")
            return (f"iif({self._inline(node.this)}, {self._inline(node.args['true'])}, "
                    f"{self._inline(false) if false is not None else 'None'})")
        if isinstance(node, exp.Func):
            return self._inline_func(node)
        raise _NotInline(f"{type(node).__name__} has no expression form")

    def _inline_case(self, node: exp.Case) -> str:
        if node.this is not None:
            raise _NotInline("simple CASE")
        whens = " ".join(
            f"WHEN {self._inline(branch.this)} THEN {self._inline(branch.args['true'])}"
            for branch in node.args.get("ifs") or []
        )
        default = node.args.get("default")
        tail = f" ELSE {self._inline(default)}" if default is not None else ""
        return f"CASE {whens}{tail} END"

    def _inline_func(self, node: exp.Func) -> str:
        if isinstance(node, (exp.AggFunc, exp.Window)):
            raise _NotInline("aggregate or window in an operand")
        if isinstance(node, exp.ArrayContains):
            values, value = contains_args(node, is_list=self.is_list)
            return f"contains({self._inline(values)}, {self._inline(value)})"
        if (values := length_arg(node)) is not None:
            return f"length({self._inline(values)})"
        name = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()
        if name not in SCALAR_PASSTHROUGH or name in _NOT_INLINE_FUNCS:
            raise _NotInline(f"function {name!r} is not in the expression allowlist")
        args = _func_args(node=node, name=name)
        if check_scalar_arity(name=name, argc=len(args)) is not None:
            raise _NotInline(f"function {name!r} arity")
        return f"{name}({', '.join(self._inline(a) for a in args)})"


def _func_args(node: exp.Func, *, name: str) -> list[exp.Expr]:
    """``node``'s positional arguments, in order."""
    args: list[exp.Expr] = []
    for key in node.arg_types:
        value = node.args.get(key)
        if not isinstance(value, (exp.Expr, list)):
            continue  # absent arg or a boolean flag
        if key not in _FUNC_ARG_KEYS:
            raise _NotInline(f"function {name!r} argument {key!r}")
        args.extend(value if isinstance(value, list) else [value])
    return args


def dialect_refusal(name: str, *, dialect: SqlDialect | None) -> str | None:
    """Why ``dialect`` cannot compute the aggregation or list function ``name``, else ``None``."""
    probe = exp.column("x")
    builders: dict[str, Callable[[SqlDialect], Expression]] = {
        "median": lambda d: d.build_median(inner=probe),
        "percentile": lambda d: d.build_percentile(p=exp.Literal.number("0.5"), col_expr=probe),
        "percentile_disc": lambda d: d.build_percentile_disc(p=exp.Literal.number("0.5"), col_expr=probe,
                                                             input_type=None),
        "percentile_approx": lambda d: d.build_percentile_approx(p=exp.Literal.number("0.5"), col_expr=probe),
        "collect": lambda d: d.build_collect(probe, None),
        "array_agg": lambda d: d.build_array_agg(probe, None, distinct=False, order=(), mask=None, argument=None),
        **{fn: (lambda d, fn=fn: d.build_list_call(fn, (probe, probe))) for fn in get_args(ListFn)},
    }
    build = builders.get(name)
    if dialect is None or build is None:
        return None
    try:
        build(dialect)
    except (NotImplementedError, UnsupportedServerFunctionError) as exc:
        return str(exc)
    return None


def expression_refusal(expression: str, *, dialect: SqlDialect | None) -> str | None:
    """Why ``dialect`` cannot compute an aggregation or list function ``expression`` calls, else ``None``."""
    if dialect is None:
        return None
    try:
        tree = parse_expr(expression)
    except ValueError:
        return None  # not yet parseable (markers still in it); validated once resolved
    names = [n.agg if isinstance(n, AggCall) else n.name for n in walk_parsed(tree) if isinstance(n, (AggCall, ScalarCall))]
    return next((r for name in names if (r := dialect_refusal(name, dialect=dialect)) is not None), None)


def _array_agg_parts(node: exp.ArrayAgg, *, order: exp.Expr | None) -> tuple[exp.Expr, bool, list[exp.Ordered]]:
    """``node``'s aggregated value, ``DISTINCT`` and ``ORDER BY`` keys; a form SLayer has no reading of fails."""
    inner = node.this
    if isinstance(inner, exp.Limit) or node.args.get("limit") is not None:
        raise Unconvertible("ARRAY_AGG with LIMIT is not supported")
    if isinstance(inner, exp.Order):
        order, inner = inner, inner.this
    distinct = isinstance(inner, exp.Distinct)
    if distinct:
        if len(inner.expressions) != 1:
            raise Unconvertible("ARRAY_AGG(DISTINCT ...) over several values is not supported")
        inner = inner.expressions[0]
    keys = [k if isinstance(k, exp.Ordered) else exp.Ordered(this=k) for k in (order.expressions if order else [])]
    if distinct and any(k.this != inner for k in keys):
        raise Unconvertible("a DISTINCT ARRAY_AGG ORDER BY reads only its argument")
    return inner, distinct, keys


class _Translator:
    def __init__(self, policy: OperandPolicy, sql_dialect: SqlDialect | None) -> None:
        self.policy = policy
        self.sql_dialect = sql_dialect
        self.warnings: list[str] = []

    # ---- one outermost aggregate ----

    def _agg_ref(self, node: exp.Expr) -> str:
        """The ``agg(ref)`` text for one outermost aggregate node."""
        if not isinstance(node, exp.Filter):
            return self._plain_agg_ref(node, mask=None)
        where = node.expression
        predicate = where.this if isinstance(where, exp.Where) else where
        if predicate.find(exp.AggFunc, exp.Window, exp.WithinGroup, exp.Subquery, exp.Select):
            raise Unconvertible("FILTER predicate must be row-level (no aggregate, window or subquery)")
        return self._plain_agg_ref(node.this, mask=predicate)

    def _refuse_list(self, operand: exp.Expr, agg: str) -> None:
        if list_valued(operand, is_list=self.policy.is_list):
            raise Unconvertible(f"{agg} over the list field {operand.sql()!r} is not supported; only COUNT counts "
                                f"a list's rows")

    def _list_agg_ref(self, node: exp.Expr, *, mask: exp.Expr | None) -> str | None:
        """An ``ARRAY_AGG`` form's text, else ``None``."""
        if isinstance(node, exp.IgnoreNulls) and isinstance(node.this, exp.ArrayAgg):
            raise Unconvertible("ARRAY_AGG with IGNORE NULLS is not supported")
        if isinstance(node, exp.WithinGroup) and isinstance(node.this, exp.ArrayAgg):
            return self._array_agg_ref(node.this, order=node.expression, mask=mask)
        if isinstance(node, exp.ArrayAgg):
            return self._array_agg_ref(node, order=None, mask=mask)
        return None

    def _plain_agg_ref(self, node: exp.Expr, *, mask: exp.Expr | None) -> str:
        if (listed := self._list_agg_ref(node, mask=mask)) is not None:
            return listed
        if isinstance(node, exp.WithinGroup):
            return self._percentile_ref(node, mask=mask)
        if type(node) in _SIMPLE_AGG:
            return self._simple_ref(node, mask=mask)
        if isinstance(node, exp.ApproxQuantile):
            return self._approx_percentile_ref(node, mask=mask)
        if isinstance(node, exp.Count):
            return self._count_ref(node, mask=mask)
        if type(node) in _STAT_AGG or isinstance(node, exp.ApproxDistinct):
            if isinstance(node.this, exp.Distinct) or node.args.get("accuracy") is not None:
                raise Unconvertible(f"{node.key.upper()} with DISTINCT or an accuracy is not supported")
            agg = _STAT_AGG.get(type(node), "count_distinct_approx")
            self._refuse_list(node.this, agg.upper())
            return functional_agg_text(source=self.policy.operand(node.this, mask=mask, agg=agg), suffix=agg)
        if type(node) in _STAT_AGG2:
            agg = _STAT_AGG2[type(node)]
            self._refuse_list(node.this, agg.upper())
            value = self.policy.operand(node.this, mask=mask, agg=agg)
            return f"{agg}({value}, other={self.policy.param(node.expression, mask=mask, agg=agg)})"
        name = node.sql_name() if isinstance(node, exp.Func) else node.key
        raise Unconvertible(f"unsupported aggregation {name!r}")

    def _simple_ref(self, node: exp.Expr, *, mask: exp.Expr | None) -> str:
        agg, operand = _SIMPLE_AGG[type(node)], node.this
        if isinstance(operand, exp.Distinct):
            if len(operand.expressions) != 1:
                raise Unconvertible(f"{agg.upper()}(DISTINCT ...) over several values is not supported")
            agg, operand = _DISTINCT_AGG[agg], operand.expressions[0]
        self._refuse_list(operand, agg.upper())
        return functional_agg_text(source=self.policy.operand(operand, mask=mask, agg=agg), suffix=agg)

    def _approx_percentile_ref(self, node: exp.ApproxQuantile, *, mask: exp.Expr | None) -> str:
        if any(v is not None for k, v in node.args.items() if k not in ("this", "quantile")):
            raise Unconvertible("APPROX_PERCENTILE with an accuracy or weight is not supported")
        p = _fraction(node.args.get("quantile"))
        self._refuse_list(node.this, "APPROX_PERCENTILE")
        ref = self.policy.operand(node.this, mask=mask, agg="percentile_approx")
        return functional_agg_text(source=ref, suffix=f"percentile_approx(p={p})")

    def _count_ref(self, node: exp.Count, *, mask: exp.Expr | None) -> str:
        inner = node.this
        if inner is None or isinstance(inner, exp.Star):
            if mask is None:
                return functional_agg_text(source="*", suffix="count")
            return functional_agg_text(
                source=self.policy.operand(exp.Literal.number(1), mask=mask, agg="count"), suffix="count")
        if isinstance(inner, exp.Distinct):
            exprs = inner.expressions
            if len(exprs) != 1:
                raise Unconvertible("COUNT(DISTINCT ...) with multiple columns")
            self._refuse_list(exprs[0], "COUNT(DISTINCT)")
            return functional_agg_text(
                source=self.policy.operand(exprs[0], mask=mask, agg="count_distinct"), suffix="count_distinct")
        return functional_agg_text(source=self.policy.operand(inner, mask=mask, agg="count"), suffix="count")

    def _array_agg_ref(self, node: exp.ArrayAgg, *, order: exp.Expr | None, mask: exp.Expr | None) -> str:
        """SQL's ``ARRAY_AGG([DISTINCT] x [ORDER BY …]) [FILTER (WHERE …)]``; ``order`` a ``WITHIN GROUP`` one."""
        inner, distinct, keys = _array_agg_parts(node, order=order)
        self._refuse_list(inner, "ARRAY_AGG")
        if self.sql_dialect is not None and self.sql_dialect.array_agg_drops_nulls:
            return self._null_dropping_array_agg_ref(inner, distinct=distinct, keys=keys, mask=mask)
        value = self.policy.operand(inner, mask=None, agg="array_agg")
        ordered = ", ".join(
            f"{self.policy.operand(k.this, mask=None, agg='array_agg')}{' DESC' if k.args.get('desc') else ''} "
            f"NULLS {'FIRST' if k.args.get('nulls_first') else 'LAST'}" for k in keys)
        text = f"array_agg({'DISTINCT ' if distinct else ''}{value}{f' ORDER BY {ordered}' if ordered else ''})"
        return text if mask is None else f"{text} FILTER (WHERE {self.policy.condition(mask)})"

    def _null_dropping_array_agg_ref(
        self, value: exp.Expr, *, distinct: bool, keys: list[exp.Ordered], mask: exp.Expr | None,
    ) -> str:
        """A source ``ARRAY_AGG`` dropping NULL inputs and giving ``[]`` over no rows: ``collect`` when it is one."""
        name = self.sql_dialect.database_name if self.sql_dialect is not None else "the source"
        if not distinct or any(k.args.get("desc") for k in keys):
            raise Unconvertible(f"{name}'s ARRAY_AGG drops NULL inputs and returns [] over no rows; only "
                                f"ARRAY_AGG(DISTINCT x), unordered or ordered ascending by x, keeps its meaning "
                                f"(as collect(x))")
        self._refuse_list(value, "ARRAY_AGG")
        return functional_agg_text(source=self.policy.operand(value, mask=mask, agg="collect"), suffix="collect")

    def _percentile_ref(self, node: exp.WithinGroup, *, mask: exp.Expr | None) -> str:
        inner = node.this
        if not isinstance(inner, (exp.PercentileCont, exp.PercentileDisc)):
            raise Unconvertible("unsupported WITHIN GROUP aggregate")
        p = _fraction(inner.this)

        order = node.args.get("expression")
        if not (isinstance(order, exp.Order) and order.expressions):
            raise Unconvertible("percentile WITHIN GROUP missing ORDER BY")
        ordered = order.expressions[0]
        col_node = ordered.this if isinstance(ordered, exp.Ordered) else ordered
        if not isinstance(col_node, exp.Column):
            raise Unconvertible("percentile ORDER BY must be a bare column")
        self._refuse_list(col_node, "PERCENTILE")
        if isinstance(ordered, exp.Ordered) and ordered.args.get("desc"):
            if isinstance(inner, exp.PercentileDisc):
                raise Unconvertible("PERCENTILE_DISC over a descending order picks no ascending fraction's value")
            p = str(Decimal(1) - Decimal(p))  # the p-th value descending is the (1 − p)-th ascending
        if isinstance(inner, exp.PercentileDisc):
            agg, suffix = "percentile_disc", f"percentile_disc(p={p})"
        elif math.isclose(float(p), 0.5):
            agg = suffix = "median"
        else:
            agg, suffix = "percentile", f"percentile(p={p})"
        return functional_agg_text(source=self.policy.operand(col_node, mask=mask, agg=agg), suffix=suffix)

    # ---- residual validation ----

    @staticmethod
    def _is_sentinel(node: exp.Expr) -> bool:
        return isinstance(node, exp.Column) and node.name.startswith(_SENTINEL_PREFIX)

    def _residual_violation(self, node: exp.Expr) -> str | None:
        """The clean-fail reason for a single residual node, or None."""
        if isinstance(node, (exp.AggFunc, exp.Window, exp.WithinGroup)):
            return "window/aggregate function not expressible"
        if isinstance(node, exp.Case) and not self.policy.sql_residual:
            return "CASE outside an aggregate is not expressible"
        if isinstance(node, exp.Column) and not self._is_sentinel(node):
            return f"bare column {node.name!r} must appear inside an aggregation"
        if isinstance(node, exp.Literal) and node.is_string and not self.policy.sql_residual:
            return "string literal is not expressible in a metric"
        if isinstance(node, exp.Func) and not isinstance(node, (exp.Count, exp.Case, exp.If)):
            if node.sql_name().lower() not in SCALAR_PASSTHROUGH:
                return f"function {node.sql_name()!r} is not allowed"
        return None

    # ---- top-level ----

    def convert(self, tree: exp.Expr) -> ExprResult:
        tree = tree.transform(_approx_percentile_calls)
        if tree.find(exp.Window):
            return self._fail("window functions are not expressible; use a transform")
        try:
            ref_by_token: dict[str, str] = {}
            new_root = tree
            for node in [*outermost_aggregates(tree), *self._residual_names(tree)]:
                sentinel = exp.column(f"{_SENTINEL_PREFIX}{len(ref_by_token)}")
                ref_by_token[sentinel.name] = (self._agg_ref(node) if not isinstance(node, exp.Column)
                                               else self.policy.residual(node) or "")
                if node is new_root:
                    new_root = sentinel
                else:
                    node.replace(sentinel)

            new_root = self._strip_redundant_parens(new_root)
            for node in new_root.walk():
                reason = self._residual_violation(node)
                if reason:
                    raise Unconvertible(reason)
            expression = self._substitute(new_root.sql(normalize_functions="lower"), ref_by_token)
        except Unconvertible as exc:
            return self._fail(str(exc))
        return ExprResult(ok=True, expression=expression, materialized=self.policy.materialized, warnings=self.warnings)

    def _residual_names(self, tree: exp.Expr) -> list[exp.Column]:
        """Fields outside every aggregate that the policy reads as metrics."""
        inside = {id(c) for agg in outermost_aggregates(tree) for c in agg.find_all(exp.Column)}
        return [c for c in tree.find_all(exp.Column)
                if id(c) not in inside and self.policy.residual(c) is not None]

    @staticmethod
    def _strip_redundant_parens(root: exp.Expr) -> exp.Expr:
        """Drop parentheses wrapping a single atom, so ``(SUM(a)) / (COUNT(*))`` renders as ``sum(a) / count(*)``."""
        atom_parens = [p for p in root.find_all(exp.Paren) if isinstance(p.this, (exp.Column, exp.Literal))]
        for paren in atom_parens:
            if paren is root:
                root = paren.this
            else:
                paren.replace(paren.this)
        return root

    @staticmethod
    def _substitute(rendered: str, ref_by_token: dict[str, str]) -> str:
        out = rendered
        for token, ref in ref_by_token.items():
            out = re.sub(rf"\b{re.escape(token)}\b", lambda _m, r=ref: r, out)
        return out

    def _fail(self, reason: str) -> ExprResult:
        return ExprResult(ok=False, expression=None, reason=reason, materialized=[], warnings=self.warnings)


def _array_agg_operands(text: str, *, dialect: str | None) -> int:
    """The most operands any ``ARRAY_AGG`` call of ``text`` writes (sqlglot keeps only its first)."""
    tokens = Dialect.get_or_raise(dialect).tokenize(text)
    calls = [i + 1 for i, t in enumerate(tokens[:-1])
             if t.text.upper() == "ARRAY_AGG" and tokens[i + 1].token_type is TokenType.L_PAREN]
    return max((_call_operands(tokens[start:]) for start in calls), default=0)


def _call_operands(tokens: list[Any]) -> int:
    """The operands the call whose ``(`` opens ``tokens`` lists before any ``ORDER BY`` or ``LIMIT``."""
    depth, operands = 0, 1
    for token in tokens:
        if token.token_type is TokenType.L_PAREN:
            depth += 1
        elif token.token_type is TokenType.R_PAREN:
            depth -= 1
            if depth == 0:
                break
        elif depth == 1 and token.token_type in (TokenType.ORDER_BY, TokenType.LIMIT):
            break
        elif depth == 1 and token.token_type is TokenType.COMMA:
            operands += 1
    return operands


def convert_aggregates(
    expr: str | exp.Expr, *, policy: OperandPolicy, sql_dialect: SqlDialect | None = None,
    dialect: str | None = None,
) -> ExprResult:
    """Convert a source SQL aggregation expression into a SLayer expression under ``policy``; ``sql_dialect`` is the
    target's, whose refused aggregations fail."""
    translator = _Translator(policy=policy, sql_dialect=sql_dialect)
    if isinstance(expr, str):
        try:
            tree = sqlglot.parse_one(expr, read=dialect)
            if _array_agg_operands(expr, dialect=dialect) > 1:
                return translator._fail("ARRAY_AGG takes one value; ARRAY_AGG over several values is not supported")
        except SqlglotError as exc:
            return translator._fail(f"could not parse expression: {exc}")
    else:
        tree = expr.copy()
    result = translator.convert(tree)
    if result.ok and result.expression is not None and (
            refusal := expression_refusal(result.expression, dialect=sql_dialect)) is not None:
        return translator._fail(refusal)
    return result


def convert_expression(
    expr: str | exp.Expr,
    *,
    entity_name: str,
    owner_of: OwnerOf,
    ref_of: RefOf,
    sql_dialect: SqlDialect | None = None,
    name_taken: NameTaken = lambda dataset, name: False,
    target: str | None = None,
    is_list: IsList = lambda qualifier, column: False,
) -> ExprResult:
    """Convert an OSI SQL aggregation expression into a SLayer expression, operands inline.

    ``name_taken(owning_dataset, name)`` reserves hidden-field names; ``target``
    is the sqlglot dialect hidden-field SQL is rendered in.
    """
    policy = InlineOperands(entity_name=entity_name, owner_of=owner_of, ref_of=ref_of, name_taken=name_taken,
                            target=target, is_list=is_list)
    return convert_aggregates(expr, policy=policy, sql_dialect=sql_dialect)
