"""Generated Layer 2 queries over the scott model, each with its reference-strategy SQL (relational_semantics §9).

The reference runs on an in-process DuckDB: every relation occurrence is a subquery over its source table with a
presence column; the joined rows are the query's ``FROM`` and ``WHERE`` over them; the spine is the distinct grouping
tuples (one row with no grouping); each measure is a correlated scalar subquery over the present rows of its own
occurrence, matched on every grouping expression null-safely, reduced to one row per primary-key tuple, then
aggregated by the model's metric expression.
"""

from __future__ import annotations

import functools
import re
from collections.abc import Sequence
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal, Optional

import duckdb
import yaml
from pydantic import BaseModel, ConfigDict

from tests._ossie_case_scripts import QUERY
from tests._ossie_gate import Declared, expand, logical_problem
from tests._ossie_gate_fixtures import QUERY_MODELS, Placement, Table, query_fixture, seed_statements
from tests._ossie_gate_suite import GENERATED_FAMILY_STATES

FAMILIES = ("single", "inner", "left", "right", "full", "cross", "self", "range", "fan-out", "self-full",
            "inequality")
JoinKind = Literal["inner", "left", "right", "full", "cross"]
_JOIN_SQL: dict[str, str] = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL JOIN",
                             "cross": "CROSS JOIN"}
_AGG = re.compile(r"AGG\((?:(\w+)\.)?(\w+)\)")
_AVG = re.compile(r"\bAVG\s*\(", re.IGNORECASE)
_CENT = Decimal("0.01")
_PRESENT = "#present"


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True)


# --------------------------------------------------------------------------- #
# The model
# --------------------------------------------------------------------------- #
class RefDataset(_Frozen):
    """A dataset as the reference reads it: source table, primary key, field and metric SQL by name."""

    source: str
    primary_key: list[str]
    fields: dict[str, str]
    metrics: dict[str, str]


class RefModel(_Frozen):
    name: str
    datasets: dict[str, RefDataset]


def read_model(text: str) -> RefModel:
    """The reference's view of an Ossie model document."""
    doc = yaml.safe_load(text)
    return RefModel(name=doc["name"], datasets={d["name"]: RefDataset(
        source=d["source"], primary_key=list(d["primary_key"]),
        fields={f["name"]: f["expression"]["sql"] for f in d["fields"]},
        metrics={m["name"]: m["expression"]["sql"] for m in d.get("metrics") or []}) for d in doc["datasets"]})


SCOTT = read_model((QUERY / QUERY_MODELS["scott"]).read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- #
# Query specs
# --------------------------------------------------------------------------- #
class Occurrence(_Frozen):
    alias: str
    dataset: str


class Join(_Frozen):
    kind: JoinKind
    occurrence: Occurrence
    on: Optional[str] = None


class Filter(_Frozen):
    """A ``WHERE`` on one occurrence's fields; ``empty`` when it keeps no row."""

    sql: str
    occurrence: str
    empty: bool = False


class GroupField(_Frozen):
    occurrence: str
    field: str
    name: str


class Output(_Frozen):
    name: str
    expression: str


class QuerySpec(_Frozen):
    """A Layer 2 query; ``cte`` reads the filtered relation through a CTE (single relation only)."""

    relation: Occurrence
    joins: tuple[Join, ...] = ()
    where: Optional[Filter] = None
    group_by: tuple[GroupField, ...] = ()
    outputs: tuple[Output, ...] = ()
    cte: bool = False


class Column(_Frozen):
    name: str
    approximate: bool


class GeneratedQuery(_Frozen):
    id: str
    family: str
    closure_group: str
    spec: QuerySpec
    text: str
    reference: str
    domain: str
    columns: tuple[Column, ...]


def _occurrences(spec: QuerySpec) -> tuple[Occurrence, ...]:
    return (spec.relation, *(j.occurrence for j in spec.joins))


def _measures(expression: str, spec: QuerySpec) -> list[tuple[str, str]]:
    """``(alias, metric)`` of every ``AGG`` in ``expression``; an unqualified one is the first relation's."""
    return [(alias or spec.relation.alias, name) for alias, name in _AGG.findall(expression)]


def is_approximate(expression: str, spec: QuerySpec, *, model: RefModel = SCOTT) -> bool:
    """An average, or an expression over an average or a division."""
    if "/" in expression:
        return True
    datasets = {o.alias: o.dataset for o in _occurrences(spec)}
    return any(_AVG.search(model.datasets[datasets[a]].metrics[m]) for a, m in _measures(expression, spec))


# --------------------------------------------------------------------------- #
# Layer 2 text
# --------------------------------------------------------------------------- #
def _select_list(spec: QuerySpec) -> str:
    items = [f"{g.occurrence}.{g.field} AS {g.name}" for g in spec.group_by]
    return ", ".join(items + [f"{o.expression} AS {o.name}" for o in spec.outputs])


def _group_by(spec: QuerySpec) -> str:
    return f" GROUP BY {', '.join(f'{g.occurrence}.{g.field}' for g in spec.group_by)}" if spec.group_by else ""


def layer2_text(spec: QuerySpec, *, model_name: str = SCOTT.name) -> str:
    """The query as SLayer SQL over ``model_name``'s relations."""
    first = spec.relation
    where = f" WHERE {spec.where.sql}" if spec.where else ""
    if spec.cte:
        columns = [f"{g.occurrence}.{g.field}" for g in spec.group_by]
        columns += sorted({f"{a}.{m}" for o in spec.outputs for a, m in _measures(o.expression, spec)})
        cte = f"WITH filtered AS (SELECT {', '.join(columns)} FROM {model_name}.{first.dataset} AS {first.alias}{where}) "
        return f"{cte}SELECT {_select_list(spec)} FROM filtered AS {first.alias}{_group_by(spec)}"
    source = f"{model_name}.{first.dataset} AS {first.alias}"
    for join in spec.joins:
        on = f" ON {join.on}" if join.on else ""
        source += f" {_JOIN_SQL[join.kind]} {model_name}.{join.occurrence.dataset} AS {join.occurrence.alias}{on}"
    return f"SELECT {_select_list(spec)} FROM {source}{where}{_group_by(spec)}"


# --------------------------------------------------------------------------- #
# The reference strategy (DuckDB)
# --------------------------------------------------------------------------- #
def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _joined(spec: QuerySpec, model: RefModel) -> str:
    """The ``joined`` CTE: every occurrence's fields as ``"<alias>.<field>"`` and its presence."""
    def occurrence(o: Occurrence) -> str:
        ds = model.datasets[o.dataset]
        columns = ", ".join(f"{sql} AS {_q(name)}" for name, sql in ds.fields.items())
        return f"(SELECT {columns}, TRUE AS {_q(_PRESENT)} FROM {ds.source}) AS {_q(o.alias)}"

    columns = [f"{_q(o.alias)}.{_q(f)} AS {_q(f'{o.alias}.{f}')}"
               for o in _occurrences(spec) for f in (*model.datasets[o.dataset].fields, _PRESENT)]
    source = occurrence(spec.relation)
    for join in spec.joins:
        source += f" {_JOIN_SQL[join.kind]} {occurrence(join.occurrence)}" + (f" ON {join.on}" if join.on else "")
    where = f" WHERE {spec.where.sql}" if spec.where else ""
    return f"joined AS (SELECT {', '.join(columns)} FROM {source}{where})"


def _measure(alias: str, metric: str, spec: QuerySpec, model: RefModel) -> str:
    """One measure in one spine row: its occurrence's present rows of the group, one per key tuple, aggregated."""
    dataset = model.datasets[{o.alias: o.dataset for o in _occurrences(spec)}[alias]]
    key = [f"j.{_q(f'{alias}.{k}')}" for k in dataset.primary_key]
    fields = [f"j.{_q(f'{alias}.{f}')} AS {_q(f)}" if f in dataset.primary_key
              else f"ANY_VALUE(j.{_q(f'{alias}.{f}')}) AS {_q(f)}" for f in dataset.fields]
    match = [f"j.{_q(f'{alias}.{_PRESENT}')}"]
    match += [f"j.{_q(f'{g.occurrence}.{g.field}')} IS NOT DISTINCT FROM spine.{_q(f'g{i}')}"
              for i, g in enumerate(spec.group_by)]
    rows = f"SELECT {', '.join(fields)} FROM joined AS j WHERE {' AND '.join(match)} GROUP BY {', '.join(key)}"
    return f"(SELECT {dataset.metrics[metric]} FROM ({rows}) AS x)"


def reference_sql(spec: QuerySpec, *, model: RefModel = SCOTT) -> str:
    """``spec`` by the reference strategy, as DuckDB SQL over the source tables."""
    if spec.group_by:
        spine = "SELECT DISTINCT " + ", ".join(f"{_q(f'{g.occurrence}.{g.field}')} AS {_q(f'g{i}')}"
                                              for i, g in enumerate(spec.group_by)) + " FROM joined"
    else:
        spine = f"SELECT 1 AS {_q('g')}"
    items = [f"spine.{_q(f'g{i}')} AS {_q(g.name)}" for i, g in enumerate(spec.group_by)]
    for output in spec.outputs:
        expression = _AGG.sub(lambda m: _measure(m.group(1) or spec.relation.alias, m.group(2), spec, model),
                              output.expression)
        items.append(f"{expression} AS {_q(output.name)}")
    select = ", ".join(items) or "1"
    return f"WITH {_joined(spec, model)}, spine AS ({spine}) SELECT {select} FROM spine"


def domain_sql(spec: QuerySpec, *, model: RefModel = SCOTT) -> str:
    """The grouping domain: a field-only grouped query over the joined rows; one empty tuple with no grouping."""
    if not spec.group_by:
        return "SELECT 1 AS g"
    columns = ", ".join(f"{_q(f'{g.occurrence}.{g.field}')} AS {_q(g.name)}" for g in spec.group_by)
    keys = ", ".join(str(i + 1) for i in range(len(spec.group_by)))
    return f"WITH {_joined(spec, model)} SELECT {columns} FROM joined GROUP BY {keys}"


@functools.cache
def _reference_db(tables: tuple[Table, ...]) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect(":memory:")
    for statement in seed_statements(Placement(engine="duckdb"), tables):
        connection.execute(statement)
    return connection


@functools.cache
def _rows(sql: str, tables: tuple[Table, ...]) -> tuple[tuple[Any, ...], ...]:
    return tuple(tuple(row) for row in _reference_db(tables).cursor().execute(sql).fetchall())


def reference_rows(sql: str, *, tables: Optional[Sequence[Table]] = None) -> list[tuple[Any, ...]]:
    """``sql``'s rows on an in-process DuckDB seeded with ``tables`` (scott's when None)."""
    return list(_rows(sql, tuple(query_fixture() if tables is None else tables)))


# --------------------------------------------------------------------------- #
# The generated set
# --------------------------------------------------------------------------- #
def _agg(alias: str, metric: str) -> Output:
    return Output(name=metric, expression=f"AGG({alias}.{metric})")


def _named(alias: str, metric: str) -> Output:
    return Output(name=f"{alias}_{metric}", expression=f"AGG({alias}.{metric})")


def _field(alias: str, name: str, *, prefixed: bool = False) -> GroupField:
    return GroupField(occurrence=alias, field=name, name=f"{alias}_{name}" if prefixed else name)


def _closure(shape: QuerySpec, one: tuple[Output, ...], two: tuple[Output, ...]) -> list[QuerySpec]:
    """``shape`` with no measure (when grouped), one and two."""
    sets = ([()] if shape.group_by else []) + [one, two]
    return [shape.model_copy(update={"outputs": outputs}) for outputs in sets]


def _single() -> list[list[QuerySpec]]:
    e, b, p = (Occurrence(alias="e", dataset="emp"), Occurrence(alias="b", dataset="bonus"),
               Occurrence(alias="p", dataset="pet"))
    emp_one, emp_two = (_agg("e", "emp_count"),), (_agg("e", "sum_sal"), _agg("e", "avg_sal"))
    groups: list[list[QuerySpec]] = []
    filters = (None, Filter(sql="e.sal > 1000", occurrence="e"), Filter(sql="e.deptno = 99", occurrence="e", empty=True))
    for grouping in ((), (_field("e", "deptno"),), (_field("e", "mgr"),), (_field("e", "job"), _field("e", "comm"))):
        for where in filters:
            groups.append(_closure(QuerySpec(relation=e, where=where, group_by=grouping), emp_one, emp_two))
    ratio = (_agg("e", "sum_sal"), Output(name="sal_per_emp", expression="AGG(e.sum_sal) / AGG(e.emp_count)"))
    for grouping in ((), (_field("e", "deptno"),)):
        groups.append(_closure(QuerySpec(relation=e, where=filters[1], group_by=grouping, cte=True), emp_one, ratio))
    for grouping in ((), (_field("b", "ename"),)):
        groups.append(_closure(QuerySpec(relation=b, group_by=grouping), (_agg("b", "bonus_count"),),
                               (_agg("b", "bonus_count"), _agg("b", "sum_bonus"))))
    groups.append(_closure(QuerySpec(relation=p, where=Filter(sql="p.age > 2", occurrence="p"),
                                     group_by=(_field("p", "empno"),)),
                           (_agg("p", "pet_count"),), (_agg("p", "pet_count"), _agg("p", "sum_age"))))
    return groups


class _JoinFamily(_Frozen):
    """A join and, per side, a grouping field, a filter and measures (first side: one, then two)."""

    relation: Occurrence
    join: Join
    first_field: str
    other_field: str
    first_filter: str
    other_filter: str
    first_measures: tuple[str, str]
    other_measure: str


def _family(first: tuple[str, str], kind: JoinKind, other: tuple[str, str], on: Optional[str], fields: tuple[str, str],
            filters: tuple[str, str], first_measures: tuple[str, str], other_measure: str) -> _JoinFamily:
    return _JoinFamily(relation=Occurrence(alias=first[0], dataset=first[1]),
                       join=Join(kind=kind, occurrence=Occurrence(alias=other[0], dataset=other[1]), on=on),
                       first_field=fields[0], other_field=fields[1], first_filter=filters[0],
                       other_filter=filters[1], first_measures=first_measures, other_measure=other_measure)


_JOIN_FAMILIES: dict[str, _JoinFamily] = {
    "inner": _family(("e", "emp"), "inner", ("d", "dept"), "e.deptno = d.deptno", ("job", "dname"),
                     ("e.sal > 1000", "d.loc <> 'DALLAS'"), ("emp_count", "sum_sal"), "dept_count"),
    "left": _family(("d", "dept"), "left", ("e", "emp"), "e.deptno = d.deptno", ("dname", "job"),
                    ("d.loc <> 'DALLAS'", "e.sal > 1000"), ("dept_count", "dept_count"), "emp_count"),
    "right": _family(("e", "emp"), "right", ("d", "dept"), "e.deptno = d.deptno", ("job", "dname"),
                     ("e.sal > 1000", "d.loc <> 'DALLAS'"), ("emp_count", "sum_sal"), "dept_count"),
    "full": _family(("p", "pet"), "full", ("e", "emp"), "p.empno = e.empno", ("species", "deptno"),
                    ("p.age > 2", "e.deptno <> 10"), ("pet_count", "sum_age"), "sum_sal"),
    "cross": _family(("d", "dept"), "cross", ("s", "salgrade"), None, ("dname", "grade"),
                     ("d.loc <> 'DALLAS'", "s.grade > 2"), ("dept_count", "dept_count"), "grade_count"),
    "self": _family(("e", "emp"), "left", ("m", "emp"), "e.mgr = m.empno", ("deptno", "ename"),
                    ("e.sal > 1000", "m.sal > 2900"), ("emp_count", "sum_sal"), "emp_count"),
    "range": _family(("e", "emp"), "inner", ("s", "salgrade"), "e.sal BETWEEN s.losal AND s.hisal",
                     ("deptno", "grade"), ("e.job <> 'CLERK'", "s.grade > 2"), ("emp_count", "avg_sal"),
                     "grade_count"),
    "fan-out": _family(("e", "emp"), "inner", ("p", "pet"), "e.empno = p.empno", ("deptno", "species"),
                       ("e.sal > 1000", "p.age > 2"), ("emp_count", "sum_sal"), "pet_count"),
    "self-full": _family(("e", "emp"), "full", ("m", "emp"), "e.mgr = m.empno", ("deptno", "deptno"),
                         ("e.sal > 1000", "m.sal > 2900"), ("emp_count", "sum_sal"), "sum_sal"),
    "inequality": _family(("e", "emp"), "inner", ("m", "emp"), "e.deptno = m.deptno AND e.sal < m.sal",
                          ("job", "job"), ("e.sal > 1000", "m.job <> 'PRESIDENT'"), ("emp_count", "sum_sal"),
                          "emp_count"),
}


def _joined_groups(family: _JoinFamily) -> list[list[QuerySpec]]:
    """A grand total unfiltered and filtered on the other side; both sides grouped, filtered on the first; the
    other side grouped."""
    a, b = family.relation.alias, family.join.occurrence.alias
    first_field = _field(a, family.first_field, prefixed=True)
    other_field = _field(b, family.other_field, prefixed=True)
    one = (_named(a, family.first_measures[0]),)
    two = (_named(a, family.first_measures[1]), _named(b, family.other_measure))
    base = QuerySpec(relation=family.relation, joins=(family.join,))
    shapes = [base, base.model_copy(update={"where": Filter(sql=family.other_filter, occurrence=b)}),
              base.model_copy(update={"where": Filter(sql=family.first_filter, occurrence=a),
                                      "group_by": (first_field, other_field)}),
              base.model_copy(update={"group_by": (other_field,)})]
    return [_closure(shape, one, two) for shape in shapes]


def _generated(family: str, index: int, spec: QuerySpec) -> GeneratedQuery:
    columns = [Column(name=g.name, approximate=False) for g in spec.group_by]
    columns += [Column(name=o.name, approximate=is_approximate(o.expression, spec)) for o in spec.outputs]
    group = f"{family}-{index:02d}"
    return GeneratedQuery(id=f"{group}-m{len(spec.outputs)}", family=family, closure_group=group, spec=spec,
                          text=layer2_text(spec), reference=reference_sql(spec), domain=domain_sql(spec),
                          columns=tuple(columns))


@functools.cache
def _all() -> tuple[GeneratedQuery, ...]:
    families = {"single": _single(), **{name: _joined_groups(f) for name, f in _JOIN_FAMILIES.items()}}
    return tuple(_generated(family, index, spec) for family in FAMILIES
                 for index, group in enumerate(families[family]) for spec in group)


def generated_queries() -> list[GeneratedQuery]:
    """The fixed generated set, in a stable order."""
    return list(_all())


def generated_state(query: GeneratedQuery, engine: str) -> Declared:
    return expand(query.family, GENERATED_FAMILY_STATES[query.family])[engine]


# --------------------------------------------------------------------------- #
# Checks
# --------------------------------------------------------------------------- #
def _rounded(value: Any) -> Any:
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return value
    exact = Decimal(repr(value)) if isinstance(value, float) else Decimal(value)
    return exact.quantize(_CENT, rounding=ROUND_HALF_UP)


def rows_problem(got: Sequence[Sequence[Any]], want: Sequence[Sequence[Any]], *, approximate: Sequence[bool],
                 engine: str) -> Optional[str]:
    """Why ``got`` is not ``want`` as a multiset; an approximate column compares rounded to 2 places."""
    def same(row: Sequence[Any], expected: Sequence[Any]) -> bool:
        if len(row) != len(expected):
            return False
        return all(logical_problem(_rounded(g) if a else g, _rounded(w) if a else w, engine=engine) is None
                   for g, w, a in zip(row, expected, approximate))

    unmatched = list(got)
    missing = []
    for expected in want:
        index = next((i for i, row in enumerate(unmatched) if same(row, expected)), None)
        if index is None:
            missing.append(tuple(expected))
        else:
            del unmatched[index]
    return f"missing rows {missing}; unexpected rows {unmatched}" if missing or unmatched else None


async def _run(engine: Any, query: GeneratedQuery, conformance: str) -> Any:
    response = await engine.execute_slayer_sql(query.text, conformance=conformance)
    assert [c.lower() for c in response.columns] == [c.name for c in query.columns], response.columns
    return response


async def check_generated(engine: Any, query: GeneratedQuery, *, conformance: str, engine_name: str) -> None:
    """SLayer's rows equal the reference's."""
    response = await _run(engine, query, conformance)
    got = [tuple(row[c] for c in response.columns) for row in response.data]
    problem = rows_problem(got, reference_rows(query.reference), approximate=[c.approximate for c in query.columns],
                           engine=engine_name)
    assert problem is None, f"{problem}\n{query.text}\n{response.sql}"


async def check_closure(engine: Any, query: GeneratedQuery, *, conformance: str, engine_name: str) -> None:
    """SLayer's grouping tuples equal the closure domain; one row with no grouping."""
    response = await _run(engine, query, conformance)
    width = len(query.spec.group_by)
    got = [tuple(row[c] for c in response.columns[:width]) for row in response.data]
    want = reference_rows(query.domain) if width else [()]
    problem = rows_problem(got, want, approximate=[False] * width, engine=engine_name)
    assert problem is None, f"{problem}\n{query.text}\n{response.sql}"
