"""Statements reading a subquery, a CTE or a set operation in ``FROM`` as ``e``, and the stages each converts to."""

from __future__ import annotations

import re
from typing import Any

from pydantic import BaseModel

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import StorageCatalog, convert
from tests._slayer_sql_fixtures import SLAYER, result_rows

DEPT = "scott_model.dept d"
SUB = "(SELECT deptno, job, sal FROM scott_model.emp)"
UNION = "(SELECT deptno, job, sal FROM scott_model.emp UNION ALL SELECT deptno, job, sal FROM scott_model.emp)"
ON = "ON e.deptno = d.deptno"
EMP_FIELDS = ("empno", "ename", "job", "mgr", "hiredate", "sal", "comm", "deptno")


class Operand(BaseModel):
    """An operand read as ``e``: the statement's ``WITH`` prefix, its ``FROM``, and a grouping key outside ``e``."""

    source: str
    prefix: str = ""
    key: str = "d.dname"
    #: ``e`` is joined: a message qualifies its columns.
    joined: bool = True
    columns: tuple[str, ...] = ("deptno", "job", "sal")

    def text(self, template: str) -> str:
        """``template`` (``{key}``, ``{source}``) as a statement over this operand."""
        return self.prefix + template.format(key=self.key, source=self.source)

    def shown(self, column: str) -> str:
        """A pattern for ``e.<column>`` as a message shows it."""
        return rf"e\.{re.escape(column)}" if self.joined else rf"(?:e\.)?{re.escape(column)}"


def joined(operand: str, *, alias: str = "e") -> str:
    """``dept d`` joined to ``operand`` on ``deptno``."""
    return f"{DEPT} JOIN {operand} {alias} ON {alias}.deptno = d.deptno"


OPERANDS = {
    "a subquery joined ON": Operand(source=joined(SUB)),
    "a subquery joined USING": Operand(source=f"{DEPT} JOIN {SUB} e USING (deptno)"),
    "a subquery joined NATURAL": Operand(source=f"{DEPT} NATURAL JOIN {SUB} e"),
    "a joined CTE written SELECT *": Operand(prefix="WITH e AS (SELECT * FROM scott_model.emp) ",
                                             source=f"{DEPT} JOIN e {ON}", columns=EMP_FIELDS),
    "a joined CTE selecting a measure": Operand(
        prefix="WITH e AS (SELECT deptno, job, sal, sum_sal FROM scott_model.emp) ", source=f"{DEPT} JOIN e {ON}"),
    "a joined subquery selecting a measure": Operand(
        source=joined("(SELECT deptno, job, sal, sum_sal FROM scott_model.emp)")),
    "a subquery of a subquery": Operand(
        source=joined("(SELECT deptno, job, sal FROM (SELECT deptno, job, sal, ename FROM scott_model.emp) i)")),
    "a set operation, a joined subquery": Operand(source=joined(UNION)),
    "a set operation, a joined CTE": Operand(prefix=f"WITH e AS {UNION} ", source=f"{DEPT} JOIN e {ON}"),
    "a set operation, a subquery alone": Operand(source=f"{UNION} e", key="e.deptno", joined=False),
    "a set operation, a CTE alone": Operand(prefix=f"WITH e AS {UNION} ", source="e", key="e.deptno", joined=False),
    "two operands": Operand(source=f"{joined(SUB)} JOIN {SUB} f ON f.deptno = d.deptno"),
    "three operands": Operand(
        source=f"{joined(SUB)} JOIN {SUB} f ON f.deptno = d.deptno JOIN {SUB} g ON g.deptno = d.deptno"),
}


class Stages(BaseModel):
    """A statement's native queries, each stage's column names, and how the statement names each stage."""

    queries: list[dict[str, Any]]
    columns: dict[str, list[str]]
    places: dict[str, str]

    def _joins(self) -> list[dict[str, Any]]:
        populations = [q["population"] for q in self.queries if isinstance(q.get("population"), dict)]
        return [entry for p in populations for entry in (p, *p.get("joins", []))]

    def read_as(self, alias: str) -> list[str]:
        """The columns of the stage the statement reads as ``alias``."""
        stage = next((j["dataset"] for j in self._joins() if j.get("alias") == alias and j["dataset"] in self.columns),
                     None) or next(name for name, place in self.places.items() if place.split()[-1] == alias)
        return self.columns[stage]

    def condition(self, alias: str) -> str:
        """The condition ``alias`` is joined on."""
        return next(j["on"] for j in self._joins() if j.get("alias") == alias and "on" in j)

    def unwritten(self, text: str) -> set[str]:
        """Each stage column name that statement ``text`` does not write."""
        written = {quoted or bare for quoted, bare in re.findall(r'"([^"]+)"|(\w+)', text)}
        return {name for names in self.columns.values() for name in names} - written


async def stages_of(engine: SlayerQueryEngine, text: str) -> Stages:
    catalog = StorageCatalog(engine.storage, engine=engine)
    conversion = await convert(engine, text, conformance=SLAYER, data_source=None, catalog=catalog)
    queries = [dict(q) for q in conversion.queries]
    columns: dict[str, list[str]] = {}
    for at, query in enumerate(queries[:-1]):
        columns[query["name"]] = (columns[query["inputs"][0]] if "operation" in query
                                  else await catalog.stage_columns(query, stages=queries[:at]))
    return Stages(queries=queries, columns=columns, places=dict(conversion.places))


def shows(text: str, name: str) -> bool:
    """``text`` holds ``name`` as a whole name."""
    return re.search(rf"(?<!\w){re.escape(name)}(?!\w)", text) is not None


def plain_rows(response: SlayerResponse) -> list[list[Any]]:
    """The response's rows with each number a float rounded to cents."""
    return [[round(float(v), 2) if isinstance(v, (int, float)) or hasattr(v, "quantize") else v for v in row]
            for row in result_rows(response)]
