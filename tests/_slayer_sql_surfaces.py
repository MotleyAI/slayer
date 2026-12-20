"""Stores, spies and checks for SLayer SQL on MCP, REST, the CLI and the Python client.

Each store is the scott model (``tests._slayer_sql_fixtures``) on DuckDB, written to disk, so every surface — an
in-process MCP server, a FastAPI test client, the in-process CLI and both kinds of ``SlayerClient`` — reads one copy.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.core.enums import DataType
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._ossie_gate_fixtures import QUERY_DS, Placement, Table
from tests._slayer_sql_fixtures import scott_engine

SCOTT_DS = QUERY_DS
OTHER_DS = "other"
#: The three department payroll rows ``deptno, AGG(sum_sal)`` returns.
PAYROLL = [(10, 8750), (20, 10875), (30, 9400)]
BY_DEPT = "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno"
BARE = "SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno"
COUNT = "SELECT AGG(emp_count) AS n FROM scott_model.emp"
HIRED_AFTER = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE hiredate > $1"
PARAMETERS_AND_VARIABLES = "SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1 AND sal > {s}"
VARIABLES = {"s": 1500}
#: A text variable inside a string literal (two of dept 10's three are not clerks).
TEXT_VARIABLE = "SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1 AND job <> '{j}'"
TEXT_VARIABLES = {"j": "CLERK"}
#: Each statement with its variables, both answering ``n`` = 2 for ``parameters=[10]``.
VARIABLE_FORMS = [
    pytest.param(PARAMETERS_AND_VARIABLES, VARIABLES, id="numeric variable"),
    pytest.param(TEXT_VARIABLE, TEXT_VARIABLES, id="text variable", marks=pytest.mark.xfail(
        strict=True, reason="DEV-2731: a statement's '{j}' inside a string literal does not bind")),
]
MEASURE_MISUSE = "SELECT AGG(sal) FROM scott_model.emp"
TYPED_DATE = {"type": "date", "value": "1981-06-01"}
#: ``emp`` in the second datasource: three dept-20 rows of its own table.
OTHER_EMP = Table(schema_name="scott", name="emp_other", columns=(("empno", "INT"), ("deptno", "INT"), ("job", "TEXT")),
                  rows=((1, 20, "CLERK"), (2, 20, "ANALYST"), (3, 20, "CLERK")))
BACKEND = "duckdb"


def store_dir(base: Path) -> Path:
    """Where ``scott_store(base)`` writes its YAML store (``--storage`` for the CLI)."""
    return base / "engine" / "store"


def open_store(base: Path) -> YAMLStorage:
    """The store ``scott_store(base)`` wrote."""
    return YAMLStorage(base_dir=str(store_dir(base)))


async def scott_store(base: Path, *, second_emp: bool = False) -> YAMLStorage:
    """The scott model's YAML store under ``base``; ``second_emp`` adds datasource ``other`` holding a dataset ``emp``."""
    async with scott_engine(BACKEND, base, tables=[OTHER_EMP] if second_emp else None) as engine:
        if second_emp:
            here = await engine.storage.get_datasource(SCOTT_DS)
            assert here is not None
            await engine.storage.save_datasource(DatasourceConfig.model_validate({**here.model_dump(), "name": OTHER_DS}))
            await engine.storage.save_dataset(SlayerDataset(
                name="emp", data_source=OTHER_DS, source=Placement(engine=BACKEND).source("scott", "emp_other"),
                fields=[DatasetField(name="empno", datatype=DataType.INTEGER),
                        DatasetField(name="deptno", datatype=DataType.INTEGER),
                        DatasetField(name="job", datatype=DataType.STRING)],
                metrics=[DatasetMetric(name="emp_count", expression="COUNT(*)")], primary_key=["empno"]),
                _validate=False)
    return open_store(base)


async def thirty_rows_store(base: Path) -> YAMLStorage:
    """A SQLite datasource ``lite`` whose dataset ``t`` holds ``id`` 1 … 30."""
    db = base / "t.db"
    with transaction(db) as connection:
        connection.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        connection.executemany("INSERT INTO t (id) VALUES (?)", [(i,) for i in range(1, 31)])
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(DatasourceConfig(name="lite", type="sqlite", database=str(db)))
    await storage.save_dataset(SlayerDataset(name="t", data_source="lite", source="t", primary_key=["id"],
                                             fields=[DatasetField(name="id", datatype=DataType.INTEGER)]))
    return storage


# --------------------------------------------------------------------------- #
# Spies
# --------------------------------------------------------------------------- #
def spy_statements(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Every ``SlayerQueryEngine.execute_slayer_sql`` call from now on, as its keyword arguments plus ``text``."""
    calls: list[dict[str, Any]] = []
    original = SlayerQueryEngine.execute_slayer_sql

    async def recorded(self: SlayerQueryEngine, text: str, *args: Any, **kwargs: Any) -> Any:
        calls.append({"text": text, **kwargs})
        return await original(self, text, *args, **kwargs)

    monkeypatch.setattr(SlayerQueryEngine, "execute_slayer_sql", recorded)
    return calls


# --------------------------------------------------------------------------- #
# Warnings, whatever their carrier: a SlayerWarning, a dict, or reply text
# --------------------------------------------------------------------------- #
def _kind(warning: Any) -> str:
    return warning["kind"] if isinstance(warning, dict) else warning.kind


def _text(warning: Any) -> str:
    if isinstance(warning, dict):
        return json.dumps(warning)
    return f"{warning.model_dump_json()} {warning.human_message()}"


def names_ossie(text: str) -> bool:
    """Whether ``text`` names the value ``ossie`` itself, not only a deprecated ``ossie-l2`` / ``ossie-l3``."""
    return re.search(r"(?<![\w-])ossie(?!-l[23])(?![\w-])", text) is not None


def deprecations(warnings: Any) -> list[Any]:
    return [w for w in warnings or [] if _kind(w).startswith("deprecated")]


def assert_one_deprecation(warnings: Any, *, old: str) -> None:
    """Exactly one deprecation warning, naming ``old`` and ``ossie``."""
    found = deprecations(warnings)
    assert len(found) == 1, warnings
    text = _text(found[0])
    assert old in text, text
    assert names_ossie(text.replace(old, "")), text


def ignored(warnings: Any) -> list[str]:
    """The text of each ``ignored_argument`` warning."""
    return [_text(w) for w in warnings or [] if _kind(w) == "ignored_argument"]


def assert_ignored(warnings: Any, *names: str) -> None:
    """One ``ignored_argument`` warning per argument in ``names``, and none else."""
    texts = ignored(warnings)
    assert len(texts) == len(names), warnings
    for name in names:
        assert sum(name in t for t in texts) == 1, (name, texts)


def assert_truncated(warnings: Any, *, rows: int) -> None:
    """One truncation warning at ``rows`` rows whose hint says to add a ``LIMIT``."""
    cuts = [w for w in warnings or [] if _kind(w) == "truncated"]
    assert len(cuts) == 1, warnings
    text = _text(cuts[0])
    assert str(rows) in text
    assert "LIMIT" in text, text


def assert_not_truncated(warnings: Any) -> None:
    assert not [w for w in warnings or [] if _kind(w) == "truncated"], warnings


def limits_rows_to(sql: str | None, rows: int) -> bool:
    """Whether generated ``sql`` limits some query's rows to ``rows``."""
    assert sql
    return re.search(rf"\b(LIMIT\s+{rows}|FETCH\s+(FIRST|NEXT)\s+{rows})\b", sql, re.IGNORECASE) is not None
