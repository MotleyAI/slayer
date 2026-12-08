"""Shared shapes for the joined-relation tests: populations over the scott model, extra tables, typed errors."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from slayer.core import errors
from slayer.core import query as core_query
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from tests._ossie_gate_fixtures import QUERY_DS, Table

KINDS = ("inner", "left", "right", "full", "cross")
#: A joined-relation construct refused at construction or before any database is read; names the join or alias.
JOINED_RELATION_ERROR = "JoinedRelationError"
#: A join construct a database cannot run, emulated or not; names the construct and the database.
UNSUPPORTED_JOIN_ERROR = "UnsupportedJoinError"


def error(name: str) -> type[Exception]:
    """A typed error of ``slayer.core.errors``; a missing one fails only its own test."""
    found = getattr(errors, name, None)
    if found is None:
        pytest.fail(f"slayer.core.errors has no {name}")
    return found


def query_class(name: str) -> Any:
    """A class of ``slayer.core.query`` this change adds."""
    found = getattr(core_query, name, None)
    if found is None:
        pytest.fail(f"slayer.core.query has no {name}")
    return found


def join(kind: str, dataset: str, alias: str | None = None, **condition: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"type": kind, "dataset": dataset}
    if alias is not None:
        out["alias"] = alias
    return {**out, **condition}


def joined(dataset: str, alias: str | None = None, *joins: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {"dataset": dataset}
    if alias is not None:
        out["alias"] = alias
    return {**out, "joins": list(joins)}


def self_join(kind: str) -> dict[str, Any]:
    """``emp e`` joined to ``emp m`` on ``e.mgr = m.empno`` (a ``cross`` join takes no condition)."""
    condition = {} if kind == "cross" else {"on": "e.mgr = m.empno"}
    return joined("emp", "e", join(kind, "emp", "m", **condition))


def dept_emp(kind: str = "left", on: str = "e.deptno = d.deptno") -> dict[str, Any]:
    return joined("dept", "d", join(kind, "emp", "e", on=on))


def raise_inside(exc: BaseException, name: str) -> BaseException:
    """The typed error ``name`` raised directly or inside a Pydantic validation error."""
    expected = error(name)
    if isinstance(exc, expected):
        return exc
    node: BaseException | None = exc
    while node is not None:
        if isinstance(node, ValidationError):
            for err in node.errors():
                inner = (err.get("ctx") or {}).get("error")
                if isinstance(inner, expected):
                    return inner
        if isinstance(node, expected):
            return node
        node = node.__cause__
    raise AssertionError(f"expected {name} in {exc!r}")


# --------------------------------------------------------------------------- #
# Extra datasets beside the scott model
# --------------------------------------------------------------------------- #
#: ``bonus2``: every column is the primary key, one row's key holding a NULL.
BONUS2 = Table(name="bonus2", columns=(("ename", "TEXT"), ("job", "TEXT"), ("sal", "DECIMAL"), ("comm", "DECIMAL")),
               rows=(("JONES", "MANAGER", 2975, 200), ("JONES", "MANAGER", 2975, 300), ("JONES", "MANAGER", 2975, None)))
#: ``dup``: no primary key, two equal rows.
DUP = Table(name="dup", columns=(("k", "INT"),), rows=((1,), (1,)))
#: ``ids``: a field ``id``, so alias ``e_``'s ``id`` and alias ``e``'s row identity spell alike as ``alias__field``.
IDS = Table(name="ids", columns=(("id", "INT"), ("deptno", "INT")), rows=((1, 10), (2, 20)))


def extra_datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(name="bonus2", sql_table="bonus2", data_source=QUERY_DS, fields=[
            DatasetField(name="ename", datatype=DataType.STRING, primary_key=True),
            DatasetField(name="job", datatype=DataType.STRING, primary_key=True),
            DatasetField(name="sal", datatype=DataType.DECIMAL, primary_key=True),
            DatasetField(name="comm", datatype=DataType.DECIMAL, primary_key=True)],
            metrics=[DatasetMetric(name="bonus_count", expression="count(*)")]),
        SlayerDataset(name="dup", sql_table="dup", data_source=QUERY_DS,
                      fields=[DatasetField(name="k", datatype=DataType.INTEGER)],
                      metrics=[DatasetMetric(name="n", expression="count(*)")]),
        SlayerDataset(name="ids", sql_table="ids", data_source=QUERY_DS,
                      fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                              DatasetField(name="deptno", datatype=DataType.INTEGER)]),
    ]
