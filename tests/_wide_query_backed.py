"""A wide SQL-source dataset and a query-backed dataset over it, at a chosen width, for compile-cost counts."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any

import duckdb

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._engine_helpers import seeded_exec_engine

DS = "test"
SRC = "wide_src"
QB = "wide_qb"
#: A second query-backed dataset, over ``QB``.
QB2 = "wide_qb2"
PEER = "wide_peer"
VARIABLES = {"as_of": "2025-06-30"}


def _plain(width: int) -> list[str]:
    return [f"c{i}" for i in range(width)]


def _windowed(width: int) -> list[str]:
    return [f"run{i}" for i in range(max(1, width // 4))]


def field_names(width: int) -> list[str]:
    """Every field of the source dataset at ``width`` (list field excluded)."""
    return ["id", "grp", "seen", *_plain(width), *_windowed(width), "total"]


def source_dataset(width: int) -> SlayerDataset:
    """``width`` plain fields, a quarter as many windowed ones, a derived field reading two others, a list field;
    its source is a query binding ``{as_of}``."""
    columns = ", ".join(["id", "grp", "seen", "tags", *_plain(width)])
    plain = [DatasetField(name=n, datatype=DataType.FLOAT) for n in _plain(width)]
    windowed = [
        DatasetField(name=n, datatype=DataType.FLOAT,
                     expression=f"sum(c{i}) OVER (PARTITION BY grp ORDER BY seen)")
        for i, n in enumerate(_windowed(width))
    ]
    return SlayerDataset(
        name=SRC, data_source=DS, primary_key=["id"], default_time_dimension="seen",
        source=f"SELECT {columns} FROM wide_t WHERE seen <= CAST('{{as_of}}' AS DATE)",
        query_variables=dict(VARIABLES),
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="grp", datatype=DataType.STRING),
            DatasetField(name="seen", datatype=DataType.DATE),
            DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING),
            *plain, *windowed,
            DatasetField(name="total", datatype=DataType.FLOAT, expression="c0 + c1"),
        ],
    )


def query_backed(width: int, *, name: str = QB, over: str = SRC) -> SlayerDataset:
    """Every field of ``over`` as a dimension."""
    return SlayerDataset(name=name, data_source=DS, source_queries=[SlayerQuery.model_validate({
        "population": over, "dimensions": [f"{over}.{n}" for n in field_names(width)],
    })])


def peer_dataset() -> SlayerDataset:
    """A table-backed dataset unrelated to the rest."""
    return SlayerDataset(name=PEER, source="wide_peer_t", data_source=DS, primary_key=["id"],
                         fields=[DatasetField(name="id", datatype=DataType.INTEGER)])


def datasets(width: int) -> list[SlayerDataset]:
    return [source_dataset(width), query_backed(width), query_backed(width, name=QB2, over=QB), peer_dataset()]


def all_fields(dataset: str, *, width: int) -> SlayerQuery:
    """``dataset`` with every field as a dimension."""
    return SlayerQuery.model_validate({
        "population": dataset, "dimensions": [f"{dataset}.{n}" for n in field_names(width)],
    })


def _seed(db_path: str, *, width: int) -> None:
    columns = ", ".join(f"{n} DOUBLE" for n in _plain(width))
    with duckdb.connect(db_path) as con:
        con.execute(f"CREATE TABLE wide_t (id INTEGER, grp VARCHAR, seen DATE, tags VARCHAR[], {columns})")
        con.execute("CREATE TABLE wide_peer_t (id INTEGER)")


@contextlib.asynccontextmanager
async def wide_engine(width: int, *, extra: tuple[SlayerDataset, ...] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    """A DuckDB engine over the store at ``width`` (plus ``extra``)."""
    def seed(db_path: str) -> None:
        _seed(db_path, width=width)

    async with seeded_exec_engine(dialect="duckdb", seed=seed, datasets=[*datasets(width), *extra],
                                  datasource=DS) as (engine, _):
        yield engine


async def compile_query(engine: SlayerQueryEngine, query: SlayerQuery, **kwargs: Any) -> SlayerResponse:
    """A dry run of ``query`` under the store's ``as_of``."""
    return await engine.execute(query, dry_run=True, variables=dict(VARIABLES), **kwargs)
