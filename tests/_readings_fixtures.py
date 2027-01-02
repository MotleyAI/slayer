"""The list model of ``lang/readings`` (two orders, ``orders.buyer``, Cy's tags NULL) on DuckDB: as an engine, as a
store on disk for MCP, REST, the CLI and the Python client, and behind the wire servers; and the checks of a reading."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests._list_fix_fixtures import LIST_DS, list_engine, named_edge_datasets
from tests._slayer_sql_fixtures import assert_rows, result_rows, run, seal_database
from tests._slayer_sql_surfaces import open_store

BACKEND = "duckdb"
READ_AS = "read_as"
#: ``.value`` off an element alias, and the statement with the reading made.
VALUE = "SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1"
VALUE_READ = "SELECT e AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1"
TAG_COUNTS = [("a", 1), ("b", 2)]
#: A plain aggregate over a to-many path, and its reading.
TO_MANY = "SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1"
TO_MANY_READ = "SELECT tier, AGG(SUM(orders.amount)) AS s FROM customers GROUP BY 1 ORDER BY 1"
BY_TIER = [("gold", 10.0), ("silver", 20.0)]
CALL = "SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1"
HEAD = "SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1 ORDER BY 1"
BY_BUYER = [("Ann", 3), ("Bob", 3)]
#: A reading, then a refusal that carries none.
STILL_REFUSED = "SELECT e.value AS t, no_such FROM customers CROSS JOIN UNNEST(tags) AS e"
#: The fix of ``.value`` off the alias ``e``.
READ_E = "read e"


def reading_datasets() -> list[SlayerDataset]:
    return named_edge_datasets("buyer")


@contextlib.asynccontextmanager
async def reading_engine(base: Path, *, datasets: Sequence[SlayerDataset] | None = None,
                         ) -> AsyncGenerator[SlayerQueryEngine]:
    """The list model; its store is the one ``tests._slayer_sql_surfaces.open_store(base)`` opens."""
    async with list_engine(base, datasets=list(datasets) if datasets is not None else reading_datasets(),
                           statements=()) as engine:
        yield engine


def reading_fixture(name: str = "model") -> Any:
    """Module fixture ``name``: the list model's engine."""

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name=name)
    async def built(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        async with reading_engine(tmp_path_factory.mktemp(name)) as engine:
            yield engine

    return built


async def reading_store(base: Path) -> Path:
    """The list model written under ``base``, for ``open_store(base)`` and the doors of ``tests._slayer_sql_doors``."""
    async with reading_engine(base):
        pass
    return base


def wire_fixture() -> Any:
    """Module fixture ``servers``: both wire servers over the list model (database ``LIST_DS``)."""

    @pytest.fixture(scope="module", name="servers")
    def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
        base = tmp_path_factory.mktemp("reading_wire")

        async def build() -> FacadeStore:
            storage = open_store(await reading_store(base))
            datasource = await storage.get_datasource(LIST_DS)
            assert datasource is not None
            return FacadeStore(storage=storage, datasource=datasource)

        with serve(asyncio.run(build())) as running:
            yield running

    return servers


# --------------------------------------------------------------------------- #
# Running and checking
# --------------------------------------------------------------------------- #
async def forgiving(engine: SlayerQueryEngine, text: str, **kwargs: Any) -> SlayerResponse:
    """``text`` through ``execute_slayer_sql`` with ``forgiving`` on."""
    return await run(engine, text, forgiving=True, **kwargs)


def readings(warnings: Any) -> list[tuple[str, str]]:
    """``(written, read_as)`` of each ``read_as`` warning, model or dict, in order."""
    out = []
    for warning in warnings or []:
        payload = warning if isinstance(warning, dict) else warning.model_dump(mode="json")
        if payload.get("kind") == READ_AS:
            out.append((payload["written"], payload["read_as"]))
    return out


def others(response: SlayerResponse) -> list[dict[str, Any]]:
    """Every warning of ``response`` that is no reading."""
    return [w.model_dump(mode="json") for w in response.warnings if w.kind != READ_AS]


async def assert_read(engine: SlayerQueryEngine, text: str, rows: Sequence[Sequence[Any]], *,
                      pairs: Sequence[tuple[str, str]] | None = None, count: int | None = None,
                      ordered: bool = True) -> SlayerResponse:
    """``text`` runs forgivingly to ``rows``; its readings are ``pairs`` (any order), or ``count`` of them."""
    response = await forgiving(engine, text)
    assert_rows(response, rows, backend=BACKEND, ordered=ordered)
    made = readings(response.warnings)
    if pairs is not None:
        assert sorted(made) == sorted(pairs), made
    if count is not None:
        assert len(made) == count, made
    return response


async def assert_same_as(engine: SlayerQueryEngine, response: SlayerResponse, read: str) -> None:
    """``response`` answers as statement ``read``, run without ``forgiving``, does: columns, rows and the warnings
    that are no reading."""
    strict = await run(engine, read)
    assert response.columns == strict.columns
    assert result_rows(response) == result_rows(strict)
    assert others(response) == others(strict)


async def failure(engine: SlayerQueryEngine, text: str, *, lenient: bool, **kwargs: Any) -> BaseException:
    """What ``text`` fails with, no database read."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(Exception) as raised:  # noqa: PT011 — the class is compared by the caller
            await run(engine, text, **({"forgiving": True} if lenient else {}), **kwargs)
    return raised.value


async def assert_fails_alike(engine: SlayerQueryEngine, text: str, **kwargs: Any) -> BaseException:
    """``text`` fails with ``forgiving`` as it does without: the same class and text. Returns the error."""
    strict = await failure(engine, text, lenient=False, **kwargs)
    lenient = await failure(engine, text, lenient=True, **kwargs)
    assert type(lenient) is type(strict), (lenient, strict)
    assert str(lenient) == str(strict)
    return strict
