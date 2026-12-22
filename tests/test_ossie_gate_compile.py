"""Spec: compatibility/ossie-compliance › every wide-table case and the mixed-case query compile on every Tier-1 dialect.

A dry run per dialect, scope-validated (``conftest``): a qualifier the database would fold differently from the relation
it names fails here, without a server.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
import pytest_asyncio
import sqlglot
from sqlglot import exp

from slayer.core.errors import OssieQueryError
from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._checked_setup import checked_setup
from tests._dev2217_fixtures import STRICT
from tests._dev2243_fixtures import store_document
from tests._ossie_gate import TIER1_DIALECTS, cell_marks, sqlglot_name
from tests._ossie_gate_fixtures import (
    MIXED_CASE_DS, ODD_NAMES_DS, ODD_NAMES_MODEL, WIDE_TABLE_DS, Placement, mixed_case_datasets, placed_model,
)
from tests._module_engines import MODULE_LOOP
from tests._ossie_gate_suite import (
    MIXED_CASE_QUERY, ODD_NAMES_COLUMNS, ODD_NAMES_QUERY, ROOTED_QUERY, WideCase, cases, compile_state,
)

#: The datasource type each Tier-1 engine is configured as.
DS_TYPE = {"tsql": "mssql"}
#: Where each Tier-1 engine's datasource points; Presto names a catalog and schema, Oracle a service, Spark a schema,
#: not a database.
DS_PLACE = {"presto": {"catalog": "memory", "schema_name": "gate", "username": "u"},
            "redshift": {"database": "d", "username": "u", "password": "p"},
            "oracle": {"username": "u", "password": "p", "service_name": "s"},
            "spark": {"schema_name": "gate", "username": "u"}}


def _datasource(name: str, engine: str) -> DatasourceConfig:
    return DatasourceConfig.model_validate({"name": name, "type": DS_TYPE.get(engine, engine), "host": "h",
                                            **DS_PLACE.get(engine, {"database": "d"})})


async def _engine(engine: str, base: Path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(base))
    for name in (WIDE_TABLE_DS, MIXED_CASE_DS):
        await storage.save_datasource(_datasource(name, engine))
    for dataset in mixed_case_datasets():
        await storage.save_dataset(dataset, _validate=False)
    return SlayerQueryEngine(storage=storage)


async def _odd_names_engine(engine: str, base: Path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(base))
    await storage.save_datasource(_datasource(ODD_NAMES_DS, engine))
    await store_document(storage, ODD_NAMES_MODEL, data_source=ODD_NAMES_DS)
    return SlayerQueryEngine(storage=storage)


async def _wide_table(root: Path) -> dict[str, dict[str, SlayerQueryEngine]]:
    models = {case.model: case.model_path for case in cases()}
    out: dict[str, dict[str, SlayerQueryEngine]] = {}
    for engine in TIER1_DIALECTS:
        out[engine] = {}
        for model, path in models.items():
            base = root / engine / model
            storage = YAMLStorage(base_dir=str(base))
            await storage.save_datasource(_datasource(WIDE_TABLE_DS, engine))
            await store_document(storage, placed_model(path.read_text(encoding="utf-8"),
                                                       Placement(engine=engine, token="t")),
                                 data_source=WIDE_TABLE_DS)
            out[engine][model] = SlayerQueryEngine(storage=storage)
    return out


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def wide_table(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[dict[str, dict[str, SlayerQueryEngine]]]:
    """Engine → model → a dry-run engine over the model the cases load; read-only, one per module."""
    with checked_setup():
        out = await _wide_table(tmp_path_factory.mktemp("wide_table"))
    yield out


async def _outcome(engine: SlayerQueryEngine, case: WideCase) -> str:
    try:
        await engine.execute(case.query, conformance=STRICT, result_binding=case.binding, dry_run=True)
    except OssieQueryError as error:
        return error.code
    return "sql"


@MODULE_LOOP
@pytest.mark.parametrize("case", [pytest.param(c, id=c.name, marks=cell_marks(compile_state(c.name), "compile"))
                                  for c in cases()])
async def test_every_wide_table_case_compiles_alike_on_every_dialect(
        wide_table: dict[str, dict[str, SlayerQueryEngine]], case: WideCase) -> None:
    outcomes = {engine: await _outcome(wide_table[engine][case.model], case) for engine in TIER1_DIALECTS}
    assert set(outcomes.values()) == {case.error or "sql"}, outcomes


def _column_references(sql: str, *, engine: str, name: str) -> list[exp.Column]:
    return [c for c in sqlglot.parse_one(sql, dialect=sqlglot_name(engine)).find_all(exp.Column)
            if c.name == name]


@pytest.mark.parametrize("query", [MIXED_CASE_QUERY, ROOTED_QUERY], ids=["through a relationship", "on its root"])
@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_a_mixed_case_column_is_quoted_wherever_it_is_read(tmp_path: Path, engine: str, query: dict) -> None:
    """As a dimension, in a filter and as a metric's input, the live column ``"externalId"`` is read quoted."""
    sql = (await (await _engine(engine, tmp_path)).execute(query, dry_run=True)).sql
    assert sql is not None
    references = _column_references(sql, engine=engine, name="externalId")
    assert references, sql
    assert all(c.this.quoted for c in references), sql


@pytest.mark.parametrize("engine", TIER1_DIALECTS)
async def test_names_that_are_not_identifiers_compile_on_every_dialect(tmp_path: Path, engine: str) -> None:
    """The keys are the references; each non-regular source column is read quoted."""
    odd = await _odd_names_engine(engine, tmp_path)
    try:
        response = await odd.execute(ODD_NAMES_QUERY, dry_run=True)
    finally:
        await odd.aclose()
    assert list(response.columns) == ODD_NAMES_COLUMNS
    assert response.sql is not None
    for column in ("Order Total", "1st", "Select"):
        references = _column_references(response.sql, engine=engine, name=column)
        assert references, (column, response.sql)
        assert all(c.this.quoted for c in references), response.sql
