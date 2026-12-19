"""A name starting with ``__slayer_`` is a name like any other: it loads, is authored on every surface and is read.

Spec: queries/identifier-case › Any non-empty string is a name; queries/expression-grammar › Identifiers and quoted
identifiers. Data: ``tests/_dev2699_fixtures.py``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import dataset, document_text, field, metric, relationship
from tests._dev2699_fixtures import BACKENDS, DS, document_engine_over, values
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import messages, payloads, recorded

P = "__slayer_"


def _document(prefix: str) -> str:
    """Datasets ``orders`` and ``customers``, every name of which starts with ``prefix``."""
    def n(name: str) -> str:
        return prefix + name

    return document_text(name="sales", datasets=[
        dataset(n("orders"), source="orders", primary_key=["order_id"],
                fields=[field("order_id"), field("customer_id"), field(n("amount"), "amount", datatype="Float")],
                metrics=[metric(n("total"), f"SUM({n('amount')})")]),
        dataset(n("customers"), source="customers", primary_key=["customer_id"],
                fields=[field("customer_id"), field(n("name"), "region")]),
    ], relationships=[relationship(n("customer"), src=n("orders"), to=n("customers"),
                                   from_columns=["customer_id"], to_columns=["customer_id"])])


def _query(prefix: str) -> dict[str, Any]:
    def n(name: str) -> str:
        return prefix + name

    return {"name": n("q"), "dimensions": [f"{n('orders')}.{n('customer')}.{n('name')}"],
            "metrics": [{"metric": f"sum({n('orders')}.{n('amount')})", "alias": n("sum")},
                        f"{n('orders')}.{n('total')}"],
            "filters": [f'"{n("orders")}"."{n("amount")}" > 0']}


def _prefixed(key: str) -> str:
    return ".".join(P + part for part in key.split("."))


@pytest.mark.parametrize("backend", BACKENDS)
async def test_every_name_kind_may_start_with_the_internal_prefix(backend: str) -> None:
    """Spec scenario: Every name kind may start with the internal prefix."""
    async with document_engine_over(backend, (_document(""),)) as eng:
        reference = await eng.execute(_query(""))
    with recorded() as record:
        async with document_engine_over(backend, (_document(P),)) as eng:
            loaded, errors = await eng.storage.load_datasets(data_source=DS)
            response = await eng.execute(_query(P))
    assert errors == []
    assert sorted(d.name for d in loaded) == [f"{P}customers", f"{P}orders"]
    assert [p.human_message() for p in payloads(record)] == []
    assert response.columns == [_prefixed(c) for c in reference.columns]
    assert values(response) == values(reference)
    assert values(reference) == [("EAST", 350.0, 350.0), ("WEST", 300.0, 300.0)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_identifier_starting_with_the_internal_prefix(backend: str) -> None:
    """Spec scenario (queries/expression-grammar): An identifier starting with the internal prefix."""
    text = document_text(name="sales", datasets=[dataset("orders", primary_key=["order_id"], fields=[
        field("order_id"), field(f"{P}x", "amount", datatype="Float")])])
    async with document_engine_over(backend, (text,)) as eng:
        response = await eng.execute({"population": "orders", "metrics": [
            {"metric": f"sum({P}x)", "alias": "bare"}, {"metric": f'sum("{P}x")', "alias": "quoted"}]})
    assert values(response) == [(650.0, 650.0)]


# --------------------------------------------------------------------------- #
# Every authoring surface accepts the internal prefix
# --------------------------------------------------------------------------- #
PLAIN = document_text(name="sales", datasets=[
    dataset("orders", primary_key=["order_id"],
            fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float")]),
    dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")]),
])


def _name_warnings(record: list[Any]) -> list[str]:
    return [m for m in messages(record) if P in m]


async def test_a_storage_save_authors_every_kind() -> None:
    with recorded() as record:
        async with document_engine_over("duckdb", (PLAIN,)) as eng:
            await eng.storage.save_dataset(SlayerDataset(
                name=f"{P}ds", source="orders", data_source=DS, primary_key=["order_id"],
                fields=[DatasetField(name="order_id"), DatasetField(name="customer_id"),
                        DatasetField(name=f"{P}f", expression="amount", datatype=DataType.FLOAT)],
                metrics=[DatasetMetric(name=f"{P}m", expression=f"sum({P}f)")],
                relationships=[DatasetRelationship(name=f"{P}r", to="customers", from_columns=["customer_id"],
                                                   to_columns=["customer_id"])]))
            stored = await eng.storage.get_dataset(f"{P}ds", data_source=DS)
            response = await eng.execute({"metrics": [{"metric": f"{P}ds.{P}m", "alias": "m"}],
                                          "dimensions": [f"{P}ds.{P}r.region"]})
    assert stored is not None
    assert ([f.name for f in stored.fields][-1], [m.name for m in stored.metrics],
            [r.name for r in stored.relationships]) == (f"{P}f", [f"{P}m"], [f"{P}r"])
    assert values(response) == [("EAST", 350.0), ("WEST", 300.0)]
    assert _name_warnings(record) == []


async def test_the_dataset_tools_author_every_kind() -> None:
    with recorded() as record:
        async with document_engine_over("duckdb", (PLAIN,)) as eng:
            created = await mcp_text(eng.storage, "create_dataset", name=f"{P}ds", data_source=DS, source="orders",
                                     primary_key=["order_id"], fields=[{"name": "order_id"}, {"name": "customer_id"}])
            edited = await mcp_text(
                eng.storage, "edit_dataset", dataset_name=f"{P}ds", data_source=DS,
                fields=[{"name": f"{P}f", "expression": "amount", "datatype": "Float"}],
                metrics=[{"name": f"{P}m", "expression": f"sum({P}f)"}],
                relationships=[{"name": f"{P}r", "to": "customers", "from_columns": ["customer_id"],
                                "to_columns": ["customer_id"]}])
            stored = await eng.storage.get_dataset(f"{P}ds", data_source=DS)
    assert stored is not None, (created, edited)
    assert f"{P}f" in {f.name for f in stored.fields}, edited
    assert [m.name for m in stored.metrics] == [f"{P}m"], edited
    assert [r.name for r in stored.relationships] == [f"{P}r"], edited
    assert _name_warnings(record) == []


async def test_the_rest_api_authors_every_kind() -> None:
    body = {"name": f"{P}ds", "data_source": DS, "source": "orders", "primary_key": ["order_id"],
            "fields": [{"name": "order_id"}, {"name": "customer_id"},
                       {"name": f"{P}f", "expression": "amount", "datatype": "Float"}],
            "metrics": [{"name": f"{P}m", "expression": f"sum({P}f)"}],
            "relationships": [{"name": f"{P}r", "to": "customers", "from_columns": ["customer_id"],
                               "to_columns": ["customer_id"]}]}
    async with document_engine_over("duckdb", (PLAIN,)) as eng:
        with TestClient(create_app(storage=eng.storage)) as client:
            saved = client.post("/datasets", json=body)
            assert saved.status_code == 200, saved.text
            answer = client.post("/query", json={"metrics": [{"metric": f"{P}ds.{P}m", "alias": f"{P}n"}]})
    assert answer.status_code == 200, answer.text
    assert answer.json()["data"] == [{f"{P}n": 650.0}]
    assert not [w for w in answer.json().get("warnings") or [] if P in str(w)]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_slayer_sql_statement_authors_every_kind(backend: str) -> None:
    async with document_engine_over(backend, (PLAIN,)) as eng:
        response = await eng.execute_slayer_sql(
            f'WITH EXTEND orders (METRIC "{P}m" AS sum(amount), '
            f'RELATIONSHIP "{P}r" TO customers ON (customer_id) = (customer_id)) '
            f'SELECT orders."{P}r".region AS "{P}region", AGG(orders."{P}m") AS "{P}n" FROM orders GROUP BY 1')
    assert response.columns == [f"{P}region", f"{P}n"]
    assert values(response) == [("EAST", 350.0), ("WEST", 300.0)]
    assert not [w for w in response.warnings or [] if P in str(w)]


async def test_ingestion_authors_a_table_and_a_column(tmp_path: Path) -> None:
    db = tmp_path / "ingest.db"
    with transaction(str(db)) as con:
        con.execute(f'CREATE TABLE "{P}t" (id INTEGER PRIMARY KEY, "{P}c" TEXT)')
        con.execute(f"INSERT INTO \"{P}t\" VALUES (1, 'a'), (2, 'b')")
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    with recorded() as record:
        async with owned_query_engine(storage=storage, datasources=[
                DatasourceConfig(name="ing", type="sqlite", database=str(db))]) as eng:
            reply = await mcp_text(storage, "ingest_datasource", datasource_name="ing")
            ingested = await storage.get_dataset(f"{P}t", data_source="ing")
            assert ingested is not None, reply
            response = await eng.execute({"population": f"{P}t", "dimensions": [f'"{P}t"."{P}c"']})
    assert f"{P}c" in {f.name for f in ingested.fields}, reply
    assert values(response) == [("a",), ("b",)]
    assert "Skipped" not in reply, reply
    assert _name_warnings(record) == []


def test_the_engine_saves_a_dataset_of_the_prefix(tmp_path: Path) -> None:
    """Saving through the engine runs the save-time checks too."""
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    engine = SlayerQueryEngine(storage=storage)
    engine.run_sync(storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=":memory:")))
    engine.run_sync(engine.save_dataset(SlayerDataset(
        name=f"{P}ds", source="t", data_source=DS, fields=[DatasetField(name=f"{P}f", datatype=DataType.STRING)])))
    stored = engine.run_sync(storage.get_dataset(f"{P}ds", data_source=DS))
    assert stored is not None
    assert [f.name for f in stored.fields] == [f"{P}f"]
