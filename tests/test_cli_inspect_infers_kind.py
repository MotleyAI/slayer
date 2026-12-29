"""``slayer inspect`` without ``--type`` reads the kind from its reference.

Spec: cli/commands › slayer inspect infers the kind its reference names.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from mcp.client import Client
from pydantic import ValidationError

from slayer.api.server import InspectRequest
from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.models import (
    Aggregation,
    DatasetField,
    DatasetMetric,
    DatasetRelationship,
    DatasourceConfig,
    SlayerDataset,
)
from slayer.mcp.server import create_mcp_server
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._dev2474_fixtures import SHOP_ONTOLOGY, edited, empty_store, order_mapping, shop_model_text
from tests._learnings_fixtures import KPIS

FORMATS = ["markdown", "json"]
#: Document ``sales`` holding dataset ``sales``: ``shop.sales`` is both.
SALES = """\
version: 0.3.0.dev0
name: sales
datasets:
  - name: sales
    source: orders
    primary_key: [id]
    fields:
      - name: id
        expression: {sql: id}
        datatype: Integer
"""


def _dataset(name: str, *fields: tuple[str, DataType], **extra: object) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": name, "source": name, "data_source": "shop", "primary_key": ["id"],
        "fields": [DatasetField(name="id", datatype=DataType.INTEGER),
                   *(DatasetField(name=n, datatype=t) for n, t in fields)],
        **extra,
    })


async def _seed_shop(base: Path) -> str:
    """Datasources ``shop`` and ``demo``; datasets ``orders`` → ``customers``, ``refunds`` (a second ``amount``) and
    ``demo``; documents ``kpis`` and ``sales``; memory ``notes``."""
    base.mkdir(parents=True, exist_ok=True)
    db = base / "shop.db"
    with transaction(db) as con:
        con.executescript(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount REAL, status TEXT);"
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT);"
            "CREATE TABLE refunds (id INTEGER PRIMARY KEY, amount REAL);"
            "CREATE TABLE demo (id INTEGER PRIMARY KEY);"
            "INSERT INTO orders VALUES (1, 1, 10.0, 'paid'), (2, 1, 5.0, 'open');"
            "INSERT INTO customers VALUES (1, 'EU');"
        )
    storage = YAMLStorage(base_dir=str(base / "store"))
    for name in ("shop", "demo"):
        await storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=str(db)))
    await storage.save_dataset(_dataset(
        "orders", ("customer_id", DataType.INTEGER), ("amount", DataType.FLOAT), ("status", DataType.STRING),
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)")],
        aggregations=[Aggregation(name="p90", expression="MAX({col})")],
        relationships=[DatasetRelationship.model_validate({
            "to": "customers", "from_columns": ["customer_id"], "to_columns": ["id"], "cardinality": "many_to_one"})],
    ))
    await storage.save_dataset(_dataset("customers", ("region", DataType.STRING)))
    await storage.save_dataset(_dataset("refunds", ("amount", DataType.FLOAT)))
    await storage.save_dataset(_dataset("demo"))
    await storage.save_semantic_model_text(data_source="shop", name="kpis", text=KPIS)
    await storage.save_semantic_model_text(data_source="shop", name="sales", text=SALES)
    await storage.save_memory(learning="Notes body.", entities=[], id="notes")
    return storage.base_dir


async def _seed_documents(base: Path) -> str:
    """Datasource ``docs`` holding semantic model ``shop_model``, ontology ``commerce`` and mapping ``shop_mapping``."""
    storage = await empty_store("yaml", base, "docs")
    await storage.save_ontology_text(name="commerce", text=edited(SHOP_ONTOLOGY, lambda d: d.update(name="commerce")))
    await storage.save_semantic_model_text(data_source="docs", name="shop_model", text=shop_model_text())
    await storage.save_ontology_mapping_text(data_source="docs", name="shop_mapping",
                                             text=order_mapping(ontology="commerce", semantic_model="shop_model"))
    return str(base / "store")


async def _seed_twins(base: Path) -> str:
    """Datasources ``docs`` and ``more``, each holding semantic model ``shop_model`` and mapping ``shop_mapping``."""
    storage = await empty_store("yaml", base, "docs", "more")
    await storage.save_ontology_text(name="commerce", text=edited(SHOP_ONTOLOGY, lambda d: d.update(name="commerce")))
    for ds in ("docs", "more"):
        await storage.save_semantic_model_text(data_source=ds, name="shop_model", text=shop_model_text())
        await storage.save_ontology_mapping_text(data_source=ds, name="shop_mapping",
                                                 text=order_mapping(ontology="commerce", semantic_model="shop_model"))
    return str(base / "store")


@pytest.fixture(scope="module")
def shop(tmp_path_factory: pytest.TempPathFactory) -> str:
    return run_sync(_seed_shop(tmp_path_factory.mktemp("inspect_shop")))


@pytest.fixture(scope="module")
def documents(tmp_path_factory: pytest.TempPathFactory) -> str:
    return run_sync(_seed_documents(tmp_path_factory.mktemp("inspect_docs")))


@pytest.fixture(scope="module")
def twins(tmp_path_factory: pytest.TempPathFactory) -> str:
    return run_sync(_seed_twins(tmp_path_factory.mktemp("inspect_twins")))


def inspect(store: str, *args: str) -> CliResult:
    return run_cli_in_process(["inspect", *args, "--storage", store])


def assert_as_typed(store: str, references: list[str], *, kind: str, fmt: str) -> CliResult:
    """Without ``--type``, ``references`` print exactly what ``--type kind`` prints; that result."""
    typed = inspect(store, *references, "--type", kind, "--format", fmt)
    inferred = inspect(store, *references, "--format", fmt)
    assert typed.returncode == 0, typed.stderr
    assert (inferred.returncode, inferred.stdout, inferred.stderr) == (typed.returncode, typed.stdout, typed.stderr)
    return typed


def assert_kind(result: CliResult, kind: str, *, fmt: str) -> None:
    """A JSON result is an entity of ``kind``, not an error text."""
    if fmt == "json":
        payload = json.loads(result.stdout)
        for entity in payload if isinstance(payload, list) else [payload]:
            assert entity["entity_type"] == kind, result.stdout


def refused(result: CliResult) -> str:
    """The one stderr line of a refused inspect, which names ``--type``."""
    assert result.returncode == 1, (result.stdout, result.stderr)
    assert result.stdout == ""
    lines = result.stderr.strip().splitlines()
    assert len(lines) == 1, result.stderr
    assert "--type" in lines[0]
    return lines[0]


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize(("reference", "kind"), [
    ("orders", "dataset"),
    ("orders.amount", "field"),
    ("shop.orders.revenue", "metric"),
    ("orders.p90", "aggregation"),
])
def test_a_dataset_field_metric_and_aggregation(shop: str, reference: str, kind: str, fmt: str) -> None:
    assert_kind(assert_as_typed(shop, [reference], kind=kind, fmt=fmt), kind, fmt=fmt)


@pytest.mark.parametrize("fmt", FORMATS)
def test_a_datasource(shop: str, fmt: str) -> None:
    assert_kind(assert_as_typed(shop, ["shop"], kind="datasource", fmt=fmt), "datasource", fmt=fmt)


@pytest.mark.parametrize("fmt", FORMATS)
def test_a_relationship_path(shop: str, fmt: str) -> None:
    result = assert_as_typed(shop, ["orders.customers.region"], kind="field", fmt=fmt)
    if fmt == "json":
        assert json.loads(result.stdout)["canonical_id"] == "shop.customers.region"


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize(("reference", "kind"), [
    ("help:intro", "help"),
    ("memory:help.intro", "help"),
    ("memory:help.no_such_topic", "memory"),
    ("memory:notes", "memory"),
])
def test_help_and_memory_prefixes(shop: str, reference: str, kind: str, fmt: str) -> None:
    assert_as_typed(shop, [reference], kind=kind, fmt=fmt)


@pytest.mark.parametrize("fmt", FORMATS)
def test_a_missing_memory(shop: str, fmt: str) -> None:
    result = assert_as_typed(shop, ["memory:no_such_memory"], kind="memory", fmt=fmt)
    assert "no_such_memory" in result.stdout


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize(("store", "reference", "kind"), [
    ("shop", "kpis", "semantic_model"),
    ("documents", "shop_model", "semantic_model"),
    ("documents", "commerce", "ontology"),
    ("documents", "shop_mapping", "ontology_mapping"),
    ("documents", "docs.shop_mapping", "ontology_mapping"),
])
def test_a_semantic_model_an_ontology_and_an_ontology_mapping(
    request: pytest.FixtureRequest, store: str, reference: str, kind: str, fmt: str,
) -> None:
    result = assert_as_typed(request.getfixturevalue(store), [reference], kind=kind, fmt=fmt)
    if kind == "semantic_model":
        assert_kind(result, kind, fmt=fmt)


@pytest.mark.parametrize("fmt", FORMATS)
def test_the_resolvers_precedence(shop: str, fmt: str) -> None:
    result = assert_as_typed(shop, ["demo"], kind="datasource", fmt=fmt)
    assert_kind(result, "datasource", fmt=fmt)
    [warning] = json.loads(inspect(shop, "demo", "--type", "datasource", "--format", "json").stdout)["warnings"]
    assert (result.stdout + result.stderr).count(warning) == 1


def test_two_kinds_find_the_reference(shop: str) -> None:
    line = refused(inspect(shop, "shop.sales"))
    assert "dataset" in line
    assert "semantic_model" in line


def test_an_ambiguous_bare_leaf(shop: str) -> None:
    resolver_message = inspect(shop, "amount", "--type", "field").stdout.strip()
    assert resolver_message
    assert resolver_message in refused(inspect(shop, "amount"))


def test_an_unknown_name(shop: str) -> None:
    assert "nothing_here" in refused(inspect(shop, "nothing_here"))


@pytest.mark.parametrize(("reference", "kind"), [
    ("shop_model", "semantic model"),
    ("shop_mapping", "mapping"),
])
def test_two_documents_of_one_kind(twins: str, reference: str, kind: str) -> None:
    line = refused(inspect(twins, reference))
    assert f"more than one {kind}" in line


def test_a_qualified_twin_document(twins: str) -> None:
    result = assert_as_typed(twins, ["more.shop_model"], kind="semantic_model", fmt="json")
    assert json.loads(result.stdout)["canonical_id"] == "more.shop_model"


@pytest.mark.parametrize("fmt", FORMATS)
def test_a_batch_of_one_kind(shop: str, fmt: str) -> None:
    assert_kind(assert_as_typed(shop, ["orders.amount", "orders.status"], kind="field", fmt=fmt), "field", fmt=fmt)


@pytest.mark.parametrize("fmt", FORMATS)
def test_a_batch_with_one_unknown_member(shop: str, fmt: str) -> None:
    result = assert_as_typed(shop, ["orders.amount", "orders.nothing_here"], kind="field", fmt=fmt)
    assert "nothing_here" in result.stdout


def test_a_batch_with_one_ambiguous_member(shop: str) -> None:
    result = inspect(shop, "orders", "shop.sales", "--format", "json")
    assert result.returncode == 0, result.stderr
    dataset, member = json.loads(result.stdout)
    assert dataset["entity_type"] == "dataset"
    assert member["reference"] == "shop.sales"
    for word in ("dataset", "semantic_model", "--type"):
        assert word in member["error"]


def test_a_batch_of_different_kinds(shop: str) -> None:
    line = refused(inspect(shop, "orders", "orders.amount"))
    for word in ("orders", "dataset", "orders.amount", "field"):
        assert word in line


def test_a_batch_whose_kinds_cannot_be_told(shop: str) -> None:
    line = refused(inspect(shop, "nothing_here", "nor_this"))
    assert "nothing_here" in line


@pytest.mark.parametrize("fmt", FORMATS)
def test_no_reference_lists_the_datasets(shop: str, fmt: str) -> None:
    typed = inspect(shop, "--type", "dataset", "--format", fmt)
    inferred = inspect(shop, "--format", fmt)
    assert typed.returncode == 0, typed.stderr
    assert (inferred.returncode, inferred.stdout, inferred.stderr) == (typed.returncode, typed.stdout, typed.stderr)


def test_an_explicit_type_wins(shop: str) -> None:
    typed = inspect(shop, "demo", "--type", "dataset", "--format", "json")
    inferred = inspect(shop, "demo", "--format", "json")
    assert (typed.returncode, inferred.returncode) == (0, 0), inferred.stderr
    typed_payload, inferred_payload = json.loads(typed.stdout), json.loads(inferred.stdout)
    assert (typed_payload["entity_type"], typed_payload["canonical_id"]) == ("dataset", "shop.demo")
    assert inferred_payload["entity_type"] == "datasource"


def test_rest_inspect_still_requires_the_kind() -> None:
    with pytest.raises(ValidationError, match="entity_type"):
        InspectRequest.model_validate({"reference": "orders"})


async def test_mcp_inspect_still_requires_the_kind(tmp_path: Path) -> None:
    server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
    try:
        async with Client(server, mode="legacy") as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert "entity_type" in tools["inspect"].input_schema["required"]
