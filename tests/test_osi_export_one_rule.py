"""Spec: importers/osi-export — one export rule for every dataset of every model, the datasource model included."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core import slayer_extension as ext
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import export_osi
from slayer.osi.exporter import exported_dataset as export_stored_dataset
from slayer.sql.ossie_dialects import source_digest
from slayer.sql.ossie_source import parse_source
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1737_fixtures import seed_backend
from tests._dev2243_fixtures import (
    DS, SALES, dataset, document_text, field, importer_module, make_storage, relationship, semantic_model_module,
    store_document,
)
from tests._dev2277_fixtures import SEED_TABLES
from tests._engine_helpers import owned_query_engine
from tests._osi_export_fixtures import customers
from tests._osi_export_helpers import dataset as exported_dataset
from tests._osi_export_helpers import export, field as exported_field, make_env, run_sql, save, stored, validate
from tests._stored_format_fixtures import slayer_entry, stored_dataset

SUPPORT = document_text(name="support", description="Returns.", datasets=[
    dataset("returns", primary_key=["return_id"], fields=[field("return_id"), field("customer_id"),
                                                          field("amount", datatype="Float")]),
])
STORES = SlayerDataset(
    name="stores", source="stores", data_source=DS,
    fields=[DatasetField(name="store_id", datatype=DataType.STRING),
            DatasetField(name="customer_id", datatype=DataType.STRING)], primary_key=['store_id'],
    relationships=[DatasetRelationship(name="stores_to_orders", to="orders", from_columns=["customer_id"],
                                       to_columns=["customer_id"],
                                       cardinality=RelationshipCardinality.MANY_TO_ONE)],
)
MANAGERS = SlayerDataset(
    name="managers", source="managers", data_source=DS,
    fields=[DatasetField(name="manager_id", datatype=DataType.STRING),
            DatasetField(name="name", datatype=DataType.STRING)], primary_key=['manager_id'],
)
ORDERS_DOC = document_text(name="sales", datasets=[
    dataset("orders", primary_key=["o_orderkey"], fields=[field("o_orderkey", datatype="Integer"), field("status"),
                                                          field("amount", datatype="Float")]),
])
STATUS_UP = {"nonportable_dialects": [{"dialect": "DUCKDB", "expression": "upper(status)"},
                          {"dialect": "SNOWFLAKE", "expression": "UPPER(status)"}]}


def facts_model(name: str) -> str:
    """The datasource model ``name`` declaring ``facts`` with Ossie keys SLayer's own shape cannot hold."""
    return document_text(name=name, datasets=[dataset(
        "facts", source="orders", unique_keys=[["o_custkey", "region"]],
        fields=[field("o_custkey", datatype="Integer"), field("region"),
                field("ordered_on", datatype="Date", dimension={"is_time": False}),
                {"name": "status_up", "expression": STATUS_UP, "datatype": "String"}])])


def seeded_config(base: Path) -> DatasourceConfig:
    base.mkdir(parents=True, exist_ok=True)
    db = base / "seed.duckdb"
    seed_backend("duckdb", str(db), SEED_TABLES)
    return DatasourceConfig(name=DS, type="duckdb", database=str(db))


@contextlib.asynccontextmanager
async def engine_over(base: Path, config: DatasourceConfig, *, documents: tuple[str, ...] = (),
                      datasets: tuple[SlayerDataset, ...] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over a fresh YAML store in ``base`` holding ``documents`` and datasource-model ``datasets``."""
    async with owned_query_engine(storage=make_storage("yaml", base), datasources=[config]) as engine:
        for text in documents:
            await store_document(engine.storage, text, data_source=config.name)
        for model in datasets:
            await engine.save_dataset(model.model_copy(update={"data_source": config.name}))
        yield engine


async def import_text(storage: StorageBackend, text: str, *, base: Path) -> None:
    path = base / "exported.osi.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    result = await importer_module().import_osi(storage=storage, path=path, data_source=DS)
    assert result.refused == [], result.refused


def assert_valid(doc: dict[str, Any]) -> None:
    validate(doc)
    assert semantic_model_module().ossie_validity_errors(doc) == []


# --------------------------------------------------------------------------- #
# SLAYER content that changes what core means
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("extensions", [True, False], ids=["extensions", "no-extensions"])
async def test_a_slayer_row_filter_exports_as_a_filtered_source(tmp_path: Path, extensions: bool) -> None:
    """Spec scenario: A SLayer row filter exports as a filtered source."""
    env = await make_env(tmp_path)
    await YAMLStorage(base_dir=str(env.store)).save_semantic_model_text(
        data_source=env.datasource, name="sales", text=ORDERS_DOC)
    orders = await stored(env, "orders")
    await save(env, orders.model_copy(update={"filters": ["status <> 'test'"]}))
    result = await export(env, extensions=extensions)
    assert_valid(result.document)
    source = exported_dataset(result.document, "orders")["source"]
    assert parse_source(source).is_query
    assert sorted(r[0] for r in run_sql(env, f"SELECT o_orderkey FROM ({source}) AS t")) == [1, 2, 3, 5]


async def test_a_rendered_source_keeps_its_source_kind(tmp_path: Path) -> None:
    env = await make_env(tmp_path)
    await YAMLStorage(base_dir=str(env.store)).save_semantic_model_text(
        data_source=env.datasource, name="sales", text=ORDERS_DOC)
    orders = await stored(env, "orders")
    await save(env, orders.model_copy(update={"filters": ["status <> 'test'"], "source_kind": "view"}))
    result = await export(env)
    payload = slayer_entry(exported_dataset(result.document, "orders"))
    assert payload is not None
    assert payload["source"]["source_kind"] == "view"


# --------------------------------------------------------------------------- #
# Stored Ossie keys
# --------------------------------------------------------------------------- #
async def test_stored_ossie_keys_export_as_stored(tmp_path: Path) -> None:
    """Spec scenario: Stored Ossie keys export as stored."""
    env = await make_env(tmp_path)
    storage = YAMLStorage(base_dir=str(env.store))
    await storage.create_semantic_model(data_source=env.datasource, content=facts_model(env.datasource))
    await save(env, customers())
    assert await storage.semantic_model_owner("customers", env.datasource) == env.datasource
    result = await export(env)
    assert_valid(result.document)
    facts = exported_dataset(result.document, "facts")
    assert facts["unique_keys"] == [["o_custkey", "region"]]
    ordered_on = exported_field(facts, "ordered_on")
    assert ordered_on is not None
    assert ordered_on["dimension"] == {"is_time": False}
    status_up = exported_field(facts, "status_up")
    assert status_up is not None
    assert status_up["expression"] == STATUS_UP


async def test_a_datasource_model_exports_its_datasets_as_stored(tmp_path: Path) -> None:
    config = seeded_config(tmp_path)
    async with engine_over(tmp_path, config, datasets=(STORES.model_copy(update={"relationships": []}),
                                                       MANAGERS)) as engine:
        first = await export_osi(engine=engine, datasource=DS, extensions=True)
        second = await export_osi(engine=engine, datasource=DS, extensions=True)
    assert first.text == second.text
    assert_valid(first.document)
    for name in ("managers", "stores"):
        kept = stored_dataset("yaml", tmp_path, name)
        exported = exported_dataset(first.document, name)
        assert {k: v for k, v in exported.items() if k != "nonportable_extensions"} == {
            k: v for k, v in kept.items() if k != "nonportable_extensions"}


# --------------------------------------------------------------------------- #
# Merge and re-import
# --------------------------------------------------------------------------- #
async def test_two_documents_and_a_datasource_model_dataset_merge(tmp_path: Path) -> None:
    """Spec scenario: Two documents and a standalone dataset merge."""
    config = seeded_config(tmp_path / "src")
    async with engine_over(tmp_path / "src", config, documents=(SALES, SUPPORT), datasets=(STORES,)) as engine:
        result = await export_osi(engine=engine, datasource=DS, extensions=True)
    doc = yaml.safe_load(result.text)
    assert_valid(doc)
    assert doc["name"] == DS
    assert [d["name"] for d in doc["datasets"]] == ["customers", "orders", "returns", "stores"]
    assert any(r["from"] == "stores" and r["to"] == "orders" for r in doc["relationships"])
    assert slayer_entry(doc) is not None
    storage = make_storage("yaml", tmp_path / "dst")
    await storage.save_datasource(config)
    await import_text(storage, result.text, base=tmp_path / "dst")
    assert sorted(await storage.list_semantic_models(DS)) == sorted([(DS, DS), (DS, "sales"), (DS, "support")])
    assert await storage.semantic_model_owner("orders", DS) == "sales"
    assert await storage.semantic_model_owner("returns", DS) == "support"
    assert await storage.semantic_model_owner("stores", DS) == DS
    restored = await storage.get_dataset("stores", data_source=DS)
    assert restored is not None
    assert [r.to for r in restored.relationships] == ["orders"]


async def test_a_subset_reports_a_crossing_relationship_it_leaves_out(tmp_path: Path) -> None:
    async with engine_over(tmp_path, seeded_config(tmp_path), documents=(SALES, SUPPORT), datasets=(STORES,)) as engine:
        result = await export_osi(engine=engine, datasource=DS, datasets=["stores"], extensions=True)
    assert any("stores_to_orders" in w.message and "not exported" in w.message for w in result.warnings), \
        [w.message for w in result.warnings]


async def test_the_merged_export_is_deterministic(tmp_path: Path) -> None:
    async with engine_over(tmp_path, seeded_config(tmp_path), documents=(SALES, SUPPORT), datasets=(STORES,)) as engine:
        first = await export_osi(engine=engine, datasource=DS, extensions=True)
        second = await export_osi(engine=engine, datasource=DS, extensions=True)
        assert await engine.storage.semantic_model_owner("stores", DS) == DS
    assert first.text == second.text


# --------------------------------------------------------------------------- #
# Subsets, inert datasets and stale entries
# --------------------------------------------------------------------------- #
INERT = dataset("__slayer_ab", source="customers", fields=[field("customer_id")])
ORDERS = dataset("orders", primary_key=["order_id"], fields=[field("order_id"), field("customer_id"),
                                                              field("amount", datatype="Float")])
CUSTOMERS = dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")])


def names(doc: dict[str, Any]) -> list[str]:
    return sorted(d["name"] for d in doc["datasets"])


async def test_a_subset_export_reimports_without_its_other_models(tmp_path: Path) -> None:
    config = seeded_config(tmp_path / "src")
    async with engine_over(tmp_path / "src", config, documents=(SALES, SUPPORT)) as engine:
        result = await export_osi(engine=engine, datasource=DS, datasets=["returns"], extensions=True)
    storage = make_storage("yaml", tmp_path / "dst")
    await storage.save_datasource(config)
    await import_text(storage, result.text, base=tmp_path / "dst")
    assert await storage.list_semantic_models(DS) == [(DS, "support")]


async def test_an_explicit_selection_of_every_runnable_dataset_is_a_subset(tmp_path: Path) -> None:
    text = document_text(datasets=[ORDERS, INERT])
    async with engine_over(tmp_path, seeded_config(tmp_path), documents=(text,)) as engine:
        full = await export_osi(engine=engine, datasource=DS)
        chosen = await export_osi(engine=engine, datasource=DS, datasets=["orders"])
    assert names(full.document) == ["__slayer_ab", "orders"]
    assert names(chosen.document) == ["orders"]


async def test_a_model_whose_datasets_all_load_inert_is_exported(tmp_path: Path) -> None:
    odd = document_text(name="odd", description="Odd names.", datasets=[INERT])
    async with engine_over(tmp_path, seeded_config(tmp_path), documents=(document_text(datasets=[ORDERS]),
                                                                        odd)) as engine:
        result = await export_osi(engine=engine, datasource=DS)
    assert_valid(result.document)
    assert names(result.document) == ["__slayer_ab", "orders"]
    payload = slayer_entry(result.document)
    assert payload is not None
    assert sorted(b["name"] for b in payload["documents"]) == ["odd", "sales"]


def test_cleaning_keeps_an_entry_its_entity_no_longer_matches() -> None:
    content = ext.FieldContent(hidden=True, sampled="s", sampled_values=["a"], distinct_count=1)
    stale = ext.encode(ext.FieldPayload(entity="status", field=content), ossie=["an earlier expression"])
    entity = {"name": "orders", "source": "orders", "fields": [
        {"name": "status", "expression": {"sql": "status"}, "nonportable_extensions": [stale]}]}
    assert export_stored_dataset(entity, reader="duckdb") == entity


@pytest.mark.parametrize("merged", [False, True], ids=["one-model", "merged"])
async def test_an_inert_datasets_access_tags_refuse_it_without_extensions(tmp_path: Path, merged: bool) -> None:
    tagged = ext.encode(ext.DatasetPayload(entity="__slayer_ab", source=ext.SourceStructure(), access_tags=["hr"]),
                        ossie=source_digest("customers", reader="duckdb"))
    text = document_text(datasets=[ORDERS, {**INERT, "nonportable_extensions": [tagged]}])
    async with engine_over(tmp_path, seeded_config(tmp_path), documents=(text,),
                           datasets=(STORES.model_copy(update={"relationships": []}),) if merged else ()) as engine:
        kept = await export_osi(engine=engine, datasource=DS, extensions=True)
        plain = await export_osi(engine=engine, datasource=DS, extensions=False)
    assert "__slayer_ab" in names(kept.document)
    assert "__slayer_ab" not in names(plain.document)
    assert any(w.category == "access" and "__slayer_ab" in w.message for w in plain.warnings), plain.warnings


async def test_a_dialect_only_model_metric_reading_a_left_out_dataset_is_reported(tmp_path: Path) -> None:
    ratio = {"name": "ratio", "expression": {"nonportable_dialects": [{
        "dialect": "DUCKDB", "expression": "SUM(orders.amount) / COUNT(DISTINCT customers.customer_id)"}]}}
    text = document_text(datasets=[ORDERS, CUSTOMERS], metrics=[ratio])
    async with engine_over(tmp_path, seeded_config(tmp_path), documents=(text,)) as engine:
        full = await export_osi(engine=engine, datasource=DS)
        subset = await export_osi(engine=engine, datasource=DS, datasets=["orders"])
    assert [m["name"] for m in full.document.get("metrics") or []] == ["ratio"]
    assert not subset.document.get("metrics")
    assert any("ratio" in w.message and "customers" in w.message for w in subset.warnings), subset.warnings


async def test_a_model_metric_naming_its_dataset_in_another_case_is_exported(tmp_path: Path) -> None:
    ratio = {"name": "ratio", "expression": {"sql": "SUM(ORDERS.amount) / COUNT(DISTINCT customers.customer_id)"}}
    text = document_text(datasets=[ORDERS, CUSTOMERS], metrics=[ratio])
    async with engine_over(tmp_path, seeded_config(tmp_path), documents=(text,), datasets=(STORES,)) as engine:
        result = await export_osi(engine=engine, datasource=DS)  # two models: a merged export
    assert [m["name"] for m in result.document.get("metrics") or []] == ["ratio"], result.warnings


# --------------------------------------------------------------------------- #
# The merged document's root and relationship names
# --------------------------------------------------------------------------- #
def linked(name: str, *, src: str, to: str, key: str) -> str:
    """Model ``name`` whose datasets ``src`` and ``to`` are joined by a relationship named ``link``."""
    tables = {"orders": ORDERS, "customers": CUSTOMERS,
              "returns": dataset("returns", primary_key=["return_id"], fields=[field("return_id"), field("store_id")],
                                 source="orders"),
              "stores": dataset("stores", primary_key=["store_id"], fields=[field("store_id")])}
    return document_text(name=name, datasets=[tables[src], tables[to]], relationships=[
        relationship("link", src=src, to=to, from_columns=[key], to_columns=[key])])


@pytest.mark.parametrize("extensions", [True, False], ids=["extensions", "no-extensions"])
async def test_two_models_hold_a_relationship_of_the_same_name(tmp_path: Path, extensions: bool) -> None:
    """Spec scenario: Two models hold a relationship of the same name."""
    config = seeded_config(tmp_path / "src")
    documents = (linked("sales", src="orders", to="customers", key="customer_id"),
                 linked("support", src="returns", to="stores", key="store_id"))
    async with engine_over(tmp_path / "src", config, documents=documents) as engine:
        result = await export_osi(engine=engine, datasource=DS, extensions=extensions)
    assert_valid(result.document)
    assert [r["name"] for r in result.document["relationships"]] == ["link", "link_2"]
    assert any("'link'" in w.message and "'link_2'" in w.message for w in result.warnings), result.warnings
    if not extensions:
        return
    storage = make_storage("yaml", tmp_path / "dst")
    await storage.save_datasource(config)
    await import_text(storage, result.text, base=tmp_path / "dst")
    for model in ("sales", "support"):
        found = await storage.semantic_model_document(model, data_source=DS)
        assert found is not None
        assert [r["name"] for r in found[1]["relationships"]] == ["link"], model
    returns = await storage.get_dataset("returns", data_source=DS)
    assert returns is not None
    assert [r.name for r in returns.relationships] == ["link"]


def test_a_renamed_relationships_slayer_entry_follows_its_name() -> None:
    declared = DatasetRelationship(name="link", to="stores", from_columns=["store_id"], to_columns=["store_id"],
                                   cardinality=RelationshipCardinality.ONE_TO_ONE)
    digest = ext.relationship_digest(from_dataset="returns", to="stores", from_columns=["store_id"],
                                     to_columns=["store_id"])
    entity = {"name": "link", "from": "returns", "to": "stores", "from_columns": ["store_id"],
              "to_columns": ["store_id"], "nonportable_extensions": [ext.encode(ext.RelationshipPayload(
                  entity="link", declarations=[ext.RelationshipDeclaration(dataset="returns", relationship=declared)]),
                  ossie=digest)]}
    renamed = ext.renamed_relationship(entity, name="link_2")
    payload = ext.decode(renamed["nonportable_extensions"][0]["data"])
    assert (renamed["name"], payload.entity) == ("link_2", "link_2")
    assert ext.matches(payload, ossie=digest)
    assert ext.renamed_relationship(renamed, name="link") == entity


_LINK = {"name": "link", "from": "returns", "to": "stores", "from_columns": ["store_id"], "to_columns": ["store_id"]}


@pytest.mark.parametrize("cardinality", ["ManyToOne", "OneToMany", "OneToOne", None])
def test_a_renamed_relationships_slayer_entry_follows_its_name_whatever_its_cardinality(
        cardinality: str | None) -> None:
    declared = DatasetRelationship(name="link", to="stores", from_columns=["store_id"], to_columns=["store_id"],
                                   join_type=JoinType.INNER)
    payload = ext.RelationshipPayload(entity="link", declarations=[
        ext.RelationshipDeclaration(dataset="returns", relationship=declared)])
    entity: dict[str, Any] = {**_LINK, **({"cardinality": cardinality} if cardinality else {})}
    entity["nonportable_extensions"] = [ext.encode(payload, ossie=ext.relationship_digest(
        from_dataset="returns", to="stores", from_columns=["store_id"], to_columns=["store_id"],
        cardinality=cardinality))]
    renamed = ext.renamed_relationship(entity, name="link_2")
    stamped = ext.decode(renamed["nonportable_extensions"][0]["data"])
    assert isinstance(stamped, ext.RelationshipPayload)
    assert stamped.entity == "link_2"
    assert ext.relationship_matches(stamped, relationship=renamed)


def test_a_renamed_relationships_version_3_slayer_entry_follows_its_name() -> None:
    declared = DatasetRelationship(name="link", to="stores", from_columns=["store_id"], to_columns=["store_id"],
                                   cardinality=RelationshipCardinality.ONE_TO_ONE)
    data: dict[str, Any] = {"version": 3, "kind": "relationship", "entity": "link", "declarations": [
        {"dataset": "returns", "relationship": declared.model_dump(mode="json", exclude_none=True)}]}
    data["fingerprint"] = ext.fingerprint(ext.decode(data), ossie=["returns", "stores", ["store_id"], ["store_id"]])
    entity = {**_LINK, "cardinality": "OneToOne", "nonportable_extensions": [{"vendor_name": "SLAYER", "data": data}]}
    renamed = ext.renamed_relationship(entity, name="link_2")
    stamped = ext.decode(renamed["nonportable_extensions"][0]["data"])
    assert isinstance(stamped, ext.RelationshipPayload)
    assert (stamped.entity, stamped.written_version) == ("link_2", ext.PAYLOAD_VERSION)
    assert ext.relationship_matches(stamped, relationship=renamed)


@pytest.mark.parametrize("join_type", [JoinType.LEFT, JoinType.INNER], ids=["plain", "slayer-entry"])
@pytest.mark.parametrize(("to", "cardinality"), [("orders", RelationshipCardinality.ONE_TO_MANY),
                                                 ("customers", RelationshipCardinality.ONE_TO_ONE)])
async def test_a_cross_model_relationship_keeps_its_cardinality_through_a_merged_export(
        tmp_path: Path, to: str, cardinality: RelationshipCardinality, join_type: JoinType) -> None:
    accounts = SlayerDataset(
        name="accounts", source="customers", data_source=DS,
        fields=[DatasetField(name="customer_id", datatype=DataType.STRING)], primary_key=['customer_id'],
        relationships=[DatasetRelationship(name="accounts_link", to=to, from_columns=["customer_id"],
                                           to_columns=["customer_id"], cardinality=cardinality, join_type=join_type)])
    config = seeded_config(tmp_path / "src")
    async with engine_over(tmp_path / "src", config, documents=(document_text(datasets=[ORDERS, CUSTOMERS]),),
                           datasets=(accounts,)) as engine:
        result = await export_osi(engine=engine, datasource=DS)
    storage = make_storage("yaml", tmp_path / "dst")
    await storage.save_datasource(config)
    await import_text(storage, result.text, base=tmp_path / "dst")
    restored = await storage.get_dataset("accounts", data_source=DS)
    assert restored is not None
    assert [(r.name, r.cardinality, r.join_type) for r in restored.relationships] == [
        ("accounts_link", cardinality, join_type)]


# --------------------------------------------------------------------------- #
# A row count that names no dataset
# --------------------------------------------------------------------------- #
COUNTED = SlayerDataset(
    name="orders", source="orders", data_source=DS,
    fields=[DatasetField(name="order_id", datatype=DataType.STRING),
            DatasetField(name="customer_id", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT)], primary_key=['order_id'],
    relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["customer_id"],
                                       cardinality=RelationshipCardinality.MANY_TO_ONE)],
)


@pytest.mark.parametrize("formula", ["sum(amount) / count(customers.*)", "count(*) / count_distinct(customers.region)"],
                         ids=["joined-star", "home-star"])
@pytest.mark.parametrize("extensions", [True, False], ids=["extensions", "no-extensions"])
async def test_a_star_count_in_a_metric_over_several_datasets_stays_slayer_only(tmp_path: Path, formula: str,
                                                                                extensions: bool) -> None:
    orders = COUNTED.model_copy(update={"metrics": [DatasetMetric(name="ratio", expression=formula),
                                                    DatasetMetric(name="per_order",
                                                                  expression="sum(amount) / count(*)")]})
    async with engine_over(tmp_path, seeded_config(tmp_path), datasets=(customers_model(), orders)) as engine:
        result = await export_osi(engine=engine, datasource=DS, extensions=extensions)
    assert_valid(result.document)
    assert not result.document.get("metrics")
    exported = exported_dataset(result.document, "orders")
    assert [m["name"] for m in exported.get("metrics") or []] == ["per_order"]
    assert any(w.metric_name == "ratio" and w.severity == ("info" if extensions else "dropped")
               for w in result.warnings), result.warnings
    held = [m["name"] for m in (slayer_entry(exported) or {}).get("metrics") or []]
    assert held == (["ratio"] if extensions else [])


def customers_model() -> SlayerDataset:
    return SlayerDataset(name="customers", source="customers", data_source=DS, fields=[
        DatasetField(name="customer_id", datatype=DataType.STRING),
        DatasetField(name="region", datatype=DataType.STRING)], primary_key=['customer_id'])
