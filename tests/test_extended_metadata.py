"""Spec: models/extended-metadata (documents, attributes, listings, results) and importers/osi-export › Display names
and extended metadata export in core."""

from __future__ import annotations

import contextlib
import copy
import json
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import yaml
from httpx import ASGITransport, AsyncClient

from slayer.api.server import create_app
from slayer.core.errors import OssieDocumentInvalidError
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.facade.catalog import build_catalog
from slayer.graphql.members import dimensions, saved_metrics
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from tests._dataset_access_fixtures import mcp_text
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._dev2243_fixtures import dataset, document_text, field, metric, place_document, store_document
from tests._engine_helpers import owned_query_engine
from tests._ossie_gate import corpus_root
from tests._stored_format_fixtures import DS, STORAGES, make_storage, slayer_entry, store_with_datasource, stored_dataset
from tests._stored_upgrade_fixtures import (
    ORDERS_ROWS,
    customers_v10,
    metric_total,
    orders_v10,
    query_backed_v10,
    raw_store,
    run,
    seed_shop,
)

ORDERS = TableSpec(
    name="orders",
    columns=[("order_id", "INT"), ("customer_id", "INT"), ("status", "TEXT"), ("amount", "DOUBLE"),
             ("refund", "DOUBLE"), ("ssn", "TEXT"), ("ordered_at", "TIMESTAMP")],
    rows=[(1, 1, "paid", 10.0, 1.0, "111", "2024-01-05 10:00:00"), (2, 2, "paid", 20.0, 0.0, "222", "2024-01-20 11:00:00"),
          (3, 1, "open", 5.0, 2.0, "333", "2024-02-03 12:00:00")],
)
PLAIN: dict[str, Any] = {
    "name": "orders", "source": "orders", "data_source": DS,
    "fields": [
        {"name": "order_id", "datatype": "Integer"},
        {"name": "customer_id", "datatype": "Integer"},
        {"name": "status", "datatype": "String"},
        {"name": "amount", "datatype": "Float"},
        {"name": "refund", "datatype": "Float"},
        {"name": "ssn", "datatype": "String"},
        {"name": "ordered_at", "datatype": "DateTime"},
    ], "primary_key": ['order_id'],
    "metrics": [
        {"name": "revenue", "expression": "sum(amount)"},
        {"name": "refunds", "expression": "sum(refund)"},
        {"name": "gross_margin", "expression": "sum(amount) - sum(refund)"},
        {"name": "internal_margin", "expression": "sum(amount) - 2 * sum(refund)"},
    ],
}
#: Every attribute this change adds, per field and metric of ``PLAIN``.
FIELD_ATTRIBUTES: dict[str, dict[str, Any]] = {
    "amount": {"label": "Sales Amount", "group_labels": ["Revenue"], "default_aggregation": "sum"},
    "customer_id": {"default_aggregation": "none"},
    "ordered_at": {"default_time_granularity": "month"},
    "ssn": {"hidden": True},
}
METRIC_ATTRIBUTES: dict[str, dict[str, Any]] = {
    "revenue": {"label": "Revenue", "group_labels": ["Revenue"], "desired_direction": "higher_is_better"},
    "refunds": {"desired_direction": "lower_is_better"},
    "internal_margin": {"hidden": True},
}
#: The core keys each attribute is stored as.
STORED_FIELDS: dict[str, dict[str, Any]] = {
    "amount": {"display_name": "Sales Amount",
               "extended_metadata": {"group_labels": ["Revenue"], "default_aggregation": "sum"}},
    "customer_id": {"extended_metadata": {"default_aggregation": "none"}},
    "ordered_at": {"extended_metadata": {"default_time_granularity": "month"}},
    "ssn": {"extended_metadata": {"hidden": True}},
}
STORED_METRICS: dict[str, dict[str, Any]] = {
    "revenue": {"display_name": "Revenue",
                "extended_metadata": {"group_labels": ["Revenue"], "desired_direction": "higher_is_better"}},
    "refunds": {"extended_metadata": {"desired_direction": "lower_is_better"}},
    "internal_margin": {"extended_metadata": {"hidden": True}},
}


def decorated(fields: dict[str, dict[str, Any]] | None = None,
              metrics: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    """``PLAIN`` with ``fields`` and ``metrics`` attributes merged in by name."""
    spec = copy.deepcopy(PLAIN)
    for f in spec["fields"]:
        f.update((fields or {}).get(f["name"], {}))
    for m in spec["metrics"]:
        m.update((metrics or {}).get(m["name"], {}))
    return spec


def full_spec() -> dict[str, Any]:
    return decorated(FIELD_ATTRIBUTES, METRIC_ATTRIBUTES)


@contextlib.asynccontextmanager
async def seeded(base: Path, *, kind: str = "yaml") -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over ``kind`` storage at ``base`` and a DuckDB file holding ``ORDERS``."""
    db = base / "shop.duckdb"
    seed_backend("duckdb", str(db), [ORDERS])
    async with owned_query_engine(storage=make_storage(kind, base),
                                  datasources=[DatasourceConfig(name=DS, type="duckdb", database=str(db))]) as engine:
        yield engine


async def must_get(storage: StorageBackend, name: str = "orders") -> SlayerDataset:
    found = await storage.get_dataset(name, data_source=DS)
    assert found is not None, name
    return found


def by_name(entries: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {e["name"]: e for e in entries}


def assert_attributes(dataset: SlayerDataset) -> None:
    """``dataset`` carries ``FIELD_ATTRIBUTES`` and ``METRIC_ATTRIBUTES``."""
    for name, attributes in FIELD_ATTRIBUTES.items():
        found = dataset.get_field(name)
        assert found is not None, name
        assert {k: getattr(found, k, None) for k in attributes} == attributes, name
    metrics = {m.name: m for m in dataset.metrics}
    for name, attributes in METRIC_ATTRIBUTES.items():
        assert {k: getattr(metrics[name], k, None) for k in attributes} == attributes, name


def assert_stored_in_core(entity: dict[str, Any]) -> None:
    """The stored Ossie dataset ``entity`` holds every attribute in core and none in its ``SLAYER`` entries."""
    fields, metrics = by_name(entity["fields"]), by_name(entity.get("metrics") or [])
    for name, keys in STORED_FIELDS.items():
        assert {k: fields[name].get(k) for k in keys} == keys, name
        payload = (slayer_entry(fields[name]) or {}).get("field") or {}
        assert not payload.get("hidden"), name
        assert not payload.get("label"), name
    for name, keys in STORED_METRICS.items():
        assert {k: metrics[name].get(k) for k in keys} == keys, name
        payload = (slayer_entry(metrics[name]) or {}).get("metric") or {}
        assert not payload.get("hidden"), name
        assert not payload.get("label"), name


# --------------------------------------------------------------------------- #
# Documents
# --------------------------------------------------------------------------- #
def upstream_example() -> str:
    """The vendored spec's Extended Metadata example, as a whole document."""
    spec = (corpus_root() / "core-spec" / "spec.md").read_text(encoding="utf-8")
    section = spec.split("\n## Extended Metadata\n", 1)[1].split("\n## ", 1)[0]
    block = section.split("### Example", 1)[1].split("```yaml\n", 1)[1].split("```", 1)[0]
    return f"version: 0.3.0.dev0\nname: extended\n{block}"


async def test_upstreams_extended_metadata_example_round_trips(tmp_path: Path) -> None:
    text = upstream_example()
    path = tmp_path / "extended.yaml"
    path.write_text(text, encoding="utf-8")
    storage = await store_with_datasource("yaml", tmp_path)
    result = await import_osi(storage=storage, path=path, data_source=DS)
    assert result.refused == [], result.render_report()
    assert result.stored == ["extended"], result.render_report()
    assert await storage.get_semantic_model_text("extended", DS) == text
    orders = await must_get(storage)
    expected_fields = {
        "customer_id": {"label": "Customer ID", "default_aggregation": "none"},
        "order_date": {"label": "Order Date", "default_time_granularity": "auto"},
        "amount": {"label": "Sales Amount", "default_aggregation": "sum", "group_labels": ["Revenue", "Financial Metrics"]},
        "refund_amount": {"hidden": True},
    }
    for name, attributes in expected_fields.items():
        found = orders.get_field(name)
        assert found is not None
        assert {k: getattr(found, k, None) for k in attributes} == attributes, name
    (refunds,) = orders.metrics
    assert {k: getattr(refunds, k, None) for k in ("label", "desired_direction", "group_labels")} == {
        "label": "Total Refunds", "desired_direction": "lower_is_better", "group_labels": ["Revenue"]}
    await storage.save_dataset(orders)
    assert await storage.get_semantic_model_text("extended", DS) == text
    async with owned_query_engine(storage=storage) as engine:
        assert (await export_osi(engine=engine, datasource=DS)).text == text


def _orders_doc(*, field_extra: dict[str, Any] | None = None, metric_extra: dict[str, Any] | None = None) -> str:
    return document_text(datasets=[dataset("orders", fields=[field("order_id"), field("amount", datatype="Float",
                                                                                     **(field_extra or {}))],
                                           metrics=[metric("total", "SUM(amount)", **(metric_extra or {}))])])


_VALID = _orders_doc(
    field_extra={"display_name": "Amount", "extended_metadata": {
        "group_labels": ["Revenue"], "hidden": False, "default_aggregation": "sum", "default_time_granularity": "day"}},
    metric_extra={"display_name": "Total", "extended_metadata": {
        "group_labels": ["Revenue"], "hidden": True, "desired_direction": "neutral"}})
_INVALID = [
    pytest.param(_orders_doc(field_extra={"extended_metadata": {"desired_direction": "higher_is_better"}}),
                 ("amount", "desired_direction"), id="metric-property-on-a-field"),
    pytest.param(_orders_doc(field_extra={"extended_metadata": {"default_aggregation": "total"}}),
                 ("amount", "default_aggregation", "total"), id="unknown-aggregation"),
    pytest.param(_orders_doc(metric_extra={"extended_metadata": {"default_aggregation": "sum"}}),
                 ("total", "default_aggregation"), id="field-property-on-a-metric"),
    pytest.param(_orders_doc(metric_extra={"extended_metadata": {"desired_direction": "up"}}),
                 ("total", "desired_direction", "up"), id="unknown-direction"),
    pytest.param(_orders_doc(field_extra={"extended_metadata": {"default_time_granularity": "fortnight"}}),
                 ("amount", "default_time_granularity", "fortnight"), id="unknown-granularity"),
    pytest.param(_orders_doc(field_extra={"extended_metadata": {"colour": "red"}}), ("amount", "colour"),
                 id="unknown-key"),
]


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("text", "named"), _INVALID)
async def test_a_wrong_property_is_refused_at_save(tmp_path: Path, kind: str, text: str, named: tuple[str, ...]) -> None:
    for sub in ("valid", "invalid"):
        (tmp_path / sub).mkdir()
    await store_document(make_storage(kind, tmp_path / "valid"), _VALID)
    storage = make_storage(kind, tmp_path / "invalid")
    with pytest.raises(OssieDocumentInvalidError) as info:
        await store_document(storage, text)
    assert all(n in str(info.value) for n in named), str(info.value)


@pytest.mark.parametrize(("text", "named"), _INVALID)
async def test_a_wrong_property_is_refused_at_import_and_load(tmp_path: Path, text: str, named: tuple[str, ...]) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    good = tmp_path / "good.yaml"
    good.write_text(_VALID, encoding="utf-8")
    assert (await import_osi(storage=storage, path=good, data_source=DS)).stored == ["sales"]
    bad = tmp_path / "bad.yaml"
    bad.write_text(text.replace("name: sales", "name: other"), encoding="utf-8")
    result = await import_osi(storage=storage, path=bad, data_source=DS)
    assert result.stored == []
    assert all(n in " ".join(r for refusal in result.refused for r in refusal.reasons) for n in named)
    place_document(tmp_path, text.replace("name: sales", "name: placed"), name="placed")
    _, failures = await storage.load_datasets(data_source=DS)
    causes = " ".join(f.cause_text for f in failures if f.name == "placed")
    assert all(n in causes for n in named), causes


async def test_a_model_scoped_metric_carries_display_name_and_extended_metadata(tmp_path: Path) -> None:
    text = document_text(
        datasets=[dataset("orders", fields=[field("order_id"), field("amount", datatype="Float")])],
        metrics=[metric("aov", "SUM(orders.amount) / COUNT(orders.order_id)", display_name="Average Order Value",
                        extended_metadata={"hidden": True, "group_labels": ["KPIs"],
                                           "desired_direction": "higher_is_better"})])
    storage = await store_with_datasource("yaml", tmp_path)
    await store_document(storage, text)
    (aov,) = await storage.list_model_scoped_metrics(DS)
    assert {k: getattr(aov, k, None) for k in ("label", "hidden", "group_labels", "desired_direction")} == {
        "label": "Average Order Value", "hidden": True, "group_labels": ["KPIs"], "desired_direction": "higher_is_better"}
    assert await storage.get_semantic_model_text("sales", DS) == text


async def test_an_ossie_label_is_read_into_metadata_and_never_written_back(tmp_path: Path) -> None:
    text = document_text(datasets=[dataset("orders", fields=[field("order_id"), field("status", label="Finance")])])
    storage = await store_with_datasource("yaml", tmp_path)
    await store_document(storage, text)
    status = (await must_get(storage)).get_field("status")
    assert status is not None
    assert status.label is None
    assert (status.meta or {}).get("osi_label") == "Finance"
    orders = await must_get(storage)
    await storage.save_dataset(orders.model_copy(update={"description": "Orders."}))
    saved = await storage.get_semantic_model_text("sales", DS)
    assert saved is not None
    assert "osi_label" not in saved
    stored = by_name(yaml.safe_load(saved)["datasets"][0]["fields"])["status"]
    assert stored["label"] == "Finance"
    assert "display_name" not in stored


# --------------------------------------------------------------------------- #
# Attributes (Python)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_attributes_are_stored_as_core_keys_and_read_back(tmp_path: Path, kind: str) -> None:
    async with seeded(tmp_path, kind=kind) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(full_spec()))
        assert_stored_in_core(stored_dataset(kind, tmp_path, "orders"))
        assert_attributes(await must_get(make_storage(kind, tmp_path)))


async def test_attributes_set_by_assignment_are_saved(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(PLAIN))
        orders = await must_get(engine.storage)
        for name, attributes in FIELD_ATTRIBUTES.items():
            target = orders.get_field(name)
            for key, value in attributes.items():
                setattr(target, key, value)
        metrics = {m.name: m for m in orders.metrics}
        for name, attributes in METRIC_ATTRIBUTES.items():
            for key, value in attributes.items():
                setattr(metrics[name], key, value)
        await engine.save_dataset(orders)
        assert_stored_in_core(stored_dataset("yaml", tmp_path, "orders"))


async def test_a_field_whose_new_definition_core_refuses_keeps_its_metadata_edit(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(PLAIN))
        orders = await must_get(engine.storage)
        refund = orders.get_field("refund")
        assert refund is not None
        refund.expression = "amount::DOUBLE"  # valid DuckDB, refused in Ossie core
        refund.hidden = True
        refund.label = "Refunded"
        await engine.save_dataset(orders)
        reread = (await must_get(engine.storage)).get_field("refund")
    assert reread is not None
    assert (reread.hidden, reread.label) == (True, "Refunded")


def test_a_refused_value_leaves_the_field_unchanged() -> None:
    orders = SlayerDataset.model_validate(PLAIN)
    ordered_at = orders.get_field("ordered_at")
    assert ordered_at is not None
    ordered_at.default_time_granularity = "month"  # type: ignore[attr-defined]
    with pytest.raises(ValueError) as info:
        ordered_at.default_time_granularity = "fortnight"  # type: ignore[attr-defined]
    assert "ordered_at" in str(info.value)
    assert "fortnight" in str(info.value)
    assert getattr(ordered_at, "default_time_granularity") == "month"


@pytest.mark.parametrize(("where", "key", "value"), [
    pytest.param("field", "default_aggregation", "total", id="aggregation"),
    pytest.param("field", "desired_direction", "neutral", id="direction-on-a-field"),
    pytest.param("metric", "desired_direction", "up", id="direction"),
    pytest.param("metric", "default_aggregation", "sum", id="aggregation-on-a-metric"),
])
def test_a_refused_value_is_refused_when_constructed(where: str, key: str, value: str) -> None:
    good = decorated({"amount": {"default_aggregation": "sum"}}, {"revenue": {"desired_direction": "neutral"}})
    SlayerDataset.model_validate(good)
    bad = decorated({"amount": {key: value}} if where == "field" else None,
                    {"revenue": {key: value}} if where == "metric" else None)
    with pytest.raises(ValueError) as info:
        SlayerDataset.model_validate(bad)
    assert key in str(info.value)


# --------------------------------------------------------------------------- #
# Listings
# --------------------------------------------------------------------------- #
def _listed_metrics(payload: Any) -> set[str]:
    return {m["name"] for m in payload.get("metrics") or []} | set(payload.get("metrics_names") or [])


async def test_a_hidden_metric_is_unlisted_and_queryable(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(full_spec()))
        storage = engine.storage
        inspected = json.loads(await mcp_text(storage, "inspect", entity_type="dataset", reference=f"{DS}.orders",
                                              compact=False, format="json", sections=["fields", "metrics"]))
        assert {"revenue", "gross_margin"} <= _listed_metrics(inspected)
        assert "internal_margin" not in _listed_metrics(inspected)
        assert "ssn" not in {f["name"] for f in inspected.get("fields") or []}
        found = await mcp_text(storage, "search", question="margin", datasource=DS)
        assert "gross_margin" in found
        assert "internal_margin" not in found
        summary = await mcp_text(storage, "datasets_summary", datasource_name=DS, compact=False)
        assert "gross_margin" in summary
        assert "internal_margin" not in summary
        async with AsyncClient(transport=ASGITransport(app=create_app(storage=storage)), base_url="http://t") as client:
            got = await client.get("/datasets/orders", params={"data_source": DS})
        assert got.status_code == 200, got.text
        assert {m["name"] for m in got.json()["metrics"]} == {"revenue", "refunds", "gross_margin"}
        orders = await must_get(storage)
        assert {m.name for m in saved_metrics(orders, returned={})} == {"revenue", "refunds", "gross_margin"}
        assert "ssn" not in {m.name for m in dimensions(orders, granularities=[], defined=[])}
        (schema,) = build_catalog(datasets_by_datasource={DS: [orders]}).schemas
        (table,) = schema.tables
        assert {c.name for c in table.columns if c.measure} == {"revenue", "refunds", "gross_margin"}
        resp = await engine.execute({"population": "orders", "metrics": ["orders.internal_margin"]})
        assert float(resp.data[0]["orders.internal_margin"]) == pytest.approx(35.0 - 6.0)


async def test_a_hidden_field_and_metric_are_referable_from_other_definitions(tmp_path: Path) -> None:
    spec = full_spec()
    spec["metrics"].append({"name": "net", "expression": "internal_margin + sum(ssn_digits)"})
    spec["fields"].append({"name": "ssn_digits", "datatype": "Integer", "expression": "CAST(ssn AS INTEGER)"})
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(spec))
        resp = await engine.execute({"population": "orders", "metrics": ["orders.net"]})
        assert float(resp.data[0]["orders.net"]) == pytest.approx(29.0 + 666.0)


# --------------------------------------------------------------------------- #
# A stored query's extension fields may name a hidden field
# --------------------------------------------------------------------------- #
def _extension_stage(owner: str, column: str, *, dimension: str) -> dict[str, Any]:
    return {"version": 13, "source_model": "orders", "dimensions": [dimension],
            "extensions": [{"source_name": owner, "columns": [{"name": column}]}],
            "measures": [{"formula": "sum(amount)", "name": "rev"}]}


async def test_a_stored_querys_extension_may_name_a_hidden_field(tmp_path: Path) -> None:
    db = tmp_path / "shop.duckdb"
    seed_shop(str(db), dialect="duckdb")
    orders = orders_v10()
    orders["columns"] = [{**c, "hidden": True} if c["name"] == "amount" else c for c in orders["columns"]]
    tagged = {**customers_v10(), "version": 21, "access_tags": ["fin"]}
    storage = await raw_store(backend="yaml", base=str(tmp_path / "store"),
                              datasource=DatasourceConfig(name=DS, type="duckdb", database=str(db)), models=[
        orders, tagged,
        query_backed_v10(name="by_status", stages=[_extension_stage("orders", "amount", dimension="status")], version=21),
        query_backed_v10(name="by_region", stages=[_extension_stage("customers", "region",
                                                                    dimension="customers.region")], version=21),
    ])
    assert await storage.get_dataset("by_status", data_source=DS) is not None
    resp = await run(storage, {"population": "by_status", "metrics": ["sum(by_status.rev)"]})
    assert metric_total(resp, metric="rev_sum") == pytest.approx(sum(r[4] for r in ORDERS_ROWS))
    public = AccessFilteredStorage(storage, tags=[], bypass=False)
    assert await public.get_dataset("by_status", data_source=DS) is not None
    assert await public.get_dataset("by_region", data_source=DS) is None


# --------------------------------------------------------------------------- #
# No result changes
# --------------------------------------------------------------------------- #
QUERIES: list[dict[str, Any]] = [
    {"population": "orders", "dimensions": ["orders.status"], "order": [{"field": "orders.status"}],
     "metrics": ["sum(orders.amount)", "orders.revenue", "orders.refunds", "orders.internal_margin"]},
    {"population": "orders", "metrics": ["sum(orders.customer_id)", "avg(orders.amount)", "sum(orders.refund)"]},
    {"population": "orders", "dimensions": ["orders.ordered_at"], "order": [{"field": "orders.ordered_at"}]},
    {"population": "orders", "time_dimensions": [{"dimension": "orders.ordered_at", "granularity": "day"}],
     "metrics": ["count(*)"]},
    {"population": "orders", "dimensions": ["orders.ssn"], "metrics": ["orders.revenue"],
     "order": [{"field": "orders.ssn"}]},
]
_ALL = pytest.param(FIELD_ATTRIBUTES, METRIC_ATTRIBUTES, id="every-property")
_ONE_KEY = [
    *(pytest.param({"amount": {k: v}}, {}, id=f"field-{k}") for k, v in (
        ("label", "Sales Amount"), ("group_labels", ["Revenue"]), ("hidden", True), ("default_aggregation", "none"))),
    pytest.param({"ordered_at": {"default_time_granularity": "month"}}, {}, id="field-default_time_granularity"),
    *(pytest.param({}, {"revenue": {k: v}}, id=f"metric-{k}") for k, v in (
        ("label", "Revenue"), ("group_labels", ["Revenue"]), ("hidden", True), ("desired_direction", "lower_is_better"))),
    _ALL,
]


async def _answers(engine: SlayerQueryEngine) -> list[tuple[str | None, list[dict[str, Any]]]]:
    out = []
    for query in QUERIES:
        resp = await engine.execute(query)
        out.append((resp.sql, resp.data))
    return out


@pytest.mark.parametrize(("fields", "metrics"), _ONE_KEY)
async def test_extended_metadata_never_change_a_result(tmp_path: Path, fields: dict[str, Any],
                                                      metrics: dict[str, Any]) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(PLAIN))
        before = await _answers(engine)
        await engine.save_dataset(SlayerDataset.model_validate(decorated(fields, metrics)))
        assert await _answers(engine) == before
    assert len(before[2][1]) == len(ORDERS.rows)


async def test_a_display_label_reaches_result_metadata(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(full_spec()))
        resp = await engine.execute({"population": "orders", "dimensions": ["orders.amount"],
                                     "metrics": ["orders.revenue"]})
    assert resp.attributes.dimensions["orders.amount"].label == "Sales Amount"
    assert resp.attributes.metrics["orders.revenue"].label == "Revenue"


# --------------------------------------------------------------------------- #
# Export
# --------------------------------------------------------------------------- #
async def test_a_hidden_field_and_a_labelled_metric_export_in_core(tmp_path: Path) -> None:
    spec = decorated({"ssn": {"hidden": True}},
                     {"revenue": {"label": "Revenue", "desired_direction": "higher_is_better"}})
    async with seeded(tmp_path) as engine:
        reply = await mcp_text(engine.storage, "create_dataset", name="orders", source="orders", data_source=DS,
                               fields=spec["fields"], metrics=spec["metrics"])
        assert "rror" not in reply, reply
        exported = yaml.safe_load((await export_osi(engine=engine, datasource=DS)).text)
    (orders,) = [d for d in exported["datasets"] if d["name"] == "orders"]
    ssn = by_name(orders["fields"])["ssn"]
    revenue = by_name(orders["metrics"])["revenue"]
    assert ssn.get("extended_metadata") == {"hidden": True}
    assert revenue.get("display_name") == "Revenue"
    assert revenue.get("extended_metadata") == {"desired_direction": "higher_is_better"}
    assert not ((slayer_entry(ssn) or {}).get("field") or {}).get("hidden")
    assert not ((slayer_entry(revenue) or {}).get("metric") or {}).get("label")
