"""Spec: models/extended-metadata › Extended metadata are attributes on every surface (Python, REST, MCP, CLI and the
client; datasets and model-scoped metrics)."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from httpx import ASGITransport, AsyncClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core import models
from slayer.core.models import SlayerDataset
from slayer.core.query import DatasetExtension
from slayer.core.query_scoped_metric import UNEXPORTED_ATTRIBUTES, UNLISTED_ATTRIBUTES
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._deprecated_input_helpers import http_client
from tests._dev2243_fixtures import dataset, document_text, field, metric
from tests._stored_format_fixtures import DS, model_documents, stored_dataset
from tests.test_extended_metadata import (
    FIELD_ATTRIBUTES,
    METRIC_ATTRIBUTES,
    PLAIN,
    assert_attributes,
    assert_stored_in_core,
    by_name,
    full_spec,
    must_get,
    seeded,
)

AOV = {"name": "aov", "expression": "SUM(orders.amount) / COUNT(orders.order_id)"}
AOV_ATTRIBUTES: dict[str, Any] = {"label": "Average Order Value", "hidden": True, "group_labels": ["KPIs"],
                                  "desired_direction": "higher_is_better"}
AOV_CORE: dict[str, Any] = {"display_name": "Average Order Value", "extended_metadata": {
    "hidden": True, "group_labels": ["KPIs"], "desired_direction": "higher_is_better"}}
#: A flat document holding ``orders`` and the model-scoped metric ``aov`` with its metadata in core.
SALES = document_text(
    datasets=[dataset("orders", fields=[field("order_id", datatype="Integer"), field("amount", datatype="Float")])],
    metrics=[metric(AOV["name"], AOV["expression"], **AOV_CORE)])


def shows(entry: Any, value: Any) -> bool:
    """Whether ``value`` is ``entry`` or one of its nested values."""
    if entry == value:
        return True
    if isinstance(entry, dict):
        return any(shows(v, value) for v in entry.values())
    return isinstance(entry, list) and any(shows(v, value) for v in entry)


def shows_lower_is_better(entry: dict[str, Any]) -> bool:
    """``desired_direction: lower_is_better``, as its value or as a higher-is-better flag set false."""
    return shows(entry, "lower_is_better") or any("higher" in k and v is False for k, v in entry.items())


async def inspected(storage: Any) -> dict[str, Any]:
    return json.loads(await mcp_text(storage, "inspect", entity_type="dataset", reference=f"{DS}.orders",
                                     compact=False, format="json", sections=["fields", "metrics"]))


def rest(engine: SlayerQueryEngine) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=create_app(storage=engine.storage)), base_url="http://t")


# --------------------------------------------------------------------------- #
# Spec scenarios
# --------------------------------------------------------------------------- #
async def test_setting_metadata_through_mcp(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await mcp_text(engine.storage, "create_dataset", name="orders", source="orders", data_source=DS,
                       fields=PLAIN["fields"], metrics=PLAIN["metrics"])
        reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                               fields=[{"name": "amount", "default_aggregation": "sum", "group_labels": ["Revenue"]}],
                               metrics=[{"name": "refunds", "expression": "sum(refund)",
                                         "desired_direction": "lower_is_better"}])
        assert "rror" not in reply, reply
        stored = stored_dataset("yaml", tmp_path, "orders")
        assert by_name(stored["fields"])["amount"].get("extended_metadata") == {
            "default_aggregation": "sum", "group_labels": ["Revenue"]}
        assert by_name(stored["metrics"])["refunds"].get("extended_metadata") == {"desired_direction": "lower_is_better"}
        shown = await inspected(engine.storage)
    amount = by_name(shown["fields"])["amount"]
    assert shows(amount, "sum")
    assert shows(amount, ["Revenue"])
    assert shows_lower_is_better(by_name(shown["metrics"])["refunds"])


async def test_a_model_scoped_metrics_display_label_through_rest(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        async with rest(engine) as client:
            created = await client.post("/semantic-models", json={"data_source": DS, "name": "sales", "content": SALES})
            assert created.status_code == 200, created.text
            got = await client.get(f"/semantic-models/{DS}/sales")
            answer = await client.post("/query", json={"metrics": ["aov"]})
    (stored,) = yaml.safe_load(got.json()["text"])["metrics"]
    assert {k: stored.get(k) for k in AOV_CORE} == AOV_CORE
    assert answer.status_code == 200, answer.text
    body = answer.json()
    assert float(body["data"][0]["aov"]) == pytest.approx(35.0 / 3)
    assert body["attributes"]["metrics"]["aov"]["label"] == "Average Order Value"


async def test_a_hidden_model_scoped_metric_is_unlisted_and_queryable(tmp_path: Path) -> None:
    text = document_text(
        datasets=[dataset("orders", fields=[field("order_id", datatype="Integer"), field("amount", datatype="Float")])],
        metrics=[metric(AOV["name"], AOV["expression"], **AOV_CORE),
                 metric("order_total", "SUM(orders.amount)", display_name="Order Total")])
    async with seeded(tmp_path) as engine:
        await engine.storage.create_semantic_model(data_source=DS, content=text)
        summary = await mcp_text(engine.storage, "datasets_summary", datasource_name=DS, compact=False)
        assert "order_total" in summary
        assert "aov" not in summary
        found = await mcp_text(engine.storage, "search", question="order value total", datasource=DS)
        assert "order_total" in found
        assert f"{DS}.aov" not in found
        resp = await engine.execute({"metrics": ["aov"]})
    assert float(resp.data[0]["aov"]) == pytest.approx(35.0 / 3)


# --------------------------------------------------------------------------- #
# Datasets on every surface
# --------------------------------------------------------------------------- #
async def _create(surface: str, *, engine: SlayerQueryEngine, base: Path, spec: dict[str, Any]) -> None:
    if surface == "python":
        await engine.save_dataset(SlayerDataset.model_validate(spec))
    elif surface == "rest":
        async with rest(engine) as client:
            resp = await client.post("/datasets", json=spec)
        assert resp.status_code == 200, resp.text
    elif surface == "mcp":
        reply = await mcp_text(engine.storage, "create_dataset", name=spec["name"], source=spec["source"],
                               data_source=DS, fields=spec["fields"], metrics=spec["metrics"])
        assert "rror" not in reply, reply
    elif surface == "cli":
        path = base / "orders.dataset.input.yaml"
        path.write_text(yaml.safe_dump(spec), encoding="utf-8")
        done = run_cli_in_process(["datasets", "--storage", str(base / "store"), "create", str(path)])
        assert done.returncode == 0, done.stderr
    else:
        await SlayerClient(storage=engine.storage).create_dataset(copy.deepcopy(spec))


async def _read_back(surface: str, *, engine: SlayerQueryEngine, base: Path) -> None:
    """Each surface shows the attributes it lists: hidden members are left out of REST, MCP and CLI listings."""
    if surface == "python":
        assert_attributes(await must_get(engine.storage))
        return
    if surface == "client":
        found = await SlayerClient(storage=engine.storage).get_dataset("orders", data_source=DS)
        assert isinstance(found, SlayerDataset)
        assert_attributes(found)
        return
    if surface == "rest":
        async with rest(engine) as client:
            got = (await client.get("/datasets/orders", params={"data_source": DS})).json()
        fields, metrics = by_name(got["fields"]), by_name(got["metrics"])
        assert fields["amount"]["group_labels"] == ["Revenue"]
        assert fields["amount"]["default_aggregation"] == "sum"
        assert fields["ordered_at"]["default_time_granularity"] == "month"
        assert metrics["refunds"]["desired_direction"] == "lower_is_better"
        assert "ssn" not in fields
        assert "internal_margin" not in metrics
        return
    if surface == "mcp":
        shown = await inspected(engine.storage)
        assert shows(by_name(shown["fields"])["amount"], ["Revenue"])
        assert shows(by_name(shown["fields"])["ordered_at"], "month")
        assert shows_lower_is_better(by_name(shown["metrics"])["refunds"])
        return
    shown = run_cli_in_process(["datasets", "--storage", str(base / "store"), "show", "orders"])
    assert shown.returncode == 0, shown.stderr
    for token in ("group_labels", "Revenue", "default_time_granularity", "lower_is_better"):
        assert token in shown.stdout, token


@pytest.mark.parametrize("surface", ["python", "rest", "mcp", "cli", "client"])
async def test_dataset_attributes_are_created_and_read_on_every_surface(tmp_path: Path, surface: str) -> None:
    async with seeded(tmp_path) as engine:
        await _create(surface, engine=engine, base=tmp_path, spec=full_spec())
        assert_stored_in_core(stored_dataset("yaml", tmp_path, "orders"))
        assert_attributes(await must_get(engine.storage))
        await _read_back(surface, engine=engine, base=tmp_path)


async def _edit(surface: str, *, engine: SlayerQueryEngine, base: Path) -> None:
    """Set every attribute on the stored ``PLAIN`` through ``surface``; the CLI and the client re-save (upsert)."""
    if surface == "python":
        orders = await must_get(engine.storage)
        for name, attributes in FIELD_ATTRIBUTES.items():
            for key, value in attributes.items():
                setattr(orders.get_field(name), key, value)
        metrics = {m.name: m for m in orders.metrics}
        for name, attributes in METRIC_ATTRIBUTES.items():
            for key, value in attributes.items():
                setattr(metrics[name], key, value)
        await engine.save_dataset(orders)
    elif surface == "rest":
        async with rest(engine) as client:
            resp = await client.put("/datasets/orders", json=full_spec())
        assert resp.status_code == 200, resp.text
    elif surface == "cli":
        path = base / "orders.dataset.input.yaml"
        path.write_text(yaml.safe_dump(full_spec()), encoding="utf-8")
        done = run_cli_in_process(["datasets", "--storage", str(base / "store"), "create", str(path)])
        assert done.returncode == 0, done.stderr
    elif surface == "client":
        await SlayerClient(storage=engine.storage).create_dataset(full_spec())
    else:
        expressions = {m["name"]: m["expression"] for m in PLAIN["metrics"]}
        reply = await mcp_text(
            engine.storage, "edit_dataset", dataset_name="orders", data_source=DS,
            fields=[{"name": n, **a} for n, a in FIELD_ATTRIBUTES.items()],
            metrics=[{"name": n, "expression": expressions[n], **a} for n, a in METRIC_ATTRIBUTES.items()])
        assert "rror" not in reply, reply


@pytest.mark.parametrize("surface", ["python", "rest", "mcp", "cli", "client"])
async def test_dataset_attributes_are_edited_on_every_surface(tmp_path: Path, surface: str) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(PLAIN))
        await _edit(surface, engine=engine, base=tmp_path)
        assert_stored_in_core(stored_dataset("yaml", tmp_path, "orders"))
        assert_attributes(await must_get(engine.storage))


@pytest.mark.parametrize("surface", ["rest", "mcp"])
async def test_a_refused_value_on_a_surface_leaves_the_dataset_unchanged(tmp_path: Path, surface: str) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(full_spec()))
        before = stored_dataset("yaml", tmp_path, "orders")
        bad = copy.deepcopy(full_spec())
        by_name(bad["fields"])["ordered_at"]["default_time_granularity"] = "fortnight"
        if surface == "rest":
            async with rest(engine) as client:
                resp = await client.put("/datasets/orders", json=bad)
            assert resp.status_code in (400, 422), resp.text
            assert "fortnight" in resp.text, resp.text
        else:
            reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="orders", data_source=DS,
                                   fields=[{"name": "ordered_at", "default_time_granularity": "fortnight"}])
            assert "fortnight" in reply, reply
            assert "ordered_at" in reply, reply
        assert stored_dataset("yaml", tmp_path, "orders") == before


# --------------------------------------------------------------------------- #
# Model-scoped metrics on every surface
# --------------------------------------------------------------------------- #
async def _set_model_metric(surface: str, *, engine: SlayerQueryEngine, base: Path) -> str:
    """Store ``aov`` with ``AOV_ATTRIBUTES`` through ``surface``; the name of the model holding it."""
    if surface in ("python", "mcp"):
        await engine.save_dataset(SlayerDataset.model_validate(PLAIN))
        spec = {**AOV, **AOV_ATTRIBUTES}
        if surface == "python":
            await engine.storage.edit_semantic_model(DS, data_source=DS, metrics=[spec])
        else:
            reply = await mcp_text(engine.storage, "edit_semantic_model", name=DS, data_source=DS, metrics=[spec])
            assert "rror" not in reply, reply
        return DS
    if surface == "cli":
        path = base / "sales.yaml"
        path.write_text(SALES, encoding="utf-8")
        done = run_cli_in_process(["import-osi", str(path), "--datasource", DS, "--storage", str(base / "store")])
        assert done.returncode == 0, done.stderr
    elif surface == "client":
        await SlayerClient(storage=engine.storage).create_semantic_model(name="sales", data_source=DS, content=SALES)
    else:
        async with rest(engine) as client:
            resp = await client.post("/semantic-models", json={"data_source": DS, "name": "sales", "content": SALES})
        assert resp.status_code == 200, resp.text
    return "sales"


UNLISTED = sorted(UNLISTED_ATTRIBUTES)


def _metric_properties(schema: dict[str, Any]) -> list[set[str]]:
    """The property names of every metric-shaped object (one with ``name`` and ``expression``) in ``schema``."""
    found: list[set[str]] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            props = node.get("properties")
            if isinstance(props, dict) and {"name", "expression", "label"} <= props.keys():
                found.append(set(props))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(schema)
    return found


async def test_the_query_tool_leaves_listing_attributes_out_of_its_metrics(tmp_path: Path) -> None:
    server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
    tools = {t.name: t for t in await server.list_tools()}
    query_metrics = _metric_properties(tools["query"].input_schema)
    assert query_metrics
    assert all(not props & set(UNLISTED) for props in query_metrics)
    dataset_metrics = tools["create_dataset"].input_schema["properties"]["metrics"]["description"]
    assert all(name in dataset_metrics for name in UNLISTED)


def _relationship_properties(schema: dict[str, Any]) -> list[set[str]]:
    """The property names of every relationship-shaped object in ``schema``."""
    found: list[set[str]] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            props = node.get("properties")
            if isinstance(props, dict) and {"to", "from_columns", "to_columns"} <= props.keys():
                found.append(set(props))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(schema)
    return found


async def test_the_query_tool_leaves_ossie_export_attributes_out(tmp_path: Path) -> None:
    server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
    schema = {t.name: t for t in await server.list_tools()}["query"].input_schema
    shapes = _metric_properties(schema) + _relationship_properties(schema)
    assert _metric_properties(schema)
    assert _relationship_properties(schema)
    assert all(not props & UNEXPORTED_ATTRIBUTES for props in shapes)


def test_a_query_scoped_metric_and_relationship_still_accept_ossie_export_attributes() -> None:
    extensions = [{"vendor_name": "ACME", "data": {"k": 1}}]
    extension = DatasetExtension.model_validate({
        "dataset": "orders",
        "metrics": [{"name": "m", "expression": "sum(amount)", "ai_context": "m's context",
                     "nonportable_extensions": extensions}],
        "relationships": [{"to": "customers", "from_columns": ["customer_id"], "to_columns": ["id"],
                           "ai_context": "r's context", "nonportable_extensions": extensions}],
    })
    [metric] = extension.metrics or []
    [relationship] = extension.relationships or []
    assert (type(metric), type(relationship)) == (models.DatasetMetric, models.DatasetRelationship)
    assert (metric.ai_context, relationship.ai_context) == ("m's context", "r's context")
    assert metric.nonportable_extensions == relationship.nonportable_extensions == extensions


def test_a_query_scoped_metric_still_accepts_listing_attributes() -> None:
    extension = DatasetExtension.model_validate(
        {"dataset": "orders", "metrics": [{"name": "m", "expression": "sum(amount)", "hidden": True}]})
    [metric] = extension.metrics or []
    assert metric.hidden is True


async def test_an_edit_clears_a_core_metrics_hidden_flag(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await _set_model_metric("python", engine=engine, base=tmp_path)
        await engine.storage.edit_semantic_model(DS, data_source=DS, metrics=[{**AOV, "hidden": False}])
        (aov,) = await engine.storage.list_model_scoped_metrics(DS)
    assert (aov.hidden, aov.group_labels, aov.label) == (False, ["KPIs"], "Average Order Value")


async def test_a_slayer_only_metric_before_a_replaced_one_keeps_its_stored_content(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await _set_model_metric("python", engine=engine, base=tmp_path)
        await engine.storage.edit_semantic_model(DS, data_source=DS, metrics=[
            {"name": "double_aov", "expression": "aov * 2"}, AOV])
        found = {m.name: m for m in await engine.storage.list_model_scoped_metrics(DS)}
    assert found["aov"].label == "Average Order Value"


async def test_an_aliased_model_scoped_metric_keeps_its_display_label(tmp_path: Path) -> None:
    async with seeded(tmp_path) as engine:
        await _set_model_metric("python", engine=engine, base=tmp_path)
        resp = await engine.execute({"metrics": [{"metric": "aov", "alias": "basket"}]})
    assert resp.attributes.metrics["basket"].label == "Average Order Value"


@pytest.mark.parametrize("surface", ["python", "rest", "mcp", "cli", "client"])
async def test_model_scoped_metric_attributes_on_every_surface(tmp_path: Path, surface: str) -> None:
    async with seeded(tmp_path) as engine:
        model = await _set_model_metric(surface, engine=engine, base=tmp_path)
        (aov,) = await engine.storage.list_model_scoped_metrics(DS)
        assert {k: getattr(aov, k, None) for k in AOV_ATTRIBUTES} == AOV_ATTRIBUTES
        stored = by_name(model_documents("yaml", tmp_path)[model].get("metrics") or [])["aov"]
        assert {k: stored.get(k) for k in AOV_CORE} == AOV_CORE
        shown = await mcp_text(engine.storage, "inspect", entity_type="metric", reference=f"{DS}.aov", compact=False)
        assert "Average Order Value" in shown
        assert "KPIs" in shown
        resp = await engine.execute({"metrics": ["aov"]})
    assert resp.attributes.metrics["aov"].label == "Average Order Value"


async def _edit_model_metric(surface: str, *, engine: SlayerQueryEngine, base: Path,
                             monkeypatch: pytest.MonkeyPatch) -> None:
    """Set ``AOV_ATTRIBUTES`` on the stored ``aov`` of the datasource model through ``surface``'s semantic-model edit."""
    spec = {**AOV, **AOV_ATTRIBUTES}
    if surface == "rest":
        async with rest(engine) as client:
            resp = await client.patch(f"/semantic-models/{DS}/{DS}", json={"metrics": [spec]})
        assert resp.status_code == 200, resp.text
    elif surface == "cli":
        path = base / "metrics.yaml"
        path.write_text(yaml.safe_dump([spec]), encoding="utf-8")
        done = run_cli_in_process(["semantic-models", "edit", DS, "--datasource", DS, "--metrics", str(path),
                                   "--storage", str(base / "store")])
        assert done.returncode == 0, done.stderr
    else:
        client = SlayerClient(storage=engine.storage) if surface == "client" else http_client(engine, monkeypatch)
        await getattr(client, "edit_semantic_model")(DS, data_source=DS, metrics=[spec])


@pytest.mark.parametrize("surface", ["rest", "cli", "client", "client-http"])
async def test_model_scoped_metric_attributes_are_edited_on_every_surface(
        tmp_path: Path, surface: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async with seeded(tmp_path) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(PLAIN))
        await engine.storage.edit_semantic_model(DS, data_source=DS, metrics=[AOV])
        await _edit_model_metric(surface, engine=engine, base=tmp_path, monkeypatch=monkeypatch)
        (aov,) = await engine.storage.list_model_scoped_metrics(DS)
        assert {k: getattr(aov, k, None) for k in AOV_ATTRIBUTES} == AOV_ATTRIBUTES
        stored = by_name(model_documents("yaml", tmp_path)[DS].get("metrics") or [])["aov"]
        assert {k: stored.get(k) for k in AOV_CORE} == AOV_CORE
