"""``SlayerQuery.population`` is a name or None validated at construction, a legacy
extension object converting into ``extensions`` and an inline dataset refused; ``TimeDimension``
accepts ``column`` as an alias of ``dimension``.

Spec: queries/population — "A population is named, and typed at construction";
queries/time-dimensions — "column is an accepted alias of dimension".
"""

from __future__ import annotations

import tempfile
from types import UnionType
from typing import Annotated, Any, Union, get_args, get_origin

import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import ValidationError

from slayer.api.server import QueryRequest, create_app
from slayer.core import query as core_query
from slayer.core.enums import TimeGranularity
from slayer.core.models import DatasetRelationship, DatasetMetric, SlayerDataset
from slayer.core.query import DatasetExtension, SlayerQuery, TimeDimension
from slayer.core.query_scoped_metric import UNEXPORTED_ATTRIBUTES, UNLISTED_ATTRIBUTES
from slayer.engine.stage_ordering import topologically_order_stages
from slayer.ir import source_bundle
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev1866_fixtures import make_chain_exec_engine
from tests._query_input_fixtures import refusal
from slayer.engine.query_engine import SlayerQueryEngine

EXTENSION = {
    "dataset": "orders",
    "metrics": [{"expression": "sum(amount * 2)", "name": "double_amount"}],
}
EXTENSION_WITH_METRICS = {
    "dataset": "orders",
    "metrics": [{"expression": "sum(amount)", "name": "rev"}],
}
EXTENSION_WITH_FILTERS = {"source_name": "orders", "filters": ["subtotal > tax_paid * 5"]}
INLINE_DATASET = {
    "name": "ad_hoc",
    "source": "things",
    "data_source": "ds",
    "fields": [{"name": "x", "expression": "x", "datatype": "Float"}],
}
RELATIONSHIP_TO_CUSTOMERS = {"target_model": "customers", "join_pairs": [["customer_id", "id"]]}
ONE_METRIC = [{"metric": "sum(amount)"}]


def _leaf_types(tp) -> set:
    """Concrete members of a (possibly Annotated / nested) union."""
    origin = get_origin(tp)
    if origin is Annotated:
        return _leaf_types(get_args(tp)[0])
    if origin in (Union, UnionType):
        return set().union(*(_leaf_types(a) for a in get_args(tp)))
    return {tp}


def _query(**raw: Any) -> SlayerQuery:
    """Construct from JSON-shaped input (the wire form), typed as such."""
    return SlayerQuery.model_validate(raw)


@pytest.fixture(scope="module")
def rest_client():
    with tempfile.TemporaryDirectory() as tmp:
        yield TestClient(create_app(storage=YAMLStorage(base_dir=tmp)))


@pytest.fixture
def mcp_server(tmp_path):
    return create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)))


@pytest.fixture
async def chain_engine():
    async for engine in make_chain_exec_engine("sqlite"):
        yield engine


# ---------------------------------------------------------------------------
# Schema advertises the three forms
# ---------------------------------------------------------------------------


class TestSchema:
    def test_source_model_is_a_name_a_joined_relation_or_null(self) -> None:
        schema = SlayerQuery.model_json_schema()
        prop = schema["properties"]["population"]
        assert {a.get("type") for a in prop["anyOf"] if "$ref" not in a} == {"string", "null"}
        assert [a["$ref"] for a in prop["anyOf"] if "$ref" in a] == ["#/$defs/JoinedRelation"]
        assert "DatasetExtension" in schema["$defs"]
        assert "SlayerDataset" not in schema["$defs"]
        assert "filters" not in prop["description"]

    def test_extension_definition_is_closed_and_typed(self) -> None:
        ext = SlayerQuery.model_json_schema()["$defs"]["DatasetExtension"]
        assert ext["additionalProperties"] is False
        assert ext["required"] == ["dataset"]
        metric = ext["properties"]["metrics"]["anyOf"][0]["items"]
        assert metric["title"] == "DatasetMetric"
        assert set(metric["properties"]) == (
            set(DatasetMetric.model_fields) - UNLISTED_ATTRIBUTES - UNEXPORTED_ATTRIBUTES - {"load_warning"}
        )
        relationship = ext["properties"]["relationships"]["anyOf"][0]["items"]
        assert relationship["title"] == "DatasetRelationship"
        assert set(relationship["properties"]) == set(DatasetRelationship.model_fields) - UNEXPORTED_ATTRIBUTES

    def test_source_spec_is_defined_in_core_and_reused_by_ir(self) -> None:
        spec = core_query.SourceSpec
        assert source_bundle.SourceSpec is spec
        assert "SourceSpec" not in source_bundle.__all__
        assert str in _leaf_types(spec)
        assert _leaf_types(spec) <= {str, getattr(core_query, "JoinedRelation", str)}

    async def test_mcp_query_tool_carries_the_definitions(self, mcp_server) -> None:
        tools = {t.name: t for t in await mcp_server.list_tools()}
        defs = tools["query"].input_schema.get("$defs", {})
        assert "DatasetExtension" in defs
        assert "SlayerDataset" not in defs

    def test_openapi_embeds_the_forms_for_the_rest_body(self, rest_client) -> None:
        spec = rest_client.get("/openapi.json").json()
        props = spec["components"]["schemas"]["QueryRequest"]["properties"]
        assert "#/components/schemas/DatasetExtension" not in str(props["population"])
        assert "#/components/schemas/SlayerDataset" not in str(props["population"])
        assert "#/components/schemas/DatasetExtension" in str(props["extensions"])


# ---------------------------------------------------------------------------
# Rejection at construction
# ---------------------------------------------------------------------------


class TestRejection:
    @pytest.mark.parametrize(
        "bad", [42, [1, 2], {"foo": 1}, EXTENSION_WITH_FILTERS], ids=["int", "list", "dict", "filters"],
    )
    def test_non_spec_value_is_rejected(self, bad) -> None:
        with pytest.raises(ValidationError):
            SlayerQuery(population=bad)

    @pytest.mark.parametrize("form", ["legacy", "extensions"])
    def test_unknown_extension_key_is_named(self, form: str) -> None:
        raw = ({"population": EXTENSION_WITH_FILTERS} if form == "legacy"
               else {"population": "orders", "extensions": [EXTENSION_WITH_FILTERS]})
        with pytest.raises(ValidationError) as ei:
            _query(**raw)
        assert refusal(ei.value)[0].key == "filters"

    def test_source_name_plus_model_keys_is_an_extension_never_a_model(self) -> None:
        with pytest.raises(ValidationError) as ei:
            _query(population={
                "source_name": "orders", "name": "x", "source": "t", "data_source": "ds",
            })
        err, _ = refusal(ei.value)
        assert err.key == "name"
        for key in ("dataset", "metrics", "relationships"):
            assert f"`{key}`" in str(err), str(err)

    def test_nested_stage_boundary_rejects_too(self) -> None:
        with pytest.raises(ValidationError, match="filters"):
            SlayerDataset.model_validate({
                "name": "qb",
                "source_queries": [{"population": "orders", "extensions": [EXTENSION_WITH_FILTERS],
                                    "metrics": ONE_METRIC}],
            })

    def test_rest_body_rejects_unknown_extension_key_with_422(self, rest_client) -> None:
        resp = rest_client.post("/query", json={
            "population": "orders", "extensions": [EXTENSION_WITH_FILTERS], "metrics": ONE_METRIC,
            "dry_run": True,
        })
        assert resp.status_code == 422, resp.text
        assert "filters" in resp.text

    def test_rest_body_rejects_non_spec_value_with_422(self, rest_client) -> None:
        resp = rest_client.post("/query", json={
            "population": 42, "metrics": ONE_METRIC, "dry_run": True,
        })
        assert resp.status_code == 422, resp.text

    async def test_mcp_query_tool_rejects_unknown_extension_key(self, mcp_server) -> None:
        with pytest.raises(ToolError, match="filters"):
            await mcp_server.call_tool(name="query", arguments={
                "query": {"population": "orders", "extensions": [EXTENSION_WITH_FILTERS], "metrics": ONE_METRIC},
                "dry_run": True,
            })


# ---------------------------------------------------------------------------
# Typed at construction
# ---------------------------------------------------------------------------


class TestTypedAtConstruction:
    def test_legacy_extension_object_converts_typed(self) -> None:
        with pytest.warns(FutureWarning, match="extensions"):
            q = _query(population={
                **EXTENSION_WITH_METRICS,
                "joins": [RELATIONSHIP_TO_CUSTOMERS],
            })
        assert q.population == "orders"
        (sm,) = q.extensions or []
        assert isinstance(sm, DatasetExtension)
        assert sm.dataset == "orders"
        assert sm.relationships
        assert sm.metrics
        assert isinstance(sm.relationships[0], DatasetRelationship)
        assert sm.relationships[0].to == "customers"
        assert isinstance(sm.metrics[0], DatasetMetric)

    def test_inline_model_object_is_rejected(self) -> None:
        with pytest.raises(ValidationError, match="(?i)inline"):
            _query(population=INLINE_DATASET)

    def test_string_stays_a_string(self) -> None:
        assert SlayerQuery(population="orders").population == "orders"

    def test_model_instance_is_rejected(self) -> None:
        model = SlayerDataset.model_validate(INLINE_DATASET)
        with pytest.raises(ValidationError, match="(?i)inline"):
            SlayerQuery(population=model)  # pyright: ignore[reportArgumentType] — the refused form, on purpose
        with pytest.raises(ValidationError, match="(?i)inline"):
            QueryRequest(population=model)  # pyright: ignore[reportArgumentType] — the refused form, on purpose

    def test_rest_body_model_types_the_spec_and_feeds_the_query(self) -> None:
        req = QueryRequest.model_validate({"population": "orders", "extensions": [EXTENSION], "metrics": ["sum(orders.amount)"]})
        assert isinstance((req.extensions or [])[0], DatasetExtension)
        q = SlayerQuery.model_validate(req.model_dump(exclude_none=True))
        assert (q.population, q.extensions) == (req.population, req.extensions)

    def test_model_copy_replacement_keeps_the_name_form(self) -> None:
        """``model_copy`` runs no validation, so the engine only ever swaps in a name."""
        copied = SlayerQuery(population="orders").model_copy(update={"population": "customers"})
        assert isinstance(copied.population, str)
        assert copied.population_name == "customers"


# ---------------------------------------------------------------------------
# Serialization round trips
# ---------------------------------------------------------------------------


class TestRoundTrip:
    @pytest.mark.parametrize("raw", [
        {"population": "orders", "extensions": [EXTENSION]},
    ], ids=["extension"])
    @pytest.mark.parametrize("mode", ["python", "json"])
    def test_dump_then_validate_equals_the_original(self, raw, mode) -> None:
        q = _query(**raw, metrics=["sum(amount)"])
        again = SlayerQuery.model_validate(q.model_dump(mode=mode))
        assert again == q
        assert type(again.population) is type(q.population)
        assert not isinstance(again.population, dict)

    def test_exclude_none_dump_is_the_minimal_object(self) -> None:
        q = _query(population="orders", extensions=[EXTENSION_WITH_METRICS])
        assert q.model_dump(exclude_none=True)["extensions"] == [EXTENSION_WITH_METRICS]
        assert SlayerQuery(population="orders").model_dump(exclude_none=True)["population"] == "orders"


# ---------------------------------------------------------------------------
# source_model_name
# ---------------------------------------------------------------------------


class TestSourceModelName:
    @pytest.mark.parametrize(
        "spec, expected",
        [("orders", "orders"), (None, None)],
        ids=["str", "none"],
    )
    def test_property_over_the_two_cases(self, spec, expected) -> None:
        assert SlayerQuery(population=spec).population_name == expected

    def test_property_over_a_converted_legacy_extension(self) -> None:
        with pytest.warns(FutureWarning):
            assert SlayerQuery(population=EXTENSION).population_name == "orders"  # pyright: ignore[reportArgumentType] — the deprecated form, on purpose

    async def test_root_qualifier_uses_the_typed_name(self, chain_engine: SlayerQueryEngine) -> None:
        qualified = await chain_engine.execute(_query(
            population="orders", extensions=[EXTENSION], dimensions=["orders.status"]))
        bare = await chain_engine.execute(_query(population="orders", extensions=[EXTENSION], dimensions=["orders.status"]))
        assert qualified.sql == bare.sql
        assert qualified.columns == bare.columns == ["orders.status"]


# ---------------------------------------------------------------------------
# Stage ordering over typed extensions
# ---------------------------------------------------------------------------


class TestStageOrdering:
    def test_stage_ordering_walks_typed_specs_from_raw_objects(self) -> None:
        a = SlayerQuery(name="a", population="orders")
        c = SlayerQuery(name="c", population="orders")
        via_relationship = SlayerQuery.model_validate({
            "name": "via_relationship",
            "population": "orders",
            "extensions": [{
                "dataset": "orders",
                "relationships": [{"to": "c", "from_columns": ["id"], "to_columns": ["id"]}],
            }],
        })
        assert isinstance((via_relationship.extensions or [])[0], DatasetExtension)
        root = SlayerQuery(population="via_relationship")
        names = [q.name for q in topologically_order_stages([via_relationship, a, c, root])]
        assert names.index("c") < names.index("via_relationship")


# ---------------------------------------------------------------------------
# TimeDimension: column is an alias of dimension
# ---------------------------------------------------------------------------


class TestTimeDimensionColumnAlias:
    def test_column_key_validates_and_dumps_as_dimension(self) -> None:
        q = _query(
            population="orders",
            time_dimensions=[{"field": "orders.created_at", "granularity": "month"}],
        )
        assert q.time_dimensions
        assert q.time_dimensions[0].field == "orders.created_at"
        dumped = q.model_dump(mode="json", exclude_none=True)["time_dimensions"][0]
        assert dumped == {"field": "orders.created_at", "granularity": "month"}

    def test_column_key_accepts_a_column_ref_object(self) -> None:
        td = TimeDimension.model_validate({
            "column": {"name": "created_at", "model": "orders"}, "granularity": "day",
        })
        assert td.field == "orders.created_at"

    def test_dimension_key_and_keyword_still_validate(self) -> None:
        via_key = TimeDimension.model_validate({"field": "created_at", "granularity": "month"})
        via_kw = TimeDimension(
            field="created_at", granularity=TimeGranularity.MONTH,
        )
        assert via_key == via_kw
        assert via_kw.field == "created_at"

    def test_both_keys_are_refused(self) -> None:
        with pytest.raises(ValidationError, match="Both `field` and its pre-2.0 spelling `column` are given"):
            TimeDimension.model_validate({"field": "a", "column": "b", "granularity": "month"})

    def test_schema_advertises_dimension_only(self) -> None:
        props = SlayerQuery.model_json_schema()["$defs"]["TimeDimension"]["properties"]
        assert "field" in props
        assert "column" not in props
