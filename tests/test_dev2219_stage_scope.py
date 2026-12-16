"""A stage is read as the dataset its schema defines, through the one dataset scope.

Spec: openspec …/specs/queries/multi-stage — "A stage is read as the dataset its schema defines";
…/specs/queries/dotted-dimension-routing — "Datasource-scoped and deferred past stage boundaries",
"A dotted spelling of a flattened column is refused with its flat name".
"""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import (
    UnknownReferenceError,
    UnrelatedDatasetError,
    UnresolvableDimensionRelationshipError,
)

from tests._dev2219_fixtures import (
    DIALECTS,
    REVENUE_BY_CUSTOMER,
    REVENUE_BY_REGION,
    by,
    m,
    outcome,
    over,
    per_customer,
    q,
    shop,
)


@pytest.fixture(params=DIALECTS)
async def engine(request):
    async with shop(request.param) as e:
        yield e


def _hint(err: BaseException) -> str:
    return (getattr(err, "suggestion", None) or "") + (getattr(err, "suggested_path", None) or "")


def _flattened(*extra: str):
    """Stage ``s`` over ``orders`` projecting ``customers.region`` (and ``extra``)."""
    return q(name="s", population="orders", dimensions=[*extra, "customers.region"], metrics=[m("sum(orders.amount)", "revenue")])


# --------------------------------------------------------------------------- #
# Edge-less stages read as before.
# --------------------------------------------------------------------------- #
class TestEdgeLessStage:
    async def test_flat_names(self, engine) -> None:
        resp = await engine.execute([_flattened(), over("s", dimensions=["s.customers__region"])])
        assert list(resp.data[0]) == ["s.customers__region", "total"]
        assert by(resp, key="customers__region", value="total") == REVENUE_BY_REGION

    async def test_root_qualifier(self, engine) -> None:
        resp = await engine.execute([per_customer(), over("per_customer", dimensions=["per_customer.customer_id"])])
        assert list(resp.data[0]) == ["per_customer.customer_id", "total"]
        assert by(resp, key="customer_id", value="total") == REVENUE_BY_CUSTOMER

    async def test_time_dimension_re_bucketing(self, engine) -> None:
        daily = q(name="d", population="orders", time_dimensions=[{"field": "orders.ordered_at", "granularity": "day"}],
                  metrics=[m("sum(orders.amount)", "revenue")])
        root = q(population="d", time_dimensions=[{"field": "d.ordered_at", "granularity": "month"}],
                 metrics=[m("sum(d.revenue)", "total")])
        resp = await engine.execute([daily, root])
        got = {str(r["d.ordered_at"])[:10]: r["total"] for r in resp.data}
        assert got == {"2024-01-01": 30.0, "2024-02-01": 35.0, "2024-03-01": 62.0}

    async def test_population_inference_over_a_stage_root(self, engine) -> None:
        items = {"dimensions": ["per_customer.customer_id"], "metrics": [m("sum(per_customer.revenue)", "total")]}
        inferred = await engine.execute([per_customer(), q(**items)])
        named = await engine.execute([per_customer(), q(population="per_customer", **items)])
        assert (inferred.population, inferred.population_inferred) == ("per_customer", True)
        assert inferred.data == named.data != []

    async def test_list_elements(self) -> None:
        pytest.importorskip("duckdb")
        stage = q(name="s", population="orders", dimensions=["orders.customer_id"], metrics=[m("collect(orders.status)", "sts")])
        root = q(population="s", dimensions=["s.sts.value"], metrics=[m("count(s.sts.*)", "n")])
        async with shop("duckdb") as engine:
            resp = await engine.execute([stage, root])
        assert {r["s.sts.value"]: r["n"] for r in resp.data} == {"ok": 5, "new": 2}

    async def test_a_count_over_a_list_element_is_an_integer_field(self) -> None:
        pytest.importorskip("duckdb")
        stages = [q(name="s", population="orders", dimensions=["orders.status"], metrics=[m("collect(orders.id)", "items")]),
                  q(population="s", dimensions=["s.status"], metrics=[m("count(s.items.value)", "c")])]
        async with shop("duckdb") as engine:
            ds = await engine.create_dataset_from_query(stages, name="counted", save=False)
        (counted,) = [f for f in ds.fields if f.name == "c"]
        assert counted.datatype is DataType.INTEGER

    async def test_an_unknown_list_element_field_leaks_no_minted_identity(self) -> None:
        pytest.importorskip("duckdb")
        stage = q(name="s", population="orders", dimensions=["orders.customer_id"], metrics=[m("collect(orders.status)", "sts")])
        root = q(population="s", metrics=[m("count(s.sts.nope)", "n")])
        async with shop("duckdb") as engine:
            with pytest.raises(UnknownReferenceError) as ei:
                await engine.execute([stage, root])
        assert "__slayer" not in str(ei.value)


# --------------------------------------------------------------------------- #
# Dotted references follow the stored-root rules.
# --------------------------------------------------------------------------- #
class TestDottedReferences:
    async def test_dotted_spelling_of_a_flattened_column_names_the_flat_column(self, engine) -> None:
        stages = [_flattened(), over("s", dimensions=["s.customers.region"])]
        with pytest.raises(UnknownReferenceError) as ei:
            await engine.execute(stages)
        assert "customers__region" in _hint(ei.value)

    async def test_unrelated_short_form_suggests_the_flat_column_first(self, engine) -> None:
        stages = [_flattened(), over("s", dimensions=["customers.region"])]
        with pytest.raises(UnrelatedDatasetError) as ei:
            await engine.execute(stages)
        hint = _hint(ei.value)
        assert "customers__region" in hint
        assert hint.index("customers__region") < hint.index("max(")

    async def test_with_the_targets_key_the_dotted_reference_resolves(self, engine) -> None:
        stage = _flattened("customers.id")
        resp = await engine.execute([stage, over("s", dimensions=["s.customers.region"])])
        assert by(resp, key="customers.region", value="total") == REVENUE_BY_REGION

    async def test_routing_through_an_inherited_edge(self, engine) -> None:
        resp = await engine.execute([per_customer(), over("per_customer", dimensions=["regions.name"])])
        assert "regions.name" in resp.data[0]
        assert by(resp, key="regions.name", value="total") == REVENUE_BY_REGION

    async def test_a_dotted_path_no_edge_reaches_fails_as_from_a_stored_root(self, engine) -> None:
        stored = await outcome(engine, over("orders", dimensions=["customers.nope.name"], metric="sum(orders.amount)"))
        staged = await outcome(engine, [per_customer(), over("per_customer", dimensions=["customers.nope.name"])])
        assert stored[0] == staged[0] == "error"
        assert staged[1] == stored[1]

    @pytest.mark.parametrize("dimension", ["per_customer.nosuch.region", "per_customer.nosuch.x"])
    async def test_a_route_miss_names_the_stage_by_its_label(self, engine, dimension: str) -> None:
        stages = [per_customer(), over("per_customer", dimensions=[dimension])]
        with pytest.raises(UnresolvableDimensionRelationshipError) as ei:
            await engine.execute(stages)
        assert ei.value.root_dataset == "per_customer"
