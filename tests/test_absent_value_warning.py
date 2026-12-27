"""A comparison with a value the field does not hold is announced (spec: queries/string-matching)."""

from __future__ import annotations

import difflib
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.keys import FieldKey, LiteralKey, TimePointCmpKey
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.engine.compile.stages import _regroup_grain_name
from slayer.engine.query_engine import SlayerQueryEngine
from tests._absent_value_fixtures import (
    BACKENDS, DS, STATUSES, absent, count, filtered, only, orders_dataset, q, sampled, shop_engine, shop_store,
)

WRONG_CASE = "orders.status = 'Completed'"


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(request.param) as eng:
        yield eng


@pytest.fixture
async def duck() -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine("duckdb") as eng:
        yield eng


async def _absent(engine: SlayerQueryEngine, *filters: str, **kw: Any) -> list[dict[str, Any]]:
    return [w.model_dump() for w in absent(await engine.execute(filtered(*filters), **kw))]


class TestAnnounced:
    async def test_wrong_case_in_a_query_object(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(filtered(WRONG_CASE))
        assert count(resp) == 0
        w = only(resp)
        assert (w["field"], w["value"], w["suggestion"], w["negated"]) == ("orders.status", "Completed", "completed",
                                                                            False)
        assert w["location"].startswith("filter"), w["location"]
        assert WRONG_CASE in w["location"], w["location"]
        assert all(s in w["message"] for s in ("orders.status", "Completed", "completed")), w["message"]

    async def test_a_value_missing_outright(self, engine: SlayerQueryEngine) -> None:
        [w] = await _absent(engine, "orders.status = 'returned'")
        assert w["value"] == "returned"
        assert w["suggestion"] == next(iter(difflib.get_close_matches("returned", STATUSES, n=1)), None)

    async def test_an_exact_match_is_quiet(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(filtered("orders.status = 'completed'"))
        assert count(resp) == 2
        assert absent(resp) == []

    async def test_one_missing_value_in_an_in_list(self, engine: SlayerQueryEngine) -> None:
        [w] = await _absent(engine, "orders.status IN ('completed', 'Refunded')")
        assert (w["value"], w["suggestion"]) == ("Refunded", "refunded")

    @pytest.mark.parametrize("filt", ["orders.status != 'Completed'", "orders.status <> 'Completed'",
                                      "orders.status NOT IN ('Completed')"])
    async def test_a_negated_comparison(self, engine: SlayerQueryEngine, filt: str) -> None:
        [w] = await _absent(engine, filt)
        assert w["value"] == "Completed"
        assert w["negated"] is True
        assert "excludes nothing" in w["message"], w["message"]

    async def test_a_comparison_inside_a_metric(self, engine: SlayerQueryEngine) -> None:
        metric = {"metric": f"count(orders.*) FILTER (WHERE {WRONG_CASE})", "alias": "v"}
        w = only(await engine.execute(q(metrics=[metric])))
        assert w["value"] == "Completed"
        assert w["location"].startswith("metric"), w["location"]

    async def test_a_comparison_inside_an_order_key(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(q(dimensions=["orders.status"],
                                      order=[{"field": f"CASE WHEN {WRONG_CASE} THEN 0 ELSE 1 END"}]))
        w = only(resp)
        assert w["value"] == "Completed"
        assert w["location"].startswith("order"), w["location"]

    async def test_a_literal_on_the_left(self, engine: SlayerQueryEngine) -> None:
        [w] = await _absent(engine, "'Completed' = orders.status")
        assert (w["field"], w["value"]) == ("orders.status", "Completed")

    async def test_one_warning_per_field_and_value(self, engine: SlayerQueryEngine) -> None:
        metric = {"metric": f"count(orders.*) FILTER (WHERE {WRONG_CASE})", "alias": "v"}
        resp = await engine.execute(q(metrics=[metric], filters=[WRONG_CASE, "orders.status IN ('Completed', 'x')"]))
        assert sorted(w.model_dump()["value"] for w in absent(resp)) == ["Completed", "x"]

    async def test_each_absent_value_warns(self, engine: SlayerQueryEngine) -> None:
        found = await _absent(engine, "orders.status = 'Completed' OR orders.status = 'Refunded'")
        assert sorted(w["value"] for w in found) == ["Completed", "Refunded"]

    async def test_the_query_runs_unchanged(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(filtered("orders.status != 'Completed'"))
        assert count(resp) == 4
        assert "'Completed'" in (resp.sql or "")


class TestQuiet:
    @pytest.mark.parametrize("filt", ["orders.region = 'Asia'", "orders.region = 'eu'"])
    async def test_an_incomplete_list_is_quiet(self, engine: SlayerQueryEngine, filt: str) -> None:
        assert await _absent(engine, filt) == []

    async def test_no_samples_are_quiet(self, engine: SlayerQueryEngine) -> None:
        assert await _absent(engine, "orders.note = 'nope'") == []

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_an_unsampled_dataset_is_quiet(self, backend: str) -> None:
        async with shop_engine(backend, datasets=[orders_dataset(backend=backend, samples=False)]) as eng:
            assert await _absent(eng, WRONG_CASE) == []

    @pytest.mark.parametrize("filt", ["max(orders.status) = 'Completed'", "min(orders.status) IN ('Completed')"])
    async def test_an_aggregate_is_never_checked(self, engine: SlayerQueryEngine, filt: str) -> None:
        assert await _absent(engine, filt) == []

    async def test_a_post_aggregate_value_is_never_checked(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute({"population": "orders", "filters": ["top = 'Completed'"],
                                     "metrics": [{"metric": "max(orders.status)", "alias": "top"}]})
        assert absent(resp) == []

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_first_is_never_checked(self, backend: str) -> None:
        timed = orders_dataset(backend=backend, default_time_dimension="at",
                               extra=(DatasetField(name="at", expression="'2024-01-01'", datatype=DataType.DATE),))
        async with shop_engine(backend, datasets=[timed]) as eng:
            assert await _absent(eng, "first(orders.status) = 'Completed'") == []

    @pytest.mark.parametrize("filt", ["orders.flag = 'yes'", "orders.flag = 'TRUE'"])
    async def test_a_boolean_field_is_never_checked(self, engine: SlayerQueryEngine, filt: str) -> None:
        assert await _absent(engine, filt) == []

    @pytest.mark.parametrize("filt", ["orders.status > 'Completed'", "orders.status BETWEEN 'A' AND 'B'",
                                      "orders.status LIKE 'Comp%'", "orders.status ILIKE 'Comp%'"])
    async def test_ranges_and_patterns_are_never_checked(self, engine: SlayerQueryEngine, filt: str) -> None:
        assert await _absent(engine, filt) == []

    async def test_a_stage_output_is_never_checked(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute([
            {"name": "s1", "population": "orders", "dimensions": ["orders.status"]},
            {"population": "s1", "metrics": ["count(s1.*)"], "filters": ["s1.status = 'Completed'"]},
        ])
        assert absent(resp) == []

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_stored_definitions_are_never_checked(self, backend: str) -> None:
        dataset = orders_dataset(
            backend=backend, filters=["status != 'Pending'"],
            extra=(DatasetField(name="done", expression="CASE WHEN status = 'Done' THEN 1 ELSE 0 END",
                                datatype=DataType.INTEGER),),
            metrics=[DatasetMetric(name="shipped", expression="count(*) FILTER (WHERE status = 'Shipped')")],
        )
        async with shop_engine(backend, datasets=[dataset]) as eng:
            resp = await eng.execute(q(dimensions=["orders.done"], metrics=["orders.shipped"]))
        assert absent(resp) == []

    async def test_a_saved_date_like_literal_is_never_checked(self) -> None:
        dataset = orders_dataset(metrics=[DatasetMetric(name="dated",
                                                        expression="count(*) FILTER (WHERE status = '2025-01-01')")])
        async with shop_engine("duckdb", datasets=[dataset]) as eng:
            assert absent(await eng.execute(q(metrics=["orders.dated"]))) == []

    @pytest.mark.parametrize("written_first", [True, False])
    @pytest.mark.parametrize("value", ["Completed", "2025-01-01"])
    async def test_a_written_filter_equal_to_a_saved_one_is_checked(self, written_first: bool, value: str) -> None:
        dataset = orders_dataset(metrics=[DatasetMetric(name="bad_status", expression=f"status = '{value}'")])
        written = f"orders.status = '{value}'"
        filters = [written, "orders.bad_status"] if written_first else ["orders.bad_status", written]
        async with shop_engine("duckdb", datasets=[dataset]) as eng:
            w = only(await eng.execute(filtered(*filters)))
        assert written in w["location"], w["location"]

    async def test_a_not_around_an_aggregate_negates_its_result(self, engine: SlayerQueryEngine) -> None:
        w = only(await engine.execute(filtered(f"NOT (count(orders.*) FILTER (WHERE {WRONG_CASE}) > 0)",
                                               dimensions=["orders.region"])))
        assert w["negated"] is False
        assert "matches no row" in w["message"], w["message"]


class TestStoredMarkOutsideIdentity:
    def test_a_time_point_comparison(self) -> None:
        key = TimePointCmpKey(op="=", operand=FieldKey(leaf="status"), point="2025-01-01")
        stored = key.model_copy(update={"stored": True})
        assert (stored, hash(stored)) == (key, hash(key))

    def test_a_key_derived_name(self) -> None:
        key = LiteralKey(value="x")
        assert _regroup_grain_name(key.model_copy(update={"stored": True})) == _regroup_grain_name(key)


class TestStages:
    async def test_a_named_stage_announces(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute([
            {"name": "s1", "population": "orders", "dimensions": ["orders.status"], "filters": [WRONG_CASE]},
            {"population": "s1", "metrics": ["count(s1.*)"]},
        ])
        assert only(resp)["value"] == "Completed"

    @pytest.mark.parametrize("population", [{}, {"population": "orders"}])
    async def test_a_named_stage_places_its_part(self, engine: SlayerQueryEngine, population: dict[str, str]) -> None:
        resp = await engine.execute([
            {"name": "s1", **population, "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
             "dimensions": ["orders.status"], "filters": [WRONG_CASE]},
            {"population": "s1", "metrics": ["sum(s1.n)"]},
        ])
        assert only(resp)["part"]["stage"] == "s1"

    async def test_a_pruned_stage_never_warns(self, engine: SlayerQueryEngine) -> None:
        await engine.save_dataset(SlayerDataset.model_validate({"name": "qb", "data_source": DS, "source_queries": [
            {"name": "unused", "population": "orders", "dimensions": ["orders.status"], "filters": [WRONG_CASE]},
            {"population": "orders", "dimensions": ["orders.status"],
             "metrics": [{"metric": "count(orders.*)", "alias": "n"}]},
        ]}))
        resp = await engine.execute({"population": "qb", "metrics": ["sum(qb.n)"]})
        assert "'Completed'" not in (resp.sql or "")
        assert absent(resp) == []

    async def test_inferred_and_explicit_populations_warn_alike(self, engine: SlayerQueryEngine) -> None:
        inferred = await engine.execute({"metrics": ["count(orders.*)"], "filters": [WRONG_CASE]})
        explicit = await engine.execute(filtered(WRONG_CASE))
        assert inferred.population_inferred is True
        assert [w.model_dump() for w in absent(inferred)] == [w.model_dump() for w in absent(explicit)] != []


class TestFinalKeys:
    async def test_a_variable_bound_value(self, engine: SlayerQueryEngine) -> None:
        [w] = await _absent(engine, "orders.status = '{s}'", variables={"s": "Completed"})
        assert (w["value"], w["suggestion"]) == ("Completed", "completed")

    async def test_a_variable_bound_list(self, engine: SlayerQueryEngine) -> None:
        [w] = await _absent(engine, "orders.status in ({ss})", variables={"ss": ["completed", "Refunded"]})
        assert w["value"] == "Refunded"

    async def test_a_number_like_text_literal(self, engine: SlayerQueryEngine) -> None:
        [w] = await _absent(engine, "orders.status = '42'")
        assert w["value"] == "42"


class TestLists:
    async def test_list_membership(self, duck: SlayerQueryEngine) -> None:
        [w] = await _absent(duck, "contains(orders.item_skus, 'jaf-001')")
        assert (w["field"], w["value"], w["suggestion"], w["negated"]) == ("orders.item_skus", "jaf-001", "JAF-001",
                                                                            False)

    @pytest.mark.parametrize("filt", [
        "'jaf-001' in orders.item_skus", "'jaf-001' = ANY(orders.item_skus)", "orders.item_skus.value = 'jaf-001'",
        "contains_any(orders.item_skus, ['jaf-001', 'JAF-002'])", "contains_all(orders.item_skus, ['jaf-001'])",
    ])
    async def test_every_membership_form(self, duck: SlayerQueryEngine, filt: str) -> None:
        [w] = await _absent(duck, filt)
        assert (w["value"], w["negated"]) == ("jaf-001", False)

    @pytest.mark.parametrize("filt", [
        "NOT contains(orders.item_skus, 'jaf-001')", "'jaf-001' not in orders.item_skus",
        "NOT contains_any(orders.item_skus, ['jaf-001'])", "NOT contains_all(orders.item_skus, ['jaf-001'])",
        "NOT ('jaf-001' = ANY(orders.item_skus))", "orders.item_skus.value != 'jaf-001'",
    ])
    async def test_negated_membership(self, duck: SlayerQueryEngine, filt: str) -> None:
        [w] = await _absent(duck, filt)
        assert w["negated"] is True
        assert "excludes nothing" in w["message"]

    async def test_an_element_present_is_quiet(self, duck: SlayerQueryEngine) -> None:
        assert await _absent(duck, "contains(orders.item_skus, 'JAF-002')") == []

    async def test_a_list_variable(self, duck: SlayerQueryEngine) -> None:
        [w] = await _absent(duck, "contains_all(orders.item_skus, {wanted})", variables={"wanted": ["JAF-001", "x"]})
        assert w["value"] == "x"

    async def test_a_whole_list_is_never_compared_with_element_samples(self, duck: SlayerQueryEngine) -> None:
        assert await _absent(duck, "orders.item_skus = ['jaf-001']") == []

    async def test_a_complete_empty_list_warns_without_a_suggestion(self) -> None:
        dataset = orders_dataset(extra=(sampled("tag", [], count=0, expression="note"),))
        async with shop_engine("duckdb", datasets=[dataset]) as eng:
            [w] = await _absent(eng, "orders.tag = 'x'")
        assert (w["value"], w["suggestion"]) == ("x", None)


class TestDatabaseEquality:
    """Bind level: dry runs over a datasource of each type."""

    @staticmethod
    async def _dry(ds_type: str, filt: str) -> list[dict[str, Any]]:
        async with shop_store("duckdb") as (storage, _, _):
            extra: dict[str, Any] = {"service_name": "x"} if ds_type == "oracle" else {}
            await storage.save_datasource(DatasourceConfig(name=DS, type=ds_type, host="localhost", port=1,
                                                           username="u", password="p", **extra))
            eng = SlayerQueryEngine(storage=storage)
            return [w.model_dump() for w in absent(await eng.execute(filtered(filt), dry_run=True))]

    @pytest.mark.parametrize("ds_type", ["mysql", "mariadb", "sqlserver"])
    @pytest.mark.parametrize("filt", [WRONG_CASE, "orders.status = 'completed  '", "orders.status = 'cömpleted'",
                                      "orders.status = 'CÖMPLETED '"])
    async def test_a_case_insensitive_database_skips_a_folded_match(self, ds_type: str, filt: str) -> None:
        assert await self._dry(ds_type, filt) == []

    @pytest.mark.parametrize("ds_type", ["mysql", "mariadb", "sqlserver"])
    async def test_a_case_insensitive_database_warns_on_a_missing_value(self, ds_type: str) -> None:
        [w] = await self._dry(ds_type, "orders.status = 'returned'")
        assert w["suggestion"] == next(iter(difflib.get_close_matches("returned", STATUSES, n=1)), None)

    @pytest.mark.parametrize("ds_type", ["postgres", "snowflake", "clickhouse", "oracle", "trino"])
    @pytest.mark.parametrize(("filt", "value"), [(WRONG_CASE, "Completed"), ("orders.status = 'completed '", "completed "),
                                                 ("orders.status = 'cömpleted'", "cömpleted")])
    async def test_an_exact_database_suggests_the_folded_match(self, ds_type: str, filt: str, value: str) -> None:
        [w] = await self._dry(ds_type, filt)
        assert (w["value"], w["suggestion"]) == (value, "completed")


class TestEveryRun:
    @pytest.mark.parametrize(("dry_run", "explain"), [(True, False), (False, True), (False, False)])
    async def test_dry_run_explain_and_data_run(self, engine: SlayerQueryEngine, dry_run: bool, explain: bool) -> None:
        resp = await engine.execute(filtered(WRONG_CASE), dry_run=dry_run, explain=explain)
        assert only(resp)["value"] == "Completed"

    async def test_a_cache_hit_announces(self, engine: SlayerQueryEngine) -> None:
        await engine.execute(filtered(WRONG_CASE), cache=True)
        hit = await engine.execute(filtered(WRONG_CASE), cache=True)
        assert engine.cache_size == 1
        assert only(hit)["value"] == "Completed"

    async def test_a_cache_hit_recomputes_after_the_samples_change(self, engine: SlayerQueryEngine) -> None:
        await engine.execute(filtered(WRONG_CASE), cache=True)
        values = [*STATUSES, "Completed"]
        await engine.storage.update_field_sampled(data_source=DS, dataset_name="orders", field_name="status",
                                                  sampled=", ".join(values), sampled_values=values,
                                                  distinct_count=len(values))
        hit = await engine.execute(filtered(WRONG_CASE), cache=True)
        assert engine.cache_size == 1
        assert absent(hit) == []


class TestSlayerSql:
    async def test_wrong_case_in_slayer_sql(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute_slayer_sql("SELECT COUNT(*) FROM orders WHERE status = 'Completed'")
        assert count(resp) == 0
        w = only(resp)
        assert (w["field"], w["value"], w["suggestion"]) == ("orders.status", "Completed", "completed")
        assert w["location"] == "status = 'Completed'"

    async def test_an_in_list_in_slayer_sql(self, engine: SlayerQueryEngine) -> None:
        w = only(await engine.execute_slayer_sql(
            "SELECT COUNT(*) FROM orders WHERE status IN ('completed', 'Refunded')"))
        assert w["value"] == "Refunded"
        assert w["location"] == "status IN ('completed', 'Refunded')"

    async def test_inside_a_cte(self, engine: SlayerQueryEngine) -> None:
        w = only(await engine.execute_slayer_sql(
            "WITH t AS (SELECT status FROM orders WHERE status = 'Completed') SELECT COUNT(*) FROM t"))
        assert w["location"] == "status = 'Completed'"

    async def test_an_exact_match_is_quiet_in_slayer_sql(self, engine: SlayerQueryEngine) -> None:
        assert absent(await engine.execute_slayer_sql("SELECT COUNT(*) FROM orders WHERE status = 'completed'")) == []

    async def test_a_dry_run_in_slayer_sql(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute_slayer_sql("SELECT COUNT(*) FROM orders WHERE status = 'Completed'", dry_run=True)
        assert only(resp)["location"] == "status = 'Completed'"
