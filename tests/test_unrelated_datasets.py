"""Datasets with no relationship path from the population: the product hop ``P × D``, read only through aggregates and one-sided filters."""

from __future__ import annotations

from typing import Any

import pydantic
import pytest

from slayer.core.errors import (
    AssociationError,
    PartitionKeyError,
    SlayerError,
    TimeSpineError,
    UnknownReferenceError,
    UnreachableDefinitionError,
    UnrelatedDatasetError,
    UnresolvableDimensionRelationshipError,
    UnsafeRelationshipInputError,
)
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, DatasetMetric, SlayerDataset
from slayer.core.enums import DataType
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.access_filtered import AccessFilteredStorage

from tests._dev1836_fixtures import broadcast_warnings
from tests._unrelated_datasets_fixtures import (
    BACKENDS,
    GROUPED,
    RATIO,
    WIDE_CITIES,
    WIDE_DATASETS,
    customers_dataset,
    events_dataset,
    execute_capturing,
    grouped_query,
    m,
    main_engine,
    only_row,
    orgs_dataset,
    product_hop_violations,
    query,
    ratio_query,
    rows,
    stages,
    unrelated_warnings,
    users_dataset,
    value,
    warnings_of,
    wide_engine,
    wide_metrics,
)

JAN_MAR = ["2024-01-01", "2024-03-31"]


@pytest.fixture(params=BACKENDS)
async def engine(request):
    async with main_engine(request.param) as eng:
        yield eng


def _spine_query(**extra: Any) -> SlayerQuery:
    return grouped_query(**{
        "metrics": [m("count(events.id)", "n_events")],
        "time_dimensions": [{"field": "time_spine.timestamp", "granularity": "month", "date_range": JAN_MAR}],
        **extra,
    })


def _assert_row_level_refusal(exc: pytest.ExceptionInfo, *, reference: str, dataset: str = "events") -> None:
    msg = str(exc.value)
    assert dataset in msg
    assert reference in msg
    assert "customers" in msg
    assert "aggregat" in msg.lower()


# ---------------------------------------------------------------------------
# Resolution: an unrelated dataset is reached by naming it
# ---------------------------------------------------------------------------

class TestResolution:
    async def test_grand_total_ratio(self, engine) -> None:
        resp = await engine.execute(ratio_query())
        customers = await engine.execute(query(metrics=[m("count(customers.*)", "n")]))
        events = await engine.execute(SlayerQuery.model_validate({"population": "events", "metrics": [m("count(events.*)", "n")]}))
        expected = only_row(events, "n")[0] / only_row(customers, "n")[0]
        assert only_row(resp, "events_per_customer") == (pytest.approx(5 / 3),)
        assert only_row(resp, "events_per_customer")[0] == pytest.approx(expected)

    async def test_path_continues_past_the_product_hop(self, engine) -> None:
        resp = await engine.execute(query(metrics=[m("count(events.users.id)", "n")]))
        direct = await engine.execute(SlayerQuery.model_validate({
            "population": "events", "metrics": [m("count(users.id)", "n")],
        }))
        assert only_row(resp, "n") == only_row(direct, "n")

    async def test_query_local_stage_is_an_unrelated_dataset(self, engine) -> None:
        resp = await engine.execute(stages(
            {"name": "c", "population": "customers", "metrics": [m("count(customers.*)", "nc")]},
            {"name": "e", "population": "events", "metrics": [m("count(events.*)", "ne")]},
            {"population": "c", "dimensions": ["c.nc"], "metrics": [m("max(e.ne)", "ne")]},
        ))
        assert only_row(resp, "nc", "ne") == (3.0, 5.0)

    async def test_stage_spelling_takes_precedence_over_the_model(self, engine) -> None:
        resp = await engine.execute(stages(
            {"name": "events", "population": "users", "metrics": [m("count(users.*)", "ne")]},
            {"population": "customers", "metrics": [m("max(events.ne)", "ne")]},
        ))
        assert only_row(resp, "ne") == (3.0,)

    async def test_stored_stage_of_a_query_backed_model(self, engine: SlayerQueryEngine) -> None:
        await engine.save_dataset(SlayerDataset(name="per_city", data_source="test", source_queries=[query(
            dimensions=["customers.city"], metrics=[m("count(customers.*)", "n"), m("count(events.id)", "ne")],
        )]))
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "per_city", "dimensions": ["per_city.city"], "metrics": [m("max(per_city.ne)", "ne_max")],
        }))
        assert rows(resp, "ne_max") == {"A": (5.0,), "B": (5.0,)}

    async def test_field_filter_is_the_only_reference(self, engine) -> None:
        kept = await engine.execute(grouped_query(metrics=[m("count(customers.*)", "n")], filters=["events.amount > 25"]))
        assert rows(kept, "n") == {"A": (2.0,), "B": (1.0,)}
        emptied = await engine.execute(grouped_query(metrics=[m("count(customers.*)", "n")], filters=["events.amount > 1000"]))
        assert emptied.data == []

    async def test_measure_filter_is_the_only_reference(self, engine) -> None:
        resp = await engine.execute(grouped_query(metrics=[m("count(customers.*)", "n")], filters=["count(events.id) > 4"]))
        assert rows(resp, "n") == {"A": (2.0,), "B": (1.0,)}

    async def test_order_entry_is_the_only_reference(self, engine) -> None:
        resp = await engine.execute(grouped_query(
            metrics=[m("count(customers.*)", "n")], order=[{"field": "count(events.id)", "direction": "desc"}],
        ))
        assert rows(resp, "n") == {"A": (2.0,), "B": (1.0,)}

    async def test_partition_by_empty_measure_is_the_only_reference(self, engine) -> None:
        resp = await engine.execute(grouped_query(metrics=[m("count(events.id, partition_by=[])", "total")]))
        assert rows(resp, "total") == {"A": (5.0,), "B": (5.0,)}


class TestExistingResolutionUnchanged:
    async def test_join_path_reference(self, engine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "users", "dimensions": ["users.name"], "metrics": [m("count(events.id)", "n")],
        }))
        assert rows(resp, "n", by="name") == {"u1": (2.0,), "u2": (2.0,), "u3": (1.0,)}
        assert unrelated_warnings(resp) == []

    async def test_short_form_route(self, engine) -> None:
        short = await engine.execute(SlayerQuery.model_validate({
            "population": "events", "dimensions": ["orgs.name"], "metrics": [m("count(events.*)", "n")],
        }))
        full = await engine.execute(SlayerQuery.model_validate({
            "population": "events", "dimensions": ["users.orgs.name"], "metrics": [m("count(events.*)", "n")],
        }))
        assert rows(short, "n", by="name") == rows(full, "n", by="name") == {"o1": (4.0,), "o2": (1.0,)}
        assert unrelated_warnings(short) == []

    async def test_population_spelled_by_its_own_name(self, engine) -> None:
        resp = await engine.execute(query(metrics=[m("count(customers.id)", "n")]))
        assert only_row(resp, "n") == (3.0,)
        assert unrelated_warnings(resp) == []


class TestNamesThatAreNotReachableDatasets:
    async def test_unknown_name(self, engine) -> None:
        q = query(metrics=[m("count(evnts.id)", "n")])
        with pytest.raises(UnknownReferenceError) as exc:
            await engine.execute(q)
        assert "evnts.id" in str(exc.value)
        assert "no dataset 'evnts'" in str(exc.value)

    async def test_time_spine_is_never_an_unrelated_dataset(self, engine) -> None:
        q = query(metrics=[m("count(time_spine.timestamp)", "n")])
        with pytest.raises(TimeSpineError) as exc:
            await engine.execute(q)
        assert "no countable rows" in str(exc.value)

    async def test_model_of_another_datasource(self, engine: SlayerQueryEngine) -> None:
        await engine.storage.save_datasource(DatasourceConfig(name="other", type="sqlite", database=":memory:"))
        await engine.storage.save_dataset(SlayerDataset(
            name="widgets", sql_table="widgets", data_source="other",
            fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True)],
        ))
        q = query(metrics=[m("count(widgets.id)", "n")])
        with pytest.raises(UnknownReferenceError) as exc:
            await engine.execute(q)
        assert "no dataset 'widgets'" in str(exc.value)

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_hidden_model_is_reported_as_unknown(self, backend) -> None:
        hidden = events_dataset().model_copy(update={"access_tags": ["secret"]})
        async with main_engine(backend, datasets=[customers_dataset(), hidden, users_dataset(), orgs_dataset()]) as eng:
            scoped = SlayerQueryEngine(storage=AccessFilteredStorage(eng.storage, tags=set(), bypass=False))
            hidden_q = query(metrics=[m("count(events.id)", "n")])
            unknown_q = query(metrics=[m("count(evnts.id)", "n")])
            try:
                with pytest.raises(UnknownReferenceError) as hidden_exc:
                    await scoped.execute(hidden_q)
                with pytest.raises(UnknownReferenceError) as unknown_exc:
                    await scoped.execute(unknown_q)
            finally:
                scoped.close()
        assert str(hidden_exc.value) == str(unknown_exc.value).replace("evnts", "events")


@pytest.mark.parametrize("backend", BACKENDS)
async def test_row_level_security_scopes_the_unrelated_dataset(backend) -> None:
    async with main_engine(backend) as eng:
        scoped = SlayerQueryEngine(
            storage=eng.storage, policy=SessionPolicy(ruleset=ColumnFilterRuleset(column="tenant", value="t1")),
        )
        try:
            resp = await scoped.execute(ratio_query())
        finally:
            scoped.close()
    assert only_row(resp, "events_per_customer") == (pytest.approx(3 / 2),)


class TestStoredDefinitionsRefuse:
    async def test_saved_measure(self, engine: SlayerQueryEngine) -> None:
        await engine.save_dataset(customers_dataset(metrics=[DatasetMetric(name="ev", expression="count(events.id)")]))
        q = query(metrics=["customers.ev"])
        with pytest.raises(UnresolvableDimensionRelationshipError) as exc:
            await engine.execute(q)
        assert "no route to target" in str(exc.value)

    @pytest.mark.parametrize("definition", ["column", "filter"])
    async def test_column_sql_and_model_filter(self, engine: SlayerQueryEngine, definition: str) -> None:
        if definition == "column":
            model = customers_dataset(fields=[DatasetField(name="ev_amount", datatype=DataType.FLOAT, expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="events.amount"), DialectEntry(dialect="SQLITE", expression="events.amount")]))])
            use, named = query(metrics=[m("sum(customers.ev_amount)", "x")]), "ev_amount"
        else:
            model = customers_dataset(filters=["events.amount > 1"])
            use, named = query(metrics=[m("count(customers.*)", "x")]), "events.amount > 1"
        with pytest.raises(SlayerError) as saved:
            await engine.save_dataset(model)
        await engine.storage.save_dataset(model, _validate=False)
        with pytest.raises(SlayerError) as used:
            await engine.execute(use)
        assert type(used.value) is type(saved.value)
        for exc in (saved, used):
            assert "events" in str(exc.value)
            assert named in str(exc.value)

    @pytest.mark.parametrize("sql", ['"events".amount', '"events"."amount"'])
    async def test_quoted_qualifier(self, engine: SlayerQueryEngine, sql: str) -> None:
        model = customers_dataset(fields=[DatasetField(name="ev_amount", datatype=DataType.FLOAT, expression=ExpressionObject(
            nonportable_dialects=[DialectEntry(dialect=d, expression=sql) for d in ("SQLITE", "DUCKDB")]))])
        await engine.storage.save_dataset(model, _validate=False)
        q = query(metrics=[m("sum(customers.ev_amount)", "x")])
        with pytest.raises(SlayerError, match="no relationship path reaches 'events'"):
            await engine.execute(q)

    @pytest.mark.parametrize(("source", "formula"), [("per_city", "max(per_city.n)"), ("orgs", "max(per_city.n)")])
    async def test_stage_base_definition(self, engine: SlayerQueryEngine, source: str, formula: str) -> None:
        await engine.storage.save_dataset(SlayerDataset(
            name="logs", sql_table="orgs", data_source="test",
            fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True), DatasetField(name="name", datatype=DataType.STRING)],
        ))
        stale = customers_dataset(fields=[DatasetField(name="lx", datatype=DataType.STRING, expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="logs.name"), DialectEntry(dialect="SQLITE", expression="logs.name")]))])
        await engine.storage.save_dataset(stale, _validate=False)
        await engine.storage.save_dataset(SlayerDataset(name="per_city", data_source="test", source_queries=[
            query(dimensions=["customers.city"], metrics=[m("count(customers.lx)", "n")]),
        ]), _validate=False)
        q = SlayerQuery.model_validate({"population": source, "metrics": [m(formula, "x")]})
        with pytest.raises(UnreachableDefinitionError, match="no relationship path reaches 'logs' from 'customers'"):
            await engine.execute(q)

    async def test_unspliceable_unrelated_query_backed_model(self, engine: SlayerQueryEngine) -> None:
        await engine.storage.save_dataset(SlayerDataset(name="per_city", data_source="test", source_queries=[
            query(dimensions=["customers.city"], metrics=[m("count(customers.nope)", "n")]),
        ]), _validate=False)
        q = SlayerQuery.model_validate({"population": "orgs", "metrics": [m("max(per_city.n)", "x")]})
        with pytest.raises(UnknownReferenceError, match="'customers.nope'"):
            await engine.execute(q)

    async def test_edge_named_like_an_unspliceable_model(self, engine: SlayerQueryEngine) -> None:
        await engine.storage.save_dataset(SlayerDataset(name="per_city", data_source="test", source_queries=[
            query(dimensions=["customers.city"], metrics=[m("count(customers.nope)", "n")]),
        ]), _validate=False)
        edge = DatasetRelationship(to="orgs", from_columns=["id"], to_columns=["id"], name="per_city")
        await engine.storage.save_dataset(customers_dataset(relationships=[edge]), _validate=False)
        resp = await engine.execute(query(metrics=[m("count(customers.per_city.id)", "n")]))
        assert only_row(resp, "n") == (2.0,)
        assert unrelated_warnings(resp) == []


# ---------------------------------------------------------------------------
# Aggregates across a product hop
# ---------------------------------------------------------------------------

class TestAggregates:
    async def test_grouped_query_broadcasts_the_total(self, engine) -> None:
        resp = await engine.execute(grouped_query(to_many_handling="broadcast"))
        assert rows(resp, "n_customers", "n_events") == {"A": (2.0, 5.0), "B": (1.0, 5.0)}
        (w,) = broadcast_warnings(resp)
        assert "n_events" in w.metric
        assert "city" in " ".join(d.dimension for d in w.dimensions)

    @pytest.mark.parametrize("mode", [None, "associate"])
    async def test_associate_mode_gives_the_same_total(self, engine, mode: str | None) -> None:
        resp = await engine.execute(grouped_query(to_many_handling=mode))
        assert rows(resp, "n_customers", "n_events") == {"A": (2.0, 5.0), "B": (1.0, 5.0)}
        assert warnings_of(resp, "associated")
        assert warnings_of(resp, "broadcast") == []

    async def test_error_mode_refuses_a_population_dimension(self, engine) -> None:
        q = grouped_query(to_many_handling="error")
        with pytest.raises(AssociationError) as exc:
            await engine.execute(q)
        msg = str(exc.value)
        assert "unattributable dimension(s)" in msg
        assert "n_events" in msg
        assert "city" in msg

    async def test_error_mode_accepts_a_dimensionless_query(self, engine) -> None:
        resp = await engine.execute(ratio_query(to_many_handling="error"))
        assert only_row(resp, "events_per_customer") == (pytest.approx(5 / 3),)

    async def test_spine_attributes_through_the_unrelated_axis(self, engine) -> None:
        resp = await engine.execute(_spine_query())
        got = {(value(r, "customers.city"), str(value(r, "timestamp"))[:7]): value(r, "n_events") for r in resp.data}
        per_month = {"2024-01": 2.0, "2024-02": 2.0, "2024-03": 1.0}
        assert got == {(city, month): n for city in "AB" for month, n in per_month.items()}

    @pytest.mark.parametrize("mode", ["broadcast", "error"])
    async def test_partition_by_a_population_dimension(self, engine, mode: str) -> None:
        q = grouped_query(metrics=[m("count(events.id, partition_by=[customers.city])", "n")], to_many_handling=mode)
        with pytest.raises(PartitionKeyError):
            await engine.execute(q)

    @pytest.mark.parametrize("mode", [None, "associate"])
    async def test_partition_by_a_population_dimension_under_associate(self, engine, mode: str | None) -> None:
        resp = await engine.execute(grouped_query(
            metrics=[m("count(events.id, partition_by=[customers.city])", "n")], to_many_handling=mode,
        ))
        assert rows(resp, "n") == {"A": (5.0,), "B": (5.0,)}

    async def test_transform_over_the_unrelated_aggregate(self, engine) -> None:
        resp = await engine.execute(_spine_query(metrics=[m("cumsum(count(events.id))", "running")]))
        got = {(value(r, "customers.city"), str(value(r, "timestamp"))[:7]): value(r, "running") for r in resp.data}
        per_month = {"2024-01": 2.0, "2024-02": 4.0, "2024-03": 5.0}
        assert got == {(city, month): n for city in "AB" for month, n in per_month.items()}

    async def test_nested_aggregation_over_the_unrelated_aggregate(self, engine) -> None:
        resp = await engine.execute(grouped_query(metrics=[m("max(count(events.id), partition_by=[])", "top")]))
        assert rows(resp, "top") == {"A": (5.0,), "B": (5.0,)}

    async def test_explicitly_grained_computed_dimension(self, engine) -> None:
        resp = await engine.execute(grouped_query(
            dimensions=["customers.city", {"field": "count(events.id, partition_by=[])", "alias": "total_events"}],
            metrics=[m("count(customers.*)", "n")],
        ))
        assert rows(resp, "n", "total_events") == {"A": (2.0, 5.0), "B": (1.0, 5.0)}

    async def test_composed_aggregates(self, engine) -> None:
        resp = await engine.execute(grouped_query(
            metrics=[m("count(events.id) * 2", "twice"), m("count(customers.*) / count(events.id)", "share")],
            filters=["count(events.id) > 4"],
            order=[{"field": "count(events.id)", "direction": "desc"}],
        ))
        got = rows(resp, "twice", "share")
        assert got == {"A": (10.0, pytest.approx(0.4)), "B": (10.0, pytest.approx(0.2))}

    async def test_unrelated_derived_column_in_an_aggregation(self, engine) -> None:
        resp = await engine.execute(query(metrics=[m("sum(events.amount_x2)", "x")]))
        assert only_row(resp, "x") == (300.0,)


# ---------------------------------------------------------------------------
# Other row-level reads fail closed
# ---------------------------------------------------------------------------

class TestRowLevelRefusal:
    async def test_unrelated_dimension(self, engine) -> None:
        q = grouped_query(dimensions=["customers.city", "events.kind"])
        with pytest.raises(UnrelatedDatasetError) as exc:
            await engine.execute(q)
        _assert_row_level_refusal(exc, reference="events.kind")

    async def test_unrelated_derived_dimension(self, engine) -> None:
        q = grouped_query(dimensions=["customers.city", "events.amount_x2"])
        with pytest.raises(UnrelatedDatasetError) as exc:
            await engine.execute(q)
        _assert_row_level_refusal(exc, reference="events.amount_x2")

    @pytest.mark.parametrize("fields, reference", [
        ({"time_dimensions": [{"field": "events.created_at", "granularity": "month"}]}, "events.created_at"),
        ({"dimensions": ["customers.city", {"field": "events.amount * 2", "alias": "a2"}]}, "events.amount"),
        ({"order": [{"field": "events.amount", "direction": "asc"}]}, "events.amount"),
        ({"dimensions": ["customers.city", "events.kind"], "metrics": [], "distinct_dimension_values": False}, "events.kind"),
    ], ids=["time_dimension", "computed_dimension", "order_key", "raw_rows"])
    async def test_other_row_level_positions(self, engine, fields: dict[str, Any], reference: str) -> None:
        q = query(**{"metrics": [m("count(customers.*)", "n")], **fields})
        with pytest.raises(UnrelatedDatasetError) as exc:
            await engine.execute(q)
        _assert_row_level_refusal(exc, reference=reference)

    async def test_one_row_stage_field_names_the_max_remedy(self, engine) -> None:
        q = stages(
            {"name": "e", "population": "events", "dimensions": ["events.kind"], "metrics": [m("count(events.*)", "ne")],
             "limit": 1},
            {"population": "customers", "dimensions": ["customers.city", "e.ne"], "metrics": [m("count(customers.*)", "n")]},
        )
        with pytest.raises(UnrelatedDatasetError) as exc:
            await engine.execute(q)
        assert "max(e.ne)" in str(exc.value)

    async def test_mixed_operands_inside_one_aggregation(self, engine) -> None:
        q = query(metrics=[m("sum(events.amount * customers.id)", "x")])
        with pytest.raises(UnsafeRelationshipInputError):
            await engine.execute(q)

    def test_empty_join_pairs_name_the_aggregate_remedy(self) -> None:
        with pytest.raises(pydantic.ValidationError) as exc:
            SlayerQuery.model_validate({
                "population": "customers",
                "extensions": [{"dataset": "customers", "relationships": [{"to": "events", "from_columns": [], "to_columns": []}]}],
                "metrics": ["count(customers.*)"],
            })
        msg = str(exc.value)
        assert "from_columns" in msg
        assert "aggregat" in msg.lower()


# ---------------------------------------------------------------------------
# Filters are one-sided associations
# ---------------------------------------------------------------------------

class TestFilters:
    async def test_filter_on_the_unrelated_dataset(self, engine) -> None:
        resp = await engine.execute(grouped_query(filters=["events.amount > 25"]))
        assert rows(resp, "n_customers", "n_events") == {"A": (2.0, 3.0), "B": (1.0, 3.0)}

    async def test_filter_on_the_population(self, engine) -> None:
        resp = await engine.execute(grouped_query(filters=["customers.city = 'A'"]))
        assert rows(resp, "n_customers", "n_events") == {"A": (2.0, 5.0)}

    async def test_filter_no_population_row_passes(self, engine) -> None:
        resp = await engine.execute(query(metrics=[*GROUPED, RATIO], filters=["customers.city = 'Z'"]))
        assert only_row(resp, "n_customers", "n_events", "events_per_customer") == (0.0, 0.0, None)

    async def test_filters_on_both_sides(self, engine) -> None:
        resp = await engine.execute(grouped_query(filters=["events.amount > 25", "customers.city = 'A'"]))
        assert rows(resp, "n_customers", "n_events") == {"A": (2.0, 3.0)}

    @pytest.mark.parametrize("conjunct", ["events.amount > customers.id", "customers.city = 'A' or events.amount > 100"])
    async def test_mixed_conjuncts_are_refused(self, engine, conjunct: str) -> None:
        q = query(metrics=[m("count(events.id)", "n")], filters=[conjunct])
        with pytest.raises(UnrelatedDatasetError) as exc:
            await engine.execute(q)
        msg = str(exc.value)
        assert "events.amount" in msg
        assert "split" in msg.lower()

    async def test_filter_no_unrelated_row_passes(self, engine) -> None:
        grouped = await engine.execute(grouped_query(filters=["events.amount > 1000"]))
        assert grouped.data == []
        total = await engine.execute(query(metrics=[*GROUPED, RATIO], filters=["events.amount > 1000"]))
        assert only_row(total, "n_customers", "n_events", "events_per_customer") == (0.0, 0.0, None)

    @pytest.mark.parametrize("backend", BACKENDS)
    async def test_empty_unrelated_dataset(self, backend) -> None:
        async with main_engine(backend, event_rows=[]) as eng:
            resp = await eng.execute(grouped_query())
        assert rows(resp, "n_customers", "n_events") == {"A": (2.0, 0.0), "B": (1.0, 0.0)}


# ---------------------------------------------------------------------------
# Warnings
# ---------------------------------------------------------------------------

class TestWarnings:
    async def test_dimensionless_query(self, engine) -> None:
        resp, caught = await execute_capturing(engine, ratio_query())
        (w,) = unrelated_warnings(resp)
        assert w.dataset == "events"
        assert w.population == "customers"
        assert any("events_per_customer" in name for name in w.metrics)
        assert warnings_of(resp, "broadcast") == []
        assert any("unrelated" in str(c.message).lower() and "events" in str(c.message) for c in caught)

    async def test_grouped_query(self, engine) -> None:
        resp = await engine.execute(grouped_query())
        assert len(unrelated_warnings(resp)) == 1
        assert len(warnings_of(resp, "associated")) == 1
        assert warnings_of(resp, "broadcast") == []

    async def test_grouped_query_under_broadcast(self, engine) -> None:
        resp = await engine.execute(grouped_query(to_many_handling="broadcast"))
        assert len(unrelated_warnings(resp)) == 1
        assert len(warnings_of(resp, "broadcast")) == 1

    @pytest.mark.parametrize("build", [grouped_query, query])
    async def test_nested_producer(self, engine, build) -> None:
        resp = await engine.execute(build(metrics=[m("max(count(events.id), partition_by=[])", "top")]))
        (w,) = unrelated_warnings(resp)
        assert w.dataset == "events"

    async def test_one_entry_per_dataset_and_stage(self, engine) -> None:
        resp, caught = await execute_capturing(engine, stages(
            {"name": "s1", "population": "customers",
             "metrics": [m("count(events.id)", "n_events"), m("sum(events.amount)", "amount")]},
            {"population": "s1", "metrics": [m("max(s1.n_events)", "inner"), m("count(events.id)", "outer")]},
        ))
        assert len([c for c in caught if "unrelated" in str(c.message).lower()]) == 2
        entries = unrelated_warnings(resp)
        assert len(entries) == 2
        assert {w.dataset for w in entries} == {"events"}
        assert len({w.location for w in entries}) == 2
        measure_sets = sorted(sorted(w.metrics) for w in entries)
        assert any(len(names) == 2 for names in measure_sets)
        assert any(len(names) == 1 and "outer" in names[0] for names in measure_sets)


# ---------------------------------------------------------------------------
# No row explosion, no quadratic evaluation
# ---------------------------------------------------------------------------

def _wide_row(n_customers: float) -> dict[str, Any]:
    """Expected values of ``wide_measures()`` for a cell of ``n_customers`` customers, from the seed."""
    sizes = {"big": 1000, "small": 3, "empty": 0}
    sums = {name: sum(float(i * i % 997 + 1) for i in range(1, n + 1)) for name, n in sizes.items()}
    row: dict[str, Any] = {"n_customers": n_customers}
    for name in WIDE_DATASETS:
        row[f"{name}_sum"] = sums[name] if sizes[name] else None
        row[f"{name}_n"] = float(sizes[name])
    row["big_plus_small"] = sums["big"] + sums["small"]
    row["all_rows"] = 1003.0
    row["small_per_customer"] = pytest.approx(3 / n_customers)
    return row


WIDE_PER_CITY = {c: float(sum(1 for i in range(1, 201) if WIDE_CITIES[i % 7] == c)) for c in WIDE_CITIES}


class TestNoExplosion:
    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize("mode", ["broadcast", "associate"])
    async def test_three_unrelated_datasets_grouped(self, backend, mode: str) -> None:
        measures = wide_metrics()
        names = [x["alias"] for x in measures]
        async with wide_engine(backend) as eng:
            resp = await eng.execute(query(dimensions=["customers.city"], metrics=measures, to_many_handling=mode))
            alone = {
                x["alias"]: rows(await eng.execute(query(dimensions=["customers.city"], metrics=[x], to_many_handling=mode)), x["alias"])
                for x in measures
            }
        assert len(resp.data) == len(WIDE_CITIES)
        got = rows(resp, *names)
        assert got == {city: tuple(_wide_row(n)[name] for name in names) for city, n in WIDE_PER_CITY.items()}
        for i, name in enumerate(names):
            assert {city: (vals[i],) for city, vals in got.items()} == alone[name], name

    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize("mode", ["broadcast", "associate", "error"])
    async def test_three_unrelated_datasets_dimensionless(self, backend, mode: str) -> None:
        measures = wide_metrics()
        names = [x["alias"] for x in measures]
        async with wide_engine(backend) as eng:
            resp = await eng.execute(query(metrics=measures, to_many_handling=mode))
            alone = [only_row(await eng.execute(query(metrics=[x], to_many_handling=mode)), x["alias"])[0]
                     for x in measures]
        got = only_row(resp, *names)
        assert got == tuple(_wide_row(200.0)[name] for name in names)
        assert list(got) == alone


class TestEmittedSql:
    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize("mode", ["broadcast", "associate", "error"])
    async def test_three_dataset_query(self, backend, mode: str) -> None:
        shapes = [query(metrics=wide_metrics(), to_many_handling=mode)]
        if mode != "error":
            shapes.append(query(dimensions=["customers.city"], metrics=wide_metrics(), to_many_handling=mode))
        async with wide_engine(backend) as eng:
            for q in shapes:
                resp = await eng.execute(q, dry_run=True)
                assert product_hop_violations(
                    resp.sql, dialect=backend, unrelated=WIDE_DATASETS, physical=["customers"],
                ) == []

    @pytest.mark.parametrize("backend", BACKENDS)
    @pytest.mark.parametrize("q", [
        grouped_query(to_many_handling="associate"),
        _spine_query(),
        grouped_query(filters=["events.amount > 25", "customers.city = 'A'"]),
        ratio_query(filters=["customers.city = 'Z'"]),
    ], ids=["associate", "spine", "filters_on_both_sides", "population_filter"])
    async def test_main_seed_queries(self, backend, q: SlayerQuery) -> None:
        async with main_engine(backend) as eng:
            resp = await eng.execute(q, dry_run=True)
        assert product_hop_violations(resp.sql, dialect=backend, unrelated=["events"], physical=["customers"]) == []


class TestProductHopChecker:
    """The emitted-SQL checker trips on every forbidden shape and passes the designed one."""

    CHECK = {"dialect": "sqlite", "unrelated": ["events"], "physical": ["customers"]}

    def test_designed_emission_passes(self) -> None:
        sql = (
            "SELECT c.city, p.n FROM customers c "
            "CROSS JOIN (SELECT COUNT(*) AS n FROM events WHERE amount > 25 "
            "AND EXISTS (SELECT 1 FROM customers WHERE city = 'A')) p "
            "WHERE EXISTS (SELECT 1 FROM events e WHERE e.amount > 25)"
        )
        assert product_hop_violations(sql, **self.CHECK) == []

    @pytest.mark.parametrize("sql", [
        "SELECT c.city, COUNT(e.id) FROM customers c CROSS JOIN events e GROUP BY c.city",
        "SELECT c.city, p.id FROM customers c CROSS JOIN (SELECT id FROM events) p",
        "WITH r AS (SELECT id FROM events) SELECT c.city, COUNT(r.id) FROM customers c CROSS JOIN r GROUP BY c.city",
        "SELECT c.city FROM customers c WHERE EXISTS (SELECT 1 FROM events e WHERE e.amount > c.id)",
        "SELECT p.n FROM (SELECT COUNT(*) AS n FROM events e "
        "WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = e.user_id)) p",
    ], ids=["direct_product", "raw_derived_rows", "raw_cte_rows", "correlated_exists", "correlated_inside_producer"])
    def test_forbidden_shapes_trip(self, sql: str) -> None:
        assert product_hop_violations(sql, **self.CHECK) != []
